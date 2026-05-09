#![cfg(unix)]

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Write};
use std::os::unix::fs::symlink;
use std::os::unix::net::UnixStream;
use std::thread;

use fast_remote_sync::delta::build_delta;
use fast_remote_sync::filter::PathFilter;
use fast_remote_sync::model::{
    BundleFile, CompressionMode, EntryKind, ManifestEntry, PlanAction, ProtocolFeatures,
    SyncOptions, TransferHeader, MIN_PROTOCOL_VERSION, PROTOCOL_VERSION,
};
use fast_remote_sync::protocol::{read_frame, write_frame, Frame};
use fast_remote_sync::receiver::run_server_with_io;
use fast_remote_sync::scan::{scan_directory, ScanOptions};
use fast_remote_sync::transfer::encode_payload;
use tempfile::tempdir;

#[test]
fn receiver_applies_manifest_plan_and_delete() {
    let source_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();

    fs::create_dir(source_dir.path().join("dir")).unwrap();
    fs::write(source_dir.path().join("dir/file.txt"), b"new contents").unwrap();
    symlink("dir/file.txt", source_dir.path().join("link")).unwrap();

    fs::write(dest_dir.path().join("old.txt"), b"remove me").unwrap();

    let filter = PathFilter::new(&[]).unwrap();
    let manifest = scan_directory(
        source_dir.path(),
        &ScanOptions {
            checksum: true,
            filter: &filter,
            missing_root_is_empty: false,
            cache: None,
        },
    )
    .unwrap();
    let source_entries: BTreeMap<String, ManifestEntry> = manifest
        .entries
        .iter()
        .map(|entry| (entry.path.clone(), entry.clone()))
        .collect();

    let options = SyncOptions {
        dest_root: dest_dir.path().to_string_lossy().into_owned(),
        excludes: Vec::new(),
        cache_db: None,
        delete: true,
        dry_run: false,
        checksum: true,
        preserve_times: true,
        preserve_mode: true,
        small_file_threshold: 64 * 1024,
        compression: CompressionMode::Auto,
        delta_threshold: 1024 * 1024,
        delta_block_size: 64 * 1024,
    };

    let (client_to_server, server_input) = UnixStream::pair().unwrap();
    let (server_output, client_from_server) = UnixStream::pair().unwrap();

    let server = thread::spawn(move || {
        run_server_with_io(BufReader::new(server_input), BufWriter::new(server_output))
    });

    let mut writer = BufWriter::new(client_to_server);
    let mut reader = BufReader::new(client_from_server);

    write_frame(
        &mut writer,
        &Frame::Init {
            min_version: MIN_PROTOCOL_VERSION,
            version: PROTOCOL_VERSION,
            features: ProtocolFeatures::current(),
            options,
            manifest,
        },
    )
    .unwrap();

    let plan = match read_frame(&mut reader).unwrap() {
        Frame::Plan { plan, .. } => plan,
        other => panic!("expected plan, got {other:?}"),
    };

    assert_eq!(plan.stats.files_to_transfer, 1);
    assert_eq!(plan.stats.symlinks_to_create, 1);
    assert_eq!(plan.stats.deletes, 1);

    for action in &plan.actions {
        if let PlanAction::TransferFile { path, .. } = action {
            send_file(
                source_dir.path(),
                &mut writer,
                source_entries.get(path).unwrap(),
            )
            .unwrap();
        }
    }
    write_frame(&mut writer, &Frame::End).unwrap();

    let done = match read_frame(&mut reader).unwrap() {
        Frame::Done { stats } => stats,
        other => panic!("expected done, got {other:?}"),
    };
    assert_eq!(done.files_written, 1);
    assert_eq!(done.symlinks_written, 1);
    assert_eq!(done.deletes, 1);

    server.join().unwrap().unwrap();

    assert_eq!(
        fs::read(dest_dir.path().join("dir/file.txt")).unwrap(),
        b"new contents"
    );
    assert!(!dest_dir.path().join("old.txt").exists());
    assert_eq!(
        fs::read_link(dest_dir.path().join("link")).unwrap(),
        std::path::PathBuf::from("dir/file.txt")
    );
}

#[test]
fn receiver_applies_compressed_bundle() {
    let source_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    let payload = b"bundle me\n".repeat(256);
    fs::write(source_dir.path().join("small.txt"), &payload).unwrap();

    let filter = PathFilter::new(&[]).unwrap();
    let manifest = scan_directory(
        source_dir.path(),
        &ScanOptions {
            checksum: true,
            filter: &filter,
            missing_root_is_empty: false,
            cache: None,
        },
    )
    .unwrap();
    let entry = manifest
        .entries
        .iter()
        .find(|entry| entry.path == "small.txt")
        .unwrap()
        .clone();

    let options = SyncOptions {
        dest_root: dest_dir.path().to_string_lossy().into_owned(),
        excludes: Vec::new(),
        cache_db: None,
        delete: false,
        dry_run: false,
        checksum: true,
        preserve_times: true,
        preserve_mode: true,
        small_file_threshold: 64 * 1024,
        compression: CompressionMode::Zstd,
        delta_threshold: 1024 * 1024,
        delta_block_size: 64 * 1024,
    };

    let (client_to_server, server_input) = UnixStream::pair().unwrap();
    let (server_output, client_from_server) = UnixStream::pair().unwrap();
    let server = thread::spawn(move || {
        run_server_with_io(BufReader::new(server_input), BufWriter::new(server_output))
    });

    let mut writer = BufWriter::new(client_to_server);
    let mut reader = BufReader::new(client_from_server);
    write_frame(
        &mut writer,
        &Frame::Init {
            min_version: MIN_PROTOCOL_VERSION,
            version: PROTOCOL_VERSION,
            features: ProtocolFeatures::current(),
            options,
            manifest,
        },
    )
    .unwrap();

    let plan = match read_frame(&mut reader).unwrap() {
        Frame::Plan { plan, .. } => plan,
        other => panic!("expected plan, got {other:?}"),
    };
    assert_eq!(plan.stats.files_to_transfer, 1);

    let (encoding, encoded) = encode_payload(
        &source_dir.path().join(&entry.path),
        &payload,
        &CompressionMode::Zstd,
    )
    .unwrap();
    write_frame(
        &mut writer,
        &Frame::Bundle {
            files: vec![BundleFile {
                header: TransferHeader {
                    path: entry.path,
                    len: entry.len,
                    offset: 0,
                    mode: entry.mode,
                    mtime_sec: entry.mtime_sec,
                    mtime_nsec: entry.mtime_nsec,
                    checksum: entry.checksum,
                },
                encoded_len: encoded.len() as u64,
                encoding,
            }],
        },
    )
    .unwrap();
    writer.write_all(&encoded).unwrap();
    write_frame(&mut writer, &Frame::End).unwrap();

    match read_frame(&mut reader).unwrap() {
        Frame::Done { stats } => {
            assert_eq!(stats.files_written, 1);
            assert!(stats.encoded_bytes_read < stats.bytes_written);
        }
        other => panic!("expected done, got {other:?}"),
    }
    server.join().unwrap().unwrap();
    assert_eq!(
        fs::read(dest_dir.path().join("small.txt")).unwrap(),
        payload
    );
}

#[test]
fn receiver_reconstructs_delta_file() {
    let source_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    let dest_bytes = b"0123456789abcdef".repeat(512);
    let mut source_bytes = dest_bytes.clone();
    source_bytes[1024..1032].copy_from_slice(b"CHANGED!");
    fs::write(dest_dir.path().join("large.bin"), &dest_bytes).unwrap();
    fs::write(source_dir.path().join("large.bin"), &source_bytes).unwrap();

    let filter = PathFilter::new(&[]).unwrap();
    let manifest = scan_directory(
        source_dir.path(),
        &ScanOptions {
            checksum: true,
            filter: &filter,
            missing_root_is_empty: false,
            cache: None,
        },
    )
    .unwrap();
    let entry = manifest.entries[0].clone();
    let options = SyncOptions {
        dest_root: dest_dir.path().to_string_lossy().into_owned(),
        excludes: Vec::new(),
        cache_db: None,
        delete: false,
        dry_run: false,
        checksum: true,
        preserve_times: true,
        preserve_mode: true,
        small_file_threshold: 64,
        compression: CompressionMode::Auto,
        delta_threshold: 1024,
        delta_block_size: 256,
    };

    let (client_to_server, server_input) = UnixStream::pair().unwrap();
    let (server_output, client_from_server) = UnixStream::pair().unwrap();
    let server = thread::spawn(move || {
        run_server_with_io(BufReader::new(server_input), BufWriter::new(server_output))
    });

    let mut writer = BufWriter::new(client_to_server);
    let mut reader = BufReader::new(client_from_server);
    write_frame(
        &mut writer,
        &Frame::Init {
            min_version: MIN_PROTOCOL_VERSION,
            version: PROTOCOL_VERSION,
            features: ProtocolFeatures::current(),
            options,
            manifest,
        },
    )
    .unwrap();

    let (block_size, signatures) = match read_frame(&mut reader).unwrap() {
        Frame::Plan { plan, .. } => match &plan.actions[0] {
            PlanAction::DeltaFile {
                block_size,
                signatures,
                ..
            } => (*block_size, signatures.clone()),
            other => panic!("expected delta action, got {other:?}"),
        },
        other => panic!("expected plan, got {other:?}"),
    };
    let delta = build_delta(
        &source_dir.path().join("large.bin"),
        block_size,
        &signatures,
        &CompressionMode::Auto,
    )
    .unwrap();
    assert!(delta
        .ops
        .iter()
        .any(|op| matches!(op, fast_remote_sync::model::DeltaOp::Copy { .. })));

    write_frame(
        &mut writer,
        &Frame::Delta {
            header: TransferHeader {
                path: entry.path,
                len: entry.len,
                offset: 0,
                mode: entry.mode,
                mtime_sec: entry.mtime_sec,
                mtime_nsec: entry.mtime_nsec,
                checksum: entry.checksum,
            },
            base_path: "large.bin".to_string(),
            ops: delta.ops,
        },
    )
    .unwrap();
    for segment in delta.data_segments {
        writer.write_all(&segment).unwrap();
    }
    write_frame(&mut writer, &Frame::End).unwrap();

    match read_frame(&mut reader).unwrap() {
        Frame::Done { stats } => {
            assert_eq!(stats.files_written, 1);
            assert!(stats.encoded_bytes_read < stats.bytes_written);
        }
        other => panic!("expected done, got {other:?}"),
    }
    server.join().unwrap().unwrap();
    assert_eq!(
        fs::read(dest_dir.path().join("large.bin")).unwrap(),
        source_bytes
    );
}

#[test]
fn receiver_copies_renamed_remote_file_before_delete() {
    let source_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    let payload = b"same content for rename reuse";
    fs::write(source_dir.path().join("new-name.txt"), payload).unwrap();
    fs::write(dest_dir.path().join("old-name.txt"), payload).unwrap();

    let filter = PathFilter::new(&[]).unwrap();
    let manifest = scan_directory(
        source_dir.path(),
        &ScanOptions {
            checksum: true,
            filter: &filter,
            missing_root_is_empty: false,
            cache: None,
        },
    )
    .unwrap();
    let options = SyncOptions {
        dest_root: dest_dir.path().to_string_lossy().into_owned(),
        excludes: Vec::new(),
        cache_db: None,
        delete: true,
        dry_run: false,
        checksum: true,
        preserve_times: true,
        preserve_mode: true,
        small_file_threshold: 64 * 1024,
        compression: CompressionMode::Auto,
        delta_threshold: 1024,
        delta_block_size: 256,
    };

    let (client_to_server, server_input) = UnixStream::pair().unwrap();
    let (server_output, client_from_server) = UnixStream::pair().unwrap();
    let server = thread::spawn(move || {
        run_server_with_io(BufReader::new(server_input), BufWriter::new(server_output))
    });

    let mut writer = BufWriter::new(client_to_server);
    let mut reader = BufReader::new(client_from_server);
    write_frame(
        &mut writer,
        &Frame::Init {
            min_version: MIN_PROTOCOL_VERSION,
            version: PROTOCOL_VERSION,
            features: ProtocolFeatures::current(),
            options,
            manifest,
        },
    )
    .unwrap();

    match read_frame(&mut reader).unwrap() {
        Frame::Plan { plan, .. } => {
            assert_eq!(plan.stats.remote_copies, 1);
            assert_eq!(plan.stats.deletes, 1);
        }
        other => panic!("expected plan, got {other:?}"),
    }
    write_frame(&mut writer, &Frame::End).unwrap();

    match read_frame(&mut reader).unwrap() {
        Frame::Done { stats } => {
            assert_eq!(stats.remote_copies, 1);
            assert_eq!(stats.deletes, 1);
            assert_eq!(stats.encoded_bytes_read, 0);
        }
        other => panic!("expected done, got {other:?}"),
    }
    server.join().unwrap().unwrap();
    assert_eq!(
        fs::read(dest_dir.path().join("new-name.txt")).unwrap(),
        payload
    );
    assert!(!dest_dir.path().join("old-name.txt").exists());
}

#[test]
fn receiver_resumes_partial_direct_file_transfer() {
    let source_dir = tempdir().unwrap();
    let dest_dir = tempdir().unwrap();
    let payload = b"0123456789abcdef".repeat(512);
    fs::write(source_dir.path().join("resume.bin"), &payload).unwrap();

    let filter = PathFilter::new(&[]).unwrap();
    let manifest = scan_directory(
        source_dir.path(),
        &ScanOptions {
            checksum: true,
            filter: &filter,
            missing_root_is_empty: false,
            cache: None,
        },
    )
    .unwrap();
    let entry = manifest.entries[0].clone();
    let checksum = entry.checksum.as_deref().unwrap();
    let partial_dir = dest_dir.path().join(".frs-cache/partials");
    fs::create_dir_all(&partial_dir).unwrap();
    fs::write(
        partial_dir.join(partial_file_name("resume.bin", checksum)),
        &payload[..1024],
    )
    .unwrap();

    let options = SyncOptions {
        dest_root: dest_dir.path().to_string_lossy().into_owned(),
        excludes: Vec::new(),
        cache_db: None,
        delete: false,
        dry_run: false,
        checksum: true,
        preserve_times: true,
        preserve_mode: true,
        small_file_threshold: 0,
        compression: CompressionMode::Auto,
        delta_threshold: payload.len() as u64 + 1,
        delta_block_size: 256,
    };

    let (client_to_server, server_input) = UnixStream::pair().unwrap();
    let (server_output, client_from_server) = UnixStream::pair().unwrap();
    let server = thread::spawn(move || {
        run_server_with_io(BufReader::new(server_input), BufWriter::new(server_output))
    });

    let mut writer = BufWriter::new(client_to_server);
    let mut reader = BufReader::new(client_from_server);
    write_frame(
        &mut writer,
        &Frame::Init {
            min_version: MIN_PROTOCOL_VERSION,
            version: PROTOCOL_VERSION,
            features: ProtocolFeatures::current(),
            options,
            manifest,
        },
    )
    .unwrap();

    let resume_offset = match read_frame(&mut reader).unwrap() {
        Frame::Plan { plan, .. } => {
            assert_eq!(plan.stats.bytes_to_transfer, payload.len() as u64 - 1024);
            match &plan.actions[0] {
                PlanAction::TransferFile { resume_offset, .. } => *resume_offset,
                other => panic!("expected transfer action, got {other:?}"),
            }
        }
        other => panic!("expected plan, got {other:?}"),
    };
    assert_eq!(resume_offset, 1024);

    send_file_from_offset(source_dir.path(), &mut writer, &entry, resume_offset).unwrap();
    write_frame(&mut writer, &Frame::End).unwrap();

    match read_frame(&mut reader).unwrap() {
        Frame::Done { stats } => {
            assert_eq!(stats.files_written, 1);
            assert_eq!(stats.encoded_bytes_read, payload.len() as u64 - 1024);
        }
        other => panic!("expected done, got {other:?}"),
    }
    server.join().unwrap().unwrap();
    assert_eq!(
        fs::read(dest_dir.path().join("resume.bin")).unwrap(),
        payload
    );
}

fn send_file<W: Write>(
    source_root: &std::path::Path,
    writer: &mut W,
    entry: &ManifestEntry,
) -> io::Result<()> {
    send_file_from_offset(source_root, writer, entry, 0)
}

fn send_file_from_offset<W: Write>(
    source_root: &std::path::Path,
    writer: &mut W,
    entry: &ManifestEntry,
    offset: u64,
) -> io::Result<()> {
    assert_eq!(entry.kind, EntryKind::File);
    write_frame(
        writer,
        &Frame::File {
            header: TransferHeader {
                path: entry.path.clone(),
                len: entry.len,
                offset,
                mode: entry.mode,
                mtime_sec: entry.mtime_sec,
                mtime_nsec: entry.mtime_nsec,
                checksum: entry.checksum.clone(),
            },
        },
    )
    .unwrap();
    let mut file = File::open(source_root.join(&entry.path))?;
    use std::io::{Seek, SeekFrom};
    file.seek(SeekFrom::Start(offset))?;
    io::copy(&mut file, writer)?;
    Ok(())
}

fn partial_file_name(relative: &str, checksum: &str) -> String {
    let path_hash = blake3::hash(relative.as_bytes()).to_hex().to_string();
    let checksum_prefix = checksum.get(..16).unwrap_or(checksum);
    format!("{path_hash}-{checksum_prefix}.part")
}
