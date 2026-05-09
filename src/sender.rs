use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

use crate::cache::MetadataCache;
use crate::delta::build_delta;
use crate::error::{FrsError, Result};
use crate::filter::PathFilter;
use crate::model::{
    BundleFile, CompressionMode, EntryKind, ManifestEntry, PlanAction, SyncOptions, TransferHeader,
    CACHE_DIR_NAME, PROTOCOL_VERSION,
};
use crate::protocol::{read_frame, write_frame, Frame};
use crate::remote::{spawn_server, RemoteSpec};
use crate::scan::{scan_directory, ScanOptions};
use crate::transfer::encode_payload;

#[derive(Clone, Debug)]
pub struct PushConfig {
    pub source: PathBuf,
    pub destination: String,
    pub excludes: Vec<String>,
    pub delete: bool,
    pub dry_run: bool,
    pub checksum: bool,
    pub preserve_times: bool,
    pub preserve_mode: bool,
    pub use_cache: bool,
    pub cache_db: Option<PathBuf>,
    pub remote_cache_db: Option<String>,
    pub small_file_threshold: u64,
    pub compression: CompressionMode,
    pub delta_threshold: u64,
    pub delta_block_size: u64,
    pub ssh_compression: bool,
    pub ssh_args: Vec<String>,
    pub remote_program: String,
}

pub fn push(config: PushConfig) -> Result<()> {
    let remote = RemoteSpec::parse(&config.destination)?;
    let excludes = effective_excludes(&config.excludes);
    let filter = PathFilter::new(&excludes)?;
    let source_root = config.source;
    let mut local_cache = if config.use_cache {
        let cache_path = config
            .cache_db
            .clone()
            .unwrap_or_else(|| MetadataCache::default_path(&source_root));
        Some(MetadataCache::open(cache_path)?)
    } else {
        None
    };

    let manifest = {
        let cache_ref = local_cache.as_ref();
        scan_directory(
            &source_root,
            &ScanOptions {
                checksum: config.checksum,
                filter: &filter,
                missing_root_is_empty: false,
                cache: cache_ref,
            },
        )?
    };
    if let Some(cache) = local_cache.as_mut() {
        cache.replace_manifest(&manifest)?;
    }
    let source_entries: BTreeMap<_, _> = manifest
        .entries
        .iter()
        .map(|entry| (entry.path.clone(), entry.clone()))
        .collect();

    let options = SyncOptions {
        dest_root: remote.path.clone(),
        excludes,
        cache_db: if config.use_cache {
            Some(config.remote_cache_db.clone().unwrap_or_else(|| {
                format!(
                    "{}/{CACHE_DIR_NAME}/frs.db",
                    remote.path.trim_end_matches('/')
                )
            }))
        } else {
            None
        },
        delete: config.delete,
        dry_run: config.dry_run,
        checksum: config.checksum,
        preserve_times: config.preserve_times,
        preserve_mode: config.preserve_mode,
        small_file_threshold: config.small_file_threshold,
        compression: config.compression.clone(),
        delta_threshold: config.delta_threshold,
        delta_block_size: config.delta_block_size,
    };

    let mut child = spawn_server(
        &remote,
        &config.remote_program,
        &config.ssh_args,
        config.ssh_compression,
    )?;
    let child_stdin = child
        .stdin
        .take()
        .ok_or_else(|| FrsError::RemoteProcess("failed to open ssh stdin".to_string()))?;
    let child_stdout = child
        .stdout
        .take()
        .ok_or_else(|| FrsError::RemoteProcess("failed to open ssh stdout".to_string()))?;

    let mut writer = BufWriter::new(child_stdin);
    let mut reader = BufReader::new(child_stdout);

    write_frame(
        &mut writer,
        &Frame::Init {
            version: PROTOCOL_VERSION,
            options,
            manifest,
        },
    )?;

    let plan = match read_frame(&mut reader)? {
        Frame::Plan { plan } => plan,
        Frame::Error { message } => return Err(FrsError::Protocol(message)),
        other => {
            return Err(FrsError::Protocol(format!(
                "expected plan frame from receiver, got {other:?}"
            )))
        }
    };

    print_plan(&plan.stats, config.dry_run);

    if !config.dry_run {
        let mut bundle = Vec::new();
        for action in &plan.actions {
            if let PlanAction::TransferFile { path, .. } = action {
                let entry = source_entries.get(path.as_str()).ok_or_else(|| {
                    FrsError::Protocol(format!("receiver requested unknown file {path}"))
                })?;
                if entry.len <= config.small_file_threshold {
                    bundle.push(entry);
                    let pending_bytes: u64 = bundle.iter().map(|entry| entry.len).sum();
                    if bundle.len() >= 512 || pending_bytes >= 4 * 1024 * 1024 {
                        send_bundle(&source_root, &mut writer, &bundle, &config.compression)?;
                        bundle.clear();
                    }
                } else {
                    if !bundle.is_empty() {
                        send_bundle(&source_root, &mut writer, &bundle, &config.compression)?;
                        bundle.clear();
                    }
                    send_file(&source_root, &mut writer, entry)?;
                }
            }
            if let PlanAction::DeltaFile {
                path,
                block_size,
                signatures,
                ..
            } = action
            {
                if !bundle.is_empty() {
                    send_bundle(&source_root, &mut writer, &bundle, &config.compression)?;
                    bundle.clear();
                }
                let entry = source_entries.get(path.as_str()).ok_or_else(|| {
                    FrsError::Protocol(format!("receiver requested unknown delta file {path}"))
                })?;
                send_delta(
                    &source_root,
                    &mut writer,
                    entry,
                    *block_size,
                    signatures,
                    &config.compression,
                )?;
            }
        }
        if !bundle.is_empty() {
            send_bundle(&source_root, &mut writer, &bundle, &config.compression)?;
        }
    }

    write_frame(&mut writer, &Frame::End)?;
    writer
        .flush()
        .map_err(|err| FrsError::io("flush sender stream", err))?;

    let stats = match read_frame(&mut reader)? {
        Frame::Done { stats } => stats,
        Frame::Error { message } => return Err(FrsError::Protocol(message)),
        other => {
            return Err(FrsError::Protocol(format!(
                "expected done frame from receiver, got {other:?}"
            )))
        }
    };

    drop(writer);
    let status = child
        .wait()
        .map_err(|err| FrsError::io("wait for ssh process", err))?;
    if !status.success() {
        return Err(FrsError::RemoteProcess(format!(
            "ssh exited with status {status}"
        )));
    }

    eprintln!(
        "applied: {} file(s), {} remote copy file(s), {} dir(s), {} symlink(s), {} delete(s), {} byte(s), {} encoded byte(s)",
        stats.files_written,
        stats.remote_copies,
        stats.dirs_ensured,
        stats.symlinks_written,
        stats.deletes,
        stats.bytes_written,
        stats.encoded_bytes_read
    );

    Ok(())
}

fn send_bundle<W: Write>(
    source_root: &Path,
    writer: &mut W,
    entries: &[&ManifestEntry],
    compression: &CompressionMode,
) -> Result<()> {
    struct Prepared {
        file: BundleFile,
        bytes: Vec<u8>,
    }

    let mut prepared = Vec::with_capacity(entries.len());
    for entry in entries {
        if entry.kind != EntryKind::File {
            return Err(FrsError::Protocol(format!(
                "cannot bundle non-file entry {}",
                entry.path
            )));
        }
        let path = source_root.join(&entry.path);
        let mut bytes = Vec::new();
        File::open(&path)
            .map_err(|err| FrsError::io(format!("open {}", path.display()), err))?
            .read_to_end(&mut bytes)
            .map_err(|err| FrsError::io(format!("read {}", path.display()), err))?;
        if bytes.len() as u64 != entry.len {
            return Err(FrsError::Protocol(format!(
                "source file {} changed during bundling: read {} bytes, expected {}",
                path.display(),
                bytes.len(),
                entry.len
            )));
        }
        let (encoding, encoded) = encode_payload(&path, &bytes, compression)?;
        prepared.push(Prepared {
            file: BundleFile {
                header: TransferHeader {
                    path: entry.path.clone(),
                    len: entry.len,
                    mode: entry.mode,
                    mtime_sec: entry.mtime_sec,
                    mtime_nsec: entry.mtime_nsec,
                    checksum: entry.checksum.clone(),
                },
                encoded_len: encoded.len() as u64,
                encoding,
            },
            bytes: encoded,
        });
    }

    write_frame(
        writer,
        &Frame::Bundle {
            files: prepared.iter().map(|item| item.file.clone()).collect(),
        },
    )?;
    for item in prepared {
        writer
            .write_all(&item.bytes)
            .map_err(|err| FrsError::io(format!("send bundled {}", item.file.header.path), err))?;
    }
    Ok(())
}

fn effective_excludes(excludes: &[String]) -> Vec<String> {
    let mut effective = excludes.to_vec();
    effective.push(format!("{CACHE_DIR_NAME}/"));
    effective
}

fn send_file<W: Write>(source_root: &Path, writer: &mut W, entry: &ManifestEntry) -> Result<()> {
    if entry.kind != EntryKind::File {
        return Err(FrsError::Protocol(format!(
            "cannot send non-file entry {}",
            entry.path
        )));
    }

    let path = source_root.join(&entry.path);
    let mut file =
        File::open(&path).map_err(|err| FrsError::io(format!("open {}", path.display()), err))?;

    write_frame(
        writer,
        &Frame::File {
            header: TransferHeader {
                path: entry.path.clone(),
                len: entry.len,
                mode: entry.mode,
                mtime_sec: entry.mtime_sec,
                mtime_nsec: entry.mtime_nsec,
                checksum: entry.checksum.clone(),
            },
        },
    )?;

    let copied = io::copy(&mut file, writer)
        .map_err(|err| FrsError::io(format!("send {}", path.display()), err))?;
    if copied != entry.len {
        return Err(FrsError::Protocol(format!(
            "source file {} changed during transfer: sent {copied} bytes, expected {}",
            path.display(),
            entry.len
        )));
    }
    Ok(())
}

fn send_delta<W: Write>(
    source_root: &Path,
    writer: &mut W,
    entry: &ManifestEntry,
    block_size: u64,
    signatures: &[crate::model::BlockSignature],
    compression: &CompressionMode,
) -> Result<()> {
    if entry.kind != EntryKind::File {
        return Err(FrsError::Protocol(format!(
            "cannot delta non-file entry {}",
            entry.path
        )));
    }
    let path = source_root.join(&entry.path);
    let delta = build_delta(&path, block_size, signatures, compression)?;
    write_frame(
        writer,
        &Frame::Delta {
            header: TransferHeader {
                path: entry.path.clone(),
                len: entry.len,
                mode: entry.mode,
                mtime_sec: entry.mtime_sec,
                mtime_nsec: entry.mtime_nsec,
                checksum: entry.checksum.clone(),
            },
            base_path: entry.path.clone(),
            ops: delta.ops,
        },
    )?;
    for segment in delta.data_segments {
        writer
            .write_all(&segment)
            .map_err(|err| FrsError::io(format!("send delta {}", entry.path), err))?;
    }
    Ok(())
}

fn print_plan(stats: &crate::model::PlanStats, dry_run: bool) {
    let prefix = if dry_run { "dry-run plan" } else { "plan" };
    eprintln!(
        "{prefix}: {} file(s), {} delta file(s), {} remote copy file(s), {} byte(s), {} dir(s), {} symlink(s), {} delete(s), {} unchanged",
        stats.files_to_transfer,
        stats.delta_files,
        stats.remote_copies,
        stats.bytes_to_transfer,
        stats.dirs_to_create,
        stats.symlinks_to_create,
        stats.deletes,
        stats.unchanged
    );
}
