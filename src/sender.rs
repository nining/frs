use std::collections::{BTreeMap, VecDeque};
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};
use std::thread;

use crate::cache::MetadataCache;
use crate::delta::build_delta;
use crate::error::{FrsError, Result};
use crate::filter::PathFilter;
use crate::model::{
    BundleFile, CompressionMode, EntryKind, ManifestEntry, PlanAction, ProtocolFeatures,
    SyncOptions, TransferHeader, CACHE_DIR_NAME, MIN_PROTOCOL_VERSION, PROTOCOL_VERSION,
};
use crate::protocol::{read_frame, write_frame, Frame};
use crate::remote::{spawn_server, RemoteSpec, SshControl};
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
    pub transfer_window: usize,
    pub transfer_workers: usize,
    pub ssh_compression: bool,
    pub ssh_control_path: Option<String>,
    pub ssh_control_persist: String,
    pub ssh_args: Vec<String>,
    pub remote_program: String,
}

pub fn push(config: PushConfig) -> Result<()> {
    let remote = RemoteSpec::parse(&config.destination)?;
    let excludes = effective_excludes(&config.excludes);
    let filter = PathFilter::new(&excludes)?;
    let source_root = config.source.clone();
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

    let ssh_control = config.ssh_control_path.as_ref().map(|path| SshControl {
        path: path.clone(),
        persist: config.ssh_control_persist.clone(),
    });
    let mut child = spawn_server(
        &remote,
        &config.remote_program,
        &config.ssh_args,
        config.ssh_compression,
        ssh_control.as_ref(),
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
            min_version: MIN_PROTOCOL_VERSION,
            version: PROTOCOL_VERSION,
            features: ProtocolFeatures::current(),
            options,
            manifest,
        },
    )?;

    let plan = match read_frame(&mut reader)? {
        Frame::Plan {
            version,
            features,
            plan,
        } => {
            validate_negotiated_protocol(version, &features)?;
            plan
        }
        Frame::Error { message } => return Err(FrsError::Protocol(message)),
        other => {
            return Err(FrsError::Protocol(format!(
                "expected plan frame from receiver, got {other:?}"
            )))
        }
    };

    print_plan(&plan.stats, config.dry_run);

    if !config.dry_run {
        send_transfer_plan(
            &source_root,
            &mut writer,
            &plan.actions,
            &source_entries,
            &config,
        )?;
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

fn send_transfer_plan<W: Write>(
    source_root: &Path,
    writer: &mut W,
    actions: &[PlanAction],
    source_entries: &BTreeMap<String, ManifestEntry>,
    config: &PushConfig,
) -> Result<()> {
    let jobs = build_transfer_jobs(actions, source_entries, config.small_file_threshold)?;
    if jobs.is_empty() {
        return Ok(());
    }

    let (receiver, producer) = spawn_transfer_preparer(
        source_root.to_path_buf(),
        jobs.len(),
        jobs,
        config.compression.clone(),
        config.transfer_window,
        config.transfer_workers,
    );

    let mut next_index = 0_usize;
    let mut pending = BTreeMap::new();
    for _ in 0..producer.job_count {
        let (index, prepared) = receiver
            .recv()
            .map_err(|err| FrsError::Protocol(format!("transfer producer stopped: {err}")))??;
        pending.insert(index, prepared);
        while let Some(prepared) = pending.remove(&next_index) {
            write_prepared_transfer(source_root, writer, prepared)?;
            next_index += 1;
        }
    }

    producer.join()?;
    Ok(())
}

struct TransferProducer {
    job_count: usize,
    handles: Vec<thread::JoinHandle<()>>,
}

impl TransferProducer {
    fn join(self) -> Result<()> {
        for handle in self.handles {
            handle
                .join()
                .map_err(|_| FrsError::Protocol("transfer worker panicked".to_string()))?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
enum TransferJob {
    File {
        entry: ManifestEntry,
        offset: u64,
    },
    Bundle(Vec<ManifestEntry>),
    Delta {
        entry: ManifestEntry,
        block_size: u64,
        signatures: Vec<crate::model::BlockSignature>,
    },
}

#[derive(Debug)]
enum PreparedTransfer {
    File {
        entry: ManifestEntry,
        offset: u64,
    },
    Bundle {
        files: Vec<BundleFile>,
        segments: Vec<Vec<u8>>,
    },
    Delta {
        header: TransferHeader,
        base_path: String,
        ops: Vec<crate::model::DeltaOp>,
        segments: Vec<Vec<u8>>,
    },
}

fn spawn_transfer_preparer(
    source_root: PathBuf,
    job_count: usize,
    jobs: Vec<TransferJob>,
    compression: CompressionMode,
    transfer_window: usize,
    transfer_workers: usize,
) -> (
    Receiver<Result<(usize, PreparedTransfer)>>,
    TransferProducer,
) {
    let window = transfer_window.max(1);
    let (sender, receiver) = mpsc::sync_channel(window);
    let queue = Arc::new(Mutex::new(
        jobs.into_iter().enumerate().collect::<VecDeque<_>>(),
    ));
    let worker_count = transfer_workers.max(1).min(job_count.max(1));
    let mut handles = Vec::with_capacity(worker_count);

    for _ in 0..worker_count {
        let sender = sender.clone();
        let queue = Arc::clone(&queue);
        let source_root = source_root.clone();
        let compression = compression.clone();
        handles.push(thread::spawn(move || loop {
            let next = {
                let mut queue = queue.lock().expect("transfer queue poisoned");
                queue.pop_front()
            };
            let Some((index, job)) = next else {
                return;
            };

            let prepared = prepare_transfer_job(&source_root, job, &compression)
                .map(|prepared| (index, prepared));
            let should_stop = prepared.is_err();
            if sender.send(prepared).is_err() {
                return;
            }
            if should_stop {
                return;
            }
        }));
    }
    drop(sender);

    (receiver, TransferProducer { job_count, handles })
}

fn build_transfer_jobs(
    actions: &[PlanAction],
    source_entries: &BTreeMap<String, ManifestEntry>,
    small_file_threshold: u64,
) -> Result<Vec<TransferJob>> {
    let mut jobs = Vec::new();
    let mut bundle = Vec::new();

    for action in actions {
        match action {
            PlanAction::TransferFile {
                path,
                resume_offset,
                ..
            } => {
                let entry = source_entries.get(path.as_str()).ok_or_else(|| {
                    FrsError::Protocol(format!("receiver requested unknown file {path}"))
                })?;
                if entry.len <= small_file_threshold {
                    bundle.push(entry.clone());
                    let pending_bytes: u64 = bundle.iter().map(|entry| entry.len).sum();
                    if bundle.len() >= 512 || pending_bytes >= 4 * 1024 * 1024 {
                        jobs.push(TransferJob::Bundle(std::mem::take(&mut bundle)));
                    }
                } else {
                    flush_bundle_job(&mut jobs, &mut bundle);
                    jobs.push(TransferJob::File {
                        entry: entry.clone(),
                        offset: *resume_offset,
                    });
                }
            }
            PlanAction::DeltaFile {
                path,
                block_size,
                signatures,
                ..
            } => {
                flush_bundle_job(&mut jobs, &mut bundle);
                let entry = source_entries.get(path.as_str()).ok_or_else(|| {
                    FrsError::Protocol(format!("receiver requested unknown delta file {path}"))
                })?;
                jobs.push(TransferJob::Delta {
                    entry: entry.clone(),
                    block_size: *block_size,
                    signatures: signatures.clone(),
                });
            }
            PlanAction::EnsureDir { .. }
            | PlanAction::CreateSymlink { .. }
            | PlanAction::Delete { .. }
            | PlanAction::CopyRemote { .. } => {}
        }
    }

    flush_bundle_job(&mut jobs, &mut bundle);
    Ok(jobs)
}

fn flush_bundle_job(jobs: &mut Vec<TransferJob>, bundle: &mut Vec<ManifestEntry>) {
    if !bundle.is_empty() {
        jobs.push(TransferJob::Bundle(std::mem::take(bundle)));
    }
}

fn prepare_transfer_job(
    source_root: &Path,
    job: TransferJob,
    compression: &CompressionMode,
) -> Result<PreparedTransfer> {
    match job {
        TransferJob::File { entry, offset } => Ok(PreparedTransfer::File { entry, offset }),
        TransferJob::Bundle(entries) => prepare_bundle(source_root, &entries, compression),
        TransferJob::Delta {
            entry,
            block_size,
            signatures,
        } => prepare_delta(source_root, &entry, block_size, &signatures, compression),
    }
}

fn write_prepared_transfer<W: Write>(
    source_root: &Path,
    writer: &mut W,
    prepared: PreparedTransfer,
) -> Result<()> {
    match prepared {
        PreparedTransfer::File { entry, offset } => send_file(source_root, writer, &entry, offset),
        PreparedTransfer::Bundle { files, segments } => {
            write_frame(writer, &Frame::Bundle { files })?;
            for segment in segments {
                writer
                    .write_all(&segment)
                    .map_err(|err| FrsError::io("send bundled segment", err))?;
            }
            Ok(())
        }
        PreparedTransfer::Delta {
            header,
            base_path,
            ops,
            segments,
        } => {
            write_frame(
                writer,
                &Frame::Delta {
                    header,
                    base_path,
                    ops,
                },
            )?;
            for segment in segments {
                writer
                    .write_all(&segment)
                    .map_err(|err| FrsError::io("send delta segment", err))?;
            }
            Ok(())
        }
    }
}

fn prepare_bundle(
    source_root: &Path,
    entries: &[ManifestEntry],
    compression: &CompressionMode,
) -> Result<PreparedTransfer> {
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
                    offset: 0,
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

    Ok(PreparedTransfer::Bundle {
        files: prepared.iter().map(|item| item.file.clone()).collect(),
        segments: prepared.into_iter().map(|item| item.bytes).collect(),
    })
}

fn effective_excludes(excludes: &[String]) -> Vec<String> {
    let mut effective = excludes.to_vec();
    effective.push(format!("{CACHE_DIR_NAME}/"));
    effective
}

fn validate_negotiated_protocol(version: u32, features: &ProtocolFeatures) -> Result<()> {
    if !(MIN_PROTOCOL_VERSION..=PROTOCOL_VERSION).contains(&version) {
        return Err(FrsError::Protocol(format!(
            "receiver selected incompatible protocol version {version}; sender supports {MIN_PROTOCOL_VERSION}..{PROTOCOL_VERSION}"
        )));
    }
    if !features.bundles
        || !features.compression
        || !features.deltas
        || !features.remote_copies
        || !features.resume_offsets
    {
        return Err(FrsError::Protocol(
            "receiver did not negotiate required protocol features".to_string(),
        ));
    }
    Ok(())
}

fn send_file<W: Write>(
    source_root: &Path,
    writer: &mut W,
    entry: &ManifestEntry,
    offset: u64,
) -> Result<()> {
    if entry.kind != EntryKind::File {
        return Err(FrsError::Protocol(format!(
            "cannot send non-file entry {}",
            entry.path
        )));
    }
    if offset > entry.len {
        return Err(FrsError::Protocol(format!(
            "resume offset {offset} exceeds file length {} for {}",
            entry.len, entry.path
        )));
    }

    let path = source_root.join(&entry.path);
    let mut file =
        File::open(&path).map_err(|err| FrsError::io(format!("open {}", path.display()), err))?;
    use std::io::{Seek, SeekFrom};
    file.seek(SeekFrom::Start(offset))
        .map_err(|err| FrsError::io(format!("seek {}", path.display()), err))?;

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
    )?;

    let copied = io::copy(&mut file, writer)
        .map_err(|err| FrsError::io(format!("send {}", path.display()), err))?;
    let expected = entry.len - offset;
    if copied != expected {
        return Err(FrsError::Protocol(format!(
            "source file {} changed during transfer: sent {copied} bytes, expected {expected}",
            path.display()
        )));
    }
    Ok(())
}

fn prepare_delta(
    source_root: &Path,
    entry: &ManifestEntry,
    block_size: u64,
    signatures: &[crate::model::BlockSignature],
    compression: &CompressionMode,
) -> Result<PreparedTransfer> {
    if entry.kind != EntryKind::File {
        return Err(FrsError::Protocol(format!(
            "cannot delta non-file entry {}",
            entry.path
        )));
    }
    let path = source_root.join(&entry.path);
    let delta = build_delta(&path, block_size, signatures, compression)?;
    Ok(PreparedTransfer::Delta {
        header: TransferHeader {
            path: entry.path.clone(),
            len: entry.len,
            offset: 0,
            mode: entry.mode,
            mtime_sec: entry.mtime_sec,
            mtime_nsec: entry.mtime_nsec,
            checksum: entry.checksum.clone(),
        },
        base_path: entry.path.clone(),
        ops: delta.ops,
        segments: delta.data_segments,
    })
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

#[cfg(test)]
mod tests {
    use super::{build_transfer_jobs, TransferJob};
    use crate::model::{EntryKind, ManifestEntry, PlanAction};
    use std::collections::BTreeMap;

    #[test]
    fn transfer_jobs_group_small_files_and_keep_large_files_streaming() {
        let small = entry("small.txt", 10);
        let large = entry("large.bin", 10_000);
        let entries = BTreeMap::from([
            (small.path.clone(), small.clone()),
            (large.path.clone(), large.clone()),
        ]);
        let actions = vec![
            PlanAction::TransferFile {
                path: small.path.clone(),
                len: small.len,
                resume_offset: 0,
            },
            PlanAction::TransferFile {
                path: large.path.clone(),
                len: large.len,
                resume_offset: 0,
            },
        ];

        let jobs = build_transfer_jobs(&actions, &entries, 1024).unwrap();

        assert!(
            matches!(jobs.as_slice(), [TransferJob::Bundle(files), TransferJob::File { entry, offset }] if files.len() == 1 && entry.path == "large.bin" && *offset == 0)
        );
    }

    #[test]
    fn transfer_preparer_preserves_job_indexes() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.txt"), b"a").unwrap();
        std::fs::write(dir.path().join("b.txt"), b"b").unwrap();
        let jobs = vec![
            TransferJob::File {
                entry: entry("a.txt", 1),
                offset: 0,
            },
            TransferJob::File {
                entry: entry("b.txt", 1),
                offset: 0,
            },
        ];

        let (receiver, producer) = super::spawn_transfer_preparer(
            dir.path().to_path_buf(),
            jobs.len(),
            jobs,
            crate::model::CompressionMode::Off,
            2,
            2,
        );
        let mut indexes = Vec::new();
        for _ in 0..producer.job_count {
            let (index, _) = receiver.recv().unwrap().unwrap();
            indexes.push(index);
        }
        producer.join().unwrap();
        indexes.sort_unstable();
        assert_eq!(indexes, vec![0, 1]);
    }

    fn entry(path: &str, len: u64) -> ManifestEntry {
        ManifestEntry {
            path: path.to_string(),
            kind: EntryKind::File,
            len,
            mode: 0o644,
            mtime_sec: 1,
            mtime_nsec: 0,
            dev: 1,
            ino: len,
            checksum: Some(format!("checksum-{path}")),
            link_target: None,
        }
    }
}
