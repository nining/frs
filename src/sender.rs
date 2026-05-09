use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};

use crate::cache::MetadataCache;
use crate::error::{FrsError, Result};
use crate::filter::PathFilter;
use crate::model::{
    EntryKind, ManifestEntry, PlanAction, SyncOptions, TransferHeader, CACHE_DIR_NAME,
    PROTOCOL_VERSION,
};
use crate::protocol::{read_frame, write_frame, Frame};
use crate::remote::{spawn_server, RemoteSpec};
use crate::scan::{scan_directory, ScanOptions};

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
        for action in &plan.actions {
            if let PlanAction::TransferFile { path, .. } = action {
                let entry = source_entries.get(path.as_str()).ok_or_else(|| {
                    FrsError::Protocol(format!("receiver requested unknown file {path}"))
                })?;
                send_file(&source_root, &mut writer, entry)?;
            }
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
        "applied: {} file(s), {} dir(s), {} symlink(s), {} delete(s), {} byte(s)",
        stats.files_written,
        stats.dirs_ensured,
        stats.symlinks_written,
        stats.deletes,
        stats.bytes_written
    );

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

fn print_plan(stats: &crate::model::PlanStats, dry_run: bool) {
    let prefix = if dry_run { "dry-run plan" } else { "plan" };
    eprintln!(
        "{prefix}: {} file(s), {} byte(s), {} dir(s), {} symlink(s), {} delete(s), {} unchanged",
        stats.files_to_transfer,
        stats.bytes_to_transfer,
        stats.dirs_to_create,
        stats.symlinks_to_create,
        stats.deletes,
        stats.unchanged
    );
}
