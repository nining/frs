use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::{Path, PathBuf};

use filetime::{set_file_mtime, FileTime};

use crate::cache::MetadataCache;
use crate::delta::{apply_delta, build_signatures};
use crate::error::{FrsError, Result};
use crate::filter::PathFilter;
use crate::model::{
    validate_relative_path, ApplyStats, BundleFile, EntryKind, Manifest, PlanAction,
    ProtocolFeatures, SyncOptions, SyncPlan, TransferHeader, CACHE_DIR_NAME, MIN_PROTOCOL_VERSION,
    PROTOCOL_VERSION,
};
use crate::planner::build_plan;
use crate::protocol::{read_frame, write_frame, Frame};
use crate::scan::{hash_file, scan_directory, ScanOptions};
use crate::transfer::decode_payload;

pub fn serve_stdio() -> Result<()> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let reader = BufReader::new(stdin.lock());
    let writer = BufWriter::new(stdout.lock());
    run_server_with_io(reader, writer)
}

pub fn run_server_with_io<R: BufRead, W: Write>(mut reader: R, mut writer: W) -> Result<()> {
    match run_server_inner(&mut reader, &mut writer) {
        Ok(()) => Ok(()),
        Err(err) => {
            let _ = write_frame(
                &mut writer,
                &Frame::Error {
                    message: err.to_string(),
                },
            );
            Err(err)
        }
    }
}

fn run_server_inner<R: BufRead, W: Write>(reader: &mut R, writer: &mut W) -> Result<()> {
    let init = read_frame(reader)?;
    let Frame::Init {
        min_version,
        version,
        features,
        options,
        manifest,
    } = init
    else {
        return Err(FrsError::Protocol(
            "first receiver frame must be init".to_string(),
        ));
    };

    let negotiated_features = negotiate_protocol(min_version, version, &features)?;

    let filter = PathFilter::new(&options.excludes)?;
    let dest_root = PathBuf::from(&options.dest_root);
    let mut cache = if let Some(cache_db) = &options.cache_db {
        Some(MetadataCache::open(PathBuf::from(cache_db))?)
    } else {
        None
    };
    if !options.dry_run {
        fs::create_dir_all(&dest_root).map_err(|err| {
            FrsError::io(
                format!("create destination root {}", dest_root.display()),
                err,
            )
        })?;
    }

    let dest_manifest = {
        let cache_ref = cache.as_ref();
        scan_directory(
            &dest_root,
            &ScanOptions {
                checksum: options.checksum,
                filter: &filter,
                missing_root_is_empty: true,
                cache: cache_ref,
            },
        )?
    };
    if let Some(cache) = cache.as_mut() {
        cache.replace_manifest(&dest_manifest)?;
    }
    let mut plan = build_plan(&manifest, &dest_manifest, &options);
    populate_resume_offsets(&mut plan, &dest_root, &manifest)?;
    populate_delta_signatures(&mut plan, &dest_root)?;

    write_frame(
        writer,
        &Frame::Plan {
            version: PROTOCOL_VERSION,
            features: negotiated_features,
            plan: plan.clone(),
        },
    )?;

    let mut applier = ReceiverApplier::new(dest_root, options, plan, cache);
    applier.prepare()?;

    loop {
        match read_frame(reader)? {
            Frame::File { header } => {
                applier.receive_file(reader, &header)?;
            }
            Frame::Bundle { files } => {
                applier.receive_bundle(reader, &files)?;
            }
            Frame::Delta {
                header,
                base_path,
                ops,
            } => {
                applier.receive_delta(reader, &header, &base_path, &ops)?;
            }
            Frame::End => {
                let stats = applier.finish()?;
                write_frame(writer, &Frame::Done { stats })?;
                return Ok(());
            }
            Frame::Error { message } => {
                return Err(FrsError::Protocol(format!(
                    "sender returned error frame: {message}"
                )));
            }
            other => {
                return Err(FrsError::Protocol(format!(
                    "unexpected receiver frame after plan: {other:?}"
                )));
            }
        }
    }
}

struct ReceiverApplier {
    root: PathBuf,
    options: SyncOptions,
    plan: SyncPlan,
    expected_files: BTreeSet<String>,
    received_files: BTreeSet<String>,
    stats: ApplyStats,
    temp_counter: u64,
    cache: Option<MetadataCache>,
}

impl ReceiverApplier {
    fn new(
        root: PathBuf,
        options: SyncOptions,
        plan: SyncPlan,
        cache: Option<MetadataCache>,
    ) -> Self {
        let expected_files = plan
            .actions
            .iter()
            .filter_map(|action| match action {
                PlanAction::TransferFile { path, .. } => Some(path.clone()),
                PlanAction::DeltaFile { path, .. } => Some(path.clone()),
                _ => None,
            })
            .collect();

        Self {
            root,
            options,
            plan,
            expected_files,
            received_files: BTreeSet::new(),
            stats: ApplyStats::default(),
            temp_counter: 0,
            cache,
        }
    }

    fn prepare(&mut self) -> Result<()> {
        if self.options.dry_run {
            return Ok(());
        }

        self.ensure_dirs()?;
        let deferred_deletes = self.apply_deletes()?;
        self.apply_remote_copies()?;
        self.apply_deferred_deletes(&deferred_deletes)?;
        self.create_symlinks()?;
        Ok(())
    }

    fn apply_deletes(&mut self) -> Result<Vec<(String, EntryKind)>> {
        let copy_sources: Vec<String> = self
            .plan
            .actions
            .iter()
            .filter_map(|action| match action {
                PlanAction::CopyRemote { from_path, .. } => Some(from_path.clone()),
                _ => None,
            })
            .collect();
        let mut deletes: Vec<_> = self
            .plan
            .actions
            .iter()
            .filter_map(|action| match action {
                PlanAction::Delete { path, entry_kind } => Some((path.clone(), entry_kind.clone())),
                _ => None,
            })
            .collect();
        let mut deferred = Vec::new();

        deletes.sort_by(|left, right| {
            let left_depth = left.0.matches('/').count();
            let right_depth = right.0.matches('/').count();
            right_depth
                .cmp(&left_depth)
                .then_with(|| right.0.cmp(&left.0))
        });

        for (path, entry_kind) in deletes {
            if copy_sources
                .iter()
                .any(|source| source == &path || source.starts_with(&format!("{path}/")))
            {
                deferred.push((path, entry_kind));
            } else {
                self.delete_path(&path, &entry_kind)?;
            }
        }

        Ok(deferred)
    }

    fn apply_deferred_deletes(&mut self, deletes: &[(String, EntryKind)]) -> Result<()> {
        for (path, entry_kind) in deletes {
            self.delete_path(path, entry_kind)?;
        }
        Ok(())
    }

    fn delete_path(&mut self, path: &str, entry_kind: &EntryKind) -> Result<()> {
        let full_path = self.destination_path(path)?;
        match entry_kind {
            EntryKind::Directory => {
                if full_path.exists() {
                    fs::remove_dir_all(&full_path).map_err(|err| {
                        FrsError::io(format!("delete directory {}", full_path.display()), err)
                    })?;
                    if let Some(cache) = self.cache.as_mut() {
                        cache.remove_path_tree(path)?;
                    }
                    self.stats.deletes += 1;
                }
            }
            EntryKind::File | EntryKind::Symlink => {
                if fs::symlink_metadata(&full_path).is_ok() {
                    fs::remove_file(&full_path).map_err(|err| {
                        FrsError::io(format!("delete file {}", full_path.display()), err)
                    })?;
                    if let Some(cache) = self.cache.as_mut() {
                        cache.remove_path_tree(path)?;
                    }
                    self.stats.deletes += 1;
                }
            }
        }

        Ok(())
    }

    fn ensure_dirs(&mut self) -> Result<()> {
        let dirs: Vec<_> = self
            .plan
            .actions
            .iter()
            .filter_map(|action| match action {
                PlanAction::EnsureDir {
                    path,
                    mode,
                    mtime_sec,
                    mtime_nsec,
                } => Some((path.clone(), *mode, *mtime_sec, *mtime_nsec)),
                _ => None,
            })
            .collect();

        for (path, mode, _mtime_sec, _mtime_nsec) in dirs {
            let full_path = self.destination_path(&path)?;
            fs::create_dir_all(&full_path).map_err(|err| {
                FrsError::io(format!("create directory {}", full_path.display()), err)
            })?;
            if self.options.preserve_mode {
                set_mode(&full_path, mode)?;
            }
            if let Some(cache) = self.cache.as_mut() {
                cache.record_filesystem_path(&self.root, &path, None)?;
            }
            self.stats.dirs_ensured += 1;
        }

        Ok(())
    }

    fn apply_remote_copies(&mut self) -> Result<()> {
        let copies: Vec<_> = self
            .plan
            .actions
            .iter()
            .filter_map(|action| match action {
                PlanAction::CopyRemote {
                    path,
                    from_path,
                    len,
                    mode,
                    mtime_sec,
                    mtime_nsec,
                    checksum,
                } => Some((
                    path.clone(),
                    from_path.clone(),
                    *len,
                    *mode,
                    *mtime_sec,
                    *mtime_nsec,
                    checksum.clone(),
                )),
                _ => None,
            })
            .collect();

        for (path, from_path, len, mode, mtime_sec, mtime_nsec, checksum) in copies {
            validate_relative_path(&path)?;
            validate_relative_path(&from_path)?;
            let source_path = self.destination_path(&from_path)?;
            let dest_path = self.destination_path(&path)?;
            if let Some(parent) = dest_path.parent() {
                fs::create_dir_all(parent).map_err(|err| {
                    FrsError::io(format!("create parent {}", parent.display()), err)
                })?;
            }

            let temp_path = self.next_temp_path(&dest_path);
            let copied = fs::copy(&source_path, &temp_path).map_err(|err| {
                FrsError::io(
                    format!("copy {} to {}", source_path.display(), temp_path.display()),
                    err,
                )
            })?;
            if copied != len {
                let _ = fs::remove_file(&temp_path);
                return Err(FrsError::Protocol(format!(
                    "remote copy {} wrote {copied} bytes, expected {len}",
                    path
                )));
            }
            if let Some(expected) = &checksum {
                let actual = hash_file(&temp_path)?;
                if &actual != expected {
                    let _ = fs::remove_file(&temp_path);
                    return Err(FrsError::Protocol(format!(
                        "checksum mismatch for remote copy {}: expected {expected}, got {actual}",
                        path
                    )));
                }
            }
            if self.options.preserve_mode {
                set_mode(&temp_path, mode)?;
            }
            if self.options.preserve_times {
                set_mtime(&temp_path, mtime_sec, mtime_nsec)?;
            }
            fs::rename(&temp_path, &dest_path).map_err(|err| {
                FrsError::io(
                    format!("rename {} to {}", temp_path.display(), dest_path.display()),
                    err,
                )
            })?;
            if let Some(cache) = self.cache.as_mut() {
                cache.record_filesystem_path(&self.root, &path, checksum)?;
            }
            self.stats.remote_copies += 1;
            self.stats.files_written += 1;
            self.stats.bytes_written += len;
        }

        Ok(())
    }

    fn create_symlinks(&mut self) -> Result<()> {
        let symlinks: Vec<_> = self
            .plan
            .actions
            .iter()
            .filter_map(|action| match action {
                PlanAction::CreateSymlink { path, target } => Some((path.clone(), target.clone())),
                _ => None,
            })
            .collect();

        for (path, target) in symlinks {
            let full_path = self.destination_path(&path)?;
            if let Some(parent) = full_path.parent() {
                fs::create_dir_all(parent).map_err(|err| {
                    FrsError::io(format!("create parent {}", parent.display()), err)
                })?;
            }
            if fs::symlink_metadata(&full_path).is_ok() {
                fs::remove_file(&full_path).map_err(|err| {
                    FrsError::io(format!("replace symlink {}", full_path.display()), err)
                })?;
            }
            symlink(&target, &full_path).map_err(|err| {
                FrsError::io(format!("create symlink {}", full_path.display()), err)
            })?;
            if let Some(cache) = self.cache.as_mut() {
                cache.record_filesystem_path(&self.root, &path, None)?;
            }
            self.stats.symlinks_written += 1;
        }

        Ok(())
    }

    fn receive_file<R: Read>(&mut self, reader: &mut R, header: &TransferHeader) -> Result<()> {
        self.claim_file(header)?;
        if header.offset > header.len {
            return Err(FrsError::Protocol(format!(
                "file {} resume offset {} exceeds length {}",
                header.path, header.offset, header.len
            )));
        }

        let dest_path = self.destination_path(&header.path)?;
        if let Some(parent) = dest_path.parent() {
            fs::create_dir_all(parent)
                .map_err(|err| FrsError::io(format!("create parent {}", parent.display()), err))?;
        }

        let temp_path = self.partial_or_temp_path(&dest_path, header)?;
        if let Some(parent) = temp_path.parent() {
            fs::create_dir_all(parent)
                .map_err(|err| FrsError::io(format!("create parent {}", parent.display()), err))?;
        }
        let mut open_options = OpenOptions::new();
        open_options.write(true).create(true);
        if header.offset == 0 {
            open_options.truncate(true);
        } else {
            let partial_len = fs::metadata(&temp_path)
                .map_err(|err| FrsError::io(format!("read partial {}", temp_path.display()), err))?
                .len();
            if partial_len != header.offset {
                return Err(FrsError::Protocol(format!(
                    "partial {} length was {}, expected resume offset {}",
                    temp_path.display(),
                    partial_len,
                    header.offset
                )));
            }
            open_options.append(true);
        }
        let mut temp_file = open_options.open(&temp_path).map_err(|err| {
            FrsError::io(format!("open partial file {}", temp_path.display()), err)
        })?;

        let expected_payload = header.len - header.offset;
        let copied = io::copy(&mut reader.take(expected_payload), &mut temp_file)
            .map_err(|err| FrsError::io(format!("receive file {}", header.path), err))?;
        if copied != expected_payload {
            return Err(FrsError::Protocol(format!(
                "file {} ended after {copied} bytes, expected {expected_payload}",
                header.path
            )));
        }
        temp_file
            .sync_all()
            .map_err(|err| FrsError::io(format!("sync temp file {}", temp_path.display()), err))?;
        drop(temp_file);

        if let Some(expected) = &header.checksum {
            let actual = hash_file(&temp_path)?;
            if &actual != expected {
                let _ = fs::remove_file(&temp_path);
                return Err(FrsError::Protocol(format!(
                    "checksum mismatch for {}: expected {expected}, got {actual}",
                    header.path
                )));
            }
        }

        if self.options.preserve_mode {
            set_mode(&temp_path, header.mode)?;
        }
        if self.options.preserve_times {
            set_mtime(&temp_path, header.mtime_sec, header.mtime_nsec)?;
        }

        fs::rename(&temp_path, &dest_path).map_err(|err| {
            FrsError::io(
                format!("rename {} to {}", temp_path.display(), dest_path.display()),
                err,
            )
        })?;

        if let Some(cache) = self.cache.as_mut() {
            cache.record_filesystem_path(&self.root, &header.path, header.checksum.clone())?;
        }
        self.stats.encoded_bytes_read += expected_payload;
        self.stats.files_written += 1;
        self.stats.bytes_written += header.len;
        Ok(())
    }

    fn receive_bundle<R: Read>(&mut self, reader: &mut R, files: &[BundleFile]) -> Result<()> {
        for file in files {
            let mut encoded = vec![0_u8; file.encoded_len as usize];
            reader.read_exact(&mut encoded).map_err(|err| {
                FrsError::io(format!("receive bundled {}", file.header.path), err)
            })?;
            let decoded = decode_payload(&file.encoding, encoded, file.header.len)?;
            self.receive_file_bytes(&file.header, &decoded)?;
            self.stats.encoded_bytes_read += file.encoded_len;
        }
        Ok(())
    }

    fn receive_file_bytes(&mut self, header: &TransferHeader, bytes: &[u8]) -> Result<()> {
        self.claim_file(header)?;
        if bytes.len() as u64 != header.len {
            return Err(FrsError::Protocol(format!(
                "file {} bundle length was {}, expected {}",
                header.path,
                bytes.len(),
                header.len
            )));
        }

        let dest_path = self.destination_path(&header.path)?;
        if let Some(parent) = dest_path.parent() {
            fs::create_dir_all(parent)
                .map_err(|err| FrsError::io(format!("create parent {}", parent.display()), err))?;
        }

        let temp_path = self.next_temp_path(&dest_path);
        let mut temp_file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp_path)
            .map_err(|err| {
                FrsError::io(format!("create temp file {}", temp_path.display()), err)
            })?;

        temp_file
            .write_all(bytes)
            .map_err(|err| FrsError::io(format!("write bundled {}", header.path), err))?;
        temp_file
            .sync_all()
            .map_err(|err| FrsError::io(format!("sync temp file {}", temp_path.display()), err))?;
        drop(temp_file);

        if let Some(expected) = &header.checksum {
            let actual = hash_file(&temp_path)?;
            if &actual != expected {
                let _ = fs::remove_file(&temp_path);
                return Err(FrsError::Protocol(format!(
                    "checksum mismatch for {}: expected {expected}, got {actual}",
                    header.path
                )));
            }
        }

        if self.options.preserve_mode {
            set_mode(&temp_path, header.mode)?;
        }
        if self.options.preserve_times {
            set_mtime(&temp_path, header.mtime_sec, header.mtime_nsec)?;
        }

        fs::rename(&temp_path, &dest_path).map_err(|err| {
            FrsError::io(
                format!("rename {} to {}", temp_path.display(), dest_path.display()),
                err,
            )
        })?;

        if let Some(cache) = self.cache.as_mut() {
            cache.record_filesystem_path(&self.root, &header.path, header.checksum.clone())?;
        }
        self.stats.files_written += 1;
        self.stats.bytes_written += header.len;
        Ok(())
    }

    fn receive_delta<R: Read>(
        &mut self,
        reader: &mut R,
        header: &TransferHeader,
        base_path: &str,
        ops: &[crate::model::DeltaOp],
    ) -> Result<()> {
        self.claim_file(header)?;
        validate_relative_path(base_path)?;

        let dest_path = self.destination_path(&header.path)?;
        let base_full_path = self.destination_path(base_path)?;
        if let Some(parent) = dest_path.parent() {
            fs::create_dir_all(parent)
                .map_err(|err| FrsError::io(format!("create parent {}", parent.display()), err))?;
        }

        let temp_path = self.next_temp_path(&dest_path);
        let mut temp_file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp_path)
            .map_err(|err| {
                FrsError::io(format!("create temp file {}", temp_path.display()), err)
            })?;
        let (decoded, encoded) = apply_delta(reader, &base_full_path, &mut temp_file, ops)?;
        if decoded != header.len {
            return Err(FrsError::Protocol(format!(
                "delta reconstructed {} bytes for {}, expected {}",
                decoded, header.path, header.len
            )));
        }
        temp_file
            .sync_all()
            .map_err(|err| FrsError::io(format!("sync temp file {}", temp_path.display()), err))?;
        drop(temp_file);

        if let Some(expected) = &header.checksum {
            let actual = hash_file(&temp_path)?;
            if &actual != expected {
                let _ = fs::remove_file(&temp_path);
                return Err(FrsError::Protocol(format!(
                    "checksum mismatch for {}: expected {expected}, got {actual}",
                    header.path
                )));
            }
        }

        if self.options.preserve_mode {
            set_mode(&temp_path, header.mode)?;
        }
        if self.options.preserve_times {
            set_mtime(&temp_path, header.mtime_sec, header.mtime_nsec)?;
        }

        fs::rename(&temp_path, &dest_path).map_err(|err| {
            FrsError::io(
                format!("rename {} to {}", temp_path.display(), dest_path.display()),
                err,
            )
        })?;

        if let Some(cache) = self.cache.as_mut() {
            cache.record_filesystem_path(&self.root, &header.path, header.checksum.clone())?;
        }
        self.stats.encoded_bytes_read += encoded;
        self.stats.files_written += 1;
        self.stats.bytes_written += header.len;
        Ok(())
    }

    fn claim_file(&mut self, header: &TransferHeader) -> Result<()> {
        validate_relative_path(&header.path)?;

        if self.options.dry_run {
            return Err(FrsError::Protocol(format!(
                "sender sent file {} during dry-run",
                header.path
            )));
        }

        if !self.expected_files.contains(&header.path) {
            return Err(FrsError::Protocol(format!(
                "unexpected file payload for {}",
                header.path
            )));
        }
        if !self.received_files.insert(header.path.clone()) {
            return Err(FrsError::Protocol(format!(
                "duplicate file payload for {}",
                header.path
            )));
        }
        Ok(())
    }

    fn finish(self) -> Result<ApplyStats> {
        if !self.options.dry_run && self.received_files != self.expected_files {
            let missing: Vec<_> = self
                .expected_files
                .difference(&self.received_files)
                .cloned()
                .collect();
            return Err(FrsError::Protocol(format!(
                "sender omitted {} planned file payload(s): {}",
                missing.len(),
                missing.join(", ")
            )));
        }

        if !self.options.dry_run && self.options.preserve_times {
            self.restore_dir_times()?;
        }

        Ok(self.stats)
    }

    fn restore_dir_times(&self) -> Result<()> {
        let mut dirs: Vec<_> = self
            .plan
            .actions
            .iter()
            .filter_map(|action| match action {
                PlanAction::EnsureDir {
                    path,
                    mtime_sec,
                    mtime_nsec,
                    ..
                } => Some((path.as_str(), *mtime_sec, *mtime_nsec)),
                _ => None,
            })
            .collect();
        dirs.sort_by(|left, right| {
            let left_depth = left.0.matches('/').count();
            let right_depth = right.0.matches('/').count();
            right_depth.cmp(&left_depth)
        });

        for (path, mtime_sec, mtime_nsec) in dirs {
            let full_path = self.destination_path(path)?;
            set_mtime(&full_path, mtime_sec, mtime_nsec)?;
        }

        Ok(())
    }

    fn destination_path(&self, relative: &str) -> Result<PathBuf> {
        validate_relative_path(relative)?;
        Ok(self.root.join(relative))
    }

    fn next_temp_path(&mut self, dest_path: &Path) -> PathBuf {
        self.temp_counter += 1;
        let parent = dest_path.parent().unwrap_or(&self.root);
        let name = dest_path
            .file_name()
            .and_then(|value| value.to_str())
            .unwrap_or("file");
        parent.join(format!(
            ".{name}.frs-tmp-{}-{}",
            std::process::id(),
            self.temp_counter
        ))
    }

    fn partial_or_temp_path(
        &mut self,
        dest_path: &Path,
        header: &TransferHeader,
    ) -> Result<PathBuf> {
        if let Some(checksum) = &header.checksum {
            Ok(partial_path(&self.root, &header.path, checksum))
        } else {
            Ok(self.next_temp_path(dest_path))
        }
    }
}

fn set_mode(path: &Path, mode: u32) -> Result<()> {
    fs::set_permissions(path, fs::Permissions::from_mode(mode))
        .map_err(|err| FrsError::io(format!("set mode {:o} on {}", mode, path.display()), err))
}

fn set_mtime(path: &Path, sec: i64, nsec: u32) -> Result<()> {
    set_file_mtime(path, FileTime::from_unix_time(sec, nsec))
        .map_err(|err| FrsError::io(format!("set mtime on {}", path.display()), err))
}

fn populate_delta_signatures(plan: &mut SyncPlan, root: &Path) -> Result<()> {
    for action in &mut plan.actions {
        if let PlanAction::DeltaFile {
            path,
            block_size,
            signatures,
            ..
        } = action
        {
            validate_relative_path(path)?;
            *signatures = build_signatures(&root.join(path), *block_size)?;
        }
    }
    Ok(())
}

fn negotiate_protocol(
    sender_min: u32,
    sender_version: u32,
    sender_features: &ProtocolFeatures,
) -> Result<ProtocolFeatures> {
    if sender_min > sender_version {
        return Err(FrsError::Protocol(format!(
            "invalid sender protocol range {sender_min}..{sender_version}"
        )));
    }
    if sender_version < MIN_PROTOCOL_VERSION || sender_min > PROTOCOL_VERSION {
        return Err(FrsError::Protocol(format!(
            "incompatible protocol range: sender {sender_min}..{sender_version}, receiver {MIN_PROTOCOL_VERSION}..{PROTOCOL_VERSION}"
        )));
    }

    let features = sender_features.negotiate(&ProtocolFeatures::current());
    if !features.bundles
        || !features.compression
        || !features.deltas
        || !features.remote_copies
        || !features.resume_offsets
    {
        return Err(FrsError::Protocol(
            "sender does not support required protocol features".to_string(),
        ));
    }

    Ok(features)
}

fn populate_resume_offsets(plan: &mut SyncPlan, root: &Path, source: &Manifest) -> Result<()> {
    let source_by_path = source.by_path();
    for action in &mut plan.actions {
        if let PlanAction::TransferFile {
            path,
            len,
            resume_offset,
        } = action
        {
            *resume_offset = 0;
            validate_relative_path(path)?;
            let Some(checksum) = source_by_path
                .get(path.as_str())
                .and_then(|entry| entry.checksum.as_deref())
            else {
                continue;
            };
            let partial = partial_path(root, path, checksum);
            let Ok(metadata) = fs::metadata(&partial) else {
                continue;
            };
            if metadata.is_file() {
                *resume_offset = metadata.len().min(*len);
            }
        }
    }

    plan.stats.bytes_to_transfer = plan
        .actions
        .iter()
        .map(|action| match action {
            PlanAction::TransferFile {
                len, resume_offset, ..
            } => len.saturating_sub(*resume_offset),
            PlanAction::DeltaFile { len, .. } => *len,
            _ => 0,
        })
        .sum();
    Ok(())
}

fn partial_path(root: &Path, relative: &str, checksum: &str) -> PathBuf {
    let path_hash = blake3::hash(relative.as_bytes()).to_hex().to_string();
    let checksum_prefix = checksum.get(..16).unwrap_or(checksum);
    root.join(CACHE_DIR_NAME)
        .join("partials")
        .join(format!("{path_hash}-{checksum_prefix}.part"))
}

#[cfg(test)]
mod tests {
    use super::negotiate_protocol;
    use crate::model::{ProtocolFeatures, PROTOCOL_VERSION};

    #[test]
    fn rejects_incompatible_protocol_range() {
        let err = negotiate_protocol(
            PROTOCOL_VERSION + 1,
            PROTOCOL_VERSION + 2,
            &ProtocolFeatures::current(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("incompatible protocol range"));
    }

    #[test]
    fn rejects_missing_required_feature() {
        let mut features = ProtocolFeatures::current();
        features.deltas = false;
        let err = negotiate_protocol(PROTOCOL_VERSION, PROTOCOL_VERSION, &features).unwrap_err();
        assert!(err.to_string().contains("required protocol features"));
    }
}
