use std::collections::{BTreeMap, BTreeSet};

use crate::model::{
    EntryKind, Manifest, ManifestEntry, PlanAction, PlanStats, SyncOptions, SyncPlan,
};

pub fn build_plan(source: &Manifest, dest: &Manifest, options: &SyncOptions) -> SyncPlan {
    let dest_by_path = dest.by_path();
    let dest_by_checksum = checksum_sources(dest);
    let source_paths: BTreeSet<&str> = source
        .entries
        .iter()
        .map(|entry| entry.path.as_str())
        .collect();
    let mut actions = Vec::new();
    let mut stats = PlanStats::default();

    for source_entry in &source.entries {
        let dest_entry = dest_by_path.get(source_entry.path.as_str()).copied();

        if let Some(existing) = dest_entry {
            if existing.kind != source_entry.kind {
                actions.push(PlanAction::Delete {
                    path: existing.path.clone(),
                    entry_kind: existing.kind.clone(),
                });
                stats.deletes += 1;
            }
        }

        match source_entry.kind {
            EntryKind::Directory => {
                if directory_needs_action(dest_entry, options) {
                    if dest_entry.is_none()
                        || dest_entry.is_some_and(|entry| entry.kind != EntryKind::Directory)
                    {
                        stats.dirs_to_create += 1;
                    }
                    actions.push(PlanAction::EnsureDir {
                        path: source_entry.path.clone(),
                        mode: source_entry.mode,
                        mtime_sec: source_entry.mtime_sec,
                        mtime_nsec: source_entry.mtime_nsec,
                    });
                } else {
                    stats.unchanged += 1;
                }
            }
            EntryKind::File => {
                if dest_entry.is_none()
                    || dest_entry.is_some_and(|entry| entry.kind != EntryKind::File)
                    || dest_entry.is_some_and(|entry| files_differ(source_entry, entry, options))
                {
                    if let Some(from_path) = reusable_remote_source(source_entry, &dest_by_checksum)
                    {
                        actions.push(PlanAction::CopyRemote {
                            path: source_entry.path.clone(),
                            from_path,
                            len: source_entry.len,
                            mode: source_entry.mode,
                            mtime_sec: source_entry.mtime_sec,
                            mtime_nsec: source_entry.mtime_nsec,
                            checksum: source_entry.checksum.clone(),
                        });
                        stats.remote_copies += 1;
                    } else if should_delta(source_entry, dest_entry, options) {
                        actions.push(PlanAction::DeltaFile {
                            path: source_entry.path.clone(),
                            len: source_entry.len,
                            block_size: options.delta_block_size,
                            signatures: Vec::new(),
                        });
                        stats.delta_files += 1;
                    } else {
                        actions.push(PlanAction::TransferFile {
                            path: source_entry.path.clone(),
                            len: source_entry.len,
                            resume_offset: 0,
                        });
                        stats.files_to_transfer += 1;
                    }
                    if !matches!(actions.last(), Some(PlanAction::CopyRemote { .. })) {
                        stats.bytes_to_transfer += source_entry.len;
                    }
                } else {
                    stats.unchanged += 1;
                }
            }
            EntryKind::Symlink => {
                if dest_entry.is_none()
                    || dest_entry.is_some_and(|entry| entry.kind != EntryKind::Symlink)
                    || dest_entry.is_some_and(|entry| entry.link_target != source_entry.link_target)
                {
                    actions.push(PlanAction::CreateSymlink {
                        path: source_entry.path.clone(),
                        target: source_entry.link_target.clone().unwrap_or_default(),
                    });
                    stats.symlinks_to_create += 1;
                } else {
                    stats.unchanged += 1;
                }
            }
        }
    }

    if options.delete {
        for dest_entry in &dest.entries {
            if !source_paths.contains(dest_entry.path.as_str()) {
                actions.push(PlanAction::Delete {
                    path: dest_entry.path.clone(),
                    entry_kind: dest_entry.kind.clone(),
                });
                stats.deletes += 1;
            }
        }
    }

    SyncPlan { actions, stats }
}

fn checksum_sources(dest: &Manifest) -> BTreeMap<&str, &str> {
    let mut by_checksum = BTreeMap::new();
    for entry in &dest.entries {
        if entry.kind == EntryKind::File {
            if let Some(checksum) = &entry.checksum {
                by_checksum
                    .entry(checksum.as_str())
                    .or_insert(entry.path.as_str());
            }
        }
    }
    by_checksum
}

fn reusable_remote_source(
    source: &ManifestEntry,
    dest_by_checksum: &BTreeMap<&str, &str>,
) -> Option<String> {
    let checksum = source.checksum.as_deref()?;
    let from_path = dest_by_checksum.get(checksum)?;
    if *from_path == source.path {
        None
    } else {
        Some((*from_path).to_string())
    }
}

fn should_delta(
    source: &ManifestEntry,
    dest: Option<&ManifestEntry>,
    options: &SyncOptions,
) -> bool {
    options.delta_threshold > 0
        && source.len >= options.delta_threshold
        && dest.is_some_and(|entry| entry.kind == EntryKind::File && entry.len > 0)
}

fn directory_needs_action(dest: Option<&ManifestEntry>, options: &SyncOptions) -> bool {
    let Some(dest) = dest else {
        return true;
    };
    if dest.kind != EntryKind::Directory {
        return true;
    }
    options.preserve_mode || options.preserve_times
}

fn files_differ(source: &ManifestEntry, dest: &ManifestEntry, options: &SyncOptions) -> bool {
    if source.len != dest.len {
        return true;
    }

    if options.checksum {
        return source.checksum != dest.checksum;
    }

    if options.preserve_times
        && (source.mtime_sec != dest.mtime_sec || source.mtime_nsec != dest.mtime_nsec)
    {
        return true;
    }

    options.preserve_mode && source.mode != dest.mode
}
