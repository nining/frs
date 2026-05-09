use fast_remote_sync::model::{
    CompressionMode, EntryKind, Manifest, ManifestEntry, PlanAction, SyncOptions,
};
use fast_remote_sync::planner::build_plan;

fn entry(path: &str, kind: EntryKind, len: u64) -> ManifestEntry {
    ManifestEntry {
        path: path.to_string(),
        kind,
        len,
        mode: 0o644,
        mtime_sec: 10,
        mtime_nsec: 0,
        dev: 1,
        ino: 1,
        checksum: None,
        link_target: None,
    }
}

fn options(delete: bool) -> SyncOptions {
    SyncOptions {
        dest_root: "/tmp/dest".to_string(),
        excludes: Vec::new(),
        cache_db: None,
        delete,
        dry_run: false,
        checksum: false,
        preserve_times: true,
        preserve_mode: true,
        small_file_threshold: 64 * 1024,
        compression: CompressionMode::Auto,
        delta_threshold: 1024 * 1024,
        delta_block_size: 64 * 1024,
    }
}

#[test]
fn plans_transfers_and_deletes() {
    let source = Manifest {
        entries: vec![entry("app.bin", EntryKind::File, 42)],
    };
    let dest = Manifest {
        entries: vec![entry("old.bin", EntryKind::File, 12)],
    };

    let plan = build_plan(&source, &dest, &options(true));

    assert!(plan.actions.contains(&PlanAction::TransferFile {
        path: "app.bin".to_string(),
        len: 42,
        resume_offset: 0,
    }));
    assert!(plan.actions.contains(&PlanAction::Delete {
        path: "old.bin".to_string(),
        entry_kind: EntryKind::File,
    }));
    assert_eq!(plan.stats.files_to_transfer, 1);
    assert_eq!(plan.stats.deletes, 1);
}

#[test]
fn large_changed_files_use_delta_plan() {
    let mut source_file = entry("large.bin", EntryKind::File, 2 * 1024 * 1024);
    source_file.checksum = Some("source".to_string());
    let mut dest_file = entry("large.bin", EntryKind::File, 2 * 1024 * 1024);
    dest_file.checksum = Some("dest".to_string());

    let mut sync_options = options(false);
    sync_options.checksum = true;

    let plan = build_plan(
        &Manifest {
            entries: vec![source_file],
        },
        &Manifest {
            entries: vec![dest_file],
        },
        &sync_options,
    );

    assert!(matches!(
        plan.actions.as_slice(),
        [PlanAction::DeltaFile { path, .. }] if path == "large.bin"
    ));
    assert_eq!(plan.stats.delta_files, 1);
}

#[test]
fn checksum_difference_triggers_transfer() {
    let mut source_file = entry("app.bin", EntryKind::File, 42);
    source_file.checksum = Some("source".to_string());
    let mut dest_file = entry("app.bin", EntryKind::File, 42);
    dest_file.checksum = Some("dest".to_string());

    let mut sync_options = options(false);
    sync_options.checksum = true;

    let plan = build_plan(
        &Manifest {
            entries: vec![source_file],
        },
        &Manifest {
            entries: vec![dest_file],
        },
        &sync_options,
    );

    assert_eq!(plan.stats.files_to_transfer, 1);
    assert_eq!(plan.stats.unchanged, 0);
}

#[test]
fn matching_remote_checksum_uses_remote_copy() {
    let mut source_file = entry("renamed.bin", EntryKind::File, 42);
    source_file.checksum = Some("same".to_string());
    let mut dest_file = entry("old.bin", EntryKind::File, 42);
    dest_file.checksum = Some("same".to_string());

    let plan = build_plan(
        &Manifest {
            entries: vec![source_file],
        },
        &Manifest {
            entries: vec![dest_file],
        },
        &options(true),
    );

    assert!(matches!(
        plan.actions.as_slice(),
        [
            PlanAction::CopyRemote {
                path,
                from_path,
                ..
            },
            PlanAction::Delete { path: delete_path, .. }
        ] if path == "renamed.bin" && from_path == "old.bin" && delete_path == "old.bin"
    ));
    assert_eq!(plan.stats.remote_copies, 1);
    assert_eq!(plan.stats.bytes_to_transfer, 0);
}
