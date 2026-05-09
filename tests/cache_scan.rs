use std::fs;

use fast_remote_sync::cache::MetadataCache;
use fast_remote_sync::filter::PathFilter;
use fast_remote_sync::scan::{scan_directory, ScanOptions};
use tempfile::tempdir;

#[test]
fn scanner_persists_checksums_in_metadata_cache() {
    let root = tempdir().unwrap();
    fs::write(root.path().join("app.txt"), b"cached").unwrap();

    let filter = PathFilter::new(&[".frs-cache/".to_string()]).unwrap();
    let cache_path = root.path().join(".frs-cache/frs.db");
    let mut cache = MetadataCache::open(cache_path.clone()).unwrap();
    let manifest = scan_directory(
        root.path(),
        &ScanOptions {
            checksum: false,
            filter: &filter,
            missing_root_is_empty: false,
            cache: Some(&cache),
        },
    )
    .unwrap();
    assert_eq!(manifest.entries.len(), 1);
    assert!(manifest.entries[0].checksum.is_some());
    cache.replace_manifest(&manifest).unwrap();

    let reopened = MetadataCache::open(cache_path).unwrap();
    let second = scan_directory(
        root.path(),
        &ScanOptions {
            checksum: false,
            filter: &filter,
            missing_root_is_empty: false,
            cache: Some(&reopened),
        },
    )
    .unwrap();

    assert_eq!(manifest.entries[0].checksum, second.entries[0].checksum);
}
