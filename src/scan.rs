use std::fs;
use std::io::Read;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use walkdir::{DirEntry, WalkDir};

use crate::error::{FrsError, Result};
use crate::filter::PathFilter;
use crate::model::{EntryKind, Manifest, ManifestEntry};

#[derive(Debug)]
pub struct ScanOptions<'a> {
    pub checksum: bool,
    pub filter: &'a PathFilter,
    pub missing_root_is_empty: bool,
}

pub fn scan_directory(root: &Path, options: &ScanOptions<'_>) -> Result<Manifest> {
    if !root.exists() {
        if options.missing_root_is_empty {
            return Ok(Manifest::default());
        }
        return Err(FrsError::io(
            format!("source root does not exist: {}", root.display()),
            std::io::Error::new(std::io::ErrorKind::NotFound, "missing root"),
        ));
    }

    let root_metadata = fs::metadata(root)
        .map_err(|err| FrsError::io(format!("read metadata for {}", root.display()), err))?;
    if !root_metadata.is_dir() {
        return Err(FrsError::Protocol(format!(
            "sync root is not a directory: {}",
            root.display()
        )));
    }

    let mut entries = Vec::new();
    let walker = WalkDir::new(root)
        .follow_links(false)
        .same_file_system(false);

    for entry in walker
        .into_iter()
        .filter_entry(|entry| keep_entry(root, entry, options.filter))
    {
        let entry = entry.map_err(|err| {
            let message = err.to_string();
            FrsError::io(
                format!("walk directory {}", root.display()),
                err.into_io_error()
                    .unwrap_or_else(|| std::io::Error::new(std::io::ErrorKind::Other, message)),
            )
        })?;

        if entry.path() == root {
            continue;
        }

        let relative = relative_slash_path(root, entry.path())?;
        if options.filter.is_excluded(&relative) {
            continue;
        }

        let metadata = fs::symlink_metadata(entry.path()).map_err(|err| {
            FrsError::io(format!("read metadata for {}", entry.path().display()), err)
        })?;

        let file_type = metadata.file_type();
        let (kind, len, checksum, link_target) = if file_type.is_dir() {
            (EntryKind::Directory, 0, None, None)
        } else if file_type.is_file() {
            let checksum = if options.checksum {
                Some(hash_file(entry.path())?)
            } else {
                None
            };
            (EntryKind::File, metadata.len(), checksum, None)
        } else if file_type.is_symlink() {
            let target = fs::read_link(entry.path()).map_err(|err| {
                FrsError::io(format!("read symlink {}", entry.path().display()), err)
            })?;
            let target = path_to_utf8(&target)?;
            (EntryKind::Symlink, 0, None, Some(target))
        } else {
            continue;
        };

        entries.push(ManifestEntry {
            path: relative,
            kind,
            len,
            mode: metadata.mode() & 0o7777,
            mtime_sec: metadata.mtime(),
            mtime_nsec: metadata.mtime_nsec() as u32,
            checksum,
            link_target,
        });
    }

    entries.sort_by(|left, right| left.path.cmp(&right.path));
    Ok(Manifest { entries })
}

fn keep_entry(root: &Path, entry: &DirEntry, filter: &PathFilter) -> bool {
    if entry.path() == root {
        return true;
    }

    match relative_slash_path(root, entry.path()) {
        Ok(relative) => !filter.is_excluded(&relative),
        Err(_) => false,
    }
}

pub fn relative_slash_path(root: &Path, path: &Path) -> Result<String> {
    let relative = path.strip_prefix(root).map_err(|_| {
        FrsError::Protocol(format!(
            "{} is not below {}",
            path.display(),
            root.display()
        ))
    })?;
    path_to_utf8(relative).map(|value| value.replace(std::path::MAIN_SEPARATOR, "/"))
}

fn path_to_utf8(path: &Path) -> Result<String> {
    path.to_str()
        .map(|value| value.to_string())
        .ok_or_else(|| FrsError::Protocol(format!("path is not valid UTF-8: {}", path.display())))
}

pub fn hash_file(path: &Path) -> Result<String> {
    let mut file = fs::File::open(path)
        .map_err(|err| FrsError::io(format!("open {}", path.display()), err))?;
    let mut hasher = blake3::Hasher::new();
    let mut buffer = [0_u8; 256 * 1024];

    loop {
        let read = file
            .read(&mut buffer)
            .map_err(|err| FrsError::io(format!("read {}", path.display()), err))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }

    Ok(hasher.finalize().to_hex().to_string())
}
