use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Component, Path};

use crate::error::{FrsError, Result};

pub const MIN_PROTOCOL_VERSION: u32 = 2;
pub const PROTOCOL_VERSION: u32 = 2;
pub const CACHE_DIR_NAME: &str = ".frs-cache";
pub const CACHE_DB_FILE_NAME: &str = "frs.db";

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ProtocolFeatures {
    pub bundles: bool,
    pub compression: bool,
    pub deltas: bool,
    pub remote_copies: bool,
    pub resume_offsets: bool,
}

impl ProtocolFeatures {
    pub fn current() -> Self {
        Self {
            bundles: true,
            compression: true,
            deltas: true,
            remote_copies: true,
            resume_offsets: true,
        }
    }

    pub fn negotiate(&self, other: &Self) -> Self {
        Self {
            bundles: self.bundles && other.bundles,
            compression: self.compression && other.compression,
            deltas: self.deltas && other.deltas,
            remote_copies: self.remote_copies && other.remote_copies,
            resume_offsets: self.resume_offsets && other.resume_offsets,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryKind {
    File,
    Directory,
    Symlink,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ManifestEntry {
    pub path: String,
    pub kind: EntryKind,
    pub len: u64,
    pub mode: u32,
    pub mtime_sec: i64,
    pub mtime_nsec: u32,
    pub dev: u64,
    pub ino: u64,
    pub checksum: Option<String>,
    pub link_target: Option<String>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct Manifest {
    pub entries: Vec<ManifestEntry>,
}

impl Manifest {
    pub fn by_path(&self) -> BTreeMap<&str, &ManifestEntry> {
        self.entries
            .iter()
            .map(|entry| (entry.path.as_str(), entry))
            .collect()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompressionMode {
    Off,
    Auto,
    Zstd,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PayloadEncoding {
    Raw,
    Zstd,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SyncOptions {
    pub dest_root: String,
    pub excludes: Vec<String>,
    pub cache_db: Option<String>,
    pub delete: bool,
    pub dry_run: bool,
    pub checksum: bool,
    pub preserve_times: bool,
    pub preserve_mode: bool,
    pub small_file_threshold: u64,
    pub compression: CompressionMode,
    pub delta_threshold: u64,
    pub delta_block_size: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BlockSignature {
    pub offset: u64,
    pub len: u64,
    pub weak: u32,
    pub strong: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DeltaOp {
    Copy {
        offset: u64,
        len: u64,
    },
    Data {
        len: u64,
        encoded_len: u64,
        encoding: PayloadEncoding,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PlanAction {
    EnsureDir {
        path: String,
        mode: u32,
        mtime_sec: i64,
        mtime_nsec: u32,
    },
    TransferFile {
        path: String,
        len: u64,
        resume_offset: u64,
    },
    DeltaFile {
        path: String,
        len: u64,
        block_size: u64,
        signatures: Vec<BlockSignature>,
    },
    CopyRemote {
        path: String,
        from_path: String,
        len: u64,
        mode: u32,
        mtime_sec: i64,
        mtime_nsec: u32,
        checksum: Option<String>,
    },
    CreateSymlink {
        path: String,
        target: String,
    },
    Delete {
        path: String,
        entry_kind: EntryKind,
    },
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct PlanStats {
    pub unchanged: usize,
    pub dirs_to_create: usize,
    pub files_to_transfer: usize,
    pub delta_files: usize,
    pub remote_copies: usize,
    pub symlinks_to_create: usize,
    pub deletes: usize,
    pub bytes_to_transfer: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct SyncPlan {
    pub actions: Vec<PlanAction>,
    pub stats: PlanStats,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TransferHeader {
    pub path: String,
    pub len: u64,
    pub offset: u64,
    pub mode: u32,
    pub mtime_sec: i64,
    pub mtime_nsec: u32,
    pub checksum: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BundleFile {
    pub header: TransferHeader,
    pub encoded_len: u64,
    pub encoding: PayloadEncoding,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ApplyStats {
    pub files_written: usize,
    pub dirs_ensured: usize,
    pub symlinks_written: usize,
    pub deletes: usize,
    pub bytes_written: u64,
    pub encoded_bytes_read: u64,
    pub remote_copies: usize,
}

pub fn validate_relative_path(path: &str) -> Result<()> {
    if path.is_empty() {
        return Err(FrsError::InvalidRelativePath(path.to_string()));
    }

    let path_ref = Path::new(path);
    if path_ref.is_absolute() {
        return Err(FrsError::InvalidRelativePath(path.to_string()));
    }

    for component in path_ref.components() {
        match component {
            Component::Normal(_) => {}
            Component::CurDir
            | Component::ParentDir
            | Component::RootDir
            | Component::Prefix(_) => {
                return Err(FrsError::InvalidRelativePath(path.to_string()));
            }
        }
    }

    Ok(())
}
