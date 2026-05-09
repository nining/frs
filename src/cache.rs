use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use rusqlite::{params, Connection};

use crate::error::{FrsError, Result};
use crate::model::{EntryKind, Manifest, ManifestEntry, CACHE_DB_FILE_NAME, CACHE_DIR_NAME};
use crate::scan::path_to_utf8;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CachedEntry {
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

#[derive(Clone, Debug)]
pub struct MetadataCache {
    db_path: PathBuf,
    entries: HashMap<String, CachedEntry>,
}

impl MetadataCache {
    pub fn default_path(root: &Path) -> PathBuf {
        root.join(CACHE_DIR_NAME).join(CACHE_DB_FILE_NAME)
    }

    pub fn open(db_path: PathBuf) -> Result<Self> {
        if let Some(parent) = db_path.parent() {
            fs::create_dir_all(parent).map_err(|err| {
                FrsError::io(format!("create cache dir {}", parent.display()), err)
            })?;
        }

        let conn = Connection::open(&db_path)
            .map_err(|err| FrsError::sqlite(format!("open cache {}", db_path.display()), err))?;
        init_schema(&conn)?;
        let entries = load_entries(&conn)?;
        Ok(Self { db_path, entries })
    }

    pub fn lookup_checksum(&self, path: &str, entry: &ManifestEntry) -> Option<String> {
        let cached = self.entries.get(path)?;
        if cached.kind == entry.kind
            && cached.len == entry.len
            && cached.mode == entry.mode
            && cached.mtime_sec == entry.mtime_sec
            && cached.mtime_nsec == entry.mtime_nsec
            && cached.dev == entry.dev
            && cached.ino == entry.ino
        {
            cached.checksum.clone()
        } else {
            None
        }
    }

    pub fn replace_manifest(&mut self, manifest: &Manifest) -> Result<()> {
        let mut conn = Connection::open(&self.db_path).map_err(|err| {
            FrsError::sqlite(format!("open cache {}", self.db_path.display()), err)
        })?;
        init_schema(&conn)?;
        let tx = conn
            .transaction()
            .map_err(|err| FrsError::sqlite("start cache transaction", err))?;
        tx.execute("DELETE FROM manifest_entries", [])
            .map_err(|err| FrsError::sqlite("clear cache manifest", err))?;
        for entry in &manifest.entries {
            insert_entry(&tx, entry)?;
        }
        tx.commit()
            .map_err(|err| FrsError::sqlite("commit cache manifest", err))?;
        self.entries = manifest
            .entries
            .iter()
            .map(|entry| (entry.path.clone(), CachedEntry::from(entry)))
            .collect();
        Ok(())
    }

    pub fn record_filesystem_path(
        &mut self,
        root: &Path,
        relative: &str,
        checksum: Option<String>,
    ) -> Result<()> {
        let full_path = root.join(relative);
        let metadata = fs::symlink_metadata(&full_path).map_err(|err| {
            FrsError::io(format!("read metadata for {}", full_path.display()), err)
        })?;
        let file_type = metadata.file_type();
        let kind = if file_type.is_dir() {
            EntryKind::Directory
        } else if file_type.is_file() {
            EntryKind::File
        } else if file_type.is_symlink() {
            EntryKind::Symlink
        } else {
            return Ok(());
        };
        let link_target = if kind == EntryKind::Symlink {
            Some(path_to_utf8(&fs::read_link(&full_path).map_err(
                |err| FrsError::io(format!("read symlink {}", full_path.display()), err),
            )?)?)
        } else {
            None
        };
        let entry = ManifestEntry {
            path: relative.to_string(),
            kind,
            len: if file_type.is_file() {
                metadata.len()
            } else {
                0
            },
            mode: metadata.mode() & 0o7777,
            mtime_sec: metadata.mtime(),
            mtime_nsec: metadata.mtime_nsec() as u32,
            dev: metadata.dev(),
            ino: metadata.ino(),
            checksum,
            link_target,
        };
        self.upsert_entry(&entry)
    }

    pub fn remove_path_tree(&mut self, relative: &str) -> Result<()> {
        let mut to_remove = BTreeSet::new();
        to_remove.insert(relative.to_string());
        let prefix = format!("{relative}/");
        for path in self.entries.keys() {
            if path.starts_with(&prefix) {
                to_remove.insert(path.clone());
            }
        }

        let conn = Connection::open(&self.db_path).map_err(|err| {
            FrsError::sqlite(format!("open cache {}", self.db_path.display()), err)
        })?;
        init_schema(&conn)?;
        for path in &to_remove {
            conn.execute("DELETE FROM manifest_entries WHERE path = ?1", [path])
                .map_err(|err| FrsError::sqlite("delete cache path", err))?;
            self.entries.remove(path);
        }
        Ok(())
    }

    fn upsert_entry(&mut self, entry: &ManifestEntry) -> Result<()> {
        let conn = Connection::open(&self.db_path).map_err(|err| {
            FrsError::sqlite(format!("open cache {}", self.db_path.display()), err)
        })?;
        init_schema(&conn)?;
        insert_entry(&conn, entry)?;
        self.entries
            .insert(entry.path.clone(), CachedEntry::from(entry));
        Ok(())
    }
}

impl From<&ManifestEntry> for CachedEntry {
    fn from(entry: &ManifestEntry) -> Self {
        Self {
            kind: entry.kind.clone(),
            len: entry.len,
            mode: entry.mode,
            mtime_sec: entry.mtime_sec,
            mtime_nsec: entry.mtime_nsec,
            dev: entry.dev,
            ino: entry.ino,
            checksum: entry.checksum.clone(),
            link_target: entry.link_target.clone(),
        }
    }
}

fn init_schema(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        r#"
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        CREATE TABLE IF NOT EXISTS manifest_entries (
            path TEXT PRIMARY KEY NOT NULL,
            kind TEXT NOT NULL,
            len INTEGER NOT NULL,
            mode INTEGER NOT NULL,
            mtime_sec INTEGER NOT NULL,
            mtime_nsec INTEGER NOT NULL,
            dev INTEGER NOT NULL,
            ino INTEGER NOT NULL,
            checksum TEXT,
            link_target TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_manifest_entries_checksum
            ON manifest_entries(checksum)
            WHERE checksum IS NOT NULL;
        "#,
    )
    .map_err(|err| FrsError::sqlite("initialize cache schema", err))?;
    Ok(())
}

fn load_entries(conn: &Connection) -> Result<HashMap<String, CachedEntry>> {
    let mut stmt = conn
        .prepare(
            "SELECT path, kind, len, mode, mtime_sec, mtime_nsec, dev, ino, checksum, link_target
             FROM manifest_entries",
        )
        .map_err(|err| FrsError::sqlite("prepare cache load", err))?;
    let rows = stmt
        .query_map([], |row| {
            let kind_text: String = row.get(1)?;
            Ok((
                row.get::<_, String>(0)?,
                CachedEntry {
                    kind: decode_kind(&kind_text),
                    len: row.get(2)?,
                    mode: row.get(3)?,
                    mtime_sec: row.get(4)?,
                    mtime_nsec: row.get(5)?,
                    dev: row.get(6)?,
                    ino: row.get(7)?,
                    checksum: row.get(8)?,
                    link_target: row.get(9)?,
                },
            ))
        })
        .map_err(|err| FrsError::sqlite("load cache rows", err))?;

    let mut entries = HashMap::new();
    for row in rows {
        let (path, entry) = row.map_err(|err| FrsError::sqlite("read cache row", err))?;
        entries.insert(path, entry);
    }
    Ok(entries)
}

fn insert_entry(conn: &Connection, entry: &ManifestEntry) -> Result<()> {
    conn.execute(
        r#"
        INSERT INTO manifest_entries
            (path, kind, len, mode, mtime_sec, mtime_nsec, dev, ino, checksum, link_target)
        VALUES
            (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
        ON CONFLICT(path) DO UPDATE SET
            kind = excluded.kind,
            len = excluded.len,
            mode = excluded.mode,
            mtime_sec = excluded.mtime_sec,
            mtime_nsec = excluded.mtime_nsec,
            dev = excluded.dev,
            ino = excluded.ino,
            checksum = excluded.checksum,
            link_target = excluded.link_target
        "#,
        params![
            entry.path,
            encode_kind(&entry.kind),
            entry.len,
            entry.mode,
            entry.mtime_sec,
            entry.mtime_nsec,
            entry.dev,
            entry.ino,
            entry.checksum,
            entry.link_target,
        ],
    )
    .map_err(|err| FrsError::sqlite("upsert cache entry", err))?;
    Ok(())
}

fn encode_kind(kind: &EntryKind) -> &'static str {
    match kind {
        EntryKind::File => "file",
        EntryKind::Directory => "directory",
        EntryKind::Symlink => "symlink",
    }
}

fn decode_kind(value: &str) -> EntryKind {
    match value {
        "directory" => EntryKind::Directory,
        "symlink" => EntryKind::Symlink,
        _ => EntryKind::File,
    }
}
