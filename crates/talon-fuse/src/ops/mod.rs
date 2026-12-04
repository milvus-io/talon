//! FUSE operation logic (read + write).
//!
//! This module implements the request-handling logic behind the filesystem ops
//! — `lookup`, `getattr`, `readdir`, `open`, `read`, `release` for the read path,
//! and `create`, `write`, `truncate`, `unlink` for the write path (#226/#231) —
//! decoupled from the `fuser` mount callbacks so it is unit-testable without a
//! kernel mount. The mount layer is a thin adapter that translates `fuser` calls
//! into these methods and back.
//!
//! Paths under the mount mirror the backend namespace (`/s3/<bucket>/<key…>`,
//! see [`crate::mapping`]). Directories are synthesized from the path hierarchy;
//! files correspond to objects. Small writes accumulate in memory; large or
//! sparse writes spill into a sparse staging file and stream through at flush.

use crate::lock::MutexExt;
use crate::mapping::path_to_object;
use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};
use tempfile::NamedTempFile;

mod directory;
mod file_io;
#[cfg(test)]
mod tests;

/// The root inode number (fixed by FUSE convention).
pub const ROOT_INO: u64 = 1;

/// A file-system object kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileKind {
    /// A directory (namespace prefix).
    Directory,
    /// A regular file (a backend object).
    File,
    /// A symbolic link whose target bytes are stored in a backend object.
    Symlink,
    /// A mount-local named pipe.
    NamedPipe,
    /// A mount-local block device node.
    BlockDevice,
    /// A mount-local character device node.
    CharDevice,
    /// A mount-local Unix socket node.
    Socket,
}

impl FileKind {
    pub(crate) fn has_backend_object(self) -> bool {
        matches!(self, Self::File | Self::Symlink)
    }
}

/// Synthesized attributes for a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Attr {
    /// Inode number.
    pub ino: u64,
    /// File vs directory.
    pub kind: FileKind,
    /// Size in bytes (0 for directories).
    pub size: u64,
    /// Read-only permission bits (dirs `0o555`, files `0o444`).
    pub perm: u16,
    /// Number of namespace links. An open file retained after unlink has zero.
    pub nlink: u32,
    /// Last access time.
    pub atime: SystemTime,
    /// Last content modification time.
    pub mtime: SystemTime,
    /// Last inode metadata change time.
    pub ctime: SystemTime,
    /// Device identifier for block and character devices.
    pub rdev: u32,
    /// Owning user.
    pub uid: u32,
    /// Owning group.
    pub gid: u32,
}

/// Errors returned by the read-only op layer (mapped to errno by the adapter).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FsError {
    /// No such file or directory (`ENOENT`).
    NotFound,
    /// A mutating op was attempted on the read-only FS (`EROFS`).
    ReadOnly,
    /// Operation not supported (`ENOSYS`).
    Unsupported,
    /// A read used a bad handle (`EBADF`).
    BadHandle,
    /// The write would grow a buffered object past the allowed maximum, or the
    /// requested offset is not representable (`EFBIG`).
    TooLarge,
    /// A file-only operation targeted a directory (`EISDIR`).
    IsDir,
    /// A directory was required but another node type was found (`ENOTDIR`).
    NotDir,
    /// The target name already exists (`EEXIST`).
    Exists,
    /// An invalid flag, name, path, or argument was supplied (`EINVAL`).
    Invalid,
    /// A directory is not empty (`ENOTEMPTY`).
    NotEmpty,
    /// A pathname component exceeds the filesystem name limit (`ENAMETOOLONG`).
    NameTooLong,
    /// Too many symbolic links were encountered (`ELOOP`).
    Loop,
    /// The operation is not permitted for this inode type (`EPERM`).
    OperationNotPermitted,
    /// Source and destination are on different backend filesystems (`EXDEV`).
    CrossDevice,
    /// Access is denied by inode mode bits (`EACCES`).
    PermissionDenied,
    /// Local staging I/O failed (`EIO`).
    Io,
}

/// Access and mutation behavior for an open file handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenOptions {
    /// Permit reads through the handle.
    pub read: bool,
    /// Permit writes through the handle.
    pub write: bool,
    /// Force each write to the current end of the file.
    pub append: bool,
}

/// Data source for a read through an open handle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadSource {
    /// Read from an in-progress whole-object write buffer.
    Buffered(Vec<u8>),
    /// Read the committed object from the backend.
    Backend {
        /// Mount-relative object path.
        path: String,
        /// Current object size.
        size: u64,
    },
}

/// Default cap on a single in-memory write buffer (1 GiB).
///
/// Objects larger than this are staged in a sparse temporary file and streamed
/// through the worker. The limit is a memory threshold, not a logical file-size
/// limit. See [`ReadOnlyFs::with_max_object_bytes`] to tune.
pub const DEFAULT_MAX_OBJECT_BYTES: u64 = 1 << 30;
/// Default logical size limit for a streamed object (4 GiB).
pub const DEFAULT_MAX_LOGICAL_OBJECT_BYTES: u64 = 4 << 30;

const INTERNAL_OBJECT_PREFIX: &str = ".__talon_internal";
const MAX_SYMLINK_TARGET_BYTES: usize = 4095;
const MODE_TYPE_MASK: u32 = 0o170000;
const MODE_SOCKET: u32 = 0o140000;
const MODE_SYMLINK: u32 = 0o120000;
const MODE_REGULAR: u32 = 0o100000;
const MODE_BLOCK_DEVICE: u32 = 0o060000;
const MODE_DIRECTORY: u32 = 0o040000;
const MODE_CHAR_DEVICE: u32 = 0o020000;
const MODE_NAMED_PIPE: u32 = 0o010000;

/// A stable snapshot used for backend write-through.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WritebackSource {
    /// Small object bytes retained in memory.
    Memory(Vec<u8>),
    /// A staged file containing exactly `len` logical bytes.
    File {
        /// Path kept alive by the open dirty handle.
        path: PathBuf,
        /// Exact number of bytes to stream.
        len: u64,
    },
}

impl WritebackSource {
    /// Logical object length.
    pub fn len(&self) -> u64 {
        match self {
            Self::Memory(bytes) => bytes.len() as u64,
            Self::File { len, .. } => *len,
        }
    }

    /// Whether the object is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A directory entry yielded by `readdir`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirEntry {
    /// Child inode.
    pub ino: u64,
    /// Child kind.
    pub kind: FileKind,
    /// Child name (single path component).
    pub name: String,
}

/// Immutable backend and namespace facts for a regular-file rename.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileRenamePlan {
    pub(crate) source_ino: u64,
    pub(crate) source_parent: u64,
    pub(crate) source_name: String,
    pub(crate) source_path: String,
    pub(crate) source_size: u64,
    pub(crate) source_backend_object: bool,
    pub(crate) target_parent: u64,
    pub(crate) target_name: String,
    pub(crate) target_path: String,
    pub(crate) target: Option<(u64, u64)>,
    pub(crate) target_backend_object: bool,
}

/// One backend object moved as part of a directory-tree rename.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectoryRenameEntry {
    pub(crate) source_path: String,
    pub(crate) target_path: String,
    pub(crate) size: u64,
    pub(crate) marker: bool,
}

/// Immutable backend and namespace facts for a directory-tree rename.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectoryRenamePlan {
    pub(crate) source_ino: u64,
    pub(crate) source_parent: u64,
    pub(crate) source_name: String,
    pub(crate) source_path: String,
    pub(crate) target_parent: u64,
    pub(crate) target_name: String,
    pub(crate) target_path: String,
    pub(crate) target: Option<(u64, bool)>,
    pub(crate) entries: Vec<DirectoryRenameEntry>,
}

/// Immutable backend and namespace facts for an unlink operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnlinkPlan {
    pub(crate) ino: u64,
    pub(crate) parent: u64,
    pub(crate) name: String,
    pub(crate) source_path: String,
    pub(crate) source_size: u64,
    pub(crate) orphan_path: Option<String>,
    pub(crate) buffered_contents: Option<WritebackSource>,
    pub(crate) backend_object: bool,
}

/// Immutable backend and namespace facts for hard-link creation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HardLinkPlan {
    pub(crate) source_ino: u64,
    pub(crate) source_path: String,
    pub(crate) source_size: u64,
    pub(crate) target_parent: u64,
    pub(crate) target_name: String,
    pub(crate) target_path: String,
    pub(crate) backend_object: bool,
}

/// Immutable namespace and backend facts for `mknod`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MknodPlan {
    pub(crate) parent: u64,
    pub(crate) name: String,
    pub(crate) path: String,
    pub(crate) kind: FileKind,
    pub(crate) perm: u16,
    pub(crate) rdev: u32,
    pub(crate) uid: u32,
    pub(crate) gid: u32,
}

#[derive(Debug, Clone)]
struct Node {
    ino: u64,
    parent: Option<u64>,
    name: String,
    kind: FileKind,
    size: u64,
    children: Vec<u64>,
    /// Full mount-relative path, e.g. `s3/bkt/dir` or `s3/bkt/o.bin`.
    path: String,
    /// Whether this directory is persisted by a trailing-slash blob marker.
    directory_marker: bool,
    /// Raw target bytes for symbolic links.
    symlink_target: Option<Vec<u8>>,
    /// Whether the inode still has a visible namespace entry.
    linked: bool,
    perm: u16,
    rdev: u32,
    uid: u32,
    gid: u32,
    atime: SystemTime,
    mtime: SystemTime,
    ctime: SystemTime,
}

/// A read-only view over the backend namespace, addressed by inode.
///
/// Nodes are registered up front (e.g. from a coordinator listing) via
/// [`insert_object`](ReadOnlyFs::insert_object); the tree of synthetic
/// directories is created on demand.
pub struct ReadOnlyFs {
    inner: Mutex<Inner>,
    /// Owner assigned to nodes synthesized from backend listings.
    listing_uid: u32,
    /// Group assigned to nodes synthesized from backend listings.
    listing_gid: u32,
    /// Cap on the length of any single write handle's in-memory buffer.
    max_object_bytes: u64,
    /// Cap on logical object length, independent of the staging representation.
    max_logical_object_bytes: u64,
    /// Mount-scoped backend namespace for open-but-unlinked objects.
    orphan_namespace: String,
}

struct Inner {
    nodes: HashMap<u64, Node>,
    // (parent_ino, name) -> child_ino for O(1) lookup.
    index: HashMap<(u64, String), u64>,
    next_ino: u64,
    // Open file handles -> inode and access mode.
    handles: HashMap<u64, Handle>,
    next_fh: u64,
    // Write handles -> their in-progress object contents. Small objects remain
    // in memory; large or sparse objects use a sparse staging file. The
    // assembled object is streamed through at flush/release (#226/#231).
    dirty: HashMap<u64, DirtyFile>,
}

#[derive(Debug, Clone, Copy)]
struct Handle {
    ino: u64,
    read: bool,
    write: bool,
    append: bool,
}

/// Per-write-handle object contents, either in memory or in a staging file.
struct DirtyFile {
    /// The file inode this handle writes.
    ino: u64,
    /// The object contents assembled so far.
    contents: DirtyContents,
}

enum DirtyContents {
    Memory(Vec<u8>),
    Staged { file: NamedTempFile, len: u64 },
}

impl DirtyContents {
    fn memory(bytes: Vec<u8>) -> Self {
        Self::Memory(bytes)
    }

    fn len(&self) -> u64 {
        match self {
            Self::Memory(bytes) => bytes.len() as u64,
            Self::Staged { len, .. } => *len,
        }
    }

    fn promote(&mut self, len: u64) -> Result<(), FsError> {
        let Self::Memory(bytes) = self else {
            if let Self::Staged {
                file,
                len: staged_len,
            } = self
            {
                file.as_file().set_len(len).map_err(|_| FsError::Io)?;
                *staged_len = len;
            }
            return Ok(());
        };
        let mut file = NamedTempFile::new().map_err(|_| FsError::Io)?;
        file.write_all(bytes).map_err(|_| FsError::Io)?;
        file.as_file().set_len(len).map_err(|_| FsError::Io)?;
        *self = Self::Staged { file, len };
        Ok(())
    }

    fn write_at(&mut self, offset: u64, data: &[u8], memory_limit: u64) -> Result<u64, FsError> {
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or(FsError::TooLarge)?;
        if matches!(self, Self::Memory(_)) && end > memory_limit {
            self.promote(end)?;
        }
        match self {
            Self::Memory(bytes) => {
                let start: usize = offset.try_into().map_err(|_| FsError::TooLarge)?;
                let end: usize = end.try_into().map_err(|_| FsError::TooLarge)?;
                if bytes.len() < end {
                    bytes.resize(end, 0);
                }
                bytes[start..end].copy_from_slice(data);
            }
            Self::Staged { file, len } => {
                let output = file.as_file_mut();
                output
                    .seek(SeekFrom::Start(offset))
                    .and_then(|_| output.write_all(data))
                    .map_err(|_| FsError::Io)?;
                if end > *len {
                    output.set_len(end).map_err(|_| FsError::Io)?;
                    *len = end;
                }
            }
        }
        Ok(end)
    }

    fn read_range(&self, offset: u64, size: u32) -> Result<Vec<u8>, FsError> {
        let len = self.len();
        if offset >= len {
            return Ok(Vec::new());
        }
        let count = (len - offset).min(size as u64) as usize;
        match self {
            Self::Memory(bytes) => {
                let start: usize = offset.try_into().map_err(|_| FsError::TooLarge)?;
                Ok(bytes[start..start + count].to_vec())
            }
            Self::Staged { file, .. } => {
                let mut input = file.reopen().map_err(|_| FsError::Io)?;
                input
                    .seek(SeekFrom::Start(offset))
                    .map_err(|_| FsError::Io)?;
                let mut bytes = vec![0u8; count];
                input.read_exact(&mut bytes).map_err(|_| FsError::Io)?;
                Ok(bytes)
            }
        }
    }

    fn snapshot(&self) -> WritebackSource {
        match self {
            Self::Memory(bytes) => WritebackSource::Memory(bytes.clone()),
            Self::Staged { file, len } => WritebackSource::File {
                path: file.path().to_path_buf(),
                len: *len,
            },
        }
    }

    fn to_vec(&self) -> Result<Vec<u8>, FsError> {
        match self {
            Self::Memory(bytes) => Ok(bytes.clone()),
            Self::Staged { file, len } => {
                let capacity: usize = (*len).try_into().map_err(|_| FsError::TooLarge)?;
                let mut input = file.reopen().map_err(|_| FsError::Io)?;
                let mut bytes = Vec::with_capacity(capacity);
                input.read_to_end(&mut bytes).map_err(|_| FsError::Io)?;
                Ok(bytes)
            }
        }
    }
}

static NEXT_FS_INSTANCE: AtomicU64 = AtomicU64::new(1);

impl Default for ReadOnlyFs {
    fn default() -> Self {
        Self::new()
    }
}

impl ReadOnlyFs {
    /// Create a root-owned filesystem with just the root directory.
    pub fn new() -> Self {
        Self::new_with_owner(0, 0)
    }

    /// Create a filesystem whose listed objects belong to `uid` and `gid`.
    pub fn new_with_owner(uid: u32, gid: u32) -> Self {
        let mut nodes = HashMap::new();
        let now = SystemTime::now();
        nodes.insert(
            ROOT_INO,
            Node {
                ino: ROOT_INO,
                parent: None,
                name: "/".to_string(),
                kind: FileKind::Directory,
                size: 0,
                children: Vec::new(),
                path: String::new(),
                directory_marker: false,
                symlink_target: None,
                linked: true,
                perm: 0o555,
                rdev: 0,
                uid,
                gid,
                atime: now,
                mtime: now,
                ctime: now,
            },
        );
        let instance = NEXT_FS_INSTANCE.fetch_add(1, Ordering::Relaxed);
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        Self {
            inner: Mutex::new(Inner {
                nodes,
                index: HashMap::new(),
                next_ino: ROOT_INO + 1,
                handles: HashMap::new(),
                next_fh: 1,
                dirty: HashMap::new(),
            }),
            listing_uid: uid,
            listing_gid: gid,
            max_object_bytes: DEFAULT_MAX_OBJECT_BYTES,
            max_logical_object_bytes: DEFAULT_MAX_LOGICAL_OBJECT_BYTES,
            orphan_namespace: format!("{:x}-{timestamp:x}-{instance:x}", std::process::id()),
        }
    }

    /// Override the in-memory staging threshold (see
    /// [`DEFAULT_MAX_OBJECT_BYTES`]). Writes beyond this threshold spill to a
    /// sparse temporary file. Truncate currently remains memory-backed and
    /// rejects larger sizes with [`FsError::TooLarge`] (`EFBIG`).
    pub fn with_max_object_bytes(mut self, max: u64) -> Self {
        self.max_object_bytes = max;
        self
    }

    /// The configured per-object write-buffer cap.
    pub fn max_object_bytes(&self) -> u64 {
        self.max_object_bytes
    }

    /// Override the logical object-size limit.
    pub fn with_max_logical_object_bytes(mut self, max: u64) -> Self {
        self.max_logical_object_bytes = max;
        self
    }

    /// The configured logical object-size limit.
    pub fn max_logical_object_bytes(&self) -> u64 {
        self.max_logical_object_bytes
    }

    /// Register an object at `path` (e.g. `/s3/bucket/a/b/file.bin`) with `size`,
    /// creating intermediate directories. Returns the file's inode.
    pub fn insert_object(&self, path: &str, size: u64) -> u64 {
        let comps: Vec<&str> = path.split('/').filter(|c| !c.is_empty()).collect();
        let mut g = self.inner.lock_recover();
        let mut parent = ROOT_INO;
        let mut current_path = String::new();
        let now = SystemTime::now();
        for (i, comp) in comps.iter().enumerate() {
            let is_leaf = i == comps.len() - 1;
            if !current_path.is_empty() {
                current_path.push('/');
            }
            current_path.push_str(comp);
            let key = (parent, comp.to_string());
            if let Some(&existing) = g.index.get(&key) {
                parent = existing;
                continue;
            }
            let ino = g.next_ino;
            g.next_ino += 1;
            let kind = if is_leaf {
                FileKind::File
            } else {
                FileKind::Directory
            };
            let node = Node {
                ino,
                parent: Some(parent),
                name: comp.to_string(),
                kind,
                size: if is_leaf { size } else { 0 },
                children: Vec::new(),
                path: current_path.clone(),
                directory_marker: false,
                symlink_target: None,
                linked: true,
                perm: if is_leaf { 0o644 } else { 0o755 },
                rdev: 0,
                uid: self.listing_uid,
                gid: self.listing_gid,
                atime: now,
                mtime: now,
                ctime: now,
            };
            g.nodes.insert(ino, node);
            g.index.insert(key, ino);
            g.nodes.get_mut(&parent).unwrap().children.push(ino);
            parent = ino;
        }
        parent
    }

    /// Bulk-register `(path, size)` listing entries, synthesizing directories.
    ///
    /// Convenience over [`insert_object`](Self::insert_object) for populating the
    /// namespace from a coordinator `ObjectList`. Idempotent: re-inserting an
    /// existing object is a no-op for the tree shape (the path already resolves).
    /// Malformed and reserved entries are skipped. Returns the number of entries
    /// successfully registered.
    pub fn populate_from_listing<'a, I>(&self, entries: I) -> usize
    where
        I: IntoIterator<Item = (&'a str, u64)>,
    {
        let mut n = 0;
        for (path, size) in entries {
            if path.ends_with('/') {
                if self.insert_directory_marker(path).is_ok() {
                    n += 1;
                }
            } else if Self::validate_visible_object_path(path).is_ok() {
                self.insert_object(path, size);
                n += 1;
            }
        }
        n
    }

    /// Register a directory represented by a trailing-slash blob marker.
    pub fn insert_directory_marker(&self, marker_path: &str) -> Result<u64, FsError> {
        let path = marker_path
            .strip_suffix('/')
            .filter(|path| !path.is_empty())
            .ok_or(FsError::Invalid)?;
        Self::validate_visible_object_path(path)?;
        let comps: Vec<&str> = path
            .split('/')
            .filter(|component| !component.is_empty())
            .collect();
        let mut g = self.inner.lock_recover();
        let mut parent = ROOT_INO;
        let mut current_path = String::new();
        let now = SystemTime::now();
        for (index, component) in comps.iter().enumerate() {
            if !current_path.is_empty() {
                current_path.push('/');
            }
            current_path.push_str(component);
            let key = (parent, component.to_string());
            if let Some(&existing) = g.index.get(&key) {
                let node = g.nodes.get_mut(&existing).ok_or(FsError::NotFound)?;
                if node.kind != FileKind::Directory {
                    return Err(FsError::NotDir);
                }
                if index == comps.len() - 1 {
                    node.directory_marker = true;
                }
                parent = existing;
                continue;
            }
            let ino = g.next_ino;
            g.next_ino += 1;
            let node = Node {
                ino,
                parent: Some(parent),
                name: component.to_string(),
                kind: FileKind::Directory,
                size: 0,
                children: Vec::new(),
                path: current_path.clone(),
                directory_marker: index == comps.len() - 1,
                symlink_target: None,
                linked: true,
                perm: 0o755,
                rdev: 0,
                uid: self.listing_uid,
                gid: self.listing_gid,
                atime: now,
                mtime: now,
                ctime: now,
            };
            g.nodes.insert(ino, node);
            g.index.insert(key, ino);
            g.nodes.get_mut(&parent).unwrap().children.push(ino);
            parent = ino;
        }
        Ok(parent)
    }

    fn attr_of(g: &Inner, node: &Node) -> Attr {
        let nlink = if node.kind == FileKind::Directory {
            2 + g
                .index
                .iter()
                .filter(|((parent, _), child_ino)| {
                    *parent == node.ino
                        && g.nodes
                            .get(child_ino)
                            .is_some_and(|child| child.kind == FileKind::Directory)
                })
                .count() as u32
        } else {
            g.index
                .values()
                .filter(|candidate| **candidate == node.ino)
                .count() as u32
        };
        Attr {
            ino: node.ino,
            kind: node.kind,
            size: node.size,
            perm: node.perm,
            nlink,
            atime: node.atime,
            mtime: node.mtime,
            ctime: node.ctime,
            rdev: node.rdev,
            uid: node.uid,
            gid: node.gid,
        }
    }

    /// `lookup`: resolve a child `name` under directory `parent_ino`.
    pub fn lookup(&self, parent_ino: u64, name: &str) -> Result<Attr, FsError> {
        Self::validate_name_length(name)?;
        let g = self.inner.lock_recover();
        let ino = *g
            .index
            .get(&(parent_ino, name.to_string()))
            .ok_or(FsError::NotFound)?;
        Ok(Self::attr_of(
            &g,
            g.nodes.get(&ino).ok_or(FsError::NotFound)?,
        ))
    }

    /// `getattr`: attributes for an inode.
    pub fn getattr(&self, ino: u64) -> Result<Attr, FsError> {
        let g = self.inner.lock_recover();
        Ok(Self::attr_of(
            &g,
            g.nodes.get(&ino).ok_or(FsError::NotFound)?,
        ))
    }

    /// Apply explicit atime/mtime updates and advance ctime when either changes.
    pub fn set_times(
        &self,
        ino: u64,
        atime: Option<SystemTime>,
        mtime: Option<SystemTime>,
    ) -> Result<Attr, FsError> {
        let mut g = self.inner.lock_recover();
        let node = g.nodes.get_mut(&ino).ok_or(FsError::NotFound)?;
        let changed = atime.is_some() || mtime.is_some();
        if let Some(atime) = atime {
            node.atime = atime;
        }
        if let Some(mtime) = mtime {
            node.mtime = mtime;
        }
        if changed {
            node.ctime = SystemTime::now();
        }
        Ok(Self::attr_of(
            &g,
            g.nodes.get(&ino).ok_or(FsError::NotFound)?,
        ))
    }

    /// Apply chmod, chown, and timestamp changes with POSIX ownership checks.
    #[allow(clippy::too_many_arguments)]
    pub fn set_metadata(
        &self,
        ino: u64,
        caller_uid: u32,
        caller_gid: u32,
        caller_groups: &[u32],
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        atime: Option<SystemTime>,
        mtime: Option<SystemTime>,
        times_are_now: bool,
    ) -> Result<Attr, FsError> {
        let mut g = self.inner.lock_recover();
        let node = g.nodes.get_mut(&ino).ok_or(FsError::NotFound)?;
        let is_root = caller_uid == 0;
        let is_owner = caller_uid == node.uid;

        if let Some(mode) = mode {
            let requested = (mode & 0o7777) as u16;
            let automatic_write_clear = requested == node.perm & !0o6000
                && Self::access_allowed_with_groups(
                    node,
                    caller_uid,
                    caller_gid,
                    caller_groups,
                    0o2,
                );
            if !is_root && !is_owner && !automatic_write_clear {
                return Err(FsError::OperationNotPermitted);
            }
        }
        if (uid.is_some() || gid.is_some()) && !is_root && !is_owner {
            return Err(FsError::OperationNotPermitted);
        }
        if let Some(new_uid) = uid {
            if !is_root && new_uid != node.uid {
                return Err(FsError::OperationNotPermitted);
            }
        }
        if let Some(new_gid) = gid {
            if !is_root
                && new_gid != node.gid
                && new_gid != caller_gid
                && !caller_groups.contains(&new_gid)
            {
                return Err(FsError::OperationNotPermitted);
            }
        }
        if atime.is_some() || mtime.is_some() {
            let can_write =
                Self::access_allowed_with_groups(node, caller_uid, caller_gid, caller_groups, 0o2);
            if !(is_root || is_owner || times_are_now && can_write) {
                return Err(FsError::OperationNotPermitted);
            }
        }

        let mut changed = false;
        if let Some(mode) = mode {
            let mut perm = (mode & 0o7777) as u16;
            if !is_root && caller_gid != node.gid && !caller_groups.contains(&node.gid) {
                perm &= !0o2000;
            }
            node.perm = perm;
            changed = true;
        }
        let ownership_changed = uid.is_some_and(|new_uid| new_uid != node.uid)
            || gid.is_some_and(|new_gid| new_gid != node.gid);
        if let Some(uid) = uid {
            node.uid = uid;
            changed = true;
        }
        if let Some(gid) = gid {
            node.gid = gid;
            changed = true;
        }
        if ownership_changed && node.kind == FileKind::File {
            node.perm &= !0o6000;
        }
        if let Some(atime) = atime {
            node.atime = atime;
            changed = true;
        }
        if let Some(mtime) = mtime {
            node.mtime = mtime;
            changed = true;
        }
        if changed {
            node.ctime = SystemTime::now();
        }
        Ok(Self::attr_of(
            &g,
            g.nodes.get(&ino).ok_or(FsError::NotFound)?,
        ))
    }

    /// Check read, write, and execute access for one primary uid/gid.
    pub fn check_access(&self, ino: u64, uid: u32, gid: u32, mask: i32) -> Result<(), FsError> {
        let g = self.inner.lock_recover();
        let node = g.nodes.get(&ino).ok_or(FsError::NotFound)?;
        if Self::access_allowed(node, uid, gid, mask as u16) {
            Ok(())
        } else {
            Err(FsError::PermissionDenied)
        }
    }

    /// `readdir`: list children of a directory inode (excluding `.`/`..`).
    pub fn readdir(&self, ino: u64) -> Result<Vec<DirEntry>, FsError> {
        let g = self.inner.lock_recover();
        let node = g.nodes.get(&ino).ok_or(FsError::NotFound)?;
        if node.kind != FileKind::Directory {
            return Err(FsError::NotDir);
        }
        let mut entries: Vec<DirEntry> = g
            .index
            .iter()
            .filter(|((parent, _), _)| *parent == ino)
            .filter_map(|((_, name), child_ino)| {
                g.nodes.get(child_ino).map(|child| DirEntry {
                    ino: child.ino,
                    kind: child.kind,
                    name: name.clone(),
                })
            })
            .collect();
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(entries)
    }

    /// Return a directory inode's parent, with root parented to itself.
    pub fn parent_ino(&self, ino: u64) -> Result<u64, FsError> {
        let g = self.inner.lock_recover();
        let node = g.nodes.get(&ino).ok_or(FsError::NotFound)?;
        if node.kind != FileKind::Directory {
            return Err(FsError::NotDir);
        }
        Ok(node.parent.unwrap_or(ROOT_INO))
    }
    // ----- write path (#231) -----------------------------------------------

    /// `create`: make a new empty file `name` under directory `parent_ino` and
    /// open it for writing.
    ///
    /// Inserts a `File` node (size 0) into the namespace and returns
    /// `(attr, fh)` where `fh` is a write handle backed by an empty dirty buffer.
    /// Fails with [`FsError::NotDir`] if `parent_ino` is not a directory or
    /// [`FsError::Exists`] if the name already exists.
    pub fn create_with_options(
        &self,
        parent_ino: u64,
        name: &str,
        options: OpenOptions,
    ) -> Result<(Attr, u64), FsError> {
        self.create_with_metadata(parent_ino, name, options, 0o666, 0, 0, 0)
    }

    /// Create a file with request ownership, mode, and umask metadata.
    #[allow(clippy::too_many_arguments)]
    pub fn create_with_metadata(
        &self,
        parent_ino: u64,
        name: &str,
        options: OpenOptions,
        mode: u32,
        umask: u32,
        uid: u32,
        gid: u32,
    ) -> Result<(Attr, u64), FsError> {
        if !options.read && !options.write {
            return Err(FsError::Invalid);
        }
        if name.is_empty() || name == "." || name == ".." || name.contains('/') {
            return Err(FsError::Invalid);
        }
        let mut g = self.inner.lock_recover();
        let (parent_perm, parent_gid) = {
            let parent = g.nodes.get(&parent_ino).ok_or(FsError::NotFound)?;
            if parent.kind != FileKind::Directory {
                return Err(FsError::NotDir);
            }
            (parent.perm, parent.gid)
        };
        if g.index.contains_key(&(parent_ino, name.to_string())) {
            return Err(FsError::Exists);
        }
        // Build the child's mount-relative path from its ancestors.
        let path = {
            let mut parts = Self::ancestry(&g, parent_ino);
            parts.push(name.to_string());
            parts.join("/")
        };
        Self::validate_visible_object_path(&path)?;
        let ino = g.next_ino;
        g.next_ino += 1;
        let now = SystemTime::now();
        let child_gid = if parent_perm & 0o2000 != 0 {
            parent_gid
        } else {
            gid
        };
        let node = Node {
            ino,
            parent: Some(parent_ino),
            name: name.to_string(),
            kind: FileKind::File,
            size: 0,
            children: Vec::new(),
            path,
            directory_marker: false,
            symlink_target: None,
            linked: true,
            perm: ((mode & !umask) & 0o7777) as u16,
            rdev: 0,
            uid,
            gid: child_gid,
            atime: now,
            mtime: now,
            ctime: now,
        };
        g.nodes.insert(ino, node);
        g.index.insert((parent_ino, name.to_string()), ino);
        g.nodes.get_mut(&parent_ino).unwrap().children.push(ino);
        Self::mark_directory_changed(&mut g, parent_ino, now);
        let fh = g.next_fh;
        g.next_fh += 1;
        g.handles.insert(
            fh,
            Handle {
                ino,
                read: options.read,
                write: options.write,
                append: options.append,
            },
        );
        // A newly created object must be written through even when opened
        // read-only and never explicitly written.
        g.dirty.insert(
            fh,
            DirtyFile {
                ino,
                contents: DirtyContents::memory(Vec::new()),
            },
        );
        let attr = Self::attr_of(&g, g.nodes.get(&ino).unwrap());
        Ok((attr, fh))
    }

    /// Create a new file opened write-only with an empty whole-object buffer.
    pub fn create(&self, parent_ino: u64, name: &str) -> Result<(Attr, u64), FsError> {
        self.create_with_options(
            parent_ino,
            name,
            OpenOptions {
                read: false,
                write: true,
                append: false,
            },
        )
    }

    /// Validate and describe a regular or mount-local special node creation.
    #[allow(clippy::too_many_arguments)]
    pub fn mknod_plan(
        &self,
        parent_ino: u64,
        name: &str,
        mode: u32,
        umask: u32,
        rdev: u32,
        uid: u32,
        gid: u32,
    ) -> Result<MknodPlan, FsError> {
        Self::validate_component(name)?;
        let kind = match mode & MODE_TYPE_MASK {
            MODE_REGULAR => FileKind::File,
            MODE_NAMED_PIPE => FileKind::NamedPipe,
            MODE_BLOCK_DEVICE => FileKind::BlockDevice,
            MODE_CHAR_DEVICE => FileKind::CharDevice,
            MODE_SOCKET => FileKind::Socket,
            MODE_DIRECTORY | MODE_SYMLINK => return Err(FsError::OperationNotPermitted),
            _ => return Err(FsError::Invalid),
        };
        let g = self.inner.lock_recover();
        let parent = g.nodes.get(&parent_ino).ok_or(FsError::NotFound)?;
        if parent.kind != FileKind::Directory {
            return Err(FsError::NotDir);
        }
        if g.index.contains_key(&(parent_ino, name.to_string())) {
            return Err(FsError::Exists);
        }
        let path = Self::child_path(parent, name);
        Self::validate_visible_object_path(&path)?;
        let child_gid = if parent.perm & 0o2000 != 0 {
            parent.gid
        } else {
            gid
        };
        Ok(MknodPlan {
            parent: parent_ino,
            name: name.to_string(),
            path,
            kind,
            perm: ((mode & !umask) & 0o7777) as u16,
            rdev: if matches!(kind, FileKind::BlockDevice | FileKind::CharDevice) {
                rdev
            } else {
                0
            },
            uid,
            gid: child_gid,
        })
    }

    /// Publish a node after any required regular-file backend PUT succeeds.
    pub fn commit_mknod(&self, plan: &MknodPlan) -> Result<Attr, FsError> {
        let mut g = self.inner.lock_recover();
        if g.index.contains_key(&(plan.parent, plan.name.clone())) {
            return Err(FsError::Exists);
        }
        let parent = g.nodes.get(&plan.parent).ok_or(FsError::NotFound)?;
        if parent.kind != FileKind::Directory || Self::child_path(parent, &plan.name) != plan.path {
            return Err(FsError::NotDir);
        }
        let ino = g.next_ino;
        g.next_ino += 1;
        let now = SystemTime::now();
        g.nodes.insert(
            ino,
            Node {
                ino,
                parent: Some(plan.parent),
                name: plan.name.clone(),
                kind: plan.kind,
                size: 0,
                children: Vec::new(),
                path: plan.path.clone(),
                directory_marker: false,
                symlink_target: None,
                linked: true,
                perm: plan.perm,
                rdev: plan.rdev,
                uid: plan.uid,
                gid: plan.gid,
                atime: now,
                mtime: now,
                ctime: now,
            },
        );
        g.index.insert((plan.parent, plan.name.clone()), ino);
        g.nodes
            .get_mut(&plan.parent)
            .ok_or(FsError::NotFound)?
            .children
            .push(ino);
        Self::mark_directory_changed(&mut g, plan.parent, now);
        Ok(Self::attr_of(
            &g,
            g.nodes.get(&ino).ok_or(FsError::NotFound)?,
        ))
    }
    /// All visible backend object paths linked to an inode.
    pub fn inode_paths(&self, ino: u64) -> Result<Vec<String>, FsError> {
        let g = self.inner.lock_recover();
        Self::inode_paths_locked(&g, ino)
    }

    /// The mount-relative object path of file `name` under `parent_ino`, without
    /// removing it. `None` if the name doesn't resolve to a file.
    pub fn file_path(&self, parent_ino: u64, name: &str) -> Option<String> {
        let g = self.inner.lock_recover();
        let ino = *g.index.get(&(parent_ino, name.to_string()))?;
        let node = g.nodes.get(&ino)?;
        if node.kind == FileKind::Directory {
            return None;
        }
        Some(node.path.clone())
    }
    /// Build the ancestry name chain (root-excluded) of `ino`, e.g.
    /// `["s3", "bucket", "data"]`, so a child path can be formed on `create`.
    fn ancestry(g: &Inner, ino: u64) -> Vec<String> {
        let mut names = Vec::new();
        let mut cur = ino;
        while cur != ROOT_INO {
            let node = match g.nodes.get(&cur) {
                Some(n) => n,
                None => break,
            };
            names.push(node.name.clone());
            match node.parent {
                Some(p) => cur = p,
                None => break,
            }
        }
        names.reverse();
        names
    }

    fn validate_component(name: &str) -> Result<(), FsError> {
        Self::validate_name_length(name)?;
        if name.is_empty() || name == "." || name == ".." || name.contains('/') {
            Err(FsError::Invalid)
        } else {
            Ok(())
        }
    }

    fn validate_name_length(name: &str) -> Result<(), FsError> {
        if name.len() > 255 {
            Err(FsError::NameTooLong)
        } else {
            Ok(())
        }
    }

    fn child_path(parent: &Node, name: &str) -> String {
        if parent.path.is_empty() {
            name.to_string()
        } else {
            format!("{}/{}", parent.path, name)
        }
    }

    fn inode_paths_locked(g: &Inner, ino: u64) -> Result<Vec<String>, FsError> {
        let node = g.nodes.get(&ino).ok_or(FsError::NotFound)?;
        if node.kind == FileKind::Directory {
            return Err(FsError::IsDir);
        }
        let mut paths: Vec<String> = Self::inode_dentries_locked(g, ino)
            .into_iter()
            .map(|(_, _, path)| path)
            .collect();
        paths.sort();
        paths.dedup();
        if paths.is_empty() && !node.linked {
            paths.push(node.path.clone());
        }
        Ok(paths)
    }

    fn inode_dentries_locked(g: &Inner, ino: u64) -> Vec<(u64, String, String)> {
        let mut entries: Vec<(u64, String, String)> = g
            .index
            .iter()
            .filter(|(_, child_ino)| **child_ino == ino)
            .filter_map(|((parent_ino, name), _)| {
                g.nodes
                    .get(parent_ino)
                    .map(|parent| (*parent_ino, name.clone(), Self::child_path(parent, name)))
            })
            .collect();
        entries.sort_by(|left, right| left.2.cmp(&right.2));
        entries
    }

    fn remove_child_once(g: &mut Inner, parent_ino: u64, child_ino: u64) {
        if let Some(parent) = g.nodes.get_mut(&parent_ino) {
            if let Some(position) = parent
                .children
                .iter()
                .position(|candidate| *candidate == child_ino)
            {
                parent.children.remove(position);
            }
        }
    }

    fn mark_directory_changed(g: &mut Inner, ino: u64, now: SystemTime) {
        if let Some(node) = g.nodes.get_mut(&ino) {
            node.mtime = now;
            node.ctime = now;
        }
    }

    fn access_allowed(node: &Node, uid: u32, gid: u32, mask: u16) -> bool {
        Self::access_allowed_with_groups(node, uid, gid, &[], mask)
    }

    fn access_allowed_with_groups(
        node: &Node,
        uid: u32,
        gid: u32,
        groups: &[u32],
        mask: u16,
    ) -> bool {
        if mask == 0 {
            return true;
        }
        if uid == 0 {
            return mask & 0o1 == 0 || node.kind == FileKind::Directory || node.perm & 0o111 != 0;
        }
        let bits = if uid == node.uid {
            (node.perm >> 6) & 0o7
        } else if gid == node.gid || groups.contains(&node.gid) {
            (node.perm >> 3) & 0o7
        } else {
            node.perm & 0o7
        };
        bits & mask == mask
    }

    fn orphan_path(&self, source_path: &str, ino: u64) -> Result<String, FsError> {
        let object = path_to_object(source_path).map_err(|_| FsError::Invalid)?;
        Ok(format!(
            "{}/{}/{INTERNAL_OBJECT_PREFIX}/unlinked/{}/{ino}",
            object.backend.prefix(),
            object.bucket,
            self.orphan_namespace
        ))
    }

    fn validate_visible_object_path(path: &str) -> Result<(), FsError> {
        let object = path_to_object(path).map_err(|_| FsError::Invalid)?;
        if object.object_path.split('/').next() == Some(INTERNAL_OBJECT_PREFIX) {
            return Err(FsError::Invalid);
        }
        Ok(())
    }
}
