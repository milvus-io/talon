use super::*;

impl ReadOnlyFs {
    /// Open an existing file with the requested access mode.
    ///
    /// Writable handles use `initial_contents` as their whole-object working
    /// copy. A truncating open passes an empty vector; a non-truncating open
    /// passes bytes read from the committed backend object.
    pub fn open_with_options(
        &self,
        ino: u64,
        options: OpenOptions,
        initial_contents: Option<Vec<u8>>,
    ) -> Result<u64, FsError> {
        self.open_with_options_and_truncate(ino, options, initial_contents, false)
    }

    /// Open an existing file and record whether `O_TRUNC` was requested.
    pub fn open_with_options_and_truncate(
        &self,
        ino: u64,
        options: OpenOptions,
        initial_contents: Option<Vec<u8>>,
        truncate: bool,
    ) -> Result<u64, FsError> {
        if !options.read && !options.write {
            return Err(FsError::Invalid);
        }
        let mut g = self.inner.lock_recover();
        let kind = g.nodes.get(&ino).ok_or(FsError::NotFound)?.kind;
        match kind {
            FileKind::File => {}
            FileKind::Directory => return Err(FsError::IsDir),
            FileKind::Symlink => return Err(FsError::Loop),
            FileKind::NamedPipe
            | FileKind::BlockDevice
            | FileKind::CharDevice
            | FileKind::Socket => return Err(FsError::Unsupported),
        }
        if options.write && initial_contents.is_none() {
            return Err(FsError::Invalid);
        }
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
        if let Some(buf) = initial_contents {
            let size = buf.len() as u64;
            g.dirty.insert(
                fh,
                DirtyFile {
                    ino,
                    contents: DirtyContents::memory(buf),
                },
            );
            let node = g.nodes.get_mut(&ino).unwrap();
            node.size = size;
            if truncate {
                let now = SystemTime::now();
                node.mtime = now;
                node.ctime = now;
            }
        }
        Ok(fh)
    }

    /// Open an existing file read-only.
    pub fn open(&self, ino: u64) -> Result<u64, FsError> {
        self.open_with_options(
            ino,
            OpenOptions {
                read: true,
                write: false,
                append: false,
            },
            None,
        )
    }

    /// Return the orphan backend path that the final release must delete.
    pub fn release_cleanup_path(&self, fh: u64) -> Result<Option<String>, FsError> {
        let g = self.inner.lock_recover();
        let handle = g.handles.get(&fh).ok_or(FsError::BadHandle)?;
        let is_last_handle = g
            .handles
            .values()
            .filter(|candidate| candidate.ino == handle.ino)
            .count()
            == 1;
        let Some(node) = g.nodes.get(&handle.ino) else {
            return Ok(None);
        };
        Ok((is_last_handle && !node.linked).then(|| node.path.clone()))
    }

    /// `release`: drop a previously opened handle (read or write), discarding any
    /// write buffer. The caller is expected to have already flushed a dirty write
    /// handle's contents and deleted a final orphan object when requested by
    /// [`release_cleanup_path`](Self::release_cleanup_path).
    pub fn release(&self, fh: u64) -> Result<(), FsError> {
        let mut g = self.inner.lock_recover();
        let had_dirty = g.dirty.remove(&fh).is_some();
        let handle = g.handles.remove(&fh);
        let Some(handle) = handle else {
            return if had_dirty {
                Ok(())
            } else {
                Err(FsError::BadHandle)
            };
        };
        let has_remaining_handles = g
            .handles
            .values()
            .any(|candidate| candidate.ino == handle.ino);
        if !has_remaining_handles && g.nodes.get(&handle.ino).is_some_and(|node| !node.linked) {
            g.nodes.remove(&handle.ino);
        }
        Ok(())
    }

    /// The mount-relative object path + size for an open file handle.
    ///
    /// Lets a data callback recover the backend object (via
    /// [`crate::mapping::path_to_object`]) and clamp reads to the file size.
    /// Errors with [`FsError::BadHandle`] for an unknown handle or
    /// [`FsError::Unsupported`] if the handle somehow references a directory.
    pub fn file_meta(&self, fh: u64) -> Result<(String, u64), FsError> {
        let g = self.inner.lock_recover();
        let handle = g.handles.get(&fh).ok_or(FsError::BadHandle)?;
        if !handle.read {
            return Err(FsError::BadHandle);
        }
        let node = g.nodes.get(&handle.ino).ok_or(FsError::NotFound)?;
        if node.kind != FileKind::File {
            return Err(FsError::IsDir);
        }
        Ok((node.path.clone(), node.size))
    }

    /// Return a handle's read source, preferring its uncommitted write buffer.
    pub fn read_source(&self, fh: u64, offset: u64, size: u32) -> Result<ReadSource, FsError> {
        let mut g = self.inner.lock_recover();
        let handle = g.handles.get(&fh).ok_or(FsError::BadHandle)?;
        if !handle.read {
            return Err(FsError::BadHandle);
        }
        let ino = handle.ino;
        let source = if let Some(dirty) = g.dirty.get(&fh) {
            ReadSource::Buffered(dirty.contents.read_range(offset, size)?)
        } else {
            let node = g.nodes.get(&ino).ok_or(FsError::NotFound)?;
            ReadSource::Backend {
                path: node.path.clone(),
                size: node.size,
            }
        };
        g.nodes.get_mut(&ino).ok_or(FsError::NotFound)?.atime = SystemTime::now();
        Ok(source)
    }

    /// Return the committed object path and size for an inode before opening it.
    pub fn inode_file_meta(&self, ino: u64) -> Result<(String, u64), FsError> {
        let g = self.inner.lock_recover();
        let node = g.nodes.get(&ino).ok_or(FsError::NotFound)?;
        if node.kind != FileKind::File {
            return Err(FsError::IsDir);
        }
        Ok((node.path.clone(), node.size))
    }
    /// `write`: write `data` at `offset` into the handle's working copy.
    ///
    /// Random-offset writes land by position; a write past the current end
    /// extends the logical file with a hole. Once the logical end exceeds the
    /// in-memory threshold, the working copy is promoted to a sparse staging
    /// file instead of allocating zero-filled RAM.
    ///
    /// The end offset is computed with a checked add: `offset` comes straight
    /// from the kernel and `offset + len` would otherwise overflow `usize` (a
    /// debug panic under the global lock, a wrap in release).
    pub fn write(&self, fh: u64, offset: u64, data: &[u8]) -> Result<u32, FsError> {
        let mut g = self.inner.lock_recover();
        let handle = g.handles.get(&fh).ok_or(FsError::BadHandle)?;
        if !handle.write {
            return Err(FsError::BadHandle);
        }
        let append = handle.append;
        let start = if append {
            g.dirty.get(&fh).ok_or(FsError::BadHandle)?.contents.len()
        } else {
            offset
        };
        let end = start
            .checked_add(data.len() as u64)
            .ok_or(FsError::TooLarge)?;
        if end > self.max_logical_object_bytes {
            return Err(FsError::TooLarge);
        }
        let dirty = g.dirty.get_mut(&fh).ok_or(FsError::BadHandle)?;
        dirty
            .contents
            .write_at(start, data, self.max_object_bytes)?;
        let ino = dirty.ino;
        let new_size = dirty.contents.len();
        if let Some(node) = g.nodes.get_mut(&ino) {
            node.size = new_size;
            let now = SystemTime::now();
            node.mtime = now;
            node.ctime = now;
        }
        Ok(data.len() as u32)
    }

    /// Build a resized whole-object buffer for `ftruncate` without committing
    /// the visible size. The caller can write the returned bytes through to the
    /// backend before calling [`commit_handle_contents`](Self::commit_handle_contents).
    pub fn truncate_handle_plan(&self, fh: u64, size: u64) -> Result<(String, Vec<u8>), FsError> {
        let g = self.inner.lock_recover();
        let handle = g.handles.get(&fh).ok_or(FsError::BadHandle)?;
        if !handle.write {
            return Err(FsError::BadHandle);
        }
        if size > self.max_object_bytes {
            return Err(FsError::TooLarge);
        }
        let new_len: usize = size.try_into().map_err(|_| FsError::TooLarge)?;
        let dirty = g.dirty.get(&fh).ok_or(FsError::BadHandle)?;
        let node = g.nodes.get(&dirty.ino).ok_or(FsError::NotFound)?;
        let mut contents = dirty.contents.to_vec()?;
        contents.resize(new_len, 0);
        Ok((node.path.clone(), contents))
    }

    /// Build a resized whole-object buffer for path-based `truncate`.
    ///
    /// `contents` must contain the committed prefix that should survive the
    /// resize. A shrink may pass only the retained prefix; an extension passes
    /// the complete existing object.
    pub fn truncate_inode_plan(
        &self,
        ino: u64,
        size: u64,
        mut contents: Vec<u8>,
    ) -> Result<(String, Vec<u8>), FsError> {
        let g = self.inner.lock_recover();
        let node = g.nodes.get(&ino).ok_or(FsError::NotFound)?;
        if node.kind != FileKind::File {
            return Err(FsError::IsDir);
        }
        if size > self.max_object_bytes {
            return Err(FsError::TooLarge);
        }
        let new_len: usize = size.try_into().map_err(|_| FsError::TooLarge)?;
        contents.resize(new_len, 0);
        Ok((node.path.clone(), contents))
    }

    /// Commit bytes after a successful handle-based truncate write-through.
    pub fn commit_handle_contents(&self, fh: u64, contents: Vec<u8>) -> Result<Attr, FsError> {
        let mut g = self.inner.lock_recover();
        let handle = g.handles.get(&fh).ok_or(FsError::BadHandle)?;
        if !handle.write {
            return Err(FsError::BadHandle);
        }
        let ino = handle.ino;
        Self::commit_inode_contents_locked(&mut g, ino, contents)
    }

    /// Commit bytes after a successful path-based truncate write-through.
    pub fn commit_inode_contents(&self, ino: u64, contents: Vec<u8>) -> Result<Attr, FsError> {
        let mut g = self.inner.lock_recover();
        Self::commit_inode_contents_locked(&mut g, ino, contents)
    }

    /// Resize a handle in memory. The mount adapter uses the plan/commit methods
    /// above so backend write-through happens before this state change.
    pub fn truncate(&self, fh: u64, size: u64) -> Result<(), FsError> {
        let (_, contents) = self.truncate_handle_plan(fh, size)?;
        self.commit_handle_contents(fh, contents)?;
        Ok(())
    }

    fn commit_inode_contents_locked(
        g: &mut Inner,
        ino: u64,
        contents: Vec<u8>,
    ) -> Result<Attr, FsError> {
        let node = g.nodes.get_mut(&ino).ok_or(FsError::NotFound)?;
        if node.kind != FileKind::File {
            return Err(FsError::IsDir);
        }
        node.size = contents.len() as u64;
        let now = SystemTime::now();
        node.mtime = now;
        node.ctime = now;
        for dirty in g.dirty.values_mut().filter(|dirty| dirty.ino == ino) {
            dirty.contents = DirtyContents::memory(contents.clone());
        }
        Ok(Self::attr_of(g, g.nodes.get(&ino).unwrap()))
    }

    /// Return the assembled object bytes for a write handle (for writeback at
    /// flush/release), leaving the handle's buffer in place so a later flush is a
    /// no-op unless more is written. Returns `None` for a non-write handle.
    pub fn dirty_bytes(&self, fh: u64) -> Option<Vec<u8>> {
        let g = self.inner.lock_recover();
        g.dirty
            .get(&fh)
            .and_then(|dirty| dirty.contents.to_vec().ok())
    }

    /// Return a bounded-memory writeback snapshot for a dirty handle.
    pub fn dirty_source(&self, fh: u64) -> Option<WritebackSource> {
        let g = self.inner.lock_recover();
        g.dirty.get(&fh).map(|dirty| dirty.contents.snapshot())
    }

    /// The mount-relative object path a write handle targets.
    pub fn dirty_path(&self, fh: u64) -> Option<String> {
        let g = self.inner.lock_recover();
        let ino = g.dirty.get(&fh)?.ino;
        g.nodes.get(&ino).map(|n| n.path.clone())
    }

    /// All backend object paths linked to a write handle's inode.
    pub fn dirty_paths(&self, fh: u64) -> Result<Vec<String>, FsError> {
        let g = self.inner.lock_recover();
        let ino = g.dirty.get(&fh).ok_or(FsError::BadHandle)?.ino;
        Self::inode_paths_locked(&g, ino)
    }
}
