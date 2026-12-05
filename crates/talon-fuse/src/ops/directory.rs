use super::*;

impl ReadOnlyFs {
    /// Validate and describe hard-link creation without mutating namespace.
    pub fn hard_link_plan(
        &self,
        source_ino: u64,
        target_parent: u64,
        target_name: &str,
    ) -> Result<HardLinkPlan, FsError> {
        Self::validate_component(target_name)?;
        let g = self.inner.lock_recover();
        let source = g.nodes.get(&source_ino).ok_or(FsError::NotFound)?;
        if source.kind == FileKind::Directory {
            return Err(FsError::OperationNotPermitted);
        }
        let target_parent_node = g.nodes.get(&target_parent).ok_or(FsError::NotFound)?;
        if target_parent_node.kind != FileKind::Directory {
            return Err(FsError::NotDir);
        }
        if g.index
            .contains_key(&(target_parent, target_name.to_string()))
        {
            return Err(FsError::Exists);
        }
        let target_path = Self::child_path(target_parent_node, target_name);
        Self::validate_visible_object_path(&target_path)?;
        let source_object = path_to_object(&source.path).map_err(|_| FsError::Invalid)?;
        let target_object = path_to_object(&target_path).map_err(|_| FsError::Invalid)?;
        if source_object.backend != target_object.backend
            || source_object.bucket != target_object.bucket
        {
            return Err(FsError::CrossDevice);
        }
        Ok(HardLinkPlan {
            source_ino,
            source_path: source.path.clone(),
            source_size: source.size,
            target_parent,
            target_name: target_name.to_string(),
            target_path,
            backend_object: source.kind.has_backend_object(),
        })
    }

    /// Add a hard-link dentry after the destination object is written through.
    pub fn commit_hard_link(&self, plan: &HardLinkPlan) -> Result<Attr, FsError> {
        let mut g = self.inner.lock_recover();
        let source = g.nodes.get(&plan.source_ino).ok_or(FsError::NotFound)?;
        if source.kind == FileKind::Directory || source.path != plan.source_path {
            return Err(FsError::Invalid);
        }
        if g.index
            .contains_key(&(plan.target_parent, plan.target_name.clone()))
        {
            return Err(FsError::Exists);
        }
        let target_parent = g.nodes.get(&plan.target_parent).ok_or(FsError::NotFound)?;
        if target_parent.kind != FileKind::Directory
            || Self::child_path(target_parent, &plan.target_name) != plan.target_path
        {
            return Err(FsError::NotDir);
        }
        g.index.insert(
            (plan.target_parent, plan.target_name.clone()),
            plan.source_ino,
        );
        g.nodes
            .get_mut(&plan.target_parent)
            .ok_or(FsError::NotFound)?
            .children
            .push(plan.source_ino);
        let now = SystemTime::now();
        Self::mark_directory_changed(&mut g, plan.target_parent, now);
        g.nodes
            .get_mut(&plan.source_ino)
            .ok_or(FsError::NotFound)?
            .ctime = now;
        Ok(Self::attr_of(
            &g,
            g.nodes.get(&plan.source_ino).ok_or(FsError::NotFound)?,
        ))
    }

    /// Validate and describe a regular-file rename without mutating namespace.
    pub fn file_rename_plan(
        &self,
        source_parent: u64,
        source_name: &str,
        target_parent: u64,
        target_name: &str,
    ) -> Result<FileRenamePlan, FsError> {
        Self::validate_component(source_name)?;
        Self::validate_component(target_name)?;
        let g = self.inner.lock_recover();
        let source_parent_node = g.nodes.get(&source_parent).ok_or(FsError::NotFound)?;
        let target_parent_node = g.nodes.get(&target_parent).ok_or(FsError::NotFound)?;
        if source_parent_node.kind != FileKind::Directory
            || target_parent_node.kind != FileKind::Directory
        {
            return Err(FsError::NotDir);
        }
        let source_ino = *g
            .index
            .get(&(source_parent, source_name.to_string()))
            .ok_or(FsError::NotFound)?;
        let source = g.nodes.get(&source_ino).ok_or(FsError::NotFound)?;
        if source.kind == FileKind::Directory {
            return Err(FsError::IsDir);
        }
        let source_path = Self::child_path(source_parent_node, source_name);
        let mut target_path = Self::child_path(target_parent_node, target_name);
        Self::validate_visible_object_path(&target_path)?;
        let target = match g.index.get(&(target_parent, target_name.to_string())) {
            Some(&target_ino) if target_ino == source_ino => {
                target_path.clone_from(&source_path);
                None
            }
            Some(&target_ino) => {
                let node = g.nodes.get(&target_ino).ok_or(FsError::NotFound)?;
                if node.kind == FileKind::Directory {
                    return Err(FsError::IsDir);
                }
                Some((target_ino, node.size))
            }
            None => None,
        };
        let target_backend_object = target
            .and_then(|(target_ino, _)| g.nodes.get(&target_ino))
            .is_some_and(|node| node.kind.has_backend_object());
        Ok(FileRenamePlan {
            source_ino,
            source_parent,
            source_name: source_name.to_string(),
            source_path,
            source_size: source.size,
            source_backend_object: source.kind.has_backend_object(),
            target_parent,
            target_name: target_name.to_string(),
            target_path,
            target,
            target_backend_object,
        })
    }

    /// Commit a regular-file rename after backend copy/delete succeeds.
    pub fn commit_file_rename(&self, plan: &FileRenamePlan) -> Result<(), FsError> {
        if plan.source_path == plan.target_path {
            return Ok(());
        }
        let mut g = self.inner.lock_recover();
        let current_source = g
            .index
            .get(&(plan.source_parent, plan.source_name.clone()))
            .copied();
        if current_source != Some(plan.source_ino) {
            return Err(FsError::NotFound);
        }
        let now = SystemTime::now();
        if let Some((target_ino, _)) = plan.target {
            let current_target = g
                .index
                .get(&(plan.target_parent, plan.target_name.clone()))
                .copied();
            if current_target != Some(target_ino) {
                return Err(FsError::Exists);
            }
            g.index
                .remove(&(plan.target_parent, plan.target_name.clone()));
            Self::remove_child_once(&mut g, plan.target_parent, target_ino);
            let remaining_target = Self::inode_dentries_locked(&g, target_ino);
            if let Some((parent, name, path)) = remaining_target.first() {
                let target = g.nodes.get_mut(&target_ino).ok_or(FsError::NotFound)?;
                if target.path == plan.target_path {
                    target.parent = Some(*parent);
                    target.name.clone_from(name);
                    target.path.clone_from(path);
                }
                target.ctime = now;
            } else {
                g.nodes.remove(&target_ino);
            }
        } else if g
            .index
            .contains_key(&(plan.target_parent, plan.target_name.clone()))
        {
            return Err(FsError::Exists);
        }

        g.index
            .remove(&(plan.source_parent, plan.source_name.clone()));
        Self::remove_child_once(&mut g, plan.source_parent, plan.source_ino);
        g.index.insert(
            (plan.target_parent, plan.target_name.clone()),
            plan.source_ino,
        );
        g.nodes
            .get_mut(&plan.target_parent)
            .ok_or(FsError::NotFound)?
            .children
            .push(plan.source_ino);
        let source = g.nodes.get_mut(&plan.source_ino).ok_or(FsError::NotFound)?;
        if source.path == plan.source_path {
            source.parent = Some(plan.target_parent);
            source.name.clone_from(&plan.target_name);
            source.path.clone_from(&plan.target_path);
        }
        source.ctime = now;
        Self::mark_directory_changed(&mut g, plan.source_parent, now);
        Self::mark_directory_changed(&mut g, plan.target_parent, now);
        Ok(())
    }

    /// Validate and describe a directory-tree rename without mutating namespace.
    pub fn directory_rename_plan(
        &self,
        source_parent: u64,
        source_name: &str,
        target_parent: u64,
        target_name: &str,
    ) -> Result<DirectoryRenamePlan, FsError> {
        Self::validate_component(source_name)?;
        Self::validate_component(target_name)?;
        let g = self.inner.lock_recover();
        let source_parent_node = g.nodes.get(&source_parent).ok_or(FsError::NotFound)?;
        let target_parent_node = g.nodes.get(&target_parent).ok_or(FsError::NotFound)?;
        if source_parent_node.kind != FileKind::Directory
            || target_parent_node.kind != FileKind::Directory
        {
            return Err(FsError::NotDir);
        }
        let source_ino = *g
            .index
            .get(&(source_parent, source_name.to_string()))
            .ok_or(FsError::NotFound)?;
        let source = g.nodes.get(&source_ino).ok_or(FsError::NotFound)?;
        if source.kind != FileKind::Directory {
            return Err(FsError::NotDir);
        }
        let target_path = Self::child_path(target_parent_node, target_name);
        if source.path == target_path {
            return Ok(DirectoryRenamePlan {
                source_ino,
                source_parent,
                source_name: source_name.to_string(),
                source_path: source.path.clone(),
                target_parent,
                target_name: target_name.to_string(),
                target_path,
                target: None,
                entries: Vec::new(),
            });
        }
        let mut ancestor = Some(target_parent);
        while let Some(ino) = ancestor {
            if ino == source_ino {
                return Err(FsError::Invalid);
            }
            ancestor = g.nodes.get(&ino).and_then(|node| node.parent);
        }
        Self::validate_visible_object_path(&target_path)?;
        let target = match g.index.get(&(target_parent, target_name.to_string())) {
            Some(&target_ino) => {
                let node = g.nodes.get(&target_ino).ok_or(FsError::NotFound)?;
                if node.kind != FileKind::Directory {
                    return Err(FsError::NotDir);
                }
                if !node.children.is_empty() {
                    return Err(FsError::NotEmpty);
                }
                Some((target_ino, node.directory_marker))
            }
            None => None,
        };

        let source_path = Self::child_path(source_parent_node, source_name);
        let mut stack = vec![(source_ino, source_path.clone(), target_path.clone())];
        let mut entries = Vec::new();
        while let Some((ino, current_source_path, current_target_path)) = stack.pop() {
            let node = g.nodes.get(&ino).ok_or(FsError::NotFound)?;
            if node.kind != FileKind::Directory {
                return Err(FsError::Invalid);
            }
            if node.directory_marker {
                entries.push(DirectoryRenameEntry {
                    source_path: format!("{current_source_path}/"),
                    target_path: format!("{current_target_path}/"),
                    size: 0,
                    marker: true,
                });
            }
            let mut children: Vec<(String, u64)> = g
                .index
                .iter()
                .filter(|((parent, _), _)| *parent == ino)
                .map(|((_, name), child_ino)| (name.clone(), *child_ino))
                .collect();
            children.sort_by(|left, right| left.0.cmp(&right.0));
            for (name, child_ino) in children.into_iter().rev() {
                let child = g.nodes.get(&child_ino).ok_or(FsError::NotFound)?;
                let child_source_path = format!("{current_source_path}/{name}");
                let child_target_path = format!("{current_target_path}/{name}");
                if child.kind == FileKind::Directory {
                    stack.push((child_ino, child_source_path, child_target_path));
                } else if child.kind.has_backend_object() {
                    entries.push(DirectoryRenameEntry {
                        source_path: child_source_path,
                        target_path: child_target_path,
                        size: child.size,
                        marker: false,
                    });
                }
            }
        }
        entries.sort_by(|left, right| left.source_path.cmp(&right.source_path));
        Ok(DirectoryRenamePlan {
            source_ino,
            source_parent,
            source_name: source_name.to_string(),
            source_path: source.path.clone(),
            target_parent,
            target_name: target_name.to_string(),
            target_path,
            target,
            entries,
        })
    }

    /// Commit a directory-tree rename after all backend moves succeed.
    pub fn commit_directory_rename(&self, plan: &DirectoryRenamePlan) -> Result<(), FsError> {
        if plan.source_path == plan.target_path {
            return Ok(());
        }
        let mut g = self.inner.lock_recover();
        if g.index
            .get(&(plan.source_parent, plan.source_name.clone()))
            .copied()
            != Some(plan.source_ino)
        {
            return Err(FsError::NotFound);
        }
        if let Some((target_ino, _)) = plan.target {
            if g.index
                .get(&(plan.target_parent, plan.target_name.clone()))
                .copied()
                != Some(target_ino)
            {
                return Err(FsError::Exists);
            }
            let target = g.nodes.get(&target_ino).ok_or(FsError::NotFound)?;
            if target.kind != FileKind::Directory || !target.children.is_empty() {
                return Err(FsError::NotEmpty);
            }
            g.index
                .remove(&(plan.target_parent, plan.target_name.clone()));
            if let Some(parent) = g.nodes.get_mut(&plan.target_parent) {
                parent.children.retain(|child| *child != target_ino);
            }
            g.nodes.remove(&target_ino);
        } else if g
            .index
            .contains_key(&(plan.target_parent, plan.target_name.clone()))
        {
            return Err(FsError::Exists);
        }

        g.index
            .remove(&(plan.source_parent, plan.source_name.clone()));
        if let Some(parent) = g.nodes.get_mut(&plan.source_parent) {
            parent.children.retain(|child| *child != plan.source_ino);
        }
        let source_prefix = format!("{}/", plan.source_path);
        for node in g.nodes.values_mut() {
            if node.path == plan.source_path {
                node.path.clone_from(&plan.target_path);
            } else if let Some(suffix) = node.path.strip_prefix(&source_prefix) {
                node.path = format!("{}/{suffix}", plan.target_path);
            }
        }
        let source = g.nodes.get_mut(&plan.source_ino).ok_or(FsError::NotFound)?;
        source.parent = Some(plan.target_parent);
        source.name.clone_from(&plan.target_name);
        let now = SystemTime::now();
        source.ctime = now;
        g.index.insert(
            (plan.target_parent, plan.target_name.clone()),
            plan.source_ino,
        );
        g.nodes
            .get_mut(&plan.target_parent)
            .ok_or(FsError::NotFound)?
            .children
            .push(plan.source_ino);
        Self::mark_directory_changed(&mut g, plan.source_parent, now);
        Self::mark_directory_changed(&mut g, plan.target_parent, now);
        Ok(())
    }

    /// Validate a new symbolic link and return its backend object path.
    pub fn new_symlink_path(
        &self,
        parent_ino: u64,
        name: &str,
        target: &[u8],
    ) -> Result<String, FsError> {
        Self::validate_component(name)?;
        if target.len() > MAX_SYMLINK_TARGET_BYTES {
            return Err(FsError::NameTooLong);
        }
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
        Ok(path)
    }

    /// Insert a symbolic-link inode after its target bytes are written through.
    pub fn symlink(&self, parent_ino: u64, name: &str, target: Vec<u8>) -> Result<Attr, FsError> {
        self.symlink_with_owner(parent_ino, name, target, 0, 0)
    }

    /// Insert a symbolic link owned by the requesting credentials.
    pub fn symlink_with_owner(
        &self,
        parent_ino: u64,
        name: &str,
        target: Vec<u8>,
        uid: u32,
        gid: u32,
    ) -> Result<Attr, FsError> {
        let path = self.new_symlink_path(parent_ino, name, &target)?;
        let mut g = self.inner.lock_recover();
        if g.index.contains_key(&(parent_ino, name.to_string())) {
            return Err(FsError::Exists);
        }
        let ino = g.next_ino;
        g.next_ino += 1;
        let now = SystemTime::now();
        let (parent_perm, parent_gid) = {
            let parent = g.nodes.get(&parent_ino).ok_or(FsError::NotFound)?;
            (parent.perm, parent.gid)
        };
        let child_gid = if parent_perm & 0o2000 != 0 {
            parent_gid
        } else {
            gid
        };
        let node = Node {
            ino,
            parent: Some(parent_ino),
            name: name.to_string(),
            kind: FileKind::Symlink,
            size: target.len() as u64,
            children: Vec::new(),
            path,
            directory_marker: false,
            symlink_target: Some(target),
            linked: true,
            perm: 0o777,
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
        Ok(Self::attr_of(&g, g.nodes.get(&ino).unwrap()))
    }

    /// Return the raw target bytes for a symbolic-link inode.
    pub fn readlink(&self, ino: u64) -> Result<Vec<u8>, FsError> {
        let g = self.inner.lock_recover();
        let node = g.nodes.get(&ino).ok_or(FsError::NotFound)?;
        match &node.symlink_target {
            Some(target) if node.kind == FileKind::Symlink => Ok(target.clone()),
            _ => Err(FsError::Invalid),
        }
    }

    /// Validate a new directory and return its trailing-slash marker path.
    pub fn new_directory_marker_path(
        &self,
        parent_ino: u64,
        name: &str,
    ) -> Result<String, FsError> {
        Self::validate_component(name)?;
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
        Ok(format!("{path}/"))
    }

    /// Insert a new explicit directory after its marker has been committed.
    pub fn mkdir(&self, parent_ino: u64, name: &str) -> Result<Attr, FsError> {
        self.mkdir_with_metadata(parent_ino, name, 0o777, 0, 0, 0)
    }

    /// Insert a directory with request ownership, mode, and umask metadata.
    pub fn mkdir_with_metadata(
        &self,
        parent_ino: u64,
        name: &str,
        mode: u32,
        umask: u32,
        uid: u32,
        gid: u32,
    ) -> Result<Attr, FsError> {
        Self::validate_component(name)?;
        let mut g = self.inner.lock_recover();
        let (path, parent_perm, parent_gid) = {
            let parent = g.nodes.get(&parent_ino).ok_or(FsError::NotFound)?;
            if parent.kind != FileKind::Directory {
                return Err(FsError::NotDir);
            }
            (Self::child_path(parent, name), parent.perm, parent.gid)
        };
        if g.index.contains_key(&(parent_ino, name.to_string())) {
            return Err(FsError::Exists);
        }
        Self::validate_visible_object_path(&path)?;
        let ino = g.next_ino;
        g.next_ino += 1;
        let now = SystemTime::now();
        let child_gid = if parent_perm & 0o2000 != 0 {
            parent_gid
        } else {
            gid
        };
        let inherited_setgid = parent_perm & 0o2000;
        let node = Node {
            ino,
            parent: Some(parent_ino),
            name: name.to_string(),
            kind: FileKind::Directory,
            size: 0,
            children: Vec::new(),
            path,
            directory_marker: true,
            symlink_target: None,
            linked: true,
            perm: (((mode & !umask) & 0o7777) as u16) | inherited_setgid,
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
        Ok(Self::attr_of(&g, g.nodes.get(&ino).unwrap()))
    }

    /// Return the marker to delete before removing an empty directory.
    pub fn rmdir_marker_path(
        &self,
        parent_ino: u64,
        name: &str,
    ) -> Result<Option<String>, FsError> {
        Self::validate_component(name)?;
        let g = self.inner.lock_recover();
        let ino = *g
            .index
            .get(&(parent_ino, name.to_string()))
            .ok_or(FsError::NotFound)?;
        let node = g.nodes.get(&ino).ok_or(FsError::NotFound)?;
        if node.kind != FileKind::Directory {
            return Err(FsError::NotDir);
        }
        if !node.children.is_empty() {
            return Err(FsError::NotEmpty);
        }
        Ok(node.directory_marker.then(|| format!("{}/", node.path)))
    }

    /// Remove an empty directory from the namespace.
    pub fn rmdir(&self, parent_ino: u64, name: &str) -> Result<(), FsError> {
        Self::validate_component(name)?;
        let mut g = self.inner.lock_recover();
        let ino = *g
            .index
            .get(&(parent_ino, name.to_string()))
            .ok_or(FsError::NotFound)?;
        let node = g.nodes.get(&ino).ok_or(FsError::NotFound)?;
        if node.kind != FileKind::Directory {
            return Err(FsError::NotDir);
        }
        if !node.children.is_empty() {
            return Err(FsError::NotEmpty);
        }
        g.nodes.remove(&ino);
        g.index.remove(&(parent_ino, name.to_string()));
        if let Some(parent) = g.nodes.get_mut(&parent_ino) {
            parent.children.retain(|child| *child != ino);
        }
        Self::mark_directory_changed(&mut g, parent_ino, SystemTime::now());
        Ok(())
    }

    /// Validate and describe an unlink without mutating the namespace.
    ///
    /// Files with open handles move to a mount-scoped internal backend key so
    /// descriptors can continue to read, write, and fsync after the visible name
    /// is removed. The final release deletes that orphan object.
    pub fn unlink_plan(&self, parent_ino: u64, name: &str) -> Result<UnlinkPlan, FsError> {
        Self::validate_component(name)?;
        let g = self.inner.lock_recover();
        let parent = g.nodes.get(&parent_ino).ok_or(FsError::NotFound)?;
        if parent.kind != FileKind::Directory {
            return Err(FsError::NotDir);
        }
        let ino = *g
            .index
            .get(&(parent_ino, name.to_string()))
            .ok_or(FsError::NotFound)?;
        let node = g.nodes.get(&ino).ok_or(FsError::NotFound)?;
        if node.kind == FileKind::Directory {
            return Err(FsError::IsDir);
        }
        let source_path = Self::child_path(parent, name);
        let link_count = g
            .index
            .values()
            .filter(|candidate| **candidate == ino)
            .count();
        let has_open_handles = g.handles.values().any(|handle| handle.ino == ino);
        let orphan_path = (link_count == 1 && has_open_handles)
            .then(|| self.orphan_path(&source_path, ino))
            .transpose()?;
        let buffered_contents = g
            .dirty
            .iter()
            .filter(|(_, dirty)| dirty.ino == ino)
            .max_by_key(|(fh, _)| *fh)
            .map(|(_, dirty)| dirty.contents.snapshot());
        Ok(UnlinkPlan {
            ino,
            parent: parent_ino,
            name: name.to_string(),
            source_path,
            source_size: node.size,
            orphan_path,
            buffered_contents,
            backend_object: node.kind.has_backend_object(),
        })
    }

    /// Commit an unlink after the backend delete or orphan move succeeds.
    pub fn commit_unlink(&self, plan: &UnlinkPlan) -> Result<(), FsError> {
        let mut g = self.inner.lock_recover();
        if g.index.get(&(plan.parent, plan.name.clone())).copied() != Some(plan.ino) {
            return Err(FsError::NotFound);
        }
        let node = g.nodes.get(&plan.ino).ok_or(FsError::NotFound)?;
        if node.kind == FileKind::Directory {
            return Err(FsError::Invalid);
        }
        let parent = g.nodes.get(&plan.parent).ok_or(FsError::NotFound)?;
        if Self::child_path(parent, &plan.name) != plan.source_path {
            return Err(FsError::Invalid);
        }
        let link_count = g
            .index
            .values()
            .filter(|candidate| **candidate == plan.ino)
            .count();
        let has_open_handles = g.handles.values().any(|handle| handle.ino == plan.ino);
        if (link_count == 1 && has_open_handles) != plan.orphan_path.is_some() {
            return Err(FsError::Invalid);
        }

        g.index.remove(&(plan.parent, plan.name.clone()));
        Self::remove_child_once(&mut g, plan.parent, plan.ino);
        let now = SystemTime::now();
        Self::mark_directory_changed(&mut g, plan.parent, now);
        let remaining = Self::inode_dentries_locked(&g, plan.ino);
        if let Some((parent, name, path)) = remaining.first() {
            let node = g.nodes.get_mut(&plan.ino).ok_or(FsError::NotFound)?;
            if node.path == plan.source_path {
                node.parent = Some(*parent);
                node.name.clone_from(name);
                node.path.clone_from(path);
            }
            node.linked = true;
            node.ctime = now;
        } else if let Some(orphan_path) = &plan.orphan_path {
            let node = g.nodes.get_mut(&plan.ino).ok_or(FsError::NotFound)?;
            node.parent = None;
            node.path.clone_from(orphan_path);
            node.linked = false;
            node.ctime = now;
        } else {
            g.nodes.remove(&plan.ino);
        }
        Ok(())
    }

    /// Remove a file from the in-memory namespace without backend I/O.
    ///
    /// The mount adapter uses [`unlink_plan`](Self::unlink_plan) and
    /// [`commit_unlink`](Self::commit_unlink) around synchronous backend work.
    pub fn unlink(&self, parent_ino: u64, name: &str) -> Result<String, FsError> {
        let plan = self.unlink_plan(parent_ino, name)?;
        let path = plan.source_path.clone();
        self.commit_unlink(&plan)?;
        Ok(path)
    }
}
