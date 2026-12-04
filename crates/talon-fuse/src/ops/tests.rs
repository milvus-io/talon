use super::*;

fn fs() -> ReadOnlyFs {
    let fs = ReadOnlyFs::new();
    fs.insert_object("/s3/bucket/data/a.bin", 1000);
    fs.insert_object("/s3/bucket/data/b.bin", 500);
    fs.insert_object("/gcs/other/c.bin", 42);
    fs
}

fn data_dir(fs: &ReadOnlyFs) -> Attr {
    let s3 = fs.lookup(ROOT_INO, "s3").unwrap();
    let bucket = fs.lookup(s3.ino, "bucket").unwrap();
    fs.lookup(bucket.ino, "data").unwrap()
}

#[test]
fn lookup_and_getattr_walk_the_tree() {
    let fs = fs();
    let s3 = fs.lookup(ROOT_INO, "s3").unwrap();
    assert_eq!(s3.kind, FileKind::Directory);
    assert_eq!(s3.perm, 0o755);
    assert_eq!(fs.getattr(ROOT_INO).unwrap().nlink, 4);
    assert_eq!(s3.nlink, 3);
    let bucket = fs.lookup(s3.ino, "bucket").unwrap();
    let data = fs.lookup(bucket.ino, "data").unwrap();
    assert_eq!(bucket.nlink, 3);
    assert_eq!(data.nlink, 2);
    let a = fs.lookup(data.ino, "a.bin").unwrap();
    assert_eq!(a.kind, FileKind::File);
    assert_eq!(a.size, 1000);
    assert_eq!(a.perm, 0o644);
    assert_eq!(fs.getattr(a.ino).unwrap(), a);

    assert_eq!(fs.lookup(ROOT_INO, "nope"), Err(FsError::NotFound));
}

#[test]
fn explicit_timestamp_updates_preserve_omitted_fields_and_advance_ctime() {
    let fs = fs();
    let file = fs.lookup(data_dir(&fs).ino, "a.bin").unwrap();
    let original = fs.getattr(file.ino).unwrap();
    let atime = UNIX_EPOCH + std::time::Duration::new(123, 456);
    let mtime = UNIX_EPOCH + std::time::Duration::new(789, 123);

    let updated = fs.set_times(file.ino, Some(atime), Some(mtime)).unwrap();
    assert_eq!(updated.atime, atime);
    assert_eq!(updated.mtime, mtime);
    assert!(updated.ctime >= original.ctime);

    let later_mtime = UNIX_EPOCH + std::time::Duration::new(999, 321);
    let omitted = fs.set_times(file.ino, None, Some(later_mtime)).unwrap();
    assert_eq!(omitted.atime, atime);
    assert_eq!(omitted.mtime, later_mtime);
    assert!(omitted.ctime >= updated.ctime);

    let unchanged = fs.set_times(file.ino, None, None).unwrap();
    assert_eq!(unchanged, omitted);
}

#[test]
fn readdir_lists_sorted_children() {
    let fs = fs();
    let root = fs.readdir(ROOT_INO).unwrap();
    let names: Vec<&str> = root.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(names, vec!["gcs", "s3"]);

    let s3 = fs.lookup(ROOT_INO, "s3").unwrap();
    let bucket = fs.lookup(s3.ino, "bucket").unwrap();
    let data = fs.lookup(bucket.ino, "data").unwrap();
    let data_entries = fs.readdir(data.ino).unwrap();
    let files: Vec<&str> = data_entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(files, vec!["a.bin", "b.bin"]);
}

#[test]
fn open_file_meta_release_flow() {
    let fs = fs();
    let s3 = fs.lookup(ROOT_INO, "s3").unwrap();
    let bucket = fs.lookup(s3.ino, "bucket").unwrap();
    let data = fs.lookup(bucket.ino, "data").unwrap();
    let a = fs.lookup(data.ino, "a.bin").unwrap();

    // Cannot open a directory.
    assert_eq!(fs.open(data.ino), Err(FsError::IsDir));

    let fh = fs.open(a.ino).unwrap();
    // file_meta yields the object path + size for the open handle.
    let (path, size) = fs.file_meta(fh).unwrap();
    assert_eq!(path, "s3/bucket/data/a.bin");
    assert_eq!(size, 1000);

    fs.release(fh).unwrap();
    // Handle no longer valid.
    assert_eq!(fs.file_meta(fh), Err(FsError::BadHandle));
    assert_eq!(fs.release(fh), Err(FsError::BadHandle));
}

#[test]
fn truncating_open_updates_size_mtime_and_ctime() {
    let fs = fs();
    let file = fs.lookup(data_dir(&fs).ino, "a.bin").unwrap();
    let before = fs.getattr(file.ino).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1));

    let fh = fs
        .open_with_options_and_truncate(
            file.ino,
            OpenOptions {
                read: false,
                write: true,
                append: false,
            },
            Some(Vec::new()),
            true,
        )
        .unwrap();
    let after = fs.getattr(file.ino).unwrap();
    assert_eq!(after.size, 0);
    assert!(after.mtime > before.mtime);
    assert!(after.ctime > before.ctime);
    fs.release(fh).unwrap();
}

#[test]
fn populate_from_listing_builds_tree_and_readdir() {
    let fs = ReadOnlyFs::new();
    let n = fs.populate_from_listing([
        ("s3/bkt/dir/a.bin", 10u64),
        ("s3/bkt/dir/b.bin", 20u64),
        ("s3/bkt/other.bin", 5u64),
    ]);
    assert_eq!(n, 3);

    // Root shows the single backend dir.
    let root: Vec<String> = fs
        .readdir(ROOT_INO)
        .unwrap()
        .into_iter()
        .map(|e| e.name)
        .collect();
    assert_eq!(root, vec!["s3"]);

    // Walk into the synthesized directories.
    let s3 = fs.lookup(ROOT_INO, "s3").unwrap();
    let bkt = fs.lookup(s3.ino, "bkt").unwrap();
    let bkt_children: Vec<String> = fs
        .readdir(bkt.ino)
        .unwrap()
        .into_iter()
        .map(|e| e.name)
        .collect();
    assert_eq!(bkt_children, vec!["dir", "other.bin"]);

    let dir = fs.lookup(bkt.ino, "dir").unwrap();
    let a = fs.lookup(dir.ino, "a.bin").unwrap();
    assert_eq!(a.kind, FileKind::File);
    assert_eq!(a.size, 10);

    // Idempotent: re-inserting keeps the same inode / shape.
    let a_ino = a.ino;
    fs.populate_from_listing([("s3/bkt/dir/a.bin", 10u64)]);
    assert_eq!(fs.lookup(dir.ino, "a.bin").unwrap().ino, a_ino);
}

#[test]
fn listed_nodes_use_the_configured_mount_owner() {
    let fs = ReadOnlyFs::new_with_owner(1000, 100);
    fs.populate_from_listing([("s3/bucket/file.bin", 4), ("s3/bucket/empty/", 0)]);

    let root = fs.getattr(ROOT_INO).unwrap();
    let s3 = fs.lookup(ROOT_INO, "s3").unwrap();
    let bucket = fs.lookup(s3.ino, "bucket").unwrap();
    let file = fs.lookup(bucket.ino, "file.bin").unwrap();
    let empty = fs.lookup(bucket.ino, "empty").unwrap();

    for attr in [root, s3, bucket, file, empty] {
        assert_eq!(attr.uid, 1000);
        assert_eq!(attr.gid, 100);
    }
}

#[test]
fn directory_markers_populate_hidden_empty_directories() {
    let fs = ReadOnlyFs::new();
    let count =
        fs.populate_from_listing([("s3/bkt/empty/", 0u64), ("s3/bkt/nonempty/file.bin", 5u64)]);
    assert_eq!(count, 2);

    let s3 = fs.lookup(ROOT_INO, "s3").unwrap();
    let bucket = fs.lookup(s3.ino, "bkt").unwrap();
    let entries = fs.readdir(bucket.ino).unwrap();
    let names: Vec<&str> = entries.iter().map(|entry| entry.name.as_str()).collect();
    assert_eq!(names, vec!["empty", "nonempty"]);

    let empty = fs.lookup(bucket.ino, "empty").unwrap();
    assert_eq!(empty.kind, FileKind::Directory);
    assert!(fs.readdir(empty.ino).unwrap().is_empty());
    assert_eq!(fs.parent_ino(empty.ino).unwrap(), bucket.ino);
    assert_eq!(
        fs.rmdir_marker_path(bucket.ino, "empty").unwrap(),
        Some("s3/bkt/empty/".to_string())
    );
}

#[test]
fn internal_orphan_objects_are_hidden_and_reserved() {
    let fs = ReadOnlyFs::new();
    let count = fs.populate_from_listing([
        ("s3/bkt/visible.bin", 1u64),
        ("s3/bkt/.__talon_internal/unlinked/stale/7", 5u64),
    ]);
    assert_eq!(count, 1);

    let s3 = fs.lookup(ROOT_INO, "s3").unwrap();
    let bucket = fs.lookup(s3.ino, "bkt").unwrap();
    assert_eq!(
        fs.lookup(bucket.ino, INTERNAL_OBJECT_PREFIX),
        Err(FsError::NotFound)
    );
    assert_eq!(
        fs.create(bucket.ino, INTERNAL_OBJECT_PREFIX),
        Err(FsError::Invalid)
    );
    assert_eq!(
        fs.mkdir(bucket.ino, INTERNAL_OBJECT_PREFIX),
        Err(FsError::Invalid)
    );
}

#[test]
fn populate_from_listing_rejects_multiply_rooted_paths() {
    let fs = ReadOnlyFs::new();
    let count = fs.populate_from_listing([
        ("s3/bkt/visible.bin", 1u64),
        ("//s3/bkt/ambiguous.bin", 2u64),
        ("//s3/bkt/ambiguous-dir/", 0u64),
        ("//s3/bkt/.__talon_internal/unlinked/stale/7", 5u64),
    ]);
    assert_eq!(count, 1);

    let s3 = fs.lookup(ROOT_INO, "s3").unwrap();
    let bucket = fs.lookup(s3.ino, "bkt").unwrap();
    assert_eq!(
        fs.lookup(bucket.ino, "ambiguous.bin"),
        Err(FsError::NotFound)
    );
    assert_eq!(
        fs.lookup(bucket.ino, "ambiguous-dir"),
        Err(FsError::NotFound)
    );
    assert_eq!(
        fs.lookup(bucket.ino, INTERNAL_OBJECT_PREFIX),
        Err(FsError::NotFound)
    );
}

#[test]
fn symlink_tracks_target_bytes_and_moves_as_a_nondirectory_object() {
    let fs = fs();
    let parent = data_dir(&fs);
    let target = b"a.bin".to_vec();
    assert_eq!(
        fs.new_symlink_path(parent.ino, "alias", &target).unwrap(),
        "s3/bucket/data/alias"
    );

    let link = fs.symlink(parent.ino, "alias", target.clone()).unwrap();
    assert_eq!(link.kind, FileKind::Symlink);
    assert_eq!(link.size, target.len() as u64);
    assert_eq!(link.perm, 0o777);
    assert_eq!(fs.readlink(link.ino).unwrap(), target);
    assert_eq!(
        fs.symlink(parent.ino, "alias", b"other".to_vec()),
        Err(FsError::Exists)
    );

    let plan = fs
        .file_rename_plan(parent.ino, "alias", parent.ino, "moved")
        .unwrap();
    fs.commit_file_rename(&plan).unwrap();
    assert_eq!(fs.lookup(parent.ino, "alias"), Err(FsError::NotFound));
    assert_eq!(fs.lookup(parent.ino, "moved").unwrap().ino, link.ino);
    assert_eq!(fs.readlink(link.ino).unwrap(), b"a.bin");

    fs.unlink(parent.ino, "moved").unwrap();
    assert_eq!(fs.getattr(link.ino), Err(FsError::NotFound));
}

#[test]
fn symlink_rejects_long_targets_and_names() {
    let fs = fs();
    let parent = data_dir(&fs);
    assert_eq!(
        fs.new_symlink_path(parent.ino, "alias", &vec![b'x'; 4096]),
        Err(FsError::NameTooLong)
    );
    assert_eq!(
        fs.new_symlink_path(parent.ino, &"x".repeat(256), b"target"),
        Err(FsError::NameTooLong)
    );
}

#[test]
fn hard_link_plan_marks_object_backed_kinds_for_refusal() {
    // The mount layer refuses a link whose plan reports `backend_object`
    // (#363): those kinds would need one backend copy per link path, and
    // object stores have no cross-key atomic write to keep the copies
    // equal. Mount-local special nodes carry no object and stay linkable,
    // so this pins which side of that branch each kind falls on.
    let fs = fs();
    let parent = data_dir(&fs);

    let file = fs.lookup(parent.ino, "a.bin").unwrap();
    let file_plan = fs
        .hard_link_plan(file.ino, parent.ino, "file-link.bin")
        .unwrap();
    assert!(
        file_plan.backend_object,
        "a regular file is object-backed, so link() must refuse it"
    );

    let symlink = fs
        .symlink(parent.ino, "sym", b"a.bin".to_vec())
        .expect("create symlink");
    let symlink_plan = fs
        .hard_link_plan(symlink.ino, parent.ino, "sym-link")
        .unwrap();
    assert!(
        symlink_plan.backend_object,
        "a symlink stores its target in an object, so link() must refuse it too"
    );

    let fifo_plan = fs.mknod_plan(parent.ino, "fifo", MODE_NAMED_PIPE | 0o644, 0, 0, 0, 0);
    let fifo = fs.commit_mknod(&fifo_plan.unwrap()).unwrap();
    let fifo_link = fs
        .hard_link_plan(fifo.ino, parent.ino, "fifo-link")
        .unwrap();
    assert!(
        !fifo_link.backend_object,
        "a mount-local special node has no object; linking it is a pure namespace op"
    );
}

#[test]
fn hard_links_share_inode_link_count_and_backend_paths() {
    let fs = fs();
    let parent = data_dir(&fs);
    let source = fs.lookup(parent.ino, "a.bin").unwrap();
    let plan = fs
        .hard_link_plan(source.ino, parent.ino, "linked.bin")
        .unwrap();
    assert_eq!(plan.source_path, "s3/bucket/data/a.bin");
    assert_eq!(plan.target_path, "s3/bucket/data/linked.bin");

    let linked = fs.commit_hard_link(&plan).unwrap();
    assert_eq!(linked.ino, source.ino);
    assert_eq!(linked.nlink, 2);
    assert_eq!(fs.lookup(parent.ino, "linked.bin").unwrap().ino, source.ino);
    assert_eq!(
        fs.inode_paths(source.ino).unwrap(),
        vec![
            "s3/bucket/data/a.bin".to_string(),
            "s3/bucket/data/linked.bin".to_string(),
        ]
    );
    let names: Vec<String> = fs
        .readdir(parent.ino)
        .unwrap()
        .into_iter()
        .map(|entry| entry.name)
        .collect();
    assert!(names.contains(&"a.bin".to_string()));
    assert!(names.contains(&"linked.bin".to_string()));

    let same_inode = fs
        .file_rename_plan(parent.ino, "a.bin", parent.ino, "linked.bin")
        .unwrap();
    assert_eq!(same_inode.source_path, same_inode.target_path);
    fs.commit_file_rename(&same_inode).unwrap();
    assert_eq!(fs.getattr(source.ino).unwrap().nlink, 2);

    let move_link = fs
        .file_rename_plan(parent.ino, "linked.bin", parent.ino, "moved.bin")
        .unwrap();
    fs.commit_file_rename(&move_link).unwrap();
    assert_eq!(
        fs.inode_paths(source.ino).unwrap(),
        vec![
            "s3/bucket/data/a.bin".to_string(),
            "s3/bucket/data/moved.bin".to_string(),
        ]
    );

    fs.unlink(parent.ino, "a.bin").unwrap();
    assert_eq!(fs.lookup(parent.ino, "a.bin"), Err(FsError::NotFound));
    assert_eq!(fs.lookup(parent.ino, "moved.bin").unwrap().nlink, 1);
    assert_eq!(
        fs.inode_paths(source.ino).unwrap(),
        vec!["s3/bucket/data/moved.bin".to_string()]
    );
}

#[test]
fn hard_links_reject_directories_conflicts_and_cross_bucket_targets() {
    let fs = fs();
    let source_parent = data_dir(&fs);
    let source = fs.lookup(source_parent.ino, "a.bin").unwrap();
    assert_eq!(
        fs.hard_link_plan(source.ino, source_parent.ino, "b.bin"),
        Err(FsError::Exists)
    );
    assert_eq!(
        fs.hard_link_plan(source_parent.ino, source_parent.ino, "dir-link"),
        Err(FsError::OperationNotPermitted)
    );

    let gcs = fs.lookup(ROOT_INO, "gcs").unwrap();
    let other = fs.lookup(gcs.ino, "other").unwrap();
    assert_eq!(
        fs.hard_link_plan(source.ino, other.ino, "linked.bin"),
        Err(FsError::CrossDevice)
    );
}

#[test]
fn mknod_creates_regular_and_mount_local_special_nodes() {
    let fs = fs();
    let parent = data_dir(&fs);
    let cases = [
        (MODE_REGULAR, FileKind::File, 0),
        (MODE_NAMED_PIPE, FileKind::NamedPipe, 0),
        (MODE_BLOCK_DEVICE, FileKind::BlockDevice, 0x0102),
        (MODE_CHAR_DEVICE, FileKind::CharDevice, 0x0304),
        (MODE_SOCKET, FileKind::Socket, 0),
    ];

    for (index, (mode, kind, rdev)) in cases.into_iter().enumerate() {
        let name = format!("node-{index}");
        let plan = fs
            .mknod_plan(parent.ino, &name, mode | 0o666, 0o022, rdev, 1000, 100)
            .unwrap();
        assert_eq!(plan.kind, kind);
        assert_eq!(plan.perm, 0o644);
        assert_eq!(plan.kind.has_backend_object(), kind == FileKind::File);
        let attr = fs.commit_mknod(&plan).unwrap();
        assert_eq!(attr.kind, kind);
        assert_eq!(attr.perm, 0o644);
        assert_eq!(
            attr.rdev,
            if matches!(kind, FileKind::BlockDevice | FileKind::CharDevice) {
                rdev
            } else {
                0
            }
        );
        assert_eq!(fs.lookup(parent.ino, &name).unwrap(), attr);
    }
}

#[test]
fn create_metadata_applies_credentials_umask_and_setgid_inheritance() {
    let fs = fs();
    let parent = data_dir(&fs);
    fs.set_metadata(
        parent.ino,
        0,
        0,
        &[],
        Some(0o2775),
        None,
        Some(42),
        None,
        None,
        false,
    )
    .unwrap();
    let (file, _) = fs
        .create_with_metadata(
            parent.ino,
            "owned.bin",
            OpenOptions {
                read: true,
                write: true,
                append: false,
            },
            0o666,
            0o027,
            1000,
            100,
        )
        .unwrap();
    assert_eq!(file.perm, 0o640);
    assert_eq!(file.uid, 1000);
    assert_eq!(file.gid, 42);

    let directory = fs
        .mkdir_with_metadata(parent.ino, "owned-dir", 0o777, 0o027, 1000, 100)
        .unwrap();
    assert_eq!(directory.perm, 0o2750);
    assert_eq!(directory.uid, 1000);
    assert_eq!(directory.gid, 42);
}

#[test]
fn chmod_chown_and_access_enforce_owner_rules() {
    let fs = fs();
    let file = fs.lookup(data_dir(&fs).ino, "a.bin").unwrap();
    let owned = fs
        .set_metadata(
            file.ino,
            0,
            0,
            &[],
            Some(0o6754),
            Some(1000),
            Some(100),
            None,
            None,
            false,
        )
        .unwrap();
    assert_eq!(owned.uid, 1000);
    assert_eq!(owned.gid, 100);
    assert_eq!(owned.perm, 0o754);

    let chmod = fs
        .set_metadata(
            file.ino,
            1000,
            100,
            &[],
            Some(0o6750),
            None,
            None,
            None,
            None,
            false,
        )
        .unwrap();
    assert_eq!(chmod.perm, 0o6750);
    assert_eq!(
        fs.set_metadata(
            file.ino,
            2000,
            200,
            &[],
            Some(0o600),
            None,
            None,
            None,
            None,
            false,
        ),
        Err(FsError::OperationNotPermitted)
    );

    let chgrp = fs
        .set_metadata(
            file.ino,
            1000,
            200,
            &[],
            None,
            None,
            Some(200),
            None,
            None,
            false,
        )
        .unwrap();
    assert_eq!(chgrp.gid, 200);
    assert_eq!(chgrp.perm & 0o6000, 0);
    assert_eq!(
        fs.set_metadata(
            file.ino,
            1000,
            200,
            &[],
            None,
            Some(2000),
            None,
            None,
            None,
            false,
        ),
        Err(FsError::OperationNotPermitted)
    );

    assert_eq!(fs.check_access(file.ino, 1000, 200, 0o6), Ok(()));
    assert_eq!(
        fs.check_access(file.ino, 3000, 300, 0o2),
        Err(FsError::PermissionDenied)
    );
}

#[test]
fn supplementary_groups_allow_chgrp_and_preserve_setgid() {
    let fs = fs();
    let file = fs.lookup(data_dir(&fs).ino, "a.bin").unwrap();
    fs.set_metadata(
        file.ino,
        0,
        0,
        &[],
        Some(0o750),
        Some(1000),
        Some(100),
        None,
        None,
        false,
    )
    .unwrap();

    let chgrp = fs
        .set_metadata(
            file.ino,
            1000,
            200,
            &[100, 300],
            None,
            None,
            Some(300),
            None,
            None,
            false,
        )
        .unwrap();
    assert_eq!(chgrp.gid, 300);

    let chmod = fs
        .set_metadata(
            file.ino,
            1000,
            200,
            &[300],
            Some(0o2750),
            None,
            None,
            None,
            None,
            false,
        )
        .unwrap();
    assert_eq!(chmod.perm, 0o2750);

    fs.set_metadata(
        file.ino,
        1000,
        200,
        &[300],
        Some(0o2670),
        None,
        None,
        None,
        None,
        false,
    )
    .unwrap();
    let cleared = fs
        .set_metadata(
            file.ino,
            2000,
            200,
            &[300],
            Some(0o670),
            None,
            None,
            None,
            None,
            false,
        )
        .unwrap();
    assert_eq!(cleared.perm, 0o670);
}

#[test]
fn mount_local_special_nodes_link_rename_and_unlink_without_backend_paths() {
    let fs = fs();
    let parent = data_dir(&fs);
    let plan = fs
        .mknod_plan(parent.ino, "fifo", MODE_NAMED_PIPE | 0o600, 0, 0, 1000, 100)
        .unwrap();
    let fifo = fs.commit_mknod(&plan).unwrap();

    let link = fs
        .hard_link_plan(fifo.ino, parent.ino, "fifo-link")
        .unwrap();
    assert!(!link.backend_object);
    assert_eq!(fs.commit_hard_link(&link).unwrap().nlink, 2);

    let rename = fs
        .file_rename_plan(parent.ino, "fifo-link", parent.ino, "fifo-moved")
        .unwrap();
    fs.commit_file_rename(&rename).unwrap();
    assert_eq!(
        fs.lookup(parent.ino, "fifo-moved").unwrap().kind,
        FileKind::NamedPipe
    );

    let unlink = fs.unlink_plan(parent.ino, "fifo").unwrap();
    assert!(!unlink.backend_object);
    fs.commit_unlink(&unlink).unwrap();
    assert_eq!(fs.lookup(parent.ino, "fifo"), Err(FsError::NotFound));
    assert_eq!(fs.lookup(parent.ino, "fifo-moved").unwrap().nlink, 1);
}

#[test]
fn mkdir_and_rmdir_enforce_empty_directory_invariants() {
    let fs = fs();
    let parent = data_dir(&fs);
    assert_eq!(
        fs.new_directory_marker_path(parent.ino, "new").unwrap(),
        "s3/bucket/data/new/"
    );
    let directory = fs.mkdir(parent.ino, "new").unwrap();
    assert_eq!(directory.kind, FileKind::Directory);
    assert_eq!(fs.parent_ino(directory.ino).unwrap(), parent.ino);
    assert_eq!(fs.mkdir(parent.ino, "new"), Err(FsError::Exists));

    let (_, fh) = fs.create(directory.ino, "child.bin").unwrap();
    fs.release(fh).unwrap();
    assert_eq!(
        fs.rmdir_marker_path(parent.ino, "new"),
        Err(FsError::NotEmpty)
    );
    assert_eq!(fs.rmdir(parent.ino, "new"), Err(FsError::NotEmpty));

    fs.unlink(directory.ino, "child.bin").unwrap();
    assert_eq!(
        fs.rmdir_marker_path(parent.ino, "new").unwrap(),
        Some("s3/bucket/data/new/".to_string())
    );
    fs.rmdir(parent.ino, "new").unwrap();
    assert_eq!(fs.lookup(parent.ino, "new"), Err(FsError::NotFound));
}

#[test]
fn directory_operations_reject_names_over_name_max() {
    let fs = fs();
    let parent = data_dir(&fs);
    let name = "x".repeat(256);

    assert_eq!(
        fs.new_directory_marker_path(parent.ino, &name),
        Err(FsError::NameTooLong)
    );
    assert_eq!(fs.lookup(parent.ino, &name), Err(FsError::NameTooLong));
    assert_eq!(fs.mkdir(parent.ino, &name), Err(FsError::NameTooLong));
    assert_eq!(
        fs.rmdir_marker_path(parent.ino, &name),
        Err(FsError::NameTooLong)
    );
    assert_eq!(fs.rmdir(parent.ino, &name), Err(FsError::NameTooLong));
}

#[test]
fn file_meta_recovers_path_and_size() {
    let fs = ReadOnlyFs::new();
    fs.insert_object("s3/bkt/dir/a.bin", 4096);
    let s3 = fs.lookup(ROOT_INO, "s3").unwrap();
    let bkt = fs.lookup(s3.ino, "bkt").unwrap();
    let dir = fs.lookup(bkt.ino, "dir").unwrap();
    let a = fs.lookup(dir.ino, "a.bin").unwrap();

    let fh = fs.open(a.ino).unwrap();
    let (path, size) = fs.file_meta(fh).unwrap();
    assert_eq!(path, "s3/bkt/dir/a.bin");
    assert_eq!(size, 4096);

    // Unknown handle → BadHandle; directory open is rejected upstream.
    assert_eq!(fs.file_meta(9999), Err(FsError::BadHandle));
}

#[test]
fn create_write_assembles_object_and_updates_size() {
    let fs = fs();
    let data = fs
        .lookup(fs.lookup(ROOT_INO, "s3").unwrap().ino, "bucket")
        .unwrap();
    let dir = fs.lookup(data.ino, "data").unwrap();
    let (attr, fh) = fs.create(dir.ino, "new.bin").unwrap();
    assert_eq!(attr.kind, FileKind::File);
    assert_eq!(attr.size, 0);
    // The new file is visible in the namespace at its full path.
    assert_eq!(fs.dirty_path(fh).as_deref(), Some("s3/bucket/data/new.bin"));

    // Sequential then random-offset writes assemble the whole object.
    assert_eq!(fs.write(fh, 0, b"hello ").unwrap(), 6);
    assert_eq!(fs.write(fh, 6, b"world").unwrap(), 5);
    // Overwrite a slice in the middle.
    assert_eq!(fs.write(fh, 0, b"HELLO").unwrap(), 5);
    assert_eq!(fs.dirty_bytes(fh).unwrap(), b"HELLO world");
    // Node size reflects the assembled length.
    assert_eq!(fs.getattr(attr.ino).unwrap().size, 11);
}

#[test]
fn write_past_end_extends_with_zeros() {
    let fs = fs();
    let (_, fh) = fs.create(data_dir(&fs).ino, "sparse.bin").unwrap();
    // Write at offset 5 with nothing before → bytes 0..5 are zero-filled.
    fs.write(fh, 5, b"XY").unwrap();
    assert_eq!(fs.dirty_bytes(fh).unwrap(), vec![0, 0, 0, 0, 0, b'X', b'Y']);
}

#[test]
fn truncate_resizes_buffer_and_size() {
    let fs = fs();
    let (attr, fh) = fs.create(data_dir(&fs).ino, "t.bin").unwrap();
    fs.write(fh, 0, b"0123456789").unwrap();
    fs.truncate(fh, 4).unwrap();
    assert_eq!(fs.dirty_bytes(fh).unwrap(), b"0123");
    assert_eq!(fs.getattr(attr.ino).unwrap().size, 4);
    // Extend.
    fs.truncate(fh, 6).unwrap();
    assert_eq!(
        fs.dirty_bytes(fh).unwrap(),
        vec![b'0', b'1', b'2', b'3', 0, 0]
    );
}

#[test]
fn truncate_plans_do_not_change_visible_state_before_commit() {
    let fs = fs();
    let file = fs.lookup(data_dir(&fs).ino, "a.bin").unwrap();
    let write_fh = fs
        .open_with_options(
            file.ino,
            OpenOptions {
                read: true,
                write: true,
                append: false,
            },
            Some(b"abcde".to_vec()),
        )
        .unwrap();

    let (path, planned) = fs.truncate_handle_plan(write_fh, 3).unwrap();
    assert_eq!(path, "s3/bucket/data/a.bin");
    assert_eq!(planned, b"abc");
    assert_eq!(fs.getattr(file.ino).unwrap().size, 5);
    assert_eq!(fs.dirty_bytes(write_fh).unwrap(), b"abcde");

    let committed = fs.commit_handle_contents(write_fh, planned).unwrap();
    assert_eq!(committed.size, 3);
    assert_eq!(fs.dirty_bytes(write_fh).unwrap(), b"abc");

    let (path, planned) = fs
        .truncate_inode_plan(file.ino, 6, b"abc".to_vec())
        .unwrap();
    assert_eq!(path, "s3/bucket/data/a.bin");
    assert_eq!(planned, vec![b'a', b'b', b'c', 0, 0, 0]);
    assert_eq!(fs.getattr(file.ino).unwrap().size, 3);

    fs.commit_inode_contents(file.ino, planned).unwrap();
    assert_eq!(fs.getattr(file.ino).unwrap().size, 6);
    assert_eq!(
        fs.dirty_bytes(write_fh).unwrap(),
        vec![b'a', b'b', b'c', 0, 0, 0]
    );
}

#[test]
fn file_rename_preserves_inode_and_updates_open_handles() {
    let fs = fs();
    let parent = data_dir(&fs);
    let source = fs.lookup(parent.ino, "a.bin").unwrap();
    let fh = fs
        .open_with_options(
            source.ino,
            OpenOptions {
                read: true,
                write: true,
                append: false,
            },
            Some(b"contents".to_vec()),
        )
        .unwrap();

    let plan = fs
        .file_rename_plan(parent.ino, "a.bin", parent.ino, "renamed.bin")
        .unwrap();
    assert_eq!(plan.source_path, "s3/bucket/data/a.bin");
    assert_eq!(plan.target_path, "s3/bucket/data/renamed.bin");
    assert_eq!(fs.lookup(parent.ino, "a.bin").unwrap().ino, source.ino);

    fs.commit_file_rename(&plan).unwrap();
    assert_eq!(fs.lookup(parent.ino, "a.bin"), Err(FsError::NotFound));
    assert_eq!(
        fs.lookup(parent.ino, "renamed.bin").unwrap().ino,
        source.ino
    );
    assert_eq!(
        fs.dirty_path(fh).as_deref(),
        Some("s3/bucket/data/renamed.bin")
    );
}

#[test]
fn file_rename_replaces_a_regular_file_and_rejects_directories() {
    let fs = fs();
    let parent = data_dir(&fs);
    let source = fs.lookup(parent.ino, "a.bin").unwrap();
    let replaced = fs.lookup(parent.ino, "b.bin").unwrap();

    let plan = fs
        .file_rename_plan(parent.ino, "a.bin", parent.ino, "b.bin")
        .unwrap();
    assert_eq!(plan.target, Some((replaced.ino, 500)));
    fs.commit_file_rename(&plan).unwrap();
    assert_eq!(fs.lookup(parent.ino, "b.bin").unwrap().ino, source.ino);
    assert_eq!(fs.getattr(replaced.ino), Err(FsError::NotFound));

    assert_eq!(
        fs.file_rename_plan(
            fs.lookup(ROOT_INO, "s3").unwrap().ino,
            "bucket",
            parent.ino,
            "bucket"
        ),
        Err(FsError::IsDir)
    );
}

#[test]
fn file_rename_updates_replaced_inode_ctime_when_links_remain() {
    let fs = fs();
    let parent = data_dir(&fs);
    let source = fs.lookup(parent.ino, "a.bin").unwrap();
    let target = fs.lookup(parent.ino, "b.bin").unwrap();
    let link = fs
        .hard_link_plan(target.ino, parent.ino, "b-link.bin")
        .unwrap();
    fs.commit_hard_link(&link).unwrap();
    let before = fs.getattr(target.ino).unwrap().ctime;
    std::thread::sleep(std::time::Duration::from_millis(1));

    let rename = fs
        .file_rename_plan(parent.ino, "a.bin", parent.ino, "b.bin")
        .unwrap();
    fs.commit_file_rename(&rename).unwrap();

    let remaining = fs.lookup(parent.ino, "b-link.bin").unwrap();
    assert_eq!(remaining.ino, target.ino);
    assert_eq!(remaining.nlink, 1);
    assert!(remaining.ctime > before);
    assert_eq!(fs.lookup(parent.ino, "b.bin").unwrap().ino, source.ino);
}

#[test]
fn directory_rename_rewrites_subtree_paths_and_open_handles() {
    let fs = fs();
    let s3 = fs.lookup(ROOT_INO, "s3").unwrap();
    let bucket = fs.lookup(s3.ino, "bucket").unwrap();
    let source = fs.lookup(bucket.ino, "data").unwrap();
    let file = fs.lookup(source.ino, "a.bin").unwrap();
    let fh = fs
        .open_with_options(
            file.ino,
            OpenOptions {
                read: true,
                write: true,
                append: false,
            },
            Some(b"abc".to_vec()),
        )
        .unwrap();

    let plan = fs
        .directory_rename_plan(bucket.ino, "data", bucket.ino, "moved")
        .unwrap();
    assert_eq!(plan.entries.len(), 2);
    assert!(plan.entries.iter().any(|entry| {
        entry.source_path == "s3/bucket/data/a.bin" && entry.target_path == "s3/bucket/moved/a.bin"
    }));
    fs.commit_directory_rename(&plan).unwrap();

    assert_eq!(fs.lookup(bucket.ino, "data"), Err(FsError::NotFound));
    let moved = fs.lookup(bucket.ino, "moved").unwrap();
    assert_eq!(moved.ino, source.ino);
    assert_eq!(fs.lookup(moved.ino, "a.bin").unwrap().ino, file.ino);
    assert_eq!(fs.dirty_path(fh).as_deref(), Some("s3/bucket/moved/a.bin"));
}

#[test]
fn directory_rename_moves_only_hard_link_dentries_inside_the_subtree() {
    let fs = fs();
    let s3 = fs.lookup(ROOT_INO, "s3").unwrap();
    let bucket = fs.lookup(s3.ino, "bucket").unwrap();
    let source = fs.lookup(bucket.ino, "data").unwrap();
    let file = fs.lookup(source.ino, "a.bin").unwrap();
    let external = fs
        .hard_link_plan(file.ino, bucket.ino, "external.bin")
        .unwrap();
    fs.commit_hard_link(&external).unwrap();

    let plan = fs
        .directory_rename_plan(bucket.ino, "data", bucket.ino, "moved")
        .unwrap();
    assert!(plan.entries.iter().any(|entry| {
        entry.source_path == "s3/bucket/data/a.bin" && entry.target_path == "s3/bucket/moved/a.bin"
    }));
    assert!(!plan
        .entries
        .iter()
        .any(|entry| entry.source_path == "s3/bucket/external.bin"));
    fs.commit_directory_rename(&plan).unwrap();

    let moved = fs.lookup(bucket.ino, "moved").unwrap();
    assert_eq!(fs.lookup(moved.ino, "a.bin").unwrap().ino, file.ino);
    assert_eq!(fs.lookup(bucket.ino, "external.bin").unwrap().ino, file.ino);
    assert_eq!(
        fs.inode_paths(file.ino).unwrap(),
        vec![
            "s3/bucket/external.bin".to_string(),
            "s3/bucket/moved/a.bin".to_string(),
        ]
    );
}

#[test]
fn directory_rename_rejects_cycles_and_nonempty_targets() {
    let fs = fs();
    let s3 = fs.lookup(ROOT_INO, "s3").unwrap();
    let bucket = fs.lookup(s3.ino, "bucket").unwrap();
    let source = fs.lookup(bucket.ino, "data").unwrap();
    assert_eq!(
        fs.directory_rename_plan(bucket.ino, "data", source.ino, "nested"),
        Err(FsError::Invalid)
    );

    fs.insert_object("s3/bucket/target/file.bin", 1);
    assert_eq!(
        fs.directory_rename_plan(bucket.ino, "data", bucket.ino, "target"),
        Err(FsError::NotEmpty)
    );
}

#[test]
fn unlink_removes_node_and_returns_path() {
    let fs = fs();
    let bucket = fs
        .lookup(fs.lookup(ROOT_INO, "s3").unwrap().ino, "bucket")
        .unwrap();
    let dir = fs.lookup(bucket.ino, "data").unwrap();
    // a.bin exists.
    assert!(fs.lookup(dir.ino, "a.bin").is_ok());
    let path = fs.unlink(dir.ino, "a.bin").unwrap();
    assert_eq!(path, "s3/bucket/data/a.bin");
    // Now gone from the namespace.
    assert_eq!(fs.lookup(dir.ino, "a.bin"), Err(FsError::NotFound));
    // Unlinking a missing name errors.
    assert_eq!(fs.unlink(dir.ino, "a.bin"), Err(FsError::NotFound));
}

#[test]
fn unlink_retains_an_open_inode_under_an_orphan_path() {
    let fs = fs();
    let dir = data_dir(&fs);
    let file = fs.lookup(dir.ino, "a.bin").unwrap();
    let fh = fs
        .open_with_options(
            file.ino,
            OpenOptions {
                read: true,
                write: true,
                append: false,
            },
            Some(b"contents".to_vec()),
        )
        .unwrap();

    let plan = fs.unlink_plan(dir.ino, "a.bin").unwrap();
    let orphan_path = plan.orphan_path.clone().unwrap();
    assert!(orphan_path.contains("/.__talon_internal/unlinked/"));
    assert_eq!(
        plan.buffered_contents,
        Some(WritebackSource::Memory(b"contents".to_vec()))
    );

    fs.commit_unlink(&plan).unwrap();
    assert_eq!(fs.lookup(dir.ino, "a.bin"), Err(FsError::NotFound));
    assert_eq!(fs.getattr(file.ino).unwrap().nlink, 0);
    assert_eq!(fs.dirty_path(fh).as_deref(), Some(orphan_path.as_str()));

    fs.write(fh, 8, b"-tail").unwrap();
    assert_eq!(fs.dirty_bytes(fh).unwrap(), b"contents-tail");
    assert_eq!(
        fs.release_cleanup_path(fh).unwrap().as_deref(),
        Some(orphan_path.as_str())
    );
    fs.release(fh).unwrap();
    assert_eq!(fs.getattr(file.ino), Err(FsError::NotFound));
}

#[test]
fn write_and_release_handle_lifecycle() {
    let fs = fs();
    let (_, fh) = fs.create(data_dir(&fs).ino, "x.bin").unwrap();
    assert!(fs.dirty_bytes(fh).is_some());
    fs.release(fh).unwrap();
    // After release the write buffer is gone.
    assert!(fs.dirty_bytes(fh).is_none());
    assert_eq!(fs.write(fh, 0, b"z"), Err(FsError::BadHandle));
}

#[test]
fn create_rejects_existing_name() {
    let fs = fs();
    let bucket = fs
        .lookup(fs.lookup(ROOT_INO, "s3").unwrap().ino, "bucket")
        .unwrap();
    let dir = fs.lookup(bucket.ino, "data").unwrap();
    assert_eq!(fs.create(dir.ino, "a.bin"), Err(FsError::Exists));
}

#[test]
fn non_truncating_write_open_preserves_existing_contents() {
    let fs = fs();
    let file = fs.lookup(data_dir(&fs).ino, "a.bin").unwrap();
    let fh = fs
        .open_with_options(
            file.ino,
            OpenOptions {
                read: true,
                write: true,
                append: false,
            },
            Some(b"existing".to_vec()),
        )
        .unwrap();

    fs.write(fh, 3, b"XYZ").unwrap();
    assert_eq!(fs.dirty_bytes(fh).unwrap(), b"exiXYZng");
    assert_eq!(
        fs.read_source(fh, 0, 8).unwrap(),
        ReadSource::Buffered(b"exiXYZng".to_vec())
    );
}

#[test]
fn append_handle_ignores_the_supplied_offset() {
    let fs = fs();
    let file = fs.lookup(data_dir(&fs).ino, "a.bin").unwrap();
    let fh = fs
        .open_with_options(
            file.ino,
            OpenOptions {
                read: false,
                write: true,
                append: true,
            },
            Some(b"base".to_vec()),
        )
        .unwrap();

    fs.write(fh, 0, b"-tail").unwrap();
    assert_eq!(fs.dirty_bytes(fh).unwrap(), b"base-tail");
    assert_eq!(fs.read_source(fh, 0, 32), Err(FsError::BadHandle));
}

#[test]
fn read_only_truncating_open_mutates_but_does_not_allow_write() {
    let fs = fs();
    let file = fs.lookup(data_dir(&fs).ino, "a.bin").unwrap();
    let fh = fs
        .open_with_options(
            file.ino,
            OpenOptions {
                read: true,
                write: false,
                append: false,
            },
            Some(Vec::new()),
        )
        .unwrap();

    assert_eq!(
        fs.read_source(fh, 0, 32).unwrap(),
        ReadSource::Buffered(Vec::new())
    );
    assert_eq!(fs.write(fh, 0, b"x"), Err(FsError::BadHandle));
    assert_eq!(fs.dirty_bytes(fh).unwrap(), Vec::<u8>::new());
}

#[test]
fn create_rejects_paths_without_backend_and_bucket() {
    let fs = ReadOnlyFs::new();
    assert_eq!(fs.create(ROOT_INO, "orphan.bin"), Err(FsError::Invalid));
}

/// The namespace lives behind a single Mutex, so with `lock().unwrap()` one
/// panic while holding it poisoned the lock and made *every* subsequent
/// FUSE op panic — the mount hung rather than erroring, and could not be
/// unmounted cleanly. Poison recovery degrades that to a normal error.
#[test]
fn namespace_survives_a_panic_under_its_lock() {
    use std::sync::Arc;

    let fs = Arc::new(fs());
    let s3 = fs.lookup(ROOT_INO, "s3").unwrap();

    // Panic while the namespace lock is actually held, exactly as a bug on
    // the FUSE thread mid-operation would (e.g. an arithmetic overflow in
    // an op that has already taken the guard).
    let fs2 = Arc::clone(&fs);
    let panicked = std::thread::spawn(move || {
        let mut g = fs2.inner.lock_recover();
        // A mutation lands before the panic, so we can also check the data
        // is still there afterwards rather than silently reset.
        g.next_fh += 100;
        panic!("bug on the FUSE thread while holding the namespace lock");
    })
    .join();
    assert!(panicked.is_err(), "the thread must actually have panicked");
    assert!(
        fs.inner.is_poisoned(),
        "the namespace mutex must actually be poisoned"
    );

    // Every read op still works, and the pre-panic mutation is visible.
    assert_eq!(fs.lookup(ROOT_INO, "s3").unwrap().ino, s3.ino);
    let bucket = fs.lookup(s3.ino, "bucket").unwrap();
    let dir = fs.lookup(bucket.ino, "data").unwrap();
    assert!(fs.lookup(dir.ino, "a.bin").is_ok());
    assert!(fs.getattr(ROOT_INO).is_ok());
    assert!(fs.readdir(dir.ino).is_ok());

    // And write ops: a fresh handle still opens, writes and releases.
    let (_, fh) = fs.create(dir.ino, "after-panic.bin").unwrap();
    assert_eq!(fs.write(fh, 0, b"ok").unwrap(), 2);
    assert_eq!(fs.dirty_bytes(fh).unwrap(), b"ok");
    fs.release(fh).unwrap();
}

/// Large sparse writes spill to a file rather than allocating the hole.
#[test]
fn write_past_the_memory_cap_uses_sparse_staging() {
    let fs = fs()
        .with_max_object_bytes(1024)
        .with_max_logical_object_bytes(8192);
    let (attr, fh) = fs
        .create_with_options(
            data_dir(&fs).ino,
            "big.bin",
            OpenOptions {
                read: true,
                write: true,
                append: false,
            },
        )
        .unwrap();

    // A nonsensical logical size is still rejected.
    assert_eq!(fs.write(fh, 1 << 40, b"x"), Err(FsError::TooLarge));
    assert_eq!(fs.write(fh, 4096, b"x").unwrap(), 1);
    assert_eq!(fs.getattr(attr.ino).unwrap().size, 4097);
    assert!(matches!(
        fs.dirty_source(fh),
        Some(WritebackSource::File { len: 4097, .. })
    ));
    assert_eq!(
        fs.read_source(fh, 4094, 3).unwrap(),
        ReadSource::Buffered(vec![0, 0, b'x'])
    );
}

/// `offset + data.len()` overflowed `usize`: a debug panic while holding the
/// global mutex (poisoning it and bricking every later op), a silent wrap in
/// release. It is now a checked add.
#[test]
fn write_offset_overflow_is_efbig_not_a_panic() {
    let fs = fs();
    let (_, fh) = fs.create(data_dir(&fs).ino, "ovf.bin").unwrap();
    assert_eq!(fs.write(fh, u64::MAX, b"xyz"), Err(FsError::TooLarge));
    assert_eq!(fs.write(fh, u64::MAX - 1, b"xyz"), Err(FsError::TooLarge));
    // The filesystem is still usable afterwards (no poisoned lock).
    assert_eq!(fs.write(fh, 0, b"ok").unwrap(), 2);
    assert_eq!(fs.dirty_bytes(fh).unwrap(), b"ok");
}

/// `truncate -s 1P file` reached `buf.resize(size)` directly.
#[test]
fn truncate_past_the_cap_is_efbig() {
    let fs = fs().with_max_object_bytes(1024);
    let (attr, fh) = fs.create(data_dir(&fs).ino, "t.bin").unwrap();
    fs.write(fh, 0, b"seed").unwrap();

    assert_eq!(fs.truncate(fh, 1 << 50), Err(FsError::TooLarge));
    assert_eq!(fs.truncate(fh, 1025), Err(FsError::TooLarge));
    // Untouched by the rejected calls.
    assert_eq!(fs.dirty_bytes(fh).unwrap(), b"seed");
    assert_eq!(fs.getattr(attr.ino).unwrap().size, 4);

    // At the cap is fine.
    fs.truncate(fh, 1024).unwrap();
    assert_eq!(fs.dirty_bytes(fh).unwrap().len(), 1024);
}

/// A bad handle is EBADF regardless of how absurd the size argument is.
#[test]
fn bad_handle_outranks_the_size_check() {
    let fs = ReadOnlyFs::new().with_max_object_bytes(16);
    assert_eq!(fs.write(9999, 1 << 40, b"x"), Err(FsError::BadHandle));
    assert_eq!(fs.truncate(9999, 1 << 40), Err(FsError::BadHandle));
}

#[test]
fn default_cap_is_applied_and_overridable() {
    assert_eq!(
        ReadOnlyFs::new().max_object_bytes(),
        DEFAULT_MAX_OBJECT_BYTES
    );
    assert_eq!(
        ReadOnlyFs::new()
            .with_max_object_bytes(7)
            .max_object_bytes(),
        7
    );
}

/// Regression: a non-truncating write open must NOT start an empty dirty
/// buffer. Doing so meant `open(O_RDWR)` + `close()` PUT zero bytes over a
/// live object — silent remote data loss with no write ever issued.
#[test]
fn open_write_preserves_existing_contents() {
    let fs = fs();
    let bucket = fs
        .lookup(fs.lookup(ROOT_INO, "s3").unwrap().ino, "bucket")
        .unwrap();
    let dir = fs.lookup(bucket.ino, "data").unwrap();
    let file = fs.lookup(dir.ino, "a.bin").unwrap();
    let fh = fs
        .open_with_options(
            file.ino,
            OpenOptions {
                read: true,
                write: true,
                append: false,
            },
            Some(b"existing".to_vec()),
        )
        .unwrap();
    assert_eq!(fs.dirty_bytes(fh).unwrap(), b"existing");
    assert_eq!(fs.getattr(file.ino).unwrap().size, 8);
    fs.write(fh, 0, b"new").unwrap();
    assert_eq!(fs.dirty_bytes(fh).unwrap(), b"newsting");
}

#[test]
fn open_write_with_truncate_resets_size_and_opens_a_write_handle() {
    let fs = fs();
    let bucket = fs
        .lookup(fs.lookup(ROOT_INO, "s3").unwrap().ino, "bucket")
        .unwrap();
    let dir = fs.lookup(bucket.ino, "data").unwrap();
    let file = fs.lookup(dir.ino, "a.bin").unwrap();

    let fh = fs
        .open_with_options(
            file.ino,
            OpenOptions {
                read: false,
                write: true,
                append: false,
            },
            Some(Vec::new()),
        )
        .unwrap();
    assert_eq!(fs.dirty_bytes(fh).unwrap(), Vec::<u8>::new());
    assert_eq!(fs.getattr(file.ino).unwrap().size, 0);
    fs.write(fh, 0, b"new contents").unwrap();
    assert_eq!(fs.dirty_bytes(fh).unwrap(), b"new contents");
}

#[test]
fn open_write_on_a_directory_is_isdir() {
    let fs = fs();
    let s3 = fs.lookup(ROOT_INO, "s3").unwrap();
    assert_eq!(
        fs.open_with_options(
            s3.ino,
            OpenOptions {
                read: false,
                write: true,
                append: false,
            },
            Some(Vec::new()),
        ),
        Err(FsError::IsDir)
    );
}
