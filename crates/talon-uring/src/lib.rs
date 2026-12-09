//! Native cache I/O and task ownership on the caller's existing Monoio ring.
use std::{
    io,
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
};

mod aligned;
pub use aligned::{AlignedBuf, Download, PageChecksums, Payload};
mod direct;
pub use direct::DirectIoAlignment;
mod read;
pub use read::{open_read, read_file};

mod local;
pub use local::{
    on_ring, require_ring, ring_id, sleep, spawn_background, spawn_cancellable, spawn_local,
    timeout, LocalRing,
};

/// Publish an immutable cache file. Must run on a native io_uring runtime.
/// Both payload and metadata use native open/write/fsync/rename operations.
pub async fn atomic_write(path: &Path, bytes: bytes::Bytes) -> io::Result<()> {
    atomic_write_inner(path, bytes, false, false)
        .await
        .map(|_| ())
}

/// Write the original download allocation, including its initialized tail.
/// Logical length is unchanged; files keep padding without a truncate. External
/// admissions without a safe aligned view use buffered I/O without copying.
/// Returns the published data file's allocated bytes (`st_blocks * 512`).
pub async fn atomic_write_payload(
    path: &Path,
    payload: Payload,
    alignment: DirectIoAlignment,
) -> io::Result<u64> {
    let allocated = match payload.direct_bytes(alignment) {
        Some(bytes) => atomic_write_inner(path, bytes, true, true).await,
        None => atomic_write_inner(path, payload.into_bytes(), false, true).await,
    }?;
    Ok(allocated.expect("payload writes always measure allocation"))
}

/// Journaled page publication: the durable intent owns the staging name, so
/// recovery can remove it by exact path. The caller owns the mutation through
/// completion and records residency only after this function returns.
pub async fn atomic_write_payload_staged(
    path: &Path,
    staged: &Path,
    payload: Payload,
    alignment: DirectIoAlignment,
) -> io::Result<u64> {
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::other("missing page parent"))?;
    create_dirs(parent).await?;
    // The store root already exists durably. Publish the shard and block dirs
    // even if a concurrent mkdir observed them before their creator synced.
    for directory in [parent.parent().and_then(Path::parent), parent.parent()]
        .into_iter()
        .flatten()
    {
        let file = monoio::fs::File::open(directory).await?;
        file.sync_all().await?;
        file.close().await?;
    }
    atomic_write_payload_staged_in_dir(path, staged, payload, alignment).await
}

/// Publish a journal-owned staged file in an existing directory whose
/// ancestor links the caller has made durable.
pub async fn atomic_write_payload_staged_in_dir(
    path: &Path,
    staged: &Path,
    payload: Payload,
    alignment: DirectIoAlignment,
) -> io::Result<u64> {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::other("missing page parent"))?;
    let (bytes, direct) = match payload.direct_bytes(alignment) {
        Some(bytes) => (bytes, true),
        None => (payload.into_bytes(), false),
    };
    let file = monoio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .custom_flags(if direct { libc::O_DIRECT } else { 0 })
        .open(staged)
        .await?;
    file.write_all_at(bytes, 0).await.0?;
    file.sync_all().await?;
    let allocated = file.metadata().await?.blocks() * 512;
    file.close().await?;
    monoio::fs::rename(staged, path).await?;
    let directory = monoio::fs::File::open(parent).await?;
    directory.sync_all().await?;
    directory.close().await?;
    Ok(allocated)
}

async fn atomic_write_inner(
    path: &Path,
    bytes: bytes::Bytes,
    direct: bool,
    measure_allocation: bool,
) -> io::Result<Option<u64>> {
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);
    atomic_write_with_sequence(path, bytes, direct, measure_allocation, &SEQUENCE).await
}

async fn atomic_write_with_sequence(
    path: &Path,
    bytes: bytes::Bytes,
    direct: bool,
    measure_allocation: bool,
    sequence: &AtomicU64,
) -> io::Result<Option<u64>> {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::other("cache file has no parent"))?;
    create_dirs(parent).await?;
    let name = path
        .file_name()
        .ok_or_else(|| io::Error::other("cache file has no name"))?;
    let (staged, file) = loop {
        let next = sequence.fetch_add(1, Ordering::Relaxed);
        let mut staged_name = name.to_os_string();
        staged_name.push(format!(".tmp.{}.{next}", std::process::id()));
        let staged = path.with_file_name(staged_name);
        match monoio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .custom_flags(if direct { libc::O_DIRECT } else { 0 })
            .open(&staged)
            .await
        {
            Ok(file) => break (staged, file),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    };
    // Cleanup is allowed only after create_new proves that we own this file.
    let result = async {
        file.write_all_at(bytes, 0).await.0?;
        file.sync_all().await?;
        let allocated = if measure_allocation {
            // st_blocks uses fixed 512-byte units, independent of Direct I/O alignment.
            Some(file.metadata().await?.blocks() * 512)
        } else {
            None
        };
        file.close().await?;
        monoio::fs::rename(&staged, path).await?;
        Ok(allocated)
    }
    .await;
    if result.is_err() {
        let _ = monoio::fs::remove_file(&staged).await;
    }
    result
}

// Monoio 0.2.4's recursive helper uses synchronous metadata and does not tolerate
// concurrent creation of intermediate directories. Concurrent page fills need
// both mkdir and the EEXIST directory check to stay on the ring.
async fn create_dirs(path: &Path) -> io::Result<()> {
    let mut missing = Vec::new();
    let mut current = path;
    loop {
        match ensure_dir(current).await {
            Ok(()) => break,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                missing.push(current);
                current = current.parent().ok_or(error)?;
                if current.as_os_str().is_empty() {
                    break;
                }
            }
            Err(error) => return Err(error),
        }
    }
    for path in missing.into_iter().rev() {
        ensure_dir(path).await?;
    }
    Ok(())
}

async fn ensure_dir(path: &Path) -> io::Result<()> {
    match monoio::fs::create_dir(path).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            let file = monoio::fs::File::open(path).await?;
            let directory = file.metadata().await?.is_dir();
            file.close().await?;
            if directory {
                Ok(())
            } else {
                Err(error)
            }
        }
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[ignore = "requires a kernel/container allowing native io_uring"]
    fn staging_collision_preserves_existing_file() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("block");
        let pid = std::process::id();
        let occupied = root.path().join(format!("block.tmp.{pid}.0"));
        let available = root.path().join(format!("block.tmp.{pid}.1"));
        let sequence = AtomicU64::new(0);
        std::fs::write(&occupied, b"owned by another writer").unwrap();
        monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
            .enable_timer()
            .build()
            .unwrap()
            .block_on(async {
                monoio::time::timeout(
                    std::time::Duration::from_secs(2),
                    atomic_write_with_sequence(
                        &path,
                        bytes::Bytes::from_static(b"complete"),
                        false,
                        false,
                        &sequence,
                    ),
                )
                .await
                .expect("staging collision must advance to the next candidate")
                .unwrap();
            });

        assert_eq!(sequence.load(Ordering::Relaxed), 2);
        assert_eq!(std::fs::read(path).unwrap(), b"complete");
        assert_eq!(std::fs::read(occupied).unwrap(), b"owned by another writer");
        assert!(!available.exists());
    }
}
