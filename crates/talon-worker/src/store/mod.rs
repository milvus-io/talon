//! Worker cache stores and their durable catalog.

pub mod block_store;
pub(crate) mod catalog;
pub(crate) mod data_error;
pub mod memory_store;
pub mod paged_store;
pub mod small_store;

#[cfg(all(test, target_os = "linux"))]
pub(crate) fn preallocate_past_eof(path: &std::path::Path) {
    use std::os::{fd::AsRawFd, unix::fs::MetadataExt};
    let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    let before = file.metadata().unwrap();
    // SAFETY: the descriptor remains open throughout fallocate.
    let result = unsafe {
        libc::fallocate(
            file.as_raw_fd(),
            libc::FALLOC_FL_KEEP_SIZE,
            1 << 20,
            1 << 20,
        )
    };
    assert_eq!(result, 0, "{}", std::io::Error::last_os_error());
    let metadata = file.metadata().unwrap();
    assert_eq!(metadata.len(), before.len());
    assert!(metadata.blocks() * 512 >= before.blocks() * 512 + (1 << 19));
}
