//! Nonblocking acquisition for worker state protected by standard locks.

/// Skip contention and preserve the panic on a poisoned lock.
pub(crate) fn uncontended<T>(result: std::sync::TryLockResult<T>) -> Option<T> {
    match result {
        Err(std::sync::TryLockError::WouldBlock) => None,
        acquired => Some(acquired.unwrap()),
    }
}
