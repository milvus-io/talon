//! Worker data-plane connections.

pub mod connection_admission;
pub mod sendfile;
#[cfg(target_os = "linux")]
pub mod splice;
pub mod tokio_conn;
#[cfg(target_os = "linux")]
pub mod uring_conn;
#[cfg(target_os = "linux")]
pub mod uring_serve;
