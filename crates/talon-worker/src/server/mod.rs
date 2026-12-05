//! Worker data-plane connections and administration.

pub mod connection_admission;
pub mod dynamic_config;
pub mod observability;
#[cfg(target_os = "linux")]
pub mod splice;
pub mod tokio_conn;
#[cfg(target_os = "linux")]
pub mod uring_conn;
#[cfg(target_os = "linux")]
pub mod uring_serve;
