//! Block residency and cache eviction indexes.

pub(crate) mod access;
pub mod eviction;

pub use access::{BlockIndex, Presence};
