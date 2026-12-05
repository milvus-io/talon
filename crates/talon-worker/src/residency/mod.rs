//! In-memory residency primitives shared by the index and eviction policy.

pub(crate) mod compact;
pub(crate) mod packed;
pub(crate) mod page_state;
pub(crate) mod page_table;
pub(crate) mod unit;
