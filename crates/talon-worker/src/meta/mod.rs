//! In-memory residency primitives shared by the index and eviction policy.

pub(crate) mod block_key;
pub(crate) mod clock;
pub(crate) mod compact;
pub(crate) mod lock;
pub(crate) mod lookup;
pub(crate) mod packed;
pub(crate) mod page_state;
pub(crate) mod page_table;
pub(crate) mod unit;
