//! Bounded dirty queue for legacy keyed recency checkpointing.
use super::{format, key::SmallKey};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

const MAX_DIRTY_KEYS: usize = 262_144;
const MAX_DIRTY_BYTES: usize = 64 << 20;

#[derive(Default)]
struct Pending {
    keys: HashMap<usize, Arc<DirtyAccess>>,
    bytes: usize,
}

#[derive(Default)]
pub(crate) struct DirtyQueue {
    pending: Mutex<Pending>,
    overflow: AtomicBool,
    enabled: AtomicBool,
}

/// Attached to packed read tokens when access tracking is enabled. The
/// queue owns metadata, never a payload pin; the weak back-reference avoids a cycle.
pub(crate) struct DirtyAccess {
    key: SmallKey,
    clock: Arc<AtomicU64>,
    queue: Weak<DirtyQueue>,
    pending: AtomicBool,
}
impl DirtyAccess {
    pub(super) fn clock(&self) -> &Arc<AtomicU64> {
        &self.clock
    }
    pub(super) fn touch(self: &Arc<Self>) {
        // Every hit publishes its timestamp even when already pending. The
        // consumer resets before sampling, so a racing hit belongs to this or
        // the next flush; it cannot be cleared after the sample.
        if self.pending.swap(true, Ordering::AcqRel) {
            return;
        }
        let Some(queue) = self.queue.upgrade() else {
            return;
        };
        let mut pending = queue.pending.lock().unwrap();
        let identity = Arc::as_ptr(self) as usize;
        if !pending.keys.contains_key(&identity) {
            let bytes = format::key_len(&self.key) + std::mem::size_of::<Self>() + 64;
            if pending.keys.len() >= MAX_DIRTY_KEYS || pending.bytes + bytes > MAX_DIRTY_BYTES {
                queue.overflow.store(true, Ordering::Release);
                return;
            }
            pending.bytes += bytes;
        }
        pending.keys.insert(identity, self.clone());
    }

    pub(crate) fn consume(&self) -> &SmallKey {
        self.pending.swap(false, Ordering::AcqRel);
        &self.key
    }
}

impl DirtyQueue {
    #[cfg(test)]
    pub(crate) fn pending_len(&self) -> usize {
        self.pending.lock().unwrap().keys.len()
    }

    #[cfg(test)]
    pub(crate) fn exhaust_byte_budget(&self) {
        self.pending.lock().unwrap().bytes = MAX_DIRTY_BYTES;
    }

    #[cfg(test)]
    pub(crate) fn overflowed(&self) -> bool {
        self.overflow.load(Ordering::Acquire)
    }

    pub(crate) fn enable(&self) -> bool {
        self.enabled.swap(true, Ordering::AcqRel)
    }

    pub(crate) fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    pub(crate) fn take_overflow(&self) -> bool {
        self.overflow.swap(false, Ordering::AcqRel)
    }

    pub(crate) fn take_pending(&self) -> impl Iterator<Item = Arc<DirtyAccess>> {
        std::mem::take(&mut *self.pending.lock().unwrap())
            .keys
            .into_values()
    }

    pub(crate) fn attach(
        self: &Arc<Self>,
        key: SmallKey,
        clock: Arc<AtomicU64>,
        dirty: bool,
    ) -> Arc<DirtyAccess> {
        let token = Arc::new(DirtyAccess {
            key,
            clock,
            queue: Arc::downgrade(self),
            pending: AtomicBool::new(false),
        });
        if dirty {
            token.touch();
        }
        token
    }
}
