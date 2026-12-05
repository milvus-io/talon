//! Shared page-state bits and age representation for both resident directories.
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

// Pin counts move with these flags when the resident row is copied or moved.
// Bits 6 through 8 belong to the eviction policy.
pub(crate) const ONE_READER: u32 = 1 << 9;
pub(crate) const PINNED: u32 = (u16::MAX as u32) * ONE_READER;
pub(crate) const CLOSED: u32 = 1 << 1;
pub(crate) const ACCESSED: u32 = 1 << 2;
pub(crate) const DIRTY: u32 = 1 << 3;
pub(crate) const RETRY_SHIFT: u32 = 4;
pub(crate) const RETRY: u32 = 3 << RETRY_SHIFT;
const UNKNOWN: u64 = u64::MAX;
const UNTRACKED: u64 = u64::MAX - 1;

#[derive(Default)]
pub(crate) struct PageWord(pub(crate) AtomicU32);

impl Clone for PageWord {
    fn clone(&self) -> Self {
        Self(AtomicU32::new(self.load(Ordering::Relaxed)))
    }
}

impl std::ops::Deref for PageWord {
    type Target = AtomicU32;
    fn deref(&self) -> &AtomicU32 {
        &self.0
    }
}

pub(crate) struct PageAge(AtomicU64);

impl Clone for PageAge {
    fn clone(&self) -> Self {
        Self(AtomicU64::new(self.0.load(Ordering::Relaxed)))
    }
}

impl PageAge {
    pub(crate) fn unknown() -> Self {
        Self(AtomicU64::new(UNKNOWN))
    }

    pub(crate) fn tracked(&self) -> bool {
        self.0.load(Ordering::Relaxed) != UNTRACKED
    }
}

#[derive(Clone, Copy)]
pub(crate) struct PageRow<'a> {
    pub state: &'a PageWord,
    pub age: Option<&'a PageAge>,
}

impl PageRow<'_> {
    pub(crate) fn age(self) -> Option<u64> {
        let time = self.age?.0.load(Ordering::Relaxed);
        (time < UNTRACKED).then_some(time)
    }

    pub(crate) fn restore(self, access: Option<u64>) {
        if let Some(age) = self.age.filter(|age| age.tracked()) {
            age.0.store(
                access.map_or(UNKNOWN, |t| t.min(UNTRACKED - 1)),
                Ordering::Relaxed,
            );
        }
    }

    pub(crate) fn touch(self, now: u64) -> bool {
        let Some(age) = self.age else { return false };
        let mut old = age.0.load(Ordering::Relaxed);
        let now = now.min(UNTRACKED - 1);
        while old != UNTRACKED && (old == UNKNOWN || old < now) {
            match age
                .0
                .compare_exchange_weak(old, now, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return self.state.fetch_or(DIRTY, Ordering::Relaxed) & DIRTY == 0,
                Err(actual) => old = actual,
            }
        }
        false
    }

    pub(crate) fn pinned(self) -> bool {
        self.state.load(Ordering::Relaxed) & PINNED != 0
    }

    pub(crate) fn retry_pending(self) -> bool {
        self.state.load(Ordering::Relaxed) & RETRY != 0
    }
}

pub(crate) fn expired(last: Option<u64>, now: u64, tti: u64) -> bool {
    last.map_or(true, |last| now.saturating_sub(last) > tti)
}
