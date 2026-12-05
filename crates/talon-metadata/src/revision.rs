//! Namespace-scoped mapping revisions.

use core::fmt;

/// A namespace-scoped mapping revision (ADR 0003 §5).
///
/// Distinct from [`StoreRevision`](crate::StoreRevision): Talon owns and advances this counter.
///
/// > A namespace with the hard-link capability therefore has one monotonically
/// > increasing `MappingRevision` and a TMS-backed mutation guard.
///
/// Every write and namespace mutation carries the revision it resolved against,
/// and workers reject an older one with a stale-mapping error. That is what
/// stops a client holding a cached path mapping from writing to an object that
/// a concurrent hard-link promotion has already moved to inode-addressed
/// storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct MappingRevision(u64);

impl MappingRevision {
    /// The revision of a namespace that has never had a mapping transition.
    pub const INITIAL: Self = Self(0);

    /// Construct from a raw counter value.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// The raw counter value, for durable encoding and the wire protocol.
    pub const fn get(self) -> u64 {
        self.0
    }

    /// The next revision.
    ///
    /// # Panics
    ///
    /// Panics on overflow. At one transition per nanosecond this would take
    /// roughly 585 years; a wrap would silently make a stale mapping look
    /// current, so aborting is the safer failure.
    #[must_use]
    pub const fn next(self) -> Self {
        match self.0.checked_add(1) {
            Some(value) => Self(value),
            None => panic!("mapping revision overflowed"),
        }
    }
}

impl fmt::Display for MappingRevision {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mapping_revisions_advance_monotonically_from_initial() {
        let first = MappingRevision::INITIAL;
        let second = first.next();
        assert!(second > first);
        assert_eq!(second.get(), 1);
        assert_eq!(second.next().get(), 2);
    }

    #[test]
    fn mapping_revision_ordering_is_numeric_not_lexicographic() {
        // Guards against encoding the counter as a string somewhere along the
        // way: "10" sorts before "9" lexicographically, which would make a
        // newer mapping look stale and admit a write that should be fenced.
        assert!(MappingRevision::new(10) > MappingRevision::new(9));
    }
}
