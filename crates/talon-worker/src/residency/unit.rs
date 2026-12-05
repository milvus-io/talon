use crate::residency::block_key::{BlockIdentity, BlockKey};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use talon_core::{BlockId, PageIndex};

/// A single evictable cache unit.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CacheUnit {
    /// A whole block, evicted as one unit.
    Whole(BlockId),
    /// One exact byte range; block offset and size are the requested coordinates.
    ExactRange(BlockId),
    /// One page of a paged block.
    Page(BlockId, PageIndex),
}

impl CacheUnit {
    pub(crate) fn block(&self) -> &BlockId {
        match self {
            Self::Whole(block) | Self::ExactRange(block) | Self::Page(block, _) => block,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum UnitKind {
    Whole,
    ExactRange,
    Page(PageIndex),
}

impl UnitKind {
    pub(crate) fn order(self) -> u64 {
        match self {
            Self::Whole => 0,
            Self::ExactRange => 1,
            Self::Page(page) => u64::from(page.0) + 2,
        }
    }

    pub(crate) fn from_order(order: u64) -> Self {
        match order {
            0 => Self::Whole,
            1 => Self::ExactRange,
            _ => Self::Page(PageIndex((order - 2) as u32)),
        }
    }
}

pub(crate) trait UnitKey {
    fn block(&self) -> &dyn BlockIdentity;
    fn kind(&self) -> UnitKind;
    fn shared_block(&self) -> BlockKey {
        BlockKey::new(self.block())
    }
}
impl UnitKey for CacheUnit {
    fn block(&self) -> &dyn BlockIdentity {
        self.block()
    }
    fn kind(&self) -> UnitKind {
        match self {
            Self::Whole(_) => UnitKind::Whole,
            Self::ExactRange(_) => UnitKind::ExactRange,
            Self::Page(_, page) => UnitKind::Page(*page),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SharedUnit {
    pub block: BlockKey,
    pub kind: UnitKind,
}
impl UnitKey for SharedUnit {
    fn block(&self) -> &dyn BlockIdentity {
        &self.block
    }
    fn kind(&self) -> UnitKind {
        self.kind
    }
    fn shared_block(&self) -> BlockKey {
        self.block.clone()
    }
}
impl SharedUnit {
    pub(crate) fn materialize(&self) -> CacheUnit {
        match self.kind {
            UnitKind::Page(page) => CacheUnit::Page(self.block.materialize(), page),
            UnitKind::Whole => CacheUnit::Whole(self.block.materialize()),
            UnitKind::ExactRange => CacheUnit::ExactRange(self.block.materialize()),
        }
    }
}
impl From<CacheUnit> for SharedUnit {
    fn from(unit: CacheUnit) -> Self {
        Self {
            block: BlockKey::new(unit.block()),
            kind: unit.kind(),
        }
    }
}

/// One complete resident block, independent of its whole/paged representation.
#[derive(Clone, Debug)]
pub(crate) struct StaleBlockCandidate {
    pub block: BlockId,
    pub units: usize,
    pub revision: u64,
    pub(crate) last_access: u64,
}

impl StaleBlockCandidate {
    pub(crate) fn is_idle(&self, now: u64, age: u64) -> bool {
        age > 0 && now.saturating_sub(self.last_access) > age
    }

    pub(crate) fn matches(&self, activity: &BlockActivity) -> bool {
        activity.pins == 0
            && activity.revision == self.revision
            && activity.last_access == self.last_access
    }
}

#[derive(Default)]
pub(crate) struct LegacyBlockActivity {
    pub(crate) pins: usize,
    pub(crate) revision: u64,
    pub(crate) access: Option<Arc<AtomicU64>>,
}

pub(crate) struct BlockActivity {
    pub units: usize,
    pub(crate) pins: usize,
    pub(crate) revision: u64,
    pub(crate) last_access: u64,
}

impl BlockActivity {
    pub(crate) fn candidate(&self, block: BlockId) -> StaleBlockCandidate {
        StaleBlockCandidate {
            block,
            units: self.units,
            revision: self.revision,
            last_access: self.last_access,
        }
    }
}

impl LegacyBlockActivity {
    pub(crate) fn snapshot(&self, units: usize) -> Option<BlockActivity> {
        Some(BlockActivity {
            units,
            pins: self.pins,
            revision: self.revision,
            last_access: self.access.as_ref()?.load(Ordering::Relaxed),
        })
    }
}
