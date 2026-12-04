//! Access times live beside catalog rows. Journal snapshots share the packed
//! records without retaining a copy of the live access times.

use super::catalog::{Address, Catalog, LiveModel};
use super::journal::Model;
use crate::eviction::access_millis;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{
    AtomicU64,
    Ordering::{AcqRel, Acquire, Relaxed},
};
use std::sync::Mutex;

const DIRTY: u64 = 1 << 63;
// A hit clears this bit even when its millisecond timestamp is unchanged.
const GC_WATCH: u64 = 1 << 62;
const GROUP_ROWS: usize = u64::BITS as usize;
type DirtyGroup = (u64, usize);

#[derive(Clone, Copy, Default)]
pub(crate) struct IdleRecencyCursor {
    pub(super) next: Address,
    pub(super) end: Option<Address>,
}

pub(super) struct Recency {
    rows: BTreeMap<u64, SegmentRecency>,
    dirty_groups: Mutex<BTreeSet<DirtyGroup>>,
    pub started: u64,
    // The delta scan leaves these sources' dirty bits for Replace to transfer.
    relocating: BTreeSet<u64>,
}

#[derive(Default)]
struct SegmentRecency {
    times: Vec<AtomicU64>,
    dirty: Vec<AtomicU64>,
    durable_end: u64,
}

impl SegmentRecency {
    fn recovered(slots: usize, durable_end: u64) -> Self {
        let mut rows = Self {
            times: (0..slots).map(|_| AtomicU64::new(0)).collect(),
            dirty: Vec::new(),
            durable_end,
        };
        rows.resize_dirty();
        rows
    }

    fn resize_dirty(&mut self) {
        self.dirty
            .resize_with(self.times.len().div_ceil(GROUP_ROWS), AtomicU64::default);
    }
}

impl Recency {
    pub fn new(model: &Model) -> Self {
        Self {
            rows: model
                .segments
                .iter()
                .map(|(&id, meta)| {
                    (
                        id,
                        SegmentRecency::recovered(meta.records.slots(), meta.durable_end),
                    )
                })
                .collect(),
            dirty_groups: Mutex::default(),
            started: access_millis(),
            relocating: BTreeSet::new(),
        }
    }

    pub fn time(&self, value: u64) -> u64 {
        match value & !(DIRTY | GC_WATCH) {
            0 => self.started,
            time => time,
        }
    }

    pub fn watch_gc(value: &AtomicU64) -> bool {
        value.fetch_or(GC_WATCH, Relaxed) & GC_WATCH == 0
    }

    pub fn gc_unchanged(value: &AtomicU64) -> bool {
        value.load(Relaxed) & GC_WATCH != 0
    }

    pub fn restore(&self, value: &AtomicU64, time: u64) -> bool {
        time != 0 && value.fetch_max(time.min(self.started), Relaxed) == 0
    }

    pub fn segment_times(&self, segment: u64) -> &[AtomicU64] {
        &self.rows[&segment].times
    }

    pub fn mark_durable(&mut self, segment: u64, end: u64) {
        if let Some(rows) = self.rows.get_mut(&segment) {
            rows.durable_end = end;
        }
    }

    pub fn durable_end(&self, segment: u64) -> u64 {
        self.rows[&segment].durable_end
    }

    fn touch(&self, segment: u64, row: usize) {
        let value = &self.rows[&segment].times[row];
        let now = access_millis();
        let changed = value.fetch_update(Relaxed, Relaxed, |old| {
            let updated = self.time(old).max(now) | DIRTY;
            (old != updated).then_some(updated)
        });
        if changed.is_ok_and(|old| old & DIRTY == 0) {
            self.mark_dirty(segment, row);
        }
    }

    fn mark_dirty(&self, segment: u64, row: usize) {
        let group = row / GROUP_ROWS;
        let word = &self.rows[&segment].dirty[group];
        let bit = 1 << (row % GROUP_ROWS);
        if word.fetch_or(bit, AcqRel) == 0 {
            let mut dirty_groups = self.dirty_groups.lock().unwrap();
            if word.load(Acquire) != 0 {
                dirty_groups.insert((segment, group));
            }
        }
    }

    fn clear_dirty(&self, segment: u64, row: usize) {
        let group = row / GROUP_ROWS;
        let word = &self.rows[&segment].dirty[group];
        let bit = 1 << (row % GROUP_ROWS);
        if word.fetch_and(!bit, AcqRel) == bit {
            let mut dirty_groups = self.dirty_groups.lock().unwrap();
            // A concurrent hit can dirty this group again before we remove it.
            if word.load(Acquire) == 0 {
                dirty_groups.remove(&(segment, group));
            }
        }
    }

    pub fn sample(&self, segment: u64, row: usize, full: bool) -> Option<u64> {
        // Clear the index before sampling. A hit in between is either included
        // in this timestamp or marks the group for the next checkpoint.
        self.clear_dirty(segment, row);
        let value = self.rows[&segment].times[row].fetch_and(!DIRTY, Relaxed);
        (full || value & DIRTY != 0).then(|| self.time(value))
    }

    fn next_dirty_group(&self, start: DirtyGroup) -> Option<DirtyGroup> {
        self.dirty_groups
            .lock()
            .unwrap()
            .range(start..)
            .next()
            .copied()
    }

    fn clear_groups(&mut self, segment: u64, first: usize) {
        let groups = self.dirty_groups.get_mut().unwrap();
        let range = (segment, first)..=(segment, usize::MAX);
        while let Some(group) = groups.range(range.clone()).next().copied() {
            groups.remove(&group);
        }
    }

    pub fn remove_segment(&mut self, segment: u64) {
        self.clear_groups(segment, 0);
        self.rows.remove(&segment);
    }

    fn rebuild_groups(&mut self, segment: u64, first: usize) {
        self.clear_groups(segment, first);
        let groups = self.dirty_groups.get_mut().unwrap();
        let rows = self.rows.get_mut(&segment).unwrap();
        rows.resize_dirty();
        for (group, chunk) in rows.times.chunks_mut(GROUP_ROWS).enumerate().skip(first) {
            let mut bits = 0;
            for (bit, value) in chunk.iter_mut().enumerate() {
                if *value.get_mut() & DIRTY != 0 {
                    bits |= 1 << bit;
                }
            }
            *rows.dirty[group].get_mut() = bits;
            if bits != 0 {
                groups.insert((segment, group));
            }
        }
    }

    pub fn reset(&self) {
        for segment in self.rows.values() {
            for value in &segment.times {
                value.store(0, Relaxed);
            }
            for word in &segment.dirty {
                word.store(0, Relaxed);
            }
        }
        self.dirty_groups.lock().unwrap().clear();
    }
}

pub(super) enum Change {
    Insert {
        segment: u64,
        row: usize,
        old_slots: usize,
    },
    Delete {
        segment: u64,
        row: usize,
    },
    Retain {
        segment: u64,
        live: Vec<bool>,
    },
}

impl Change {
    pub fn apply(self, model: &Model, recency: &mut Recency) {
        match self {
            Self::Insert {
                segment,
                row,
                old_slots,
            } => {
                let rows = recency.rows.entry(segment).or_default();
                let times = &mut rows.times;
                if model.segments[&segment].records.slots() == old_slots {
                    times[row].store(0, Relaxed);
                    recency.clear_dirty(segment, row);
                } else {
                    if times.len() == times.capacity() {
                        times.reserve_exact(64);
                    }
                    times.insert(row, AtomicU64::new(0));
                    if row == old_slots {
                        rows.resize_dirty();
                    } else {
                        recency.rebuild_groups(segment, row / GROUP_ROWS);
                    }
                }
            }
            Self::Delete { segment, row } => {
                recency.rows[&segment].times[row].store(0, Relaxed);
                recency.clear_dirty(segment, row);
            }
            Self::Retain { segment, live } => {
                let times = &mut recency.rows.get_mut(&segment).unwrap().times;
                let mut live = live.into_iter();
                times.retain(|_| live.next().unwrap_or(false));
                times.shrink_to_fit();
                recency.rebuild_groups(segment, 0);
            }
        }
    }
}

// Publish each ring's relocation source under the catalog lock used for
// dirty sampling and address replacement.
pub(super) struct Relocating<'a> {
    model: &'a LiveModel,
    source: u64,
}

impl<'a> Relocating<'a> {
    pub fn new(model: &'a LiveModel, source: u64) -> Self {
        let mut catalog = model.0.write().unwrap();
        let inserted = catalog.recency.as_mut().unwrap().relocating.insert(source);
        debug_assert!(inserted);
        Self { model, source }
    }
}

impl Drop for Relocating<'_> {
    fn drop(&mut self) {
        let mut catalog = self.model.0.write().unwrap();
        catalog
            .recency
            .as_mut()
            .unwrap()
            .relocating
            .remove(&self.source);
    }
}

impl Catalog {
    pub(super) fn restore_recency_rows(
        &self,
        id: u64,
        entries: impl Iterator<Item = (u32, u64)>,
    ) -> (usize, bool) {
        let Some(segment) = self.active_segment(id) else {
            return (0, false);
        };
        let recency = self.recency.as_ref().unwrap();
        let records = &segment.records;
        let times = recency.segment_times(id);
        let mut row = 0;
        let mut matched = 0;
        let mut repaired = false;
        for (offset, time) in entries {
            let offset = u64::from(offset);
            if offset >= segment.durable_end {
                break;
            }
            row = records.position_from(row, offset);
            if records.offset_matches(row, offset) {
                matched += usize::from(recency.restore(&times[row], time));
                repaired |= time == 0 || time > recency.started;
                row += 1;
            }
        }
        (matched, repaired)
    }

    pub(super) fn reset_recency(&self) {
        self.recency.as_ref().unwrap().reset();
    }

    pub(super) fn visit_relocation_ages(
        &self,
        old: u64,
        translations: &[(u64, u64)],
        mut visit: impl FnMut(u64, u64),
    ) {
        let recency = self.recency.as_ref().unwrap();
        let times = recency.segment_times(old);
        let records = &self.segment(old).unwrap().records;
        let mut row = 0;
        for &(offset, new_offset) in translations {
            row = records.position_from(row, offset);
            // Staged deletes are reconciled before Replace.
            if records.offset_matches(row, offset) {
                visit(new_offset, recency.time(times[row].load(Relaxed)));
                row += 1;
            }
        }
    }

    pub(super) fn recency_at(&self, slot: usize) -> Option<(&Recency, &AtomicU64)> {
        let (segment, row) = self.row(self.lookup.handle(slot))?;
        let recency = self.recency.as_ref()?;
        Some((recency, recency.rows.get(&segment)?.times.get(row)?))
    }

    pub(super) fn touch_recency(&self, slot: usize) {
        if let Some(recency) = &self.recency {
            let (segment, row) = self.row(self.lookup.handle(slot)).unwrap();
            recency.touch(segment, row);
        }
    }

    pub(super) fn relocate_recency(&self, old: Address, new_slot: usize, persisted: bool) {
        if let Some(recency) = &self.recency {
            let (segment, row) = self.row(self.lookup.handle(new_slot)).unwrap();
            let old_row = self.segment(old.0).unwrap().records.position(old.1);
            // Publication holds the catalog write lock. Keep any hit that
            // arrived after sampling the source for the relocation log.
            let mut value = recency.rows[&old.0].times[old_row].load(Relaxed);
            if !persisted {
                value |= DIRTY;
            }
            recency.rows[&segment].times[row].store(value, Relaxed);
            if value & DIRTY != 0 {
                recency.mark_dirty(segment, row);
            }
        }
    }

    pub(super) fn sample_recency(
        &self,
        cursor: &mut Address,
        ceiling: Address,
        rows: usize,
        full: bool,
        mut visit: impl FnMut(u64, u64, u64),
    ) -> bool {
        let recency = self.recency.as_ref().unwrap();
        let mut sample = |id, row| {
            let offset = self.segment(id).unwrap().records.offset_at(row);
            // The journal applies events before acknowledging fsync.
            if offset < recency.durable_end(id) {
                if let Some(time) = recency.sample(id, row, full) {
                    visit(id, offset, time);
                }
            }
            true
        };
        if full {
            self.visit_recency(cursor, ceiling, rows, |_, id, row| sample(id, row))
        } else {
            self.visit_dirty_recency(cursor, ceiling, rows, sample)
        }
    }

    /// Traverse only pending bitmap words, using the stable record offset to
    /// resume even if a journal mutation moves the row's index between batches.
    pub(super) fn visit_dirty_recency(
        &self,
        cursor: &mut Address,
        ceiling: Address,
        mut limit: usize,
        mut visit: impl FnMut(u64, usize) -> bool,
    ) -> bool {
        let recency = self.recency.as_ref().unwrap();
        let (start_segment, start_offset) = *cursor;
        let start_row = self
            .segment(start_segment)
            .map_or(0, |segment| segment.records.position(start_offset));
        let mut start = (start_segment, start_row / GROUP_ROWS);
        while let Some((id, group)) = recency.next_dirty_group(start) {
            if id > ceiling.0 {
                break;
            }
            if recency.relocating.contains(&id) {
                start = (id + 1, 0);
                continue;
            }
            let records = &self.segment(id).unwrap().records;
            let base = group * GROUP_ROWS;
            let skip = if id == start_segment {
                start_row.saturating_sub(base)
            } else {
                0
            };
            let mut pending = recency.rows[&id].dirty[group].load(Acquire) & (u64::MAX << skip);
            while pending != 0 {
                let bit = pending.trailing_zeros() as usize;
                pending &= pending - 1;
                let row = base + bit;
                let offset = records.offset_at(row);
                if (id, offset) >= ceiling {
                    return true;
                }
                if limit == 0 {
                    return false;
                }
                limit -= 1;
                *cursor = (id, offset + 1);
                if self.visible_policy_slot(id, row).is_some() && !visit(id, row) {
                    return false;
                }
            }
            start = (id, group + 1);
        }
        true
    }

    /// Charge one step per row, and charge a segment transition when no rows
    /// were visited. Offsets remain meaningful if deletion compacts the rows.
    pub(super) fn visit_recency(
        &self,
        cursor: &mut Address,
        end: Address,
        mut limit: usize,
        mut visit: impl FnMut(usize, u64, usize) -> bool,
    ) -> bool {
        if *cursor >= end {
            return true;
        }
        for (&id, segment) in self.journal_segments(cursor.0..=end.0) {
            if limit == 0 {
                return false;
            }
            let records = &segment.records;
            let start = if id == cursor.0 {
                records.position(cursor.1)
            } else {
                0
            };
            let stop = if id == end.0 {
                records.position(end.1)
            } else {
                records.slots()
            };
            for row in start..stop {
                if limit == 0 {
                    return false;
                }
                limit -= 1;
                *cursor = (id, records.offset_at(row) + 1);
                let Some(slot) = self.visible_policy_slot(id, row) else {
                    continue;
                };
                if !visit(slot, id, row) {
                    return false;
                }
            }
            limit -= usize::from(start == stop);
            *cursor = (id + 1, 0);
        }
        true
    }
}
