use super::super::recency::{Recency, GROUP_ROWS};
use super::{Address, Catalog};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

impl Catalog {
    pub(super) fn register_relocation(&mut self, source: u64) {
        self.recency.as_mut().unwrap().register_relocation(source);
    }

    pub(super) fn unregister_relocation(&mut self, source: u64) {
        self.recency.as_mut().unwrap().unregister_relocation(source);
    }

    #[cfg(test)]
    pub(super) fn is_relocating(&self, source: u64) -> bool {
        self.recency.as_ref().unwrap().is_relocating(source)
    }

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
        Some((recency, recency.row(segment, row)?))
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
            recency.relocate((old.0, old_row), (segment, row), persisted);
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
            if recency.is_relocating(id) {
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
            let mut pending = recency.dirty_word(id, group) & (u64::MAX << skip);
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
