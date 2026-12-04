use super::super::{lookup::REFERENCED, StagedSegment};
use super::*;
use crate::eviction::{CacheUnit, EvictionCandidate, PolicyState};

pub(in crate::small_store) struct EvictionScan<'a> {
    pub bytes: &'a mut u64,
    pub excluded: &'a HashSet<CacheUnit>,
    pub selected: &'a mut HashSet<CacheUnit>,
    pub scans: &'a mut usize,
    pub limit: usize,
    pub second_pass: bool,
}

impl Catalog {
    pub(in crate::small_store) fn compact_totals(&self, stream: usize) -> (u64, usize) {
        self.compact_totals
            .get(&stream)
            .copied()
            .unwrap_or_default()
    }

    pub(in crate::small_store) fn compact_capacity(&self, stream: usize) -> usize {
        if self
            .compact_totals
            .get(&stream)
            .is_some_and(|total| total.1 != 0)
        {
            self.lookup.capacity()
        } else {
            0
        }
    }

    pub(in crate::small_store) fn compact_candidates(
        &mut self,
        stream: usize,
        clock: &mut usize,
        scan: EvictionScan<'_>,
    ) -> Vec<EvictionCandidate> {
        let EvictionScan {
            bytes,
            excluded,
            selected,
            scans,
            limit,
            second_pass,
        } = scan;
        if self
            .compact_totals
            .get(&stream)
            .map_or(true, |total| total.1 == 0)
        {
            return Vec::new();
        }
        let mut out = Vec::new();
        let capacity = self.lookup.capacity();
        let mut walked = 0;
        while walked < capacity && *scans > 0 && out.len() < limit && *bytes > 0 {
            let slot = *clock % capacity;
            *clock = slot + 1;
            walked += 1;
            *scans -= 1;
            let Some((handle, flags)) = self.lookup.entry(slot) else {
                continue;
            };
            if flags & (POLICY | VISIBLE) != POLICY | VISIBLE {
                continue;
            }
            let (address, record) = self.record(handle).unwrap();
            if self.segment(address.0).unwrap().slot != stream {
                continue;
            }
            let unit = record.key.view().cache_unit();
            if excluded.contains(&unit) || selected.contains(&unit) {
                continue;
            }
            let entry = self.compact_entry(slot);
            if entry.pins != 0 {
                continue;
            }
            let ticket = entry.access.small().cloned().unwrap();
            let revision = self.next_revision();
            ticket.set_revision(revision);
            self.lookup.set_flags(slot, flags & !REFERENCED);
            if flags & REFERENCED != 0 && !second_pass {
                continue;
            }
            *bytes = bytes.saturating_sub(entry.bytes);
            selected.insert(unit.clone());
            out.push(EvictionCandidate {
                unit,
                revision,
                small: Some(ticket),
                compact: None,
            });
        }
        out
    }

    pub(in crate::small_store) fn segment_entries(
        &self,
        segment: u64,
    ) -> Vec<(SmallKey, Location)> {
        let Some(meta) = self.segment(segment) else {
            return Vec::new();
        };
        meta.records
            .iter()
            .filter_map(|(offset, key)| {
                let slot = self.at((segment, offset))?;
                if self.lookup.flags(slot) & VISIBLE == 0 {
                    return None;
                }
                Some((key.key, self.location_for_move(slot)?))
            })
            .collect()
    }

    pub(in crate::small_store) fn find_in_stream(
        &self,
        stream: usize,
        id: &dyn SmallIdentity,
        flags: u8,
    ) -> Option<usize> {
        let encoded = super::super::key_codec::encode(id);
        self.lookup.find(self.hash(id), |handle, state| {
            state & flags == flags
                && self.metadata(handle).is_some_and(|(address, _)| {
                    self.segment(address.0)
                        .is_some_and(|segment| segment.slot == stream)
                })
                && self.matches(handle, &encoded)
        })
    }

    pub(in crate::small_store) fn pending(
        &self,
        address: Option<Address>,
        id: &dyn SmallIdentity,
    ) -> Option<usize> {
        let slot = self.at(address?)?;
        self.matches(
            self.lookup.handle(slot),
            &super::super::key_codec::encode(id),
        )
        .then_some(slot)
    }

    pub(in crate::small_store) fn stream_len(&self, stream: usize) -> usize {
        self.live.get(&stream).copied().unwrap_or(0)
    }

    pub(in crate::small_store) fn stream_identity(
        &self,
        stream: usize,
        staged: Option<Address>,
        id: &dyn SmallIdentity,
    ) -> Option<SmallKey> {
        if self
            .find_in_stream(stream, id, VISIBLE)
            .or_else(|| self.find_in_stream(stream, id, POLICY))
            .or_else(|| self.pending(staged, id))
            .is_some()
        {
            return Some(SmallKey::new(id));
        }
        self.retired.get(id).map(|entry| entry.key.clone())
    }

    pub(in crate::small_store) fn stream_location(
        &self,
        stream: usize,
        id: &dyn SmallIdentity,
    ) -> Option<Location> {
        if let Some(slot) = self.find_in_stream(stream, id, VISIBLE) {
            return self.location(slot);
        }
        self.retired
            .get(id)
            .filter(|entry| entry.live && entry.slot == stream)
            .map(|entry| entry.location.clone())
    }

    pub(in crate::small_store) fn stream_entries(
        &self,
        stream: usize,
    ) -> std::vec::IntoIter<(SmallKey, Location)> {
        let entries: Vec<_> = self
            .files
            .keys()
            .filter_map(|&segment| {
                let meta = self.segment(segment)?;
                (meta.slot == stream).then_some((segment, meta))
            })
            .flat_map(|(segment, meta)| {
                meta.records
                    .iter()
                    .map(move |(offset, record)| ((segment, offset), record.key))
            })
            .collect();
        entries
            .into_iter()
            .filter_map(|(address, key)| {
                let slot = self.at(address)?;
                (self.lookup.flags(slot) & VISIBLE != 0).then_some(())?;
                Some((key, self.location(slot)?))
            })
            .collect::<Vec<_>>()
            .into_iter()
    }

    pub(in crate::small_store) fn replace_segment(
        &mut self,
        old: u64,
        replacement: Option<&StagedSegment>,
        access_persisted: bool,
    ) {
        if let Some(new) = replacement {
            self.files.insert(new.id, new.segment.file.clone());
            for (&old_offset, record) in &new.records {
                let old_address = (old, old_offset);
                let new_address = (new.id, record.new_offset);
                let old_slot = self.at(old_address).expect("reconciled source record");
                let new_slot = self.at(new_address).expect("staged replacement record");
                self.transfer_row(
                    old_slot,
                    old_address,
                    new_slot,
                    new_address,
                    access_persisted,
                );
                let flags = self.lookup.flags(new_slot);
                self.lookup.set_flags(new_slot, flags | VISIBLE);
                self.relocate_retry(old_address, new_address);
            }
            self.replace_published_segment(old, new.id);
            if let Some(recency) = &mut self.recency {
                recency.mark_durable(new.id, new.segment.durable_end);
            }
        }
        self.retire_segment(old);
    }

    fn transfer_row(
        &mut self,
        old_slot: usize,
        old_address: Address,
        new_slot: usize,
        new_address: Address,
        access_persisted: bool,
    ) {
        let flags = self.lookup.flags(old_slot);
        self.lookup
            .set_flags(old_slot, flags & !(VISIBLE | POLICY | REFERENCED));
        self.relocate_recency(old_address, new_slot, access_persisted);
        self.relocate_policy(old_address, new_address, new_slot);
        if let Some(policy) = self.policy.remove(&old_address) {
            self.policy.insert(new_address, policy);
        }
        if let Some(access) = self.access.remove(&old_address) {
            self.access.insert(new_address, access);
        }
        let flags = self.lookup.flags(new_slot) | flags & (POLICY | REFERENCED);
        self.lookup.set_flags(new_slot, flags);
    }

    pub(in crate::small_store) fn publish_compact(
        &mut self,
        stream: usize,
        location: &Location,
    ) -> bool {
        if self.recency.is_none() {
            return false;
        }
        let address = (location.segment, location.offset);
        let slot = self.at(address).expect("journaled small object");
        self.files
            .entry(location.segment)
            .or_insert_with(|| location.file.clone());
        let stored_len = location.stored_len();
        self.admit_new_compact(slot, stream, stored_len);
        self.publish_slot(stream, slot, address, stored_len, true);
        true
    }

    pub(in crate::small_store) fn stage_row(
        &mut self,
        stream: usize,
        key: &SmallKey,
        location: Location,
        relocating: bool,
    ) -> Option<Location> {
        self.activate().expect("validated small catalog");
        self.files.insert(location.segment, location.file.clone());
        let address = (location.segment, location.offset);
        #[cfg(test)]
        if self.at(address).is_none() {
            self.apply(super::super::journal::Event::Insert {
                slot: stream,
                segment: address.0,
                offset: address.1,
                record: super::super::journal::Record {
                    key: key.clone(),
                    len: location.len,
                    checksum: location.checksum,
                },
            })
            .expect("test locator metadata");
        }
        let slot = self.at(address).expect("journaled small object");
        let old_slot = self.find_in_stream(stream, key, VISIBLE);
        let old = old_slot.and_then(|slot| self.location_for_move(slot));
        if let Some(old_slot) = old_slot.filter(|old| *old != slot) {
            let old_address = self.metadata(self.lookup.handle(old_slot)).unwrap().0;
            self.transfer_row(old_slot, old_address, slot, address, false);
            self.subtract_visible(stream, !relocating);
        }
        if let Some(access) = location
            .access
            .filter(|access| access.small().is_none() || access.tracks_clock())
        {
            self.attach_access_at(address, access);
        }
        if relocating {
            if let Some(old) = &old {
                self.relocate_retry((old.segment, old.offset), address);
            }
        }
        old
    }

    pub(in crate::small_store) fn publish_staged(
        &mut self,
        stream: usize,
        id: &dyn SmallIdentity,
        staged: (Address, u64),
        access: Option<AccessHandle>,
        admit: bool,
    ) {
        let (address, stored_len) = staged;
        if let Some(access) =
            access.filter(|access| access.small().is_none() || access.tracks_clock())
        {
            self.attach_access_at(address, access);
        }
        let slot = self
            .pending(Some(address), id)
            .expect("staged small object");
        self.publish_slot(stream, slot, address, stored_len, admit);
    }

    fn publish_slot(
        &mut self,
        stream: usize,
        slot: usize,
        address: Address,
        stored_len: u64,
        admit: bool,
    ) {
        let flags = self.lookup.flags(slot);
        if flags & VISIBLE == 0 {
            self.add_visible(stream, admit);
        }
        self.lookup.set_flags(slot, flags | VISIBLE);
        if admit {
            self.publish_segment(address.0);
            if let Some(ownership) = &mut self.ownership {
                // A tail append bounds the pass without tracking holes or
                // translating offsets when the segment moves.
                let cutoff = (self.model.segments[&address.0].bytes == address.1 + stored_len)
                    .then_some(address.1);
                ownership.admit(address, self.shared.ownership.admit(), cutoff);
            }
        }
    }

    fn add_visible(&mut self, stream: usize, admit: bool) {
        *self.live.entry(stream).or_default() += 1;
        if admit {
            self.shared.live_count.fetch_add(1, Relaxed);
        }
    }

    fn subtract_visible(&mut self, stream: usize, remove: bool) {
        *self.live.entry(stream).or_default() -= 1;
        if remove {
            self.shared.live_count.fetch_sub(1, Relaxed);
        }
    }

    pub(in crate::small_store) fn admit_compact(
        &mut self,
        stream: usize,
        slot: usize,
        bytes: u64,
        clock: bool,
    ) -> AccessHandle {
        if !self.compact_streams.contains(&stream) {
            self.enable_compact([stream]);
        }
        self.compact_admit(slot, bytes, clock)
    }

    fn relocate_retry(&mut self, old: Address, new: Address) {
        if let Some(ownership) = &mut self.ownership {
            ownership.relocate_retry(old, new);
        }
    }

    pub(in crate::small_store) fn attach_access(
        &mut self,
        stream: usize,
        staged: Option<Address>,
        id: &dyn SmallIdentity,
        access: AccessHandle,
    ) {
        if access.small().is_some() && !access.tracks_clock() {
            return;
        }
        let slot = self
            .pending(staged, id)
            .or_else(|| self.find_in_stream(stream, id, VISIBLE))
            .expect("staged small object");
        let address = self.metadata(self.lookup.handle(slot)).unwrap().0;
        self.attach_access_at(address, access);
    }

    fn attach_access_at(&mut self, address: Address, access: AccessHandle) {
        if let Some(policy) = self.policy.get_mut(&address) {
            policy.access = access;
        } else {
            self.access.insert(address, access);
        }
    }

    pub(in crate::small_store) fn remove_row(
        &mut self,
        stream: usize,
        id: &dyn SmallIdentity,
    ) -> Option<Location> {
        if let Some(slot) = self.find_in_stream(stream, id, VISIBLE) {
            let location = self.location(slot);
            let flags = self.lookup.flags(slot) & !VISIBLE;
            self.lookup.set_flags(slot, flags);
            self.subtract_visible(stream, true);
            return location;
        }
        let retired = self.retired.get_mut(id)?;
        if !retired.live {
            return None;
        }
        retired.live = false;
        let location = retired.location.clone();
        let remove = retired.policy.is_none();
        self.retired_addresses
            .remove(&(location.segment, location.offset));
        if remove {
            self.retired.remove(id);
        }
        self.subtract_visible(stream, true);
        Some(location)
    }

    pub(in crate::small_store) fn policy_get(
        &self,
        stream: usize,
        id: &dyn SmallIdentity,
    ) -> Option<PolicyEntry> {
        if let Some(slot) = self.find_in_stream(stream, id, POLICY) {
            if self.compact_streams.contains(&stream) {
                return Some(self.compact_entry(slot));
            }
            let address = self.metadata(self.lookup.handle(slot))?.0;
            return self.policy.get(&address).cloned();
        }
        let mut entry = self.retired.get(id)?.policy.clone()?;
        if let Some(ticket) = entry.access.small() {
            entry.state = ticket.policy_state();
        }
        Some(entry)
    }

    pub(in crate::small_store) fn policy_insert(
        &mut self,
        stream: usize,
        staged: Option<Address>,
        id: &dyn SmallIdentity,
        policy: PolicyEntry,
    ) -> Option<AccessHandle> {
        let slot = self
            .pending(staged, id)
            .or_else(|| self.find_in_stream(stream, id, VISIBLE))?;
        let address = self.metadata(self.lookup.handle(slot))?.0;
        let flags = self.lookup.flags(slot) | POLICY;
        self.lookup.set_flags(slot, flags);
        self.access.remove(&address);
        let access = policy.access.clone();
        self.policy.insert(address, policy);
        Some(access)
    }

    pub(in crate::small_store) fn policy_update<T>(
        &mut self,
        stream: usize,
        id: &dyn SmallIdentity,
        update: impl FnOnce(&mut PolicyState) -> T,
    ) -> Option<T> {
        if let Some(slot) = self.find_in_stream(stream, id, POLICY) {
            if self.compact_streams.contains(&stream) {
                return Some(self.compact_update(slot, update));
            }
            let address = self.metadata(self.lookup.handle(slot))?.0;
            return Some(update(&mut self.policy.get_mut(&address)?.state));
        }
        if let Some(ticket) = self
            .retired
            .get(id)?
            .policy
            .as_ref()?
            .access
            .small()
            .cloned()
        {
            Some(self.update_ticket(&ticket, false, update))
        } else {
            Some(update(
                &mut self.retired.get_mut(id)?.policy.as_mut()?.state,
            ))
        }
    }

    pub(in crate::small_store) fn policy_remove(
        &mut self,
        stream: usize,
        id: &dyn SmallIdentity,
    ) -> Option<PolicyEntry> {
        if let Some(slot) = self.find_in_stream(stream, id, POLICY) {
            if self.compact_streams.contains(&stream) {
                return Some(self.compact_remove(slot));
            }
            let address = self.metadata(self.lookup.handle(slot))?.0;
            let flags = self.lookup.flags(slot) & !POLICY;
            self.lookup.set_flags(slot, flags);
            let policy = self.policy.remove(&address)?;
            policy.access.retire();
            return Some(policy);
        }
        let retired = self.retired.get_mut(id)?;
        let mut policy = retired.policy.take()?;
        let stream = retired.slot;
        let address = (retired.location.segment, retired.location.offset);
        let live = retired.live;
        if let Some(ticket) = policy.access.small() {
            policy.state = ticket.policy_state();
            self.compact_forget(address, stream, &policy);
        } else {
            policy.access.retire();
        }
        if !live {
            self.retired.remove(id);
        }
        Some(policy)
    }
}
