use super::*;
use crate::residency::packed::key::{SmallIdentity, SmallRef};

impl BlockIndex {
    /// Advance by occupied directory slot and then by unit key within the block.
    /// The caller supplies at least one visit credit. A gap consumes no credit.
    pub(crate) fn policy_scan_step(
        &self,
        cursor: &mut (usize, u64),
        end: (usize, u64),
        remaining: &mut usize,
    ) -> Option<SharedUnit> {
        let entries = self.entries.read().unwrap();
        let Some((position, block, entry)) = entries
            .at_or_after(cursor.0)
            .filter(|(position, _, _)| (*position, 0) < end)
        else {
            *cursor = end;
            return None;
        };
        *remaining -= 1;
        let start = if position == cursor.0 { cursor.1 } else { 0 };
        let mut next = None;
        let mut last = None;
        let mut consider = |first, final_key| {
            next = next.into_iter().chain(first).min();
            last = last.into_iter().chain(final_key).max();
        };
        if let Some(legacy) = &entry.legacy {
            consider(
                legacy.units.range(start..).next().map(|(&key, _)| key),
                legacy.units.last_key_value().map(|(&key, _)| key),
            );
            for key in 0..=1 {
                if legacy.small & (1 << key) != 0 {
                    consider((start <= key).then_some(key), Some(key));
                }
            }
        }
        if let Some((_, geometry, _)) = entries.resident_at(position) {
            let first = geometry
                .policy_units_from(start)
                .next()
                .map(|(kind, _)| kind.order());
            let last = match geometry.kind().unwrap() {
                StoreKind::Whole => 0,
                StoreKind::Paged => u64::from(geometry.last_page()) + 2,
            };
            consider(first, Some(last));
        }
        if let Some(entry) = &entry.resident {
            let entry = entry.block.read().unwrap();
            if let Some(block) = entry.as_ref().filter(|block| block.policy_units != 0) {
                match &block.units {
                    IndexedUnits::Whole(unit) if unit.access.admitted() => {
                        consider((start == 0).then_some(0), Some(0));
                    }
                    IndexedUnits::Paged(pages) => {
                        if let Ok(page) = u32::try_from(start.saturating_sub(2)) {
                            let pages = pages.read().unwrap();
                            consider(
                                pages
                                    .range(page..)
                                    .next()
                                    .map(|(&page, _)| u64::from(page) + 2),
                                pages.last_key_value().map(|(&page, _)| u64::from(page) + 2),
                            );
                        }
                    }
                    IndexedUnits::Whole(_) => {}
                }
            }
        }
        if let Some(key) = next.filter(|&key| (position, key) < end) {
            *cursor = if Some(key) == last {
                (position + 1, 0).min(end)
            } else {
                (position, key + 1)
            };
            return Some(SharedUnit {
                block: block.clone(),
                kind: UnitKind::from_order(key),
            });
        }
        *cursor = (position + 1, 0).min(end);
        None
    }

    pub(crate) fn policy_block_update<T>(
        &self,
        id: &dyn BlockIdentity,
        update: impl FnOnce(&mut LegacyBlockActivity) -> T,
    ) -> Option<T> {
        let mut entries = self.entries.write().unwrap();
        let activity = &mut entries.get_mut(id)?.legacy.as_mut()?.activity;
        activity.access.as_ref()?;
        Some(update(activity))
    }

    pub(crate) fn policy_block_insert(&self, id: BlockKey, activity: LegacyBlockActivity) {
        self.entries
            .write()
            .unwrap()
            .get_or_insert(id)
            .1
            .legacy_mut()
            .activity = activity;
    }

    pub(crate) fn policy_block_remove(&self, id: &dyn BlockIdentity) {
        let mut entries = self.entries.write().unwrap();
        let Some(entry) = entries.get_mut(id) else {
            return;
        };
        if let Some(legacy) = &mut entry.legacy {
            legacy.activity = LegacyBlockActivity::default();
        }
        entry.prune_legacy();
        if entry.is_empty() {
            entries.remove(id);
        }
    }

    pub(crate) fn policy_get(&self, unit: &impl UnitKey) -> Option<PolicyEntry> {
        if !matches!(unit.kind(), UnitKind::Page(_)) {
            if let Some(policy) = self.small_policy(&SmallRef::from_unit(unit)) {
                return Some(policy);
            }
        }
        self.entries
            .read()
            .unwrap()
            .get(unit.block())?
            .legacy
            .as_ref()?
            .units
            .get(&unit.kind().order())
            .cloned()
    }

    pub(crate) fn policy_units(&self, id: &dyn BlockIdentity) -> Vec<(UnitKind, PolicyState)> {
        let mut units: Vec<_> = [UnitKind::Whole, UnitKind::ExactRange]
            .into_iter()
            .filter_map(|kind| {
                self.small_policy(&SmallRef {
                    block: id.view(),
                    kind,
                })
                .map(|p| (kind, p.state))
            })
            .collect();
        let entries = self.entries.read().unwrap();
        let Some(slot) = entries.slot(id) else {
            return units;
        };
        let (_, entry) = entries.at(slot).unwrap();
        if let Some(legacy) = &entry.legacy {
            units.extend(
                legacy
                    .units
                    .iter()
                    .map(|(&key, unit)| (UnitKind::from_order(key), unit.state)),
            );
        }
        let mut add = |kind, bytes| {
            units.push((
                kind,
                PolicyState {
                    bytes,
                    pins: self.compact.pins(slot, kind),
                    independent: false,
                    revision: 0,
                },
            ));
        };
        if let Some((_, geometry, _)) = entries.resident_at(slot) {
            if self.compact_enabled.load(Ordering::Relaxed) {
                geometry
                    .policy_units_from(0)
                    .for_each(|(kind, bytes)| add(kind, bytes));
            }
        } else if let Some(entry) = &entry.resident {
            let block = entry.block.read().unwrap();
            block
                .as_ref()
                .expect("live directory entry")
                .for_each_compact_unit(add);
        }
        units
    }

    pub(crate) fn indexed_identity(&self, id: &dyn BlockIdentity) -> Option<BlockKey> {
        self.entries
            .read()
            .unwrap()
            .get_key_value(id)
            .map(|(key, _)| key.clone())
    }

    pub(crate) fn shared_identity(&self, id: &dyn BlockIdentity) -> Option<BlockKey> {
        if let Some(id) = self.indexed_identity(id) {
            return Some(id);
        }
        for kind in [UnitKind::Whole, UnitKind::ExactRange] {
            let key = SmallRef {
                block: id.view(),
                kind,
            };
            if let Some(directory) = self.small_directory(&key) {
                if let Some(key) = directory.read().unwrap().identity(&key) {
                    return Some(key.0.block);
                }
            }
        }
        None
    }

    pub(crate) fn policy_version_blocks(&self, id: &dyn BlockIdentity) -> Vec<BlockKey> {
        let mut blocks = Vec::new();
        let entries = self.entries.read().unwrap();
        entries.versions(id, |slot, key, entry| {
            if (self.compact_enabled.load(Ordering::Relaxed) && entries.resident_at(slot).is_some())
                || entry.legacy.as_deref().is_some_and(LegacyPolicy::has_units)
                || entry.resident.as_ref().is_some_and(|entry| {
                    entry.block.read().unwrap().as_ref().unwrap().policy_units > 0
                })
            {
                blocks.push(key.clone());
            }
        });
        blocks
    }

    #[cfg(test)]
    pub(crate) fn policy_versioned_count(&self, id: &dyn BlockIdentity) -> usize {
        self.policy_version_blocks(id)
            .iter()
            .filter(|block| {
                self.policy_units(*block)
                    .iter()
                    .any(|(_, unit)| !unit.independent)
            })
            .count()
    }

    pub(crate) fn policy_insert(&self, unit: &SharedUnit, entry: PolicyEntry) -> AccessHandle {
        if entry.independent && !matches!(unit.kind, UnitKind::Page(_)) {
            if let Some(directory) = self.small_directory(&SmallRef::from_unit(unit)) {
                if let Some(access) = directory
                    .write()
                    .unwrap()
                    .policy_insert(&SmallRef::from_unit(unit), entry.clone())
                {
                    let mut entries = self.entries.write().unwrap();
                    let (_, directory) = entries.get_or_insert(unit.block.clone());
                    directory.legacy_mut().small |= 1 << unit.kind.order();
                    return access;
                }
            }
        }
        let mut entries = self.entries.write().unwrap();
        let (_, directory) = entries.get_or_insert(unit.block.clone());
        let access = entry.access.clone();
        directory
            .legacy_mut()
            .units
            .insert(unit.kind.order(), entry);
        access
    }

    /// Return the update result and whether the unit participates in block tracking.
    pub(crate) fn policy_update<T>(
        &self,
        unit: &impl UnitKey,
        update: impl FnOnce(&mut PolicyState) -> T,
    ) -> Option<(T, bool)> {
        if !matches!(unit.kind(), UnitKind::Page(_)) {
            let id = SmallRef::from_unit(unit);
            if let Some(directory) = self.small_directory(&id) {
                let mut directory = directory.write().unwrap();
                if let Some(entry) = directory.policy_get(&id) {
                    let tracked = entry.access.small().is_none();
                    return directory
                        .policy_update(&id, update)
                        .map(|result| (result, tracked));
                }
            }
        }
        let mut entries = self.entries.write().unwrap();
        let policy = entries.get_mut(unit.block())?.legacy.as_mut()?;
        Some((
            update(&mut policy.units.get_mut(&unit.kind().order())?.state),
            true,
        ))
    }

    pub(crate) fn policy_remove(&self, unit: &impl UnitKey) -> Option<PolicyEntry> {
        if !matches!(unit.kind(), UnitKind::Page(_)) {
            if let Some(directory) = self.small_directory(&SmallRef::from_unit(unit)) {
                if let Some(entry) = directory
                    .write()
                    .unwrap()
                    .policy_remove(&SmallRef::from_unit(unit))
                {
                    if entry.access.small().is_none() {
                        let mut entries = self.entries.write().unwrap();
                        if let Some(directory) = entries.get_mut(unit.block()) {
                            if let Some(legacy) = &mut directory.legacy {
                                legacy.small &= !(1 << unit.kind().order());
                            }
                            directory.prune_legacy();
                            if directory.is_empty() {
                                entries.remove(unit.block());
                            }
                        }
                    }
                    return Some(entry);
                }
            }
        }
        let mut entries = self.entries.write().unwrap();
        let directory = entries.get_mut(unit.block())?;
        let removed = directory
            .legacy
            .as_mut()?
            .units
            .remove(&unit.kind().order())?;
        removed.access.retire();
        directory.prune_legacy();
        if directory.is_empty() {
            entries.remove(unit.block());
        }
        Some(removed)
    }

    pub(crate) fn register_small_directory(
        &self,
        directory: &Arc<RwLock<crate::residency::packed::catalog::directory::Directory>>,
    ) {
        let mut small = self.small.write().unwrap();
        if !small.iter().any(|entry| Arc::ptr_eq(entry, directory)) {
            small.push(directory.clone());
        }
    }

    pub(super) fn small_directory(
        &self,
        id: &dyn SmallIdentity,
    ) -> Option<Arc<RwLock<crate::residency::packed::catalog::directory::Directory>>> {
        self.small
            .read()
            .unwrap()
            .iter()
            .find(|directory| directory.read().unwrap().identity(id).is_some())
            .cloned()
    }

    fn small_policy(&self, id: &dyn SmallIdentity) -> Option<PolicyEntry> {
        self.small_directory(id)?.read().unwrap().policy_get(id)
    }

    pub(crate) fn compact_small_totals(&self) -> (u64, usize) {
        self.small
            .read()
            .unwrap()
            .iter()
            .fold((0, 0), |total, directory| {
                let next = directory.read().unwrap().compact_totals();
                (total.0 + next.0, total.1 + next.1)
            })
    }

    pub(crate) fn compact_small_admit(
        &self,
        unit: &impl crate::residency::unit::UnitKey,
        bytes: u64,
        clock: bool,
        allow_uninitialized: bool,
    ) -> Option<AccessHandle> {
        let key = SmallRef::from_unit(unit);
        let directory = self.small_directory(&key)?;
        let mut directory = directory.write().unwrap();
        if !allow_uninitialized && !directory.has_recency() {
            return None;
        }
        directory.compact_admit(&key, bytes, clock)
    }

    pub(crate) fn compact_small_directories(
        &self,
    ) -> Vec<Arc<std::sync::RwLock<crate::residency::packed::catalog::directory::Directory>>> {
        self.small.read().unwrap().clone()
    }
}
