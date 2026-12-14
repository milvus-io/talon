//! L2 structure-aware stateful model-based fuzzer for `talon-worker` `index::access` (`BlockIndex`),
//! `index::eviction` (`Lru` legacy & compact policies), and `meta::packed` (`key_codec`, `Records`
//! compact/wide row promotion, `segments::Model`, `LiveCatalog`, `Directory` pack/unpack/relocate/
//! compact-evict/reopen).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use arbitrary::{Arbitrary, Unstructured};
use talon_core::{Backend, BlockId, ObjectId, PageIndex, Version};
use talon_worker::{
    fuzz_packed_key_decode_raw, fuzz_packed_key_roundtrip, BlockIndex, CacheUnit,
    FuzzPackedCatalog, FuzzPackedLocation, Lru, Presence,
};

const MAX_FUZZ_BYTES: usize = 64 * 1024;
const MAX_INDEX_OPS: usize = 48;
const MAX_PACKED_OPS: usize = 48;
const MAX_KEY_SAMPLES: usize = 8;
const INDEX_KEYS: usize = 6;
const PACKED_KEYS: usize = 12;

#[derive(Arbitrary, Debug)]
struct KeyCodecSample {
    backend_idx: u8,
    bucket_variant: u8,
    path_variant: u8,
    version_variant: u8,
    offset: u64,
    block_size: u32,
    exact_range: bool,
}

#[derive(Arbitrary, Debug)]
enum IndexLruOp {
    CommitWhole {
        key_idx: u8,
        version_idx: u8,
        len_kb: u8,
        alloc_kb: u8,
    },
    InitPaged {
        key_idx: u8,
        version_idx: u8,
        page_size_idx: u8,
    },
    MarkPage {
        key_idx: u8,
        version_idx: u8,
        page_idx: u8,
        alloc_kb: u8,
    },
    ClearPage {
        key_idx: u8,
        version_idx: u8,
        page_idx: u8,
    },
    RemoveBlock {
        key_idx: u8,
        version_idx: u8,
    },
    CheckPresence {
        key_idx: u8,
        version_idx: u8,
        start_page: u8,
        end_page: u8,
    },
    LruTouch {
        key_idx: u8,
        version_idx: u8,
        page_opt: Option<u8>,
    },
    LruPin {
        key_idx: u8,
        version_idx: u8,
        page_opt: Option<u8>,
        pin: bool,
    },
    LruEvictToFit {
        capacity_kb: u8,
    },
    LruEvictSuperseded {
        key_idx: u8,
        keep_version_idx: u8,
    },
}

#[derive(Arbitrary, Debug)]
enum PackedOp {
    Insert {
        key_idx: u8,
        len_selector: u8,
        legacy_checksum: bool,
        use_stage: bool,
        wide_offset_jump: bool,
    },
    Lookup {
        key_idx: u8,
    },
    Touch {
        key_idx: u8,
    },
    Remove {
        key_idx: u8,
    },
    FlushSegment {
        seg_idx: u8,
        invalid_mid_record: bool,
    },
    SealSegment {
        seg_idx: u8,
    },
    RelocateSegment {
        seg_idx: u8,
    },
    CompactEvict {
        budget_kb: u8,
        limit: u8,
    },
    RecoverAndRebuild,
}

// ---------------------------------------------------------------------------
// Part A: BlockIndex + Lru independent reference model
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum ModelBlock {
    Whole { allocated: u64 },
    Paged { pages: BTreeMap<u32, u64> },
}

#[derive(Default)]
struct IndexLruModel {
    blocks: HashMap<BlockId, ModelBlock>,
    lru: HashMap<CacheUnit, (u64, usize)>,
}

fn unit_block(unit: &CacheUnit) -> &BlockId {
    match unit {
        CacheUnit::Whole(id) | CacheUnit::Page(id, _) | CacheUnit::ExactRange(id) => id,
    }
}

impl IndexLruModel {
    fn total_bytes(&self) -> u64 {
        self.blocks
            .values()
            .map(|b| match b {
                ModelBlock::Whole { allocated } => *allocated,
                ModelBlock::Paged { pages } => pages.values().sum(),
            })
            .sum()
    }

    fn total_pages(&self) -> u64 {
        self.blocks
            .values()
            .map(|b| match b {
                ModelBlock::Whole { .. } => 0,
                ModelBlock::Paged { pages } => pages.len() as u64,
            })
            .sum()
    }

    fn lru_bytes(&self) -> u64 {
        self.lru.values().map(|(bytes, _)| *bytes).sum()
    }

    fn expected_presence(&self, id: &BlockId, start: u32, end_excl: u32) -> Presence {
        match self.blocks.get(id) {
            None => Presence::Miss,
            Some(ModelBlock::Whole { .. }) => Presence::Whole,
            Some(ModelBlock::Paged { pages }) => {
                if (start..end_excl).all(|p| pages.contains_key(&p)) {
                    Presence::PageHit
                } else {
                    Presence::PageMiss
                }
            }
        }
    }

    fn assert_invariants(&self, index: &BlockIndex, lru: &Lru) {
        assert_eq!(index.len(), self.blocks.len(), "BlockIndex::len mismatch");
        assert_eq!(
            index.resident_bytes(),
            self.total_bytes(),
            "BlockIndex::resident_bytes mismatch"
        );
        assert_eq!(
            index.page_count(),
            self.total_pages(),
            "BlockIndex::page_count mismatch"
        );
        assert_eq!(lru.len(), self.lru.len(), "Lru::len mismatch");
        assert_eq!(
            lru.total_bytes(),
            self.lru_bytes(),
            "Lru::total_bytes mismatch"
        );
    }
}

fn index_block_id(key_idx: u8, version_idx: u8) -> BlockId {
    let k = usize::from(key_idx) % INDEX_KEYS;
    let v = usize::from(version_idx) % 3;
    BlockId::new(
        ObjectId::new(Backend::S3, "idx-bucket", format!("obj/{k}")),
        0,
        32 * 1024,
        Version::new(format!("v{v}")),
    )
}

fn run_index_lru_model(compact_lru: bool, ops: Vec<IndexLruOp>) {
    let index = Arc::new(BlockIndex::new());
    let lru = Arc::new(Lru::fuzz_with_index(index.clone(), compact_lru));
    let mut model = IndexLruModel::default();

    for op in ops.into_iter().take(MAX_INDEX_OPS) {
        match op {
            IndexLruOp::CommitWhole {
                key_idx,
                version_idx,
                len_kb,
                alloc_kb,
            } => {
                let id = index_block_id(key_idx, version_idx);
                let len = u64::from((len_kb % 32).max(1)) * 1024;
                let alloc = u64::from((alloc_kb % 32).max(1)) * 1024;

                // Remove any existing LRU units for this block before replacing form.
                let old_units: Vec<CacheUnit> = model
                    .lru
                    .keys()
                    .filter(|u| unit_block(u) == &id)
                    .cloned()
                    .collect();
                for unit in old_units {
                    if let Some((_, pins)) = model.lru.remove(&unit) {
                        for _ in 0..pins {
                            lru.unpin(&unit);
                        }
                        lru.remove(&unit);
                    }
                }

                index.commit_allocated(
                    talon_core::BlockMeta {
                        id: id.clone(),
                        form: talon_core::BlockForm::Whole,
                        len,
                    },
                    [(None, alloc)],
                );
                model
                    .blocks
                    .insert(id.clone(), ModelBlock::Whole { allocated: alloc });
                let unit = CacheUnit::Whole(id);
                if !compact_lru {
                    let _ = lru.insert(unit.clone(), alloc);
                }
                model.lru.insert(unit, (alloc, 0));
            }

            IndexLruOp::InitPaged {
                key_idx,
                version_idx,
                page_size_idx,
            } => {
                let id = index_block_id(key_idx, version_idx);
                let page_size = if page_size_idx.is_multiple_of(2) {
                    4096
                } else {
                    8192
                };
                let inserted = index.init_paged(id.clone(), page_size, 32 * 1024);
                if let std::collections::hash_map::Entry::Vacant(e) = model.blocks.entry(id) {
                    assert!(inserted, "init_paged must insert fresh paged block");
                    e.insert(ModelBlock::Paged {
                        pages: BTreeMap::new(),
                    });
                } else {
                    assert!(
                        !inserted,
                        "init_paged must not overwrite an already-resident block"
                    );
                }
            }

            IndexLruOp::MarkPage {
                key_idx,
                version_idx,
                page_idx,
                alloc_kb,
            } => {
                let id = index_block_id(key_idx, version_idx);
                let page = u32::from(page_idx % 4);
                let alloc = u64::from((alloc_kb % 16).max(1)) * 1024;
                let ok = index.mark_page_allocated(&id, PageIndex(page), alloc);
                match model.blocks.get_mut(&id) {
                    Some(ModelBlock::Paged { pages }) => {
                        let was_present = pages.insert(page, alloc).is_some();
                        assert_eq!(
                            ok, !was_present,
                            "mark_page_allocated must return !was_present on paged block \
                             (was_present={was_present}, compact_lru={compact_lru})"
                        );
                        let unit = CacheUnit::Page(id, PageIndex(page));
                        let pins = if compact_lru {
                            // Compact policy treats page replacement as a distinct incarnation
                            // (`self.compact.invalidate`), retiring prior pins/selections.
                            0
                        } else {
                            // Legacy `Lru::insert` preserves existing pins on allocation update.
                            let _ = lru.insert(unit.clone(), alloc);
                            model.lru.get(&unit).map_or(0, |(_, p)| *p)
                        };
                        model.lru.insert(unit, (alloc, pins));
                    }
                    _ => {
                        assert!(!ok, "mark_page_allocated must fail on absent/whole block");
                    }
                }
            }

            IndexLruOp::ClearPage {
                key_idx,
                version_idx,
                page_idx,
            } => {
                let id = index_block_id(key_idx, version_idx);
                let page = u32::from(page_idx % 4);
                let cleared = index.clear_page(&id, PageIndex(page));
                let unit = CacheUnit::Page(id.clone(), PageIndex(page));
                if let Some(ModelBlock::Paged { pages }) = model.blocks.get_mut(&id) {
                    let was_present = pages.remove(&page).is_some();
                    assert_eq!(cleared, was_present);
                    if was_present {
                        if let Some((_, pins)) = model.lru.remove(&unit) {
                            for _ in 0..pins {
                                lru.unpin(&unit);
                            }
                            if !compact_lru {
                                lru.remove(&unit);
                            }
                        }
                    }
                } else {
                    assert!(!cleared);
                }
            }

            IndexLruOp::RemoveBlock {
                key_idx,
                version_idx,
            } => {
                let id = index_block_id(key_idx, version_idx);
                let units: Vec<CacheUnit> = model
                    .lru
                    .keys()
                    .filter(|u| unit_block(u) == &id)
                    .cloned()
                    .collect();
                for unit in units {
                    if let Some((_, pins)) = model.lru.remove(&unit) {
                        for _ in 0..pins {
                            lru.unpin(&unit);
                        }
                        lru.remove(&unit);
                    }
                }
                let removed = index.remove(&id);
                let expected = model.blocks.remove(&id);
                assert_eq!(removed.is_some(), expected.is_some());
            }

            IndexLruOp::CheckPresence {
                key_idx,
                version_idx,
                start_page,
                end_page,
            } => {
                let id = index_block_id(key_idx, version_idx);
                let a = u32::from(start_page % 4);
                let b = u32::from(end_page % 4);
                let (s, e) = if a <= b { (a, b + 1) } else { (b, a + 1) };
                assert_eq!(
                    index.presence(&id, PageIndex(s), PageIndex(e)),
                    model.expected_presence(&id, s, e)
                );
            }

            IndexLruOp::LruTouch {
                key_idx,
                version_idx,
                page_opt,
            } => {
                let id = index_block_id(key_idx, version_idx);
                let unit = match page_opt {
                    Some(p) => CacheUnit::Page(id, PageIndex(u32::from(p % 4))),
                    None => CacheUnit::Whole(id),
                };
                lru.touch(&unit);
            }

            IndexLruOp::LruPin {
                key_idx,
                version_idx,
                page_opt,
                pin,
            } => {
                let id = index_block_id(key_idx, version_idx);
                let unit = match page_opt {
                    Some(p) => CacheUnit::Page(id, PageIndex(u32::from(p % 4))),
                    None => CacheUnit::Whole(id),
                };
                if let Some((_, pins)) = model.lru.get_mut(&unit) {
                    if pin && *pins < 4 {
                        assert!(lru.pin(&unit), "pinning live unit must succeed");
                        *pins += 1;
                    } else if !pin && *pins > 0 {
                        lru.unpin(&unit);
                        *pins -= 1;
                    }
                } else if pin {
                    assert!(!lru.pin(&unit), "pinning absent unit must return false");
                }
            }

            IndexLruOp::LruEvictToFit { capacity_kb } => {
                let cap = u64::from(capacity_kb % 64) * 1024;
                let any_pinned = model.lru.values().any(|(_, pins)| *pins > 0);
                let victims = lru.evict_to_fit(cap);
                for victim in victims {
                    let (_, pins) = model
                        .lru
                        .remove(&victim)
                        .expect("evicted victim must be in LRU model");
                    assert_eq!(pins, 0, "pinned unit must never be evicted by evict_to_fit");
                    match &victim {
                        CacheUnit::Whole(id) => {
                            index.remove(id);
                            model.blocks.remove(id);
                        }
                        CacheUnit::Page(id, page) => {
                            index.clear_page(id, *page);
                            if let Some(ModelBlock::Paged { pages }) = model.blocks.get_mut(id) {
                                pages.remove(&page.0);
                            }
                        }
                        CacheUnit::ExactRange(_) => {}
                    }
                }
                if !any_pinned {
                    assert!(
                        lru.total_bytes() <= cap,
                        "unpinned LRU must fit capacity {cap}, got {}",
                        lru.total_bytes()
                    );
                }
            }

            IndexLruOp::LruEvictSuperseded {
                key_idx,
                keep_version_idx,
            } => {
                let keep = index_block_id(key_idx, keep_version_idx);
                // Compute the exact expected set of eligible superseded siblings before mutating
                // the model (matching `talon-worker/src/index/eviction/mod.rs:superseded_units`).
                let expected_victims: HashSet<CacheUnit> = model
                    .lru
                    .iter()
                    .filter_map(|(unit, &(_, pins))| {
                        let b = unit_block(unit);
                        let same_logical_block = b.object == keep.object
                            && b.offset == keep.offset
                            && b.block_size == keep.block_size;
                        (same_logical_block && b.version != keep.version && pins == 0)
                            .then(|| unit.clone())
                    })
                    .collect();

                let victims = lru.evict_superseded(&keep);
                let actual_victims: HashSet<CacheUnit> = victims.iter().cloned().collect();
                assert_eq!(
                    actual_victims.len(),
                    victims.len(),
                    "evict_superseded must not return duplicate victims"
                );
                assert_eq!(
                    actual_victims, expected_victims,
                    "evict_superseded victim set mismatch (compact_lru={compact_lru})"
                );

                for victim in victims {
                    assert_ne!(
                        unit_block(&victim).version,
                        keep.version,
                        "evict_superseded must never evict the kept version"
                    );
                    let (_, pins) = model
                        .lru
                        .remove(&victim)
                        .expect("superseded victim must be in LRU model");
                    assert_eq!(
                        pins, 0,
                        "pinned unit must never be evicted by evict_superseded"
                    );
                    match &victim {
                        CacheUnit::Whole(id) => {
                            index.remove(id);
                            model.blocks.remove(id);
                        }
                        CacheUnit::Page(id, page) => {
                            index.clear_page(id, *page);
                            if let Some(ModelBlock::Paged { pages }) = model.blocks.get_mut(id) {
                                pages.remove(&page.0);
                            }
                        }
                        CacheUnit::ExactRange(_) => {}
                    }
                }
            }
        }
        model.assert_invariants(&index, &lru);
    }

    // Cleanup all pins before drop.
    for (unit, (_, pins)) in &model.lru {
        for _ in 0..*pins {
            lru.unpin(unit);
        }
    }
}

// ---------------------------------------------------------------------------
// Part B: meta::packed key_codec + LiveCatalog/Directory/segments::Model
// ---------------------------------------------------------------------------

fn run_key_codec_checks(raw: &[u8], samples: &[KeyCodecSample]) {
    fuzz_packed_key_decode_raw(raw);
    for sample in samples.iter().take(MAX_KEY_SAMPLES) {
        let backend = match sample.backend_idx % 5 {
            0 => Backend::S3,
            1 => Backend::Gcs,
            2 => Backend::Azure,
            3 => Backend::Ali,
            _ => Backend::Tc,
        };
        let bucket = match sample.bucket_variant % 4 {
            0 => "bucket",
            1 => "b\0escaped",
            2 => "桶/utf8",
            _ => "",
        };
        let path = match sample.path_variant % 5 {
            0 => "a/b/c.bin",
            1 => "zero\0in\0path",
            2 => "路径/é/001234",
            3 => "",
            _ => "0000000000000000",
        };
        let version = match sample.version_variant % 5 {
            0 => "0123456789abcdef",
            1 => "0123456789ABCDEF",
            2 => "odd",
            3 => "v\0nul",
            _ => "",
        };
        fuzz_packed_key_roundtrip(
            backend,
            bucket,
            path,
            sample.offset,
            sample.block_size,
            version,
            sample.exact_range,
        );
    }
}

fn packed_unit(index: usize) -> CacheUnit {
    let idx = index % PACKED_KEYS;
    let exact = idx >= 8;
    if exact {
        CacheUnit::ExactRange(BlockId::new(
            ObjectId::new(Backend::S3, "packed-b", format!("k/{idx}")),
            u64::from((idx as u32) * 64),
            1024,
            Version::new("0123456789abcdef"),
        ))
    } else {
        CacheUnit::Whole(BlockId::new(
            ObjectId::new(Backend::S3, "packed-b", format!("k/{idx}")),
            0,
            16 * 1024 * 1024,
            Version::new(format!("v{}", idx % 3)),
        ))
    }
}

#[derive(Clone, Debug)]
struct PackedModelSeg {
    sealed: bool,
    legacy_checksum: bool,
    durable_end: u64,
    bytes: u64,
    extents: BTreeMap<u64, (CacheUnit, u64, Option<u64>)>,
}

struct PackedModel {
    segments: BTreeMap<u64, PackedModelSeg>,
    live: HashMap<CacheUnit, FuzzPackedLocation>,
    next_segment: u64,
    active_segment: u64,
}

impl PackedModel {
    fn new() -> Self {
        Self {
            segments: BTreeMap::new(),
            live: HashMap::new(),
            next_segment: 2,
            active_segment: 1,
        }
    }

    fn verify_all(&self, catalog: &FuzzPackedCatalog, phase: &str) {
        assert_eq!(
            catalog.live_len(),
            self.live.len(),
            "packed catalog live_len mismatch during {phase}"
        );
        for idx in 0..PACKED_KEYS {
            let unit = packed_unit(idx);
            assert_eq!(
                catalog.lookup(&unit),
                self.live.get(&unit).copied(),
                "packed catalog lookup mismatch for key={idx} during {phase}"
            );
        }
    }

    fn stored_len(len: u64, checksum: Option<u64>) -> u64 {
        len + if checksum.is_none() { 8 } else { 0 }
    }
}

fn run_packed_catalog_model(compact: bool, ops: Vec<PackedOp>) {
    let mut catalog = FuzzPackedCatalog::new(compact);
    let mut model = PackedModel::new();

    for op in ops.into_iter().take(MAX_PACKED_OPS) {
        match op {
            PackedOp::Insert {
                key_idx,
                len_selector,
                legacy_checksum,
                use_stage,
                wide_offset_jump,
            } => {
                let unit = packed_unit(usize::from(key_idx));
                // Do not overwrite an already-live key in-place without deleting first (matches
                // SmallObjectStore's immutable identity discipline).
                if model.live.contains_key(&unit) {
                    continue;
                }
                let len = match &unit {
                    CacheUnit::ExactRange(id) => u64::from(id.block_size),
                    _ => match len_selector % 4 {
                        0 => 64,
                        1 => 1024,
                        2 => 4096,
                        // Crosses CompactRow's 22-bit LENGTH_LIMIT (4 MiB) -> WideRow promotion!
                        _ => (1 << 22) + 17,
                    },
                };
                // Pick or roll an open segment.
                let seg_id = match model.segments.get(&model.active_segment) {
                    Some(seg) if seg.sealed => {
                        let next = model.next_segment;
                        model.next_segment += 1;
                        model.active_segment = next;
                        next
                    }
                    _ => model.active_segment,
                };
                // Records::checksums fixes legacy vs trailer format for the lifetime of a segment.
                let seg = model
                    .segments
                    .entry(seg_id)
                    .or_insert_with(|| PackedModelSeg {
                        sealed: false,
                        legacy_checksum,
                        durable_end: 0,
                        bytes: 0,
                        extents: BTreeMap::new(),
                    });
                let checksum = seg
                    .legacy_checksum
                    .then_some(0xfeed_face_cafe_0000 ^ u64::from(key_idx));
                let stored_len = PackedModel::stored_len(len, checksum);
                // Optionally jump past CompactRow's 26-bit OFFSET_LIMIT (64 MiB) -> WideRow promotion!
                let offset = if wide_offset_jump && seg.bytes < (1 << 26) {
                    (1 << 26) + 128
                } else {
                    seg.bytes
                };
                // Keep within u32::MAX for Records' WideRow.
                if offset
                    .checked_add(stored_len)
                    .is_none_or(|e| e > u64::from(u32::MAX) - 1024)
                {
                    continue;
                }

                let old = catalog
                    .insert_entry(&unit, seg_id, offset, len, checksum, use_stage)
                    .expect("valid packed insert must succeed");
                assert!(old.is_none());
                seg.extents.insert(offset, (unit.clone(), len, checksum));
                seg.bytes = seg.bytes.max(offset + stored_len);
                model.live.insert(
                    unit,
                    FuzzPackedLocation {
                        segment: seg_id,
                        offset,
                        len,
                        checksum,
                    },
                );
            }

            PackedOp::Lookup { key_idx } => {
                let unit = packed_unit(usize::from(key_idx));
                assert_eq!(catalog.lookup(&unit), model.live.get(&unit).copied());
            }

            PackedOp::Touch { key_idx } => {
                let unit = packed_unit(usize::from(key_idx));
                assert_eq!(catalog.touch(&unit), model.live.contains_key(&unit));
            }

            PackedOp::Remove { key_idx } => {
                let unit = packed_unit(usize::from(key_idx));
                let removed = catalog
                    .remove_entry(&unit)
                    .expect("packed remove must succeed");
                let expected = model.live.remove(&unit);
                assert_eq!(removed, expected);
                if let Some(loc) = expected {
                    if let Some(seg) = model.segments.get_mut(&loc.segment) {
                        seg.extents.remove(&loc.offset);
                    }
                }
            }

            PackedOp::FlushSegment {
                seg_idx,
                invalid_mid_record,
            } => {
                let open_segs: Vec<u64> = model
                    .segments
                    .iter()
                    .filter(|(_, s)| !s.sealed && s.bytes > s.durable_end)
                    .map(|(&id, _)| id)
                    .collect();
                if open_segs.is_empty() {
                    continue;
                }
                let seg_id = open_segs[usize::from(seg_idx) % open_segs.len()];
                let seg = model.segments.get_mut(&seg_id).unwrap();
                if invalid_mid_record {
                    // Find an extent strictly after durable_end and try flushing right into its middle.
                    if let Some((&off, (_, len, checksum))) =
                        seg.extents.iter().find(|(&off, _)| off >= seg.durable_end)
                    {
                        let slen = PackedModel::stored_len(*len, *checksum);
                        if slen > 2 {
                            let bad_end = off + 1;
                            assert!(
                                catalog.flush_segment(seg_id, bad_end).is_err(),
                                "Event::Flush must reject mid-record durable_end={bad_end}"
                            );
                        }
                    }
                } else {
                    let target = seg.bytes;
                    catalog
                        .flush_segment(seg_id, target)
                        .expect("valid record-boundary flush must succeed");
                    seg.durable_end = target;
                }
            }

            PackedOp::SealSegment { seg_idx } => {
                let open_segs: Vec<u64> = model
                    .segments
                    .iter()
                    .filter(|(_, s)| !s.sealed)
                    .map(|(&id, _)| id)
                    .collect();
                if open_segs.is_empty() {
                    continue;
                }
                let seg_id = open_segs[usize::from(seg_idx) % open_segs.len()];
                catalog
                    .seal_segment(seg_id)
                    .expect("seal_segment must succeed");
                let seg = model.segments.get_mut(&seg_id).unwrap();
                seg.sealed = true;
                seg.durable_end = seg.bytes;
            }

            PackedOp::RelocateSegment { seg_idx } => {
                // Only relocate sealed segments (matching real compaction invariant).
                let sealed_segs: Vec<u64> = model
                    .segments
                    .iter()
                    .filter(|(_, s)| s.sealed)
                    .map(|(&id, _)| id)
                    .collect();
                if sealed_segs.is_empty() {
                    continue;
                }
                let old_seg = sealed_segs[usize::from(seg_idx) % sealed_segs.len()];
                let new_seg = model.next_segment;
                model.next_segment += 1;

                let relocated = catalog
                    .relocate_segment(old_seg, new_seg)
                    .expect("relocate_segment must succeed");
                let old_model = model
                    .segments
                    .remove(&old_seg)
                    .expect("sealed seg in model");
                let expected_survivors: HashSet<CacheUnit> = old_model
                    .extents
                    .values()
                    .map(|(u, _, _)| u.clone())
                    .filter(|u| model.live.get(u).is_some_and(|l| l.segment == old_seg))
                    .collect();
                assert_eq!(
                    relocated.len(),
                    expected_survivors.len(),
                    "relocation must preserve exact set of surviving entries"
                );
                if !relocated.is_empty() {
                    let mut new_extents = BTreeMap::new();
                    let mut end = 0u64;
                    for (unit, loc) in relocated {
                        assert!(expected_survivors.contains(&unit));
                        assert_eq!(loc.segment, new_seg);
                        let slen = PackedModel::stored_len(loc.len, loc.checksum);
                        end = end.max(loc.offset + slen);
                        new_extents.insert(loc.offset, (unit.clone(), loc.len, loc.checksum));
                        model.live.insert(unit, loc);
                    }
                    let new_legacy = new_extents
                        .values()
                        .next()
                        .is_some_and(|(_, _, c)| c.is_some());
                    model.segments.insert(
                        new_seg,
                        PackedModelSeg {
                            sealed: true,
                            legacy_checksum: new_legacy,
                            durable_end: end,
                            bytes: end,
                            extents: new_extents,
                        },
                    );
                }
            }

            PackedOp::CompactEvict { budget_kb, limit } => {
                let budget = u64::from((budget_kb % 16).max(1)) * 1024;
                let max_victims = usize::from((limit % 6).max(1));
                let evicted = catalog
                    .compact_evict(budget, max_victims)
                    .expect("compact_evict must succeed");
                for victim in evicted {
                    let loc = model
                        .live
                        .remove(&victim)
                        .expect("compact evicted unit must be live in model");
                    if let Some(seg) = model.segments.get_mut(&loc.segment) {
                        seg.extents.remove(&loc.offset);
                    }
                }
                if compact {
                    let (_cbytes, ccount) = catalog.compact_totals();
                    assert_eq!(
                        ccount,
                        model.live.len(),
                        "compact_totals count must match live entries"
                    );
                }
            }

            PackedOp::RecoverAndRebuild => {
                catalog
                    .recover_and_rebuild()
                    .expect("packed catalog recovery and rebuild must succeed");

                // Mirror exact recovery semantics in independent reference model:
                // - Segments with durable_end == 0 are dropped completely.
                // - Unsealed segments with durable_end > 0 truncate extents starting at >= durable_end
                //   and become sealed.
                model.segments.retain(|_, seg| seg.durable_end > 0);
                for seg in model.segments.values_mut() {
                    if !seg.sealed {
                        let cut = seg.durable_end;
                        seg.extents.retain(|&off, _| off < cut);
                        seg.bytes = cut;
                        seg.sealed = true;
                    }
                }
                model.live.clear();
                for (&seg_id, seg) in &model.segments {
                    for (&offset, (unit, len, checksum)) in &seg.extents {
                        model.live.insert(
                            unit.clone(),
                            FuzzPackedLocation {
                                segment: seg_id,
                                offset,
                                len: *len,
                                checksum: *checksum,
                            },
                        );
                    }
                }
                // Roll active segment to a fresh ID after restart.
                model.active_segment = model.next_segment;
                model.next_segment += 1;

                model.verify_all(&catalog, "post-recover");
            }
        }
        model.verify_all(&catalog, "step");
    }
}

struct DecodedIndexPacked<'a> {
    compact_lru: bool,
    compact_packed: bool,
    raw_packed_key: &'a [u8],
    key_samples: Vec<KeyCodecSample>,
    index_ops: Vec<IndexLruOp>,
    packed_ops: Vec<PackedOp>,
}

fn decode_input(data: &[u8]) -> Option<DecodedIndexPacked<'_>> {
    if data.len() > MAX_FUZZ_BYTES || data.len() < 4 {
        return None;
    }
    let compact_lru = data[0] & 1 != 0;
    let compact_packed = data[1] & 1 != 0;
    let raw_len = usize::from(data[2]).min(data.len() - 3);
    let raw_packed_key = &data[3..3 + raw_len];
    let rest = &data[3 + raw_len..];

    // Partition remaining bytes deterministically across key-codec roundtrips, BlockIndex+Lru
    // ops, and meta::packed catalog ops so every non-trivial input exercises all three subsystems.
    let mut u = Unstructured::new(rest);
    let mut key_samples = Vec::with_capacity(MAX_KEY_SAMPLES);
    for _ in 0..4 {
        if let Ok(sample) = KeyCodecSample::arbitrary(&mut u) {
            key_samples.push(sample);
        } else {
            break;
        }
    }
    let remaining = u.take_rest();
    let mid = remaining.len() / 2;
    let (idx_bytes, packed_bytes) = remaining.split_at(mid);

    let mut u_idx = Unstructured::new(idx_bytes);
    let index_ops = crate::decode_bounded_ops(&mut u_idx, MAX_INDEX_OPS);

    let mut u_packed = Unstructured::new(packed_bytes);
    let packed_ops = crate::decode_bounded_ops(&mut u_packed, MAX_PACKED_OPS);

    Some(DecodedIndexPacked {
        compact_lru,
        compact_packed,
        raw_packed_key,
        key_samples,
        index_ops,
        packed_ops,
    })
}

/// Exercise `BlockIndex` + `Lru` and `meta::packed` stateful models.
pub fn fuzz(data: &[u8]) {
    let Some(decoded) = decode_input(data) else {
        if !data.is_empty() && data.len() <= MAX_FUZZ_BYTES {
            fuzz_packed_key_decode_raw(data);
        }
        return;
    };

    run_key_codec_checks(decoded.raw_packed_key, &decoded.key_samples);
    run_index_lru_model(decoded.compact_lru, decoded.index_ops);
    run_packed_catalog_model(decoded.compact_packed, decoded.packed_ops);
}

/// Decoded milestone summary for validating curated L2 seeds in tests.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct IndexPackedSeedSummary {
    pub compact_lru: bool,
    pub compact_packed: bool,
    pub index_op_count: usize,
    pub packed_op_count: usize,
    pub duplicate_mark_pages: usize,
    pub evict_superseded_ops: usize,
    pub pin_ops: usize,
    pub wide_inserts: usize,
    pub flush_ops: usize,
    pub seal_ops: usize,
    pub relocate_ops: usize,
    pub compact_evict_ops: usize,
    pub recover_ops: usize,
}

/// Decode an `index_access_meta_packed` fuzz input into its milestone summary.
pub fn inspect_seed(data: &[u8]) -> Option<IndexPackedSeedSummary> {
    let decoded = decode_input(data)?;

    let mut summary = IndexPackedSeedSummary {
        compact_lru: decoded.compact_lru,
        compact_packed: decoded.compact_packed,
        index_op_count: decoded.index_ops.len(),
        packed_op_count: decoded.packed_ops.len(),
        ..Default::default()
    };

    let mut marked_pages: HashSet<(usize, usize, u32)> = HashSet::new();
    let mut paged_blocks: HashSet<(usize, usize)> = HashSet::new();
    for op in decoded.index_ops {
        match op {
            IndexLruOp::InitPaged {
                key_idx,
                version_idx,
                ..
            } => {
                paged_blocks.insert((
                    usize::from(key_idx) % INDEX_KEYS,
                    usize::from(version_idx) % 3,
                ));
            }
            IndexLruOp::MarkPage {
                key_idx,
                version_idx,
                page_idx,
                ..
            } => {
                let k = usize::from(key_idx) % INDEX_KEYS;
                let v = usize::from(version_idx) % 3;
                let p = u32::from(page_idx % 4);
                if paged_blocks.contains(&(k, v)) && !marked_pages.insert((k, v, p)) {
                    summary.duplicate_mark_pages += 1;
                }
            }
            IndexLruOp::ClearPage {
                key_idx,
                version_idx,
                page_idx,
            } => {
                let k = usize::from(key_idx) % INDEX_KEYS;
                let v = usize::from(version_idx) % 3;
                let p = u32::from(page_idx % 4);
                marked_pages.remove(&(k, v, p));
            }
            IndexLruOp::RemoveBlock {
                key_idx,
                version_idx,
            } => {
                let k = usize::from(key_idx) % INDEX_KEYS;
                let v = usize::from(version_idx) % 3;
                paged_blocks.remove(&(k, v));
                marked_pages.retain(|&(mk, mv, _)| !(mk == k && mv == v));
            }
            IndexLruOp::LruPin { pin: true, .. } => summary.pin_ops += 1,
            IndexLruOp::LruEvictSuperseded { .. } => summary.evict_superseded_ops += 1,
            _ => {}
        }
    }

    for op in decoded.packed_ops {
        match op {
            PackedOp::Insert {
                len_selector,
                wide_offset_jump,
                ..
            } => {
                if wide_offset_jump || len_selector % 4 == 3 {
                    summary.wide_inserts += 1;
                }
            }
            PackedOp::FlushSegment { .. } => summary.flush_ops += 1,
            PackedOp::SealSegment { .. } => summary.seal_ops += 1,
            PackedOp::RelocateSegment { .. } => summary.relocate_ops += 1,
            PackedOp::CompactEvict { .. } => summary.compact_evict_ops += 1,
            PackedOp::RecoverAndRebuild => summary.recover_ops += 1,
            _ => {}
        }
    }

    Some(summary)
}
