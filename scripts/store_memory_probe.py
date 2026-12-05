#!/usr/bin/env python3
"""Measure private Worker layouts without retaining changes to production source."""
import argparse
import pathlib
import subprocess


ROOT = pathlib.Path(__file__).resolve().parents[1]
SOURCE = ROOT / "crates/talon-worker/src"
OUTPUT = ROOT / "target/memory-analysis/current"
TEST_SOURCE = "store/catalog/model.rs"

# The probe accesses private counters from the defining modules.
ROW_COMPONENTS = """
#[cfg(test)]
impl BlockRows {
    pub(crate) fn memory_probe_components(&self) {
        let mut compact = (0, 0);
        let mut wide = (0, 0);
        let mut states = (0, 0);
        let mut ages = (0, 0);
        let mut shared = 0;
        let mut chunked = 0;
        for (_, row) in self.iter() {
            let mut record = |pages: &SharedPages| {
                shared += 1;
                let geometry = match &pages.rows {
                    PageRows::Compact(rows) => (&mut compact, rows.len(), rows.capacity()),
                    PageRows::Wide(rows) => (&mut wide, rows.len(), rows.capacity()),
                };
                geometry.0.0 += geometry.1;
                geometry.0.1 += geometry.2;
                states.0 += pages.states.len();
                states.1 += pages.states.capacity();
                ages.0 += pages.ages.len();
                ages.1 += pages.ages.capacity();
            };
            match &row.geometry.pages {
                Pages::Multiple(pages) => record(pages),
                Pages::Chunked(pages) => {
                    chunked += 1;
                    for chunk in pages.chunks.values() {
                        record(chunk);
                    }
                }
                _ => {}
            }
        }
        eprintln!("COMPONENT|slabs|{}|{}|{}", self.slabs.len(), self.slabs.capacity(), SLAB_ROWS);
        eprintln!("COMPONENT|lookup_slots|{}|{}", self.lookup.len(), self.lookup.capacity());
        eprintln!("COMPONENT|free_handles|{}|{}", self.free.len(), self.free.capacity());
        eprintln!("COMPONENT|whole_overlap|{}|{}", self.whole_overlap.len(), self.whole_overlap.capacity());
        eprintln!("COMPONENT|shared_page_headers|{shared}");
        eprintln!("COMPONENT|chunked_page_headers|{chunked}");
        for (name, (len, capacity)) in [
            ("compact_page_rows", compact),
            ("wide_page_rows", wide),
            ("page_states", states),
            ("page_ages", ages),
        ] {
            eprintln!("COMPONENT|{name}|{len}|{capacity}");
        }
    }
}
"""
DIRECTORY_COMPONENTS = """
#[cfg(test)]
impl Directory {
    pub(crate) fn memory_probe_components(&self) {
        self.rows.memory_probe_components();
        eprintln!("COMPONENT|legacy_runtime_rows|{}", self.runtime.len());
        eprintln!("COMPONENT|block_clocks|{}", self.clocks.as_ref().map_or(0, Vec::capacity));
        eprintln!("COMPONENT|inline_ages|{}", self.inline_ages.as_ref().map_or(0, Vec::capacity));
        let (len, capacity, width) = match &self.revisions {
            CatalogRevisions::Off => (0, 0, 0),
            CatalogRevisions::Compact(values) => (values.len(), values.capacity(), 4),
            CatalogRevisions::Wide(values) => (values.len(), values.capacity(), 8),
        };
        eprintln!("COMPONENT|block_revisions|{len}|{capacity}|{width}");
    }
}
"""

MODULES = {
    "meta/block_key.rs": {"types": ["BlockKey", "Arc<str>"]},
    "index/access/mod.rs": {
        "types": [
            "LegacyPolicy", "Entry", "IndexedUnits", "Option<PolicyState>",
            "Option<AccessHandle>", "RwLock<UnitSlot>",
        ],
        "fields": {
            "DirectoryEntry": "resident legacy",
            "IndexedBlock": "meta units charged_bytes charged_pages",
            "ResidentMeta": "id len page_size page_count",
            "UnitSlot": "allocated access",
            "PageUnit": "allocated access",
        },
    },
    "index/access/directory.rs": {
        "types": ["Directory", "CatalogRevisions", "AtomicU64", "u32"],
        "components": DIRECTORY_COMPONENTS,
    },
    "index/access/pages.rs": {
        "types": ["PageReadGuard", "PageWork", "DirtyGroup", "CheckpointShard"],
        "fields": {"PageEntry": "unit state", "PageRows": "rows ages"},
    },
    "index/access/rows.rs": {
        "types": [
            "BlockRow", "Option<BlockRow>", "BlockRows", "Geometry", "Pages",
            "InlinePage", "CompactPage", "PageRows", "SharedPages", "ChunkedPages",
        ],
        "components": ROW_COMPONENTS,
    },
    "index/eviction/mod.rs": {"types": ["Inner"]},
    "meta/packed/catalog.rs": {
        "types": ["AccessHandle", "Access"],
        "fields": {"PolicyState": "independent bytes revision pins"},
    },
    "meta/unit.rs": {
        "types": ["SharedUnit"],
        "fields": {"LegacyBlockActivity": "pins revision access"},
    },
    "meta/page_state.rs": {"types": ["PageWord", "PageAge"]},
    "store/paged_store/lifecycle/mod.rs": {"types": ["PageMutationGate", "talon_core::BlockId", "talon_core::ObjectId"]},
    "fs/fd_cache.rs": {"types": ["CachedFd", "Shard", "(PathBuf, CachedFd)", "OwnedFd"]},
    "runtime/mod.rs": {
        "types": [
            "CachedVersion", "(ObjectId, CachedVersion)", "crate::WholeBlockStore",
            "crate::PagedBlockStore",
        ],
    },
}


def rust_module(source):
    parts = pathlib.PurePosixPath(source).with_suffix("").parts
    return "::".join(parts[:-1] if parts[-1] == "mod" else parts)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=pathlib.Path, default=OUTPUT)
    output = parser.parse_args().output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    originals = {}
    installed = {}
    module_names = {rust_module(name): name for name in MODULES}
    layout_calls = {"": []}
    for module in module_names:
        parent, _, child = module.rpartition("::")
        # Call private submodules from their parent when it has a layout probe.
        if parent in module_names:
            layout_calls.setdefault(parent, []).append(f"    {child}::memory_probe_layouts();")
        else:
            layout_calls[""].append(f"    crate::{module}::memory_probe_layouts();")
    try:
        for module, name in module_names.items():
            probe = MODULES[name]
            path = SOURCE / name
            original = path.read_text()
            if "fn memory_probe_layouts" in original:
                raise SystemExit(f"probe already installed: {path}")
            lines = ["\n#[cfg(test)]", "pub(crate) fn memory_probe_layouts() {"]
            fields_by_type = probe.get("fields", {})
            for ty in [*probe["types"], *fields_by_type]:
                lines.append(f'    eprintln!("LAYOUT|{name}|{ty}|{{}}|{{}}", std::mem::size_of::<{ty}>(), std::mem::align_of::<{ty}>());')
            for ty, fields in fields_by_type.items():
                for field in fields.split():
                    lines.append(f'    eprintln!("FIELD|{ty}|{field}|{{}}", std::mem::offset_of!({ty}, {field}));')
            lines.extend(layout_calls.get(module, []))
            lines.append("}\n")
            originals[path] = original
            installed[path] = original + "\n".join(lines) + probe.get("components", "")
            path.write_text(installed[path])
        path = SOURCE / TEST_SOURCE
        originals[path] = path.read_text()
        installed[path] = originals[path] + "\n".join([
            "", "#[cfg(test)]", "mod memory_probe {",
            '    include!(concat!(env!("CARGO_MANIFEST_DIR"), "/../../scripts/store_memory_probe.rs"));',
            "    fn report_layouts() {",
            *("    " + call for call in layout_calls[""]),
            "    }", "}", "",
        ])
        path.write_text(installed[path])
        command = [
            "cargo", "test", "--locked", "-p", "talon-worker", "--lib",
            f"{rust_module(TEST_SOURCE)}::memory_probe::store_memory_breakdown", "--",
            "--ignored", "--exact", "--nocapture", "--test-threads=1",
        ]
        with (output / "probe.log").open("w") as log:
            result = subprocess.run(command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
        print(output / "probe.log", flush=True)
        if result.returncode == 0:
            lines = (output / "probe.log").read_text().splitlines()
            rows = [
                line.split("|")[1:]
                for line in lines
                if line.startswith("TOTAL|")
            ]
            if not rows:
                raise SystemExit("memory probe produced no TOTAL records")
            keys = [
                line.split("|")[1:]
                for line in lines
                if line.startswith("KEY|")
            ]
            (output / "keys.tsv").write_text(
                "scenario\tblocks\ttext_bytes\trequested_bytes\tusable_bytes\n"
                + "".join("\t".join(row) + "\n" for row in keys)
            )
            (output / "totals.tsv").write_text(
                "scenario\tblocks\tpages_per_block\trequested_bytes\tusable_bytes\trequested_per_block\tusable_per_block\n"
                + "".join("\t".join(row) + "\n" for row in rows)
            )
        raise SystemExit(result.returncode)
    finally:
        for path, original in originals.items():
            if path.read_text() == installed[path]:
                path.write_text(original)
            else:
                backup = output / (path.name + ".before-probe")
                backup.write_text(original)
                print(f"Concurrent edit retained at {path}; original saved to {backup}")


if __name__ == "__main__":
    main()
