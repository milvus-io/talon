# File cache catalog

Each namespace/credential scope persists paged and whole-block residency in its
own catalog, matching its `BlockIndex` lifetime and identity boundary.
The `.paged-catalog` name is reserved and cannot be used as a namespace.
The catalog is a business adapter over the common `talon-journal` engine; see
[the shared cache journal contract](cache-journal.md) for service ownership,
framing, durability and checkpoint publication.
Workers do not write one `block.meta` per block. Normal paged recovery reads a snapshot
and the subsequent journal, without listing block/page directories or statting
every page. Whole-block recovery uses the same snapshot and journal without
enumerating block files or reading per-block sidecars. Access-time checkpoints
remain separate.

The catalog assigns each whole or paged block a disk ID containing its shard
and the sequence of its first durable write intent. Sibling pages share that
ID, and replay and checkpoints preserve it.

Hash-addressed file catalogs, paged directories without a registered catalog
and former root-level catalogs are incompatible. The existing
`reset_incompatible_cache` setting controls whether startup rejects the cache
or resets the cache root while preserving Worker identity. The previous Worker
format also rejects Disk ID catalogs on rollback. Standalone paged stores
continue to use the sidecar layout.

Whole blocks live at `<scope>/whole/<shard>/disk-<id>.blk`. Their catalog store
has `page_size = 0`. Each block records its logical length and the length
written to disk, including Direct I/O padding. `PutWhole` and `DeleteBlock`
use durable Begin/Complete records. A pending write or delete discards the block
on restart; cleanup also removes `disk-<id>.blk.catalog.<transaction>` by exact
path before recording Resolve. Refill can then safely reuse the identity.
Writes and deletes keep ownership through completion when a requester cancels.

Whole stores always require a catalog, including standalone stores. First
registration rejects legacy hash-shard directories and unregistered `whole/`
data. It neither imports nor deletes old data. Registered stores do not enumerate
the scope or data directories during recovery. A scope with a Disk ID catalog
and no whole data can register an empty whole store on first startup.

## Layout and ownership

```text
<cache-root>/
  .worker.lock
  <namespace>/shared/.paged-catalog/
    CURRENT
    <snapshot files selected by CURRENT>
    <log files selected by CURRENT>
  <namespace>/shared/whole/
    ab/
      disk-<id>.blk
      disk-<id>.blk.catalog.<transaction>   # only while a put is incomplete
  <namespace>/shared/paged/
    ab/
      access.shard
      access.log
      disk-<disk-id>.pages/
        0.page
        1.page
        <page>.page.catalog.<transaction>   # only while a put is incomplete
```

Credential scopes use `<namespace>/scopes/<scope>/` with the same layout.
Each catalog records only its local `whole` and `paged` stores; nested and
cross-scope store paths are rejected. Equal BlockIds in different
namespaces/scopes remain isolated. BlockId includes the source version.

`NamespaceRuntimes` creates one `JournalService` for the cache root. Each
namespace/scope's catalog and small store open independent typed streams on
that same service. The service owns the dedicated runtime/ring and the root
lease; neither adapter starts another journal thread. Stream state, checkpoints,
LSNs and failure status remain independent across scopes. Whole and paged stores
within one scope share a catalog and its failure state. Small objects are not
entered into that catalog. Shutdown stops new catalog checkpoints and drains
accepted mutations. Restart replays the durable catalog tail for each scope.

The shared engine bounds queued and in-flight requests by both count and encoded
bytes, reserving admission before encoding. Catalog business admission separately
bounds 1,024 transactions across all scopes, spanning Begin, data I/O and Complete.
All catalog log records request `Ack::Durable`; success follows the covering fsync. Ordered queries
also cross a durable barrier before reading the state machine. Native io_uring
is preferred, with explicit independent-thread legacy compatibility where
required by the host. Native validation sets `require_native`.

Existing page/block mutation gates still protect data and index updates. The
writer only orders journal records; it does not replace those gates. Disjoint
warm-fill pages may proceed concurrently. Overlapping pending operations for
the same page, or a block deletion overlapping any page operation, are rejected.

## Publication protocol

Each Begin record's LSN is its transaction ID and gives its staging file a unique
name. The runtime owns the entire mutation even if the requesting client leaves.

Page put:

1. Persist Begin with block identity, logical length and page index.
2. Create the shard/block directories durably. Write the named staging file,
   retain the written length including padding, and fsync it.
3. Rename to the final page path and fsync its directory.
4. Persist Complete with transaction ID and written file length.
5. Publish the in-memory bitmap, capacity, eviction and lifecycle entries.

Page deletion persists Begin, unlinks and synchronizes the directory, then
persists Complete before releasing its capacity accounting. Block deletion
uses the page list from catalog memory and a nonrecursive directory removal;
it never discovers page names by listing the directory. Unexpected files cause
an error rather than recursive removal.

Prepare/Commit names here correspond to the encoded `Begin`/`Complete` records.
Store registration records page geometry. The first completed put creates the
block record; removal of the last page retires that record. Snapshot block
records contain block identity, Disk ID, logical length and page file lengths.
A binary header records store geometry and counts logical rows and pending
intents. Recovery uses the row count to reserve the lookup table, with the
initial reservation capped at 1,048,576 rows before the counts are verified.
Subsequent reservations grow with the restored rows. Row frames batch up to
1,024 chunks with a batch-local dictionary of backends, buckets and object
directory prefixes. A batch decodes independently and normally expands to at
most 128 KiB. A large key may occupy its own frame up to the journal limit.
Each block spans one or more chunks of at most 1,024 pages. Continuations must
match the preceding identity, Disk ID and length and advance beyond the last
page. Recovery rejects invalid lengths, prefix indices, row order and counts
before journal replay begins.

If a data mutation or journal operation fails, further catalog mutations fail
until restart. This conservative boundary prevents reuse of a path with an
unresolved operation. Committed blocks unaffected by the failure remain readable.
Writes that need cache admission return the error. The cache-root lease outlives
accepted work.

## Recovery and checkpointing

The shared engine's `CURRENT` explicitly selects the authoritative snapshot and
all logs required for recovery. Their discovery never lists the catalog or data
directories. Common framing protects version, lengths, LSN/ordinal and payload;
the adapter owns the catalog payload schema. The binary WAL uses fixed-size
integers and length-prefixed UTF-8 identity fields. Admission obtains its exact
payload size from string lengths and record fields before encoding. Complete
checksum, schema, geometry or LSN failures stop recovery. Only an incomplete
physical final-log tail can be truncated. Snapshot ordinal is separate from the
journal LSN. Pending transaction IDs are explicit fields of snapshot records.

An upgrade reads the previous Disk ID JSON snapshot and WAL in place. New WAL
records are binary, so replay can encounter both encodings in one log. The
first successful checkpoint publishes the binary snapshot and retains the
required WAL tail under the same publication protocol. Payload paths and Disk
IDs survive the upgrade. Incompatible formats older than the Disk ID catalog
still follow the cache reset contract above.

A JSON-only Worker rejects a cache after the first binary record becomes part
of its recovery set, whether in the WAL or the snapshot. With
`reset_incompatible_cache=false`, rollback fails startup and leaves payloads
in place. With the setting enabled, the usual incompatible-cache reset discards
cached payloads and metadata while preserving Worker identity. Use a separate
empty cache root for a rollback that keeps the upgraded cache available.

Paged puts can carry an optional xxh3-64 checksum in the Catalog. The kTLS
origin reader computes it incrementally over each page's logical bytes on the
ring. It receives into the cache write allocation, with up to 128 KiB per read
within each Content-Length body or chunk. Short suffixes use exact reads and
may use kernel-buffered decryption. The checksum is published with the
completed page and stored in the snapshot row. Recovery
discards the checksum along with the page when it reconciles an unfinished
replacement. The payload file and its Disk ID use the existing layout.

Workers that read the earlier binary format can open recovery sets containing
only the earlier record shapes. They reject a checksummed paged put in the WAL
or a checkpointed pending intent, and they reject a snapshot row with a page
checksum. The same incompatible-cache reset behavior applies. Successful
recovery with an earlier binary requires a recovery set without those records.

Recovery loads the snapshot, replays consecutive journal LSNs, then reconciles
unfinished intents before serving traffic:

- An unfinished put discards its exact staging path and final page, including
  an older page if this was a replacement. The page is removed from recovered
  residency; it can subsequently be fetched from origin again.
- An unfinished delete retries the recorded page paths. Capacity is not made
  available until this cleanup succeeds.
- Each cleaned intent receives a durable Resolve record before the path can be
  reused. Failure stops startup, so stale intents cannot later delete newly
  admitted pages.

Recovery also tolerates interruption during this cleanup: the previous catalog
still contains the intents, and the filesystem operations are idempotent. It
does not require a separate persistent page generation because all old intents
are resolved before new mutations are admitted, and concurrent mutations obey
the same-key gates. Transaction IDs are never reused after a checkpoint.

Periodic catalog checkpoints start after residency and advisory age recovery.
The shared engine checkpoints after its configured log-byte threshold. Before
acknowledging writes into a new log,
it publishes a recovery set containing the old snapshot, old log and new log.
At that boundary the adapter copies the store descriptors and pending intents,
takes a reference to each 256-slot slab, and eagerly collects the Whole overlap
table into a separate snapshot slab. Subsequent writes copy a shared slab when
they change one of its rows. Page updates copy a shared flat array on mutation.
For a chunked row they copy the shared chunk tree and the touched shared chunk,
retaining references to untouched chunks. A CPU thread incrementally encodes
snapshot records through a bounded channel while the ring continues other work.
The engine publishes the new snapshot and tail set only after synchronization,
then deletes the exact obsolete paths recorded for cleanup. No business adapter
implements a second checkpoint protocol.

Recovery overlaps buffered frame reads with parallel checksum and payload
decoding while applying decoded records in file order. The journal recovery
budget defaults to available parallelism capped at four and can be overridden
in journal options. Encoded replay bytes and pending batches are bounded.

After replay and intent reconciliation, the runtime index attaches to the same
directory used by the writer. Attachment restores Whole shadows whose Paged
rows were deleted, then initializes visible residency, CLOCK membership and
page age storage in one pass over the recovered rows. It updates capacity
totals in one operation and builds a per-shard Disk ID to slot lookup for
advisory access replay. Each shard keeps a checksummed `access.shard` and a
matching-generation `access.log`. After validation and replay, recovered ages
are applied only to pages still resident under the same Disk ID. Legacy or
corrupt access checkpoints leave ages unknown and trigger a rebuild.
Ordinary read hits do not write residency log records. See
[page TTI](page-tti.md) for the access checkpoint lifecycle.

Catalog deletion and recovery clean up the `disk-*.pages` directories.
Background file cleanup still handles legacy empty directories and old temporary
files. External edits or corruption may require a fresh read from the origin.
Recovery reuses the catalog's existing byte counts without statting data files.
Entries written by older Workers retain their filesystem allocation counts until
replaced or evicted. New writes store file lengths in the same field. Reserve
headroom for catalog and filesystem overhead. ENOSPC does not turn a failed mutation into success.

## Validation

The shared crate is introduced once in the small-store stack, and both adapters
use that implementation. The integrated Worker and its full-object startup
measurements are described in
[combined startup validation](cache-journal.md#combined-startup-validation).

The following results describe the earlier, separate catalog-adapter validation.
The frozen r2
archive SHA-256 is
`10d3dad68a752090d22bbefd083987eff947dd306b57f19f72211955996b7c0f`;
all eight crate source files matched its validation manifest. The later shared
r3 added the synchronous-bridge cooperative-budget fix used by the integrated
Worker. These historical r2 results do not substitute for the combined tests.

Adapter regressions cover exact residency/allocation replay without access to the
data tree, concurrent namespace writes, checkpoint plus incremental replay,
pending puts/deletes, replacement after recovery, frozen snapshot consistency,
explicit pending IDs, and isolation from another stream's failure. Namespace
tests cover restart, capacity/ownership eviction and rejection of legacy caches.
The shared crate owns framing, torn-tail, fsync acknowledgement, cancellation,
checkpoint crash-boundary and root-lease tests.

The frozen shared-engine r2 integration passed 525 Worker library tests and 21 main
program tests in a container requiring native io_uring; four manual tests were
ignored. The common crate passed its 15 tests in the same container, and
Worker library/main Clippy passed with warnings denied. Two focused core tests
covered the new namespace reservation. These are local tests,
not a claim that the paged and small-store feature branches were merged and run
as one Worker binary.

The successful Worker checks targeted the library and server binary. A separate
`cargo check --all-targets` stopped at the existing routing integration test's
`env!("CARGO_BIN_EXE_talon-worker")`, which that command did not provide; the
routing integration suite was not executed in this validation.

The release `store::catalog::benchmark::restart_replay_and_index` benchmark exercises
service startup, shared replay, the real paged state machine and index building.
Each mode runs in three fresh processes against a warm 100,000-block snapshot
with 32 pages per block. The first r1 measurement is retained in
`bench/results/catalog-validation/shared-restart-100k.log`:

| CPU budget | Median replay plus index |
| --- | --- |
| 1 | 1.040 s |
| 4 | 0.568 s |
| 8 | 0.758 s |
| 16 | 1.149 s |

After both worktrees' builds finished, the frozen r2 was measured with 500,000
blocks and the same three-process method. All twelve runs restored exactly
500,000 blocks and 16,000,000 pages. Results are retained in
`bench/results/catalog-validation/shared-r2-restart-500k.log` and its summary JSON.

| CPU budget | Median replay plus index | Mean CPU cores, median run metric |
| --- | --- | --- |
| 1 | 4.716 s | 1.00 |
| 4 | 2.052 s | 2.70 |
| 8 | 1.708 s | 3.90 |
| 16 | 1.887 s | 5.38 |

The default four-CPU budget was about 2.30 times faster than serial for this
larger sample. Eight was faster still here, while four was better in the earlier
small sample; the default remains conservative and can be overridden explicitly.

The shared host was not isolated. Four was a conservative default on these
measurements; more threads are not assumed to improve latency. These are
metadata-path diagnostics, not cold-disk or end-to-end Worker startup claims.
The earlier private-engine benchmark is retained separately under
`bench/results/catalog-validation/parallel-recovery-500k.log`; its format and
measured scope differ, so it is not a direct shared-engine performance baseline.
