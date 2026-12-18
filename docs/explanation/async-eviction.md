# Background maintenance and cache eviction

The Worker uses one scheduler for TTI GC, access checkpoints, orphan-file cleanup,
stale GC, and cache watermark eviction. This extends `DESIGN.md`,
section 3 (Worker storage): maintenance shares resource budgets while foreground
capacity enforcement remains
available when a cache fill reaches capacity. Network fetches and uploads are
outside this scheduler.

## Shared scheduling and resource budgets

See the [configuration reference](../reference/configuration.md#background_task_concurrency)
for Worker maintenance settings, environment names, and defaults.
Task and I/O concurrency and batch sizes must be positive. A zero rate
disables that rate limit. MB means 1,000,000 bytes.

- **Task concurrency** bounds active invocations across all registrations. Each task
  has at most one invocation. Ready tasks are admitted in round-robin order; there
  is no queue of missed timer events. Scans with pending work become eligible again
  immediately after a slice; completed rounds wait their configured interval.
  The first invocation is eligible at
  startup. Resource contention can delay admission.
- **I/O concurrency** is shared by checkpoint writes, page/whole-block eviction,
  and orphan cleanup. A slot stays owned until disk and metadata changes finish,
  including when a caller is cancelled. Existing page-GC concurrency remains an
  additional limit for page deletion and cleanup.
  All rate waits use asynchronous timers, including directory cleanup and each
  checkpoint write chunk; pacing never occupies a blocking-pool thread. Cleanup
  and checkpoint filesystem operations use asynchronous APIs, while snapshot
  encoding and synchronous temporary-file operations run in short blocking jobs.
  Owned mutations retain I/O permits until their disk and metadata work finishes.
  Orphan deletion credits are acquired before directory locking and revalidation.
- **TTI GC (`tti_gc`)** completes a logical scan and all selected deletion attempts,
  then waits `page_gc_interval_minutes`. Each scheduler slice
  examines at most 4096 entries and retains at most 64 candidates, then releases
  its task slot and immediately resumes pending work. The full pass is independent
  of configured batch limits. Pages added behind the cursor may wait for the next pass.
  This task also retries failed capacity/superseded page deletions and cleans up
  empty page directories, so it continues running when TTI is disabled. With TTI
  disabled, it visits only retry/cleanup indexes, not all resident pages. The
  scheduler task label is now `tti_gc` (previously `page_gc`); update queries
  filtering the background-task metrics by that label. Existing `page_gc_*`
  configuration names and shared page-reclamation metrics remain unchanged.
- **File cleanup** begins with a background pass at startup while the Worker can
  serve requests. It completes a full disk traversal in resumable slices, then
  waits `file_cleanup_interval_hours`, independently of TTI GC. Directory iteration
  streams entries without collecting a global file list; deletion concurrency,
  pacing, and directory/shard gates remain in effect. Failed removals are retried
  on the next pass. Existing deployments that used `page_gc_interval_ms` to tune
  cleanup must set the new option explicitly.
- **Batch sizes** cap scanned entries and deletion candidates for watermark
  eviction and stale GC. The legacy `page_gc_scan_batch_size` and
  `page_gc_delete_batch_size` settings also apply to both tasks; the
  smaller limit wins. Neither TTI GC nor file cleanup truncates a logical pass
  at these limits. Ownership cleanup does not use these configuration limits. Checkpoints retain their atomic one-shard transaction, bounded by the
  existing 64 MiB format limit.
- **Disk throughput** meters application data bytes before each checkpoint write
  chunk (at most 64 KiB), using one shared rate clock with no idle burst credit.
  This is local disk read/write budgeting, not network bandwidth or measured
  physical device traffic. Current maintenance reads directory metadata and writes
  checkpoints; filesystem metadata, fsync, page-cache writeback, and write
  amplification cannot be expressed as application-byte traffic.
- **Deletion rate** meters maintenance work items, independently of byte traffic.
  One item is a page or whole-block eviction including its associated metadata
  cleanup, an empty-block cleanup attempt, or one orphan file/directory removal.
  Failed and stale attempts also consume credit. It is not an exact syscall or
  device-IOPS limit. Deleting a 1 GiB cache block does not charge 1 GiB to the disk
  byte budget.

  Large blocks acquire deletion credits in short reservations so other tasks
  can interleave small deletions. Orphan cleanup waits for credits outside the
  directory stripe lock, then revalidates the directory before unlinking; rate
  waits do not block foreground fills in unrelated blocks on that stripe.

Limits apply to scheduled maintenance. Startup recovery and foreground
request/capacity work are outside these shared budgets.
Fair admission does not preempt a running invocation; a slow filesystem operation or
low rate can delay other tasks, especially with task concurrency set to one.

The scheduler stops admitting work on shutdown, finishes admitted invocations, drains
owned mutations, then gives advisory access deltas a shared one-second window.
Paged deltas share 16 MiB across namespaces and scopes and try to acquire I/O
slots without waiting. A shard that starts within the window can finish after
it. Maintenance and access flushes share the process's 20-second drain deadline
with request and control handling. If that deadline expires, the process exits
while retaining the cache-directory lock until termination. Restart uses the
last valid snapshot and replays the durable tail.
Dropping the scheduler handle also stops admission and lets active batches finish.

Metrics `talon_worker_background_task_active`,
`talon_worker_background_task_completed_total`,
`talon_worker_background_task_panics_total`, and
`talon_worker_background_task_seconds` use a `task` label. Invocation duration includes
resource waits within each scheduler slice. Complete TTI scan metrics aggregate
all slices and publish only when the round completes. A panicking registration is
logged and retried after its interval; other registrations continue. Existing
GC/checkpoint error and progress metrics remain available.

## Cache watermarks

Watermark eviction is enabled by default. To customize the watermarks:

```toml
async_eviction_enabled = true
async_eviction_high_watermark = 0.85
async_eviction_low_watermark = 0.75
async_eviction_check_interval_minutes = 1
```

```sh
TALON_WORKER_ASYNC_EVICTION_ENABLED=true
TALON_WORKER_ASYNC_EVICTION_HIGH_WATERMARK=0.85
TALON_WORKER_ASYNC_EVICTION_LOW_WATERMARK=0.75
TALON_WORKER_ASYNC_EVICTION_CHECK_INTERVAL_MINUTES=1
```

Set `async_eviction_enabled = false` or
`TALON_WORKER_ASYNC_EVICTION_ENABLED=false` to disable background eviction.
While an active cycle makes progress, its next slice runs immediately. A cycle
blocked by recent accesses, pins or errors retries after one second. Independent
victims are unlinked with bounded concurrency and the shared deletion budget.
Watermarks must satisfy `0 < low < high < 1`; the interval must be positive.
See the generated [configuration reference](../reference/configuration.md#async_eviction_enabled).

Occupancy is the sum of L2 cache file lengths across namespaces divided by
`capacity_bytes`. It includes Direct I/O padding, small-store metadata and
packed segments, including staged copies and segments retained by readers.
Reserve disk headroom for filesystem block rounding, post-EOF preallocation,
directories, file catalog overhead, temporary files outside this budget and
other applications. A zero capacity disables watermark eviction.

Reaching the high watermark starts a reclamation cycle. Each invocation performs
one bounded Second-Chance scan/deletion batch. If pins, recent accesses, ongoing
fills, errors, or batch limits prevent reaching the low watermark, the cycle stays
active across subsequent invocations, even below the high watermark. Reaching or
falling below the low watermark ends it. Start thresholds round up and stop
thresholds round down; deleting one unit can cross below the low watermark.

The first batch handles occupancy recovered from disk, independently of requests,
page TTI, and coordinator registration. Candidate revalidation and reader
protection apply before deletion. Failed deletion keeps cache accounting; successful
L2 eviction also invalidates inclusive L1 copies. Existing capacity-eviction
metrics include watermark deletions.

Background headroom does not reserve space for concurrent fills or handle every
filesystem `ENOSPC` condition. Foreground capacity enforcement remains the fallback
when new cache admissions exceed `capacity_bytes`.

Maintenance durations use integer minutes or hours. For renamed configuration keys,
unit conversion, and environment-variable migration, see [Page TTI](page-tti.md#使用方式).

## Stale GC: deleted backend objects

`stale_gc_enabled = true` (the default) enables the backend-deletion policy in
`stale_gc`. The first round is eligible at startup; after a complete round finishes,
it waits **one hour** before starting another. Membership events do not reset
this backend deadline. Rounds never overlap.
Set `TALON_WORKER_STALE_GC_ENABLED=false` to disable backend-deletion checks.

[Ownership cleanup](ownership-gc.md) runs as a separate `ownership_gc` task and
is enabled by default. Set `ownership_gc_enabled = false` to disable it. Logical
membership changes trigger scans of the pre-event ordinary block prefix and
captured packed segments. Later ordinary admissions are eligible at an hourly
supplement or a new event. Packed scans can find later rows within captured
segments, subject to the segment cutoff. Hourly checks skip the resident scan
when no admissions occurred.
Ownership uses the snapshot published by the Worker control plane and never issues
backend HEADs. The tasks share deletion budgets and guarded deletion paths for
ordinary blocks and packed entries. Their scans and schedules are independent.

Entries idle for **more than 24 hours** are eligible. Ordinary whole and paged
blocks use a process-local block timestamp shared by the pages of each block.
Packed whole objects and exact ranges use their own Small Store recency rows,
including when TTI is disabled. Each round walks a fixed admission-ordered prefix
of the ordinary block index and a bounded extent of the compact catalog, using
independent cursors. A batch spends at most 4096 scan steps and retains at most
256 candidates, subject to the configured scan and deletion limits. Each ordinary
block or packed row costs one step. Passing a compact segment without visiting
any rows also costs one step. The packed cursor follows logical segment positions.
It sees the readable source until the replacement locators are published.

Each scheduler slice issues at most one concurrent wave of HEAD requests,
bounded by the configured concurrency, 32 distinct objects, and one second of
HEAD rate credits. Each request has a five-second backend timeout. Unprocessed
candidates carry over to the next slice, which immediately becomes eligible.
When both stores have work, successive waves alternate between them even when
the previous wave left candidates queued.
The scheduler slot is released between slices; task metrics count slices.
The existing disk concurrency and deletion rate budgets apply to unlinks, not
HEAD traffic. A whole-block removal charges deletion work for all resident pages,
even though they are removed together as a directory.

A successful HEAD suppresses further GC verification for 24 hours across every
cached offset and version of the same `(backend, bucket, key)` in the namespace.
One table covers ordinary and packed entries and retains only positive results.
Discovery checks the cooled object identity before materializing a candidate
or acquiring a packed ticket. Pending candidates recheck the same table.
Cooldowns survive local eviction and expire 24 hours after the HEAD completes,
including during an ongoing sweep. The sweep keeps its original idle cutoff.
Positive HEADs leave recency unchanged. A changed version still counts as an
existing object. Only an explicit backend `NotFound` permits local reclamation.
Permission errors, transport failures, and timeouts retain the cache. Negative
results and errors are shared only within the current batch.
The task never deletes origin data.

Before unlinking, the worker rechecks block admission identity, reader pins, and
block activity under the mutation gate. For paged blocks, it claims every resident
page before deleting anything: if any page has an active reader, the entire block
is deferred and all partial claims are released. Reads or page fills invalidate
old block candidates. Successful reclamation removes the whole block file or the
entire pages directory, then removes all of the block's L1 entries, page lifecycle
state, index entries, and resident-byte accounting together. For a packed entry
the worker revalidates the locator ticket, read activity and pins before appending
a tombstone. It charges one deletion unit. A packed exact range and its ordinary
whole or paged siblings can be collected independently.

An unlink failure retains accounting and reopens page handles; stale GC requires
a fresh HEAD on retry. Directory removal can fail after partially removing files;
accounting remains conservative until normal miss recovery or a later GC succeeds.
TTI GC does not independently replay the stale NotFound. Paged reclamation still
counts the number of reclaimed pages under reason `backend_deleted` in the
existing GC metrics; scheduler metrics expose task `stale_gc` for both forms.

Restart clears successful HEAD checks and starts a fresh idle window for
ordinary blocks. Small Store restores available access checkpoints and starts a
fresh idle window for entries without a valid saved age. Hot entries stay cached.
Deletion discovery depends on idle age, positive-check cooldown and scan progress.

## Stale-object checks

Stale GC preserves the hourly delay between completed rounds, idle age over 24
hours and positive HEAD cooldown of 24 hours. Warm scans immediately continue
without per-batch sleeps. Backend HEAD traffic has an independent paced budget:
`stale_gc_head_max_per_sec` (default 32, zero unlimited) and
`stale_gc_head_concurrency` (default 4). Each HEAD has its own five-second timeout;
local deletion waits do not consume that timeout. Only NotFound authorizes
removal, and pins/activity are revalidated before unlink. Large-block deletion
credits accumulate across scheduler slices without holding I/O permits.

## Ownership scan progress

Membership sweeps keep their admission boundary and cursor across scheduler
slices. A slice examines at most 64 blocks, yielding after ten milliseconds of
work or a bounded deletion-credit payment. Protected blocks enter a retry set;
one-second retries revisit only those admissions, not every resident block.
Hourly supplements seek directly into a separate latest-admission index, so one
new fill does not traverse older unchanged blocks. Refills move the block to its
new admission position. Small Store supplements visit segment headers and scan
the rows of segments with newer admissions. Membership changes discard old
progress and use the new event boundary. Unlinks validate the current membership
and activity.

## Clean access checkpoints

Each shard tracks dirty block summaries, including access-only updates and
structural changes. A clean shard returns before snapshot allocation. The first
dirty timestamp update per page/checkpoint registers its block; subsequent reads
only update page atomics. Snapshot preparation consumes summaries before sampling,
restoring them on failure, and preserves concurrent changes for the next pass.
Dirty metrics traverse these summaries instead of rescanning every resident page.
An initialized shard normally appends sparse `TLNPAL03` deltas for dirty pages,
block replacements, and deletions. Rebuild and compaction publish a full compact
`TLNSHR04` snapshot and reset the delta log.
