# Device Registration Service with Runtime WAL Disk Migration

This directory contains a complete, tested implementation of the device
registration service described by the task, built on the RocksDB source tree
at the repository root (`/workspace`, RocksDB 11.17).

The service persists device state in the `device_state` column family and state
events in the `state_events` column family. One confirmed registration is a
single synced `WriteBatch` that writes both column families, so the batch is the
atomic confirmation unit. On top of that, the module adds a runtime WAL disk
switch with a durable, queryable confirmation boundary and fail-closed recovery
semantics.

## Files

| File | Role |
|------|------|
| `device_registration_service.h/.cc` | `DeviceRegistrationService`: the two-CF registration API, atomic cross-CF batches, point/range reads, snapshots, flush-progress listener, migration orchestration, the batch-id historical view store (`HistoryView` + internal `BatchHistoryStore`), and the named-subscription pass-through API |
| `subscription_store.h/.cc` | `SubscriptionStore`: durable named receiver subscriptions -- materialized full-database initial copies at one commit point, a gap-free per-subscription delivery journal, independent durable acknowledgment positions, bounded retention/GC, and torn-tail-safe recovery |
| `wal_disk_router.h/.cc` | `WalDiskRouterFileSystem`: a `rocksdb::FileSystem` decorator that routes one logical WAL directory to two physical directories (old/new disk), merges listings for recovery, and supports a new-disk-only retired view |
| `wal_migration.h/.cc` | `WalDiskMigrationManager` + `WalMigrationStore`: the migration state machine (`no_migration -> switching -> switched -> retired`), the checksummed durable boundary record (`meta/wal_migration.boundary`, atomic rename + fsync), recovery gate, and the queryable `ConfirmationBoundary` |
| `device_registration_test.cc` | gtest suite covering the WAL migration acceptance scenarios, including concurrency, long snapshots, compaction, disk-fault injection, physical disk removal, and torn WAL tails |
| `device_history_test.cc` | gtest suite for batch-id historical views: as-of reads/overwrite semantics, the 32-batch window and error paths, in-process pinning, restart, torn tail, WAL retirement + old-disk removal, parallel writers during compaction, go-live baseline, and the 64 MiB storage-budget benchmark |
| `subscription_test.cc` | gtest suite for named subscriptions: create/read/confirm the initial copy, same-name resume (also across restart), commit-order paging with the device state and paired event always on one page, idempotent acks and re-readable pages, independent positions, torn-tail recovery, backlog retention, late subscribers after GC, and the 6,000-registration / 32 MiB backlog-and-cleanup benchmark |
| `Makefile` | Builds the three test binaries against `/workspace/librocksdb.a` and the bundled gtest 1.8.1 (`make`, `make test`, `make test-history`, `make test-subscription`) |
| `run_acceptance.sh` | Builds and runs all three suites |

## Layout

```
<root>/
  db/          RocksDB primary directory: SST files, MANIFEST, CURRENT, LOCK
               (the "original LSM data" disk that never moves)
  meta/
    wal_migration.boundary   Durable migration state + confirmation boundary
  wal/         Logical WAL directory passed as Options::wal_dir. It has no
               physical content of its own; WalDiskRouterFileSystem maps every
               WAL path under it to the physical disk that owns the file number.
  wal-old/     Physical directory on the old WAL disk
  wal-new/     Physical directory on the new WAL disk
```

WAL file numbers are globally monotonic in RocksDB (`%06llu.log`). The router
keeps a `log number -> disk` route table, learned from file creation calls and
rebuilt by scanning the physical directories on open. During migration the
logical directory listing is the union of both physical directories, so
RocksDB recovery replays old and new WALs in number order through the normal
engine recovery path (CRC checks, batch atomicity, torn-tail handling).

## Protocol and the confirmation boundary

1. **First open** writes an initial `kNoMigration` boundary record. The
   boundary is always queryable via
   `DeviceRegistrationService::GetConfirmationBoundary()` (and
   `WalDiskMigrationManager::GetBoundary()`), and the same record is re-read
   after restart.
2. **`SwitchWalToNewDisk(new_dir, &boundary)`** (runtime, no write pause):
   - persists a `kSwitching` record (durable, fsynced) naming both disks and
     the switch request sequence;
   - flips the router's active disk to `new` so every *new* WAL file is
     created on the new disk;
   - forces a flush of all column families with `wait=true`, which runs
     RocksDB's synchronous memtable/WAL switch and creates the next WAL through
     the router on the new disk; concurrent registrations keep succeeding
     through RocksDB's write queue;
   - persists `kSwitched` with the old/new WAL numbers and the cutover
     sequence. The returned `ConfirmationBoundary` is the queryable switch
     boundary.
3. **Writes continue on the new disk** while the old disk is still required.
   The service tracks the largest confirmed batch base sequence and a flush
   listener records the largest sequence flushed per column family. Because
   the two CFs flush at different rates under load, retirement checks both
   CFs explicitly (`RetirementBoundaryCovered`); `RetireWhenReady()` waits
   with a bounded deadline while intake keeps running on other threads.
4. **`DeclareOldWalDiskRetired(&boundary)`**:
   - flushes both CFs and waits for their flush completion;
   - verifies both CFs have flushed through the last confirmed batch sequence;
   - persists the `kRetired` declaration with `boundary_sequence` and
     `boundary_batch_id` (atomic file replace + file/directory fsync);
   - switches the router to the new-disk-only view. The declaration is the
     effective, queryable confirmation boundary and is idempotent.

After step 4, removing `wal-old/` and reopening works: recovery sees only the
new WAL directory plus the original LSM in `db/`. All confirmed batches are
either in the flushed SSTs or in the new WAL.

## Failure semantics

- **Old disk unavailable before retirement.** On open with phase
  `kSwitching`/`kSwitched`, the manager scans the old physical WAL directory and
  requires it to be readable. A missing/inaccessible old disk (fault
  filesystem returning I/O errors, `chmod`/permission failure, or the directory
  renamed/removed) makes `DeviceRegistrationService::Open` return a non-OK
  `Status::IOError` whose message names the migration id, phase, old path,
  the underlying error, and the fact that confirmed writes cannot be proven
  complete. The DB is not opened and no partial recovery is attempted. The
  test `MigrationFailClosedTest.OldDiskFaultBeforeRetireReturnsExplicitError`
  injects this at the filesystem layer;
  `OldDiskRemovedBeforeRetireThenRestored` exercises a real directory rename
  and recovery after the disk is restored.
- **Torn partial tail on the new WAL.** RocksDB's default
  `kPointInTimeRecovery` stops replay at a truncated/CRC-bad trailing record;
  the incomplete trailing batch is never applied, while every complete
  confirmed batch before it is replayed atomically across both CFs (one
  `WriteBatch` = one WAL logical record group with one CRC-protected batch
  payload). `RecoveryTornTailTest.PartialNewWalTailPreservesConfirmedAtomicBatches`
  appends a truncated record header/body to the newest new-disk WAL and
  verifies all 20 confirmed registrations in both CFs with matching batch ids
  and that ghost keys from the partial payload exist in neither CF. The test
  then completes retirement, removes the old disk, damages the tail again
  indirectly via the same state, and reopens successfully.
- **Cross-CF atomicity.** Each registration is a single synced
  `WriteBatch` containing one `Put` to `device_state` and one `Put` to
  `state_events`, sharing a service-generated `batch_id` stored in both
  values. Recovery applies the batch as a unit; the suite verifies the
  batch-id sets of the two CFs are identical after every reopen, including
  under randomized-style fault scenarios and the concurrency stress test.

## Concurrency coverage

`ConcurrencyMigrationTest.ParallelWritersSnapshotAndCompaction` runs 6 writer
threads x 30 synced registrations while a scanner thread holds one snapshot and
repeatedly iterates both CFs through it. The device CF uses a 64 KiB write
buffer and the events CF a 512 KiB buffer, with aggressive L0/L1 compaction
thresholds, so flush progress diverges and background compaction is active.
The switch is triggered once 12 writes have completed (writers keep running),
then the suite waits for both CF flush progress and declares retirement,
removes the old disk, reopens, and checks all 180 batches in both CFs.

## Building and running

First build the RocksDB static library from the repository root (one-time,
already done in this workspace):

```bash
make -C /workspace -j"$(nproc)" static_lib AUTO_CLEAN=1 DISABLE_WARNING_AS_ERROR=1
```

Then build and run the acceptance suite:

```bash
cd /workspace/device_registration
./run_acceptance.sh
# or:
make -j"$(nproc)" test GTEST_ARGS='--gtest_filter=*Headline*'
```

The test binary is `build/device_registration_test`. Test roots are created
under the system temp directory as `drwal_<test>_<pid>_<seq>` and removed at
the start of each case.

## Batch-id historical read views

The audit use case: an auditor holds the `batch_id` returned by a successful
synchronous registration and needs the device state and event list exactly as
they were when that batch committed. Ordinary reads only show the newest value
after later overwrites, and a RocksDB snapshot taken earlier does not survive a
service restart. The service therefore maintains a bounded, durable
**batch history** and can open a materialized `HistoryView` by batch id.

### Semantics

- The window is the **most recent 32 complete post-go-live registrations**,
  ordered by database commit order (RocksDB sequence order). The size is
  `kDefaultHistoryWindowBatches` / `DeviceRegistrationService::kHistoryWindowBatches`
  and is configurable via `DeviceRegistrationServiceOptions::history_window_batches`
  (or the `history_window_size` alias).
- `OpenHistoryView(batch_id, &view)` (aliases `OpenHistoricalView`,
  `OpenBatchHistoryView`, `OpenBatchView`) returns a `HistoryView` with the same
  read API as the service: `GetDevice`, `GetEvent`, `ListEvents` (event-id key
  order preserved), `ListDevices`, plus `batch_id()`, `sequence()`,
  `commit_rank()` and `Close()`.
- The view contains the pinned batch and every earlier registration in effect at
  that commit, including data that already existed before the history feature
  went live (captured by the go-live baseline). Later creations and overwrites
  are invisible.
- Unknown ids and ids that have left the window return a non-OK
  `Status::NotFound` whose message names the batch id, the window size and the
  current rank range.
- A returned view is fully materialized in memory at open time and is immutable
  afterwards: it keeps reading the original results until `Close()`/destruction
  even if the window advances, GC rewrites files, or the service is closed.
- `ListHistoryWindowBatches()` returns the currently openable ids in commit
  order; `CompactBatchHistory()` forces a checkpoint/GC pass;
  `BatchHistoryLogicalBytes()` reports the history directory size.
- The feature is on by default. `enable_batch_history=false` makes
  `OpenHistoryView` return `Status::NotSupported` and writes no history files;
  the registration and WAL-migration behavior is unchanged.

### On-disk layout and bounded retention

History files live in `<db_path>/batch_history/` by default (override with
`history_dir`), i.e. inside the original RocksDB database directory -- the disk
that stays mounted through the WAL migration and after the old WAL disk is
retired and removed:

- `journal.log`: append-only CRC-framed records, one per confirmed
  registration, containing its commit rank, RocksDB base sequence, batch id
  and the exact two key/value pairs written by the atomic two-CF batch. A
  frame is written before the batch id is returned. Recovery parses frames in
  order and stops/truncates at the first truncated or CRC-bad tail, so a
  half-written history record never enters the window.
- `baseline.dat`: an atomically replaced, checksummed full materialization of
  both service CFs at a commit-rank boundary. The first baseline is scanned
  through a RocksDB snapshot at feature go-live, which preserves pre-existing
  data. During GC the older journal frames are replayed into the baseline and
  the journal is rewritten to a bounded suffix (two windows); all replacement
  is temp-file + fsync + atomic rename + directory fsync.

The service holds a commit-order mutex across `db_->Write(sync=true)` and the
history frame append, so history ranks are assigned in exactly the same total
order as database commits under parallel writers. GC keeps at most a few
windows of frames plus one baseline; repeatedly overwritten keys therefore do
not accumulate disk.

### Failure and migration behavior

- **Torn WAL tail:** the unfinished trailing registration is never a confirmed
  batch and has no history frame; RocksDB recovery drops the partial WAL
  record and the history recovery is independent. The confirmed window keeps
  its full 32 ids and its boundary is not shifted by the half batch
  (`HistoryCrashTest.TornWalTailPreservesConfirmedWindowViews`).
- **Restart:** baselines and journal are reloaded; the last 32 batches reopen
  by their original ids and replay to the exact as-of state
  (`HistoryRestartTest.WindowViewsSurviveProcessRestart`).
- **WAL retirement:** after `DeclareOldWalDiskRetired`, removing
  `wal-old/` and reopening with only the new WAL directory plus the original
  `db/` directory works because all history files are under `db/batch_history/`;
  window views read byte-identical results before and after the migration
  (`HistoryMigrationTest.WindowViewsSurviveRetirementAndOldDiskRemoval`).
- **Concurrency:** multiple views can open while four writers register and
  background flush/compaction runs; each view sees only complete batches
  (`HistoryConcurrencyTest.ParallelWritersOpenViewsDuringCompaction`).

### Storage budget verification

`HistoryStorageBenchmark.FourWriters_128Devices_16384Batches_64MiBBudget`
runs the mandated scenario with default service configuration: four parallel
writers, 128 devices, 16,384 synchronous registrations, two alternately
overwritten event ids per device, independent 8 KiB pseudorandom attribute and
payload blobs per registration, two views pinned at the first commits and held
to the end, then flush + full compaction of both CFs and history GC. It
asserts the summed logical size of the whole service root (database including
the history subdirectory, WAL directories and meta) is at most 64 MiB and that
both pinned views still return the exact 8 KiB blobs and the 32-batch window is
complete. In the reference environment the measured total is about 7.3 MiB.

Run only the fast history correctness tests (the benchmark takes roughly one
minute):

```bash
make -C /workspace/device_registration test-history-fast
```

## Named receiver subscriptions

Two independent receivers subscribe by name instead of polling the current
key/value state, so an offline receiver that wakes up after an overnight
backlog can collect every registration it missed, including repeated
overwrites of the same device/event that ordinary point reads would have
collapsed into only the final value.

### Protocol

1. **`CreateSubscription(name, &state)`** materializes an initial full-database
   copy -- every `device_state` and `state_events` key/value pair at one
   database commit point (a RocksDB snapshot) -- into a durable, checksummed
   snapshot file. Registration keeps flowing while the copy is built. Creating
   the same name again resumes the original subscription with its original
   commit point and progress, including after the registration process
   restarts; a different name starts an independent subscription at the
   current tip.
2. **`ReadSubscriptionSnapshot(name, &snapshot)`** re-reads the copy by name at
   any time, before or after confirmation. The returned snapshot is fully
   materialized and immutable, so it keeps its original bytes while
   registration continues, files are compacted, or the service restarts. A
   copy is retained until its receiver has applied every registration past
   its commit point.
3. **`ConfirmSubscriptionSnapshot(name)`** is the receiver's explicit
   confirmation of the copy. Only after it succeeds can pages be collected;
   the call is idempotent and durable.
4. **`ReadSubscriptionPage(name, from_seq, max_entries, &page)`** returns one
   page of registrations starting at a 1-based, per-subscription local
   sequence. Entries are delivered in database commit order; each carries the
   registration id, the current device-state record and its paired event
   record (the exact two values of the atomic batch), and their service keys.
   Repeated overwrites are delivered one entry per registration and the two
   parts of a registration always share one entry. Unacknowledged pages can be
   re-read; a page at/behind a fully released prefix returns an empty at-tip
   page rather than an error.
5. **`AckSubscription(name, seq)`** durably records (atomic state-file replace
   + fsync) that `seq` and every earlier local sequence have been received.
   Re-acknowledging the same or a lower sequence succeeds; another
   subscription's position is never affected. Each subscription advances
   independently from its own commit point.

Applying the materialized copy and then the pages in order reproduces the
registration database at the corresponding commit point (verified by the
replay assertions in `subscription_test.cc`).

### On-disk layout, retention and recovery

Subscription files live in `<db_path>/subscriptions/` (override with
`subscription_dir`), i.e. on the original LSM/control disk that stays mounted
across a WAL migration:

- `journal.log`: append-only CRC-framed records, one per confirmed
  registration while at least one subscription exists, in commit order. A
  frame is appended before the registration id is returned, so every id handed
  to a caller has a complete frame; the file is fsynced on close and on every
  GC rewrite. Recovery parses frames in order and stops/truncates at the first
  truncated or CRC-bad tail, so a half-written registration never appears on
  any page (the same durability model as the batch history journal).
- `sub_<hash>.snapshot`: one atomically replaced, checksummed full-database
  copy per subscription, written before any state file references it.
- `sub_<hash>.state`: per-subscription durable state (commit point,
  confirmation flag, acknowledged local sequence).
- `counter.dat`: the durable allocation frontier plus the GC anchor.

Retention is bounded by the slowest receiver: garbage collection only
releases journal frames incorporated by *every* subscription (the smallest
`snapshot boundary + local acks` position) and only removes a snapshot file
once that receiver has reached its local tip. Before the first subscription
ever exists, registrations are neither journaled nor counted (they are
already inside any future subscription's materialized copy), so the feature
costs no disk and no extra fsync when unused (`enable_subscriptions=false`
writes no subscription files at all and the API returns `NotSupported`).

A process crash that leaves a partial registration at the WAL tail is handled
independently by RocksDB recovery (the partial batch is never applied) and by
journal recovery (the partial frame is truncated); each receiver restarts at
its persisted acknowledged position, already-answered acknowledgments stay
valid, complete registrations are re-delivered in the original order, and the
half registration appears on no page.

### Backlog and 32 MiB storage-budget scenario

`SubscriptionBacklogBenchmark.FourWriters_64Devices_6000Registrations_32MiBBudget`
runs the mandated scenario on the default service configuration: two
receivers subscribe on the empty database and confirm their (empty) copies;
four writers then issue 6,000 synchronous registrations across 64 devices,
each device repeatedly updating its own single event, with independent
pseudorandom 12 KiB attribute and 4 KiB payload blobs. An online follower
pages and acks every registration as it commits while an offline receiver
acks nothing. After a flush and full compaction of both column families the
offline receiver still drains all 6,000 registrations (verifying every blob
and that applying the stream reproduces the live database). Once both
receivers confirm the backlog, the test runs retention cleanup, flushes and
full-compacts again, and asserts the summed logical size of every file the
service keeps for the database -- data, WAL and subscription files -- is at
most 32 MiB. After another service restart both receivers continue collecting
new registrations from their persisted positions. In the reference
environment the measured total is about 3.2 MiB.

## Online troubleshooting search (model + status index)

The duty workflow needs "every device of a given model currently in a given
status, with the event paired with each device's latest registration", paged
by device id. Before this feature the only path was `ListDevices()` (a full
scan and decode of every device record, including the ~2 KiB status
attributes) followed by caller-side exact filtering and per-device event
lookup; ordinary event reads additionally require a known event id.

The module adds an **online-enableable, durable secondary index** over
`device_state`: exact `(model, status)` buckets containing device ids in
raw byte order, each entry carrying the paired event id of the device's
latest registration batch. It is implemented in
`device_search_store.h/.cc` (`DeviceSearchStore`) and exposed on
`DeviceRegistrationService`; no core RocksDB source was modified.

### Protocol and semantics

- **Enable online, no write pause.** `EnableDeviceSearch()` starts a
  background backfill and waits for completion (bounded by a timeout; the
  default is 10 minutes). `StartDeviceSearchIndex()` is the non-blocking
  form; `GetDeviceSearchStatus()` / `WaitForDeviceSearchReady()` report
  `kDisabled / kBuilding / kReady / kFailed` with progress. While the index
  is building, queries return `Status::Incomplete` with an explicit message;
  normal reads and every `RegisterDevice` keep succeeding, including
  registrations that change model/status eligibility.
- **Backfill at one commit point.** The builder takes a RocksDB snapshot,
  scans `state_events` once to map each `batch_id` to its paired event, then
  scans `device_state` and correlates each device's current `batch_id` with
  that event. The resulting image is published under the store mutex; live
  registration deltas applied during the build carry real batch sequences
  and any post-snapshot delta wins the merge, so no scanned value can
  overwrite a newer index entry.
- **Commit-path maintenance.** Every confirmed registration applies one
  index delta (remove the device from its old `(model,status)` bucket,
  insert into the new one with the new paired event) on the service commit
  lock, and appends a CRC-framed record to `device_search/journal.log`
  before the batch id is returned.
- **Stable paged queries.** `OpenDeviceSearchQuery(model, status, &cursor)`
  (aliases `OpenDeviceSearch` / `OpenTroubleshootQuery` /
  `OpenDeviceSearchCursor` / `OpenSearchQuery`) coordinates with the commit
  lock, takes a snapshot and materializes the byte-ordered `DeviceSearchRef`
  list once. `DeviceSearchQuery::NextPage(max_entries, &page)` returns
  `DeviceSearchHit{DeviceRecord device; StateEventRecord event; ...}` read
  through the pinned snapshot, so continued paging in the same process
  keeps the original result set and original event bytes even when a device
  changes status, the event id is overwritten by a later registration, or
  compaction runs. Each device appears exactly once. A new query takes a new
  commit point and sees every registration confirmed before it started.
  One-shot helpers `SearchDevices` / `SearchDevicePage` /
  `SearchDevicesPage(offset, limit)` and aliases `TroubleshootSearch`,
  `QueryDevicesByModelStatus`, `SearchDeviceRegistry`, `Search`,
  `QueryDevices` cover the same path. Model and status are exact, non-empty
  matches; device ids use the covered `[A-Za-z0-9-]` alphabet and ordering
  is raw byte order (`std::map<std::string>` / `memcmp` semantics).
- **Durability and restart.** Files live in `<db_path>/device_search/`
  (override with `search_dir`, i.e. on the original LSM/control disk):
  `state.dat` (checksummed phase marker, atomically replaced),
  `snapshot.dat` (checksummed full ordered index image), `journal.log`
  (CRC-framed deltas; torn/CRC-bad tails are truncated at recovery).
  Publish writes snapshot → resets journal → flips the marker to `ready`.
  A `ready` registry is recovered from snapshot plus journal replay on
  `DeviceRegistrationService::Open` **automatically**, so search keeps
  working after restart without re-enabling. A `building` marker left by a
  crash resumes a full rebuild; a half-written search frame never enters
  the index.
- **Torn WAL tail / process crash.** The search index is derived from the
  two authoritative CFs. A partial trailing RocksDB WAL batch is dropped by
  RocksDB recovery (point-in-time recovery) and is therefore absent from
  any rebuilt index; the acceptance suite also SIGKILLs a helper process
  mid-build, appends a torn WAL record, reopens and completes enablement,
  and verifies every confirmed match plus the absence of the ghost record.
- **Feature-off cost.** With no `device_search/state.dat` and
  `enable_device_search=false`, no store is created and registration/read
  paths take one null pointer check. `enable_device_search=true` starts a
  build at Open; `search_default_page_size` and `search_build_delay_us`
  (test/operator throttle) are also available.

### Performance verification

`SearchPerformanceBenchmark.Representative32768Devices_16Matches_P95UnderEighth`
builds 32,768 devices with ~2 KiB attributes each and 16 exact matches
whose zero-padded ids lie in the latter half of byte order, warms both
paths, and compares 200 independent queries of the first 8 devices plus
paired events against the pre-change procedure (`ListDevices` full decode +
filter + byte sort + paired-event lookup). In the reference environment the
baseline P95 is about 443 ms while the indexed query P95 is about
0.13 ms (roughly 3,400x; the acceptance assertion requires only
`search_p95 * 8 < baseline_p95`).

Run only the search suite:

```bash
make -C /workspace/device_registration test-search
# fast correctness/crash/concurrency subset (skips the P95 benchmark):
make -C /workspace/device_registration test-search-fast
# benchmark only:
make -C /workspace/device_registration search-bench
```

The search suite is also the fourth section of `run_acceptance.sh`
(`SEARCH_FAST=1` skips the benchmark; `SEARCH_GTEST_ARGS` forwards a filter).

## Design notes and scope

- The feature is implemented as a service/policy layer over the public
  RocksDB API plus a `FileSystem` decorator; no core RocksDB source files were
  modified. The router is a generic mechanism (number-based dual-disk WAL
  routing with union recovery view); the migration manager and the device
  service own the policy and the confirmation boundary.
- The control record lives on the original LSM/control disk, which is the
  disk that remains throughout the migration. It is written atomically with
  fsync of file and parent directory and protected by a FNV-1a checksum and
  magic/version validation.
- `recycle_log_file_num` is forced to 0 so WAL reuse/rename cannot cross the
  routing views; compression is forced to `kNoCompression` by the service so
  the module is independent of optional compression libraries in the build
  image (the library itself is linked with the image's zlib/bzip2/zstd).
- The module targets Linux (POSIX durable file writes and `getpid` in tests);
  the routing and service code otherwise use only C++20 standard library and
  the portable RocksDB public API.
