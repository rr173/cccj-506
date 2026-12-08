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
| `device_registration_service.h/.cc` | `DeviceRegistrationService`: the two-CF registration API, atomic cross-CF batches, point/range reads, snapshots, flush-progress listener, migration orchestration, and the batch-id historical view store (`HistoryView` + internal `BatchHistoryStore`) |
| `wal_disk_router.h/.cc` | `WalDiskRouterFileSystem`: a `rocksdb::FileSystem` decorator that routes one logical WAL directory to two physical directories (old/new disk), merges listings for recovery, and supports a new-disk-only retired view |
| `wal_migration.h/.cc` | `WalDiskMigrationManager` + `WalMigrationStore`: the migration state machine (`no_migration -> switching -> switched -> retired`), the checksummed durable boundary record (`meta/wal_migration.boundary`, atomic rename + fsync), recovery gate, and the queryable `ConfirmationBoundary` |
| `device_registration_test.cc` | gtest suite covering the WAL migration acceptance scenarios, including concurrency, long snapshots, compaction, disk-fault injection, physical disk removal, and torn WAL tails |
| `device_history_test.cc` | gtest suite for batch-id historical views: as-of reads/overwrite semantics, the 32-batch window and error paths, in-process pinning, restart, torn tail, WAL retirement + old-disk removal, parallel writers during compaction, go-live baseline, and the 64 MiB storage-budget benchmark |
| `Makefile` | Builds both test binaries against `/workspace/librocksdb.a` and the bundled gtest 1.8.1 (`make`, `make test`, `make test-history`) |
| `run_acceptance.sh` | Builds and runs both suites |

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
