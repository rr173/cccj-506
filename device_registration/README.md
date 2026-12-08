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
| `device_registration_service.h/.cc` | `DeviceRegistrationService`: the two-CF registration API, atomic cross-CF batches, point/range reads, snapshots, flush-progress listener, and the migration orchestration API |
| `wal_disk_router.h/.cc` | `WalDiskRouterFileSystem`: a `rocksdb::FileSystem` decorator that routes one logical WAL directory to two physical directories (old/new disk), merges listings for recovery, and supports a new-disk-only retired view |
| `wal_migration.h/.cc` | `WalDiskMigrationManager` + `WalMigrationStore`: the migration state machine (`no_migration -> switching -> switched -> retired`), the checksummed durable boundary record (`meta/wal_migration.boundary`, atomic rename + fsync), recovery gate, and the queryable `ConfirmationBoundary` |
| `device_registration_test.cc` | gtest suite covering every acceptance scenario, including concurrency, long snapshots, compaction, disk-fault injection, physical disk removal, and torn WAL tails |
| `Makefile` | Builds the test binary against `/workspace/librocksdb.a` and the bundled gtest 1.8.1 |
| `run_acceptance.sh` | Builds and runs the full suite |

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
