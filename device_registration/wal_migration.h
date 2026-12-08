//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

// WalDiskMigrationManager implements the control plane for a runtime WAL disk
// migration of a RocksDB database used by DeviceRegistrationService.
//
// Protocol summary (all state transitions are persisted atomically and
// fsynced to the control/meta disk before they take effect):
//
//   kNoMigration
//       The WAL is served from the original (old) disk. The boundary record
//       exists once the service is opened for the first time so that the
//       confirmation boundary is always queryable.
//
//   kSwitching
//       SwitchWalToNewDisk() has durably recorded the migration intent and
//       has flipped the routing FileSystem so that newly created WAL files
//       go to the new disk. The old disk remains a required recovery source:
//       it may still contain confirmed batches that have not been flushed.
//
//   kSwitched
//       RocksDB has rotated its WAL (driven by a flush of every column
//       family) and the first WAL file on the new disk is known. Writes are
//       continuously served by the new WAL. The old disk is still required
//       until the retirement boundary is declared.
//
//   kRetired
//       DeclareOldWalDiskRetired() has verified that every column family has
//       flushed through the confirmation boundary sequence and has durably
//       persisted the declaration. From this point the old WAL disk is not
//       part of recovery: reopening with only the new WAL disk and the
//       original LSM data reconstructs every confirmed write.
//
// On Open, PrepareForOpen() reads the record and configures the router:
//   - kRetired: new-disk view only; the old disk is never touched;
//   - kSwitching/kSwitched: union view of both disks and an explicit
//     reachability check of the old disk. If the old disk is unavailable the
//     manager returns a clear error instead of allowing recovery to proceed
//     with an unverifiable set of confirmed writes;
//   - kNoMigration: old-disk view only.

#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include "rocksdb/file_system.h"
#include "rocksdb/status.h"
#include "wal_disk_router.h"

namespace device_registration {

enum class MigrationPhase : uint8_t {
  kNoMigration = 0,
  kSwitching = 1,
  kSwitched = 2,
  kRetired = 3,
};

const char* MigrationPhaseName(MigrationPhase phase);

// The queryable confirmation boundary. The service exposes this object to
// operators and tests. `boundary_sequence` is a global RocksDB sequence
// number; every confirmed registration at or below it is covered by the
// combination of the new WAL and the original LSM once phase is kRetired.
struct ConfirmationBoundary {
  uint64_t migration_id = 0;
  MigrationPhase phase = MigrationPhase::kNoMigration;
  uint64_t boundary_sequence = 0;
  std::string boundary_batch_id;
  uint64_t old_active_wal_number = 0;
  uint64_t new_active_wal_number = 0;
  uint64_t switch_request_sequence = 0;
  uint64_t cutover_sequence = 0;
  uint64_t updated_at_unix_micros = 0;

  std::string ToString() const;
};

struct WalDiskLayout {
  // RocksDB primary directory (LSM: SST files, MANIFEST, CURRENT). This is
  // the "original LSM data" disk that stays in place for the whole migration.
  std::string db_path;
  // Directory holding the durable migration boundary record (on the LSM /
  // control disk).
  std::string meta_dir;
  // Logical WAL directory handed to RocksDB as Options::wal_dir. The router
  // maps it onto the physical disks below; it need not exist on disk.
  std::string logical_wal_dir;
  // Physical directory on the old WAL disk.
  std::string old_wal_dir;
  // Physical directory on the new WAL disk.
  std::string new_wal_dir;
};

// Persisted migration record. Serialized to meta_dir/wal_migration.boundary.
struct MigrationRecord {
  uint32_t format_version = 1;
  uint64_t migration_id = 0;
  MigrationPhase phase = MigrationPhase::kNoMigration;
  WalDiskLayout layout;
  uint64_t switch_request_sequence = 0;
  uint64_t cutover_sequence = 0;
  uint64_t boundary_sequence = 0;
  std::string boundary_batch_id;
  uint64_t old_active_wal_number = 0;
  uint64_t new_active_wal_number = 0;
  uint64_t created_at_unix_micros = 0;
  uint64_t updated_at_unix_micros = 0;
};

class WalMigrationStore {
 public:
  explicit WalMigrationStore(std::string meta_dir);

  const std::string& path() const { return path_; }

  // Reads and validates the record. Returns Status::NotFound when no record
  // exists yet. Corruption/InvalidArgument for an unreadable or mismatched
  // record.
  rocksdb::Status Load(MigrationRecord* record) const;

  // Atomically replaces the record and fsyncs the file and its directory.
  rocksdb::Status Store(const MigrationRecord& record) const;

 private:
  std::string meta_dir_;
  std::string path_;
};

class WalDiskMigrationManager {
 public:
  // `base_fs` is the filesystem underneath the router (use
  // rocksdb::FileSystem::Default() in production; tests may inject a fault
  // filesystem). The layout directories are created as needed.
  static rocksdb::Status Create(
      const WalDiskLayout& layout,
      std::shared_ptr<rocksdb::FileSystem> base_fs,
      std::unique_ptr<WalDiskMigrationManager>* manager);

  // Reads the durable record (writing an initial kNoMigration record on first
  // use), configures the router view and verifies required disks. On success
  // `record` holds the effective state and the router/Env are ready to be
  // passed to rocksdb::DB::Open.
  rocksdb::Status PrepareForOpen(MigrationRecord* record_out);

  const WalDiskLayout& layout() const { return layout_; }
  const std::shared_ptr<WalDiskRouterFileSystem>& router() const {
    return router_;
  }
  // Owned Env wrapping the router; pass env.get() to Options::env and keep
  // this manager alive for the DB lifetime.
  rocksdb::Env* routed_env() const { return routed_env_.get(); }
  WalMigrationStore* store() { return store_.get(); }

  MigrationPhase phase() const;
  ConfirmationBoundary GetBoundary() const;
  MigrationRecord GetRecord() const;

  // Begin the runtime switch: persist kSwitching and route new WAL creation
  // to `new_disk_dir` (empty means the configured layout.new_wal_dir).
  // The caller must then force a WAL rotation (e.g. Flush all CFs) and call
  // CompleteSwitch(). Writes are never blocked by this call.
  rocksdb::Status BeginSwitch(const std::string& new_disk_dir,
                              uint64_t switch_request_sequence);

  // Record the completed cutover after WAL rotation: the old active WAL
  // number and the first new-disk WAL number are captured from the router.
  rocksdb::Status CompleteSwitch(uint64_t cutover_sequence);

  // Persist the retirement declaration as a kRetired confirmation boundary
  // and switch the router to the new-disk-only view. The caller is
  // responsible for having flushed every column family through
  // `boundary_sequence` first. Idempotent: a second call with an already
  // retired record returns the existing boundary.
  rocksdb::Status DeclareRetired(uint64_t boundary_sequence,
                                 const std::string& boundary_batch_id,
                                 ConfirmationBoundary* boundary_out);

  // Explicitly check that a physical disk directory is reachable.
  rocksdb::IOStatus CheckDiskAvailable(WalDiskId disk) const;

 private:
  WalDiskMigrationManager(WalDiskLayout layout,
                          std::shared_ptr<rocksdb::FileSystem> base_fs);

  rocksdb::Status PersistLocked(MigrationRecord record);
  // Caller must hold record_mu_.
  ConfirmationBoundary BoundaryFromRecordLocked() const;

  WalDiskLayout layout_;
  std::shared_ptr<rocksdb::FileSystem> base_fs_;
  std::shared_ptr<WalRouteState> route_state_;
  std::shared_ptr<WalDiskRouterFileSystem> router_;
  std::unique_ptr<rocksdb::Env> routed_env_;
  std::unique_ptr<WalMigrationStore> store_;

  mutable std::mutex record_mu_;
  MigrationRecord record_;
  bool has_record_ = false;
};

}  // namespace device_registration
