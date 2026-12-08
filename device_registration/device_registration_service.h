//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

// DeviceRegistrationService is the device-registration workload described in
// the task: device state lives in the "device_state" column family and state
// events live in the "state_events" column family. One confirmed device
// registration is a single atomic RocksDB WriteBatch touching both column
// families with sync=true, so after any recovery (including a torn WAL tail)
// the batch is either fully visible in both CFs or absent from both.
//
// The service integrates WalDiskMigrationManager to switch the RocksDB WAL
// from the old disk to a new disk at runtime and to persist a queryable
// confirmation boundary when the old disk is declared retireable.

#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "rocksdb/db.h"
#include "rocksdb/listener.h"
#include "rocksdb/status.h"
#include "wal_migration.h"

namespace device_registration {

// Column family names. The default CF is opened by RocksDB but unused by the
// service.
extern const char* kDeviceStateCfName;
extern const char* kStateEventsCfName;

struct DeviceRecord {
  std::string device_id;
  std::string model;
  std::string status;
  int64_t registered_at_us = 0;
  // Opaque attributes (e.g. JSON). Stored verbatim.
  std::string attributes;
  // Batch id shared with the paired StateEventRecord. This is the
  // service-level correlation key for the atomic two-CF write.
  std::string batch_id;

  std::string DebugString() const;
};

struct StateEventRecord {
  std::string event_id;
  std::string device_id;
  std::string type;
  int64_t occurred_at_us = 0;
  // Batch id shared with the paired DeviceRecord. This is the service-level
  // correlation key for the two-CF atomic write.
  std::string batch_id;
  std::string payload;

  std::string DebugString() const;
};

struct RegistrationResult {
  // Service-generated id of the atomic two-CF batch.
  std::string batch_id;
  // Global RocksDB sequence number of the batch's last entry.
  uint64_t sequence = 0;
};

struct DeviceRegistrationServiceOptions {
  // Root directory under which the default layout is created:
  //   <root>/db        - RocksDB primary directory (original LSM data disk)
  //   <root>/meta      - durable WAL migration boundary record
  //   <root>/wal       - logical WAL directory (routed by the FS decorator)
  //   <root>/wal-old   - physical old WAL disk directory
  //   <root>/wal-new   - physical new WAL disk directory
  // Explicit path fields below override these defaults when non-empty.
  std::string root_dir;
  std::string db_path;
  std::string meta_dir;
  std::string logical_wal_dir;
  std::string old_wal_dir;
  std::string new_wal_dir;

  // Filesystem underneath the WAL router. Defaults to
  // rocksdb::FileSystem::Default(). Tests inject a fault-injecting wrapper to
  // simulate an unavailable old WAL disk.
  std::shared_ptr<rocksdb::FileSystem> base_fs;

  // Base RocksDB options. The service forces the fields it needs (env,
  // wal_dir, create flags, CFs, no WAL recycling, no compression so the
  // bundled build is deterministic). Caller tuning such as compaction style
  // is preserved.
  rocksdb::Options db_options;

  // Per-column-family options for the two service CFs (defaults are used if
  // left default-constructed).
  rocksdb::ColumnFamilyOptions device_cf_options;
  rocksdb::ColumnFamilyOptions events_cf_options;

  // Use sync=true for registration writes (a confirmed write is fsynced).
  bool sync_registration_writes = true;
};

// Tracks the largest sequence number observed in completed flushes per CF.
// Used to prove that both column families have durably incorporated a
// confirmation boundary before the old disk is retired.
class FlushProgressListener : public rocksdb::EventListener {
 public:
  void OnFlushCompleted(rocksdb::DB* db,
                        const rocksdb::FlushJobInfo& info) override;

  uint64_t FlushedSequence(const std::string& cf_name) const;
  // Returns true iff every tracked CF has flushed at least boundary_seq.
  bool BothColumnFamiliesFlushedThrough(uint64_t boundary_seq,
                                       const std::vector<std::string>& cf_names) const;

 private:
  mutable std::mutex mu_;
  std::unordered_map<std::string, uint64_t> flushed_largest_seq_;
};

class DeviceRegistrationService {
 public:
  // Opens (or recovers) the service. When the persisted migration phase is
  // kSwitching/kSwitched and the old WAL disk is unavailable, returns a
  // non-OK Status with an explicit migration error instead of opening.
  static rocksdb::Status Open(
      const DeviceRegistrationServiceOptions& options,
      std::unique_ptr<DeviceRegistrationService>* service);

  ~DeviceRegistrationService();

  // Closes the DB and releases handles. Idempotent.
  void Close();

  // Atomically persists one device state record and one state event in the
  // two column families as a single synced WriteBatch. On success the paired
  // records share result.batch_id. The call is thread-safe and may run
  // concurrently with snapshots, reads, flushes and compaction.
  rocksdb::Status RegisterDevice(const DeviceRecord& device,
                                 const StateEventRecord& event,
                                 RegistrationResult* result);

  // Point reads. Status::NotFound when the key is absent.
  rocksdb::Status GetDevice(const std::string& device_id,
                            DeviceRecord* out) const;
  rocksdb::Status GetEvent(const std::string& device_id,
                           const std::string& event_id,
                           StateEventRecord* out) const;

  // Lists all events of one device in event-id (key) order.
  rocksdb::Status ListEvents(const std::string& device_id,
                             std::vector<StateEventRecord>* events) const;
  // Lists all registered devices in device-id order.
  rocksdb::Status ListDevices(std::vector<DeviceRecord>* devices) const;

  // Creates a snapshot for long-lived consistent reads. The caller must
  // ReleaseSnapshot() the returned pointer.
  const rocksdb::Snapshot* CreateSnapshot() const;
  void ReleaseSnapshot(const rocksdb::Snapshot* snapshot) const;

  rocksdb::DB* db() const { return db_.get(); }
  rocksdb::ColumnFamilyHandle* device_cf() const { return device_cf_; }
  rocksdb::ColumnFamilyHandle* events_cf() const { return events_cf_; }
  WalDiskMigrationManager* migration() const { return migration_.get(); }
  std::shared_ptr<FlushProgressListener> flush_listener() const {
    return flush_listener_;
  }

  // ---- WAL disk migration API ----

  // Switches runtime WAL creation from the old disk to the new disk without
  // stopping writes. The switch is finalized by forcing a flush/rotation of
  // all column families; after this returns, new registrations are written to
  // the new WAL disk and the switch boundary is durably queryable. The old
  // disk is still required until DeclareOldWalDiskRetired().
  rocksdb::Status SwitchWalToNewDisk(const std::string& new_disk_dir,
                                     ConfirmationBoundary* boundary);

  // Queryable confirmation boundary (durable across restarts).
  ConfirmationBoundary GetConfirmationBoundary() const;
  MigrationPhase GetMigrationPhase() const;

  // Flushes all service column families. `wait=true` waits for the flush
  // jobs to complete.
  rocksdb::Status FlushAllColumnFamilies(bool wait);

  // Per-CF durable flush progress (from the flush listener).
  uint64_t FlushedSequence(const std::string& cf_name) const;
  bool RetirementBoundaryCovered(uint64_t boundary_sequence) const;

  // Verifies both CFs have flushed through the last confirmed boundary, then
  // persists the kRetired declaration. Idempotent. After this returns OK the
  // old WAL disk may be removed and the DB still reopens from the new WAL
  // disk plus the original LSM data.
  rocksdb::Status DeclareOldWalDiskRetired(ConfirmationBoundary* boundary);

  // Flush, wait for both CF flush progress to cover `boundary_sequence`
  // (polling the listener with a bounded timeout), then declare retirement.
  // This is the operator-facing "wait for the retirement condition" call;
  // registration intake keeps running on other threads while it waits.
  rocksdb::Status RetireWhenReady(uint64_t boundary_sequence,
                                  uint64_t timeout_millis,
                                  ConfirmationBoundary* boundary);

  // The sequence of the last successfully confirmed registration in this
  // process (0 if none yet).
  uint64_t LastConfirmedSequence() const {
    return last_confirmed_sequence_.load(std::memory_order_acquire);
  }
  std::string LastConfirmedBatchId() const;

 private:
  DeviceRegistrationService() = default;

  rocksdb::Status Initialize(const DeviceRegistrationServiceOptions& options);
  std::string GenerateBatchId();

  std::unique_ptr<WalDiskMigrationManager> migration_;
  std::shared_ptr<FlushProgressListener> flush_listener_;

  std::unique_ptr<rocksdb::DB> db_;
  std::vector<rocksdb::ColumnFamilyHandle*> cf_handles_;
  rocksdb::ColumnFamilyHandle* default_cf_ = nullptr;
  rocksdb::ColumnFamilyHandle* device_cf_ = nullptr;
  rocksdb::ColumnFamilyHandle* events_cf_ = nullptr;

  std::atomic<uint64_t> registration_counter_{0};
  std::atomic<uint64_t> last_confirmed_sequence_{0};
  mutable std::mutex last_batch_mu_;
  std::string last_confirmed_batch_id_;

  bool sync_writes_ = true;
  bool closed_ = false;
};

// ---- Encoding helpers (also used by tests for verification) ----

std::string EncodeDeviceRecord(const DeviceRecord& record);
bool DecodeDeviceRecord(const std::string& bytes, DeviceRecord* out);

std::string EncodeEventRecord(const StateEventRecord& record);
bool DecodeEventRecord(const std::string& bytes, StateEventRecord* out);

std::string DeviceKey(const std::string& device_id);
std::string EventKey(const std::string& device_id,
                     const std::string& event_id);
// Prefix for all event keys of a device: "evt:<device_id>:"
std::string EventPrefix(const std::string& device_id);

}  // namespace device_registration
