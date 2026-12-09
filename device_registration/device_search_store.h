//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

// Online-enableable troubleshooting search index for DeviceRegistrationService.
//
// The duty workflow needs "all devices of model M currently in status S, each
// with the event paired with its latest registration", ordered by device id
// byte order, paged with a stable commit point. Without a secondary index the
// only option is a full DeviceRegistrationService::ListDevices() scan that
// decodes every (~2 KiB) device attribute, followed by caller-side filtering
// and per-device event lookup.
//
// DeviceSearchStore is a derived, durable secondary index:
//
//   bucket key  = length-prefixed (model, status) encoding
//   bucket map  = std::map<device_id, DeviceSearchEntry>  (byte order)
//
// The index is built online on an existing registry:
//   - Enable creates a checksummed `state.dat` marker with phase "building"
//     and starts a background backfill that scans both service column families
//     at one RocksDB snapshot and correlates each device's current batch_id
//     with the paired event of that batch.
//   - Registration deltas are applied on the service commit path (and appended
//     to a CRC-framed `journal.log`) while the build runs; the publish merge
//     keeps any post-snapshot delta instead of letting the scan overwrite it.
//   - Publish writes a full checksummed `snapshot.dat` atomically, resets the
//     journal and flips `state.dat` to "ready". Query calls are served from
//     the in-memory ordered index; each service query additionally pins a
//     RocksDB snapshot so page values are stable.
//
// Crash semantics match the rest of the module:
//   - A torn/partial tail in the RocksDB WAL is never applied to the service
//     CFs by RocksDB recovery, so a fresh backfill after reopen excludes the
//     half registration.
//   - A torn/partial search journal or snapshot is detected by magic/version/
//     length/CRC and the incomplete suffix is truncated or the build is
//     restarted from the authoritative CFs.
//   - A "building" marker left by a crash resumes a full rebuild; a "ready"
//     marker is recovered from snapshot + journal and keeps serving without
//     the user re-enabling search.

#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "device_registration_service.h"
#include "rocksdb/db.h"
#include "rocksdb/status.h"

namespace device_registration {

// One indexed device inside a (model, status) bucket.
struct DeviceSearchEntry {
  std::string device_id;
  std::string model;
  std::string status;
  // event_id of the event written by the device's latest registration batch
  // as of the index update that produced this entry.
  std::string event_id;
  std::string batch_id;
  // RocksDB base sequence of that registration batch (0 for a backfill image
  // entry tagged with its snapshot frontier).
  uint64_t sequence = 0;
};

// Durable ordered secondary index. All public methods are thread-safe; the
// service owns one instance and serializes registration deltas through its
// commit-order lock together with the other derived stores.
class DeviceSearchStore {
 public:
  // Opens (or recovers) the store in `dir`.
  //
  // If `state.dat` does not exist:
  //   - create_if_missing=false -> *out is nullptr and OK is returned (the
  //     feature has never been enabled for this directory);
  //   - create_if_missing=true  -> a fresh store with a durable "building"
  //     marker and an open delta journal is returned; the caller must call
  //     StartBuild() to run the backfill.
  // If `state.dat` exists, the marker is validated:
  //   - ready    -> snapshot.dat + journal.log are replayed and the store is
  //                 immediately kReady;
  //   - building -> the store is kBuilding and the caller may StartBuild() to
  //                 resume the backfill;
  //   - failed   -> the store is kFailed; StartBuild() retries.
  static rocksdb::Status Open(
      const std::string& dir, rocksdb::DB* db,
      rocksdb::ColumnFamilyHandle* device_cf,
      rocksdb::ColumnFamilyHandle* events_cf, bool create_if_missing,
      uint64_t build_delay_us, std::unique_ptr<DeviceSearchStore>* out);

  ~DeviceSearchStore();

  DeviceSearchStore(const DeviceSearchStore&) = delete;
  DeviceSearchStore& operator=(const DeviceSearchStore&) = delete;

  // Durably closes journal files and joins the background build thread.
  // Idempotent. Must be called before the RocksDB DB/handles are destroyed.
  void Close();

  // Current state + progress snapshot.
  DeviceSearchStatusInfo GetStatus() const;

  // Blocks until the index reaches kReady, kFailed, or `timeout_millis`
  // elapses (0 waits forever). Returns OK only when ready; TimedOut otherwise
  // (the build keeps running in the background).
  rocksdb::Status WaitReady(uint64_t timeout_millis);

  // Starts the background backfill thread if none is running. Idempotent.
  void StartBuild();

  // Applies one confirmed registration to the index and appends its CRC frame
  // to the delta journal. Called by DeviceRegistrationService on the commit
  // path after the synced WriteBatch succeeded and before the registration id
  // is returned. `sequence` is the batch base sequence.
  rocksdb::Status ApplyRegistration(uint64_t sequence,
                                    const std::string& batch_id,
                                    const std::string& device_id,
                                    const std::string& model,
                                    const std::string& status,
                                    const std::string& event_id);

  // Copies the pinned-order references for an exact (model, status) bucket.
  // The output is sorted by device id byte order and contains one ref per
  // device currently in the bucket.
  void SnapshotBucketRefs(const std::string& model, const std::string& status,
                          std::vector<DeviceSearchRef>* refs) const;

  // Folds the current index into a fresh atomic snapshot and resets the delta
  // journal. Used by the build publish and by the operator-facing compact API.
  rocksdb::Status Compact();

  // Sum of logical file sizes under the store directory.
  uint64_t LogicalBytes() const;

  const std::string& dir() const { return dir_; }

 private:
  DeviceSearchStore() = default;

  // ---- durable encoding / file helpers (implemented in the .cc) ----
  rocksdb::Status Recover();
  rocksdb::Status WriteStateFileLocked();
  rocksdb::Status WriteSnapshotFileLocked();
  rocksdb::Status ResetJournalLocked();
  rocksdb::Status CompactLocked();
  rocksdb::Status OpenJournalFdLocked();
  void CloseJournalFdLocked();
  rocksdb::Status AppendJournalFrameLocked(const std::string& envelope);
  void TruncateJournalTail(size_t valid_offset);

  void BuildLoop();
  rocksdb::Status RunBackfill();
  void PublishImage(
      std::map<std::string, std::map<std::string, DeviceSearchEntry>> image,
      uint64_t snapshot_sequence);

  void ApplyDeltaLocked(uint64_t sequence, const std::string& batch_id,
                        const std::string& device_id, const std::string& model,
                        const std::string& status,
                        const std::string& event_id);
  void ReplayJournal();

  static std::string BucketKey(const std::string& model,
                               const std::string& status);

  std::string dir_;
  std::string state_path_;
  std::string snapshot_path_;
  std::string journal_path_;

  rocksdb::DB* db_ = nullptr;
  rocksdb::ColumnFamilyHandle* device_cf_ = nullptr;
  rocksdb::ColumnFamilyHandle* events_cf_ = nullptr;
  uint64_t build_delay_us_ = 0;

  mutable std::mutex mu_;
  std::condition_variable cv_;
  bool closed_ = false;
  bool build_running_ = false;
  std::thread build_thread_;
  std::atomic<bool> cancel_build_{false};

  DeviceSearchState state_ = DeviceSearchState::kDisabled;
  std::string message_;
  uint64_t frontier_sequence_ = 0;
  uint64_t indexed_count_ = 0;

  // Number/bytes of valid frames in the current journal (bounded GC).
  uint64_t journal_frames_ = 0;
  uint64_t journal_bytes_ = 0;

  // Progress counters for the running/last backfill.
  std::atomic<uint64_t> scanned_devices_{0};
  std::atomic<uint64_t> total_devices_{0};

  // Ordered index: bucket key (length-prefixed model/status) -> ordered
  // device-id map.
  std::map<std::string, std::map<std::string, DeviceSearchEntry>> buckets_;
  // device_id -> current bucket key, for O(1) old-membership removal.
  std::unordered_map<std::string, std::string> device_bucket_;

#if defined(__unix__) || defined(__APPLE__)
  int journal_fd_ = -1;
#else
  std::ofstream journal_stream_;
#endif
};

// Alternative class names for callers that use the "index" vocabulary.
using DeviceSearchIndex = DeviceSearchStore;
using SearchIndexStore = DeviceSearchStore;
using TroubleshootSearchIndex = DeviceSearchStore;
using DeviceSearchIndexStore = DeviceSearchStore;

}  // namespace device_registration
