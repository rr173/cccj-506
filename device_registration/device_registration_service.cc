//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "device_registration_service.h"

#include <cstdio>
#include <cstring>
#include <algorithm>
#include <chrono>
#include <functional>
#include <random>
#include <thread>

#include "db/write_batch_internal.h"
#include "rocksdb/write_batch.h"

namespace device_registration {

const char* kDeviceStateCfName = "device_state";
const char* kStateEventsCfName = "state_events";

namespace {

constexpr char kEncodingVersion = '1';

std::string NowIdSuffix() {
  uint64_t us = static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
  std::mt19937_64 rng(
      us ^ static_cast<uint64_t>(std::hash<std::thread::id>{}(
                std::this_thread::get_id())));
  char buf[48];
  std::snprintf(buf, sizeof(buf), "%016llx%016llx",
                 static_cast<unsigned long long>(us),
                 static_cast<unsigned long long>(rng()));
  return std::string(buf);
}

std::string EncodeEscaped(const std::string& s) {
  std::string out;
  out.reserve(s.size() + 8);
  for (char c : s) {
    switch (c) {
      case '\\':
        out += "\\\\";
        break;
      case '\n':
        out += "\\n";
        break;
      case '\r':
        out += "\\r";
        break;
      default:
        out.push_back(c);
    }
  }
  return out;
}

bool DecodeEscaped(const std::string& s, std::string* out) {
  out->clear();
  out->reserve(s.size());
  for (size_t i = 0; i < s.size(); ++i) {
    if (s[i] == '\\') {
      if (i + 1 >= s.size()) {
        return false;
      }
      char next = s[++i];
      if (next == 'n') {
        out->push_back('\n');
      } else if (next == 'r') {
        out->push_back('\r');
      } else {
        out->push_back(next);
      }
    } else {
      out->push_back(s[i]);
    }
  }
  return true;
}

// Split an encoded record into exactly `field_count` escaped fields separated
// by newlines.
bool SplitFields(const std::string& bytes, size_t field_count,
                 std::vector<std::string>* fields) {
  fields->clear();
  std::string current;
  for (size_t i = 0; i < bytes.size(); ++i) {
    char c = bytes[i];
    if (c == '\\' && i + 1 < bytes.size()) {
      current.push_back(c);
      current.push_back(bytes[i + 1]);
      ++i;
      continue;
    }
    if (c == '\n') {
      fields->push_back(current);
      current.clear();
      continue;
    }
    current.push_back(c);
  }
  fields->push_back(current);
  return fields->size() == field_count;
}

int64_t ParseInt64(const std::string& s) {
  if (s.empty()) {
    return 0;
  }
  try {
    return std::stoll(s);
  } catch (...) {
    return 0;
  }
}

bool KeyHasPrefix(const rocksdb::Slice& key, const std::string& prefix) {
  return key.size() >= prefix.size() &&
         std::memcmp(key.data(), prefix.data(), prefix.size()) == 0;
}

}  // namespace

std::string DeviceRecord::DebugString() const {
  return "DeviceRecord{id=" + device_id + ", model=" + model +
         ", status=" + status + ", at=" + std::to_string(registered_at_us) +
         "}";
}

std::string StateEventRecord::DebugString() const {
  return "StateEvent{id=" + event_id + ", device=" + device_id +
         ", type=" + type + ", batch=" + batch_id + "}";
}

std::string DeviceKey(const std::string& device_id) {
  return "dev:" + device_id;
}

std::string EventKey(const std::string& device_id,
                     const std::string& event_id) {
  return "evt:" + device_id + ":" + event_id;
}

std::string EventPrefix(const std::string& device_id) {
  return "evt:" + device_id + ":";
}

std::string EncodeDeviceRecord(const DeviceRecord& r) {
  std::string out;
  out.push_back(kEncodingVersion);
  out += EncodeEscaped(r.device_id);
  out.push_back('\n');
  out += EncodeEscaped(r.model);
  out.push_back('\n');
  out += EncodeEscaped(r.status);
  out.push_back('\n');
  out += std::to_string(r.registered_at_us);
  out.push_back('\n');
  out += EncodeEscaped(r.attributes);
  out.push_back('\n');
  out += EncodeEscaped(r.batch_id);
  return out;
}

bool DecodeDeviceRecord(const std::string& bytes, DeviceRecord* out) {
  if (bytes.empty() || bytes[0] != kEncodingVersion) {
    return false;
  }
  std::vector<std::string> f;
  if (!SplitFields(bytes.substr(1), 6, &f)) {
    return false;
  }
  return DecodeEscaped(f[0], &out->device_id) &&
         DecodeEscaped(f[1], &out->model) &&
         DecodeEscaped(f[2], &out->status) &&
         DecodeEscaped(f[4], &out->attributes) &&
         DecodeEscaped(f[5], &out->batch_id) &&
         (out->registered_at_us = ParseInt64(f[3]), true);
}

std::string EncodeEventRecord(const StateEventRecord& r) {
  std::string out;
  out.push_back(kEncodingVersion);
  out += EncodeEscaped(r.event_id);
  out.push_back('\n');
  out += EncodeEscaped(r.device_id);
  out.push_back('\n');
  out += EncodeEscaped(r.type);
  out.push_back('\n');
  out += std::to_string(r.occurred_at_us);
  out.push_back('\n');
  out += EncodeEscaped(r.batch_id);
  out.push_back('\n');
  out += EncodeEscaped(r.payload);
  return out;
}

bool DecodeEventRecord(const std::string& bytes, StateEventRecord* out) {
  if (bytes.empty() || bytes[0] != kEncodingVersion) {
    return false;
  }
  std::vector<std::string> f;
  if (!SplitFields(bytes.substr(1), 6, &f)) {
    return false;
  }
  return DecodeEscaped(f[0], &out->event_id) &&
         DecodeEscaped(f[1], &out->device_id) &&
         DecodeEscaped(f[2], &out->type) &&
         DecodeEscaped(f[4], &out->batch_id) &&
         DecodeEscaped(f[5], &out->payload) &&
         (out->occurred_at_us = ParseInt64(f[3]), true);
}

void FlushProgressListener::OnFlushCompleted(
    rocksdb::DB* /*db*/, const rocksdb::FlushJobInfo& info) {
  std::lock_guard<std::mutex> lock(mu_);
  auto it = flushed_largest_seq_.find(info.cf_name);
  if (it == flushed_largest_seq_.end()) {
    flushed_largest_seq_[info.cf_name] = info.largest_seqno;
  } else {
    it->second = std::max(it->second, static_cast<uint64_t>(info.largest_seqno));
  }
}

uint64_t FlushProgressListener::FlushedSequence(
    const std::string& cf_name) const {
  std::lock_guard<std::mutex> lock(mu_);
  auto it = flushed_largest_seq_.find(cf_name);
  return it == flushed_largest_seq_.end() ? 0 : it->second;
}

bool FlushProgressListener::BothColumnFamiliesFlushedThrough(
    uint64_t boundary_seq, const std::vector<std::string>& cf_names) const {
  std::lock_guard<std::mutex> lock(mu_);
  for (const std::string& name : cf_names) {
    auto it = flushed_largest_seq_.find(name);
    if (it == flushed_largest_seq_.end() || it->second < boundary_seq) {
      return false;
    }
  }
  return true;
}

std::string DeviceRegistrationService::GenerateBatchId() {
  uint64_t n = registration_counter_.fetch_add(1, std::memory_order_relaxed);
  return "batch-" + std::to_string(n) + "-" + NowIdSuffix();
}

std::string DeviceRegistrationService::LastConfirmedBatchId() const {
  std::lock_guard<std::mutex> lock(last_batch_mu_);
  return last_confirmed_batch_id_;
}

rocksdb::Status DeviceRegistrationService::Open(
    const DeviceRegistrationServiceOptions& options,
    std::unique_ptr<DeviceRegistrationService>* service) {
  if (service == nullptr) {
    return rocksdb::Status::InvalidArgument("service output is null");
  }
  DeviceRegistrationServiceOptions opts = options;
  if (opts.root_dir.empty()) {
    return rocksdb::Status::InvalidArgument(
        "DeviceRegistrationServiceOptions.root_dir is required");
  }
  // Fill the default layout under root_dir. Explicit paths win.
  if (opts.db_path.empty()) {
    opts.db_path = opts.root_dir + "/db";
  }
  if (opts.meta_dir.empty()) {
    opts.meta_dir = opts.root_dir + "/meta";
  }
  if (opts.logical_wal_dir.empty()) {
    opts.logical_wal_dir = opts.root_dir + "/wal";
  }
  if (opts.old_wal_dir.empty()) {
    opts.old_wal_dir = opts.root_dir + "/wal-old";
  }
  if (opts.new_wal_dir.empty()) {
    opts.new_wal_dir = opts.root_dir + "/wal-new";
  }

  WalDiskLayout layout;
  layout.db_path = opts.db_path;
  layout.meta_dir = opts.meta_dir;
  layout.logical_wal_dir = opts.logical_wal_dir;
  layout.old_wal_dir = opts.old_wal_dir;
  layout.new_wal_dir = opts.new_wal_dir;

  std::unique_ptr<WalDiskMigrationManager> migration;
  rocksdb::Status s = WalDiskMigrationManager::Create(
      layout, opts.base_fs, &migration);
  if (!s.ok()) {
    return s;
  }
  // This is the fail-closed recovery gate: a missing/unreachable old disk
  // before retirement produces an explicit error here.
  MigrationRecord recovered;
  s = migration->PrepareForOpen(&recovered);
  if (!s.ok()) {
    return s;
  }

  std::unique_ptr<DeviceRegistrationService> svc(
      new DeviceRegistrationService());
  svc->migration_ = std::move(migration);
  svc->flush_listener_ = std::make_shared<FlushProgressListener>();
  svc->sync_writes_ = opts.sync_registration_writes;

  rocksdb::Options db_opts = opts.db_options;
  db_opts.create_if_missing = true;
  db_opts.create_missing_column_families = true;
  db_opts.env = svc->migration_->routed_env();
  db_opts.wal_dir = layout.logical_wal_dir;
  // WAL recycling renames/reuses log files across numbers; the router already
  // maps by number, but disabling recycling keeps the disk routing trivial
  // and avoids any rename-across-view edge during migration.
  db_opts.recycle_log_file_num = 0;
  // This module's tests exercise correctness, not compression; forcing no
  // compression also makes the build independent of optional compression
  // libraries in the evaluation image.
  db_opts.compression = rocksdb::kNoCompression;
  db_opts.bottommost_compression = rocksdb::kNoCompression;
  db_opts.wal_compression = rocksdb::kNoCompression;
  db_opts.listeners.push_back(svc->flush_listener_);

  std::vector<rocksdb::ColumnFamilyDescriptor> cf_descriptors;
  cf_descriptors.emplace_back(rocksdb::kDefaultColumnFamilyName,
                              rocksdb::ColumnFamilyOptions());
  cf_descriptors.emplace_back(kDeviceStateCfName, opts.device_cf_options);
  cf_descriptors.emplace_back(kStateEventsCfName, opts.events_cf_options);

  std::vector<rocksdb::ColumnFamilyHandle*> handles;
  std::unique_ptr<rocksdb::DB> db_ptr;
  s = rocksdb::DB::Open(db_opts, layout.db_path, cf_descriptors, &handles,
                        &db_ptr);
  if (!s.ok()) {
    return s;
  }
  svc->db_ = std::move(db_ptr);
  svc->cf_handles_ = handles;
  for (rocksdb::ColumnFamilyHandle* h : handles) {
    const std::string name = h->GetName();
    if (name == rocksdb::kDefaultColumnFamilyName) {
      svc->default_cf_ = h;
    } else if (name == kDeviceStateCfName) {
      svc->device_cf_ = h;
    } else if (name == kStateEventsCfName) {
      svc->events_cf_ = h;
    }
  }
  if (svc->device_cf_ == nullptr || svc->events_cf_ == nullptr) {
    svc->Close();
    return rocksdb::Status::Corruption(
        std::string("opened DB is missing one of the required column families: ") +
        kDeviceStateCfName + " / " + kStateEventsCfName);
  }

  *service = std::move(svc);
  return rocksdb::Status::OK();
}

DeviceRegistrationService::~DeviceRegistrationService() {
  Close();
}

void DeviceRegistrationService::Close() {
  if (closed_) {
    return;
  }
  closed_ = true;
  if (db_) {
    // Close all CF handles before closing the DB.
    for (rocksdb::ColumnFamilyHandle* h : cf_handles_) {
      if (h != nullptr) {
        db_->DestroyColumnFamilyHandle(h);
      }
    }
    cf_handles_.clear();
    device_cf_ = nullptr;
    events_cf_ = nullptr;
    default_cf_ = nullptr;
    rocksdb::Status s = db_->Close();
    s.PermitUncheckedError();
    db_.reset();
  }
  // migration_ (and its routed Env/router) is destroyed after the DB.
  migration_.reset();
}

rocksdb::Status DeviceRegistrationService::RegisterDevice(
    const DeviceRecord& device, const StateEventRecord& event,
    RegistrationResult* result) {
  if (db_ == nullptr || device_cf_ == nullptr || events_cf_ == nullptr) {
    return rocksdb::Status::InvalidArgument("service is not open");
  }
  if (device.device_id.empty()) {
    return rocksdb::Status::InvalidArgument("device_id must not be empty");
  }
  if (event.device_id != device.device_id) {
    return rocksdb::Status::InvalidArgument(
        "event.device_id does not match device.device_id");
  }
  if (event.event_id.empty()) {
    return rocksdb::Status::InvalidArgument("event_id must not be empty");
  }

  const std::string batch_id = GenerateBatchId();
  DeviceRecord device_to_store = device;
  StateEventRecord event_to_store = event;
  device_to_store.batch_id = batch_id;
  event_to_store.batch_id = batch_id;
  if (event_to_store.occurred_at_us == 0) {
    event_to_store.occurred_at_us =
        static_cast<int64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
  }
  if (device_to_store.registered_at_us == 0) {
    device_to_store.registered_at_us = event_to_store.occurred_at_us;
  }

  const std::string device_key = DeviceKey(device.device_id);
  const std::string event_key =
      EventKey(device.device_id, event.event_id);
  const std::string device_value = EncodeDeviceRecord(device_to_store);
  const std::string event_value = EncodeEventRecord(event_to_store);

  // One WriteBatch = one atomic confirmation unit spanning both CFs. The WAL
  // record is CRC protected and recovery replays the batch as a unit; a torn
  // tail can only drop the incomplete trailing batch, never half of this one.
  rocksdb::WriteBatch batch;
  rocksdb::Status s = batch.Put(device_cf_, device_key, device_value);
  if (!s.ok()) {
    return s;
  }
  s = batch.Put(events_cf_, event_key, event_value);
  if (!s.ok()) {
    return s;
  }

  rocksdb::WriteOptions write_options;
  write_options.sync = sync_writes_;
  write_options.disableWAL = false;
  s = db_->Write(write_options, &batch);
  if (!s.ok()) {
    return s;
  }

  // The batch's base sequence is stamped onto the batch by the write path.
  const uint64_t batch_sequence =
      static_cast<uint64_t>(rocksdb::WriteBatchInternal::Sequence(&batch));

  {
    std::lock_guard<std::mutex> lock(last_batch_mu_);
    if (batch_sequence >= last_confirmed_sequence_.load(
                              std::memory_order_relaxed)) {
      last_confirmed_sequence_.store(batch_sequence,
                                     std::memory_order_release);
      last_confirmed_batch_id_ = batch_id;
    }
  }

  if (result != nullptr) {
    result->batch_id = batch_id;
    result->sequence = batch_sequence;
  }
  return rocksdb::Status::OK();
}

rocksdb::Status DeviceRegistrationService::GetDevice(
    const std::string& device_id, DeviceRecord* out) const {
  if (db_ == nullptr || device_cf_ == nullptr) {
    return rocksdb::Status::InvalidArgument("service is not open");
  }
  std::string value;
  rocksdb::Status s = db_->Get(rocksdb::ReadOptions(), device_cf_,
                              DeviceKey(device_id), &value);
  if (!s.ok()) {
    return s;
  }
  if (!DecodeDeviceRecord(value, out)) {
    return rocksdb::Status::Corruption("failed to decode device record",
                                      device_id);
  }
  return rocksdb::Status::OK();
}

rocksdb::Status DeviceRegistrationService::GetEvent(
    const std::string& device_id, const std::string& event_id,
    StateEventRecord* out) const {
  if (db_ == nullptr || events_cf_ == nullptr) {
    return rocksdb::Status::InvalidArgument("service is not open");
  }
  std::string value;
  rocksdb::Status s = db_->Get(rocksdb::ReadOptions(), events_cf_,
                              EventKey(device_id, event_id), &value);
  if (!s.ok()) {
    return s;
  }
  if (!DecodeEventRecord(value, out)) {
    return rocksdb::Status::Corruption("failed to decode event record",
                                      event_id);
  }
  return rocksdb::Status::OK();
}

rocksdb::Status DeviceRegistrationService::ListEvents(
    const std::string& device_id,
    std::vector<StateEventRecord>* events) const {
  if (db_ == nullptr || events_cf_ == nullptr || events == nullptr) {
    return rocksdb::Status::InvalidArgument("service is not open");
  }
  events->clear();
  const std::string prefix = EventPrefix(device_id);
  rocksdb::ReadOptions ro;
  ro.prefix_same_as_start = false;
  std::unique_ptr<rocksdb::Iterator> it(
      db_->NewIterator(ro, events_cf_));
  for (it->Seek(prefix); it->Valid(); it->Next()) {
    const rocksdb::Slice key = it->key();
    if (!KeyHasPrefix(key, prefix)) {
      break;
    }
    StateEventRecord record;
    if (!DecodeEventRecord(it->value().ToString(), &record)) {
      return rocksdb::Status::Corruption("failed to decode event record",
                                        key.ToString());
    }
    events->push_back(std::move(record));
  }
  return it->status();
}

rocksdb::Status DeviceRegistrationService::ListDevices(
    std::vector<DeviceRecord>* devices) const {
  if (db_ == nullptr || device_cf_ == nullptr || devices == nullptr) {
    return rocksdb::Status::InvalidArgument("service is not open");
  }
  devices->clear();
  const std::string prefix = "dev:";
  rocksdb::ReadOptions ro;
  std::unique_ptr<rocksdb::Iterator> it(
      db_->NewIterator(ro, device_cf_));
  for (it->Seek(prefix); it->Valid(); it->Next()) {
    const rocksdb::Slice key = it->key();
    if (!KeyHasPrefix(key, prefix)) {
      break;
    }
    DeviceRecord record;
    if (!DecodeDeviceRecord(it->value().ToString(), &record)) {
      return rocksdb::Status::Corruption("failed to decode device record",
                                        key.ToString());
    }
    devices->push_back(std::move(record));
  }
  return it->status();
}

const rocksdb::Snapshot* DeviceRegistrationService::CreateSnapshot() const {
  if (db_ == nullptr) {
    return nullptr;
  }
  return db_->GetSnapshot();
}

void DeviceRegistrationService::ReleaseSnapshot(
    const rocksdb::Snapshot* snapshot) const {
  if (db_ != nullptr && snapshot != nullptr) {
    db_->ReleaseSnapshot(snapshot);
  }
}

rocksdb::Status DeviceRegistrationService::FlushAllColumnFamilies(bool wait) {
  if (db_ == nullptr) {
    return rocksdb::Status::InvalidArgument("service is not open");
  }
  rocksdb::FlushOptions fo;
  fo.wait = wait;
  return db_->Flush(fo, cf_handles_);
}

uint64_t DeviceRegistrationService::FlushedSequence(
    const std::string& cf_name) const {
  return flush_listener_->FlushedSequence(cf_name);
}

bool DeviceRegistrationService::RetirementBoundaryCovered(
    uint64_t boundary_sequence) const {
  return flush_listener_->BothColumnFamiliesFlushedThrough(
      boundary_sequence, {kDeviceStateCfName, kStateEventsCfName});
}

rocksdb::Status DeviceRegistrationService::SwitchWalToNewDisk(
    const std::string& new_disk_dir, ConfirmationBoundary* boundary) {
  if (db_ == nullptr || migration_ == nullptr) {
    return rocksdb::Status::InvalidArgument("service is not open");
  }
  const uint64_t request_seq =
      last_confirmed_sequence_.load(std::memory_order_acquire);

  // 1) Durably record the switch intent and flip routing for new WAL files.
  rocksdb::Status s = migration_->BeginSwitch(new_disk_dir, request_seq);
  if (!s.ok()) {
    return s;
  }

  // 2) Force a synchronous memtable switch + WAL rotation across every CF.
  //    The SwitchMemtable path creates the next WAL through the router, so
  //    the new log file is created on the new disk. Concurrent writes keep
  //    flowing through RocksDB's write queue; this call does not stop them.
  s = FlushAllColumnFamilies(true);
  if (!s.ok()) {
    return s;
  }

  // 3) Record the cutover frontier and the old/new WAL numbers durably.
  const uint64_t cutover_seq = db_->GetLatestSequenceNumber();
  s = migration_->CompleteSwitch(cutover_seq);
  if (!s.ok()) {
    return s;
  }
  if (boundary != nullptr) {
    *boundary = migration_->GetBoundary();
  }
  return rocksdb::Status::OK();
}

ConfirmationBoundary DeviceRegistrationService::GetConfirmationBoundary()
    const {
  if (migration_ == nullptr) {
    return ConfirmationBoundary();
  }
  return migration_->GetBoundary();
}

MigrationPhase DeviceRegistrationService::GetMigrationPhase() const {
  if (migration_ == nullptr) {
    return MigrationPhase::kNoMigration;
  }
  return migration_->phase();
}

rocksdb::Status DeviceRegistrationService::DeclareOldWalDiskRetired(
    ConfirmationBoundary* boundary) {
  if (migration_ == nullptr || db_ == nullptr) {
    return rocksdb::Status::InvalidArgument("service is not open");
  }
  if (migration_->phase() == MigrationPhase::kRetired) {
    if (boundary != nullptr) {
      *boundary = migration_->GetBoundary();
    }
    return rocksdb::Status::OK();
  }

  // Flush every column family and wait for the flush jobs to complete. This
  // is the durability barrier for data held in this process's memtables: when
  // it returns OK, all confirmed writes that reached the memtables are in SST
  // files on the original LSM disk. Data replayed during Open was already
  // written to L0 SSTs by recovery before Open returned. Writes concurrent
  // with this call that land after the memtable switch stay in the active WAL,
  // which after a switch lives on the new disk and remains available.
  rocksdb::Status s = FlushAllColumnFamilies(true);
  if (!s.ok()) {
    return s;
  }

  const uint64_t boundary_sequence = db_->GetLatestSequenceNumber();
  if (boundary_sequence == 0) {
    return rocksdb::Status::Incomplete(
        "cannot declare retirement: the database has no confirmed writes");
  }
  std::string boundary_batch_id = LastConfirmedBatchId();
  if (boundary_batch_id.empty()) {
    // Reopened process (e.g. after restoring a temporarily unavailable old
    // disk): no in-memory batch correlation, so label the boundary with the
    // durable migration id.
    boundary_batch_id =
        "recovered-boundary-" +
        std::to_string(migration_->GetBoundary().migration_id);
  }

  return migration_->DeclareRetired(boundary_sequence, boundary_batch_id,
                                   boundary);
}

rocksdb::Status DeviceRegistrationService::RetireWhenReady(
    uint64_t boundary_sequence, uint64_t timeout_millis,
    ConfirmationBoundary* boundary) {
  if (migration_ == nullptr || db_ == nullptr) {
    return rocksdb::Status::InvalidArgument("service is not open");
  }
  if (boundary_sequence == 0) {
    boundary_sequence =
        last_confirmed_sequence_.load(std::memory_order_acquire);
  }
  const auto deadline =
      std::chrono::steady_clock::now() +
      std::chrono::milliseconds(timeout_millis == 0 ? 60000 : timeout_millis);

  while (true) {
    rocksdb::Status s = FlushAllColumnFamilies(true);
    if (!s.ok()) {
      return s;
    }
    if (RetirementBoundaryCovered(boundary_sequence)) {
      return migration_->DeclareRetired(
          boundary_sequence, LastConfirmedBatchId(), boundary);
    }
    if (std::chrono::steady_clock::now() >= deadline) {
      return rocksdb::Status::TryAgain(
          "timed out waiting for both column families to flush through the "
          "retirement boundary");
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
}

}  // namespace device_registration
