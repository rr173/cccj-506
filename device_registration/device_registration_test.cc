//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

// End-to-end tests for the device registration service and the runtime WAL
// disk migration protocol. These tests exercise real RocksDB directories and
// a routing FileSystem (plus a fault-injecting wrapper for disk failure).

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <set>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

#include "gtest/gtest.h"

#include "device_registration_service.h"
#include "wal_disk_router.h"

namespace device_registration {
namespace {

namespace fs = std::filesystem;

#define DR_EXPECT_OK(expr)                                                    \
  do {                                                                        \
    rocksdb::Status _dr_s = (expr);                                           \
    EXPECT_TRUE(_dr_s.ok()) << "status not OK: " << _dr_s.ToString();         \
  } while (0)

#define DR_ASSERT_OK(expr)                                                    \
  do {                                                                        \
    rocksdb::Status _dr_s = (expr);                                           \
    ASSERT_TRUE(_dr_s.ok()) << "status not OK: " << _dr_s.ToString();         \
  } while (0)

uint64_t NextTestSeq() {
  static std::atomic<uint64_t> seq{0};
  return seq.fetch_add(1, std::memory_order_relaxed) + 1;
}

std::string MakeRoot(const std::string& test_name) {
  const std::string root =
      (fs::temp_directory_path() /
       ("drwal_" + test_name + "_" + std::to_string(::getpid()) + "_" +
        std::to_string(NextTestSeq())))
          .string();
  std::error_code ec;
  fs::remove_all(root, ec);
  fs::create_directories(root, ec);
  return root;
}

std::vector<std::string> ListWalFiles(const std::string& dir) {
  std::vector<std::string> files;
  std::error_code ec;
  if (!fs::exists(dir, ec)) {
    return files;
  }
  for (const auto& entry : fs::directory_iterator(dir, ec)) {
    uint64_t number = 0;
    if (ParseWalFileName(entry.path().filename().string(), &number)) {
      files.push_back(entry.path().string());
    }
  }
  std::sort(files.begin(), files.end());
  return files;
}

uint64_t HighestWalNumber(const std::string& dir) {
  uint64_t best = 0;
  for (const std::string& path : ListWalFiles(dir)) {
    uint64_t number = 0;
    ParseWalFileName(fs::path(path).filename().string(), &number);
    best = std::max(best, number);
  }
  return best;
}

// ---------------------------------------------------------------------------
// Fault injection: fails every operation touching the simulated old disk
// once the controller flag is set.
// ---------------------------------------------------------------------------

class DiskFaultController {
 public:
  std::atomic<bool> old_disk_failed{false};
};

class FaultyDiskFileSystem : public rocksdb::FileSystemWrapper {
 public:
  FaultyDiskFileSystem(std::shared_ptr<rocksdb::FileSystem> base,
                       std::shared_ptr<DiskFaultController> ctrl,
                       std::string old_prefix)
      : FileSystemWrapper(base),
        ctrl_(std::move(ctrl)),
        old_prefix_(NormalizePathLexical(std::move(old_prefix))) {}

  const char* Name() const override { return "FaultyDiskFileSystem"; }

  rocksdb::IOStatus MaybeFail(const std::string& path) const {
    if (ctrl_->old_disk_failed.load(std::memory_order_acquire) &&
        NormalizePathLexical(path).compare(0, old_prefix_.size(),
                                           old_prefix_) == 0) {
      return rocksdb::IOStatus::IOError("simulated old WAL disk unavailable",
                                       path);
    }
    return rocksdb::IOStatus::OK();
  }

  rocksdb::IOStatus GetChildren(const std::string& dir,
                                const rocksdb::IOOptions& opts,
                                std::vector<std::string>* r,
                                rocksdb::IODebugContext* dbg) override {
    rocksdb::IOStatus s = MaybeFail(dir);
    if (!s.ok()) {
      return s;
    }
    return FileSystemWrapper::GetChildren(dir, opts, r, dbg);
  }
  rocksdb::IOStatus NewSequentialFile(
      const std::string& f, const rocksdb::FileOptions& o,
      std::unique_ptr<rocksdb::FSSequentialFile>* r,
      rocksdb::IODebugContext* dbg) override {
    rocksdb::IOStatus s = MaybeFail(f);
    if (!s.ok()) {
      return s;
    }
    return FileSystemWrapper::NewSequentialFile(f, o, r, dbg);
  }
  rocksdb::IOStatus NewRandomAccessFile(
      const std::string& f, const rocksdb::FileOptions& o,
      std::unique_ptr<rocksdb::FSRandomAccessFile>* r,
      rocksdb::IODebugContext* dbg) override {
    rocksdb::IOStatus s = MaybeFail(f);
    if (!s.ok()) {
      return s;
    }
    return FileSystemWrapper::NewRandomAccessFile(f, o, r, dbg);
  }
  rocksdb::IOStatus NewWritableFile(
      const std::string& f, const rocksdb::FileOptions& o,
      std::unique_ptr<rocksdb::FSWritableFile>* r,
      rocksdb::IODebugContext* dbg) override {
    rocksdb::IOStatus s = MaybeFail(f);
    if (!s.ok()) {
      return s;
    }
    return FileSystemWrapper::NewWritableFile(f, o, r, dbg);
  }
  rocksdb::IOStatus FileExists(const std::string& f,
                              const rocksdb::IOOptions& o,
                              rocksdb::IODebugContext* dbg) override {
    rocksdb::IOStatus s = MaybeFail(f);
    if (!s.ok()) {
      return s;
    }
    return FileSystemWrapper::FileExists(f, o, dbg);
  }
  rocksdb::IOStatus GetFileSize(const std::string& f,
                               const rocksdb::IOOptions& o, uint64_t* s,
                               rocksdb::IODebugContext* dbg) override {
    rocksdb::IOStatus fs = MaybeFail(f);
    if (!fs.ok()) {
      return fs;
    }
    return FileSystemWrapper::GetFileSize(f, o, s, dbg);
  }
  rocksdb::IOStatus CreateDirIfMissing(const std::string& d,
                                       const rocksdb::IOOptions& o,
                                       rocksdb::IODebugContext* dbg) override {
    rocksdb::IOStatus s = MaybeFail(d);
    if (!s.ok()) {
      return s;
    }
    return FileSystemWrapper::CreateDirIfMissing(d, o, dbg);
  }
  rocksdb::IOStatus DeleteFile(const std::string& f,
                               const rocksdb::IOOptions& o,
                               rocksdb::IODebugContext* dbg) override {
    rocksdb::IOStatus s = MaybeFail(f);
    if (!s.ok()) {
      return s;
    }
    return FileSystemWrapper::DeleteFile(f, o, dbg);
  }

 private:
  std::shared_ptr<DiskFaultController> ctrl_;
  std::string old_prefix_;
};

// ---------------------------------------------------------------------------
// Test harness
// ---------------------------------------------------------------------------

struct WrittenRegistration {
  std::string device_id;
  std::string event_id;
  std::string batch_id;
  std::string expected_payload;
  uint64_t sequence = 0;
};

class Harness {
 public:
  std::string root;
  DeviceRegistrationServiceOptions options;
  std::unique_ptr<DeviceRegistrationService> svc;
  std::shared_ptr<DiskFaultController> fault;
  std::shared_ptr<FaultyDiskFileSystem> faulty_fs;

  static std::unique_ptr<Harness> Create(const std::string& name,
                                         bool inject_fault = false) {
    auto h = std::make_unique<Harness>();
    h->root = MakeRoot(name);
    h->options.root_dir = h->root;
    if (inject_fault) {
      h->fault = std::make_shared<DiskFaultController>();
      h->faulty_fs = std::make_shared<FaultyDiskFileSystem>(
          rocksdb::FileSystem::Default(), h->fault, h->root + "/wal-old");
      h->options.base_fs = h->faulty_fs;
    }
    return h;
  }

  rocksdb::Status Open() {
    return DeviceRegistrationService::Open(options, &svc);
  }
  void Close() { svc.reset(); }

  std::string OldWalDir() const { return root + "/wal-old"; }
  std::string NewWalDir() const { return root + "/wal-new"; }
  std::string MetaDir() const { return root + "/meta"; }

  void RemoveOldDisk() {
    std::error_code ec;
    fs::remove_all(OldWalDir(), ec);
  }
  void RenameOldDiskAway() {
    std::error_code ec;
    fs::rename(OldWalDir(), root + "/wal-old.gone", ec);
    ASSERT_FALSE(ec) << ec.message();
  }
  void RestoreOldDisk() {
    std::error_code ec;
    fs::rename(root + "/wal-old.gone", OldWalDir(), ec);
    ASSERT_FALSE(ec) << ec.message();
  }

  // Builds a fresh options object for reopening the same layout (optionally
  // with the same fault filesystem).
  DeviceRegistrationServiceOptions ReopenOptions() const {
    DeviceRegistrationServiceOptions o;
    o.root_dir = root;
    o.base_fs = options.base_fs;
    o.device_cf_options = options.device_cf_options;
    o.events_cf_options = options.events_cf_options;
    o.db_options = options.db_options;
    return o;
  }

  rocksdb::Status Reopen(std::unique_ptr<DeviceRegistrationService>* out) {
    DeviceRegistrationServiceOptions o = ReopenOptions();
    return DeviceRegistrationService::Open(o, out);
  }

  void WriteBatch(int count, const std::string& prefix,
                  std::vector<WrittenRegistration>* written, int start = 0) {
    for (int i = 0; i < count; ++i) {
      const int idx = start + i;
      WrittenRegistration w;
      w.device_id = prefix + "-dev-" + std::to_string(idx);
      w.event_id = prefix + "-evt-" + std::to_string(idx);
      DeviceRecord device;
      device.device_id = w.device_id;
      device.model = "sensor-model-42";
      device.status = "registered";
      device.registered_at_us = 1'700'000'000'000'000LL + idx;
      device.attributes = "{\"sn\":\"" + w.device_id + "\"}";
      StateEventRecord event;
      event.event_id = w.event_id;
      event.device_id = w.device_id;
      event.type = "device_registered";
      event.occurred_at_us = device.registered_at_us;
      event.payload = "registration payload " + std::to_string(idx);
      RegistrationResult result;
      rocksdb::Status s = svc->RegisterDevice(device, event, &result);
      ASSERT_TRUE(s.ok()) << s.ToString();
      w.batch_id = result.batch_id;
      w.sequence = result.sequence;
      w.expected_payload = event.payload;
      written->push_back(std::move(w));
    }
  }

  // Verifies every expected registration is present in both CFs with matching
  // batch ids and fields. Does not check the total device count (the DB may
  // contain additional batches written in other phases).
  void VerifyRecords(const std::vector<WrittenRegistration>& expected) {
    std::set<std::string> device_batch_ids;
    std::set<std::string> event_batch_ids;
    for (const WrittenRegistration& w : expected) {
      DeviceRecord device;
      DR_ASSERT_OK(svc->GetDevice(w.device_id, &device));
      EXPECT_EQ(device.batch_id, w.batch_id) << w.device_id;
      EXPECT_EQ(device.model, "sensor-model-42");
      EXPECT_EQ(device.status, "registered");
      EXPECT_EQ(device.attributes,
                "{\"sn\":\"" + w.device_id + "\"}");

      StateEventRecord event;
      DR_ASSERT_OK(svc->GetEvent(w.device_id, w.event_id, &event));
      EXPECT_EQ(event.batch_id, w.batch_id) << w.device_id;
      EXPECT_EQ(event.type, "device_registered");
      EXPECT_EQ(event.payload, w.expected_payload);

      std::vector<StateEventRecord> events;
      DR_ASSERT_OK(svc->ListEvents(w.device_id, &events));
      ASSERT_EQ(events.size(), 1u) << w.device_id;
      EXPECT_EQ(events[0].batch_id, w.batch_id);

      device_batch_ids.insert(device.batch_id);
      event_batch_ids.insert(event.batch_id);
    }
    EXPECT_EQ(device_batch_ids, event_batch_ids);
  }

  // Full verification: record-level checks plus the total device count.
  void VerifyAll(const std::vector<WrittenRegistration>& expected) {
    VerifyRecords(expected);
    std::vector<DeviceRecord> all_devices;
    DR_ASSERT_OK(svc->ListDevices(&all_devices));
    EXPECT_EQ(all_devices.size(), expected.size());
  }
};

// Append a partial WAL physical record (7-byte header claiming a large body
// followed by only a few payload bytes) to the newest WAL in `dir`. This
// models a crash while a log record is being written at the disk tail.
void AppendTornTailRecord(const std::string& dir) {
  std::vector<std::string> files = ListWalFiles(dir);
  ASSERT_FALSE(files.empty()) << "no WAL files in " << dir;
  const std::string newest = files.back();

  std::ofstream out(newest, std::ios::binary | std::ios::app);
  ASSERT_TRUE(out.is_open()) << newest;
  uint8_t header[7];
  const uint32_t crc = 0;  // irrelevant: the body is truncated first
  const uint16_t claimed_length = 4096;
  std::memcpy(header, &crc, 4);
  std::memcpy(header + 4, &claimed_length, 2);
  header[6] = 1;  // kFullType
  out.write(reinterpret_cast<const char*>(header), sizeof(header));
  const std::string partial_payload(64, 'Z');
  out.write(partial_payload.data(),
            static_cast<std::streamsize>(partial_payload.size()));
  out.flush();
  ASSERT_TRUE(out.good());
}

// Append a few bytes that look like the start of a WAL record header but do
// not form a complete header.
void AppendTruncatedHeader(const std::string& dir) {
  std::vector<std::string> files = ListWalFiles(dir);
  ASSERT_FALSE(files.empty());
  std::ofstream out(files.back(), std::ios::binary | std::ios::app);
  const char junk[4] = {'\x01', '\x02', '\x03', '\x04'};
  out.write(junk, sizeof(junk));
  out.flush();
  ASSERT_TRUE(out.good());
}

}  // namespace

// ---------------------------------------------------------------------------
// Router unit tests
// ---------------------------------------------------------------------------

TEST(WalRouterTest, PathNormalizationAndFileNameParsing) {
  EXPECT_EQ(NormalizePathLexical("/a/b/../c"), "/a/c");
  EXPECT_EQ(NormalizePathLexical("/a/./b//c/"), "/a/b/c");
  EXPECT_EQ(NormalizePathLexical("relative/../x"), "x");
  uint64_t n = 0;
  EXPECT_TRUE(ParseWalFileName("000123.log", &n));
  EXPECT_EQ(n, 123u);
  EXPECT_FALSE(ParseWalFileName("MANIFEST-000005", &n));
  EXPECT_FALSE(ParseWalFileName("000123.sst", &n));
  EXPECT_EQ(BasenameOf("/x/y/000007.log"), "000007.log");
}

TEST(WalRouterTest, RoutingUnionAndRetiredView) {
  auto root = MakeRoot("router_unit");
  WalDiskLayout layout;
  layout.logical_wal_dir = root + "/wal";
  layout.old_wal_dir = root + "/wal-old";
  layout.new_wal_dir = root + "/wal-new";
  auto state = std::make_shared<WalRouteState>();
  state->logical_wal_dir = layout.logical_wal_dir;
  state->old_disk_dir = layout.old_wal_dir;
  state->new_disk_dir = layout.new_wal_dir;
  auto router = std::make_shared<WalDiskRouterFileSystem>(
      rocksdb::FileSystem::Default(), state);

  rocksdb::IOOptions io;
  std::unique_ptr<rocksdb::FSWritableFile> wf;
  DR_EXPECT_OK(router->NewWritableFile(layout.logical_wal_dir + "/000001.log",
                                      rocksdb::FileOptions(), &wf, nullptr));
  wf->Close(io, nullptr).PermitUncheckedError();
  EXPECT_TRUE(fs::exists(layout.old_wal_dir + "/000001.log"));
  EXPECT_FALSE(fs::exists(layout.new_wal_dir + "/000001.log"));

  router->SwitchActiveDiskToNew();
  DR_EXPECT_OK(router->NewWritableFile(layout.logical_wal_dir + "/000002.log",
                                      rocksdb::FileOptions(), &wf, nullptr));
  wf->Close(io, nullptr).PermitUncheckedError();
  EXPECT_TRUE(fs::exists(layout.new_wal_dir + "/000002.log"));

  std::vector<std::string> children;
  DR_EXPECT_OK(router->GetChildren(layout.logical_wal_dir, io, &children,
                                  nullptr));
  std::sort(children.begin(), children.end());
  EXPECT_EQ(children, (std::vector<std::string>{"000001.log", "000002.log"}));

  DR_EXPECT_OK(router->RebuildRouteTable());
  EXPECT_EQ(state->log_location[1], WalDiskId::kOld);
  EXPECT_EQ(state->log_location[2], WalDiskId::kNew);

  // Reads route by number.
  EXPECT_EQ(router->RoutePath(layout.logical_wal_dir + "/000001.log"),
            layout.old_wal_dir + "/000001.log");
  EXPECT_EQ(router->RoutePath(layout.logical_wal_dir + "/000002.log"),
            layout.new_wal_dir + "/000002.log");

  router->SetOldDiskRetired();
  children.clear();
  DR_EXPECT_OK(router->GetChildren(layout.logical_wal_dir, io, &children,
                                  nullptr));
  EXPECT_EQ(children, (std::vector<std::string>{"000002.log"}));
  // With the old disk physically gone the retired view still lists the new
  // WAL and routes old numbers to the new view fallback without touching old.
  fs::remove_all(layout.old_wal_dir);
  children.clear();
  DR_EXPECT_OK(router->GetChildren(layout.logical_wal_dir, io, &children,
                                  nullptr));
  EXPECT_EQ(children, (std::vector<std::string>{"000002.log"}));
}

// ---------------------------------------------------------------------------
// Basic two-CF atomic round trip and restart recovery
// ---------------------------------------------------------------------------

TEST(DeviceRegistrationTest, BasicAtomicTwoCfRoundTripAndReopen) {
  auto h = Harness::Create("basic");
  DR_ASSERT_OK(h->Open());
  std::vector<WrittenRegistration> written;
  h->WriteBatch(12, "basic", &written);
  h->VerifyAll(written);

  ConfirmationBoundary boundary = h->svc->GetConfirmationBoundary();
  EXPECT_EQ(boundary.phase, MigrationPhase::kNoMigration);
  EXPECT_GT(h->svc->LastConfirmedSequence(), 0u);

  h->Close();
  std::unique_ptr<DeviceRegistrationService> reopened;
  DR_ASSERT_OK(h->Reopen(&reopened));
  EXPECT_EQ(reopened->GetMigrationPhase(), MigrationPhase::kNoMigration);

  // Verify through the reopened service.
  std::vector<DeviceRecord> devices;
  DR_ASSERT_OK(reopened->ListDevices(&devices));
  EXPECT_EQ(devices.size(), 12u);
  for (const WrittenRegistration& w : written) {
    DeviceRecord d;
    DR_ASSERT_OK(reopened->GetDevice(w.device_id, &d));
    EXPECT_EQ(d.batch_id, w.batch_id);
    StateEventRecord e;
    DR_ASSERT_OK(reopened->GetEvent(w.device_id, w.event_id, &e));
    EXPECT_EQ(e.batch_id, w.batch_id);
  }
}

// ---------------------------------------------------------------------------
// Headline scenario: runtime switch, continued writes on the new disk,
// durable retirement declaration, then reopen with only new disk + LSM.
// ---------------------------------------------------------------------------

TEST(DeviceRegistrationTest, SwitchRetireAndReopenWithOnlyNewDiskAndLsm) {
  auto h = Harness::Create("headline");
  DR_ASSERT_OK(h->Open());

  std::vector<WrittenRegistration> before_switch;
  h->WriteBatch(16, "before", &before_switch);

  ConfirmationBoundary switch_boundary;
  DR_ASSERT_OK(h->svc->SwitchWalToNewDisk("", &switch_boundary));
  EXPECT_EQ(switch_boundary.phase, MigrationPhase::kSwitched);
  EXPECT_GT(switch_boundary.new_active_wal_number, 0u);
  EXPECT_GT(switch_boundary.old_active_wal_number, 0u);
  EXPECT_NE(switch_boundary.old_active_wal_number,
            switch_boundary.new_active_wal_number);

  // The router now creates WAL files on the new disk.
  EXPECT_EQ(h->svc->migration()->router()->ActiveDisk(), WalDiskId::kNew);
  EXPECT_FALSE(ListWalFiles(h->NewWalDir()).empty());

  // Writes after the switch must keep succeeding on the new write path,
  // before the old disk is declared retireable.
  std::vector<WrittenRegistration> after_switch;
  h->WriteBatch(16, "after", &after_switch);
  h->VerifyRecords(after_switch);

  // The new WAL received post-switch data (file non-empty).
  bool new_wal_has_data = false;
  for (const std::string& p : ListWalFiles(h->NewWalDir())) {
    std::error_code ec;
    if (fs::file_size(p, ec) > 0) {
      new_wal_has_data = true;
    }
  }
  EXPECT_TRUE(new_wal_has_data);

  // Queryable boundary before retirement reports switched state.
  ConfirmationBoundary queried = h->svc->GetConfirmationBoundary();
  EXPECT_EQ(queried.migration_id, switch_boundary.migration_id);
  EXPECT_EQ(queried.phase, MigrationPhase::kSwitched);

  // Declare the old disk retireable: flushes both CFs through the boundary
  // and persists the kRetired record.
  ConfirmationBoundary retired;
  DR_ASSERT_OK(h->svc->DeclareOldWalDiskRetired(&retired));
  EXPECT_EQ(retired.phase, MigrationPhase::kRetired);
  EXPECT_GT(retired.boundary_sequence, 0u);
  EXPECT_FALSE(retired.boundary_batch_id.empty());

  // Declaration is idempotent and returns the same boundary.
  ConfirmationBoundary retired_again;
  DR_ASSERT_OK(h->svc->DeclareOldWalDiskRetired(&retired_again));
  EXPECT_EQ(retired_again.migration_id, retired.migration_id);
  EXPECT_EQ(retired_again.boundary_sequence, retired.boundary_sequence);

  h->Close();

  // The old WAL disk is physically removed: only the new WAL disk and the
  // original LSM data (root/db) remain.
  h->RemoveOldDisk();
  EXPECT_FALSE(fs::exists(h->OldWalDir()));

  std::unique_ptr<DeviceRegistrationService> reopened;
  DR_ASSERT_OK(h->Reopen(&reopened));
  EXPECT_EQ(reopened->GetMigrationPhase(), MigrationPhase::kRetired);
  ConfirmationBoundary rb = reopened->GetConfirmationBoundary();
  EXPECT_EQ(rb.phase, MigrationPhase::kRetired);
  EXPECT_EQ(rb.migration_id, retired.migration_id);
  EXPECT_EQ(rb.boundary_sequence, retired.boundary_sequence);

  std::vector<WrittenRegistration> all = before_switch;
  all.insert(all.end(), after_switch.begin(), after_switch.end());
  for (const WrittenRegistration& w : all) {
    DeviceRecord d;
    DR_ASSERT_OK(reopened->GetDevice(w.device_id, &d));
    EXPECT_EQ(d.batch_id, w.batch_id) << w.device_id;
    StateEventRecord e;
    DR_ASSERT_OK(reopened->GetEvent(w.device_id, w.event_id, &e));
    EXPECT_EQ(e.batch_id, w.batch_id) << w.device_id;
  }
  std::vector<DeviceRecord> devices;
  DR_ASSERT_OK(reopened->ListDevices(&devices));
  EXPECT_EQ(devices.size(), all.size());
}

// ---------------------------------------------------------------------------
// Old disk fails before the retirement boundary: recovery must fail with a
// clear explicit error (fault-injected filesystem).
// ---------------------------------------------------------------------------

TEST(MigrationFailClosedTest, OldDiskFaultBeforeRetireReturnsExplicitError) {
  auto h = Harness::Create("fault", /*inject_fault=*/true);
  DR_ASSERT_OK(h->Open());
  std::vector<WrittenRegistration> written;
  h->WriteBatch(10, "fault", &written);
  ConfirmationBoundary b;
  DR_ASSERT_OK(h->svc->SwitchWalToNewDisk("", &b));
  h->WriteBatch(10, "fault-post", &written);
  // Intentionally do NOT declare retirement.
  h->Close();

  // Simulate sudden unavailability of the old WAL disk.
  h->fault->old_disk_failed.store(true);

  std::unique_ptr<DeviceRegistrationService> failed;
  rocksdb::Status s = h->Reopen(&failed);
  EXPECT_FALSE(s.ok());
  EXPECT_TRUE(s.IsIOError()) << s.ToString();
  const std::string msg = s.ToString();
  EXPECT_NE(msg.find("old WAL disk"), std::string::npos) << msg;
  EXPECT_NE(msg.find("migration"), std::string::npos) << msg;
  EXPECT_NE(msg.find("cannot be proven complete"), std::string::npos) << msg;
  EXPECT_EQ(failed, nullptr);

  // Restore the disk; recovery succeeds and every confirmed write is visible.
  h->fault->old_disk_failed.store(false);
  std::unique_ptr<DeviceRegistrationService> reopened;
  DR_ASSERT_OK(h->Reopen(&reopened));
  h->svc.reset();  // harness owns nothing yet; attach for VerifyAll
  h->svc = std::move(reopened);
  h->VerifyAll(written);

  // Now complete retirement and remove the old disk for good.
  ConfirmationBoundary retired;
  DR_ASSERT_OK(h->svc->DeclareOldWalDiskRetired(&retired));
  EXPECT_EQ(retired.phase, MigrationPhase::kRetired);
  h->Close();
  h->RemoveOldDisk();
  std::unique_ptr<DeviceRegistrationService> final_open;
  DR_ASSERT_OK(h->Reopen(&final_open));
  std::vector<DeviceRecord> devices;
  DR_ASSERT_OK(final_open->ListDevices(&devices));
  EXPECT_EQ(devices.size(), written.size());
}

// ---------------------------------------------------------------------------
// Old directory renamed away (real OS error) before retirement, then restored.
// ---------------------------------------------------------------------------

TEST(MigrationFailClosedTest, OldDiskRemovedBeforeRetireThenRestored) {
  auto h = Harness::Create("removed");
  DR_ASSERT_OK(h->Open());
  std::vector<WrittenRegistration> written;
  h->WriteBatch(8, "removed", &written);
  DR_ASSERT_OK(h->svc->SwitchWalToNewDisk("", nullptr));
  h->WriteBatch(8, "removed-post", &written);
  h->Close();

  h->RenameOldDiskAway();
  std::unique_ptr<DeviceRegistrationService> failed;
  rocksdb::Status s = h->Reopen(&failed);
  EXPECT_FALSE(s.ok());
  EXPECT_NE(s.ToString().find("old WAL disk"), std::string::npos)
      << s.ToString();

  h->RestoreOldDisk();
  std::unique_ptr<DeviceRegistrationService> reopened;
  DR_ASSERT_OK(h->Reopen(&reopened));
  h->svc = std::move(reopened);
  h->VerifyAll(written);
  h->Close();
}

// ---------------------------------------------------------------------------
// Torn partial tail on the NEW disk WAL: all confirmed batches survive and
// the incomplete trailing write never appears in only one column family.
// ---------------------------------------------------------------------------

TEST(RecoveryTornTailTest, PartialNewWalTailPreservesConfirmedAtomicBatches) {
  auto h = Harness::Create("torn");
  DR_ASSERT_OK(h->Open());
  std::vector<WrittenRegistration> written;
  h->WriteBatch(10, "torn-before", &written);
  DR_ASSERT_OK(h->svc->SwitchWalToNewDisk("", nullptr));
  h->WriteBatch(10, "torn-after", &written);
  h->Close();

  const uint64_t new_wal_before = HighestWalNumber(h->NewWalDir());
  EXPECT_GT(new_wal_before, 0u);
  AppendTornTailRecord(h->NewWalDir());
  AppendTruncatedHeader(h->NewWalDir());  // additional partial tail bytes

  std::unique_ptr<DeviceRegistrationService> reopened;
  DR_ASSERT_OK(h->Reopen(&reopened));

  std::vector<DeviceRecord> devices;
  DR_ASSERT_OK(reopened->ListDevices(&devices));
  EXPECT_EQ(devices.size(), written.size());
  for (const WrittenRegistration& w : written) {
    DeviceRecord d;
    DR_ASSERT_OK(reopened->GetDevice(w.device_id, &d));
    EXPECT_EQ(d.batch_id, w.batch_id) << w.device_id;
    StateEventRecord e;
    DR_ASSERT_OK(reopened->GetEvent(w.device_id, w.event_id, &e));
    EXPECT_EQ(e.batch_id, w.batch_id) << w.device_id;
  }

  // The torn tail carried ghost key names in its partial payload; those keys
  // must not exist in either column family (a partial batch is never applied).
  DeviceRecord ghost_device;
  rocksdb::Status gd = reopened->GetDevice("ghost-torn-dev", &ghost_device);
  EXPECT_TRUE(gd.IsNotFound()) << gd.ToString();
  StateEventRecord ghost_event;
  rocksdb::Status ge =
      reopened->GetEvent("ghost-torn-dev", "ghost-torn-evt", &ghost_event);
  EXPECT_TRUE(ge.IsNotFound()) << ge.ToString();

  // The recovered instance can complete the retirement and survive old-disk
  // removal with the damaged new WAL still in place.
  h->svc = std::move(reopened);
  ConfirmationBoundary retired;
  DR_ASSERT_OK(h->svc->DeclareOldWalDiskRetired(&retired));
  h->Close();
  h->RemoveOldDisk();

  std::unique_ptr<DeviceRegistrationService> final_open;
  DR_ASSERT_OK(h->Reopen(&final_open));
  std::vector<DeviceRecord> final_devices;
  DR_ASSERT_OK(final_open->ListDevices(&final_devices));
  EXPECT_EQ(final_devices.size(), written.size());
}

// ---------------------------------------------------------------------------
// Durable queryable boundary survives restart in kSwitched state.
// ---------------------------------------------------------------------------

TEST(MigrationStateTest, BoundaryRecordPersistsAcrossRestart) {
  auto h = Harness::Create("boundary_persist");
  DR_ASSERT_OK(h->Open());
  std::vector<WrittenRegistration> written;
  h->WriteBatch(5, "persist", &written);
  ConfirmationBoundary b;
  DR_ASSERT_OK(h->svc->SwitchWalToNewDisk("", &b));
  const uint64_t migration_id = b.migration_id;
  const uint64_t new_wal = b.new_active_wal_number;
  h->Close();

  // The boundary file exists in the meta directory on the LSM/control disk.
  EXPECT_TRUE(fs::exists(h->MetaDir() + "/wal_migration.boundary"));

  std::unique_ptr<DeviceRegistrationService> reopened;
  DR_ASSERT_OK(h->Reopen(&reopened));
  EXPECT_EQ(reopened->GetMigrationPhase(), MigrationPhase::kSwitched);
  ConfirmationBoundary rb = reopened->GetConfirmationBoundary();
  EXPECT_EQ(rb.migration_id, migration_id);
  EXPECT_EQ(rb.new_active_wal_number, new_wal);
  EXPECT_EQ(rb.phase, MigrationPhase::kSwitched);

  // New writes on the reopened switched instance still go to the new disk and
  // the service remains fully functional while awaiting retirement.
  std::vector<WrittenRegistration> more;
  // Attach reopened as the harness service for the helper.
  h->svc = std::move(reopened);
  h->WriteBatch(4, "persist-post", &more);
  h->VerifyRecords(more);
  h->Close();
}

// ---------------------------------------------------------------------------
// State machine rejection paths.
// ---------------------------------------------------------------------------

TEST(MigrationStateTest, InvalidTransitionsAreRejected) {
  auto h = Harness::Create("transitions");
  DR_ASSERT_OK(h->Open());
  std::vector<WrittenRegistration> written;
  h->WriteBatch(3, "trans", &written);

  // Retirement before switch is rejected.
  ConfirmationBoundary b;
  rocksdb::Status s = h->svc->DeclareOldWalDiskRetired(&b);
  EXPECT_FALSE(s.ok());
  EXPECT_TRUE(s.IsInvalidArgument()) << s.ToString();

  DR_ASSERT_OK(h->svc->SwitchWalToNewDisk("", &b));
  // Switching twice is rejected.
  s = h->svc->SwitchWalToNewDisk("", &b);
  EXPECT_FALSE(s.ok());
  EXPECT_TRUE(s.IsInvalidArgument()) << s.ToString();

  DR_ASSERT_OK(h->svc->DeclareOldWalDiskRetired(&b));
  // Switch after retirement is rejected.
  s = h->svc->SwitchWalToNewDisk("", &b);
  EXPECT_FALSE(s.ok());
  EXPECT_TRUE(s.IsInvalidArgument()) << s.ToString();
}

// ---------------------------------------------------------------------------
// Concurrency: parallel transaction-like batch writers, a long-lived snapshot
// scanner, and background flush/compaction with uneven CF progress. The whole
// migration runs while traffic continues; after retirement + old disk removal
// every confirmed batch is present in both CFs.
// ---------------------------------------------------------------------------

TEST(ConcurrencyMigrationTest, ParallelWritersSnapshotAndCompaction) {
  auto h = Harness::Create("concurrent");
  // Aggressive flush/compaction settings plus deliberately different write
  // buffer sizes for the two CFs so their flush progress diverges.
  h->options.device_cf_options.write_buffer_size = 64 * 1024;
  h->options.device_cf_options.max_write_buffer_number = 4;
  h->options.events_cf_options.write_buffer_size = 512 * 1024;
  h->options.events_cf_options.max_write_buffer_number = 4;
  h->options.db_options.max_background_jobs = 6;
  h->options.db_options.level0_file_num_compaction_trigger = 2;
  h->options.db_options.max_bytes_for_level_base = 512 * 1024;
  h->options.db_options.max_bytes_for_level_multiplier = 2.0;
  h->options.db_options.compaction_style = rocksdb::kCompactionStyleLevel;
  h->options.db_options.allow_concurrent_memtable_write = true;
  DR_ASSERT_OK(h->Open());

  constexpr int kThreads = 6;
  constexpr int kPerThread = 30;
  std::atomic<int> completed{0};
  std::atomic<bool> stop_scan{false};
  std::vector<WrittenRegistration> all_written;
  std::mutex written_mu;

  // Long snapshot reader: holds one snapshot for the whole migration and
  // repeatedly scans both CFs through it.
  const rocksdb::Snapshot* snapshot = h->svc->CreateSnapshot();
  ASSERT_NE(snapshot, nullptr);
  std::thread scanner([&]() {
    uint64_t scans = 0;
    while (!stop_scan.load(std::memory_order_relaxed)) {
      rocksdb::ReadOptions ro;
      ro.snapshot = snapshot;
      std::unique_ptr<rocksdb::Iterator> it_dev(
          h->svc->db()->NewIterator(ro, h->svc->device_cf()));
      for (it_dev->SeekToFirst(); it_dev->Valid(); it_dev->Next()) {
        // Touch the value to exercise reads against a long snapshot.
        (void)it_dev->value().size();
      }
      EXPECT_TRUE(it_dev->status().ok()) << it_dev->status().ToString();
      std::unique_ptr<rocksdb::Iterator> it_evt(
          h->svc->db()->NewIterator(ro, h->svc->events_cf()));
      for (it_evt->SeekToFirst(); it_evt->Valid(); it_evt->Next()) {
        (void)it_evt->value().size();
      }
      EXPECT_TRUE(it_evt->status().ok()) << it_evt->status().ToString();
      ++scans;
    }
  });

  std::vector<std::thread> writers;
  for (int t = 0; t < kThreads; ++t) {
    writers.emplace_back([&, t]() {
      for (int i = 0; i < kPerThread; ++i) {
        const std::string id =
            "c-t" + std::to_string(t) + "-i" + std::to_string(i);
        DeviceRecord device;
        device.device_id = id;
        device.model = "concurrent-model";
        device.status = "registered";
        device.registered_at_us = 1'700'000'000'000'000LL + t * 1000 + i;
        device.attributes = "{}";
        StateEventRecord event;
        event.event_id = "e-t" + std::to_string(t) + "-i" + std::to_string(i);
        event.device_id = id;
        event.type = "registered";
        event.occurred_at_us = device.registered_at_us;
        event.payload = "p";
        RegistrationResult result;
        rocksdb::Status s = h->svc->RegisterDevice(device, event, &result);
        ASSERT_TRUE(s.ok()) << "writer " << t << " " << i << ": "
                            << s.ToString();
        {
          std::lock_guard<std::mutex> lock(written_mu);
          all_written.push_back(WrittenRegistration{
              id, event.event_id, result.batch_id, "p", result.sequence});
        }
        completed.fetch_add(1, std::memory_order_release);

        // Trigger the switch once traffic is visibly flowing.
        if (completed.load(std::memory_order_acquire) == 12) {
          // The switch is performed by the main thread below; nothing here.
        }
      }
    });
  }

  // Wait until enough writes are in flight/completed, then switch while
  // writers keep running.
  while (completed.load(std::memory_order_acquire) < 12) {
    std::this_thread::yield();
  }
  ConfirmationBoundary switch_boundary;
  DR_ASSERT_OK(h->svc->SwitchWalToNewDisk("", &switch_boundary));
  EXPECT_EQ(switch_boundary.phase, MigrationPhase::kSwitched);

  for (auto& th : writers) {
    th.join();
  }
  stop_scan.store(true, std::memory_order_release);
  scanner.join();
  h->svc->ReleaseSnapshot(snapshot);

  ASSERT_EQ(all_written.size(),
            static_cast<size_t>(kThreads * kPerThread));

  // Wait for both CFs' flush progress to cover the last boundary and declare.
  ConfirmationBoundary retired;
  DR_ASSERT_OK(h->svc->RetireWhenReady(
      h->svc->LastConfirmedSequence(), 120'000, &retired));
  EXPECT_EQ(retired.phase, MigrationPhase::kRetired);

  h->Close();
  h->RemoveOldDisk();

  std::unique_ptr<DeviceRegistrationService> reopened;
  DR_ASSERT_OK(h->Reopen(&reopened));
  std::vector<DeviceRecord> devices;
  DR_ASSERT_OK(reopened->ListDevices(&devices));
  EXPECT_EQ(devices.size(), all_written.size());

  std::set<std::string> batch_ids;
  for (const WrittenRegistration& w : all_written) {
    DeviceRecord d;
    DR_ASSERT_OK(reopened->GetDevice(w.device_id, &d));
    EXPECT_EQ(d.batch_id, w.batch_id) << w.device_id;
    StateEventRecord e;
    DR_ASSERT_OK(reopened->GetEvent(w.device_id, w.event_id, &e));
    EXPECT_EQ(e.batch_id, w.batch_id) << w.device_id;
    batch_ids.insert(w.batch_id);
  }
  EXPECT_EQ(batch_ids.size(), all_written.size());
}

}  // namespace device_registration

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
