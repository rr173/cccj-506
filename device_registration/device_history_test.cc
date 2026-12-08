//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

// End-to-end tests for the batch-id historical read view feature:
//   - as-of-batch reads with overwrite/ordering semantics,
//   - the 32-batch commit-order window and explicit error paths,
//   - in-process view pinning while the window advances,
//   - reopen after clean restart,
//   - torn WAL tail recovery,
//   - WAL disk retirement with only the new WAL disk + original DB dir,
//   - parallel writers + background compaction with concurrent view opens,
//   - the 64 MiB logical-size budget for the specified overwrite-heavy
//     16,384-registration workload with two long-lived pinned views.

#include <atomic>
#include <array>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <map>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <unistd.h>
#include <unordered_map>
#include <vector>

#include "gtest/gtest.h"

#include "device_registration_service.h"
#include "wal_disk_router.h"

namespace device_registration {
namespace {

namespace fs = std::filesystem;

#define HIST_EXPECT_OK(expr)                                                  \
  do {                                                                        \
    rocksdb::Status _h_s = (expr);                                            \
    EXPECT_TRUE(_h_s.ok()) << "status not OK: " << _h_s.ToString();           \
  } while (0)

#define HIST_ASSERT_OK(expr)                                                  \
  do {                                                                        \
    rocksdb::Status _h_s = (expr);                                            \
    ASSERT_TRUE(_h_s.ok()) << "status not OK: " << _h_s.ToString();           \
  } while (0)

// For value-returning helpers where a gtest fatal assertion's bare `return`
// would not compile: fail the process loudly instead.
#define HIST_CHECK_OK(expr)                                                   \
  do {                                                                        \
    rocksdb::Status _h_s = (expr);                                            \
    if (!_h_s.ok()) {                                                         \
      std::fprintf(stderr, "HIST_CHECK_OK failed: %s\n",                     \
                    _h_s.ToString().c_str());                                 \
      std::abort();                                                           \
    }                                                                         \
  } while (0)

uint64_t NextHistoryTestSeq() {
  static std::atomic<uint64_t> seq{0};
  return seq.fetch_add(1, std::memory_order_relaxed) + 1;
}

std::string MakeHistoryRoot(const std::string& test_name) {
  const std::string root =
      (fs::temp_directory_path() /
       ("drhist_" + test_name + "_" + std::to_string(::getpid()) + "_" +
        std::to_string(NextHistoryTestSeq())))
          .string();
  std::error_code ec;
  fs::remove_all(root, ec);
  fs::create_directories(root, ec);
  return root;
}

uint64_t DirectoryLogicalBytes(const std::string& dir) {
  uint64_t total = 0;
  std::error_code ec;
  if (!fs::exists(dir, ec)) {
    return 0;
  }
  for (const auto& entry : fs::recursive_directory_iterator(dir, ec)) {
    std::error_code size_ec;
    if (entry.is_regular_file(size_ec)) {
      auto size = entry.file_size(size_ec);
      if (!size_ec) {
        total += static_cast<uint64_t>(size);
      }
    }
  }
  return total;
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

// Append a truncated WAL record header/body to the newest WAL, modeling a
// process crash while a registration record was being written at the tail.
void AppendTornWalTail(const std::string& wal_dir) {
  std::vector<std::string> files = ListWalFiles(wal_dir);
  ASSERT_FALSE(files.empty()) << "no WAL files in " << wal_dir;
  std::ofstream out(files.back(), std::ios::binary | std::ios::app);
  ASSERT_TRUE(out.is_open()) << files.back();
  uint8_t header[7];
  const uint32_t crc = 0;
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

struct Written {
  std::string device_id;
  std::string event_id;
  std::string batch_id;
  std::string attributes;
  std::string payload;
  uint64_t rank = 0;
  uint64_t sequence = 0;
};

class HistoryHarness {
 public:
  std::string root;
  DeviceRegistrationServiceOptions options;
  std::unique_ptr<DeviceRegistrationService> svc;

  static std::unique_ptr<HistoryHarness> Create(const std::string& name) {
    auto h = std::make_unique<HistoryHarness>();
    h->root = MakeHistoryRoot(name);
    h->options.root_dir = h->root;
    return h;
  }

  rocksdb::Status Open() {
    return DeviceRegistrationService::Open(options, &svc);
  }
  void Close() { svc.reset(); }

  std::string OldWalDir() const { return root + "/wal-old"; }
  std::string NewWalDir() const { return root + "/wal-new"; }
  std::string DbDir() const { return root + "/db"; }

  DeviceRegistrationServiceOptions ReopenOptions() const {
    DeviceRegistrationServiceOptions o;
    o.root_dir = root;
    o.base_fs = options.base_fs;
    o.device_cf_options = options.device_cf_options;
    o.events_cf_options = options.events_cf_options;
    o.db_options = options.db_options;
    o.enable_batch_history = options.enable_batch_history;
    o.history_dir = options.history_dir;
    o.history_window_batches = options.history_window_batches;
    return o;
  }

  rocksdb::Status Reopen(std::unique_ptr<DeviceRegistrationService>* out) {
    return DeviceRegistrationService::Open(ReopenOptions(), out);
  }

  // Writes `count` single-device/single-event registrations with unique keys.
  std::vector<Written> WriteUnique(int count, const std::string& prefix,
                                   int start = 0) {
    std::vector<Written> all;
    all.reserve(count);
    for (int i = 0; i < count; ++i) {
      const int idx = start + i;
      Written w;
      w.device_id = prefix + "-dev-" + std::to_string(idx);
      w.event_id = prefix + "-evt-" + std::to_string(idx);
      DeviceRecord device;
      device.device_id = w.device_id;
      device.model = "history-model";
      device.status = "registered";
      device.registered_at_us = 1'700'000'000'000'000LL + idx;
      w.attributes = "{\"sn\":\"" + w.device_id + "\",\"v\":" +
                      std::to_string(idx) + "}";
      device.attributes = w.attributes;
      StateEventRecord event;
      event.event_id = w.event_id;
      event.device_id = w.device_id;
      event.type = "device_registered";
      event.occurred_at_us = device.registered_at_us;
      w.payload = "payload-" + std::to_string(idx);
      event.payload = w.payload;
      RegistrationResult result;
      HIST_CHECK_OK(svc->RegisterDevice(device, event, &result));
      w.batch_id = result.batch_id;
      w.rank = result.history_rank;
      w.sequence = result.sequence;
      all.push_back(std::move(w));
    }
    return all;
  }

  // Writes one registration on `device_id` using one of two alternating event
  // ids with independent attribute/payload blobs.
  Written WriteOverwrite(const std::string& device_id, int iteration,
                         const std::string& attr, const std::string& payload) {
    Written w;
    w.device_id = device_id;
    w.event_id = "alt-evt-" + std::to_string(iteration & 1);
    w.attributes = attr;
    w.payload = payload;
    DeviceRecord device;
    device.device_id = device_id;
    device.model = "alt-model";
    device.status = (iteration & 1) ? "active" : "registered";
    device.registered_at_us = 1'700'000'000'000'000LL + iteration;
    device.attributes = attr;
    StateEventRecord event;
    event.event_id = w.event_id;
    event.device_id = device_id;
    event.type = "overwrite";
    event.occurred_at_us = device.registered_at_us;
    event.payload = payload;
    RegistrationResult result;
    HIST_CHECK_OK(svc->RegisterDevice(device, event, &result));
    w.batch_id = result.batch_id;
    w.rank = result.history_rank;
    w.sequence = result.sequence;
    return w;
  }
};

// Independent replay oracle: given the ordered writes up to and including
// `upto` (0-based index in `writes`, which must be commit/rank order),
// verifies that `view` contains exactly the resulting state.
void VerifyViewMatchesReplay(const HistoryView& view,
                             const std::vector<Written>& writes, int upto) {
  std::map<std::string, DeviceRecord> expected_devices;
  std::map<std::pair<std::string, std::string>, StateEventRecord>
      expected_events;
  for (int i = 0; i <= upto; ++i) {
    const Written& w = writes[static_cast<size_t>(i)];
    DeviceRecord d;
    d.device_id = w.device_id;
    d.model = "history-model";
    d.status = "registered";
    d.registered_at_us = 1'700'000'000'000'000LL + i;
    d.attributes = w.attributes;
    d.batch_id = w.batch_id;
    expected_devices[w.device_id] = d;

    StateEventRecord e;
    e.event_id = w.event_id;
    e.device_id = w.device_id;
    e.type = "device_registered";
    e.occurred_at_us = d.registered_at_us;
    e.batch_id = w.batch_id;
    e.payload = w.payload;
    expected_events[{w.device_id, w.event_id}] = e;
  }

  std::vector<DeviceRecord> devices;
  HIST_ASSERT_OK(view.ListDevices(&devices));
  ASSERT_EQ(devices.size(), expected_devices.size());
  for (const auto& [id, expected] : expected_devices) {
    DeviceRecord actual;
    HIST_ASSERT_OK(view.GetDevice(id, &actual));
    // batch_id and attributes are the fields the oracle carries for every
    // stream kind; model/status/encoding round-trip are covered by the
    // main service suite.
    EXPECT_EQ(actual.batch_id, expected.batch_id) << id;
    EXPECT_EQ(actual.attributes, expected.attributes) << id;
  }
  for (const auto& [key, expected] : expected_events) {
    StateEventRecord actual;
    HIST_ASSERT_OK(view.GetEvent(key.first, key.second, &actual));
    EXPECT_EQ(actual.batch_id, expected.batch_id)
        << key.first << "/" << key.second;
    EXPECT_EQ(actual.payload, expected.payload)
        << key.first << "/" << key.second;
    std::vector<StateEventRecord> events;
    HIST_ASSERT_OK(view.ListEvents(key.first, &events));
    bool found = false;
    for (const auto& e : events) {
      if (e.event_id == key.second) {
        found = true;
        EXPECT_EQ(e.payload, expected.payload);
        EXPECT_EQ(e.batch_id, expected.batch_id);
      }
    }
    EXPECT_TRUE(found) << key.first << "/" << key.second;
  }
}

std::string RandomBlob(std::mt19937_64& rng, size_t size) {
  std::string blob(size, '\0');
  for (char& c : blob) {
    c = static_cast<char>(rng() & 0xffu);
  }
  return blob;
}

}  // namespace

// ---------------------------------------------------------------------------
// Basic as-of reads and overwrite semantics
// ---------------------------------------------------------------------------

TEST(HistoryViewTest, OpenByBatchIdShowsAsOfStateAndHidesLaterOverwrites) {
  auto h = HistoryHarness::Create("basic_view");
  HIST_ASSERT_OK(h->Open());

  const std::string device = "overwrite-dev";
  std::vector<Written> writes;
  std::mt19937_64 rng(0x1234);
  for (int i = 0; i < 16; ++i) {
    std::string attr = "attr-" + std::to_string(i) + "-" +
                       RandomBlob(rng, 32);
    std::string payload = "payload-" + std::to_string(i) + "-" +
                          RandomBlob(rng, 48);
    writes.push_back(h->WriteOverwrite(device, i, attr, payload));
  }
  ASSERT_EQ(writes.size(), 16u);

  // Every batch is still inside the 32-batch window. Open a view at every
  // batch and check the exact replayed state.
  for (int i = 0; i < 16; ++i) {
    std::unique_ptr<HistoryView> view;
    HIST_ASSERT_OK(h->svc->OpenHistoryView(writes[i].batch_id, &view));
    EXPECT_EQ(view->batch_id(), writes[i].batch_id);
    EXPECT_EQ(view->commit_rank(), writes[i].rank);

    DeviceRecord d;
    HIST_ASSERT_OK(view->GetDevice(device, &d));
    EXPECT_EQ(d.attributes, writes[i].attributes);
    EXPECT_EQ(d.batch_id, writes[i].batch_id);

    StateEventRecord e;
    const std::string expected_event = "alt-evt-" + std::to_string(i & 1);
    HIST_ASSERT_OK(view->GetEvent(device, expected_event, &e));
    EXPECT_EQ(e.payload, writes[i].payload);
    EXPECT_EQ(e.batch_id, writes[i].batch_id);

    // The alternate event id must hold the value from the latest earlier
    // write that used it, not from batch i unless i used that id.
    const int alt_idx = i - 1;  // the other id was last used at i-1
    if (alt_idx >= 0) {
      const std::string other_event =
          "alt-evt-" + std::to_string((i ^ 1) & 1);
      StateEventRecord other;
      HIST_ASSERT_OK(view->GetEvent(device, other_event, &other));
      EXPECT_EQ(other.payload, writes[alt_idx].payload);
      EXPECT_EQ(other.batch_id, writes[alt_idx].batch_id);
    }

    std::vector<StateEventRecord> events;
    HIST_ASSERT_OK(view->ListEvents(device, &events));
    EXPECT_LE(events.size(), 2u);
    // Event ids are returned in key order: alt-evt-0 before alt-evt-1.
    if (events.size() == 2) {
      EXPECT_LT(events[0].event_id, events[1].event_id);
    }
  }

  // Ordinary reads still return the newest values (the current semantics are
  // unchanged).
  DeviceRecord current_device;
  HIST_ASSERT_OK(h->svc->GetDevice(device, &current_device));
  EXPECT_EQ(current_device.attributes, writes[15].attributes);
  StateEventRecord current_evt0;
  HIST_ASSERT_OK(h->svc->GetEvent(device, "alt-evt-0", &current_evt0));
  EXPECT_EQ(current_evt0.payload, writes[14].payload);
  StateEventRecord current_evt1;
  HIST_ASSERT_OK(h->svc->GetEvent(device, "alt-evt-1", &current_evt1));
  EXPECT_EQ(current_evt1.payload, writes[15].payload);
}

// ---------------------------------------------------------------------------
// Window = last 32 complete commits; explicit errors for unknown/evicted ids
// ---------------------------------------------------------------------------

TEST(HistoryWindowTest, WindowIsLast32ByCommitOrderAndErrorsAreExplicit) {
  auto h = HistoryHarness::Create("window");
  HIST_ASSERT_OK(h->Open());
  std::vector<Written> writes = h->WriteUnique(45, "win");
  ASSERT_EQ(writes.size(), 45u);

  EXPECT_EQ(h->svc->HistoryWindowSize(), kDefaultHistoryWindowBatches);

  std::vector<std::string> ids;
  HIST_ASSERT_OK(h->svc->ListHistoryWindowBatches(&ids));
  ASSERT_EQ(ids.size(), 32u);
  for (int i = 0; i < 32; ++i) {
    EXPECT_EQ(ids[i], writes[13 + i].batch_id) << "window order at " << i;
  }

  // The oldest in-window batch (rank 14, index 13) opens and matches replay.
  {
    std::unique_ptr<HistoryView> view;
    HIST_ASSERT_OK(h->svc->OpenHistoryView(writes[13].batch_id, &view));
    VerifyViewMatchesReplay(*view, writes, 13);
  }
  // The newest batch opens and shows all 45 devices.
  {
    std::unique_ptr<HistoryView> view;
    HIST_ASSERT_OK(h->svc->OpenHistoryView(writes[44].batch_id, &view));
    VerifyViewMatchesReplay(*view, writes, 44);
  }

  // Rank 13 (index 12) just left the window, and rank 1 long left it: both
  // must fail with a clear NotFound error naming the batch/window.
  for (int old_index : {0, 12}) {
    std::unique_ptr<HistoryView> view;
    rocksdb::Status s = h->svc->OpenHistoryView(writes[old_index].batch_id,
                                                 &view);
    EXPECT_FALSE(s.ok());
    EXPECT_TRUE(s.IsNotFound()) << s.ToString();
    const std::string msg = s.ToString();
    EXPECT_NE(msg.find("history window"), std::string::npos) << msg;
    EXPECT_NE(msg.find(writes[old_index].batch_id), std::string::npos)
        << msg;
    EXPECT_EQ(view, nullptr);
  }

  // Completely unknown id.
  {
    std::unique_ptr<HistoryView> view;
    rocksdb::Status s =
        h->svc->OpenHistoryView("batch-does-not-exist-xyz", &view);
    EXPECT_FALSE(s.ok());
    EXPECT_TRUE(s.IsNotFound()) << s.ToString();
    EXPECT_NE(s.ToString().find("batch-does-not-exist-xyz"),
              std::string::npos);
    EXPECT_EQ(view, nullptr);
  }

  // The alternative API names all reach the same implementation.
  {
    std::unique_ptr<HistoryView> view;
    HIST_ASSERT_OK(h->svc->OpenHistoricalView(writes[44].batch_id, &view));
    EXPECT_EQ(view->batch_id(), writes[44].batch_id);
  }
  {
    std::unique_ptr<HistoryView> view;
    HIST_ASSERT_OK(
        h->svc->OpenBatchHistoryView(writes[43].batch_id, &view));
    EXPECT_EQ(view->batch_id(), writes[43].batch_id);
  }
  {
    std::unique_ptr<HistoryView> view;
    HIST_ASSERT_OK(h->svc->OpenBatchView(writes[42].batch_id, &view));
    EXPECT_EQ(view->batch_id(), writes[42].batch_id);
  }
}

TEST(HistoryWindowTest, BoundaryAtExactly32AndThen33) {
  auto h = HistoryHarness::Create("boundary");
  HIST_ASSERT_OK(h->Open());
  std::vector<Written> first32 = h->WriteUnique(32, "b32");
  std::vector<std::string> ids;
  HIST_ASSERT_OK(h->svc->ListHistoryWindowBatches(&ids));
  EXPECT_EQ(ids.size(), 32u);
  std::unique_ptr<HistoryView> v_first;
  HIST_ASSERT_OK(h->svc->OpenHistoryView(first32[0].batch_id, &v_first));

  std::vector<Written> one_more = h->WriteUnique(1, "b33", /*start=*/32);
  std::vector<std::string> ids2;
  HIST_ASSERT_OK(h->svc->ListHistoryWindowBatches(&ids2));
  ASSERT_EQ(ids2.size(), 32u);
  EXPECT_EQ(ids2.front(), first32[1].batch_id);
  EXPECT_EQ(ids2.back(), one_more[0].batch_id);

  // The rank-1 batch is now outside; opening it anew fails.
  std::unique_ptr<HistoryView> old;
  rocksdb::Status s =
      h->svc->OpenHistoryView(first32[0].batch_id, &old);
  EXPECT_FALSE(s.ok());
  EXPECT_TRUE(s.IsNotFound()) << s.ToString();

  // But the view opened before the window advanced stays pinned and exact.
  // It was opened at rank 1, when only the first registration existed, so it
  // materializes exactly that one device.
  DeviceRecord d;
  HIST_ASSERT_OK(v_first->GetDevice(first32[0].device_id, &d));
  EXPECT_EQ(d.batch_id, first32[0].batch_id);
  std::vector<DeviceRecord> devices;
  HIST_ASSERT_OK(v_first->ListDevices(&devices));
  EXPECT_EQ(devices.size(), 1u);
  EXPECT_EQ(devices[0].device_id, first32[0].device_id);
  std::vector<StateEventRecord> events;
  HIST_ASSERT_OK(v_first->ListEvents(first32[0].device_id, &events));
  EXPECT_EQ(events.size(), 1u);
  EXPECT_EQ(events[0].batch_id, first32[0].batch_id);
  v_first->Close();
  rocksdb::Status closed_s = v_first->GetDevice(first32[0].device_id, &d);
  EXPECT_FALSE(closed_s.ok());
}

// ---------------------------------------------------------------------------
// Already-open views stay frozen even as the window advances and GC runs
// ---------------------------------------------------------------------------

TEST(HistoryViewTest, OpenViewsRemainStableAfterWindowAdvancesAndGc) {
  auto h = HistoryHarness::Create("pinned");
  HIST_ASSERT_OK(h->Open());
  std::vector<Written> early = h->WriteUnique(32, "pin");

  std::unique_ptr<HistoryView> v_rank1;
  std::unique_ptr<HistoryView> v_rank31;
  HIST_ASSERT_OK(h->svc->OpenHistoryView(early[0].batch_id, &v_rank1));
  HIST_ASSERT_OK(h->svc->OpenHistoryView(early[30].batch_id, &v_rank31));

  // Advance well past multiple GC boundaries (GC every 64 retained frames).
  std::vector<Written> later = h->WriteUnique(220, "pin-late", /*start=*/32);
  ASSERT_EQ(later.size(), 220u);
  HIST_ASSERT_OK(h->svc->CompactBatchHistory());

  // Both pinned views still read their original eras.
  VerifyViewMatchesReplay(*v_rank1, early, 0);
  VerifyViewMatchesReplay(*v_rank31, early, 30);

  // A view at the newest batch sees all 252 devices.
  std::unique_ptr<HistoryView> v_newest;
  HIST_ASSERT_OK(h->svc->OpenHistoryView(later.back().batch_id, &v_newest));
  std::vector<DeviceRecord> all_devices;
  HIST_ASSERT_OK(v_newest->ListDevices(&all_devices));
  EXPECT_EQ(all_devices.size(), 252u);

  // The early ids can no longer be opened anew.
  for (const Written& w : {early[0], early[30]}) {
    std::unique_ptr<HistoryView> v;
    EXPECT_FALSE(h->svc->OpenHistoryView(w.batch_id, &v).ok());
  }

  // History files are bounded despite 252 unique registrations.
  const uint64_t hist_bytes = h->svc->BatchHistoryLogicalBytes();
  EXPECT_LT(hist_bytes, 16ull * 1024 * 1024)
      << "history dir bytes: " << hist_bytes;
}

// ---------------------------------------------------------------------------
// Reopen: window views are reconstructable from durable files
// ---------------------------------------------------------------------------

TEST(HistoryRestartTest, WindowViewsSurviveProcessRestart) {
  auto h = HistoryHarness::Create("restart");
  HIST_ASSERT_OK(h->Open());
  std::vector<Written> writes = h->WriteUnique(45, "rest");
  // Add overwrite traffic on a shared device to exercise replay baselines.
  const std::string shared = "rest-shared";
  std::vector<Written> overwrites;
  std::mt19937_64 rng(7);
  for (int i = 0; i < 20; ++i) {
    overwrites.push_back(h->WriteOverwrite(
        shared, i, "shared-attr-" + std::to_string(i),
        "shared-payload-" + std::to_string(i) + "-" + RandomBlob(rng, 16)));
  }
  const size_t total = writes.size() + overwrites.size();  // 65

  h->Close();
  std::unique_ptr<DeviceRegistrationService> reopened;
  HIST_ASSERT_OK(h->Reopen(&reopened));

  std::vector<std::string> ids;
  HIST_ASSERT_OK(reopened->ListHistoryWindowBatches(&ids));
  ASSERT_EQ(ids.size(), 32u);

  // The window is the last 32 commits across BOTH streams. Because the
  // unique writes and overwrites were interleaved sequentially in one
  // thread, ranks are exactly the push order: writes ranks 1..45, then
  // overwrites ranks 46..65. The last 32 ranks are 34..65.
  std::vector<Written> ordered = writes;
  ordered.insert(ordered.end(), overwrites.begin(), overwrites.end());
  ASSERT_EQ(ordered.size(), total);
  for (int i = 0; i < 32; ++i) {
    EXPECT_EQ(ids[i], ordered[total - 32 + i].batch_id);
  }

  // Every window batch opens after restart and replays exactly.
  for (size_t k = total - 32; k < total; ++k) {
    std::unique_ptr<HistoryView> view;
    HIST_ASSERT_OK(reopened->OpenHistoryView(ordered[k].batch_id, &view));
    // Build the replay oracle over the full ordered stream up to k.
    VerifyViewMatchesReplay(*view, ordered, static_cast<int>(k));
  }

  // Pre-window ids fail after restart with an explicit error.
  std::unique_ptr<HistoryView> old_view;
  rocksdb::Status s =
      reopened->OpenHistoryView(ordered[0].batch_id, &old_view);
  EXPECT_FALSE(s.ok());
  EXPECT_TRUE(s.IsNotFound()) << s.ToString();

  // Ordinary current reads still work after recovery.
  DeviceRecord d;
  HIST_ASSERT_OK(reopened->GetDevice(shared, &d));
  EXPECT_EQ(d.batch_id, overwrites.back().batch_id);
}

// ---------------------------------------------------------------------------
// Go-live: data written before the history feature was enabled is captured by
// the initial baseline and appears in every post-go-live view.
// ---------------------------------------------------------------------------

TEST(HistoryGoLiveTest, PreExistingDataAppearsInPostGoLiveViews) {
  auto h = HistoryHarness::Create("golive");
  // Phase 1: service runs with history disabled (the "before go-live" build).
  h->options.enable_batch_history = false;
  HIST_ASSERT_OK(h->Open());
  std::vector<Written> pre = h->WriteUnique(10, "prelive");
  h->Close();

  // Phase 2: reopen the same database directory with history enabled. The
  // go-live baseline must materialize the existing two-CF state.
  DeviceRegistrationServiceOptions live_options = h->ReopenOptions();
  live_options.enable_batch_history = true;
  live_options.history_dir = "";  // default <db>/batch_history
  std::unique_ptr<DeviceRegistrationService> live;
  HIST_ASSERT_OK(DeviceRegistrationService::Open(live_options, &live));

  std::vector<Written> post;
  for (int i = 0; i < 5; ++i) {
    Written w;
    w.device_id = "postlive-dev-" + std::to_string(i);
    w.event_id = "postlive-evt-" + std::to_string(i);
    DeviceRecord device;
    device.device_id = w.device_id;
    device.model = "live-model";
    device.status = "registered";
    device.registered_at_us = 1'700'000'000'000'100LL + i;
    w.attributes = "post-attr-" + std::to_string(i);
    device.attributes = w.attributes;
    StateEventRecord event;
    event.event_id = w.event_id;
    event.device_id = w.device_id;
    event.type = "registered";
    event.occurred_at_us = device.registered_at_us;
    w.payload = "post-payload-" + std::to_string(i);
    event.payload = w.payload;
    RegistrationResult result;
    HIST_CHECK_OK(live->RegisterDevice(device, event, &result));
    w.batch_id = result.batch_id;
    w.rank = result.history_rank;
    post.push_back(std::move(w));
  }
  ASSERT_EQ(post[0].rank, 1u);
  ASSERT_EQ(post[4].rank, 5u);

  // View at the first post-go-live batch: 10 pre-existing devices + 1 new.
  {
    std::unique_ptr<HistoryView> view;
    HIST_ASSERT_OK(live->OpenHistoryView(post[0].batch_id, &view));
    std::vector<DeviceRecord> devices;
    HIST_ASSERT_OK(view->ListDevices(&devices));
    EXPECT_EQ(devices.size(), 11u);
    for (const Written& w : pre) {
      DeviceRecord d;
      HIST_ASSERT_OK(view->GetDevice(w.device_id, &d));
      EXPECT_EQ(d.batch_id, w.batch_id);
      EXPECT_EQ(d.attributes, w.attributes);
      StateEventRecord e;
      HIST_ASSERT_OK(view->GetEvent(w.device_id, w.event_id, &e));
      EXPECT_EQ(e.batch_id, w.batch_id);
      EXPECT_EQ(e.payload, w.payload);
    }
    DeviceRecord newest;
    HIST_ASSERT_OK(view->GetDevice(post[0].device_id, &newest));
    EXPECT_EQ(newest.batch_id, post[0].batch_id);
  }

  // View at the fifth post-go-live batch: all 15 devices visible.
  {
    std::unique_ptr<HistoryView> view;
    HIST_ASSERT_OK(live->OpenHistoryView(post[4].batch_id, &view));
    std::vector<DeviceRecord> devices;
    HIST_ASSERT_OK(view->ListDevices(&devices));
    EXPECT_EQ(devices.size(), 15u);
    for (const Written& w : pre) {
      DeviceRecord d;
      HIST_ASSERT_OK(view->GetDevice(w.device_id, &d));
      EXPECT_EQ(d.batch_id, w.batch_id);
    }
    for (const Written& w : post) {
      DeviceRecord d;
      HIST_ASSERT_OK(view->GetDevice(w.device_id, &d));
      EXPECT_EQ(d.batch_id, w.batch_id);
      EXPECT_EQ(d.attributes, w.attributes);
    }
  }

  // Pre-go-live batch ids have no history frames and are rejected explicitly.
  std::unique_ptr<HistoryView> old_view;
  rocksdb::Status s = live->OpenHistoryView(pre[3].batch_id, &old_view);
  EXPECT_FALSE(s.ok());
  EXPECT_TRUE(s.IsNotFound()) << s.ToString();

  live->Close();

  // Reopen once more: the post-go-live window views still work and the
  // go-live baseline persists.
  std::unique_ptr<DeviceRegistrationService> live2;
  HIST_ASSERT_OK(DeviceRegistrationService::Open(live_options, &live2));
  std::vector<std::string> ids;
  HIST_ASSERT_OK(live2->ListHistoryWindowBatches(&ids));
  EXPECT_EQ(ids.size(), 5u);
  std::unique_ptr<HistoryView> view;
  HIST_ASSERT_OK(live2->OpenHistoryView(post[4].batch_id, &view));
  std::vector<DeviceRecord> devices;
  HIST_ASSERT_OK(view->ListDevices(&devices));
  EXPECT_EQ(devices.size(), 15u);
}

// ---------------------------------------------------------------------------
// Torn WAL tail: the half batch is excluded and does not shift/evict window
// ---------------------------------------------------------------------------

TEST(HistoryCrashTest, TornWalTailPreservesConfirmedWindowViews) {
  auto h = HistoryHarness::Create("torn_hist");
  HIST_ASSERT_OK(h->Open());
  std::vector<Written> writes = h->WriteUnique(40, "tornh");
  h->Close();

  AppendTornWalTail(h->OldWalDir());

  std::unique_ptr<DeviceRegistrationService> reopened;
  HIST_ASSERT_OK(h->Reopen(&reopened));

  std::vector<std::string> ids;
  HIST_ASSERT_OK(reopened->ListHistoryWindowBatches(&ids));
  ASSERT_EQ(ids.size(), 32u);
  // N=40 -> window ranks 9..40 -> indices 8..39. The rank-9 batch (index 8)
  // must still be openable: the torn tail must not count as a commit and must
  // not advance the window boundary.
  EXPECT_EQ(ids.front(), writes[8].batch_id);
  EXPECT_EQ(ids.back(), writes[39].batch_id);

  for (int i = 8; i < 40; ++i) {
    std::unique_ptr<HistoryView> view;
    HIST_ASSERT_OK(reopened->OpenHistoryView(writes[i].batch_id, &view));
    VerifyViewMatchesReplay(*view, writes, i);
  }
  // Ranks 1..8 are outside the window and must be rejected.
  for (int i = 0; i < 8; ++i) {
    std::unique_ptr<HistoryView> view;
    EXPECT_FALSE(reopened->OpenHistoryView(writes[i].batch_id, &view).ok());
  }

  // The garbage tail never materializes a ghost device in either CF.
  DeviceRecord ghost;
  EXPECT_TRUE(reopened->GetDevice("ghost-torn-dev", &ghost).IsNotFound());
}

// ---------------------------------------------------------------------------
// WAL disk retirement + old disk removal: history files live on the original
// DB directory and keep window views identical after reopen.
// ---------------------------------------------------------------------------

TEST(HistoryMigrationTest, WindowViewsSurviveRetirementAndOldDiskRemoval) {
  auto h = HistoryHarness::Create("hist_retire");
  HIST_ASSERT_OK(h->Open());

  std::vector<Written> before = h->WriteUnique(20, "hbefore");

  // Pin a pre-switch view while its batch is still in the window.
  std::unique_ptr<HistoryView> pinned_before_switch;
  HIST_ASSERT_OK(
      h->svc->OpenHistoryView(before[10].batch_id, &pinned_before_switch));
  std::vector<DeviceRecord> pinned_devices;
  HIST_ASSERT_OK(pinned_before_switch->ListDevices(&pinned_devices));
  ASSERT_EQ(pinned_devices.size(), 11u);  // ranks 1..11 touch dev-0..10

  ConfirmationBoundary switch_boundary;
  HIST_ASSERT_OK(h->svc->SwitchWalToNewDisk("", &switch_boundary));
  EXPECT_EQ(switch_boundary.phase, MigrationPhase::kSwitched);

  std::vector<Written> after = h->WriteUnique(25, "hafter", /*start=*/20);
  std::vector<Written> all = before;
  all.insert(all.end(), after.begin(), after.end());
  ASSERT_EQ(all.size(), 45u);

  // Capture a window view's full content before retirement for comparison
  // after the old disk is gone.
  std::unique_ptr<HistoryView> pre_retire_view;
  HIST_ASSERT_OK(h->svc->OpenHistoryView(all[40].batch_id, &pre_retire_view));
  std::vector<DeviceRecord> pre_devices;
  std::vector<StateEventRecord> pre_events;
  HIST_ASSERT_OK(pre_retire_view->ListDevices(&pre_devices));
  for (const auto& w : all) {
    std::vector<StateEventRecord> evs;
    HIST_ASSERT_OK(pre_retire_view->ListEvents(w.device_id, &evs));
    pre_events.insert(pre_events.end(), evs.begin(), evs.end());
  }

  ConfirmationBoundary retired;
  HIST_ASSERT_OK(h->svc->DeclareOldWalDiskRetired(&retired));
  EXPECT_EQ(retired.phase, MigrationPhase::kRetired);

  h->Close();
  std::error_code remove_ec;
  fs::remove_all(h->OldWalDir(), remove_ec);
  EXPECT_FALSE(fs::exists(h->OldWalDir()));

  std::unique_ptr<DeviceRegistrationService> reopened;
  HIST_ASSERT_OK(h->Reopen(&reopened));
  EXPECT_EQ(reopened->GetMigrationPhase(), MigrationPhase::kRetired);

  // The pinned in-process view from before the close remains self-contained
  // and exact.
  std::vector<DeviceRecord> pinned_devices_after;
  HIST_ASSERT_OK(
      pinned_before_switch->ListDevices(&pinned_devices_after));
  EXPECT_EQ(pinned_devices_after.size(), pinned_devices.size());
  for (size_t i = 0; i < pinned_devices.size(); ++i) {
    EXPECT_EQ(pinned_devices_after[i].batch_id,
              pinned_devices[i].batch_id);
    EXPECT_EQ(pinned_devices_after[i].attributes,
              pinned_devices[i].attributes);
  }

  // Window after reopen = ranks 14..45 (indices 13..44).
  std::vector<std::string> ids;
  HIST_ASSERT_OK(reopened->ListHistoryWindowBatches(&ids));
  ASSERT_EQ(ids.size(), 32u);
  for (int i = 0; i < 32; ++i) {
    EXPECT_EQ(ids[i], all[13 + i].batch_id);
  }

  // The same batch opened after retirement/old-disk removal reads exactly the
  // same results as before retirement.
  std::unique_ptr<HistoryView> post_retire_view;
  HIST_ASSERT_OK(
      reopened->OpenHistoryView(all[40].batch_id, &post_retire_view));
  std::vector<DeviceRecord> post_devices;
  HIST_ASSERT_OK(post_retire_view->ListDevices(&post_devices));
  ASSERT_EQ(post_devices.size(), pre_devices.size());
  for (size_t i = 0; i < pre_devices.size(); ++i) {
    EXPECT_EQ(post_devices[i].device_id, pre_devices[i].device_id);
    EXPECT_EQ(post_devices[i].batch_id, pre_devices[i].batch_id);
    EXPECT_EQ(post_devices[i].attributes, pre_devices[i].attributes);
  }
  std::vector<StateEventRecord> post_events;
  for (const auto& w : all) {
    std::vector<StateEventRecord> evs;
    HIST_ASSERT_OK(post_retire_view->ListEvents(w.device_id, &evs));
    post_events.insert(post_events.end(), evs.begin(), evs.end());
  }
  ASSERT_EQ(post_events.size(), pre_events.size());
  for (size_t i = 0; i < pre_events.size(); ++i) {
    EXPECT_EQ(post_events[i].event_id, pre_events[i].event_id);
    EXPECT_EQ(post_events[i].device_id, pre_events[i].device_id);
    EXPECT_EQ(post_events[i].payload, pre_events[i].payload);
    EXPECT_EQ(post_events[i].batch_id, pre_events[i].batch_id);
  }

  // Every window batch opens and replays correctly on the reopened instance.
  for (int k = 13; k < 45; ++k) {
    std::unique_ptr<HistoryView> view;
    HIST_ASSERT_OK(reopened->OpenHistoryView(all[k].batch_id, &view));
    VerifyViewMatchesReplay(*view, all, k);
  }

  // History files are on the original database directory and survive.
  EXPECT_TRUE(fs::exists(h->DbDir() + "/batch_history/baseline.dat"));
  EXPECT_TRUE(fs::exists(h->DbDir() + "/batch_history/journal.log"));
}

// ---------------------------------------------------------------------------
// Concurrency: parallel writers + aggressive flush/compaction while many
// views are opened; two early views stay pinned and readable at the end.
// ---------------------------------------------------------------------------

TEST(HistoryConcurrencyTest, ParallelWritersOpenViewsDuringCompaction) {
  auto h = HistoryHarness::Create("hist_concurrent");
  h->options.device_cf_options.write_buffer_size = 64 * 1024;
  h->options.device_cf_options.max_write_buffer_number = 4;
  h->options.events_cf_options.write_buffer_size = 256 * 1024;
  h->options.events_cf_options.max_write_buffer_number = 4;
  h->options.db_options.max_background_jobs = 6;
  h->options.db_options.level0_file_num_compaction_trigger = 2;
  h->options.db_options.max_bytes_for_level_base = 512 * 1024;
  h->options.db_options.max_bytes_for_level_multiplier = 2.0;
  h->options.db_options.compaction_style = rocksdb::kCompactionStyleLevel;
  h->options.db_options.allow_concurrent_memtable_write = true;
  HIST_ASSERT_OK(h->Open());

  constexpr int kThreads = 4;
  constexpr int kDevicesPerThread = 12;
  constexpr int kPerDevice = 40;  // 4*12*40 = 1920 registrations
  std::atomic<int> completed{0};
  std::atomic<int> view_opens_ok{0};
  std::atomic<bool> stop_opener{false};

  std::mutex written_mu;
  std::vector<Written> all_written;
  std::array<std::unique_ptr<HistoryView>, 2> held;
  std::mutex held_mu;

  auto check_view_own_batch = [&](const HistoryView& view,
                                  const Written& w) {
    StateEventRecord e;
    rocksdb::Status s =
        view.GetEvent(w.device_id, w.event_id, &e);
    EXPECT_TRUE(s.ok()) << s.ToString();
    EXPECT_EQ(e.payload, w.payload);
    EXPECT_EQ(e.batch_id, w.batch_id);
    DeviceRecord d;
    s = view.GetDevice(w.device_id, &d);
    EXPECT_TRUE(s.ok()) << s.ToString();
    EXPECT_EQ(d.attributes, w.attributes);
    EXPECT_EQ(d.batch_id, w.batch_id);
  };

  // Opener thread: repeatedly open views for recently completed batches and
  // verify the pinned batch's own records are exactly visible.
  std::thread opener([&]() {
    std::mt19937_64 rng(99);
    while (!stop_opener.load(std::memory_order_relaxed)) {
      std::vector<Written> snapshot;
      {
        std::lock_guard<std::mutex> lock(written_mu);
        const size_t take = std::min<size_t>(all_written.size(), 24);
        snapshot.assign(all_written.end() - take, all_written.end());
      }
      if (!snapshot.empty()) {
        const Written& w = snapshot[rng() % snapshot.size()];
        std::unique_ptr<HistoryView> view;
        rocksdb::Status s = h->svc->OpenHistoryView(w.batch_id, &view);
        if (s.ok()) {
          view_opens_ok.fetch_add(1, std::memory_order_relaxed);
          check_view_own_batch(*view, w);
        }
        // NotFound is expected when the sampled batch already left the window.
      }
      std::this_thread::yield();
    }
  });

  std::vector<std::thread> writers;
  for (int t = 0; t < kThreads; ++t) {
    writers.emplace_back([&, t]() {
      std::mt19937_64 rng(0xabc + t);
      for (int d = 0; d < kDevicesPerThread; ++d) {
        const std::string device =
            "hc-t" + std::to_string(t) + "-d" + std::to_string(d);
        for (int r = 0; r < kPerDevice; ++r) {
          Written w;
          w.device_id = device;
          w.event_id = "hc-evt-" + std::to_string(r & 1);
          w.attributes = "attr-" + std::to_string(t) + "-" +
                          std::to_string(d) + "-" + std::to_string(r) +
                          "-" + RandomBlob(rng, 40);
          w.payload = "payload-" + std::to_string(r) + "-" +
                       RandomBlob(rng, 64);
          DeviceRecord device_record;
          device_record.device_id = device;
          device_record.model = "hc-model";
          device_record.status = "registered";
          device_record.registered_at_us = 1'700'000'000'000'000LL +
                                           t * 100000 + d * 1000 + r;
          device_record.attributes = w.attributes;
          StateEventRecord event_record;
          event_record.event_id = w.event_id;
          event_record.device_id = device;
          event_record.type = "registered";
          event_record.occurred_at_us = device_record.registered_at_us;
          event_record.payload = w.payload;
          RegistrationResult result;
          rocksdb::Status s =
              h->svc->RegisterDevice(device_record, event_record, &result);
          ASSERT_TRUE(s.ok()) << s.ToString();
          w.batch_id = result.batch_id;
          w.rank = result.history_rank;
          w.sequence = result.sequence;
          {
            std::lock_guard<std::mutex> lock(written_mu);
            all_written.push_back(w);
          }
          completed.fetch_add(1, std::memory_order_release);

          // Pin views at the first two commits (well within the first 512).
          if (result.history_rank <= 2) {
            std::unique_ptr<HistoryView> view;
            s = h->svc->OpenHistoryView(result.batch_id, &view);
            ASSERT_TRUE(s.ok()) << s.ToString();
            std::lock_guard<std::mutex> lock(held_mu);
            held[result.history_rank - 1] = std::move(view);
          }
        }
      }
    });
  }
  for (auto& th : writers) {
    th.join();
  }
  stop_opener.store(true, std::memory_order_release);
  opener.join();

  ASSERT_EQ(completed.load(), kThreads * kDevicesPerThread * kPerDevice);
  EXPECT_GE(view_opens_ok.load(), 20);
  {
    std::lock_guard<std::mutex> lock(held_mu);
    ASSERT_NE(held[0], nullptr);
    ASSERT_NE(held[1], nullptr);
  }

  // Settle flush/compaction, then prove the early views are still exact.
  HIST_ASSERT_OK(h->svc->FlushAllColumnFamilies(true));
  rocksdb::CompactRangeOptions cro;
  HIST_ASSERT_OK(h->svc->db()->CompactRange(cro, h->svc->device_cf(),
                                           nullptr, nullptr));
  HIST_ASSERT_OK(h->svc->db()->CompactRange(cro, h->svc->events_cf(),
                                           nullptr, nullptr));
  HIST_ASSERT_OK(h->svc->CompactBatchHistory());

  for (int idx = 0; idx < 2; ++idx) {
    const Written* expected = nullptr;
    {
      std::lock_guard<std::mutex> lock(written_mu);
      for (const Written& w : all_written) {
        if (w.rank == static_cast<uint64_t>(idx + 1)) {
          expected = &w;
          break;
        }
      }
    }
    ASSERT_NE(expected, nullptr);
    std::lock_guard<std::mutex> lock(held_mu);
    check_view_own_batch(*held[idx], *expected);
    std::vector<StateEventRecord> events;
    HIST_ASSERT_OK(held[idx]->ListEvents(expected->device_id, &events));
    EXPECT_LE(events.size(), 2u);
  }
}

// ---------------------------------------------------------------------------
// The mandated storage budget scenario:
//   4 parallel writers, 128 devices, 16,384 sync registrations, each device
//   uses only two alternately overwritten event ids, each attribute and
//   payload is an independent 8 KiB pseudorandom byte string. Two views on
//   batches within the first 512 are opened and kept. After all writes,
//   flushes and full compaction, db + WAL + history files total <= 64 MiB.
// ---------------------------------------------------------------------------

TEST(HistoryStorageBenchmark,
     FourWriters_128Devices_16384Batches_64MiBBudget) {
  auto h = HistoryHarness::Create("hist_64m");
  // Deliberately use the default service configuration: no tuning of the
  // RocksDB options or per-CF options beyond what Open forces.
  HIST_ASSERT_OK(h->Open());

  constexpr int kWriters = 4;
  constexpr int kDevices = 128;
  constexpr int kTotalRegistrations = 16384;
  constexpr int kRegistrationsPerDevice = kTotalRegistrations / kDevices;  // 128
  constexpr size_t kBlobBytes = 8192;
  constexpr uint64_t kBudgetBytes = 64ull * 1024 * 1024;

  std::atomic<int> completed{0};
  std::mutex written_mu;
  std::vector<Written> all_written;
  all_written.reserve(kTotalRegistrations);
  std::array<std::unique_ptr<HistoryView>, 2> held_views;
  std::mutex held_mu;
  std::atomic<int> held_count{0};

  const auto start = std::chrono::steady_clock::now();

  std::vector<std::thread> writers;
  for (int t = 0; t < kWriters; ++t) {
    writers.emplace_back([&, t]() {
      std::mt19937_64 master(0x517cc1b727220a95ULL ^
                             (static_cast<uint64_t>(t) * 0x9e3779b97f4a7c15ULL));
      std::string attr(kBlobBytes, '\0');
      std::string payload(kBlobBytes, '\0');
      for (int d = t; d < kDevices; d += kWriters) {
        const std::string device_id = "bench-dev-" + std::to_string(d);
        for (int r = 0; r < kRegistrationsPerDevice; ++r) {
          // Each registration gets independent pseudorandom bytes for both
          // the state attribute and the event payload.
          std::mt19937_64 attr_rng(
              master() ^ (static_cast<uint64_t>(d) << 32) ^
              (static_cast<uint64_t>(r) * 0xd1b54a32d192ed03ULL));
          for (char& c : attr) {
            c = static_cast<char>(attr_rng() & 0xffu);
          }
          std::mt19937_64 payload_rng(
              master() ^ (static_cast<uint64_t>(d) << 32) ^
              (static_cast<uint64_t>(r) * 0x94d049bb133111ebULL) ^ 0xdead);
          for (char& c : payload) {
            c = static_cast<char>(payload_rng() & 0xffu);
          }

          Written w;
          w.device_id = device_id;
          w.event_id = "bench-evt-" + std::to_string(r & 1);
          w.attributes = attr;
          w.payload = payload;

          DeviceRecord device;
          device.device_id = device_id;
          device.model = "bench-model";
          device.status = "registered";
          device.registered_at_us =
              1'700'000'000'000'000LL + static_cast<int64_t>(d) * 1000 + r;
          device.attributes = attr;
          StateEventRecord event;
          event.event_id = w.event_id;
          event.device_id = device_id;
          event.type = "bench_update";
          event.occurred_at_us = device.registered_at_us;
          event.payload = payload;

          RegistrationResult result;
          rocksdb::Status s =
              h->svc->RegisterDevice(device, event, &result);
          ASSERT_TRUE(s.ok()) << "writer " << t << " d=" << d
                              << " r=" << r << ": " << s.ToString();
          w.batch_id = result.batch_id;
          w.rank = result.history_rank;
          w.sequence = result.sequence;
          {
            std::lock_guard<std::mutex> lock(written_mu);
            all_written.push_back(w);
          }
          completed.fetch_add(1, std::memory_order_release);

          // Open two views on two distinct batches among the first 512
          // commits (ranks 1 and 2) and keep them for the whole run.
          if (result.history_rank == 1 || result.history_rank == 2) {
            std::unique_ptr<HistoryView> view;
            s = h->svc->OpenHistoryView(result.batch_id, &view);
            ASSERT_TRUE(s.ok()) << "pin view rank " << result.history_rank
                                << ": " << s.ToString();
            std::lock_guard<std::mutex> lock(held_mu);
            held_views[result.history_rank - 1] = std::move(view);
            held_count.fetch_add(1, std::memory_order_release);
          }
        }
      }
    });
  }
  for (auto& th : writers) {
    th.join();
  }
  const auto writes_done = std::chrono::steady_clock::now();

  ASSERT_EQ(completed.load(), kTotalRegistrations);
  ASSERT_EQ(held_count.load(), 2);

  // All writes are synced; force flushes and a full compaction of the service
  // column families, then settle the history GC.
  HIST_ASSERT_OK(h->svc->FlushAllColumnFamilies(true));
  rocksdb::CompactRangeOptions compact_options;
  compact_options.exclusive_manual_compaction = false;
  HIST_ASSERT_OK(h->svc->db()->CompactRange(
      compact_options, h->svc->device_cf(), nullptr, nullptr));
  HIST_ASSERT_OK(h->svc->db()->CompactRange(
      compact_options, h->svc->events_cf(), nullptr, nullptr));
  HIST_ASSERT_OK(h->svc->CompactBatchHistory());
  HIST_ASSERT_OK(h->svc->FlushAllColumnFamilies(true));
  const auto settled = std::chrono::steady_clock::now();

  // Logical size accounting: the whole service root contains the database
  // directory (SST/MANIFEST/LOG and the history subdirectory), the routed WAL
  // physical directories and the meta control record.
  const uint64_t db_bytes = DirectoryLogicalBytes(h->DbDir());
  const uint64_t old_wal_bytes = DirectoryLogicalBytes(h->OldWalDir());
  const uint64_t new_wal_bytes = DirectoryLogicalBytes(h->NewWalDir());
  const uint64_t meta_bytes = DirectoryLogicalBytes(h->root + "/meta");
  const uint64_t history_bytes = h->svc->BatchHistoryLogicalBytes();
  const uint64_t total_bytes = DirectoryLogicalBytes(h->root);

  const auto write_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(writes_done - start)
          .count();
  const auto settle_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(settled - writes_done)
          .count();
  std::printf("[hist_64m] writes=%d write_ms=%lld settle_ms=%lld\n",
              completed.load(), static_cast<long long>(write_ms),
              static_cast<long long>(settle_ms));
  std::printf("[hist_64m] bytes: db=%llu (%.2f MiB) wal-old=%llu wal-new=%llu "
              "meta=%llu history-under-db=%llu total-root=%llu (%.2f MiB) "
              "budget=64 MiB\n",
              static_cast<unsigned long long>(db_bytes),
              db_bytes / 1048576.0,
              static_cast<unsigned long long>(old_wal_bytes),
              static_cast<unsigned long long>(new_wal_bytes),
              static_cast<unsigned long long>(meta_bytes),
              static_cast<unsigned long long>(history_bytes),
              static_cast<unsigned long long>(total_bytes),
              total_bytes / 1048576.0);

  EXPECT_LE(total_bytes, kBudgetBytes)
      << "logical on-disk size " << total_bytes << " exceeds 64 MiB budget; "
         "db=" << db_bytes << " wal-old=" << old_wal_bytes
      << " wal-new=" << new_wal_bytes << " history=" << history_bytes;

  // The recent 32-batch window is complete and openable.
  std::vector<std::string> window_ids;
  HIST_ASSERT_OK(h->svc->ListHistoryWindowBatches(&window_ids));
  ASSERT_EQ(window_ids.size(), 32u);
  {
    std::unordered_map<std::string, const Written*> by_batch;
    for (const Written& w : all_written) {
      by_batch[w.batch_id] = &w;
    }
    for (const std::string& id : window_ids) {
      auto it = by_batch.find(id);
      ASSERT_NE(it, by_batch.end()) << "window id missing from written set";
      std::unique_ptr<HistoryView> view;
      HIST_ASSERT_OK(h->svc->OpenHistoryView(id, &view));
      const Written* w = it->second;
      StateEventRecord e;
      HIST_ASSERT_OK(view->GetEvent(w->device_id, w->event_id, &e));
      EXPECT_EQ(e.payload, w->payload);
      DeviceRecord d;
      HIST_ASSERT_OK(view->GetDevice(w->device_id, &d));
      EXPECT_EQ(d.attributes, w->attributes);
    }
  }

  // The two views opened inside the first 512 batches are still readable and
  // return the original 8 KiB blobs exactly.
  for (int slot = 0; slot < 2; ++slot) {
    const uint64_t wanted_rank = static_cast<uint64_t>(slot + 1);
    const Written* expected = nullptr;
    for (const Written& w : all_written) {
      if (w.rank == wanted_rank) {
        expected = &w;
        break;
      }
    }
    ASSERT_NE(expected, nullptr) << "missing rank " << wanted_rank;
    std::unique_ptr<HistoryView>& view = held_views[slot];
    ASSERT_NE(view, nullptr);
    EXPECT_EQ(view->batch_id(), expected->batch_id);
    EXPECT_EQ(view->commit_rank(), wanted_rank);

    DeviceRecord d;
    HIST_ASSERT_OK(view->GetDevice(expected->device_id, &d));
    EXPECT_EQ(d.attributes.size(), kBlobBytes);
    EXPECT_EQ(d.attributes, expected->attributes);
    EXPECT_EQ(d.batch_id, expected->batch_id);

    StateEventRecord e;
    HIST_ASSERT_OK(view->GetEvent(expected->device_id, expected->event_id, &e));
    EXPECT_EQ(e.payload.size(), kBlobBytes);
    EXPECT_EQ(e.payload, expected->payload);
    EXPECT_EQ(e.batch_id, expected->batch_id);

    std::vector<StateEventRecord> events;
    HIST_ASSERT_OK(view->ListEvents(expected->device_id, &events));
    EXPECT_LE(events.size(), 2u);
    for (const StateEventRecord& ev : events) {
      EXPECT_EQ(ev.payload.size(), kBlobBytes);
    }
  }
}

}  // namespace device_registration

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
