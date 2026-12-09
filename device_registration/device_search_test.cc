//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

// End-to-end acceptance tests for the online-enableable troubleshooting
// (model + status) search index:
//   - exact model/status match, device-id byte order, one hit per device,
//     paired last-registration events and pagination boundaries,
//   - stable pinned cursors across status changes, event overwrites, new
//     registrations, flushes and compaction; fresh queries see new commits,
//   - online enablement with parallel writers (including eligibility changes)
//     and explicit not-ready status,
//   - persistence across restart without re-enabling,
//   - torn WAL tail recovery and a real SIGKILL during enablement followed by
//     reopen + completion,
//   - the representative 32,768-device / 2 KiB-attribute / 16-match P95
//     benchmark against the pre-change full-device-list procedure.

#include <atomic>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits.h>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#if defined(__linux__)
#include <fcntl.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

#include "gtest/gtest.h"

#include "device_search_store.h"

namespace device_registration {
namespace {

namespace fs = std::filesystem;

#define SEARCH_EXPECT_OK(expr)                                                 \
  do {                                                                         \
    rocksdb::Status _s_s = (expr);                                             \
    EXPECT_TRUE(_s_s.ok()) << "status not OK: " << _s_s.ToString();           \
  } while (0)

#define SEARCH_ASSERT_OK(expr)                                                 \
  do {                                                                         \
    rocksdb::Status _s_s = (expr);                                             \
    ASSERT_TRUE(_s_s.ok()) << "status not OK: " << _s_s.ToString();            \
  } while (0)

#define SEARCH_CHECK_OK(expr)                                                  \
  do {                                                                         \
    rocksdb::Status _s_s = (expr);                                             \
    if (!_s_s.ok()) {                                                          \
      std::fprintf(stderr, "SEARCH_CHECK_OK failed: %s\n",                     \
                    _s_s.ToString().c_str());                                  \
      std::abort();                                                           \
    }                                                                          \
  } while (0)

#define SEARCH_CHECK_TRUE(cond)                                               \
  do {                                                                         \
    if (!(cond)) {                                                             \
      std::fprintf(stderr, "SEARCH_CHECK_TRUE failed: %s:%d\n", __FILE__,      \
                    __LINE__);                                                 \
      std::abort();                                                           \
    }                                                                          \
  } while (0)

uint64_t NextSearchTestSeq() {
  static std::atomic<uint64_t> seq{0};
  return seq.fetch_add(1, std::memory_order_relaxed) + 1;
}

std::string MakeSearchRoot(const std::string& test_name) {
  const std::string root =
      (fs::temp_directory_path() /
       ("drsearch_" + test_name + "_" + std::to_string(::getpid()) + "_" +
        std::to_string(NextSearchTestSeq())))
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

// Same torn-tail model as the WAL/history suites: a 7-byte WAL header claiming
// a 4096-byte full record followed by only 64 payload bytes.
void AppendTornWalTail(const std::string& wal_dir) {
  std::vector<std::string> files = ListWalFiles(wal_dir);
  ASSERT_FALSE(files.empty()) << "no WAL files in " << wal_dir;
  const std::string newest = files.back();
  std::ofstream out(newest, std::ios::binary | std::ios::app);
  ASSERT_TRUE(out.is_open()) << newest;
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

struct SearchWritten {
  std::string device_id;
  std::string event_id;
  std::string model;
  std::string status;
  std::string payload;
  std::string attributes;
  std::string batch_id;
  uint64_t sequence = 0;
};

int64_t NextTimestamp() {
  static std::atomic<int64_t> ts{1'700'000'000'000'000LL};
  return ts.fetch_add(1, std::memory_order_relaxed);
}

// Builds an id whose numeric suffix is zero-padded so its byte order equals
// numeric order (the search index always orders by raw device-id bytes).
std::string PaddedId(const std::string& prefix, int value, int width) {
  char buf[64];
  std::snprintf(buf, sizeof(buf), "%s%0*d", prefix.c_str(), width, value);
  return std::string(buf);
}

SearchWritten WriteRegistration(DeviceRegistrationService* svc,
                                const std::string& device_id,
                                const std::string& model,
                                const std::string& status,
                                const std::string& event_id,
                                const std::string& payload,
                                const std::string& attributes = "") {
  DeviceRecord device;
  device.device_id = device_id;
  device.model = model;
  device.status = status;
  device.registered_at_us = NextTimestamp();
  device.attributes =
      attributes.empty() ? ("attributes-of-" + device_id) : attributes;

  StateEventRecord event;
  event.event_id = event_id;
  event.device_id = device_id;
  event.type = "fault_report";
  event.occurred_at_us = device.registered_at_us;
  event.payload = payload;

  RegistrationResult result;
  SEARCH_CHECK_OK(svc->RegisterDevice(device, event, &result));
  SearchWritten w;
  w.device_id = device_id;
  w.event_id = event_id;
  w.model = model;
  w.status = status;
  w.payload = payload;
  w.attributes = device.attributes;
  w.batch_id = result.batch_id;
  w.sequence = result.sequence;
  return w;
}

std::vector<DeviceSearchHit> DrainCursor(DeviceSearchQuery* query,
                                        size_t page_size) {
  std::vector<DeviceSearchHit> all;
  for (;;) {
    DeviceSearchPage page;
    SEARCH_CHECK_OK(query->NextPage(page_size, &page));
    for (auto& hit : page.hits) {
      all.push_back(std::move(hit));
    }
    if (!page.has_more) {
      break;
    }
  }
  return all;
}

std::vector<std::string> HitIds(const std::vector<DeviceSearchHit>& hits) {
  std::vector<std::string> ids;
  ids.reserve(hits.size());
  for (const auto& h : hits) {
    ids.push_back(h.device_id);
  }
  return ids;
}

std::vector<std::string> SortedIds(std::vector<std::string> ids) {
  std::sort(ids.begin(), ids.end());
  return ids;
}

class SearchHarness {
 public:
  std::string root;
  DeviceRegistrationServiceOptions options;
  std::unique_ptr<DeviceRegistrationService> svc;

  static std::unique_ptr<SearchHarness> Create(const std::string& name) {
    auto h = std::make_unique<SearchHarness>();
    h->root = MakeSearchRoot(name);
    h->options.root_dir = h->root;
    return h;
  }

  rocksdb::Status Open() {
    return DeviceRegistrationService::Open(options, &svc);
  }
  void Close() { svc.reset(); }

  // Reopen with the default options on the same layout, exactly as an
  // operator process restart would (search marker is recovered automatically).
  rocksdb::Status ReopenDefault(
      std::unique_ptr<DeviceRegistrationService>* out) {
    DeviceRegistrationServiceOptions o;
    o.root_dir = root;
    return DeviceRegistrationService::Open(o, out);
  }

  std::string OldWalDir() const { return root + "/wal-old"; }
  void AppendTornTail() { AppendTornWalTail(OldWalDir()); }
};

// ===========================================================================
// Correctness: exact match, byte order, dedup, paired events, paging.
// ===========================================================================

TEST(SearchCorrectnessTest, ExactMatchByteOrderPagingAndPairedEvents) {
  auto h = SearchHarness::Create("correctness");
  SEARCH_ASSERT_OK(h->Open());
  DeviceRegistrationService* svc = h->svc.get();

  // Search is unavailable before enablement with an explicit status.
  std::vector<DeviceSearchHit> early;
  rocksdb::Status early_s =
      svc->SearchDevices("M-A", "fault", 10, &early);
  EXPECT_FALSE(early_s.ok());
  EXPECT_TRUE(early_s.IsNotSupported()) << early_s.ToString();
  EXPECT_EQ(svc->GetDeviceSearchStatus().state, DeviceSearchState::kDisabled);

  SEARCH_ASSERT_OK(svc->EnableDeviceSearch(30000));
  EXPECT_TRUE(svc->IsDeviceSearchReady());
  EXPECT_EQ(svc->GetDeviceSearchStatus().state, DeviceSearchState::kReady);

  // IDs deliberately span ASCII byte order: '-' (0x2D), digits (0x30..),
  // uppercase (0x41..), lowercase (0x61..).
  const std::string model = "M-A";
  const std::string status = "fault";
  const std::vector<std::string> matching_ids = {
      "A-1", "B-2", "DEV-001", "DEV-002", "DEV-010", "DEV-100",
      "X-Y-Z", "dev-001"};
  std::map<std::string, SearchWritten> written;
  for (size_t i = 0; i < matching_ids.size(); ++i) {
    const std::string& id = matching_ids[i];
    written[id] = WriteRegistration(
        svc, id, model, status, "evt-" + id, "payload-" + id,
        "attr-" + id + "-" + std::to_string(i));
  }
  // Near-miss model/status pairs must not match (exact matching).
  WriteRegistration(svc, "DEV-003", "M-A", "online", "evt-DEV-003",
                    "p-online-status");
  WriteRegistration(svc, "DEV-004", "M-A2", "fault", "evt-DEV-004",
                    "p-model-miss");
  WriteRegistration(svc, "DEV-005", "M-A", "faulting", "evt-DEV-005",
                    "p-status-miss");
  WriteRegistration(svc, "DEV-006", "M-B", "fault", "evt-DEV-006",
                    "p-other-model");

  // The index was built before these writes; deltas keep it current. Give the
  // commit path no chance to lag (Apply is inline), then query.
  const std::vector<std::string> expected_order = SortedIds(matching_ids);

  // Page through with a small page size using the cursor API.
  std::unique_ptr<DeviceSearchQuery> query;
  SEARCH_ASSERT_OK(svc->OpenDeviceSearchQuery(model, status, &query));
  EXPECT_EQ(query->total_matches(), matching_ids.size());
  std::vector<DeviceSearchHit> all = DrainCursor(query.get(), 3);
  EXPECT_EQ(HitIds(all), expected_order);
  // Each device exactly once.
  const std::vector<std::string> all_ids_for_dedup = HitIds(all);
  std::set<std::string> unique_ids(all_ids_for_dedup.begin(),
                                   all_ids_for_dedup.end());
  EXPECT_EQ(unique_ids.size(), matching_ids.size());

  // Every hit carries the exact device state and the paired last event.
  for (const DeviceSearchHit& hit : all) {
    const SearchWritten& w = written.at(hit.device_id);
    EXPECT_EQ(hit.device.model, model);
    EXPECT_EQ(hit.device.status, status);
    EXPECT_EQ(hit.device.attributes, w.attributes);
    EXPECT_EQ(hit.batch_id, w.batch_id);
    EXPECT_EQ(hit.event.event_id, w.event_id);
    EXPECT_EQ(hit.event.payload, w.payload);
    EXPECT_EQ(hit.event.batch_id, w.batch_id);
    EXPECT_EQ(hit.event.device_id, hit.device_id);
    EXPECT_TRUE(hit.has_event);
  }

  // One-shot first page respects the limit and returns the byte-first slice.
  std::vector<DeviceSearchHit> first3;
  SEARCH_ASSERT_OK(svc->SearchDevices(model, status, 3, &first3));
  ASSERT_EQ(first3.size(), 3u);
  EXPECT_EQ(HitIds(first3),
            std::vector<std::string>(expected_order.begin(),
                                     expected_order.begin() + 3));

  // Page metadata via SearchDevicePage.
  DeviceSearchPage page;
  SEARCH_ASSERT_OK(svc->SearchDevicePage(model, status, 2, &page));
  EXPECT_EQ(page.offset, 0u);
  EXPECT_EQ(page.total_matches, matching_ids.size());
  EXPECT_TRUE(page.has_more);
  ASSERT_EQ(page.hits.size(), 2u);

  // Offset paging covers the same ordered set in slices.
  std::vector<std::string> offset_ids;
  for (size_t off = 0; off < matching_ids.size(); off += 3) {
    DeviceSearchPage op;
    SEARCH_ASSERT_OK(
        svc->SearchDevicesPage(model, status, off, 3, &op));
    for (const auto& hit : op.hits) {
      offset_ids.push_back(hit.device_id);
    }
  }
  EXPECT_EQ(offset_ids, expected_order);

  // Empty result is a successful empty page, not an error.
  std::vector<DeviceSearchHit> none;
  SEARCH_ASSERT_OK(svc->SearchDevices("NO-SUCH-MODEL", "fault", 10, &none));
  EXPECT_TRUE(none.empty());
  DeviceSearchPage empty_page;
  SEARCH_ASSERT_OK(svc->SearchDevicePage("M-A", "NO-SUCH-STATUS", 10,
                                         &empty_page));
  EXPECT_EQ(empty_page.total_matches, 0u);
  EXPECT_FALSE(empty_page.has_more);

  // Argument validation.
  EXPECT_TRUE(
      svc->SearchDevices("", "fault", 10, &none).IsInvalidArgument());
  EXPECT_TRUE(
      svc->SearchDevices("M-A", "", 10, &none).IsInvalidArgument());

  // Raw-pointer cursor variant + vocabulary alias.
  DeviceSearchQuery* raw = nullptr;
  SEARCH_ASSERT_OK(svc->OpenDeviceSearchQuery("M-A", "fault", &raw));
  ASSERT_NE(raw, nullptr);
  std::vector<DeviceSearchHit> raw_hits;
  SEARCH_ASSERT_OK(raw->NextPage(100, &raw_hits));
  EXPECT_EQ(raw_hits.size(), matching_ids.size());
  raw->Close();
  delete raw;

  std::unique_ptr<DeviceSearchQuery> alias_query;
  SEARCH_ASSERT_OK(svc->OpenTroubleshootQuery(model, status, &alias_query));
  EXPECT_EQ(alias_query->total_matches(), matching_ids.size());
  alias_query->Close();
}

TEST(SearchCorrectnessTest, QueryAliasesAndStoreAccess) {
  auto h = SearchHarness::Create("aliases");
  SEARCH_ASSERT_OK(h->Open());
  DeviceRegistrationService* svc = h->svc.get();
  SEARCH_ASSERT_OK(svc->EnableSearchIndex(30000));
  WriteRegistration(svc, "alias-dev-1", "ALIAS-M", "DOWN", "alias-evt-1",
                     "alias-payload");

  std::vector<DeviceSearchHit> hits;
  SEARCH_ASSERT_OK(svc->TroubleshootSearch("ALIAS-M", "DOWN", 10, &hits));
  ASSERT_EQ(hits.size(), 1u);
  EXPECT_EQ(hits[0].event.payload, "alias-payload");

  SEARCH_ASSERT_OK(
      svc->QueryDevicesByModelStatus("ALIAS-M", "DOWN", 10, &hits));
  ASSERT_EQ(hits.size(), 1u);
  SEARCH_ASSERT_OK(svc->SearchDeviceRegistry("ALIAS-M", "DOWN", 10, &hits));
  ASSERT_EQ(hits.size(), 1u);
  EXPECT_TRUE(svc->IsSearchReady());
  EXPECT_EQ(svc->GetSearchStatus().state, DeviceSearchState::kReady);
  EXPECT_NE(svc->device_search_store(), nullptr);
  EXPECT_GT(svc->DeviceSearchLogicalBytes(), 0u);
  SEARCH_ASSERT_OK(svc->CompactDeviceSearch());
}

// ===========================================================================
// Stability: a cursor pins the original result even after the world changes.
// ===========================================================================

TEST(SearchStabilityTest, CursorStaysPinnedUnderMutationsAndCompaction) {
  auto h = SearchHarness::Create("stable");
  // Aggressive flush/compaction so background data movement is guaranteed.
  h->options.device_cf_options.write_buffer_size = 64 * 1024;
  h->options.device_cf_options.level0_file_num_compaction_trigger = 2;
  h->options.db_options.max_background_compactions = 2;
  h->options.events_cf_options.write_buffer_size = 256 * 1024;
  SEARCH_ASSERT_OK(h->Open());
  DeviceRegistrationService* svc = h->svc.get();

  const std::string model = "STAB-M";
  const std::string status = "FAULT";
  const int kN = 12;
  std::vector<SearchWritten> original;
  for (int i = 0; i < kN; ++i) {
    const std::string id = PaddedId("STAB-DEV-", i, 2);
    original.push_back(WriteRegistration(
        svc, id, model, status, "STAB-EVT-" + std::to_string(i),
        "original-payload-" + std::to_string(i),
        "original-attr-" + std::to_string(i)));
  }
  SEARCH_ASSERT_OK(svc->EnableDeviceSearch(30000));

  // Open the stable cursor and consume the first page before mutating.
  std::unique_ptr<DeviceSearchQuery> cursor;
  SEARCH_ASSERT_OK(svc->OpenDeviceSearchQuery(model, status, &cursor));
  ASSERT_EQ(cursor->total_matches(), static_cast<size_t>(kN));
  DeviceSearchPage first_page;
  SEARCH_ASSERT_OK(cursor->NextPage(4, &first_page));
  ASSERT_EQ(first_page.hits.size(), 4u);
  const uint64_t pinned_seq = cursor->commit_sequence();

  // Mutate every matched device: change status (leaves the bucket), overwrite
  // the SAME event id with a new payload ("original event id covered"), and
  // rewrite attributes. Also add three brand-new matching devices.
  for (int i = 0; i < kN; ++i) {
    const std::string id = PaddedId("STAB-DEV-", i, 2);
    WriteRegistration(svc, id, model, "REPAIRED",
                       "STAB-EVT-" + std::to_string(i),
                       "overwritten-payload-" + std::to_string(i),
                       "new-attr-" + std::to_string(i));
  }
  std::vector<SearchWritten> newcomers;
  for (int i = 0; i < 3; ++i) {
    newcomers.push_back(WriteRegistration(
        svc, "STAB-NEW-" + std::to_string(i), model, status,
        "STAB-NEW-EVT-" + std::to_string(i),
        "newcomer-payload-" + std::to_string(i)));
  }

  // Force flushes and a full compaction of both CFs while the cursor is alive.
  SEARCH_ASSERT_OK(svc->FlushAllColumnFamilies(true));
  rocksdb::CompactRangeOptions cro;
  rocksdb::Status cs = svc->db()->CompactRange(cro, svc->device_cf(), nullptr,
                                              nullptr);
  EXPECT_TRUE(cs.ok()) << cs.ToString();
  cs = svc->db()->CompactRange(cro, svc->events_cf(), nullptr, nullptr);
  EXPECT_TRUE(cs.ok()) << cs.ToString();

  // Continue the ORIGINAL cursor: it must return the original 12 devices in
  // original order with original statuses and original event bytes.
  std::vector<DeviceSearchHit> rest = DrainCursor(cursor.get(), 4);
  ASSERT_EQ(rest.size(), static_cast<size_t>(kN - 4));
  std::vector<DeviceSearchHit> pinned = std::move(first_page.hits);
  pinned.insert(pinned.end(),
                std::make_move_iterator(rest.begin()),
                std::make_move_iterator(rest.end()));
  ASSERT_EQ(pinned.size(), static_cast<size_t>(kN));
  for (int i = 0; i < kN; ++i) {
    EXPECT_EQ(pinned[i].device_id, original[i].device_id) << i;
    EXPECT_EQ(pinned[i].device.status, status) << i;
    EXPECT_EQ(pinned[i].device.attributes, original[i].attributes) << i;
    EXPECT_EQ(pinned[i].event.event_id, original[i].event_id) << i;
    EXPECT_EQ(pinned[i].event.payload, original[i].payload) << i;
    EXPECT_EQ(pinned[i].batch_id, original[i].batch_id) << i;
  }
  EXPECT_EQ(cursor->commit_sequence(), pinned_seq);
  cursor->Close();

  // A new query after the mutations sees the new commit point: the old twelve
  // have left the FAULT bucket and only the three newcomers match.
  std::vector<DeviceSearchHit> fresh;
  SEARCH_ASSERT_OK(svc->SearchDevices(model, status, 100, &fresh));
  ASSERT_EQ(fresh.size(), newcomers.size());
  std::vector<std::string> fresh_ids = HitIds(fresh);
  const std::vector<std::string> expected_fresh = {
      "STAB-NEW-0", "STAB-NEW-1", "STAB-NEW-2"};
  EXPECT_EQ(fresh_ids, expected_fresh);
  for (const DeviceSearchHit& hit : fresh) {
    EXPECT_EQ(hit.device.status, status);
    EXPECT_NE(hit.event.payload.find("newcomer-payload"),
              std::string::npos);
  }

  // A cursor opened now pins the new world.
  std::unique_ptr<DeviceSearchQuery> cursor2;
  SEARCH_ASSERT_OK(svc->OpenDeviceSearchQuery(model, status, &cursor2));
  std::vector<DeviceSearchHit> now_hits = DrainCursor(cursor2.get(), 2);
  EXPECT_EQ(now_hits.size(), newcomers.size());
}

// ===========================================================================
// Online enablement with parallel writers and explicit not-ready state.
// ===========================================================================

TEST(SearchConcurrencyTest, ParallelWritersDuringOnlineEnable) {
  auto h = SearchHarness::Create("concurrency");
  h->options.device_cf_options.write_buffer_size = 64 * 1024;
  h->options.events_cf_options.write_buffer_size = 512 * 1024;
  h->options.device_cf_options.level0_file_num_compaction_trigger = 2;
  h->options.search_build_delay_us = 2000;  // widen the build window
  SEARCH_ASSERT_OK(h->Open());
  DeviceRegistrationService* svc = h->svc.get();

  const std::string model = "CONC-M";
  const std::vector<std::string> statuses = {"S1", "S2", "S3"};
  const int kDevices = 64;
  for (int i = 0; i < kDevices; ++i) {
    WriteRegistration(svc, "CONC-DEV-" + std::to_string(i), model, "S1",
                        "CONC-EVT-INIT-" + std::to_string(i), "init-payload");
  }

  std::atomic<int> writer_failures{0};
  std::atomic<uint64_t> writes_ok{0};
  std::vector<std::thread> writers;
  const int kThreads = 6;
  const int kPerThread = 40;
  std::atomic<bool> start{false};
  for (int t = 0; t < kThreads; ++t) {
    writers.emplace_back([&, t]() {
      while (!start.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      std::mt19937 rng(1234u + t);
      for (int i = 0; i < kPerThread; ++i) {
        const int d = static_cast<int>(rng() % kDevices);
        const std::string id = "CONC-DEV-" + std::to_string(d);
        const std::string st = statuses[rng() % statuses.size()];
        const std::string ev =
            "CONC-EVT-" + std::to_string(t) + "-" + std::to_string(i);
        DeviceRecord device;
        device.device_id = id;
        device.model = model;
        device.status = st;
        device.registered_at_us = NextTimestamp();
        device.attributes = "conc-attr-" + std::to_string(d);
        StateEventRecord event;
        event.event_id = ev;
        event.device_id = id;
        event.type = "fault_report";
        event.occurred_at_us = device.registered_at_us;
        event.payload =
            "conc-payload-" + std::to_string(t) + "-" + std::to_string(i);
        RegistrationResult result;
        rocksdb::Status s = svc->RegisterDevice(device, event, &result);
        if (s.ok()) {
          writes_ok.fetch_add(1, std::memory_order_relaxed);
        } else {
          writer_failures.fetch_add(1, std::memory_order_relaxed);
          std::fprintf(stderr, "concurrent register failed: %s\n",
                       s.ToString().c_str());
        }
      }
    });
  }

  start.store(true, std::memory_order_release);
  // Enable (blocking) while writers are active; the throttled backfill overlaps
  // the synchronized writes and the merge protocol keeps all deltas.
  SEARCH_ASSERT_OK(svc->EnableDeviceSearch(120000));
  for (auto& th : writers) {
    th.join();
  }
  EXPECT_EQ(writer_failures.load(), 0);
  EXPECT_EQ(writes_ok.load(),
            static_cast<uint64_t>(kThreads * kPerThread));

  // Authoritative reconciliation: every (model, status) bucket in the index
  // must equal the latest device CF state, with the correct paired event.
  std::vector<DeviceRecord> all_devices;
  SEARCH_ASSERT_OK(svc->ListDevices(&all_devices));
  std::map<std::pair<std::string, std::string>,
           std::vector<const DeviceRecord*>> expected;
  for (const DeviceRecord& d : all_devices) {
    expected[{d.model, d.status}].push_back(&d);
  }
  for (auto& kv : expected) {
    const std::string& m = kv.first.first;
    const std::string& st = kv.first.second;
    auto& recs = kv.second;
    std::sort(recs.begin(), recs.end(),
              [](const DeviceRecord* a, const DeviceRecord* b) {
                return a->device_id < b->device_id;
              });
    DeviceSearchPage page;
    SEARCH_ASSERT_OK(svc->SearchDevicePage(m, st, 100000, &page));
    ASSERT_EQ(page.hits.size(), recs.size())
        << "bucket " << m << "/" << st << " expected " << recs.size();
    for (size_t i = 0; i < recs.size(); ++i) {
      const DeviceRecord* d = recs[i];
      EXPECT_EQ(page.hits[i].device_id, d->device_id);
      EXPECT_EQ(page.hits[i].device.model, d->model);
      EXPECT_EQ(page.hits[i].device.status, d->status);
      EXPECT_EQ(page.hits[i].device.batch_id, d->batch_id);
      // The paired event is the one sharing the device's latest batch id.
      std::vector<StateEventRecord> events;
      SEARCH_ASSERT_OK(svc->ListEvents(d->device_id, &events));
      const StateEventRecord* paired = nullptr;
      for (const StateEventRecord& e : events) {
        if (e.batch_id == d->batch_id) {
          paired = &e;
          break;
        }
      }
      ASSERT_NE(paired, nullptr) << d->device_id;
      EXPECT_EQ(page.hits[i].event.event_id, paired->event_id);
      EXPECT_EQ(page.hits[i].event.payload, paired->payload);
      EXPECT_EQ(page.hits[i].batch_id, d->batch_id);
    }
  }
}

TEST(SearchStatusTest, ExplicitNotReadyWindowAndWait) {
  auto h = SearchHarness::Create("notready");
  h->options.search_build_delay_us = 20000;  // 20 ms per scanned device
  SEARCH_ASSERT_OK(h->Open());
  DeviceRegistrationService* svc = h->svc.get();

  for (int i = 0; i < 30; ++i) {
    WriteRegistration(svc, "NR-DEV-" + std::to_string(i), "NR-M", "NR-F",
                      "NR-EVT-" + std::to_string(i), "nr-payload");
  }

  // Waiting on a store that was never enabled is an explicit error.
  EXPECT_TRUE(svc->WaitForDeviceSearchReady(100).IsNotFound());

  SEARCH_ASSERT_OK(svc->StartDeviceSearchIndex());
  bool observed_building = false;
  bool early_incomplete = false;
  for (int i = 0; i < 50; ++i) {
    DeviceSearchStatusInfo st = svc->GetDeviceSearchStatus();
    if (st.state == DeviceSearchState::kBuilding) {
      observed_building = true;
    }
    std::vector<DeviceSearchHit> hits;
    rocksdb::Status s = svc->SearchDevices("NR-M", "NR-F", 8, &hits);
    if (s.IsIncomplete()) {
      early_incomplete = true;
    } else if (s.ok()) {
      break;  // build finished
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  EXPECT_TRUE(observed_building)
      << "expected to observe the building state with the throttled build";
  EXPECT_TRUE(early_incomplete)
      << "expected queries during build to return Incomplete";

  SEARCH_ASSERT_OK(svc->WaitForDeviceSearchReady(30000));
  EXPECT_TRUE(svc->IsDeviceSearchReady());
  std::vector<DeviceSearchHit> hits;
  SEARCH_ASSERT_OK(svc->SearchDevices("NR-M", "NR-F", 100, &hits));
  EXPECT_EQ(hits.size(), 30u);
}

TEST(SearchOptionTest, AutoEnableAtOpen) {
  auto h = SearchHarness::Create("autoopen");
  h->options.enable_device_search = true;
  SEARCH_ASSERT_OK(h->Open());
  DeviceRegistrationService* svc = h->svc.get();
  WriteRegistration(svc, "AUTO-1", "AUTO-M", "AUTO-F", "AUTO-E-1", "auto-p");
  SEARCH_ASSERT_OK(svc->WaitForDeviceSearchReady(30000));
  std::vector<DeviceSearchHit> hits;
  SEARCH_ASSERT_OK(svc->SearchDevices("AUTO-M", "AUTO-F", 10, &hits));
  ASSERT_EQ(hits.size(), 1u);
  EXPECT_EQ(hits[0].event.payload, "auto-p");
}

// ===========================================================================
// Restart persistence
// ===========================================================================

TEST(SearchRestartTest, ReadyIndexSurvivesRestartWithoutReenable) {
  auto h = SearchHarness::Create("restart");
  SEARCH_ASSERT_OK(h->Open());
  DeviceRegistrationService* svc = h->svc.get();

  struct Expected {
    std::string id;
    std::string model;
    std::string status;
    std::string event_id;
    std::string payload;
  };
  std::vector<Expected> expected;
  for (int i = 0; i < 40; ++i) {
    const std::string m = (i % 2 == 0) ? "RS-M1" : "RS-M2";
    const std::string st = (i % 3 == 0) ? "RS-FAULT" : "RS-OK";
    const std::string id = "RS-DEV-" + std::to_string(i);
    const std::string ev = "RS-EVT-" + std::to_string(i);
    const std::string payload = "rs-payload-" + std::to_string(i);
    WriteRegistration(svc, id, m, st, ev, payload);
    expected.push_back({id, m, st, ev, payload});
  }
  SEARCH_ASSERT_OK(svc->EnableDeviceSearch(30000));

  // Ten more registrations after the ready marker: these live in the delta
  // journal and must be replayed on restart.
  for (int i = 40; i < 50; ++i) {
    const std::string id = "RS-DEV-" + std::to_string(i);
    const std::string ev = "RS-EVT-" + std::to_string(i);
    const std::string payload = "rs-payload-" + std::to_string(i);
    WriteRegistration(svc, id, "RS-M1", "RS-FAULT", ev, payload);
    expected.push_back({id, "RS-M1", "RS-FAULT", ev, payload});
  }
  SEARCH_ASSERT_OK(svc->CompactDeviceSearch());
  h->Close();

  // Reopen with default options: the durable ready marker is recovered and
  // search serves immediately, with no Enable call.
  std::unique_ptr<DeviceRegistrationService> reopened;
  SEARCH_ASSERT_OK(h->ReopenDefault(&reopened));
  EXPECT_TRUE(reopened->IsDeviceSearchReady());
  DeviceSearchStatusInfo st = reopened->GetDeviceSearchStatus();
  EXPECT_EQ(st.state, DeviceSearchState::kReady);
  EXPECT_EQ(st.indexed_devices, expected.size());

  auto check_bucket = [&](const std::string& m, const std::string& s,
                          const std::set<std::string>& want_ids) {
    std::vector<DeviceSearchHit> hits;
    SEARCH_ASSERT_OK(reopened->SearchDevices(m, s, 1000, &hits));
    std::set<std::string> got;
    for (const auto& hit : hits) {
      got.insert(hit.device_id);
      const auto it = std::find_if(expected.begin(), expected.end(),
                                   [&](const Expected& e) {
                                     return e.id == hit.device_id;
                                   });
      ASSERT_NE(it, expected.end());
      EXPECT_EQ(hit.event.event_id, it->event_id);
      EXPECT_EQ(hit.event.payload, it->payload);
      EXPECT_EQ(hit.device.model, it->model);
      EXPECT_EQ(hit.device.status, it->status);
    }
    EXPECT_EQ(got, want_ids);
  };
  std::set<std::string> m1fault;
  std::set<std::string> m1ok;
  std::set<std::string> m2fault;
  std::set<std::string> m2ok;
  for (const auto& e : expected) {
    if (e.model == "RS-M1" && e.status == "RS-FAULT") {
      m1fault.insert(e.id);
    } else if (e.model == "RS-M1" && e.status == "RS-OK") {
      m1ok.insert(e.id);
    } else if (e.model == "RS-M2" && e.status == "RS-FAULT") {
      m2fault.insert(e.id);
    } else {
      m2ok.insert(e.id);
    }
  }
  check_bucket("RS-M1", "RS-FAULT", m1fault);
  check_bucket("RS-M1", "RS-OK", m1ok);
  check_bucket("RS-M2", "RS-FAULT", m2fault);
  check_bucket("RS-M2", "RS-OK", m2ok);

  // One more restart after a compact on the reopened process.
  SEARCH_ASSERT_OK(reopened->CompactDeviceSearch());
  reopened.reset();
  std::unique_ptr<DeviceRegistrationService> reopened2;
  SEARCH_ASSERT_OK(h->ReopenDefault(&reopened2));
  EXPECT_TRUE(reopened2->IsDeviceSearchReady());
  std::vector<DeviceSearchHit> hits;
  SEARCH_ASSERT_OK(
      reopened2->SearchDevices("RS-M1", "RS-FAULT", 1000, &hits));
  EXPECT_EQ(hits.size(), m1fault.size());
}

// ===========================================================================
// Torn WAL tail: the half registration is excluded; confirmed results complete.
// ===========================================================================

TEST(SearchCrashTest, TornWalTailPreservesConfirmedSearchResults) {
  auto h = SearchHarness::Create("torn_search");
  SEARCH_ASSERT_OK(h->Open());
  DeviceRegistrationService* svc = h->svc.get();

  const int kPre = 40;
  const int kPost = 5;
  const int kN = kPre + kPost;
  for (int i = 0; i < kPre; ++i) {
    const std::string id = PaddedId("TS-DEV-", i, 2);
    WriteRegistration(svc, id, "TS-M", "TS-FAULT",
                      "TS-EVT-" + std::to_string(i),
                      "ts-payload-" + std::to_string(i),
                      "ts-attr-" + std::to_string(i));
  }
  SEARCH_ASSERT_OK(svc->EnableDeviceSearch(30000));
  for (int i = kPre; i < kN; ++i) {
    const std::string id = PaddedId("TS-DEV-", i, 2);
    WriteRegistration(svc, id, "TS-M", "TS-FAULT",
                      "TS-EVT-" + std::to_string(i),
                      "ts-payload-" + std::to_string(i));
  }
  h->Close();

  // Fabricate the incomplete trailing WAL write (a crash while a registration
  // record is being appended).
  h->AppendTornTail();

  std::unique_ptr<DeviceRegistrationService> reopened;
  SEARCH_ASSERT_OK(h->ReopenDefault(&reopened));
  // The ready marker + snapshot/journal recover without re-enabling.
  SEARCH_ASSERT_OK(reopened->WaitForDeviceSearchReady(30000));

  std::vector<DeviceSearchHit> hits;
  SEARCH_ASSERT_OK(reopened->SearchDevices("TS-M", "TS-FAULT", 1000, &hits));
  ASSERT_EQ(hits.size(), static_cast<size_t>(kN));
  for (int i = 0; i < kN; ++i) {
    EXPECT_EQ(hits[i].device_id, PaddedId("TS-DEV-", i, 2));
    EXPECT_EQ(hits[i].event.payload,
              "ts-payload-" + std::to_string(i));
    EXPECT_EQ(hits[i].device.status, "TS-FAULT");
  }

  // The half-written registration never materializes in either CF or index.
  DeviceRecord ghost;
  EXPECT_TRUE(reopened->GetDevice("ghost-torn-dev", &ghost).IsNotFound());
  std::vector<DeviceSearchHit> ghost_hits;
  SEARCH_ASSERT_OK(
      reopened->SearchDevices("TS-M", "TS-FAULT", 1000, &ghost_hits));
  for (const auto& hit : ghost_hits) {
    EXPECT_NE(hit.device_id, "ghost-torn-dev");
  }
}

#if defined(__linux__)
// Helper test executed as a separate process by
// SearchCrashTest.KilledDuringEnableThenReopenAndComplete. When the environment
// marker is absent it skips immediately (so the normal suite run is fast).
TEST(SearchCrashTest, HelperCrashTarget) {
  const char* root_env = std::getenv("SEARCH_CRASH_HELPER_ROOT");
  if (root_env == nullptr) {
    SUCCEED();
    return;
  }
  const std::string root = root_env;
  const std::string ready_file = root + "/helper.ready";
  const std::string manifest = root + "/expected.tsv";

  DeviceRegistrationServiceOptions options;
  options.root_dir = root;
  // Slow enough that the parent can SIGKILL the process while the backfill is
  // still scanning (200 ms per device).
  options.search_build_delay_us = 200000;
  std::unique_ptr<DeviceRegistrationService> svc;
  SEARCH_CHECK_OK(DeviceRegistrationService::Open(options, &svc));

  std::ofstream manifest_out(manifest, std::ios::binary | std::ios::trunc);
  const int kBase = 24;
  for (int i = 0; i < kBase; ++i) {
    const bool match = (i % 2 == 0);  // 12 matches
    const std::string id = "KILL-DEV-" + std::to_string(i);
    const std::string m = "KILL-M";
    const std::string st = match ? "KILL-FAULT" : "KILL-OK";
    const std::string ev = "KILL-EVT-" + std::to_string(i);
    const std::string payload = "kill-payload-" + std::to_string(i);
    WriteRegistration(svc.get(), id, m, st, ev, payload);
    manifest_out << id << '\t' << ev << '\t' << payload << '\t'
                 << (match ? 1 : 0) << '\n';
  }
  manifest_out.flush();
  ASSERT_TRUE(manifest_out.good());

  // Start the throttled online build (durable building marker + thread).
  SEARCH_CHECK_OK(svc->StartDeviceSearchIndex());

  // Registrations while the build is in flight, including eligibility changes
  // and two more matching devices.
  for (int i = kBase; i < kBase + 4; ++i) {
    const bool match = (i < kBase + 2);  // two extra matches
    const std::string id = "KILL-DEV-" + std::to_string(i);
    const std::string st = match ? "KILL-FAULT" : "KILL-CHANGED";
    const std::string ev = "KILL-EVT-" + std::to_string(i);
    const std::string payload = "kill-payload-" + std::to_string(i);
    WriteRegistration(svc.get(), id, "KILL-M", st, ev, payload);
    manifest_out << id << '\t' << ev << '\t' << payload << '\t'
                 << (match ? 1 : 0) << '\n';
  }
  manifest_out.close();

  // Signal the parent that all confirmed data and the building marker exist.
  {
    std::ofstream ready(ready_file, std::ios::binary | std::ios::trunc);
    ready << "ready\n";
    ready.flush();
  }
  // Wait to be killed.
  for (int i = 0; i < 120; ++i) {
    std::this_thread::sleep_for(std::chrono::seconds(1));
  }
}

TEST(SearchCrashTest, KilledDuringEnableThenReopenAndComplete) {
  const std::string root = MakeSearchRoot("search_kill");
  const std::string ready_file = root + "/helper.ready";
  const std::string manifest = root + "/expected.tsv";
  const std::string helper_log = root + "/helper.log";

  char exe_path[PATH_MAX] = {0};
  const ssize_t path_len =
      ::readlink("/proc/self/exe", exe_path, sizeof(exe_path) - 1);
  ASSERT_GT(path_len, 0);
  exe_path[path_len] = '\0';

  const pid_t child = ::fork();
  ASSERT_GE(child, 0);
  if (child == 0) {
    // Redirect the helper's gtest output to a log, then re-exec this binary as
    // the helper test so the crash target is a clean process.
    int log_fd = ::open(helper_log.c_str(), O_WRONLY | O_CREAT | O_TRUNC,
                        0644);
    if (log_fd >= 0) {
      ::dup2(log_fd, STDOUT_FILENO);
      ::dup2(log_fd, STDERR_FILENO);
      if (log_fd > STDERR_FILENO) {
        ::close(log_fd);
      }
    }
    ::setenv("SEARCH_CRASH_HELPER_ROOT", root.c_str(), 1);
    ::execl(exe_path, exe_path,
            "--gtest_filter=SearchCrashTest.HelperCrashTarget",
            nullptr);
    ::_exit(127);
  }

  // Wait for the helper's ready signal.
  bool ready = false;
  for (int i = 0; i < 300; ++i) {
    std::error_code ec;
    if (fs::exists(ready_file, ec)) {
      ready = true;
      break;
    }
    ::usleep(100000);
  }
  ASSERT_TRUE(ready) << "crash helper never became ready; see "
                     << helper_log;

  // Let the throttled build enter its scan, then kill the process with SIGKILL
  // (abnormal exit, no destructors/Close).
  ::usleep(1200000);
  int wait_status = 0;
  ASSERT_EQ(::kill(child, SIGKILL), 0);
  ASSERT_EQ(::waitpid(child, &wait_status, 0), child);
  EXPECT_TRUE(WIFSIGNALED(wait_status) && WTERMSIG(wait_status) == SIGKILL);

  // A half registration at the WAL tail is added after the kill.
  AppendTornWalTail(root + "/wal-old");

  // Reopen in the test process and complete enablement from the recovered,
  // fully confirmed registry.
  std::unique_ptr<DeviceRegistrationService> reopened;
  DeviceRegistrationServiceOptions options;
  options.root_dir = root;
  SEARCH_ASSERT_OK(DeviceRegistrationService::Open(options, &reopened));
  SEARCH_ASSERT_OK(reopened->EnableDeviceSearch(120000));
  EXPECT_TRUE(reopened->IsDeviceSearchReady());

  // Load the manifest of registrations the helper confirmed.
  struct ExpectedRow {
    std::string id;
    std::string event_id;
    std::string payload;
    bool match;
  };
  std::vector<ExpectedRow> rows;
  std::ifstream min(manifest, std::ios::binary);
  ASSERT_TRUE(min.is_open());
  std::string line;
  while (std::getline(min, line)) {
    std::vector<std::string> fields;
    size_t start = 0;
    for (int col = 0; col < 4; ++col) {
      size_t tab = line.find('\t', start);
      fields.push_back(line.substr(start, tab - start));
      start = tab + 1;
    }
    ExpectedRow row{fields[0], fields[1], fields[2], fields[3] == "1"};
    rows.push_back(row);
  }
  ASSERT_EQ(rows.size(), 28u);
  size_t expected_matches = 0;
  for (const auto& r : rows) {
    if (r.match) {
      ++expected_matches;
    }
  }
  EXPECT_EQ(expected_matches, 14u);

  std::vector<DeviceSearchHit> hits;
  SEARCH_ASSERT_OK(
      reopened->SearchDevices("KILL-M", "KILL-FAULT", 1000, &hits));
  EXPECT_EQ(hits.size(), expected_matches);
  std::unordered_map<std::string, const DeviceSearchHit*> by_id;
  for (const auto& hit : hits) {
    by_id[hit.device_id] = &hit;
  }
  for (const auto& row : rows) {
    if (!row.match) {
      EXPECT_EQ(by_id.count(row.id), 0u) << row.id;
      continue;
    }
    auto it = by_id.find(row.id);
    ASSERT_NE(it, by_id.end()) << "missing confirmed match " << row.id;
    EXPECT_EQ(it->second->event.event_id, row.event_id);
    EXPECT_EQ(it->second->event.payload, row.payload);
  }

  // The torn half registration affects no result.
  DeviceRecord ghost;
  EXPECT_TRUE(reopened->GetDevice("ghost-torn-dev", &ghost).IsNotFound());
  reopened->Close();
}
#endif  // __linux__

// ===========================================================================
// Performance benchmark: the mandated representative library.
//
// 32,768 devices, ~2 KiB status attributes each; exactly 16 devices match the
// queried model+status and their ids are spread through the latter half of
// device-id byte order. Both the baseline (pre-change full device list +
// caller filter + paired event lookup) and the indexed query are measured
// warm, without parallel writes. The indexed independent query for the first
// 8 devices + events must have P95 below 1/8 of the baseline P95.
// ===========================================================================

TEST(SearchPerformanceBenchmark,
     Representative32768Devices_16Matches_P95UnderEighth) {
  constexpr int kDeviceCount = 32768;
  constexpr int kMatchCount = 16;
  constexpr int kAttributeBytes = 2048;
  constexpr size_t kFirstPage = 8;
  constexpr int kWarmupIterations = 20;
  constexpr int kTimedIterations = 200;

  const std::string model = "PERF-MODEL-X";
  const std::string status = "PERF-FAULT";
  // All in the latter half (>= 16384), ascending => byte-sorted match order.
  const std::vector<int> match_indices = {
      20000, 20700, 21400, 22100, 22800, 23500, 24200, 24900,
      25600, 26300, 27000, 27700, 28400, 29100, 29800, 30500};
  ASSERT_EQ(match_indices.size(), static_cast<size_t>(kMatchCount));
  std::set<int> match_set(match_indices.begin(), match_indices.end());

  auto h = SearchHarness::Create("perf32k");
  // Isolate the search path from the unrelated derived stores and speed up
  // bulk setup; the measured query path does not touch them.
  h->options.enable_batch_history = false;
  h->options.enable_subscriptions = false;
  h->options.sync_registration_writes = false;
  h->options.device_cf_options.write_buffer_size = 128 * 1024 * 1024;
  SEARCH_ASSERT_OK(h->Open());
  DeviceRegistrationService* svc = h->svc.get();

  std::string attribute_blob(kAttributeBytes, 'A');
  for (int i = 0; i < kAttributeBytes; i += 64) {
    attribute_blob[i] = static_cast<char>('A' + (i % 26));
  }

  auto device_id_for = [](int i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "DEV-%05d", i);
    return std::string(buf);
  };
  auto event_id_for = [](int i) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "EVT-%05d", i);
    return std::string(buf);
  };

  const auto setup_start = std::chrono::steady_clock::now();
  for (int i = 0; i < kDeviceCount; ++i) {
    const bool is_match = match_set.count(i) != 0;
    const std::string id = device_id_for(i);
    DeviceRecord device;
    device.device_id = id;
    device.model = is_match ? model : "PERF-OTHER-MODEL";
    device.status = is_match ? status : "PERF-ONLINE";
    device.registered_at_us = 1'700'000'000'000'000LL + i;
    device.attributes = attribute_blob;
    StateEventRecord event;
    event.event_id = event_id_for(i);
    event.device_id = id;
    event.type = is_match ? "fault_report" : "registered";
    event.occurred_at_us = device.registered_at_us;
    event.payload = "perf-event-payload-" + std::to_string(i);
    RegistrationResult result;
    SEARCH_CHECK_OK(svc->RegisterDevice(device, event, &result));
  }
  const auto setup_end = std::chrono::steady_clock::now();
  std::fprintf(stderr,
               "[perf] setup %d registrations in %.1f ms\n", kDeviceCount,
               std::chrono::duration<double, std::milli>(setup_end -
                                                          setup_start)
                   .count());

  SEARCH_ASSERT_OK(svc->EnableDeviceSearch(120000));
  DeviceSearchStatusInfo ready = svc->GetDeviceSearchStatus();
  ASSERT_TRUE(ready.ready) << ready.message;
  EXPECT_EQ(ready.indexed_devices, static_cast<uint64_t>(kDeviceCount));

  // Correctness of the indexed answer before measuring.
  DeviceSearchPage all_matches;
  SEARCH_ASSERT_OK(
      svc->SearchDevicePage(model, status, 1000, &all_matches));
  ASSERT_EQ(all_matches.total_matches, static_cast<size_t>(kMatchCount));
  ASSERT_EQ(all_matches.hits.size(), kMatchCount);
  for (size_t i = 0; i < kMatchCount; ++i) {
    EXPECT_EQ(all_matches.hits[i].device_id,
              device_id_for(match_indices[i]));
    EXPECT_EQ(all_matches.hits[i].device.attributes.size(),
              static_cast<size_t>(kAttributeBytes));
    EXPECT_EQ(all_matches.hits[i].event.event_id,
              event_id_for(match_indices[i]));
  }
  std::vector<std::string> expected_first8;
  for (int i = 0; i < static_cast<int>(kFirstPage); ++i) {
    expected_first8.push_back(device_id_for(match_indices[i]));
  }

  // ---- Baseline: the pre-change procedure (full device list, caller filter,
  // byte-order sort, then the paired event per first-8 device). ----
  auto baseline_query = [&]() -> std::vector<std::string> {
    std::vector<DeviceRecord> devices;
    SEARCH_CHECK_OK(svc->ListDevices(&devices));
    std::vector<const DeviceRecord*> matched;
    for (const DeviceRecord& d : devices) {
      if (d.model == model && d.status == status) {
        matched.push_back(&d);
      }
    }
    std::sort(matched.begin(), matched.end(),
              [](const DeviceRecord* a, const DeviceRecord* b) {
                return a->device_id < b->device_id;
              });
    std::vector<std::string> got_ids;
    const size_t take = std::min<size_t>(kFirstPage, matched.size());
    for (size_t i = 0; i < take; ++i) {
      const DeviceRecord* d = matched[i];
      std::vector<StateEventRecord> events;
      SEARCH_CHECK_OK(svc->ListEvents(d->device_id, &events));
      const StateEventRecord* paired = nullptr;
      for (const StateEventRecord& e : events) {
        if (e.batch_id == d->batch_id) {
          paired = &e;
          break;
        }
      }
      SEARCH_CHECK_TRUE(paired != nullptr);
      got_ids.push_back(d->device_id);
      // Touch the event payload/attributes so the measured work includes the
      // same data materialization as the indexed path.
      if (paired->payload.empty() || d->attributes.empty()) {
        std::abort();
      }
    }
    return got_ids;
  };

  // ---- Indexed query: one independent query, first 8 + paired events. ----
  auto search_query = [&]() -> std::vector<std::string> {
    std::vector<DeviceSearchHit> hits;
    SEARCH_CHECK_OK(svc->SearchDevices(model, status, kFirstPage, &hits));
    std::vector<std::string> ids;
    ids.reserve(hits.size());
    for (const DeviceSearchHit& hit : hits) {
      ids.push_back(hit.device_id);
      if (hit.device.attributes.size() != kAttributeBytes ||
          hit.event.payload.empty()) {
        std::abort();
      }
    }
    return ids;
  };

  // Cache warmup (both paths, no parallel writes).
  for (int i = 0; i < kWarmupIterations; ++i) {
    std::vector<std::string> b = baseline_query();
    SEARCH_CHECK_TRUE(b == expected_first8);
  }
  for (int i = 0; i < kWarmupIterations; ++i) {
    std::vector<std::string> s = search_query();
    SEARCH_CHECK_TRUE(s == expected_first8);
  }

  std::vector<double> baseline_us;
  std::vector<double> search_us;
  baseline_us.reserve(kTimedIterations);
  search_us.reserve(kTimedIterations);
  for (int i = 0; i < kTimedIterations; ++i) {
    auto t0 = std::chrono::steady_clock::now();
    std::vector<std::string> ids = baseline_query();
    auto t1 = std::chrono::steady_clock::now();
    SEARCH_CHECK_TRUE(ids == expected_first8);
    baseline_us.push_back(
        std::chrono::duration<double, std::micro>(t1 - t0).count());
  }
  for (int i = 0; i < kTimedIterations; ++i) {
    auto t0 = std::chrono::steady_clock::now();
    std::vector<std::string> ids = search_query();
    auto t1 = std::chrono::steady_clock::now();
    SEARCH_CHECK_TRUE(ids == expected_first8);
    search_us.push_back(
        std::chrono::duration<double, std::micro>(t1 - t0).count());
  }

  auto percentile = [](std::vector<double> samples, double p) {
    std::sort(samples.begin(), samples.end());
    const size_t rank =
        static_cast<size_t>(std::ceil(p * static_cast<double>(samples.size())));
    const size_t idx = std::min(rank, samples.size()) - 1;
    return samples[idx];
  };
  const double baseline_p95_us = percentile(baseline_us, 0.95);
  const double search_p95_us = percentile(search_us, 0.95);
  const double baseline_median_us = percentile(baseline_us, 0.50);
  const double search_median_us = percentile(search_us, 0.50);

  std::fprintf(stderr,
               "[perf] baseline full-list+filter+events: p50=%.1f us "
               "p95=%.1f us (%.3f ms)\n",
               baseline_median_us, baseline_p95_us, baseline_p95_us / 1000.0);
  std::fprintf(stderr,
               "[perf] indexed search first-8+events:     p50=%.1f us "
               "p95=%.1f us (%.3f ms)\n",
               search_median_us, search_p95_us, search_p95_us / 1000.0);
  std::fprintf(stderr,
               "[perf] P95 speedup = %.2fx (requirement: search_p95 < "
               "baseline_p95/8 = %.1f us)\n",
               baseline_p95_us / search_p95_us, baseline_p95_us / 8.0);

  // The mandated acceptance bar: indexed end-to-end P95 is under one eighth
  // of the pre-change full-list control P95.
  EXPECT_LT(search_p95_us * 8.0, baseline_p95_us)
      << "search P95 " << search_p95_us << "us; baseline P95 "
      << baseline_p95_us << "us; eighth threshold " << baseline_p95_us / 8.0;
}

}  // namespace
}  // namespace device_registration

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
