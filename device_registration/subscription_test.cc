//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

// End-to-end acceptance tests for named receiver subscriptions:
//   - create-by-name with an initial full-database copy at one commit point,
//   - same-name creation resuming the original progress (also after restart),
//   - re-reading the copy before and after confirmation,
//   - page delivery in commit order, one entry per registration, with the
//     device state and paired event always in the same entry,
//   - explicit durable acknowledgments, idempotent re-acks, re-readable
//     unacknowledged pages and fully independent subscription positions,
//   - restart after a torn WAL/journal tail: half-written registrations never
//     appear on a page and each receiver resumes at its persisted ack,
//   - the mandated backlog scenario: four writers, 64 devices, 6,000 sync
//     registrations, an online follower, an offline receiver that acks
//     nothing, full compaction, drain of the whole backlog, then cleanup +
//     full compaction with a 32 MiB logical-size budget and continued
//     delivery after another restart.

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <map>
#include <random>
#include <string>
#include <thread>
#include <unistd.h>
#include <unordered_map>
#include <vector>

#include "gtest/gtest.h"

#include "device_registration_service.h"
#include "subscription_store.h"
#include "wal_disk_router.h"

namespace device_registration {
namespace {

namespace fs = std::filesystem;

#define SUB_ASSERT_OK(expr)                                                   \
  do {                                                                        \
    rocksdb::Status _s_s = (expr);                                            \
    ASSERT_TRUE(_s_s.ok()) << "status not OK: " << _s_s.ToString();           \
  } while (0)

#define SUB_EXPECT_OK(expr)                                                   \
  do {                                                                        \
    rocksdb::Status _s_s = (expr);                                            \
    EXPECT_TRUE(_s_s.ok()) << "status not OK: " << _s_s.ToString();           \
  } while (0)

// For value-returning helpers where a gtest fatal assertion's bare `return`
// would not compile: fail the process loudly instead.
#define SUB_CHECK_OK(expr)                                                    \
  do {                                                                        \
    rocksdb::Status _s_s = (expr);                                            \
    if (!_s_s.ok()) {                                                         \
      std::fprintf(stderr, "SUB_CHECK_OK failed: %s\n",                       \
                    _s_s.ToString().c_str());                                  \
      std::abort();                                                           \
    }                                                                         \
  } while (0)

std::atomic<uint64_t> g_test_seq{0};

std::string MakeRoot(const std::string& name) {
  const std::string root =
      (fs::temp_directory_path() /
       ("drsub_" + name + "_" + std::to_string(::getpid()) + "_" +
        std::to_string(g_test_seq.fetch_add(1, std::memory_order_relaxed))))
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

// Appends a genuinely truncated WAL record at the tail, modeling a process
// crash while a registration was being written. The header claims a body
// longer than the bytes present, so point-in-time recovery hits EOF inside
// the record and drops it without applying any partial batch.
void AppendTornWalTail(const std::string& wal_dir) {
  std::vector<std::string> files = ListWalFiles(wal_dir);
  ASSERT_FALSE(files.empty()) << "no WAL files in " << wal_dir;
  std::ofstream out(files.back(), std::ios::binary | std::ios::app);
  ASSERT_TRUE(out.is_open()) << files.back();
  uint8_t header[7];
  const uint32_t crc = 0xdeadbeef;  // never reached: EOF comes first
  const uint16_t claimed_length = 4096;
  std::memcpy(header, &crc, 4);
  std::memcpy(header + 4, &claimed_length, 2);
  header[6] = 1;  // kFullType
  out.write(reinterpret_cast<const char*>(header), sizeof(header));
  // Only a small prefix of the claimed 4096-byte body is present.
  const std::string partial_payload(64, 'Q');
  out.write(partial_payload.data(),
            static_cast<std::streamsize>(partial_payload.size()));
  out.flush();
  ASSERT_TRUE(out.good());
}

// Appends a torn suffix to the subscription journal so recovery must
// truncate it.
void AppendTornSubscriptionTail(const std::string& root) {
  const std::string path = root + "/db/subscriptions/journal.log";
  std::ofstream out(path, std::ios::binary | std::ios::app);
  ASSERT_TRUE(out.is_open()) << path;
  const std::string junk(123, 'X');
  out.write(junk.data(), static_cast<std::streamsize>(junk.size()));
  out.flush();
  ASSERT_TRUE(out.good());
}

struct WriteRec {
  std::string device_id;
  std::string event_id;
  std::string batch_id;
  uint64_t sub_seq = 0;
  uint64_t rocksdb_sequence = 0;
};

class Harness {
 public:
  std::string root;
  DeviceRegistrationServiceOptions options;
  std::unique_ptr<DeviceRegistrationService> svc;

  static std::unique_ptr<Harness> Create(const std::string& name) {
    auto h = std::make_unique<Harness>();
    h->root = MakeRoot(name);
    h->options.root_dir = h->root;
    return h;
  }

  rocksdb::Status Open() {
    return DeviceRegistrationService::Open(options, &svc);
  }
  void Close() { svc.reset(); }

  rocksdb::Status Reopen() {
    DeviceRegistrationServiceOptions o;
    o.root_dir = root;
    o.base_fs = options.base_fs;
    o.device_cf_options = options.device_cf_options;
    o.events_cf_options = options.events_cf_options;
    o.db_options = options.db_options;
    o.enable_batch_history = options.enable_batch_history;
    o.history_dir = options.history_dir;
    o.history_window_batches = options.history_window_batches;
    o.enable_subscriptions = options.enable_subscriptions;
    o.subscription_dir = options.subscription_dir;
    return DeviceRegistrationService::Open(o, &svc);
  }

  WriteRec WriteOne(const std::string& device_id,
                    const std::string& event_id, const std::string& attr,
                    const std::string& payload, int64_t at_us = 0) {
    DeviceRecord device;
    device.device_id = device_id;
    device.model = "sub-model";
    device.status = "registered";
    device.registered_at_us =
        at_us == 0 ? 1'700'000'000'000'000LL + static_cast<int64_t>(
                                                    g_test_seq.load())
                   : at_us;
    device.attributes = attr;
    StateEventRecord event;
    event.event_id = event_id;
    event.device_id = device_id;
    event.type = "sub_update";
    event.occurred_at_us = device.registered_at_us;
    event.payload = payload;
    RegistrationResult result;
    SUB_CHECK_OK(svc->RegisterDevice(device, event, &result));
    WriteRec rec;
    rec.device_id = device_id;
    rec.event_id = event_id;
    rec.batch_id = result.batch_id;
    rec.sub_seq = result.subscription_seq;
    rec.rocksdb_sequence = result.sequence;
    return rec;
  }

  std::string DbDir() const { return root + "/db"; }
  std::string OldWalDir() const { return root + "/wal-old"; }
  std::string NewWalDir() const { return root + "/wal-new"; }
  std::string SubscriptionDir() const {
    return root + "/db/subscriptions";
  }
};

// Reads every unacknowledged page of `name` starting at `from_seq`, paging
// with `page_size` entries until the tip is reached.
std::vector<SubscriptionPageEntry> DrainToTip(
    DeviceRegistrationService* svc, const std::string& name,
    uint64_t from_seq, size_t page_size,
    const std::vector<SubscriptionPageEntry>* stop_before = nullptr) {
  std::vector<SubscriptionPageEntry> all;
  uint64_t next = from_seq;
  while (true) {
    SubscriptionPage page;
    SUB_CHECK_OK(
        svc->ReadSubscriptionPage(name, next, page_size, &page));
    for (const SubscriptionPageEntry& e : page.entries) {
      all.push_back(e);
      if (stop_before != nullptr &&
          all.size() == stop_before->size()) {
        return all;
      }
    }
    if (page.at_tip) {
      break;
    }
    if (page.entries.empty()) {
      std::fprintf(stderr,
                    "non-tip page returned no entries from %llu\n",
                    static_cast<unsigned long long>(next));
      std::abort();
    }
    next = page.last_seq + 1;
  }
  return all;
}

// Full materialized state of the live database (both service CFs).
std::map<std::string, std::string> LiveState(
    DeviceRegistrationService* svc) {
  std::map<std::string, std::string> state;
  rocksdb::ReadOptions ro;
  for (rocksdb::ColumnFamilyHandle* cf :
       {svc->device_cf(), svc->events_cf()}) {
    std::unique_ptr<rocksdb::Iterator> it(svc->db()->NewIterator(ro, cf));
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      state[it->key().ToString()] = it->value().ToString();
    }
    SUB_CHECK_OK(it->status());
  }
  return state;
}

// Replays an initial copy plus a registration stream into an empty key/value
// map, reproducing what the receiver database must look like.
std::map<std::string, std::string> Replay(
    const SubscriptionSnapshot& snapshot,
    const std::vector<SubscriptionPageEntry>& entries) {
  std::map<std::string, std::string> state;
  for (const auto& kv : snapshot.raw_kv()) {
    state[kv.first] = kv.second;
  }
  for (const SubscriptionPageEntry& e : entries) {
    state[e.device_key] = e.device_value;
    state[e.event_key] = e.event_value;
  }
  return state;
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
// Lifecycle: create, read the copy, confirm, then page.
// ---------------------------------------------------------------------------

TEST(SubscriptionLifecycleTest, CreateReadConfirmThenPageFromCommitPoint) {
  auto h = Harness::Create("lifecycle");
  SUB_ASSERT_OK(h->Open());

  // Some registrations exist before the subscription is created; they must
  // all appear in the initial copy.
  std::vector<WriteRec> before;
  for (int i = 0; i < 5; ++i) {
    before.push_back(h->WriteOne("dev-" + std::to_string(i), "evt-0",
                                 "attr-before-" + std::to_string(i),
                                 "payload-before-" + std::to_string(i)));
  }

  SubscriptionState st;
  SUB_ASSERT_OK(h->svc->CreateSubscription("receiver-a", &st));
  EXPECT_TRUE(st.snapshot_ready);
  EXPECT_FALSE(st.snapshot_confirmed);
  EXPECT_EQ(st.acked_seq, 0u);
  // The five pre-existing registrations are delivered via the materialized
  // copy, not the delivery journal, so the journal boundary at this first
  // subscription is 0 and paged registrations start at local sequence 1.
  const uint64_t boundary = st.snapshot_frame_count;
  EXPECT_EQ(boundary, 0u);

  // The copy is readable before confirmation and contains the pre-existing
  // devices and events at this commit point.
  std::unique_ptr<SubscriptionSnapshot> snapshot;
  SUB_ASSERT_OK(h->svc->ReadSubscriptionSnapshot("receiver-a", &snapshot));
  EXPECT_EQ(snapshot->boundary_frame_seq(), 0u);
  EXPECT_EQ(snapshot->DeviceKeys().size(), 5u);
  EXPECT_EQ(snapshot->EventKeys().size(), 5u);
  EXPECT_EQ(snapshot->key_value_count(), 10u);
  std::string raw;
  ASSERT_TRUE(snapshot->GetRawValue(DeviceKey("dev-2"), &raw));
  DeviceRecord dev;
  ASSERT_TRUE(DecodeDeviceRecord(raw, &dev));
  EXPECT_EQ(dev.attributes, "attr-before-2");

  // Registrations after create do not mutate the copy, but do land on pages.
  std::vector<WriteRec> after;
  for (int i = 0; i < 7; ++i) {
    after.push_back(h->WriteOne("new-dev-" + std::to_string(i), "evt-x",
                                "attr-after", "payload-after"));
  }
  std::unique_ptr<SubscriptionSnapshot> snapshot_again;
  SUB_ASSERT_OK(
      h->svc->ReadSubscriptionSnapshot("receiver-a", &snapshot_again));
  EXPECT_EQ(snapshot_again->DeviceKeys().size(), 5u);
  EXPECT_EQ(snapshot_again->rocksdb_sequence(),
            snapshot->rocksdb_sequence());

  // Paging is rejected until the copy is confirmed.
  SubscriptionPage page;
  rocksdb::Status s = h->svc->ReadSubscriptionPage("receiver-a", 1, 16, &page);
  EXPECT_TRUE(s.IsInvalidArgument()) << s.ToString();

  SUB_ASSERT_OK(h->svc->ConfirmSubscriptionSnapshot("receiver-a"));
  // Confirmation is idempotent.
  SUB_ASSERT_OK(h->svc->ConfirmSubscriptionSnapshot("receiver-a"));
  SUB_ASSERT_OK(h->svc->GetSubscriptionState("receiver-a", &st));
  EXPECT_TRUE(st.snapshot_confirmed);

  // The seven later registrations are delivered as this subscription's
  // local sequences 1..7 in commit order.
  std::vector<SubscriptionPageEntry> entries =
      DrainToTip(h->svc.get(), "receiver-a", 1, 4);
  ASSERT_EQ(entries.size(), 7u);
  for (size_t i = 0; i < entries.size(); ++i) {
    EXPECT_EQ(entries[i].seq, i + 1);
    EXPECT_EQ(entries[i].registration_id, after[i].batch_id);
    EXPECT_EQ(entries[i].rocksdb_sequence, after[i].rocksdb_sequence);
    // The two parts of one registration travel together.
    DeviceRecord d;
    StateEventRecord e;
    ASSERT_TRUE(DecodeDeviceRecord(entries[i].device_value, &d));
    ASSERT_TRUE(DecodeEventRecord(entries[i].event_value, &e));
    EXPECT_EQ(d.device_id, e.device_id);
    EXPECT_EQ(d.batch_id, e.batch_id);
    EXPECT_EQ(d.batch_id, after[i].batch_id);
    EXPECT_EQ(entries[i].device_key, DeviceKey(after[i].device_id));
    EXPECT_EQ(entries[i].event_key,
              EventKey(after[i].device_id, after[i].event_id));
  }

  // Replaying the copy plus every page reproduces the live database state.
  std::map<std::string, std::string> expected = LiveState(h->svc.get());
  std::map<std::string, std::string> got = Replay(*snapshot, entries);
  EXPECT_EQ(got, expected);
}

// ---------------------------------------------------------------------------
// Same-name creation resumes the original progress; unknown names error.
// ---------------------------------------------------------------------------

TEST(SubscriptionLifecycleTest, SameNameResumesProgressAndUnknownNameErrors) {
  auto h = Harness::Create("resume");
  SUB_ASSERT_OK(h->Open());
  for (int i = 0; i < 4; ++i) {
    h->WriteOne("d", "e", "a", "p");
  }

  SubscriptionState first;
  SUB_ASSERT_OK(h->svc->CreateSubscription("persistent", &first));
  const uint64_t snap_seq = first.snapshot_rocksdb_sequence;
  SUB_ASSERT_OK(h->svc->ConfirmSubscriptionSnapshot("persistent"));
  for (int i = 0; i < 6; ++i) {
    h->WriteOne("d", "e", "a", "p");
  }
  // Ack the first three post-copy registrations (local sequences).
  SUB_ASSERT_OK(h->svc->AckSubscription("persistent", 3));

  // Re-creating with the same name must not move the commit point or the
  // acked position.
  SubscriptionState again;
  SUB_ASSERT_OK(h->svc->CreateSubscription("persistent", &again));
  EXPECT_EQ(again.snapshot_rocksdb_sequence, snap_seq);
  EXPECT_EQ(again.acked_seq, 3u);
  EXPECT_TRUE(again.snapshot_confirmed);

  // The same name also resumes after the registration process restarts.
  h->Close();
  SUB_ASSERT_OK(h->Reopen());
  SubscriptionState recovered;
  SUB_ASSERT_OK(h->svc->CreateSubscription("persistent", &recovered));
  EXPECT_EQ(recovered.snapshot_rocksdb_sequence, snap_seq);
  EXPECT_EQ(recovered.acked_seq, 3u);
  EXPECT_TRUE(recovered.snapshot_confirmed);

  // Pages resume exactly at the persisted ack; the earlier ones are released.
  SubscriptionPage page;
  SUB_ASSERT_OK(h->svc->ReadSubscriptionPage(
      "persistent", recovered.acked_seq + 1, 16, &page));
  ASSERT_GE(page.entries.size(), 1u);
  EXPECT_EQ(page.entries.front().seq, recovered.acked_seq + 1);

  // A different name starts an independent subscription at the new tip.
  SubscriptionState other;
  SUB_ASSERT_OK(h->svc->CreateSubscription("other", &other));
  EXPECT_GT(other.snapshot_frame_count, recovered.snapshot_frame_count);
  EXPECT_EQ(other.acked_seq, 0u);
  EXPECT_FALSE(other.snapshot_confirmed);

  // Unknown names are explicit.
  std::unique_ptr<SubscriptionSnapshot> snap;
  EXPECT_TRUE(h->svc->ReadSubscriptionSnapshot("nobody", &snap).IsNotFound());
  SubscriptionState dummy;
  EXPECT_TRUE(h->svc->GetSubscriptionState("nobody", &dummy).IsNotFound());
  EXPECT_TRUE(h->svc->AckSubscription("nobody", 1).IsNotFound());
}

// ---------------------------------------------------------------------------
// Pagination, re-reads, idempotent acks and independent positions.
// ---------------------------------------------------------------------------

TEST(SubscriptionDeliveryTest, PagingRereadsAcksAndIndependentPositions) {
  auto h = Harness::Create("paging");
  SUB_ASSERT_OK(h->Open());

  SubscriptionState sa;
  SUB_ASSERT_OK(h->svc->CreateSubscription("alpha", &sa));
  SUB_ASSERT_OK(h->svc->ConfirmSubscriptionSnapshot("alpha"));

  const int kWrites = 20;
  std::vector<WriteRec> writes;
  for (int i = 0; i < kWrites; ++i) {
    writes.push_back(h->WriteOne(
        "dev-" + std::to_string(i % 4), "evt-" + std::to_string(i % 2),
        "attr-" + std::to_string(i), "payload-" + std::to_string(i)));
  }

  // Page with a small page size; every registration appears exactly once and
  // sequences are gap-free.
  std::vector<SubscriptionPageEntry> all;
  uint64_t next = 1;
  int page_count = 0;
  while (true) {
    SubscriptionPage page;
    SUB_ASSERT_OK(h->svc->ReadSubscriptionPage("alpha", next, 3, &page));
    ++page_count;
    for (const auto& e : page.entries) {
      all.push_back(e);
    }
    if (page.at_tip) {
      break;
    }
    next = page.last_seq + 1;
  }
  EXPECT_GT(page_count, 1);
  ASSERT_EQ(all.size(), static_cast<size_t>(kWrites));
  for (size_t i = 0; i < all.size(); ++i) {
    EXPECT_EQ(all[i].seq, i + 1);
    EXPECT_EQ(all[i].registration_id, writes[i].batch_id);
  }

  // Unacknowledged pages can be re-read with identical content.
  SubscriptionPage reread;
  SUB_ASSERT_OK(h->svc->ReadSubscriptionPage("alpha", 1, 3, &reread));
  ASSERT_EQ(reread.entries.size(), 3u);
  for (int i = 0; i < 3; ++i) {
    EXPECT_EQ(reread.entries[i].registration_id, writes[i].batch_id);
  }

  // Ack sequence 5, then re-ack 5 and an earlier seq: both must succeed and
  // leave the position unchanged.
  SUB_ASSERT_OK(h->svc->AckSubscription("alpha", 5));
  SUB_ASSERT_OK(h->svc->AckSubscription("alpha", 5));
  SUB_ASSERT_OK(h->svc->AckSubscription("alpha", 3));
  SubscriptionState st;
  SUB_ASSERT_OK(h->svc->GetSubscriptionState("alpha", &st));
  EXPECT_EQ(st.acked_seq, 5u);

  // The acknowledged prefix can no longer be paged.
  SubscriptionPage page;
  EXPECT_TRUE(h->svc->ReadSubscriptionPage("alpha", 5, 8, &page)
                  .IsInvalidArgument());
  // Delivery continues at 6.
  SUB_ASSERT_OK(h->svc->ReadSubscriptionPage("alpha", 6, 8, &page));
  ASSERT_EQ(page.entries.front().seq, 6u);

  // A second subscription at the current tip has an independent position:
  // alpha's ack does not move it, and it starts at seq 1 of its own stream.
  SubscriptionState sb;
  SUB_ASSERT_OK(h->svc->CreateSubscription("beta", &sb));
  SUB_ASSERT_OK(h->svc->ConfirmSubscriptionSnapshot("beta"));
  SubscriptionState beta_state;
  SUB_ASSERT_OK(h->svc->GetSubscriptionState("beta", &beta_state));
  EXPECT_EQ(beta_state.acked_seq, 0u);
  SubscriptionPage beta_page;
  SUB_ASSERT_OK(
      h->svc->ReadSubscriptionPage("beta", 1, 4, &beta_page));
  // Beta's copy already contains the first 20 registrations, so its stream
  // is currently empty and it is at the tip.
  EXPECT_TRUE(beta_page.entries.empty());
  EXPECT_TRUE(beta_page.at_tip);

  // A new registration is seq 1 for beta but the next global seq for alpha.
  WriteRec extra = h->WriteOne("fresh", "evt", "a", "p");
  SUB_ASSERT_OK(
      h->svc->ReadSubscriptionPage("beta", 1, 4, &beta_page));
  ASSERT_EQ(beta_page.entries.size(), 1u);
  EXPECT_EQ(beta_page.entries[0].seq, 1u);
  EXPECT_EQ(beta_page.entries[0].registration_id, extra.batch_id);

  SubscriptionState alpha_now;
  SUB_ASSERT_OK(h->svc->GetSubscriptionState("alpha", &alpha_now));
  EXPECT_EQ(alpha_now.acked_seq, 5u);
}

// ---------------------------------------------------------------------------
// Repeated overwrites are delivered one-by-one; replay reproduces the DB.
// ---------------------------------------------------------------------------

TEST(SubscriptionDeliveryTest, RepeatedOverwritesDeliveredIndividually) {
  auto h = Harness::Create("overwrite");
  SUB_ASSERT_OK(h->Open());
  SubscriptionState st;
  SUB_ASSERT_OK(h->svc->CreateSubscription("fan", &st));
  SUB_ASSERT_OK(h->svc->ConfirmSubscriptionSnapshot("fan"));

  constexpr int kOverwrites = 30;
  std::vector<std::string> payloads;
  for (int i = 0; i < kOverwrites; ++i) {
    const std::string payload = "payload-v" + std::to_string(i);
    payloads.push_back(payload);
    h->WriteOne("same-device", "same-event", "attr-v" + std::to_string(i),
                payload);
  }

  std::vector<SubscriptionPageEntry> entries =
      DrainToTip(h->svc.get(), "fan", 1, 7);
  ASSERT_EQ(entries.size(), static_cast<size_t>(kOverwrites));
  for (int i = 0; i < kOverwrites; ++i) {
    EXPECT_EQ(entries[i].seq, static_cast<uint64_t>(i + 1));
    StateEventRecord e;
    ASSERT_TRUE(DecodeEventRecord(entries[i].event_value, &e));
    EXPECT_EQ(e.payload, payloads[i]);
    DeviceRecord d;
    ASSERT_TRUE(DecodeDeviceRecord(entries[i].device_value, &d));
    EXPECT_EQ(d.attributes, "attr-v" + std::to_string(i));
  }

  // Only the final value is visible in the live DB, but the receiver that
  // applied every page reaches the same final state.
  std::unique_ptr<SubscriptionSnapshot> snapshot;
  SUB_ASSERT_OK(h->svc->ReadSubscriptionSnapshot("fan", &snapshot));
  std::map<std::string, std::string> replayed = Replay(*snapshot, entries);
  EXPECT_EQ(replayed, LiveState(h->svc.get()));
  StateEventRecord live_event;
  SUB_ASSERT_OK(h->svc->GetEvent("same-device", "same-event", &live_event));
  EXPECT_EQ(live_event.payload, payloads.back());
}

// ---------------------------------------------------------------------------
// Restart: each receiver resumes at its persisted acked position.
// ---------------------------------------------------------------------------

TEST(SubscriptionRestartTest, PositionsPersistAcrossRestart) {
  auto h = Harness::Create("restart");
  SUB_ASSERT_OK(h->Open());
  SubscriptionState sa;
  SUB_ASSERT_OK(h->svc->CreateSubscription("online", &sa));
  SubscriptionState sb;
  SUB_ASSERT_OK(h->svc->CreateSubscription("offline", &sb));
  SUB_ASSERT_OK(h->svc->ConfirmSubscriptionSnapshot("online"));
  SUB_ASSERT_OK(h->svc->ConfirmSubscriptionSnapshot("offline"));

  for (int i = 0; i < 10; ++i) {
    h->WriteOne("d", "e", "a", std::to_string(i));
  }
  SUB_ASSERT_OK(h->svc->AckSubscription("online", 10));
  // Offline acks nothing.

  h->Close();
  SUB_ASSERT_OK(h->Reopen());

  SubscriptionState online;
  SUB_ASSERT_OK(h->svc->GetSubscriptionState("online", &online));
  EXPECT_EQ(online.acked_seq, 10u);
  SubscriptionState offline;
  SUB_ASSERT_OK(h->svc->GetSubscriptionState("offline", &offline));
  EXPECT_EQ(offline.acked_seq, 0u);

  // Online is caught up; offline still owns its full backlog.
  SubscriptionPage page;
  SUB_ASSERT_OK(h->svc->ReadSubscriptionPage("online", 11, 16, &page));
  EXPECT_TRUE(page.entries.empty());
  EXPECT_TRUE(page.at_tip);

  std::vector<SubscriptionPageEntry> backlog =
      DrainToTip(h->svc.get(), "offline", 1, 4);
  ASSERT_EQ(backlog.size(), 10u);
  for (int i = 0; i < 10; ++i) {
    EXPECT_EQ(backlog[i].seq, static_cast<uint64_t>(i + 1));
  }

  // New registrations after restart continue the global gap-free stream.
  WriteRec more = h->WriteOne("d", "e", "a", "after-restart");
  SUB_ASSERT_OK(h->svc->ReadSubscriptionPage("online", 11, 16, &page));
  ASSERT_EQ(page.entries.size(), 1u);
  EXPECT_EQ(page.entries[0].registration_id, more.batch_id);
  SUB_ASSERT_OK(h->svc->ReadSubscriptionPage("offline", 11, 16, &page));
  ASSERT_EQ(page.entries.size(), 1u);
  EXPECT_EQ(page.entries[0].registration_id, more.batch_id);
}

// ---------------------------------------------------------------------------
// Torn WAL tail plus torn subscription journal tail: the half-written
// registration never appears; confirmed acks stay valid.
// ---------------------------------------------------------------------------

TEST(SubscriptionCrashTest, TornTailsNeverDeliverHalfRegistration) {
  auto h = Harness::Create("torn");
  SUB_ASSERT_OK(h->Open());
  SubscriptionState st;
  SUB_ASSERT_OK(h->svc->CreateSubscription("survivor", &st));
  SUB_ASSERT_OK(h->svc->ConfirmSubscriptionSnapshot("survivor"));

  std::vector<WriteRec> confirmed;
  for (int i = 0; i < 12; ++i) {
    confirmed.push_back(
        h->WriteOne("d", "e", "a", "payload-" + std::to_string(i)));
  }
  // Ack the first 7; 8..12 stay unacknowledged and must be re-delivered.
  SUB_ASSERT_OK(h->svc->AckSubscription("survivor", 7));

  // Simulate an abrupt process exit with a partial registration at the tail
  // of both the RocksDB WAL and the subscription journal.
  h->Close();
  AppendTornWalTail(h->OldWalDir());
  AppendTornSubscriptionTail(h->root);

  SUB_ASSERT_OK(h->Reopen());

  // The database never applied the half batch. The recovered delivery
  // journal's last RocksDB base sequence still matches the last confirmed
  // registration (GetLatestSequenceNumber counts both keys of the final
  // two-CF batch, so it is the batch base sequence plus one).
  SubscriptionState recovered;
  SUB_ASSERT_OK(
      h->svc->GetSubscriptionState("survivor", &recovered));
  EXPECT_EQ(recovered.acked_seq, 7u);

  // The complete unacknowledged registrations (local 8..12) are re-delivered
  // in the original order and the torn suffix appears on no page.
  std::vector<SubscriptionPageEntry> redelivered =
      DrainToTip(h->svc.get(), "survivor", 8, 4);
  ASSERT_EQ(redelivered.size(), 5u);
  EXPECT_EQ(redelivered.back().rocksdb_sequence,
            confirmed.back().rocksdb_sequence);
  for (size_t i = 0; i < redelivered.size(); ++i) {
    EXPECT_EQ(redelivered[i].seq, 8u + i);
    EXPECT_EQ(redelivered[i].registration_id, confirmed[7 + i].batch_id);
  }
  // The truncated frame never produced a retained page: local sequence 13 is
  // absent from every page and the recovered tip is 12.
  SubscriptionPage tip;
  SUB_ASSERT_OK(
      h->svc->ReadSubscriptionPage("survivor", 13, 4, &tip));
  EXPECT_TRUE(tip.entries.empty());
  EXPECT_TRUE(tip.at_tip);

  // Re-acknowledging the old position still succeeds.
  SUB_ASSERT_OK(h->svc->AckSubscription("survivor", 7));
  // And the stream continues normally after recovery. The torn frame never
  // produced a retained page, so the next registration takes the next
  // available local sequence (13 here, since the crash happened before any
  // durable counter seal) and remains gap-free with the delivered stream.
  WriteRec after = h->WriteOne("d", "e", "a", "after-crash");
  SubscriptionPage page;
  SUB_ASSERT_OK(
      h->svc->ReadSubscriptionPage("survivor", 13, 4, &page));
  ASSERT_EQ(page.entries.size(), 1u);
  EXPECT_EQ(page.entries[0].registration_id, after.batch_id);
  EXPECT_EQ(page.entries[0].seq, 13u);
  // Re-draining from 8 yields the five complete registrations followed by the
  // new one, with no ghost from the torn frame.
  std::vector<SubscriptionPageEntry> full =
      DrainToTip(h->svc.get(), "survivor", 8, 4);
  ASSERT_EQ(full.size(), 6u);
  EXPECT_EQ(full[0].seq, 8u);
  EXPECT_EQ(full[4].seq, 12u);
  EXPECT_EQ(full[5].seq, 13u);
}

// ---------------------------------------------------------------------------
// Retention: the slowest subscription holds the backlog; its acks release it.
// ---------------------------------------------------------------------------

TEST(SubscriptionRetentionTest, SlowSubscriberHoldsBacklogThenReleasesIt) {
  auto h = Harness::Create("retention");
  SUB_ASSERT_OK(h->Open());
  SubscriptionState fast_st;
  SUB_ASSERT_OK(h->svc->CreateSubscription("fast", &fast_st));
  SubscriptionState slow_st;
  SUB_ASSERT_OK(h->svc->CreateSubscription("slow", &slow_st));
  SUB_ASSERT_OK(h->svc->ConfirmSubscriptionSnapshot("fast"));
  SUB_ASSERT_OK(h->svc->ConfirmSubscriptionSnapshot("slow"));

  for (int i = 0; i < 400; ++i) {
    h->WriteOne("d", "e", "a", std::to_string(i));
  }
  SUB_ASSERT_OK(h->svc->AckSubscription("fast", 400));
  SUB_ASSERT_OK(h->svc->CompactSubscriptionStore());
  // The slow subscriber acks nothing, so no frame may be released.
  EXPECT_EQ(h->svc->subscription_store()->JournalFrameCount(), 400u);

  // The whole backlog is still readable by the slow subscriber.
  std::vector<SubscriptionPageEntry> backlog =
      DrainToTip(h->svc.get(), "slow", 1, 64);
  ASSERT_EQ(backlog.size(), 400u);
  EXPECT_EQ(backlog.front().seq, 1u);
  EXPECT_EQ(backlog.back().seq, 400u);

  // Once the slow subscriber catches up and the store is compacted, the
  // journal is released.
  SUB_ASSERT_OK(h->svc->AckSubscription("slow", 400));
  SUB_ASSERT_OK(h->svc->CompactSubscriptionStore());
  EXPECT_EQ(h->svc->subscription_store()->JournalFrameCount(), 0u);
}

// A second receiver subscribes mid-stream after the first has advanced and a
// garbage-collection pass rewrote the journal; the new copy must still pin the
// exact commit point and its stream must replay the database correctly.
TEST(SubscriptionDeliveryTest, LateSubscriberAfterGcReplaysCorrectly) {
  auto h = Harness::Create("late");
  SUB_ASSERT_OK(h->Open());

  // Pre-existing data (before any subscription) lives only in later copies.
  for (int i = 0; i < 3; ++i) {
    h->WriteOne("seed-dev", "seed-evt", "seed-attr", "seed-payload");
  }

  SubscriptionState first_st;
  SUB_ASSERT_OK(h->svc->CreateSubscription("first", &first_st));
  SUB_ASSERT_OK(h->svc->ConfirmSubscriptionSnapshot("first"));

  constexpr int kFirstBatch = 300;
  for (int i = 0; i < kFirstBatch; ++i) {
    h->WriteOne("dev-" + std::to_string(i % 8), "evt",
                "attr-" + std::to_string(i), "payload-" + std::to_string(i));
  }
  // The first receiver drains and acks everything, forcing journal GC.
  SUB_ASSERT_OK(h->svc->AckSubscription("first", kFirstBatch));
  SUB_ASSERT_OK(h->svc->CompactSubscriptionStore());
  EXPECT_EQ(h->svc->subscription_store()->JournalFrameCount(), 0u);

  // The second receiver subscribes at the current tip.
  SubscriptionState second_st;
  SUB_ASSERT_OK(h->svc->CreateSubscription("second", &second_st));
  const uint64_t second_boundary = second_st.snapshot_frame_count;

  std::unique_ptr<SubscriptionSnapshot> second_snapshot;
  SUB_ASSERT_OK(
      h->svc->ReadSubscriptionSnapshot("second", &second_snapshot));
  // The materialized copy already contains every registration so far,
  // including the seed devices and the first batch.
  EXPECT_GE(second_snapshot->DeviceKeys().size(), 8u);
  std::string seed_value;
  ASSERT_TRUE(second_snapshot->GetRawValue(DeviceKey("seed-dev"),
                                           &seed_value));

  SUB_ASSERT_OK(h->svc->ConfirmSubscriptionSnapshot("second"));

  constexpr int kSecondBatch = 50;
  for (int i = 0; i < kSecondBatch; ++i) {
    h->WriteOne("late-dev", "evt", "late-attr",
                "late-payload-" + std::to_string(i));
  }

  // The second receiver's local stream starts at 1 and contains exactly the
  // registrations after its commit point, regardless of the global frame
  // numbering or the earlier GC.
  std::vector<SubscriptionPageEntry> second_entries =
      DrainToTip(h->svc.get(), "second", 1, 16);
  ASSERT_EQ(second_entries.size(),
            static_cast<size_t>(kSecondBatch));
  EXPECT_EQ(second_entries.front().seq, 1u);
  EXPECT_EQ(second_entries.back().seq,
            static_cast<uint64_t>(kSecondBatch));
  for (const SubscriptionPageEntry& e : second_entries) {
    StateEventRecord ev;
    ASSERT_TRUE(DecodeEventRecord(e.event_value, &ev));
    EXPECT_EQ(ev.device_id, "late-dev");
  }

  // Applying its copy plus its stream reproduces the live database exactly.
  std::map<std::string, std::string> replayed =
      Replay(*second_snapshot, second_entries);
  EXPECT_EQ(replayed, LiveState(h->svc.get()));

  // The first receiver independently continues from its own position.
  std::vector<SubscriptionPageEntry> first_tail =
      DrainToTip(h->svc.get(), "first", kFirstBatch + 1, 16);
  ASSERT_EQ(first_tail.size(),
            static_cast<size_t>(kSecondBatch));
  EXPECT_EQ(first_tail.front().seq,
            static_cast<uint64_t>(kFirstBatch + 1));
  EXPECT_EQ(first_tail.back().seq,
            static_cast<uint64_t>(kFirstBatch + kSecondBatch));
  (void)second_boundary;
}

// Stress: registrations, a fast acking subscriber that drives GC, and late
// subscribers being created concurrently. Every late subscription must still
// be able to replay its copy plus its stream back to the exact live state.
TEST(SubscriptionConcurrencyTest, LateSubscribersDuringGcReplayExactly) {
  auto h = Harness::Create("concurrent");
  SUB_ASSERT_OK(h->Open());

  SubscriptionState fast_st;
  SUB_ASSERT_OK(h->svc->CreateSubscription("fast", &fast_st));
  SUB_ASSERT_OK(h->svc->ConfirmSubscriptionSnapshot("fast"));

  constexpr int kWrites = 2000;
  constexpr int kLateSubscribers = 8;

  std::atomic<bool> writes_done{false};
  std::atomic<int> committed{0};

  // One writer thread continuously registers.
  std::thread writer([&]() {
    for (int i = 0; i < kWrites; ++i) {
      h->WriteOne("dev-" + std::to_string(i % 16), "evt",
                  "attr", "payload-" + std::to_string(i));
      committed.fetch_add(1, std::memory_order_release);
    }
    writes_done.store(true, std::memory_order_release);
  });

  // The fast subscriber pages and acks continuously, triggering retention.
  std::thread faster([&]() {
    uint64_t next = 1;
    while (true) {
      SubscriptionPage page;
      rocksdb::Status s =
          h->svc->ReadSubscriptionPage("fast", next, 32, &page);
          if (!s.ok()) {
            ADD_FAILURE() << "fast page: " << s.ToString();
            return;
          }
      if (!page.entries.empty()) {
        // Advance only when a page actually delivered entries; an empty
        // at-tip page means no new registration has committed yet.
        next = page.last_seq + 1;
        s = h->svc->AckSubscription("fast", page.last_seq);
        if (!s.ok()) {
          ADD_FAILURE() << "fast ack: " << s.ToString();
          return;
        }
      }
      if (page.at_tip && writes_done.load(std::memory_order_acquire) &&
          committed.load(std::memory_order_acquire) == kWrites) {
        return;
      }
      std::this_thread::yield();
    }
  });

  // Late subscribers join at staggered points while GC is active.
  std::vector<std::string> late_names;
  for (int i = 0; i < kLateSubscribers; ++i) {
    late_names.push_back("late-" + std::to_string(i));
  }
  std::vector<SubscriptionState> late_states(kLateSubscribers);
  std::atomic<int> created{0};
  std::thread creator([&]() {
    for (int i = 0; i < kLateSubscribers; ++i) {
      // Stagger creation against the writer/GC traffic.
      while (committed.load(std::memory_order_acquire) <
             (i + 1) * (kWrites / (kLateSubscribers + 1))) {
        std::this_thread::yield();
      }
      rocksdb::Status s = h->svc->CreateSubscription(
          late_names[i], &late_states[i]);
      if (!s.ok()) {
        ADD_FAILURE() << "create " << late_names[i] << ": " << s.ToString();
        return;
      }
      created.fetch_add(1, std::memory_order_release);
    }
  });

  writer.join();
  creator.join();
  faster.join();
  ASSERT_EQ(created.load(), kLateSubscribers);

  // Every late subscriber confirms, drains to the tip, and replays exactly.
  for (int i = 0; i < kLateSubscribers; ++i) {
    const std::string& name = late_names[i];
    SUB_ASSERT_OK(h->svc->ConfirmSubscriptionSnapshot(name));
    std::unique_ptr<SubscriptionSnapshot> snapshot;
    SUB_ASSERT_OK(h->svc->ReadSubscriptionSnapshot(name, &snapshot));
    std::vector<SubscriptionPageEntry> entries =
        DrainToTip(h->svc.get(), name, 1, 64);
    // Gap-free local numbering.
    for (size_t j = 0; j < entries.size(); ++j) {
      EXPECT_EQ(entries[j].seq, j + 1) << name;
    }
    std::map<std::string, std::string> replayed =
        Replay(*snapshot, entries);
    EXPECT_EQ(replayed, LiveState(h->svc.get())) << name;
  }
}

// ---------------------------------------------------------------------------
// The mandated backlog/cleanup scenario with the 32 MiB logical-size budget.
// ---------------------------------------------------------------------------

TEST(SubscriptionBacklogBenchmark,
     FourWriters_64Devices_6000Registrations_32MiBBudget) {
  auto h = Harness::Create("backlog_32m");
  // Deliberately use the default service configuration.
  SUB_ASSERT_OK(h->Open());

  constexpr int kWriters = 4;
  constexpr int kDevices = 64;
  constexpr int kTotal = 6000;
  constexpr size_t kAttrBytes = 12 * 1024;
  constexpr size_t kPayloadBytes = 4 * 1024;
  constexpr uint64_t kBudgetBytes = 32ull * 1024 * 1024;

  // Both receivers subscribe on the empty default database, so every one of
  // the 6,000 registrations is in their delivery streams.
  SubscriptionState online_st;
  SUB_ASSERT_OK(h->svc->CreateSubscription("online", &online_st));
  SubscriptionState offline_st;
  SUB_ASSERT_OK(h->svc->CreateSubscription("offline", &offline_st));
  SUB_ASSERT_OK(h->svc->ConfirmSubscriptionSnapshot("online"));
  SUB_ASSERT_OK(h->svc->ConfirmSubscriptionSnapshot("offline"));
  ASSERT_EQ(online_st.snapshot_frame_count, 0u);
  ASSERT_EQ(offline_st.snapshot_frame_count, 0u);

  // Deterministic independent pseudorandom content per registration.
  auto make_attr = [](uint64_t idx) {
    std::mt19937_64 rng(0x9e3779b97f4a7c15ULL ^ (idx * 0xd1b54a32d192ed03ULL));
    return RandomBlob(rng, kAttrBytes);
  };
  auto make_payload = [](uint64_t idx) {
    std::mt19937_64 rng(0xbf58476d1ce4e5b9ULL ^ (idx * 0x94d049bb133111ebULL));
    return RandomBlob(rng, kPayloadBytes);
  };

  std::atomic<int> written{0};
  std::atomic<bool> stop_follower{false};
  std::atomic<uint64_t> online_acked{0};
  // Global subscription sequence -> logical round-robin write index, so the
  // drain can look up the exact pseudorandom content regardless of which
  // writer committed first.
  std::mutex seq_idx_mu;
  std::unordered_map<uint64_t, int> seq_to_idx;
  seq_to_idx.reserve(kTotal * 2);

  // The online receiver follows every registration as it commits.
  std::thread follower([&]() {
    uint64_t next = 1;
    uint64_t acked = 0;
    while (true) {
      SubscriptionPage page;
      rocksdb::Status s =
          h->svc->ReadSubscriptionPage("online", next, 128, &page);
          if (!s.ok()) {
            ADD_FAILURE() << "online page failed: " << s.ToString();
            return;
          }
      if (!page.entries.empty()) {
        next = page.last_seq + 1;
        acked = page.last_seq;
        s = h->svc->AckSubscription("online", acked);
        if (!s.ok()) {
          ADD_FAILURE() << "online ack failed: " << s.ToString();
          return;
        }
        online_acked.store(acked, std::memory_order_release);
      }
      if (page.at_tip && stop_follower.load(std::memory_order_acquire) &&
          acked >= static_cast<uint64_t>(written.load())) {
        return;
      }
      std::this_thread::yield();
    }
  });

  // Four writers; each device always updates its own single event, round
  // robin across writers so all 64 devices are touched repeatedly.
  std::vector<std::thread> writers;
  for (int t = 0; t < kWriters; ++t) {
    writers.emplace_back([&, t]() {
      for (int idx = t; idx < kTotal; idx += kWriters) {
        const int device = idx % kDevices;
        const std::string device_id = "dev-" + std::to_string(device);
        const std::string event_id = "evt-1";
        const std::string attr = make_attr(static_cast<uint64_t>(idx));
        const std::string payload =
            make_payload(static_cast<uint64_t>(idx));
        DeviceRecord device_rec;
        device_rec.device_id = device_id;
        device_rec.model = "backlog-model";
        device_rec.status = "active";
        device_rec.registered_at_us =
            1'700'000'000'000'000LL + idx;
        device_rec.attributes = attr;
        StateEventRecord event_rec;
        event_rec.event_id = event_id;
        event_rec.device_id = device_id;
        event_rec.type = "telemetry";
        event_rec.occurred_at_us = device_rec.registered_at_us;
        event_rec.payload = payload;
        RegistrationResult result;
        rocksdb::Status s =
            h->svc->RegisterDevice(device_rec, event_rec, &result);
        if (!s.ok()) {
          ADD_FAILURE() << "write " << idx << " failed: " << s.ToString();
          return;
        }
        // Commit order across the four writers is not the round-robin idx
        // order; gap-freeness of the global stream is verified by the drain
        // below. Record which logical write took each subscription sequence.
        {
          std::lock_guard<std::mutex> lock(seq_idx_mu);
          seq_to_idx[result.subscription_seq] = idx;
        }
        written.fetch_add(1, std::memory_order_release);
      }
    });
  }
  for (auto& th : writers) {
    th.join();
  }
  stop_follower.store(true, std::memory_order_release);
  follower.join();
  ASSERT_EQ(written.load(), kTotal);
  ASSERT_EQ(online_acked.load(), static_cast<uint64_t>(kTotal));

  // The writes are synced already; force flush and full compaction of both
  // service column families while the offline receiver still holds the
  // entire backlog.
  SUB_ASSERT_OK(h->svc->FlushAllColumnFamilies(true));
  rocksdb::CompactRangeOptions compact_options;
  compact_options.exclusive_manual_compaction = false;
  SUB_ASSERT_OK(h->svc->db()->CompactRange(
      compact_options, h->svc->device_cf(), nullptr, nullptr));
  SUB_ASSERT_OK(h->svc->db()->CompactRange(
      compact_options, h->svc->events_cf(), nullptr, nullptr));

  SubscriptionState offline_before;
  SUB_ASSERT_OK(
      h->svc->GetSubscriptionState("offline", &offline_before));
  EXPECT_EQ(offline_before.acked_seq, 0u);

  // The offline receiver drains all 6,000 registrations after compaction,
  // verifying content against the deterministic generator and paging with a
  // small page size to exercise re-reads.
  uint64_t next = 1;
  uint64_t count = 0;
  std::set<int> seen_idx;
  std::map<std::string, std::string> receiver_state;
  while (true) {
    SubscriptionPage page;
    SUB_ASSERT_OK(
        h->svc->ReadSubscriptionPage("offline", next, 97, &page));
    for (const SubscriptionPageEntry& e : page.entries) {
      // Local seq is 1-based and gap-free after the empty-DB copy; map it to
      // the logical write that committed at this global sequence.
      auto idx_it = seq_to_idx.find(e.seq);
      ASSERT_NE(idx_it, seq_to_idx.end()) << "seq " << e.seq;
      const int idx = idx_it->second;
      ASSERT_TRUE(seen_idx.insert(idx).second)
          << "write " << idx << " delivered twice";
      const int device = idx % kDevices;
      EXPECT_EQ(e.device_key,
                DeviceKey("dev-" + std::to_string(device)));
      EXPECT_EQ(e.event_key,
                EventKey("dev-" + std::to_string(device), "evt-1"));
      DeviceRecord d;
      StateEventRecord ev;
      ASSERT_TRUE(DecodeDeviceRecord(e.device_value, &d));
      ASSERT_TRUE(DecodeEventRecord(e.event_value, &ev));
      EXPECT_EQ(d.attributes,
                make_attr(static_cast<uint64_t>(idx)));
      EXPECT_EQ(ev.payload,
                make_payload(static_cast<uint64_t>(idx)));
      EXPECT_EQ(d.batch_id, ev.batch_id);
      receiver_state[e.device_key] = e.device_value;
      receiver_state[e.event_key] = e.event_value;
      ++count;
    }
    if (page.at_tip) {
      break;
    }
    next = page.last_seq + 1;
  }
  ASSERT_EQ(count, static_cast<uint64_t>(kTotal));
  // Every logical write was delivered exactly once across the gap-free stream.
  ASSERT_EQ(seen_idx.size(), static_cast<size_t>(kTotal));
  // Applying the stream reproduced the database content at this commit point.
  EXPECT_EQ(receiver_state, LiveState(h->svc.get()));

  // Both receivers now confirm the backlog; settle every retention pass and
  // flush/full-compact again.
  SUB_ASSERT_OK(h->svc->AckSubscription("offline", kTotal));
  SUB_ASSERT_OK(h->svc->CompactSubscriptionStore());
  SUB_ASSERT_OK(h->svc->CompactBatchHistory());
  SUB_ASSERT_OK(h->svc->FlushAllColumnFamilies(true));
  SUB_ASSERT_OK(h->svc->db()->CompactRange(
      compact_options, h->svc->device_cf(), nullptr, nullptr));
  SUB_ASSERT_OK(h->svc->db()->CompactRange(
      compact_options, h->svc->events_cf(), nullptr, nullptr));
  SUB_ASSERT_OK(h->svc->FlushAllColumnFamilies(true));

  const uint64_t total_bytes = DirectoryLogicalBytes(h->root);
  const uint64_t db_bytes = DirectoryLogicalBytes(h->DbDir());
  const uint64_t sub_bytes = h->svc->SubscriptionLogicalBytes();
  const uint64_t wal_old_bytes = DirectoryLogicalBytes(h->OldWalDir());
  const uint64_t wal_new_bytes = DirectoryLogicalBytes(h->NewWalDir());
  std::printf(
      "[backlog_32m] total-root=%llu (%.2f MiB) db=%llu subscriptions=%llu "
      "wal-old=%llu wal-new=%llu budget=32 MiB\n",
      static_cast<unsigned long long>(total_bytes),
      total_bytes / 1048576.0,
      static_cast<unsigned long long>(db_bytes),
      static_cast<unsigned long long>(sub_bytes),
      static_cast<unsigned long long>(wal_old_bytes),
      static_cast<unsigned long long>(wal_new_bytes));
  EXPECT_LE(total_bytes, kBudgetBytes)
      << "logical size " << total_bytes << " exceeds 32 MiB";
  EXPECT_EQ(h->svc->subscription_store()->JournalFrameCount(), 0u);

  // Restart the service: both receivers continue collecting new
  // registrations from their persisted positions.
  h->Close();
  SUB_ASSERT_OK(h->Reopen());
  SubscriptionState online_after;
  SubscriptionState offline_after;
  SUB_ASSERT_OK(h->svc->GetSubscriptionState("online", &online_after));
  SUB_ASSERT_OK(h->svc->GetSubscriptionState("offline", &offline_after));
  EXPECT_EQ(online_after.acked_seq, static_cast<uint64_t>(kTotal));
  EXPECT_EQ(offline_after.acked_seq, static_cast<uint64_t>(kTotal));

  for (int i = 0; i < 5; ++i) {
    h->WriteOne("dev-" + std::to_string(i), "evt-1", "new-attr",
                "new-payload");
  }
  // Local sequences: each receiver's copy boundary is 0, so local seq n is
  // global frame n. The next unacknowledged local position is kTotal + 1.
  const uint64_t next_local = online_after.acked_seq + 1;
  EXPECT_EQ(next_local, static_cast<uint64_t>(kTotal + 1));
  SubscriptionPage page;
  SUB_ASSERT_OK(h->svc->ReadSubscriptionPage(
      "online", next_local, 16, &page));
  ASSERT_EQ(page.entries.size(), 5u);
  EXPECT_EQ(page.entries.front().seq, next_local);
  const uint64_t offline_next = offline_after.acked_seq + 1;
  SUB_ASSERT_OK(h->svc->ReadSubscriptionPage(
      "offline", offline_next, 16, &page));
  ASSERT_EQ(page.entries.size(), 5u);
  EXPECT_EQ(page.entries.back().seq, offline_next + 4);
}

// ---------------------------------------------------------------------------
// Disabled feature costs nothing and reports NotSupported.
// ---------------------------------------------------------------------------

TEST(SubscriptionConfigTest, DisabledStoreWritesNoFiles) {
  auto h = Harness::Create("disabled");
  h->options.enable_subscriptions = false;
  SUB_ASSERT_OK(h->Open());
  RegistrationResult result;
  DeviceRecord device;
  device.device_id = "d";
  StateEventRecord event;
  event.event_id = "e";
  event.device_id = "d";
  SUB_ASSERT_OK(h->svc->RegisterDevice(device, event, &result));
  EXPECT_EQ(result.subscription_seq, 0u);

  SubscriptionState st;
  EXPECT_TRUE(h->svc->CreateSubscription("x", &st).IsNotSupported());
  std::error_code ec;
  EXPECT_FALSE(fs::exists(h->SubscriptionDir(), ec));
}

}  // namespace device_registration

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
