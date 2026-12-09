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
#include "subscription_store.h"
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
  // Position of this registration in the post-go-live database commit order
  // used by the batch-id history window (1-based; 0 when history is disabled).
  uint64_t history_rank = 0;
  // Gap-free position of this registration in the named-subscription delivery
  // stream (1-based across every confirmed registration since the store was
  // created; 0 when subscriptions are disabled).
  uint64_t subscription_seq = 0;
};

// Number of complete post-go-live registrations retained in the batch-id
// history window, counted in database commit order. This is the product
// requirement ("the most recent 32 complete submissions").
constexpr size_t kDefaultHistoryWindowBatches = 32;

// Default bounded wait for an online search-index build triggered through the
// blocking enable API (10 minutes; the control-path build scans the registry
// once and is normally far faster).
constexpr uint64_t kDefaultSearchReadyTimeoutMs = 600000;

// An immutable point-in-time read view of the device_state and state_events
// column families as they were when one confirmed registration batch committed.
//
// A HistoryView is fully materialized at open time from the durable batch
// history store, so it keeps returning the original results until Close() (or
// destruction) even after the history window has advanced and old history
// files have been garbage collected. Reads are thread-safe; the view itself
// is immutable after construction.
class HistoryView {
 public:
  HistoryView(std::string batch_id, uint64_t sequence, uint64_t commit_rank,
              std::unordered_map<std::string, std::string> kv);
  ~HistoryView();

  HistoryView(const HistoryView&) = delete;
  HistoryView& operator=(const HistoryView&) = delete;

  const std::string& batch_id() const { return batch_id_; }
  // Global RocksDB sequence of the pinned batch.
  uint64_t sequence() const { return sequence_; }
  // Commit-order rank of the pinned batch within the post-go-live stream.
  uint64_t commit_rank() const { return commit_rank_; }

  // Point reads against the pinned state. Status::NotFound when the key did
  // not exist at the pinned batch.
  rocksdb::Status GetDevice(const std::string& device_id,
                            DeviceRecord* out) const;
  rocksdb::Status GetEvent(const std::string& device_id,
                           const std::string& event_id,
                           StateEventRecord* out) const;

  // Lists all events of one device in event-id (key) order as of the pinned
  // batch, preserving the service's existing ordering semantics.
  rocksdb::Status ListEvents(const std::string& device_id,
                             std::vector<StateEventRecord>* events) const;
  // Lists all devices visible at the pinned batch in device-id order.
  rocksdb::Status ListDevices(std::vector<DeviceRecord>* devices) const;

  // Releases the materialized state early. The object is unusable after Close.
  void Close();

 private:
  std::string batch_id_;
  uint64_t sequence_ = 0;
  uint64_t commit_rank_ = 0;
  // Materialized key/value state of both service CFs at the pinned batch.
  // Keys are the service's "dev:<id>" / "evt:<device>:<event>" keys and
  // values are the verbatim encoded records.
  std::unordered_map<std::string, std::string> kv_;
  bool closed_ = false;
};

// Vocabulary aliases for the same immutable batch-pinned read view.
using HistoricalView = HistoryView;
using HistoryReadView = HistoryView;
using BatchHistoryView = HistoryView;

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

  // Enable the durable batch-id historical read view store. When enabled
  // (the default), every confirmed registration is also recorded in the
  // bounded history store and can be reopened by its batch id while it stays
  // inside the history window. When false, no history files are written and
  // OpenHistoryView() returns Status::NotSupported; ordinary reads and the
  // WAL migration behavior are unchanged.
  bool enable_batch_history = true;

  // Directory holding the durable history journal and materialized baselines.
  // Defaults to "<db_path>/batch_history", i.e. a subdirectory of the
  // original RocksDB database directory (the LSM/control disk that stays
  // mounted for the whole WAL disk migration). History files are therefore
  // available after the old WAL disk is retired and removed.
  std::string history_dir;

  // Number of complete post-go-live registrations kept in the open-by-id
  // window, in database commit order. The requirement fixes this to 32.
  size_t history_window_batches = kDefaultHistoryWindowBatches;

  // Alternative spelling of history_window_batches; when non-zero it takes
  // precedence over history_window_batches.
  size_t history_window_size = 0;

  // Enable the durable named-subscription store. When enabled (the default),
  // every confirmed registration is also appended to the subscription
  // journal in commit order and receivers can create named subscriptions,
  // confirm an initial full-database copy, and page through registrations
  // from that commit point with independent durable acknowledgment positions.
  // When false, no subscription files are written and the subscription API
  // returns Status::NotSupported; ordinary registration, history and WAL
  // migration behavior is unchanged.
  bool enable_subscriptions = true;

  // Directory holding the subscription journal, per-subscription state and
  // materialized initial copies. Defaults to
  // "<db_path>/subscriptions", i.e. a subdirectory of the original RocksDB
  // database directory (the LSM/control disk that stays mounted across a WAL
  // migration), so subscription files survive WAL retirement and restarts.
  std::string subscription_dir;

  // ---- Online troubleshooting search index ----
  //
  // The troubleshooting search is a secondary index over device_state:
  // exact (model, status) -> device ids in device-id byte order, each entry
  // paired with the event of the device's latest registration at the query
  // commit point. The index is never required for registration correctness;
  // it can be enabled at runtime on an already existing registry with
  // EnableDeviceSearch(), and its durable marker makes a completed enablement
  // survive a process restart without re-enabling.
  //
  // When true at Open(), a fresh index build is started immediately (same
  // effect as calling EnableDeviceSearch() right after Open). The index is
  // ALSO recovered automatically whenever its durable directory already
  // exists, even when this flag is false, so an enabled registry keeps
  // serving search after restart.
  bool enable_device_search = false;

  // Directory holding the search index state marker, full snapshot and delta
  // journal. Defaults to "<db_path>/device_search" (on the original LSM/
  // control disk, like the history and subscription stores).
  std::string search_dir;

  // Default number of hits per DeviceSearchQuery::NextPage() when 0 is passed.
  size_t search_default_page_size = 16;

  // Operator/test throttle: microseconds slept after each scanned device while
  // the online backfill builds the index. 0 (default) runs at full speed.
  // A non-zero value makes the building window observable/deterministic.
  uint64_t search_build_delay_us = 0;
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

// Durable, bounded batch-id history store. Defined in
// device_registration_service.cc; the service owns one instance.
class BatchHistoryStore;
// Durable troubleshooting search index store. Defined in
// device_search_store.cc; the service owns one instance once search is enabled
// or its durable marker is present.
class DeviceSearchStore;

// Lifecycle state of the online troubleshooting search index.
enum class DeviceSearchState {
  // Search has never been enabled for this registry (no durable marker).
  kDisabled = 0,
  // The online backfill/build is running (or was interrupted by a crash and
  // is being resumed). Queries return Status::Incomplete.
  kBuilding = 1,
  // The index is complete and serving queries; live registrations keep it
  // current. Persisted across restarts.
  kReady = 2,
  // The build failed with an I/O or recovery error; EnableDeviceSearch() can
  // be called again to retry.
  kFailed = 3,
};

// Queryable status of the troubleshooting search index.
struct DeviceSearchStatusInfo {
  DeviceSearchState state = DeviceSearchState::kDisabled;
  bool ready = false;
  bool building = false;
  // Number of distinct devices currently represented in the index.
  uint64_t indexed_devices = 0;
  // Number of devices scanned by the current/last backfill.
  uint64_t scanned_devices = 0;
  // Total device count observed by the backfill (0 until the scan finishes the
  // device CF enumeration).
  uint64_t total_devices = 0;
  // RocksDB sequence of the commit point the durable index image covers.
  uint64_t sequence = 0;
  // Human-readable detail (build progress, failure reason, ...).
  std::string message;
};

// One pinned index reference: a matching device id plus the event id paired
// with that device's last registration at the query commit point. The reference
// list is materialized when a query is opened and never changes afterwards,
// which is what makes continued paging stable under later updates.
struct DeviceSearchRef {
  std::string device_id;
  std::string event_id;
  std::string batch_id;
  uint64_t sequence = 0;
};

// One troubleshooting search hit: the exact device state record and the paired
// state event record as of the query's pinned commit point.
struct DeviceSearchHit {
  std::string device_id;
  std::string event_id;
  std::string batch_id;
  uint64_t sequence = 0;
  // False only in the impossible-ish case where the index references an event
  // that is absent at the pinned commit; normal operation always has it.
  bool has_event = true;
  DeviceRecord device;
  StateEventRecord event;
};

// One page of a device search result set. Hits are ordered by device id byte
// order and each matching device appears at most once.
struct DeviceSearchPage {
  std::string model;
  std::string status;
  std::vector<DeviceSearchHit> hits;
  // Zero-based offset of the first hit in the full result set.
  size_t offset = 0;
  // Total number of devices matching (model, status) at the query commit point.
  size_t total_matches = 0;
  // True when more hits remain after this page.
  bool has_more = false;
  // RocksDB sequence of the pinned commit point.
  uint64_t commit_sequence = 0;
};

// A stable, pageable troubleshooting search result opened at one commit point.
//
// The query pins a RocksDB snapshot and a materialized, byte-ordered list of
// matching device references. Until Close()/destruction it keeps returning the
// original result set and the original paired event bytes even if a device
// changes model/status, its event id is overwritten by a later registration,
// or background compaction runs. A NEW query opened afterwards sees all
// registrations confirmed before that new query was initiated.
//
// Instances are thread-safe for NextPage() calls? No: a cursor is a single
// paginating stream; use one cursor per paging consumer. The underlying
// snapshot reads are themselves thread-safe.
class DeviceSearchQuery {
 public:
  DeviceSearchQuery(rocksdb::DB* db,
                    rocksdb::ColumnFamilyHandle* device_cf,
                    rocksdb::ColumnFamilyHandle* events_cf,
                    const rocksdb::Snapshot* snapshot,
                    std::string model, std::string status,
                    std::vector<DeviceSearchRef> refs,
                    size_t default_page_size);
  ~DeviceSearchQuery();

  DeviceSearchQuery(const DeviceSearchQuery&) = delete;
  DeviceSearchQuery& operator=(const DeviceSearchQuery&) = delete;

  const std::string& model() const { return model_; }
  const std::string& status() const { return status_; }
  uint64_t commit_sequence() const { return commit_sequence_; }
  size_t total_matches() const { return refs_.size(); }
  // Number of references already consumed by NextPage.
  size_t position() const { return cursor_; }
  bool exhausted() const { return cursor_ >= refs_.size(); }

  // Moves the cursor to absolute offset `offset` (clamped to total_matches).
  // Used by offset-based paging; does not read any record values.
  void SeekTo(size_t offset) {
    cursor_ = std::min(offset, refs_.size());
  }

  // Returns the next page of hits in device-id byte order. `max_entries` of 0
  // uses the query's default page size. The returned page's offset/total/
  // has_more describe the pinned result set. Repeated calls walk the cursor;
  // re-reading a page is not supported on a cursor (open a new query for that).
  rocksdb::Status NextPage(size_t max_entries, DeviceSearchPage* page_out);
  // Convenience overload returning just the hit vector.
  rocksdb::Status NextPage(size_t max_entries,
                          std::vector<DeviceSearchHit>* hits_out);

  // Releases the pinned snapshot early. Idempotent; the object is unusable
  // after Close().
  void Close();

 private:
  rocksdb::DB* db_;
  rocksdb::ColumnFamilyHandle* device_cf_;
  rocksdb::ColumnFamilyHandle* events_cf_;
  const rocksdb::Snapshot* snapshot_ = nullptr;
  std::string model_;
  std::string status_;
  uint64_t commit_sequence_ = 0;
  std::vector<DeviceSearchRef> refs_;
  size_t cursor_ = 0;
  size_t default_page_size_ = 16;
  bool closed_ = false;
};

// Vocabulary aliases for the stable paged search cursor.
using DeviceSearchCursor = DeviceSearchQuery;
using TroubleshootSearchQuery = DeviceSearchQuery;
using DeviceSearchResultCursor = DeviceSearchQuery;

// Additional vocabulary aliases for the search result/page/status types so
// callers written against the "result/index" naming still see identical types.
using DeviceSearchResult = DeviceSearchHit;
using DeviceSearchResultEntry = DeviceSearchHit;
using SearchHit = DeviceSearchHit;
using TroubleshootSearchHit = DeviceSearchHit;
using DeviceSearchPageResult = DeviceSearchPage;
using SearchPage = DeviceSearchPage;
using SearchQuery = DeviceSearchQuery;
using DeviceSearchStatus = DeviceSearchStatusInfo;
using SearchIndexStatus = DeviceSearchStatusInfo;
using SearchIndexState = DeviceSearchState;

class DeviceRegistrationService {
 public:
  // Product-defined history window size in complete post-go-live
  // registrations (database commit order).
  static constexpr size_t kHistoryWindowBatches =
      kDefaultHistoryWindowBatches;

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

  // ---- Batch-id historical read views ----
  //
  // Opens a historical read view pinned at the registration identified by
  // `batch_id`. The id must name one of the most recent
  // HistoryWindowSize() complete post-go-live registrations, ordered by
  // database commit order. The returned view materializes the state as of
  // that batch (the batch itself and every earlier registration, including
  // data that existed before the history feature went live) and stays
  // stable until Close()/destruction even when the window advances.
  // Unknown ids and ids that have left the window return a non-OK Status
  // (Status::NotFound) with an explicit message.
  rocksdb::Status OpenHistoryView(
      const std::string& batch_id,
      std::unique_ptr<HistoryView>* view);
  // Raw-pointer out-param variant. The caller owns the returned view and must
  // delete it (or call Close() and delete it).
  rocksdb::Status OpenHistoryView(
      const std::string& batch_id, HistoryView** view);
  // Alternative naming for the same operation, provided for callers that use
  // the "historical view" / "batch view" vocabulary.
  rocksdb::Status OpenHistoricalView(
      const std::string& batch_id,
      std::unique_ptr<HistoryView>* view);
  rocksdb::Status OpenBatchHistoryView(
      const std::string& batch_id,
      std::unique_ptr<HistoryView>* view);
  rocksdb::Status OpenBatchView(
      const std::string& batch_id,
      std::unique_ptr<HistoryView>* view);
  // Additional vocabulary alias.
  rocksdb::Status OpenHistoryReadView(
      const std::string& batch_id,
      std::unique_ptr<HistoryView>* view);

  // The configured history window size in complete batches (32 by default).
  size_t HistoryWindowSize() const;

  // Batch ids that can currently be opened with OpenHistoryView, in database
  // commit order (oldest first).
  rocksdb::Status ListHistoryWindowBatches(
      std::vector<std::string>* batch_ids) const;

  // Runs a history checkpoint/garbage-collection pass immediately. Runs
  // automatically every window of commits; this is exposed for operators
  // and tests that want the bounded on-disk footprint settled before a size
  // measurement.
  rocksdb::Status CompactBatchHistory();

  // Logical size in bytes of all files used by the batch history store
  // (journal and baselines).
  uint64_t BatchHistoryLogicalBytes() const;

  // The underlying history store (may be nullptr when history is disabled).
  BatchHistoryStore* batch_history() const { return history_.get(); }

  // ---- Named subscriptions ----
  //
  // Creates a subscription under `name` and materializes its initial full
  // database copy (every device_state and state_events record at one commit
  // point). Registrations can continue while the copy is being generated or
  // read. Creating the same name again resumes the original subscription with
  // its original progress; a different name starts independently at the
  // current commit point. The subscription survives service restarts.
  rocksdb::Status CreateSubscription(const std::string& name,
                                     SubscriptionState* state_out);

  // Re-reads the initial copy of an existing subscription by name, before or
  // after confirmation. The returned snapshot is immutable and keeps its
  // original bytes even while registration continues.
  rocksdb::Status ReadSubscriptionSnapshot(
      const std::string& name,
      std::unique_ptr<SubscriptionSnapshot>* snapshot_out);

  // Explicitly confirms receipt of the initial copy. Pages can only be
  // collected after this. Idempotent.
  rocksdb::Status ConfirmSubscriptionSnapshot(const std::string& name);

  // Reads one page of registrations starting from subscription sequence
  // `from_seq` (1-based after the copy's commit point), ordered by commit.
  // Every entry carries the registration id, the current device state and
  // its paired event; both parts always share one entry/page. Unacknowledged
  // pages can be re-read. `max_entries` of 0 uses the store default.
  rocksdb::Status ReadSubscriptionPage(const std::string& name,
                                       uint64_t from_seq, size_t max_entries,
                                       SubscriptionPage* page_out);

  // Durably acknowledges that `seq` and every earlier sequence have been
  // received by this subscription. Re-acknowledging the same sequence
  // succeeds; another subscription's position is never affected.
  rocksdb::Status AckSubscription(const std::string& name, uint64_t seq);

  // Durable state and logical on-disk size of the subscription store.
  rocksdb::Status GetSubscriptionState(
      const std::string& name, SubscriptionState* state_out) const;
  std::vector<SubscriptionState> ListSubscriptions() const;
  rocksdb::Status CompactSubscriptionStore();
  uint64_t SubscriptionLogicalBytes() const;

  // The underlying subscription store (may be nullptr when disabled).
  SubscriptionStore* subscription_store() const {
    return subscriptions_.get();
  }

  // ---- Online troubleshooting search (model + status secondary index) ----
  //
  // The index is a derived, durable structure over the two service column
  // families. Enabling it on an existing registry runs an online backfill at
  // one database commit point while normal reads and registrations continue;
  // registrations that change search eligibility are incorporated through the
  // commit path even before the build finishes. Until the index reaches
  // kReady, query calls return Status::Incomplete with an explicit message.
  // A completed enablement is persisted and automatically recovered on
  // restart, so search keeps working without calling enable again.

  // Enables the search index and waits for the initial online build to finish
  // (bounded by `timeout_millis`; 0 uses the service default). Idempotent:
  // calling it on an already ready index returns OK immediately; calling it
  // while a build is running waits for that build; after a failed build it
  // starts a fresh one. Writers and normal reads are unaffected throughout.
  rocksdb::Status EnableDeviceSearch(uint64_t timeout_millis =
                                         kDefaultSearchReadyTimeoutMs);
  // Non-blocking form: ensures the index exists and a background build is
  // running, then returns OK. Poll GetDeviceSearchStatus() or
  // WaitForDeviceSearchReady() for completion. Safe to call repeatedly.
  rocksdb::Status StartDeviceSearchIndex();
  // Waits until the index is ready (OK), the build fails (Corruption/IOError)
  // or the timeout elapses (Status::TimedOut; the build keeps running).
  rocksdb::Status WaitForDeviceSearchReady(uint64_t timeout_millis);
  // Current index state and build progress. Never fails; returns kDisabled
  // when search has not been enabled in this process or durable marker.
  DeviceSearchStatusInfo GetDeviceSearchStatus() const;
  bool IsDeviceSearchReady() const;

  // Opens a stable, byte-ordered paged query for the exact (model, status)
  // pair at the current commit point. The returned cursor pins the result set
  // and the paired events for its whole lifetime. Returns:
  //   - InvalidArgument for empty model/status or null output,
  //   - NotSupported when search has never been enabled,
  //   - Incomplete while the index is still building,
  //   - OK with a cursor otherwise (possibly with zero matches).
  rocksdb::Status OpenDeviceSearchQuery(
      const std::string& model, const std::string& status,
      std::unique_ptr<DeviceSearchQuery>* query);
  // Raw-pointer out-param variant; the caller owns the cursor and must delete
  // it (or call Close() and delete).
  rocksdb::Status OpenDeviceSearchQuery(const std::string& model,
                                        const std::string& status,
                                        DeviceSearchQuery** query);

  // One-shot independent query returning the first `max_entries` hits (0 uses
  // the configured default page size) at a fresh commit point. Equivalent to
  // opening a cursor and reading its first page. Each call sees all
  // registrations confirmed before the call.
  rocksdb::Status SearchDevices(const std::string& model,
                                const std::string& status,
                                size_t max_entries,
                                std::vector<DeviceSearchHit>* hits_out);
  // One-shot first page with full page metadata (total matches, has_more,
  // commit sequence).
  rocksdb::Status SearchDevicePage(const std::string& model,
                                   const std::string& status,
                                   size_t max_entries,
                                   DeviceSearchPage* page_out);
  // Offset-based one-shot page (0-based offset into the ordered match set at
  // THIS call's commit point). Unlike a cursor, successive offset calls are
  // independent commit points and may reflect intervening registrations.
  rocksdb::Status SearchDevicesPage(const std::string& model,
                                    const std::string& status,
                                    size_t offset, size_t limit,
                                    DeviceSearchPage* page_out);

  // Forces the search store to fold its delta journal into a fresh full
  // snapshot and reset the journal. Exposed for operators/tests that want the
  // on-disk index footprint settled.
  rocksdb::Status CompactDeviceSearch();
  // Logical size in bytes of all search index files (marker, snapshot,
  // journal).
  uint64_t DeviceSearchLogicalBytes() const;
  // The underlying search store (may be nullptr when search is disabled and
  // no durable marker exists).
  DeviceSearchStore* device_search_store() const;

  // ---- Vocabulary aliases for the troubleshooting search API ----
  rocksdb::Status EnableSearchIndex(uint64_t timeout_millis =
                                        kDefaultSearchReadyTimeoutMs);
  rocksdb::Status EnableTroubleshootSearch(uint64_t timeout_millis =
                                             kDefaultSearchReadyTimeoutMs);
  rocksdb::Status EnableDeviceRegistrySearch(
      uint64_t timeout_millis = kDefaultSearchReadyTimeoutMs);
  rocksdb::Status BuildDeviceSearchIndex(
      uint64_t timeout_millis = kDefaultSearchReadyTimeoutMs);
  rocksdb::Status StartDeviceSearch();
  rocksdb::Status StartTroubleshootSearch();
  rocksdb::Status WaitForSearchReady(uint64_t timeout_millis);
  DeviceSearchStatusInfo GetSearchStatus() const;
  DeviceSearchStatusInfo GetTroubleshootSearchStatus() const;
  bool IsSearchReady() const;
  rocksdb::Status OpenDeviceSearch(const std::string& model,
                                   const std::string& status,
                                   std::unique_ptr<DeviceSearchQuery>* query);
  rocksdb::Status OpenTroubleshootQuery(
      const std::string& model, const std::string& status,
      std::unique_ptr<DeviceSearchQuery>* query);
  rocksdb::Status OpenDeviceSearchCursor(
      const std::string& model, const std::string& status,
      std::unique_ptr<DeviceSearchQuery>* query);
  rocksdb::Status TroubleshootSearch(const std::string& model,
                                     const std::string& status,
                                     size_t max_entries,
                                     std::vector<DeviceSearchHit>* hits_out);
  rocksdb::Status QueryDevicesByModelStatus(
      const std::string& model, const std::string& status,
      size_t max_entries, std::vector<DeviceSearchHit>* hits_out);
  rocksdb::Status SearchDeviceRegistry(const std::string& model,
                                       const std::string& status,
                                       size_t max_entries,
                                       std::vector<DeviceSearchHit>* hits_out);

  // ---- Additional short/vocabulary entry points (same implementation) ----
  rocksdb::Status EnableSearch(
      uint64_t timeout_millis = kDefaultSearchReadyTimeoutMs);
  // Blocking alias for the index-enable operation (waits for the build).
  rocksdb::Status EnableDeviceSearchIndex(
      uint64_t timeout_millis = kDefaultSearchReadyTimeoutMs);
  rocksdb::Status EnableTroubleshootingSearch(
      uint64_t timeout_millis = kDefaultSearchReadyTimeoutMs);
  rocksdb::Status BuildSearchIndex(
      uint64_t timeout_millis = kDefaultSearchReadyTimeoutMs);
  rocksdb::Status StartSearch();
  rocksdb::Status StartDeviceSearchIndexBuild();
  rocksdb::Status WaitForSearchIndexReady(uint64_t timeout_millis);
  rocksdb::Status OpenSearchQuery(
      const std::string& model, const std::string& status,
      std::unique_ptr<DeviceSearchQuery>* query);
  rocksdb::Status Search(const std::string& model, const std::string& status,
                        size_t max_entries,
                        std::vector<DeviceSearchHit>* hits_out);
  rocksdb::Status SearchDevice(const std::string& model,
                               const std::string& status,
                               size_t max_entries,
                               std::vector<DeviceSearchHit>* hits_out);
  rocksdb::Status QueryDevices(const std::string& model,
                               const std::string& status,
                               size_t max_entries,
                               std::vector<DeviceSearchHit>* hits_out);
  DeviceSearchStatusInfo GetSearchIndexStatus() const;
  bool SearchReady() const;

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

  // Durable batch-id history store (nullptr when disabled).
  std::unique_ptr<BatchHistoryStore> history_;
  // Durable named-subscription store (nullptr when disabled).
  std::unique_ptr<SubscriptionStore> subscriptions_;
  // Durable online troubleshooting search index (nullptr until search is
  // enabled at runtime or recovered from its durable marker at Open).
  std::unique_ptr<DeviceSearchStore> search_;
  // Guards creation/assignment/reset of search_ (but not the store's own
  // internal mutex). Lock ordering with registration_commit_mu_ is:
  // registration_commit_mu_ -> search_lifecycle_mu_ -> DeviceSearchStore mu;
  // query open takes search_lifecycle_mu_ only to grab the raw pointer and
  // releases it before acquiring registration_commit_mu_.
  mutable std::mutex search_lifecycle_mu_;
  size_t search_default_page_size_ = 16;
  uint64_t search_build_delay_us_ = 0;
  // Resolved durable directory for the search store (set in Open).
  std::string search_dir_path_;
  // Serializes the database commit together with the history record append so
  // that history commit ranks are exactly the database commit order even
  // when registration calls arrive from multiple writer threads. RocksDB
  // itself serializes the commit sequence; this lock additionally makes the
  // derived history stream total-ordered with it.
  std::mutex registration_commit_mu_;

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
