//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

// Named subscription support for DeviceRegistrationService.
//
// A receiver subscribes under a durable name. Creating a subscription
// materializes an initial copy (snapshot) of the whole database -- every
// device_state and state_events key/value pair at one database commit point --
// and pins the first registration after that point. Once the receiver
// explicitly confirms the copy, it pages through the registration stream from
// that commit point onward.
//
// Delivery contract:
//  - Registrations are delivered in commit order, one monotonically increasing
//    subscription sequence per confirmed registration, gap-free.
//  - Each page entry carries the registration id plus the exact device state
//    record and the paired state event record written by that registration.
//    The two parts of one registration always appear in the same page entry.
//  - Repeated overwrites of the same device/event are delivered one entry per
//    registration; nothing is collapsed.
//  - The receiver explicitly acknowledges a contiguous prefix of sequences.
//    Unacknowledged pages can be re-read; re-acknowledging the same sequence
//    succeeds; an acknowledgment belonging to another subscription never
//    moves this one. Each subscription has an independent delivery position.
//
// Retention/recovery contract:
//  - The snapshot is retained until it is confirmed. Journal frames are
//    retained while any subscription may still need them (the smallest
//    acknowledged position across all subscriptions bounds garbage
//    collection), so an offline receiver keeps its whole backlog.
//  - Every state transition is persisted before it takes effect: the
//    receiver's acknowledged position survives a process restart, and a torn
//    tail in either the RocksDB WAL or the subscription journal is truncated
//    at recovery so a half-written registration never appears on any page.

#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "rocksdb/db.h"
#include "rocksdb/status.h"

namespace device_registration {

// One confirmed registration as delivered to a subscription page. The two
// encoded records are the exact key/value pairs of the atomic two-column-
// family batch at this commit, so the receiver can apply them verbatim.
struct SubscriptionPageEntry {
  // Gap-free position of this registration in the subscription stream
  // (1-based; the first registration after a subscription's commit point is
  // sequence 1 for that subscription).
  uint64_t seq = 0;
  // Global RocksDB base sequence number of the atomic batch.
  uint64_t rocksdb_sequence = 0;
  // Service-generated registration (batch) id.
  std::string registration_id;
  // Encoded DeviceRecord / StateEventRecord bytes (the stored values).
  std::string device_value;
  std::string event_value;
  // Service keys ("dev:<id>" / "evt:<device>:<event>"), useful when applying
  // the stream onto an empty copy.
  std::string device_key;
  std::string event_key;
};

struct SubscriptionPage {
  // Subscription the page belongs to.
  std::string subscription_name;
  // Entries in commit order. Empty when no unacknowledged registration is
  // available at the requested position yet.
  std::vector<SubscriptionPageEntry> entries;
  // Largest subscription sequence included on this page.
  uint64_t last_seq = 0;
  // Largest registration sequence currently durable in the store (whether or
  // not it fits on this page). The receiver can use it to distinguish "caught
  // up for now" from "the page was truncated by max_entries".
  uint64_t current_max_seq = 0;
  // True when the page contains the newest available registration, i.e.
  // last_seq == current_max_seq.
  bool at_tip = false;

  bool empty() const { return entries.empty(); }
};

// Durable per-subscription state.
struct SubscriptionState {
  std::string name;
  // True once the initial copy exists and is readable.
  bool snapshot_ready = false;
  // True once the receiver explicitly confirmed the initial copy.
  bool snapshot_confirmed = false;
  // RocksDB sequence number at which the snapshot copy was taken; the first
  // delivered registration is the one whose batch committed after it.
  uint64_t snapshot_rocksdb_sequence = 0;
  // Global delivery-journal frame sequence at the snapshot boundary. Frames
  // at or before this point are already represented inside the materialized
  // copy; the first paged registration is the frame after it, exposed to the
  // receiver as local subscription sequence 1. It is 0 when the copy
  // predates every retained journal frame (e.g. the first subscription, whose
  // pre-existing data lives only in the materialized copy).
  uint64_t snapshot_frame_count = 0;
  // Largest subscription sequence durably acknowledged by the receiver
  // (0 before any acknowledgment).
  uint64_t acked_seq = 0;
};

// An immutable materialized initial copy: the full device_state and
// state_events column families at one database commit point.
//
// The copy is fully materialized at open time from a durable snapshot file,
// so repeated reads keep returning the same bytes even while registration
// continues, files are compacted, or the service is restarted. Reads are
// thread-safe; the object itself is immutable after construction.
class SubscriptionSnapshot {
 public:
  SubscriptionSnapshot(std::string subscription_name,
                       uint64_t rocksdb_sequence,
                       uint64_t boundary_frame_seq,
                       std::unordered_map<std::string, std::string> kv);
  ~SubscriptionSnapshot();

  SubscriptionSnapshot(const SubscriptionSnapshot&) = delete;
  SubscriptionSnapshot& operator=(const SubscriptionSnapshot&) = delete;

  const std::string& subscription_name() const { return subscription_name_; }
  uint64_t rocksdb_sequence() const { return rocksdb_sequence_; }
  // Global delivery-journal frame sequence at the copy's commit point. The
  // first paged registration is the next frame, seen as local sequence 1.
  uint64_t boundary_frame_seq() const { return boundary_frame_seq_; }
  // Number of materialized key/value pairs in the copy (both column families).
  size_t key_value_count() const { return kv_.size(); }

  // Read accessors against the pinned copy. device_values and event_values
  // are keyed by the service keys "dev:<id>" and "evt:<device>:<event>".
  std::vector<std::string> DeviceKeys() const;
  std::vector<std::string> EventKeys() const;
  // Returns false when `key` is absent from the copy.
  bool GetRawValue(const std::string& key, std::string* value) const;
  // All materialized key/value pairs (both column families), unordered.
  const std::unordered_map<std::string, std::string>& raw_kv() const {
    return kv_;
  }

  void Close();

 private:
  std::string subscription_name_;
  uint64_t rocksdb_sequence_ = 0;
  uint64_t boundary_frame_seq_ = 0;
  std::unordered_map<std::string, std::string> kv_;
  bool closed_ = false;
};

// Durable, bounded named-subscription store. Defined in
// subscription_store.cc; DeviceRegistrationService owns one instance. All
// methods are thread-safe.
class SubscriptionStore {
 public:
  static rocksdb::Status Open(
      const std::string& dir, rocksdb::DB* db,
      rocksdb::ColumnFamilyHandle* device_cf,
      rocksdb::ColumnFamilyHandle* events_cf,
      std::unique_ptr<SubscriptionStore>* out);

  ~SubscriptionStore();

  void Close();

  // Durable logical size of every subscription file (snapshots, journal,
  // per-subscription state, counter), counted by logical file length.
  uint64_t LogicalBytes() const;

  // Creates a subscription under `name` and materializes its initial copy at
  // the current database commit point. Registration may continue while the
  // copy is being built. Creating the same name again returns the existing
  // subscription with its original progress (snapshot readiness and acked
  // position), even after the registration process restarts. A different name
  // starts an independent subscription at the current commit point.
  rocksdb::Status CreateSubscription(const std::string& name,
                                     SubscriptionState* state_out);

  // Re-reads the initial copy of an existing subscription by name, before or
  // after confirmation. Status::NotFound when the name is unknown or the copy
  // has not finished materializing.
  rocksdb::Status ReadSnapshot(
      const std::string& name,
      std::unique_ptr<SubscriptionSnapshot>* snapshot_out);

  // Explicit receiver confirmation of the initial copy. From this point on
  // pages may be collected. Idempotent. NotFound when the name is unknown or
  // the copy is not materialized yet.
  rocksdb::Status ConfirmSnapshot(const std::string& name);

  // Reads one page starting at subscription sequence `from_seq` (1-based).
  // `max_entries` bounds the number of entries on the page; 0 means the
  // store default. Pages can be re-read until the sequences they cover are
  // acknowledged. NotFound when the name is unknown; InvalidArgument when the
  // copy has not been confirmed, `from_seq` is zero, or `from_seq` is beyond
  // the largest acknowledged position (a position already released).
  rocksdb::Status ReadPage(const std::string& name, uint64_t from_seq,
                           size_t max_entries, SubscriptionPage* page_out);

  // Durably records that `seq` and every earlier sequence have been received
  // by this subscription. Re-acknowledging the same or a lower sequence
  // succeeds (idempotent); a jump over not-yet-acknowledged sequences is
  // rejected. The acknowledgment is persisted (atomic state-file replacement
  // plus fsync) before success is returned and only moves this subscription.
  rocksdb::Status Ack(const std::string& name, uint64_t seq);

  // Current durable state of one subscription. NotFound for an unknown name.
  rocksdb::Status GetState(const std::string& name,
                           SubscriptionState* state_out) const;
  // All known subscriptions in name order.
  std::vector<SubscriptionState> ListSubscriptions() const;

  // Appends one confirmed registration to the delivery journal, assigning the
  // next gap-free subscription sequence. Called by the service while holding
  // its commit-order lock, immediately after the synced database batch
  // commits, so journal order equals database commit order.
  rocksdb::Status AppendRegistration(
      const std::string& registration_id, uint64_t rocksdb_sequence,
      const std::string& device_key, const std::string& device_value,
      const std::string& event_key, const std::string& event_value,
      uint64_t* subscription_seq_out);

  // Forces a retention/garbage-collection pass: journal frames and snapshots
  // that every subscription has moved past are released. Exposed so tests can
  // settle the on-disk footprint before measuring it.
  rocksdb::Status Compact();

  // Number of complete registrations currently held in the journal.
  size_t JournalFrameCount() const;

 private:
  SubscriptionStore();

  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace device_registration
