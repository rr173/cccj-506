//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "subscription_store.h"

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <deque>
#include <filesystem>
#include <unordered_set>

#if defined(__unix__) || defined(__APPLE__)
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace device_registration {

namespace {

namespace fs = std::filesystem;

// File-type magics.
constexpr char kJournalMagic[4] = {'D', 'R', 'S', 'J'};
constexpr char kSnapshotMagic[4] = {'D', 'R', 'S', 'S'};
constexpr char kStateMagic[4] = {'D', 'R', 'S', 'T'};
constexpr char kCounterMagic[4] = {'D', 'R', 'S', 'C'};
constexpr uint16_t kSubscriptionFormatVersion = 1;
// magic(4) + version(2) + body_len(4) + crc64(8)
constexpr size_t kFrameHeaderSize = 18;
constexpr size_t kDefaultPageEntries = 256;
constexpr size_t kMaxPageEntries = 4096;
// Automatic journal GC needs at least this many releasable frames and at
// least this many releasable bytes before it rewrites the journal. Explicit
// Compact() calls ignore the threshold.
constexpr size_t kAutoGcFrameThreshold = 256;
constexpr uint64_t kAutoGcByteThreshold = 1ull << 20;

uint64_t Fnv1a64(const std::string& data) {
  uint64_t hash = 0xcbf29ce484222325ULL;
  for (unsigned char c : data) {
    hash ^= static_cast<uint64_t>(c);
    hash *= 0x100000001b3ULL;
  }
  return hash;
}

void PutU16(std::string* out, uint16_t v) {
  out->push_back(static_cast<char>((v >> 8) & 0xff));
  out->push_back(static_cast<char>(v & 0xff));
}

void PutU32(std::string* out, uint32_t v) {
  out->push_back(static_cast<char>((v >> 24) & 0xff));
  out->push_back(static_cast<char>((v >> 16) & 0xff));
  out->push_back(static_cast<char>((v >> 8) & 0xff));
  out->push_back(static_cast<char>(v & 0xff));
}

void PutU64(std::string* out, uint64_t v) {
  for (int i = 7; i >= 0; --i) {
    out->push_back(static_cast<char>((v >> (8 * i)) & 0xff));
  }
}

void PutBytes(std::string* out, const std::string& bytes) {
  PutU32(out, static_cast<uint32_t>(bytes.size()));
  out->append(bytes);
}

uint16_t GetU16(const char* p) {
  return static_cast<uint16_t>((static_cast<unsigned char>(p[0]) << 8) |
                               static_cast<unsigned char>(p[1]));
}

uint32_t GetU32(const char* p) {
  return (static_cast<uint32_t>(static_cast<unsigned char>(p[0])) << 24) |
         (static_cast<uint32_t>(static_cast<unsigned char>(p[1])) << 16) |
         (static_cast<uint32_t>(static_cast<unsigned char>(p[2])) << 8) |
         static_cast<uint32_t>(static_cast<unsigned char>(p[3]));
}

uint64_t GetU64(const char* p) {
  uint64_t v = 0;
  for (int i = 0; i < 8; ++i) {
    v = (v << 8) | static_cast<unsigned char>(p[i]);
  }
  return v;
}

bool ReadBytes(const char* base, size_t total, size_t* pos,
               std::string* out) {
  if (*pos + 4 > total) {
    return false;
  }
  uint32_t len = GetU32(base + *pos);
  *pos += 4;
  if (static_cast<uint64_t>(*pos) + len > total) {
    return false;
  }
  out->assign(base + *pos, len);
  *pos += len;
  return true;
}

std::string Envelope(const char magic[4], const std::string& body) {
  std::string env;
  env.reserve(kFrameHeaderSize + body.size());
  env.append(magic, 4);
  PutU16(&env, kSubscriptionFormatVersion);
  PutU32(&env, static_cast<uint32_t>(body.size()));
  PutU64(&env, Fnv1a64(body));
  env.append(body);
  return env;
}

// Validates an envelope header and returns the body bounds. `body_off` /
// `body_end` are set only when the full frame (header + body) is present and
// its checksum matches.
bool ParseEnvelope(const std::string& content, size_t off,
                   const char* expected_magic, size_t* body_off,
                   size_t* body_end) {
  if (off + kFrameHeaderSize > content.size()) {
    return false;
  }
  if (std::memcmp(content.data() + off, expected_magic, 4) != 0) {
    return false;
  }
  if (GetU16(content.data() + off + 4) != kSubscriptionFormatVersion) {
    return false;
  }
  const uint32_t body_len = GetU32(content.data() + off + 6);
  const uint64_t crc = GetU64(content.data() + off + 10);
  const size_t end = off + kFrameHeaderSize + body_len;
  if (end > content.size()) {
    return false;  // truncated tail
  }
  const std::string body = content.substr(off + kFrameHeaderSize, body_len);
  if (Fnv1a64(body) != crc) {
    return false;  // corrupt/torn tail
  }
  *body_off = off + kFrameHeaderSize;
  *body_end = end;
  return true;
}

#if defined(__unix__) || defined(__APPLE__)
bool WriteAllFd(int fd, const char* data, size_t size) {
  size_t written = 0;
  while (written < size) {
    ssize_t n = ::write(fd, data + written, size - written);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      return false;
    }
    written += static_cast<size_t>(n);
  }
  return true;
}

std::string ParentDir(const std::string& path) {
  size_t pos = path.find_last_of('/');
  if (pos == std::string::npos) {
    return ".";
  }
  return path.substr(0, pos);
}

rocksdb::Status AtomicWrite(const std::string& path,
                            const std::string& data) {
  const std::string tmp = path + ".tmp";
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (fd < 0) {
    return rocksdb::Status::IOError(
        "subscription: cannot create temp file",
        tmp + ": " + std::strerror(errno));
  }
  if (!WriteAllFd(fd, data.data(), data.size())) {
    int err = errno;
    ::close(fd);
    ::unlink(tmp.c_str());
    return rocksdb::Status::IOError("subscription: write failed",
                                    tmp + ": " + std::strerror(err));
  }
  if (::fsync(fd) != 0) {
    int err = errno;
    ::close(fd);
    ::unlink(tmp.c_str());
    return rocksdb::Status::IOError("subscription: fsync failed",
                                    tmp + ": " + std::strerror(err));
  }
  if (::close(fd) != 0) {
    int err = errno;
    ::unlink(tmp.c_str());
    return rocksdb::Status::IOError("subscription: close failed",
                                    tmp + ": " + std::strerror(err));
  }
  if (::rename(tmp.c_str(), path.c_str()) != 0) {
    int err = errno;
    ::unlink(tmp.c_str());
    return rocksdb::Status::IOError("subscription: atomic rename failed",
                                    path + ": " + std::strerror(err));
  }
  int dfd = ::open(ParentDir(path).c_str(), O_RDONLY | O_DIRECTORY);
  if (dfd >= 0) {
    (void)::fsync(dfd);
    ::close(dfd);
  }
  return rocksdb::Status::OK();
}

bool ReadWholeFile(const std::string& path, std::string* out) {
  int fd = ::open(path.c_str(), O_RDONLY);
  if (fd < 0) {
    return false;
  }
  char buf[65536];
  while (true) {
    ssize_t n = ::read(fd, buf, sizeof(buf));
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      ::close(fd);
      return false;
    }
    if (n == 0) {
      break;
    }
    out->append(buf, static_cast<size_t>(n));
  }
  return ::close(fd) == 0;
}

void FsyncDirectory(const std::string& dir) {
  int dfd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY);
  if (dfd >= 0) {
    (void)::fsync(dfd);
    ::close(dfd);
  }
}
#else
rocksdb::Status AtomicWrite(const std::string& path,
                            const std::string& data) {
  const std::string tmp = path + ".tmp";
  {
    std::ofstream out(tmp, std::ios::binary | std::ios::trunc);
    if (!out) {
      return rocksdb::Status::IOError(
          "subscription: cannot create temp file", tmp);
    }
    out.write(data.data(), static_cast<std::streamsize>(data.size()));
    out.flush();
    if (!out) {
      return rocksdb::Status::IOError("subscription: write failed", tmp);
    }
  }
  std::error_code ec;
  fs::rename(tmp, path, ec);
  if (ec) {
    return rocksdb::Status::IOError("subscription: atomic rename failed",
                                    path + ": " + ec.message());
  }
  return rocksdb::Status::OK();
}

bool ReadWholeFile(const std::string& path, std::string* out) {
  std::ifstream in(path, std::ios::binary);
  if (!in) {
    return false;
  }
  out->assign(std::istreambuf_iterator<char>(in),
              std::istreambuf_iterator<char>());
  return true;
}

void FsyncDirectory(const std::string&) {}
#endif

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

std::string FileBase(const std::string& name) {
  char buf[24];
  std::snprintf(buf, sizeof(buf), "sub_%016llx",
                static_cast<unsigned long long>(Fnv1a64(name)));
  return buf;
}

}  // namespace

// ---------------------------------------------------------------------------
// SubscriptionSnapshot
// ---------------------------------------------------------------------------

SubscriptionSnapshot::SubscriptionSnapshot(
    std::string subscription_name, uint64_t rocksdb_sequence,
    uint64_t boundary_frame_seq,
    std::unordered_map<std::string, std::string> kv)
    : subscription_name_(std::move(subscription_name)),
      rocksdb_sequence_(rocksdb_sequence),
      boundary_frame_seq_(boundary_frame_seq),
      kv_(std::move(kv)) {}

SubscriptionSnapshot::~SubscriptionSnapshot() { Close(); }

void SubscriptionSnapshot::Close() {
  if (closed_) {
    return;
  }
  closed_ = true;
  std::unordered_map<std::string, std::string>().swap(kv_);
}

std::vector<std::string> SubscriptionSnapshot::DeviceKeys() const {
  std::vector<std::string> keys;
  const std::string prefix = "dev:";
  for (const auto& entry : kv_) {
    if (entry.first.compare(0, prefix.size(), prefix) == 0) {
      keys.push_back(entry.first);
    }
  }
  std::sort(keys.begin(), keys.end());
  return keys;
}

std::vector<std::string> SubscriptionSnapshot::EventKeys() const {
  std::vector<std::string> keys;
  const std::string prefix = "evt:";
  for (const auto& entry : kv_) {
    if (entry.first.compare(0, prefix.size(), prefix) == 0) {
      keys.push_back(entry.first);
    }
  }
  std::sort(keys.begin(), keys.end());
  return keys;
}

bool SubscriptionSnapshot::GetRawValue(const std::string& key,
                                       std::string* value) const {
  auto it = kv_.find(key);
  if (it == kv_.end()) {
    return false;
  }
  *value = it->second;
  return true;
}

// ---------------------------------------------------------------------------
// SubscriptionStore implementation
// ---------------------------------------------------------------------------

struct SubscriptionStore::Impl {
  struct Frame {
    uint64_t seq = 0;
    uint64_t rocksdb_sequence = 0;
    std::string registration_id;
    std::string device_key;
    std::string device_value;
    std::string event_key;
    std::string event_value;
  };

  std::string dir;
  std::string journal_path;
  std::string counter_path;
  rocksdb::DB* db = nullptr;
  rocksdb::ColumnFamilyHandle* device_cf = nullptr;
  rocksdb::ColumnFamilyHandle* events_cf = nullptr;

  mutable std::mutex mu;
  bool closed = false;

  // Retained journal frames in gap-free global seq order. The front may have
  // been released by GC; oldest retained seq is frames_.front().seq.
  std::deque<Frame> frames;
  // name -> durable state.
  std::unordered_map<std::string, SubscriptionState> states;
  // Next global journal seq to allocate (1-based across the store lifetime).
  uint64_t next_seq = 1;
  // Durable GC anchor: the global seq / RocksDB seq of the newest frame ever
  // removed by garbage collection (0,0 when nothing has been removed). It lets
  // a newly created subscription locate its commit-point boundary even after
  // the older journal prefix was rewritten away.
  uint64_t anchor_global_seq = 0;
  uint64_t anchor_rocksdb_seq = 0;
  uint64_t counter_next_seq = 0;  // last value read from counter.dat

#if defined(__unix__) || defined(__APPLE__)
  int journal_fd = -1;
#else
  std::ofstream journal_stream;
#endif

  std::string StatePath(const std::string& name) const {
    return dir + "/" + FileBase(name) + ".state";
  }
  std::string SnapshotPath(const std::string& name) const {
    return dir + "/" + FileBase(name) + ".snapshot";
  }

  // Smallest global frame sequence any subscription still needs. A
  // subscription has incorporated frames up to (snapshot boundary + local
  // acks); its next required frame is one beyond that. Frames strictly below
  // every subscription's next-needed frame are releasable, so the GC
  // watermark is the smallest incorporated global position across all
  // subscriptions. A freshly created, never-acked subscription pins
  // everything after its copy boundary.
  uint64_t GlobalWatermarkLocked() const {
    // With no subscribers at all, every frame is unreferenced and releasable,
    // so the watermark reaches the journal tip. This keeps the feature-off
    // (and pre-first-subscription) disk cost at zero.
    if (states.empty()) {
      return NewestFrameSeqLocked();
    }
    uint64_t min_incorporated = 0;
    bool first = true;
    for (const auto& entry : states) {
      const uint64_t incorporated = entry.second.snapshot_frame_count +
                                    entry.second.acked_seq;
      if (first || incorporated < min_incorporated) {
        min_incorporated = incorporated;
        first = false;
      }
    }
    return min_incorporated;
  }

  uint64_t NewestFrameSeqLocked() const {
    return frames.empty() ? 0 : frames.back().seq;
  }

  std::string EncodeStateBody(const SubscriptionState& st) const {
    std::string body;
    PutBytes(&body, st.name);
    body.push_back(st.snapshot_ready ? 1 : 0);
    body.push_back(st.snapshot_confirmed ? 1 : 0);
    PutU64(&body, st.snapshot_rocksdb_sequence);
    PutU64(&body, st.snapshot_frame_count);
    PutU64(&body, st.acked_seq);
    return body;
  }

  rocksdb::Status DecodeStateBody(const std::string& body,
                                  SubscriptionState* st) const {
    const char* p = body.data();
    const size_t n = body.size();
    size_t pos = 0;
    if (!ReadBytes(p, n, &pos, &st->name) || pos + 2 > n) {
      return rocksdb::Status::Corruption(
          "subscription: state body is truncated");
    }
    st->snapshot_ready = static_cast<unsigned char>(p[pos++]) != 0;
    st->snapshot_confirmed = static_cast<unsigned char>(p[pos++]) != 0;
    if (pos + 24 > n) {
      return rocksdb::Status::Corruption(
          "subscription: state body is truncated");
    }
    st->snapshot_rocksdb_sequence = GetU64(p + pos);
    pos += 8;
    st->snapshot_frame_count = GetU64(p + pos);
    pos += 8;
    st->acked_seq = GetU64(p + pos);
    pos += 8;
    if (pos != n) {
      return rocksdb::Status::Corruption(
          "subscription: state body has trailing bytes");
    }
    return rocksdb::Status::OK();
  }

  rocksdb::Status PersistStateLocked(const SubscriptionState& st) {
    return AtomicWrite(StatePath(st.name),
                       Envelope(kStateMagic, EncodeStateBody(st)));
  }

  std::string EncodeSnapshotBody(const std::string& name,
                                 uint64_t rocksdb_sequence,
                                 uint64_t frame_count,
                                 const std::unordered_map<std::string,
                                                          std::string>& kv) {
    std::string body;
    PutBytes(&body, name);
    PutU64(&body, rocksdb_sequence);
    PutU64(&body, frame_count);
    PutU32(&body, static_cast<uint32_t>(kv.size()));
    // Deterministic key order keeps the file content stable.
    std::vector<std::string> keys;
    keys.reserve(kv.size());
    for (const auto& entry : kv) {
      keys.push_back(entry.first);
    }
    std::sort(keys.begin(), keys.end());
    for (const std::string& key : keys) {
      PutBytes(&body, key);
      PutBytes(&body, kv.at(key));
    }
    return body;
  }

  rocksdb::Status DecodeSnapshotFile(
      const std::string& path, const std::string& expected_name,
      uint64_t* rocksdb_sequence, uint64_t* frame_count,
      std::unordered_map<std::string, std::string>* kv) {
    std::string content;
    if (!ReadWholeFile(path, &content)) {
      return rocksdb::Status::IOError(
          "subscription: cannot read snapshot file", path);
    }
    size_t body_off = 0;
    size_t body_end = 0;
    if (!ParseEnvelope(content, 0, kSnapshotMagic, &body_off, &body_end) ||
        body_end != content.size()) {
      return rocksdb::Status::Corruption(
          "subscription: snapshot file is corrupt or truncated", path);
    }
    const std::string body = content.substr(body_off, body_end - body_off);
    const char* p = body.data();
    const size_t n = body.size();
    size_t pos = 0;
    std::string name;
    if (!ReadBytes(p, n, &pos, &name) || pos + 20 > n) {
      return rocksdb::Status::Corruption(
          "subscription: snapshot body is truncated", path);
    }
    if (name != expected_name) {
      return rocksdb::Status::Corruption(
          "subscription: snapshot file belongs to a different subscription",
          path + ": expected " + expected_name + " got " + name);
    }
    *rocksdb_sequence = GetU64(p + pos);
    pos += 8;
    *frame_count = GetU64(p + pos);
    pos += 8;
    uint32_t count = GetU32(p + pos);
    pos += 4;
    kv->clear();
    kv->reserve(count);
    for (uint32_t i = 0; i < count; ++i) {
      std::string key;
      std::string value;
      if (!ReadBytes(p, n, &pos, &key) ||
          !ReadBytes(p, n, &pos, &value)) {
        return rocksdb::Status::Corruption(
            "subscription: snapshot key/value list is truncated", path);
      }
      (*kv)[std::move(key)] = std::move(value);
    }
    if (pos != n) {
      return rocksdb::Status::Corruption(
          "subscription: snapshot body has trailing bytes", path);
    }
    return rocksdb::Status::OK();
  }

  // Global seq of the newest frame committed at or before RocksDB sequence
  // `snap_seq`. Frames are gap-free with strictly increasing RocksDB
  // sequences; frames older than the GC anchor were already incorporated into
  // earlier subscription copies and cannot fall after a new snapshot point.
  uint64_t FrameBoundaryLocked(uint64_t snap_seq) const {
    uint64_t boundary = anchor_global_seq;
    if (anchor_rocksdb_seq > snap_seq) {
      // The anchor must never be ahead of a current database snapshot; that
      // would mean a GC'd frame committed after this snapshot.
      return 0;
    }
    for (const Frame& f : frames) {
      if (f.rocksdb_sequence <= snap_seq) {
        boundary = f.seq;
      } else {
        break;
      }
    }
    return boundary;
  }

  rocksdb::Status OpenJournalFdLocked() {
#if defined(__unix__) || defined(__APPLE__)
    if (journal_fd >= 0) {
      return rocksdb::Status::OK();
    }
    journal_fd = ::open(journal_path.c_str(),
                        O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (journal_fd < 0) {
      return rocksdb::Status::IOError(
          "subscription: cannot open journal for append",
          journal_path + ": " + std::strerror(errno));
    }
    return rocksdb::Status::OK();
#else
    journal_stream.open(journal_path,
                        std::ios::binary | std::ios::out | std::ios::app);
    if (!journal_stream) {
      return rocksdb::Status::IOError(
          "subscription: cannot open journal for append", journal_path);
    }
    return rocksdb::Status::OK();
#endif
  }

  void CloseJournalFdLocked() {
#if defined(__unix__) || defined(__APPLE__)
    if (journal_fd >= 0) {
      (void)::fsync(journal_fd);
      ::close(journal_fd);
      journal_fd = -1;
    }
#else
    if (journal_stream.is_open()) {
      journal_stream.flush();
      journal_stream.close();
    }
#endif
  }

  rocksdb::Status AppendJournalBytesLocked(const std::string& bytes) {
#if defined(__unix__) || defined(__APPLE__)
    if (journal_fd < 0) {
      rocksdb::Status s = OpenJournalFdLocked();
      if (!s.ok()) {
        return s;
      }
    }
    if (!WriteAllFd(journal_fd, bytes.data(), bytes.size())) {
      int err = errno;
      return rocksdb::Status::IOError(
          "subscription: journal append failed",
          journal_path + ": " + std::strerror(err));
    }
    return rocksdb::Status::OK();
#else
    if (!journal_stream.is_open()) {
      rocksdb::Status s = OpenJournalFdLocked();
      if (!s.ok()) {
        return s;
      }
    }
    journal_stream.write(bytes.data(),
                         static_cast<std::streamsize>(bytes.size()));
    journal_stream.flush();
    if (!journal_stream) {
      return rocksdb::Status::IOError(
          "subscription: journal append failed", journal_path);
    }
    return rocksdb::Status::OK();
#endif
  }

  std::string EncodeFrameBody(const Frame& f) const {
    std::string body;
    PutU64(&body, f.seq);
    PutU64(&body, f.rocksdb_sequence);
    PutBytes(&body, f.registration_id);
    PutBytes(&body, f.device_key);
    PutBytes(&body, f.device_value);
    PutBytes(&body, f.event_key);
    PutBytes(&body, f.event_value);
    return body;
  }

  bool DecodeFrameBody(const std::string& body, Frame* f) const {
    const char* p = body.data();
    const size_t n = body.size();
    size_t pos = 0;
    if (pos + 16 > n) {
      return false;
    }
    f->seq = GetU64(p + pos);
    pos += 8;
    f->rocksdb_sequence = GetU64(p + pos);
    pos += 8;
    return ReadBytes(p, n, &pos, &f->registration_id) &&
           ReadBytes(p, n, &pos, &f->device_key) &&
           ReadBytes(p, n, &pos, &f->device_value) &&
           ReadBytes(p, n, &pos, &f->event_key) &&
           ReadBytes(p, n, &pos, &f->event_value) && pos == n;
  }

  // Rewrites the journal as the retained suffix and refreshes the durable
  // counter and GC anchor. Caller holds mu.
  rocksdb::Status RewriteJournalLocked() {
    // Close the append descriptor before the atomic rename: otherwise it
    // keeps writing to the old unlinked inode and the reopened file would
    // silently miss every frame appended after the rewrite.
    CloseJournalFdLocked();
    std::string journal_bytes;
    for (const Frame& f : frames) {
      journal_bytes += Envelope(kJournalMagic, EncodeFrameBody(f));
    }
    rocksdb::Status s = AtomicWrite(journal_path, journal_bytes);
    if (!s.ok()) {
      // Best effort: reopen the pre-existing file so the store stays usable.
      rocksdb::Status reopen_s = OpenJournalFdLocked();
      reopen_s.PermitUncheckedError();
      return s;
    }
    std::string counter_body;
    PutU64(&counter_body, next_seq);
    PutU64(&counter_body, anchor_global_seq);
    PutU64(&counter_body, anchor_rocksdb_seq);
    s = AtomicWrite(counter_path,
                    Envelope(kCounterMagic, counter_body));
    if (!s.ok()) {
      return s;
    }
    counter_next_seq = next_seq;
    return OpenJournalFdLocked();
  }

  // Releases frames every subscription has moved past and snapshot files
  // whose copies have been confirmed. Caller holds mu. `force` ignores the
  // automatic-GC thresholds.
  rocksdb::Status GcLocked(bool force) {
    const uint64_t watermark = GlobalWatermarkLocked();
    size_t removed = 0;
    uint64_t removed_bytes = 0;
    Frame last_removed;
    bool removed_any = false;
    while (!frames.empty() && frames.front().seq <= watermark) {
      removed_bytes += Envelope(kJournalMagic,
                                EncodeFrameBody(frames.front())).size();
      last_removed = frames.front();
      removed_any = true;
      frames.pop_front();
      ++removed;
    }
    if (removed_any) {
      anchor_global_seq = last_removed.seq;
      anchor_rocksdb_seq = last_removed.rocksdb_sequence;
    }
    // Rewrite only when forced or once a bounded threshold is crossed, so the
    // retained suffix is materialized in one batched atomic replace rather
    // than paying an fsync per registration.
    if (removed > 0 &&
        (force || removed >= kAutoGcFrameThreshold ||
         removed_bytes >= kAutoGcByteThreshold)) {
      rocksdb::Status s = RewriteJournalLocked();
      if (!s.ok()) {
        return s;
      }
    }

    // A materialized copy can only be released after its receiver has moved
    // past every registration following this copy's commit point, i.e. once
    // the local acked position has reached this subscription's local tip.
    // Before that the copy must survive restarts, because the receiver may
    // re-read it or apply retained pages onto it.
    std::vector<std::string> dead_snapshots;
    const uint64_t newest_global = NewestFrameSeqLocked();
    for (const auto& entry : states) {
      const SubscriptionState& st = entry.second;
      const uint64_t local_tip =
          newest_global >= st.snapshot_frame_count
              ? newest_global - st.snapshot_frame_count
              : 0;
      if (st.snapshot_confirmed && st.acked_seq >= local_tip) {
        const std::string path = SnapshotPath(st.name);
        std::error_code exists_ec;
        if (fs::exists(path, exists_ec)) {
          dead_snapshots.push_back(path);
        }
      }
    }
    for (const std::string& path : dead_snapshots) {
      std::error_code ec;
      fs::remove(path, ec);
    }
    return rocksdb::Status::OK();
  }
};

SubscriptionStore::SubscriptionStore() : impl_(new Impl()) {}

SubscriptionStore::~SubscriptionStore() { Close(); }

rocksdb::Status SubscriptionStore::Open(
    const std::string& dir, rocksdb::DB* db,
    rocksdb::ColumnFamilyHandle* device_cf,
    rocksdb::ColumnFamilyHandle* events_cf,
    std::unique_ptr<SubscriptionStore>* out) {
  if (out == nullptr || db == nullptr || device_cf == nullptr ||
      events_cf == nullptr) {
    return rocksdb::Status::InvalidArgument(
        "subscription: Open requires an output and database handles");
  }
  std::error_code ec;
  fs::create_directories(dir, ec);
  if (ec) {
    return rocksdb::Status::IOError(
        "subscription: cannot create store directory",
        dir + ": " + ec.message());
  }

  std::unique_ptr<SubscriptionStore> store(new SubscriptionStore());
  Impl* impl = store->impl_.get();
  impl->dir = dir;
  impl->journal_path = dir + "/journal.log";
  impl->counter_path = dir + "/counter.dat";
  impl->db = db;
  impl->device_cf = device_cf;
  impl->events_cf = events_cf;

  // ---- Recover the journal, stopping at the first torn/corrupt tail. ----
  std::string journal_content;
  if (fs::exists(impl->journal_path, ec)) {
    if (!ReadWholeFile(impl->journal_path, &journal_content)) {
      return rocksdb::Status::IOError(
          "subscription: cannot read journal file", impl->journal_path);
    }
    size_t off = 0;
    while (off < journal_content.size()) {
      size_t body_off = 0;
      size_t body_end = 0;
      if (!ParseEnvelope(journal_content, off, kJournalMagic, &body_off,
                         &body_end)) {
        break;  // truncated/CRC-bad/torn tail: stop here
      }
      Impl::Frame frame;
      if (!impl->DecodeFrameBody(
              journal_content.substr(body_off, body_end - body_off),
              &frame)) {
        break;
      }
      impl->frames.push_back(std::move(frame));
      off = body_end;
    }
    if (off < journal_content.size()) {
      // Drop the incomplete suffix so the half-written registration can
      // neither be delivered nor block future appends.
#if defined(__unix__) || defined(__APPLE__)
      int fd = ::open(impl->journal_path.c_str(), O_WRONLY);
      if (fd >= 0) {
        (void)::ftruncate(fd, static_cast<off_t>(off));
        (void)::fsync(fd);
        ::close(fd);
      }
#endif
    }
  }

  // Validate the gap-free seq order and strictly increasing RocksDB seqs.
  uint64_t expected = 0;
  uint64_t last_rocksdb_seq = 0;
  for (const Impl::Frame& f : impl->frames) {
    if (expected == 0) {
      expected = f.seq;  // GC may have released an older prefix
    } else if (f.seq != expected) {
      return rocksdb::Status::Corruption(
          "subscription: journal seq gap near " + std::to_string(expected));
    }
    if (f.seq != impl->frames.front().seq &&
        f.rocksdb_sequence <= last_rocksdb_seq) {
      return rocksdb::Status::Corruption(
          "subscription: journal RocksDB sequences are not ordered");
    }
    last_rocksdb_seq = f.rocksdb_sequence;
    ++expected;
  }
  const uint64_t max_frame_seq = impl->NewestFrameSeqLocked();

  // ---- Recover the allocation counter (optional file). ----
  // Body is either 8 bytes (next_seq, written by older builds) or 24 bytes
  // (next_seq, anchor global seq, anchor RocksDB seq).
  uint64_t counter_next_seq = 0;
  if (fs::exists(impl->counter_path, ec)) {
    std::string content;
    if (!ReadWholeFile(impl->counter_path, &content)) {
      return rocksdb::Status::IOError(
          "subscription: cannot read counter file", impl->counter_path);
    }
    size_t body_off = 0;
    size_t body_end = 0;
    if (!ParseEnvelope(content, 0, kCounterMagic, &body_off, &body_end) ||
        body_end != content.size() ||
        (body_end - body_off != 8 && body_end - body_off != 24)) {
      return rocksdb::Status::Corruption(
          "subscription: counter file is corrupt", impl->counter_path);
    }
    const size_t body_len = body_end - body_off;
    counter_next_seq = GetU64(content.data() + body_off);
    if (body_len == 24) {
      impl->anchor_global_seq = GetU64(content.data() + body_off + 8);
      impl->anchor_rocksdb_seq = GetU64(content.data() + body_off + 16);
    }
  }
  impl->counter_next_seq = counter_next_seq;
  // The durable counter is authoritative for the allocation frontier: a fully
  // garbage-collected journal leaves no frames but the next sequence must keep
  // counting past every frame ever allocated. Only when no counter exists do
  // we derive the frontier from the retained journal suffix.
  if (counter_next_seq != 0) {
    impl->next_seq = counter_next_seq;
  } else {
    impl->next_seq = max_frame_seq + 1;
  }
  if (impl->anchor_global_seq > max_frame_seq && max_frame_seq != 0) {
    return rocksdb::Status::Corruption(
        "subscription: GC anchor is ahead of the recovered journal");
  }

  // ---- Recover per-subscription state files. ----
  std::unordered_set<std::string> referenced_snapshots;
  for (const auto& entry : fs::directory_iterator(dir, ec)) {
    if (!entry.is_regular_file()) {
      continue;
    }
    const std::string path = entry.path().string();
    if (path.size() < 6 ||
        path.compare(path.size() - 6, 6, ".state") != 0) {
      continue;
    }
    std::string content;
    if (!ReadWholeFile(path, &content)) {
      return rocksdb::Status::IOError(
          "subscription: cannot read state file", path);
    }
    size_t body_off = 0;
    size_t body_end = 0;
    if (!ParseEnvelope(content, 0, kStateMagic, &body_off, &body_end) ||
        body_end != content.size()) {
      return rocksdb::Status::Corruption(
          "subscription: state file is corrupt", path);
    }
    SubscriptionState st;
    rocksdb::Status s = impl->DecodeStateBody(
        content.substr(body_off, body_end - body_off), &st);
    if (!s.ok()) {
      return s;
    }
    if (impl->StatePath(st.name) != path) {
      return rocksdb::Status::Corruption(
          "subscription: state file name does not match its subscription",
          path + ": " + st.name);
    }
    if (impl->states.count(st.name) != 0) {
      return rocksdb::Status::Corruption(
          "subscription: duplicate state for subscription", st.name);
    }
    if (st.snapshot_ready) {
      const std::string snapshot_path = impl->SnapshotPath(st.name);
      std::error_code exists_ec;
      const bool snapshot_exists = fs::exists(snapshot_path, exists_ec);
      // A copy whose receiver has applied every registration up to the
      // current tip has legitimately been garbage collected; its stream can
      // continue purely from the journal. A subscription that may still
      // re-read the copy or apply pages onto it must have its file.
      const uint64_t local_tip =
          max_frame_seq >= st.snapshot_frame_count
              ? max_frame_seq - st.snapshot_frame_count
              : 0;
      const bool copy_released =
          st.snapshot_confirmed && st.acked_seq >= local_tip;
      if (!snapshot_exists && !copy_released) {
        return rocksdb::Status::Corruption(
            "subscription: ready subscription is missing its snapshot copy",
            st.name);
      }
      if (snapshot_exists) {
        uint64_t snap_rocksdb_seq = 0;
        uint64_t snap_frame_count = 0;
        std::unordered_map<std::string, std::string> kv;
        s = impl->DecodeSnapshotFile(snapshot_path, st.name,
                                     &snap_rocksdb_seq, &snap_frame_count,
                                     &kv);
        if (!s.ok()) {
          return s;
        }
        if (snap_rocksdb_seq != st.snapshot_rocksdb_sequence ||
            snap_frame_count != st.snapshot_frame_count) {
          return rocksdb::Status::Corruption(
              "subscription: snapshot header does not match state", st.name);
        }
        referenced_snapshots.insert(snapshot_path);
      }
    }
    impl->states.emplace(st.name, std::move(st));
  }

  // Reconcile against the recovered database: the journal must never be ahead
  // of the RocksDB commit point. A journal frame beyond the database's latest
  // sequence means a confirmed delivery record lost its batch (or vice versa),
  // which is an explicit corruption rather than a silent gap.
  if (!impl->frames.empty()) {
    const uint64_t db_latest = db->GetLatestSequenceNumber();
    if (impl->frames.back().rocksdb_sequence > db_latest) {
      return rocksdb::Status::Corruption(
          "subscription: delivery journal is ahead of the database; "
          "last journal RocksDB sequence=" +
          std::to_string(impl->frames.back().rocksdb_sequence) +
          " database latest=" + std::to_string(db_latest));
    }
  }

  // Remove orphan snapshot/temp files left by a crash while a copy was being
  // materialized (no state file references them).
  for (const auto& entry : fs::directory_iterator(dir, ec)) {
    if (!entry.is_regular_file()) {
      continue;
    }
    const std::string path = entry.path().string();
    const bool is_snapshot =
        path.size() >= 9 &&
        path.compare(path.size() - 9, 9, ".snapshot") == 0;
    const bool is_tmp =
        path.size() >= 4 &&
        path.compare(path.size() - 4, 4, ".tmp") == 0;
    if ((is_snapshot && referenced_snapshots.count(path) == 0) || is_tmp) {
      std::error_code remove_ec;
      fs::remove(path, remove_ec);
    }
  }

  rocksdb::Status s = impl->OpenJournalFdLocked();
  if (!s.ok()) {
    return s;
  }

  *out = std::move(store);
  return rocksdb::Status::OK();
}

void SubscriptionStore::Close() {
  Impl* impl = impl_.get();
  if (impl == nullptr) {
    return;
  }
  std::lock_guard<std::mutex> lock(impl->mu);
  if (impl->closed) {
    return;
  }
  impl->closed = true;
  impl->CloseJournalFdLocked();
  // Durably seal the allocation counter and GC anchor so restart resumes the
  // gap-free sequence without relying solely on the journal suffix.
  std::string counter_body;
  PutU64(&counter_body, impl->next_seq);
  PutU64(&counter_body, impl->anchor_global_seq);
  PutU64(&counter_body, impl->anchor_rocksdb_seq);
  rocksdb::Status s = AtomicWrite(
      impl->counter_path, Envelope(kCounterMagic, counter_body));
  s.PermitUncheckedError();
  FsyncDirectory(impl->dir);
}

uint64_t SubscriptionStore::LogicalBytes() const {
  return DirectoryLogicalBytes(impl_->dir);
}

size_t SubscriptionStore::JournalFrameCount() const {
  std::lock_guard<std::mutex> lock(impl_->mu);
  return impl_->frames.size();
}

rocksdb::Status SubscriptionStore::AppendRegistration(
    const std::string& registration_id, uint64_t rocksdb_sequence,
    const std::string& device_key, const std::string& device_value,
    const std::string& event_key, const std::string& event_value,
    uint64_t* subscription_seq_out) {
  Impl* impl = impl_.get();
  std::lock_guard<std::mutex> lock(impl->mu);
  if (impl->closed) {
    return rocksdb::Status::InvalidArgument(
        "subscription store is closed");
  }
  Impl::Frame frame;
  frame.rocksdb_sequence = rocksdb_sequence;
  frame.registration_id = registration_id;
  frame.device_key = device_key;
  frame.device_value = device_value;
  frame.event_key = event_key;
  frame.event_value = event_value;

  // A frame is only retained while at least one subscription may deliver it.
  // Subscriptions are never deleted, so states is empty only before the first
  // subscription ever exists. Those early registrations are not part of any
  // stream (the first subscription's snapshot already contains them), so they
  // are neither journaled nor allocated a sequence: the journaled frames stay
  // gap-free 1..N from the first subscription, which keeps every
  // subscription's local-sequence -> global-frame mapping exact. A future
  // subscription starts from a fresh full-database snapshot at the current
  // tip. This also keeps the pre-subscription disk cost at zero.
  if (impl->states.empty()) {
    if (subscription_seq_out != nullptr) {
      *subscription_seq_out = 0;
    }
    return rocksdb::Status::OK();
  }

  frame.seq = impl->next_seq;
  rocksdb::Status s = impl->AppendJournalBytesLocked(
      Envelope(kJournalMagic, impl->EncodeFrameBody(frame)));
  if (!s.ok()) {
    return s;
  }
  impl->frames.push_back(std::move(frame));
  if (subscription_seq_out != nullptr) {
    *subscription_seq_out = impl->next_seq;
  }
  ++impl->next_seq;
  // Opportunistic retention on the write path. The watermark stays low while
  // any subscriber is behind, so no frame it still needs is released; once
  // every subscriber has caught up the bounded thresholds keep the journal
  // from growing without a receiver that needs it.
  return impl->GcLocked(false);
}

rocksdb::Status SubscriptionStore::CreateSubscription(
    const std::string& name, SubscriptionState* state_out) {
  Impl* impl = impl_.get();
  if (name.empty()) {
    return rocksdb::Status::InvalidArgument(
        "subscription name must not be empty");
  }
  if (name.find('/') != std::string::npos ||
      name.find('\\') != std::string::npos) {
    return rocksdb::Status::InvalidArgument(
        "subscription name must not contain path separators", name);
  }

  // Same-name creation resumes the original subscription and its progress,
  // including after the registration process restarted. A brand-new name is
  // registered in memory immediately (as a not-yet-ready pending entry) so
  // that retention cannot release a frame the new subscription will need
  // while its copy is being materialized.
  {
    std::lock_guard<std::mutex> lock(impl->mu);
    if (impl->closed) {
      return rocksdb::Status::InvalidArgument(
          "subscription store is closed");
    }
    auto it = impl->states.find(name);
    if (it != impl->states.end()) {
      if (!it->second.snapshot_ready) {
        return rocksdb::Status::TryAgain(
            "subscription copy is still being materialized", name);
      }
      if (state_out != nullptr) {
        *state_out = it->second;
      }
      return rocksdb::Status::OK();
    }
    // Defend against a 64-bit filename hash collision with an existing
    // subscription of a different name.
    const std::string state_path = impl->StatePath(name);
    std::error_code ec;
    if (fs::exists(state_path, ec)) {
      return rocksdb::Status::Corruption(
          "subscription: state filename is already used by another "
          "subscription",
          name);
    }
    // Pending entry: boundary 0 and ack 0 pin every retained frame until the
    // copy completes. It exists only in memory until PersistStateLocked runs,
    // so a crash leaves no state file and recovery simply forgets it.
    SubscriptionState pending;
    pending.name = name;
    pending.snapshot_ready = false;
    pending.snapshot_confirmed = false;
    impl->states.emplace(name, std::move(pending));
  }

  // Pin one RocksDB commit point. Registration keeps flowing concurrently:
  // the snapshot only reads already-committed data, and the journal boundary
  // below is derived from frame RocksDB sequences rather than taken under a
  // write stop.
  const rocksdb::Snapshot* snapshot = impl->db->GetSnapshot();
  if (snapshot == nullptr) {
    return rocksdb::Status::IOError(
        "subscription: cannot pin database snapshot");
  }
  const uint64_t snap_seq = snapshot->GetSequenceNumber();

  std::unordered_map<std::string, std::string> kv;
  rocksdb::ReadOptions ro;
  ro.snapshot = snapshot;
  auto scan_cf = [&](rocksdb::ColumnFamilyHandle* cf) {
    std::unique_ptr<rocksdb::Iterator> it(
        impl->db->NewIterator(ro, cf));
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      kv[it->key().ToString()] = it->value().ToString();
    }
    return it->status();
  };
  rocksdb::Status s = scan_cf(impl->device_cf);
  if (s.ok()) {
    s = scan_cf(impl->events_cf);
  }
  impl->db->ReleaseSnapshot(snapshot);
  if (!s.ok()) {
    std::lock_guard<std::mutex> lock(impl->mu);
    impl->states.erase(name);  // drop the retention pin on failure
    return s;
  }

  uint64_t frame_boundary = 0;
  {
    std::lock_guard<std::mutex> lock(impl->mu);
    if (impl->anchor_rocksdb_seq > snap_seq) {
      impl->states.erase(name);
      return rocksdb::Status::Corruption(
          "subscription: garbage-collection anchor is ahead of the snapshot "
          "commit point",
          name);
    }
    frame_boundary = impl->FrameBoundaryLocked(snap_seq);
  }

  // Materialize the copy atomically (temp file + fsync + rename + directory
  // fsync) before any state file names this subscription, so a crash leaves
  // only an orphan temp/snapshot that recovery removes.
  const std::string snapshot_path = impl->SnapshotPath(name);
  s = AtomicWrite(snapshot_path,
                  Envelope(kSnapshotMagic,
                           impl->EncodeSnapshotBody(
                               name, snap_seq, frame_boundary, kv)));
  if (!s.ok()) {
    std::lock_guard<std::mutex> lock(impl->mu);
    impl->states.erase(name);  // drop the retention pin on failure
    return s;
  }
  FsyncDirectory(impl->dir);

  SubscriptionState st;
  st.name = name;
  st.snapshot_ready = true;
  st.snapshot_confirmed = false;
  st.snapshot_rocksdb_sequence = snap_seq;
  st.snapshot_frame_count = frame_boundary;
  st.acked_seq = 0;

  {
    std::lock_guard<std::mutex> lock(impl->mu);
    // Replace the pending pin with the durable, ready state.
    s = impl->PersistStateLocked(st);
    if (!s.ok()) {
      impl->states.erase(name);
      std::error_code rm_ec;
      fs::remove(snapshot_path, rm_ec);
      return s;
    }
    impl->states[name] = std::move(st);
    if (state_out != nullptr) {
      *state_out = impl->states[name];
    }
  }
  return rocksdb::Status::OK();
}

rocksdb::Status SubscriptionStore::ReadSnapshot(
    const std::string& name,
    std::unique_ptr<SubscriptionSnapshot>* snapshot_out) {
  if (snapshot_out == nullptr) {
    return rocksdb::Status::InvalidArgument(
        "snapshot output is null");
  }
  Impl* impl = impl_.get();
  SubscriptionState st;
  {
    std::lock_guard<std::mutex> lock(impl->mu);
    auto it = impl->states.find(name);
    if (it == impl->states.end()) {
      return rocksdb::Status::NotFound(
          "unknown subscription", name);
    }
    st = it->second;
  }
  if (!st.snapshot_ready) {
    return rocksdb::Status::NotFound(
        "subscription copy has not finished materializing", name);
  }
  uint64_t rocksdb_sequence = 0;
  uint64_t frame_count = 0;
  std::unordered_map<std::string, std::string> kv;
  rocksdb::Status s = impl->DecodeSnapshotFile(
      impl->SnapshotPath(name), name, &rocksdb_sequence, &frame_count, &kv);
  if (!s.ok()) {
    return s;
  }
  *snapshot_out = std::make_unique<SubscriptionSnapshot>(
      name, rocksdb_sequence, frame_count, std::move(kv));
  return rocksdb::Status::OK();
}

rocksdb::Status SubscriptionStore::ConfirmSnapshot(
    const std::string& name) {
  Impl* impl = impl_.get();
  std::lock_guard<std::mutex> lock(impl->mu);
  auto it = impl->states.find(name);
  if (it == impl->states.end()) {
    return rocksdb::Status::NotFound(
        "unknown subscription", name);
  }
  if (!it->second.snapshot_ready) {
    return rocksdb::Status::NotFound(
        "subscription copy has not finished materializing", name);
  }
  if (it->second.snapshot_confirmed) {
    return rocksdb::Status::OK();  // idempotent
  }
  it->second.snapshot_confirmed = true;
  return impl->PersistStateLocked(it->second);
}

rocksdb::Status SubscriptionStore::ReadPage(
    const std::string& name, uint64_t from_seq, size_t max_entries,
    SubscriptionPage* page_out) {
  if (page_out == nullptr) {
    return rocksdb::Status::InvalidArgument("page output is null");
  }
  if (from_seq == 0) {
    return rocksdb::Status::InvalidArgument(
        "from_seq must be a positive subscription sequence");
  }
  if (max_entries == 0) {
    max_entries = kDefaultPageEntries;
  }
  max_entries = std::min(max_entries, kMaxPageEntries);

  Impl* impl = impl_.get();
  std::lock_guard<std::mutex> lock(impl->mu);
  auto it = impl->states.find(name);
  if (it == impl->states.end()) {
    return rocksdb::Status::NotFound(
        "unknown subscription", name);
  }
  const SubscriptionState& st = it->second;
  if (!st.snapshot_confirmed) {
    return rocksdb::Status::InvalidArgument(
        "initial copy must be confirmed before pages are collected", name);
  }
  // Subscription sequences are local and 1-based: local sequence n maps to
  // global journal frame (snapshot_frame_count + n).
  const uint64_t from_global = st.snapshot_frame_count + from_seq;
  if (from_seq <= st.acked_seq) {
    return rocksdb::Status::InvalidArgument(
        "page position " + std::to_string(from_seq) +
            " has already been acknowledged (" +
            std::to_string(st.acked_seq) + "); re-read from the next "
            "unacknowledged sequence",
        name);
  }
  const uint64_t oldest_retained =
      impl->frames.empty() ? 0 : impl->frames.front().seq;
  const uint64_t current_max_global = impl->NewestFrameSeqLocked();
  const uint64_t current_max_local =
      current_max_global >= st.snapshot_frame_count
          ? current_max_global - st.snapshot_frame_count
          : 0;

  page_out->subscription_name = name;
  page_out->entries.clear();
  page_out->last_seq = from_seq - 1;
  page_out->current_max_seq = current_max_local;
  // Retention only ever releases frames incorporated by every subscription
  // (see GlobalWatermarkLocked), so a requested frame below the retained
  // suffix is, by construction, part of this subscription's acknowledged
  // prefix: there is simply nothing new at that position. Likewise, polling a
  // sequence past the current tip (a follower waiting for new registrations)
  // yields an empty at-tip page rather than an error.
  const bool frame_released =
      impl->frames.empty() || from_global < oldest_retained;
  if (frame_released) {
    page_out->at_tip = true;
    return rocksdb::Status::OK();
  }
  for (const Impl::Frame& f : impl->frames) {
    if (f.seq < from_global) {
      continue;
    }
    if (page_out->entries.size() >= max_entries) {
      break;
    }
    SubscriptionPageEntry entry;
    entry.seq = f.seq - st.snapshot_frame_count;
    entry.rocksdb_sequence = f.rocksdb_sequence;
    entry.registration_id = f.registration_id;
    entry.device_value = f.device_value;
    entry.event_value = f.event_value;
    entry.device_key = f.device_key;
    entry.event_key = f.event_key;
    page_out->entries.push_back(std::move(entry));
    page_out->last_seq = entry.seq;
  }
  // At the tip when the page is empty (polling at/beyond the tip) or its last
  // delivered entry is the current newest local sequence.
  page_out->at_tip =
      page_out->entries.empty() ||
      page_out->last_seq == current_max_local;
  return rocksdb::Status::OK();
}

rocksdb::Status SubscriptionStore::Ack(const std::string& name,
                                       uint64_t seq) {
  if (seq == 0) {
    return rocksdb::Status::InvalidArgument(
        "acknowledged sequence must be positive");
  }
  Impl* impl = impl_.get();
  std::lock_guard<std::mutex> lock(impl->mu);
  auto it = impl->states.find(name);
  if (it == impl->states.end()) {
    return rocksdb::Status::NotFound(
        "unknown subscription", name);
  }
  SubscriptionState& st = it->second;
  if (!st.snapshot_ready) {
    return rocksdb::Status::NotFound(
        "subscription copy has not finished materializing", name);
  }
  const uint64_t current_max_global = impl->NewestFrameSeqLocked();
  const uint64_t current_max_local =
      current_max_global >= st.snapshot_frame_count
          ? current_max_global - st.snapshot_frame_count
          : 0;
  if (seq > current_max_local) {
    return rocksdb::Status::InvalidArgument(
        "cannot acknowledge sequence " + std::to_string(seq) +
            " beyond the newest delivered sequence " +
            std::to_string(current_max_local),
        name);
  }
  if (seq <= st.acked_seq) {
    return rocksdb::Status::OK();  // idempotent re-acknowledgment
  }
  // The journal is gap-free up to current_max_global, so every local
  // sequence in (acked_seq, seq] exists and this is a contiguous prefix
  // extension of this subscription's stream.
  st.acked_seq = seq;
  rocksdb::Status s = impl->PersistStateLocked(st);
  if (!s.ok()) {
    return s;
  }
  return impl->GcLocked(false);
}

rocksdb::Status SubscriptionStore::GetState(
    const std::string& name, SubscriptionState* state_out) const {
  if (state_out == nullptr) {
    return rocksdb::Status::InvalidArgument("state output is null");
  }
  std::lock_guard<std::mutex> lock(impl_->mu);
  auto it = impl_->states.find(name);
  if (it == impl_->states.end()) {
    return rocksdb::Status::NotFound(
        "unknown subscription", name);
  }
  *state_out = it->second;
  return rocksdb::Status::OK();
}

std::vector<SubscriptionState> SubscriptionStore::ListSubscriptions() const {
  std::lock_guard<std::mutex> lock(impl_->mu);
  std::vector<SubscriptionState> result;
  result.reserve(impl_->states.size());
  for (const auto& entry : impl_->states) {
    result.push_back(entry.second);
  }
  std::sort(result.begin(), result.end(),
            [](const SubscriptionState& a, const SubscriptionState& b) {
              return a.name < b.name;
            });
  return result;
}

rocksdb::Status SubscriptionStore::Compact() {
  std::lock_guard<std::mutex> lock(impl_->mu);
  if (impl_->closed) {
    return rocksdb::Status::InvalidArgument(
        "subscription store is closed");
  }
  return impl_->GcLocked(true);
}

}  // namespace device_registration
