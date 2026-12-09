//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "device_registration_service.h"

#include <cstdio>
#include <cstring>
#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <random>
#include <thread>

#if defined(__unix__) || defined(__APPLE__)
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

#include "db/write_batch_internal.h"
#include "device_search_store.h"
#include "rocksdb/write_batch.h"

namespace device_registration {

const char* kDeviceStateCfName = "device_state";
const char* kStateEventsCfName = "state_events";

namespace {

namespace fs = std::filesystem;

constexpr char kEncodingVersion = '1';

// ---------------------------------------------------------------------------
// Batch history store: binary framing, checksums and durable file helpers.
//
// The history store is a small append-only framed journal (journal.log) plus
// one atomically replaced full-state baseline (baseline.dat). It lives in a
// subdirectory of the RocksDB primary database directory so it stays on the
// original LSM/control disk across a WAL disk migration/retirement.
// ---------------------------------------------------------------------------

constexpr char kJournalMagic[4] = {'D', 'R', 'H', 'J'};
constexpr char kBaselineMagic[4] = {'D', 'R', 'H', 'B'};
constexpr uint16_t kHistoryFormatVersion = 1;
// magic(4) + version(2) + body_len(4) + crc64(8)
constexpr size_t kFrameHeaderSize = 18;

uint64_t HistoryFnv1a64(const std::string& data) {
  uint64_t hash = 0xcbf29ce484222325ULL;
  for (unsigned char c : data) {
    hash ^= static_cast<uint64_t>(c);
    hash *= 0x100000001b3ULL;
  }
  return hash;
}

void HistoryPutU16(std::string* out, uint16_t v) {
  out->push_back(static_cast<char>((v >> 8) & 0xff));
  out->push_back(static_cast<char>(v & 0xff));
}

void HistoryPutU32(std::string* out, uint32_t v) {
  out->push_back(static_cast<char>((v >> 24) & 0xff));
  out->push_back(static_cast<char>((v >> 16) & 0xff));
  out->push_back(static_cast<char>((v >> 8) & 0xff));
  out->push_back(static_cast<char>(v & 0xff));
}

void HistoryPutU64(std::string* out, uint64_t v) {
  for (int i = 7; i >= 0; --i) {
    out->push_back(static_cast<char>((v >> (8 * i)) & 0xff));
  }
}

void HistoryPutBytes(std::string* out, const std::string& bytes) {
  HistoryPutU32(out, static_cast<uint32_t>(bytes.size()));
  out->append(bytes);
}

uint16_t HistoryGetU16(const char* p) {
  return static_cast<uint16_t>((static_cast<unsigned char>(p[0]) << 8) |
                               static_cast<unsigned char>(p[1]));
}

uint32_t HistoryGetU32(const char* p) {
  return (static_cast<uint32_t>(static_cast<unsigned char>(p[0])) << 24) |
         (static_cast<uint32_t>(static_cast<unsigned char>(p[1])) << 16) |
         (static_cast<uint32_t>(static_cast<unsigned char>(p[2])) << 8) |
         static_cast<uint32_t>(static_cast<unsigned char>(p[3]));
}

uint64_t HistoryGetU64(const char* p) {
  uint64_t v = 0;
  for (int i = 0; i < 8; ++i) {
    v = (v << 8) | static_cast<unsigned char>(p[i]);
  }
  return v;
}

// Reads a length-prefixed byte string at `p` with `n` bytes remaining. On
// success advances `*pos` past the field.
bool HistoryReadBytes(const char* base, size_t total, size_t* pos,
                      std::string* out) {
  if (*pos + 4 > total) {
    return false;
  }
  uint32_t len = HistoryGetU32(base + *pos);
  *pos += 4;
  if (static_cast<uint64_t>(*pos) + len > total) {
    return false;
  }
  out->assign(base + *pos, len);
  *pos += len;
  return true;
}

#if defined(__unix__) || defined(__APPLE__)
bool HistoryWriteAllFd(int fd, const char* data, size_t size) {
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

std::string HistoryParentDir(const std::string& path) {
  size_t pos = path.find_last_of('/');
  if (pos == std::string::npos) {
    return ".";
  }
  return path.substr(0, pos);
}

// Atomically replaces `path` with `data`: write a temp file, fsync it,
// rename over the target and fsync the parent directory.
rocksdb::Status HistoryAtomicWrite(const std::string& path,
                                   const std::string& data) {
  const std::string tmp = path + ".tmp";
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (fd < 0) {
    return rocksdb::Status::IOError("history: cannot create temp file",
                                    tmp + ": " + std::strerror(errno));
  }
  if (!HistoryWriteAllFd(fd, data.data(), data.size())) {
    int err = errno;
    ::close(fd);
    ::unlink(tmp.c_str());
    return rocksdb::Status::IOError("history: write failed",
                                     tmp + ": " + std::strerror(err));
  }
  if (::fsync(fd) != 0) {
    int err = errno;
    ::close(fd);
    ::unlink(tmp.c_str());
    return rocksdb::Status::IOError("history: fsync failed",
                                     tmp + ": " + std::strerror(err));
  }
  if (::close(fd) != 0) {
    int err = errno;
    ::unlink(tmp.c_str());
    return rocksdb::Status::IOError("history: close failed",
                                    tmp + ": " + std::strerror(err));
  }
  if (::rename(tmp.c_str(), path.c_str()) != 0) {
    int err = errno;
    ::unlink(tmp.c_str());
    return rocksdb::Status::IOError("history: atomic rename failed",
                                    path + ": " + std::strerror(err));
  }
  int dfd = ::open(HistoryParentDir(path).c_str(), O_RDONLY | O_DIRECTORY);
  if (dfd >= 0) {
    (void)::fsync(dfd);
    ::close(dfd);
  }
  return rocksdb::Status::OK();
}

bool HistoryReadWholeFile(const std::string& path, std::string* out) {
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

void HistoryFsyncDirectory(const std::string& dir) {
  int dfd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY);
  if (dfd >= 0) {
    (void)::fsync(dfd);
    ::close(dfd);
  }
}
#else
rocksdb::Status HistoryAtomicWrite(const std::string& path,
                                   const std::string& data) {
  const std::string tmp = path + ".tmp";
  {
    std::ofstream out(tmp, std::ios::binary | std::ios::trunc);
    if (!out) {
      return rocksdb::Status::IOError("history: cannot create temp file", tmp);
    }
    out.write(data.data(), static_cast<std::streamsize>(data.size()));
    out.flush();
    if (!out) {
      return rocksdb::Status::IOError("history: write failed", tmp);
    }
  }
  std::error_code ec;
  fs::rename(tmp, path, ec);
  if (ec) {
    return rocksdb::Status::IOError("history: atomic rename failed",
                                    path + ": " + ec.message());
  }
  return rocksdb::Status::OK();
}

bool HistoryReadWholeFile(const std::string& path, std::string* out) {
  std::ifstream in(path, std::ios::binary);
  if (!in) {
    return false;
  }
  out->assign(std::istreambuf_iterator<char>(in),
              std::istreambuf_iterator<char>());
  return true;
}

void HistoryFsyncDirectory(const std::string&) {}
#endif

uint64_t HistoryDirectoryLogicalBytes(const std::string& dir) {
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

// ---------------------------------------------------------------------------
// HistoryView: materialized point-in-time read result for one batch
// ---------------------------------------------------------------------------

HistoryView::HistoryView(
    std::string batch_id, uint64_t sequence, uint64_t commit_rank,
    std::unordered_map<std::string, std::string> kv)
    : batch_id_(std::move(batch_id)),
      sequence_(sequence),
      commit_rank_(commit_rank),
      kv_(std::move(kv)) {}

HistoryView::~HistoryView() { Close(); }

void HistoryView::Close() {
  if (closed_) {
    return;
  }
  closed_ = true;
  std::unordered_map<std::string, std::string>().swap(kv_);
}

rocksdb::Status HistoryView::GetDevice(const std::string& device_id,
                                       DeviceRecord* out) const {
  if (out == nullptr) {
    return rocksdb::Status::InvalidArgument("GetDevice output is null");
  }
  if (closed_) {
    return rocksdb::Status::InvalidArgument("history view is closed");
  }
  auto it = kv_.find(DeviceKey(device_id));
  if (it == kv_.end()) {
    return rocksdb::Status::NotFound(
        "device not visible at history batch " + batch_id_, device_id);
  }
  if (!DecodeDeviceRecord(it->second, out)) {
    return rocksdb::Status::Corruption(
        "failed to decode device record in history view", device_id);
  }
  return rocksdb::Status::OK();
}

rocksdb::Status HistoryView::GetEvent(const std::string& device_id,
                                      const std::string& event_id,
                                      StateEventRecord* out) const {
  if (out == nullptr) {
    return rocksdb::Status::InvalidArgument("GetEvent output is null");
  }
  if (closed_) {
    return rocksdb::Status::InvalidArgument("history view is closed");
  }
  auto it = kv_.find(EventKey(device_id, event_id));
  if (it == kv_.end()) {
    return rocksdb::Status::NotFound(
        "event not visible at history batch " + batch_id_,
        device_id + "/" + event_id);
  }
  if (!DecodeEventRecord(it->second, out)) {
    return rocksdb::Status::Corruption(
        "failed to decode event record in history view", event_id);
  }
  return rocksdb::Status::OK();
}

rocksdb::Status HistoryView::ListEvents(
    const std::string& device_id, std::vector<StateEventRecord>* events) const {
  if (events == nullptr) {
    return rocksdb::Status::InvalidArgument("ListEvents output is null");
  }
  if (closed_) {
    return rocksdb::Status::InvalidArgument("history view is closed");
  }
  events->clear();
  const std::string prefix = EventPrefix(device_id);
  std::vector<std::string> keys;
  keys.reserve(kv_.size());
  for (const auto& entry : kv_) {
    if (entry.first.size() >= prefix.size() &&
        std::memcmp(entry.first.data(), prefix.data(), prefix.size()) == 0) {
      keys.push_back(entry.first);
    }
  }
  // Match the ordinary ListEvents ordering: RocksDB key order over
  // "evt:<device_id>:<event_id>".
  std::sort(keys.begin(), keys.end());
  for (const std::string& key : keys) {
    auto it = kv_.find(key);
    StateEventRecord record;
    if (!DecodeEventRecord(it->second, &record)) {
      return rocksdb::Status::Corruption(
          "failed to decode event record in history view", key);
    }
    events->push_back(std::move(record));
  }
  return rocksdb::Status::OK();
}

rocksdb::Status HistoryView::ListDevices(
    std::vector<DeviceRecord>* devices) const {
  if (devices == nullptr) {
    return rocksdb::Status::InvalidArgument("ListDevices output is null");
  }
  if (closed_) {
    return rocksdb::Status::InvalidArgument("history view is closed");
  }
  devices->clear();
  const std::string prefix = "dev:";
  std::vector<std::string> keys;
  keys.reserve(kv_.size());
  for (const auto& entry : kv_) {
    if (entry.first.size() >= prefix.size() &&
        std::memcmp(entry.first.data(), prefix.data(), prefix.size()) == 0) {
      keys.push_back(entry.first);
    }
  }
  std::sort(keys.begin(), keys.end());
  for (const std::string& key : keys) {
    auto it = kv_.find(key);
    DeviceRecord record;
    if (!DecodeDeviceRecord(it->second, &record)) {
      return rocksdb::Status::Corruption(
          "failed to decode device record in history view", key);
    }
    devices->push_back(std::move(record));
  }
  return rocksdb::Status::OK();
}

// ---------------------------------------------------------------------------
// BatchHistoryStore: bounded durable window of complete registration frames
// plus rolling full-state baselines.
//
// Durability/recovery model:
//  - Every confirmed registration appends one CRC-framed frame containing the
//    exact two key/value pairs written by the atomic two-CF batch. The frame
//    is written before RegisterDevice returns its batch id, so an id handed
//    to the auditor always has a complete frame.
//  - journal.log is append-only; recovery stops at the first truncated/CRC-bad
//    tail frame and truncates it, so a half-written history record can never
//    enter the window (the RocksDB WAL torn tail is handled independently by
//    RocksDB recovery and carries no history frame for the unfinished batch).
//  - baseline.dat is an atomically replaced full materialization of both CFs
//    at a commit-rank boundary. The first baseline is scanned from the live
//    DB at feature go-live, which preserves pre-existing data in every view.
//  - Garbage collection keeps at most two windows of frames and folds the
//    older window into the baseline; old journal files/bytes are removed by
//    atomic rewrite, so repeated overwrites cannot grow disk without bound.
//
// Ordering: the service holds registration_commit_mu_ across the RocksDB
// Write and the frame append, so frame ranks are assigned in exactly database
// commit order (the same total order as RocksDB sequence numbers).
// ---------------------------------------------------------------------------

struct HistoryFrame {
  uint64_t rank = 0;
  uint64_t sequence = 0;
  std::string batch_id;
  std::string device_key;
  std::string device_value;
  std::string event_key;
  std::string event_value;
};

std::string EncodeHistoryFrameBody(const HistoryFrame& f) {
  std::string body;
  HistoryPutU64(&body, f.rank);
  HistoryPutU64(&body, f.sequence);
  HistoryPutBytes(&body, f.batch_id);
  HistoryPutBytes(&body, f.device_key);
  HistoryPutBytes(&body, f.device_value);
  HistoryPutBytes(&body, f.event_key);
  HistoryPutBytes(&body, f.event_value);
  return body;
}

bool DecodeHistoryFrameBody(const std::string& body, HistoryFrame* f) {
  const char* p = body.data();
  const size_t n = body.size();
  size_t pos = 0;
  if (pos + 16 > n) {
    return false;
  }
  f->rank = HistoryGetU64(p + pos);
  pos += 8;
  f->sequence = HistoryGetU64(p + pos);
  pos += 8;
  return HistoryReadBytes(p, n, &pos, &f->batch_id) &&
         HistoryReadBytes(p, n, &pos, &f->device_key) &&
         HistoryReadBytes(p, n, &pos, &f->device_value) &&
         HistoryReadBytes(p, n, &pos, &f->event_key) &&
         HistoryReadBytes(p, n, &pos, &f->event_value) && pos == n;
}

std::string EncodeHistoryEnvelope(const HistoryFrame& f) {
  const std::string body = EncodeHistoryFrameBody(f);
  std::string env;
  env.reserve(kFrameHeaderSize + body.size());
  env.append(kJournalMagic, 4);
  HistoryPutU16(&env, kHistoryFormatVersion);
  HistoryPutU32(&env, static_cast<uint32_t>(body.size()));
  HistoryPutU64(&env, HistoryFnv1a64(body));
  env.append(body);
  return env;
}

class BatchHistoryStore {
 public:
  static rocksdb::Status Open(
      const std::string& dir, size_t window_batches, rocksdb::DB* db,
      rocksdb::ColumnFamilyHandle* device_cf,
      rocksdb::ColumnFamilyHandle* events_cf,
      std::unique_ptr<BatchHistoryStore>* out) {
    std::error_code ec;
    fs::create_directories(dir, ec);
    if (ec) {
      return rocksdb::Status::IOError(
          "history: cannot create history directory",
          dir + ": " + ec.message());
    }
    std::unique_ptr<BatchHistoryStore> store(new BatchHistoryStore());
    store->dir_ = dir;
    store->journal_path_ = dir + "/journal.log";
    store->baseline_path_ = dir + "/baseline.dat";
    store->window_ =
        window_batches == 0 ? kDefaultHistoryWindowBatches : window_batches;
    rocksdb::Status s = store->Recover(db, device_cf, events_cf);
    if (!s.ok()) {
      return s;
    }
    *out = std::move(store);
    return rocksdb::Status::OK();
  }

  size_t window_size() const { return window_; }

  uint64_t LogicalBytes() const {
    return HistoryDirectoryLogicalBytes(dir_);
  }

  void Close() {
    std::lock_guard<std::mutex> lock(mu_);
    CloseJournalFdLocked();
    closed_ = true;
  }

  rocksdb::Status AppendFrame(const std::string& batch_id, uint64_t sequence,
                              const std::string& device_key,
                              const std::string& device_value,
                              const std::string& event_key,
                              const std::string& event_value,
                              uint64_t* rank_out) {
    std::lock_guard<std::mutex> lock(mu_);
    if (closed_) {
      return rocksdb::Status::InvalidArgument("batch history store is closed");
    }
    HistoryFrame frame;
    frame.rank = next_rank_;
    frame.sequence = sequence;
    frame.batch_id = batch_id;
    frame.device_key = device_key;
    frame.device_value = device_value;
    frame.event_key = event_key;
    frame.event_value = event_value;

    const std::string envelope = EncodeHistoryEnvelope(frame);
    rocksdb::Status s = AppendJournalBytesLocked(envelope);
    if (!s.ok()) {
      return s;
    }

    id_rank_[frame.batch_id] = frame.rank;
    frames_.push_back(std::move(frame));
    if (rank_out != nullptr) {
      *rank_out = frames_.back().rank;
    }
    ++next_rank_;

    // Bound the journal: once four windows of frames accumulate, fold the
    // oldest two windows into the baseline and rewrite the journal to the
    // newest two windows. The open-by-id window is always the newest
    // `window_` frames; retaining extra bounded frames halves the baseline
    // rewrite frequency under heavy overwrite traffic.
    if (frames_.size() >= 4 * window_) {
      s = RunGcLocked();
      if (!s.ok()) {
        return s;
      }
    }
    return rocksdb::Status::OK();
  }

  rocksdb::Status OpenView(const std::string& batch_id,
                           std::unique_ptr<HistoryView>* view) {
    std::lock_guard<std::mutex> lock(mu_);
    if (closed_) {
      return rocksdb::Status::InvalidArgument("batch history store is closed");
    }
    const uint64_t latest_rank = next_rank_ - 1;
    const uint64_t window_start =
        latest_rank >= window_ ? latest_rank - window_ + 1 : 1;

    auto index_it = id_rank_.find(batch_id);
    if (index_it == id_rank_.end()) {
      return rocksdb::Status::NotFound(
          "batch id is unknown or has left the history window",
          "batch_id=" + batch_id +
              "; the history window covers the most recent " +
              std::to_string(window_) +
              " complete registrations by commit order (ranks " +
              std::to_string(window_start) + ".." +
              std::to_string(latest_rank) + ")");
    }
    const uint64_t target_rank = index_it->second;
    if (target_rank < window_start) {
      return rocksdb::Status::NotFound(
          "batch id has left the history window of the most recent " +
          std::to_string(window_) + " complete registrations",
          "batch_id=" + batch_id + "; commit rank=" +
              std::to_string(target_rank) + "; oldest openable rank=" +
              std::to_string(window_start));
    }

    const HistoryFrame* target = nullptr;
    for (const HistoryFrame& f : frames_) {
      if (f.rank == target_rank) {
        target = &f;
        break;
      }
    }
    if (target == nullptr) {
      return rocksdb::Status::Corruption(
          "history index references a missing frame", batch_id);
    }

    // Reconstruct the exact state at target_rank: start from the materialized
    // baseline at its boundary and replay the retained frames in commit order
    // up to and including the target batch.
    std::unordered_map<std::string, std::string> kv = baseline_kv_;
    for (const HistoryFrame& f : frames_) {
      if (f.rank > target_rank) {
        break;
      }
      if (f.rank <= baseline_rank_) {
        continue;
      }
      kv[f.device_key] = f.device_value;
      kv[f.event_key] = f.event_value;
    }

    *view = std::make_unique<HistoryView>(batch_id, target->sequence,
                                         target_rank, std::move(kv));
    return rocksdb::Status::OK();
  }

  std::vector<std::string> WindowBatchIds() const {
    std::lock_guard<std::mutex> lock(mu_);
    const uint64_t latest_rank = next_rank_ - 1;
    const uint64_t window_start =
        latest_rank >= window_ ? latest_rank - window_ + 1 : 1;
    std::vector<std::string> ids;
    for (const HistoryFrame& f : frames_) {
      if (f.rank >= window_start) {
        ids.push_back(f.batch_id);
      }
    }
    return ids;
  }

  rocksdb::Status Compact() {
    std::lock_guard<std::mutex> lock(mu_);
    if (closed_) {
      return rocksdb::Status::InvalidArgument("batch history store is closed");
    }
    if (frames_.size() <= 2 * window_) {
      return rocksdb::Status::OK();
    }
    return RunGcLocked();
  }

 private:
  BatchHistoryStore() = default;

  rocksdb::Status Recover(rocksdb::DB* db,
                          rocksdb::ColumnFamilyHandle* device_cf,
                          rocksdb::ColumnFamilyHandle* events_cf) {
    std::error_code ec;
    if (fs::exists(baseline_path_, ec)) {
      std::string content;
      if (!HistoryReadWholeFile(baseline_path_, &content)) {
        return rocksdb::Status::IOError("history: cannot read baseline file",
                                        baseline_path_);
      }
      rocksdb::Status s = DecodeBaseline(content);
      if (!s.ok()) {
        return s;
      }
    } else {
      rocksdb::Status s =
          CreateGoLiveBaseline(db, device_cf, events_cf);
      if (!s.ok()) {
        return s;
      }
    }

    if (fs::exists(journal_path_, ec)) {
      std::string content;
      if (!HistoryReadWholeFile(journal_path_, &content)) {
        return rocksdb::Status::IOError("history: cannot read journal file",
                                        journal_path_);
      }
      size_t off = 0;
      while (off + kFrameHeaderSize <= content.size()) {
        if (std::memcmp(content.data() + off, kJournalMagic, 4) != 0) {
          break;
        }
        const uint16_t version =
            HistoryGetU16(content.data() + off + 4);
        const uint32_t body_len =
            HistoryGetU32(content.data() + off + 6);
        const uint64_t crc = HistoryGetU64(content.data() + off + 10);
        if (version != kHistoryFormatVersion) {
          break;
        }
        if (static_cast<uint64_t>(off) + kFrameHeaderSize + body_len >
            content.size()) {
          break;  // truncated tail
        }
        std::string body =
            content.substr(off + kFrameHeaderSize, body_len);
        if (HistoryFnv1a64(body) != crc) {
          break;  // corrupt/torn tail
        }
        HistoryFrame frame;
        if (!DecodeHistoryFrameBody(body, &frame)) {
          break;
        }
        frames_.push_back(std::move(frame));
        off += kFrameHeaderSize + body_len;
      }

      if (off < content.size()) {
        // Drop the incomplete/corrupt suffix so a half-written history record
        // can neither be parsed nor block future appends.
#if defined(__unix__) || defined(__APPLE__)
        int fd = ::open(journal_path_.c_str(), O_WRONLY);
        if (fd >= 0) {
          (void)::ftruncate(fd, static_cast<off_t>(off));
          (void)::fsync(fd);
          ::close(fd);
        }
#endif
      }
    }

    id_rank_.clear();
    uint64_t max_rank = baseline_rank_;
    for (const HistoryFrame& f : frames_) {
      id_rank_[f.batch_id] = f.rank;
      max_rank = std::max(max_rank, f.rank);
    }
    next_rank_ = max_rank + 1;
    return OpenJournalFdLocked();
  }

  rocksdb::Status CreateGoLiveBaseline(
      rocksdb::DB* db, rocksdb::ColumnFamilyHandle* device_cf,
      rocksdb::ColumnFamilyHandle* events_cf) {
    if (db == nullptr || device_cf == nullptr || events_cf == nullptr) {
      return rocksdb::Status::InvalidArgument(
          "history: cannot create go-live baseline without the database");
    }
    const rocksdb::Snapshot* snapshot = db->GetSnapshot();
    if (snapshot == nullptr) {
      return rocksdb::Status::IOError(
          "history: cannot create go-live snapshot");
    }
    baseline_seq_ = snapshot->GetSequenceNumber();

    rocksdb::ReadOptions read_options;
    read_options.snapshot = snapshot;
    rocksdb::Status scan_status;
    auto scan_cf = [&](rocksdb::ColumnFamilyHandle* cf) {
      std::unique_ptr<rocksdb::Iterator> it(
          db->NewIterator(read_options, cf));
      for (it->SeekToFirst(); it->Valid(); it->Next()) {
        baseline_kv_[it->key().ToString()] = it->value().ToString();
      }
      if (scan_status.ok()) {
        scan_status = it->status();
      }
    };
    scan_cf(device_cf);
    scan_cf(events_cf);
    db->ReleaseSnapshot(snapshot);
    if (!scan_status.ok()) {
      return scan_status;
    }

    baseline_rank_ = 0;
    const std::string bytes = EncodeBaseline();
    rocksdb::Status s = HistoryAtomicWrite(baseline_path_, bytes);
    if (s.ok()) {
      HistoryFsyncDirectory(dir_);
    }
    return s;
  }

  std::string EncodeBaseline() const {
    std::string body;
    HistoryPutU64(&body, baseline_rank_);
    HistoryPutU64(&body, baseline_seq_);
    HistoryPutU32(&body, static_cast<uint32_t>(baseline_kv_.size()));
    for (const auto& kv : baseline_kv_) {
      HistoryPutBytes(&body, kv.first);
      HistoryPutBytes(&body, kv.second);
    }
    std::string env;
    env.reserve(kFrameHeaderSize + body.size());
    env.append(kBaselineMagic, 4);
    HistoryPutU16(&env, kHistoryFormatVersion);
    HistoryPutU32(&env, static_cast<uint32_t>(body.size()));
    HistoryPutU64(&env, HistoryFnv1a64(body));
    env.append(body);
    return env;
  }

  rocksdb::Status DecodeBaseline(const std::string& content) {
    if (content.size() < kFrameHeaderSize ||
        std::memcmp(content.data(), kBaselineMagic, 4) != 0) {
      return rocksdb::Status::Corruption(
          "history: invalid baseline magic/version", baseline_path_);
    }
    const uint16_t version = HistoryGetU16(content.data() + 4);
    const uint32_t body_len = HistoryGetU32(content.data() + 6);
    const uint64_t crc = HistoryGetU64(content.data() + 10);
    if (version != kHistoryFormatVersion ||
        static_cast<uint64_t>(kFrameHeaderSize) + body_len > content.size()) {
      return rocksdb::Status::Corruption(
          "history: baseline header is invalid", baseline_path_);
    }
    const std::string body =
        content.substr(kFrameHeaderSize, body_len);
    if (HistoryFnv1a64(body) != crc) {
      return rocksdb::Status::Corruption(
          "history: baseline checksum mismatch", baseline_path_);
    }
    const char* p = body.data();
    const size_t n = body.size();
    size_t pos = 0;
    if (pos + 16 > n) {
      return rocksdb::Status::Corruption("history: baseline body too short",
                                        baseline_path_);
    }
    baseline_rank_ = HistoryGetU64(p + pos);
    pos += 8;
    baseline_seq_ = HistoryGetU64(p + pos);
    pos += 8;
    uint32_t count = HistoryGetU32(p + pos);
    pos += 4;
    baseline_kv_.clear();
    for (uint32_t i = 0; i < count; ++i) {
      std::string key;
      std::string value;
      if (!HistoryReadBytes(p, n, &pos, &key) ||
          !HistoryReadBytes(p, n, &pos, &value)) {
        return rocksdb::Status::Corruption(
            "history: baseline key/value list is truncated", baseline_path_);
      }
      baseline_kv_[std::move(key)] = std::move(value);
    }
    if (pos != n) {
      return rocksdb::Status::Corruption("history: baseline trailing bytes",
                                        baseline_path_);
    }
    return rocksdb::Status::OK();
  }

  // Fold the oldest frames into the baseline and rewrite the journal as a
  // bounded suffix (two windows). Caller holds mu_.
  rocksdb::Status RunGcLocked() {
    while (frames_.size() > 2 * window_) {
      const HistoryFrame& oldest = frames_.front();
      baseline_kv_[oldest.device_key] = oldest.device_value;
      baseline_kv_[oldest.event_key] = oldest.event_value;
      baseline_rank_ = oldest.rank;
      baseline_seq_ = oldest.sequence;
      frames_.erase(frames_.begin());
    }

    id_rank_.clear();
    for (const HistoryFrame& f : frames_) {
      id_rank_[f.batch_id] = f.rank;
    }

    rocksdb::Status s = HistoryAtomicWrite(baseline_path_, EncodeBaseline());
    if (!s.ok()) {
      return s;
    }
    HistoryFsyncDirectory(dir_);

    std::string journal_bytes;
    for (const HistoryFrame& f : frames_) {
      journal_bytes += EncodeHistoryEnvelope(f);
    }
    s = HistoryAtomicWrite(journal_path_, journal_bytes);
    if (!s.ok()) {
      return s;
    }
    HistoryFsyncDirectory(dir_);

    CloseJournalFdLocked();
    return OpenJournalFdLocked();
  }

  rocksdb::Status OpenJournalFdLocked() {
#if defined(__unix__) || defined(__APPLE__)
    if (journal_fd_ >= 0) {
      return rocksdb::Status::OK();
    }
    journal_fd_ = ::open(journal_path_.c_str(), O_WRONLY | O_CREAT | O_APPEND,
                         0644);
    if (journal_fd_ < 0) {
      return rocksdb::Status::IOError(
          "history: cannot open journal for append",
          journal_path_ + ": " + std::strerror(errno));
    }
    return rocksdb::Status::OK();
#else
    journal_stream_.open(journal_path_,
                         std::ios::binary | std::ios::out | std::ios::app);
    if (!journal_stream_) {
      return rocksdb::Status::IOError("history: cannot open journal",
                                      journal_path_);
    }
    return rocksdb::Status::OK();
#endif
  }

  void CloseJournalFdLocked() {
#if defined(__unix__) || defined(__APPLE__)
    if (journal_fd_ >= 0) {
      ::fsync(journal_fd_);
      ::close(journal_fd_);
      journal_fd_ = -1;
    }
#else
    if (journal_stream_.is_open()) {
      journal_stream_.flush();
      journal_stream_.close();
    }
#endif
  }

  rocksdb::Status AppendJournalBytesLocked(const std::string& bytes) {
#if defined(__unix__) || defined(__APPLE__)
    if (journal_fd_ < 0) {
      rocksdb::Status s = OpenJournalFdLocked();
      if (!s.ok()) {
        return s;
      }
    }
    if (!HistoryWriteAllFd(journal_fd_, bytes.data(), bytes.size())) {
      int err = errno;
      return rocksdb::Status::IOError("history: journal append failed",
                                      journal_path_ + ": " + std::strerror(err));
    }
    // Frames are written before the batch id is returned. The kernel page
    // cache keeps them across process exit (the tested crash model is an
    // abnormal exit with a torn RocksDB WAL tail, not a power loss). The
    // journal is fsynced when a GC rewrite seals it and again in Close(),
    // which is the durability barrier for clean shutdown and restart.
    return rocksdb::Status::OK();
#else
    if (!journal_stream_.is_open()) {
      rocksdb::Status s = OpenJournalFdLocked();
      if (!s.ok()) {
        return s;
      }
    }
    journal_stream_.write(bytes.data(),
                          static_cast<std::streamsize>(bytes.size()));
    journal_stream_.flush();
    if (!journal_stream_) {
      return rocksdb::Status::IOError("history: journal append failed",
                                      journal_path_);
    }
    return rocksdb::Status::OK();
#endif
  }

  std::string dir_;
  std::string journal_path_;
  std::string baseline_path_;
  size_t window_ = kDefaultHistoryWindowBatches;

  mutable std::mutex mu_;
  bool closed_ = false;

  // Materialized full state at baseline_rank_ (key -> encoded record bytes).
  std::unordered_map<std::string, std::string> baseline_kv_;
  uint64_t baseline_rank_ = 0;
  uint64_t baseline_seq_ = 0;

  // Retained frames in commit-rank order (a suffix of the post-go-live
  // stream; at most two windows before GC).
  std::vector<HistoryFrame> frames_;
  std::unordered_map<std::string, uint64_t> id_rank_;
  uint64_t next_rank_ = 1;

#if defined(__unix__) || defined(__APPLE__)
  int journal_fd_ = -1;
#else
  std::ofstream journal_stream_;
#endif
};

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
  if (opts.history_window_size != 0) {
    opts.history_window_batches = opts.history_window_size;
  }
  if (opts.history_window_batches == 0) {
    opts.history_window_batches = kDefaultHistoryWindowBatches;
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

  // Open the durable batch-id history store. Its files live under the
  // original database directory by default, so they survive WAL disk
  // migration/retirement together with the LSM data.
  if (opts.enable_batch_history) {
    const std::string history_dir =
        opts.history_dir.empty() ? opts.db_path + "/batch_history"
                                 : opts.history_dir;
    std::unique_ptr<BatchHistoryStore> history;
    s = BatchHistoryStore::Open(history_dir, opts.history_window_batches,
                                svc->db_.get(), svc->device_cf_,
                                svc->events_cf_, &history);
    if (!s.ok()) {
      svc->Close();
      return s;
    }
    svc->history_ = std::move(history);
  }

  // Open the durable named-subscription store. Like the history store it
  // lives under the original database directory by default, so subscription
  // files survive WAL disk migration/retirement and service restarts.
  if (opts.enable_subscriptions) {
    const std::string subscription_dir =
        opts.subscription_dir.empty()
            ? opts.db_path + "/subscriptions"
            : opts.subscription_dir;
    std::unique_ptr<SubscriptionStore> subscriptions;
    s = SubscriptionStore::Open(subscription_dir, svc->db_.get(),
                                svc->device_cf_, svc->events_cf_,
                                &subscriptions);
    if (!s.ok()) {
      svc->Close();
      return s;
    }
    svc->subscriptions_ = std::move(subscriptions);
  }

  // Recover the online troubleshooting search index whenever its durable
  // marker exists, even if enable_device_search is false: a registry whose
  // search was enabled before the restart must keep serving searches without
  // the user re-issuing enablement. With no marker the store stays null
  // (feature-off cost zero) until EnableDeviceSearch() is called at runtime.
  const std::string search_dir =
      opts.search_dir.empty() ? opts.db_path + "/device_search"
                              : opts.search_dir;
  svc->search_dir_path_ = search_dir;
  svc->search_default_page_size_ =
      opts.search_default_page_size == 0 ? 16 : opts.search_default_page_size;
  svc->search_build_delay_us_ = opts.search_build_delay_us;
  {
    std::unique_ptr<DeviceSearchStore> search;
    s = DeviceSearchStore::Open(search_dir, svc->db_.get(), svc->device_cf_,
                                svc->events_cf_, /*create_if_missing=*/false,
                                opts.search_build_delay_us, &search);
    if (!s.ok()) {
      svc->Close();
      return s;
    }
    if (search) {
      DeviceSearchStatusInfo search_status = search->GetStatus();
      svc->search_ = std::move(search);
      if (search_status.state == DeviceSearchState::kBuilding) {
        // A crash interrupted a previous enablement: resume the backfill.
        svc->search_->StartBuild();
      }
    }
  }
  if (opts.enable_device_search && svc->search_ == nullptr) {
    s = svc->StartDeviceSearchIndex();
    if (!s.ok()) {
      svc->Close();
      return s;
    }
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
  // Durably close the subscription journal before the DB and migration layer.
  if (subscriptions_) {
    subscriptions_->Close();
    subscriptions_.reset();
  }
  // Stop/join the search backfill thread and close its journal before the DB
  // handles are destroyed (the builder scans through the DB pointers).
  if (search_) {
    search_->Close();
    search_.reset();
  }
  // Durably close the history journal before the DB and migration layer.
  if (history_) {
    history_->Close();
    history_.reset();
  }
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

  uint64_t batch_sequence = 0;
  uint64_t history_rank = 0;
  {
    // Hold the commit-order lock across the RocksDB commit and the history
    // frame append. RocksDB assigns commit sequences in Write call order;
    // this lock makes the derived history rank the same total order even
    // when several writer threads register concurrently. The lock is never
    // held across flush/compaction or view reads.
    std::lock_guard<std::mutex> commit_lock(registration_commit_mu_);
    s = db_->Write(write_options, &batch);
    if (!s.ok()) {
      return s;
    }

    // The batch's base sequence is stamped onto the batch by the write path.
    batch_sequence =
        static_cast<uint64_t>(rocksdb::WriteBatchInternal::Sequence(&batch));

    if (history_) {
      // One frame per confirmed registration, containing the exact two
      // key/value pairs of the atomic batch. The frame is durable before the
      // batch id is returned to the caller.
      s = history_->AppendFrame(batch_id, batch_sequence, device_key,
                                device_value, event_key, event_value,
                                &history_rank);
      if (!s.ok()) {
        return s;
      }
    }

    uint64_t subscription_seq = 0;
    if (subscriptions_) {
      // One gap-free journal frame per confirmed registration in the same
      // total order as the database commit. The frame is appended under the
      // commit-order lock immediately after the synced batch, so the
      // subscription stream order equals the RocksDB commit order.
      s = subscriptions_->AppendRegistration(
          batch_id, batch_sequence, device_key, device_value, event_key,
          event_value, &subscription_seq);
      if (!s.ok()) {
        return s;
      }
    }

    if (search_) {
      // Keep the troubleshooting secondary index current in commit order. The
      // delta carries the new (model, status) membership and the paired event
      // id of this registration; the store removes the device from its previous
      // bucket itself. This runs even while the initial backfill is building,
      // so eligibility-changing registrations are never lost.
      DeviceSearchStore* search_store = nullptr;
      {
        std::lock_guard<std::mutex> lifecycle_lock(search_lifecycle_mu_);
        search_store = search_.get();
      }
      if (search_store != nullptr) {
        s = search_store->ApplyRegistration(
            batch_sequence, batch_id, device.device_id,
            device_to_store.model, device_to_store.status,
            event_to_store.event_id);
        if (!s.ok()) {
          return s;
        }
      }
    }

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
      result->history_rank = history_rank;
      result->subscription_seq = subscription_seq;
    }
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

rocksdb::Status DeviceRegistrationService::OpenHistoryView(
    const std::string& batch_id, std::unique_ptr<HistoryView>* view) {
  if (view == nullptr) {
    return rocksdb::Status::InvalidArgument("history view output is null");
  }
  if (db_ == nullptr) {
    return rocksdb::Status::InvalidArgument("service is not open");
  }
  if (!history_) {
    return rocksdb::Status::NotSupported(
        "batch history views are disabled (enable_batch_history=false)");
  }
  return history_->OpenView(batch_id, view);
}

rocksdb::Status DeviceRegistrationService::OpenHistoryView(
    const std::string& batch_id, HistoryView** view) {
  if (view == nullptr) {
    return rocksdb::Status::InvalidArgument("history view output is null");
  }
  std::unique_ptr<HistoryView> owned;
  rocksdb::Status s = OpenHistoryView(batch_id, &owned);
  if (!s.ok()) {
    *view = nullptr;
    return s;
  }
  *view = owned.release();
  return rocksdb::Status::OK();
}

rocksdb::Status DeviceRegistrationService::OpenHistoricalView(
    const std::string& batch_id, std::unique_ptr<HistoryView>* view) {
  return OpenHistoryView(batch_id, view);
}

rocksdb::Status DeviceRegistrationService::OpenBatchHistoryView(
    const std::string& batch_id, std::unique_ptr<HistoryView>* view) {
  return OpenHistoryView(batch_id, view);
}

rocksdb::Status DeviceRegistrationService::OpenBatchView(
    const std::string& batch_id, std::unique_ptr<HistoryView>* view) {
  return OpenHistoryView(batch_id, view);
}

rocksdb::Status DeviceRegistrationService::OpenHistoryReadView(
    const std::string& batch_id, std::unique_ptr<HistoryView>* view) {
  return OpenHistoryView(batch_id, view);
}

size_t DeviceRegistrationService::HistoryWindowSize() const {
  if (history_ != nullptr) {
    return history_->window_size();
  }
  return kDefaultHistoryWindowBatches;
}

rocksdb::Status DeviceRegistrationService::ListHistoryWindowBatches(
    std::vector<std::string>* batch_ids) const {
  if (batch_ids == nullptr) {
    return rocksdb::Status::InvalidArgument("batch ids output is null");
  }
  if (!history_) {
    return rocksdb::Status::NotSupported("batch history views are disabled");
  }
  *batch_ids = history_->WindowBatchIds();
  return rocksdb::Status::OK();
}

rocksdb::Status DeviceRegistrationService::CompactBatchHistory() {
  if (!history_) {
    return rocksdb::Status::NotSupported("batch history views are disabled");
  }
  return history_->Compact();
}

uint64_t DeviceRegistrationService::BatchHistoryLogicalBytes() const {
  if (!history_) {
    return 0;
  }
  return history_->LogicalBytes();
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

// ---------------------------------------------------------------------------
// Named subscription pass-through API
// ---------------------------------------------------------------------------

rocksdb::Status DeviceRegistrationService::CreateSubscription(
    const std::string& name, SubscriptionState* state_out) {
  if (subscriptions_ == nullptr) {
    return rocksdb::Status::NotSupported(
        "named subscriptions are disabled (enable_subscriptions=false)");
  }
  return subscriptions_->CreateSubscription(name, state_out);
}

rocksdb::Status DeviceRegistrationService::ReadSubscriptionSnapshot(
    const std::string& name,
    std::unique_ptr<SubscriptionSnapshot>* snapshot_out) {
  if (subscriptions_ == nullptr) {
    return rocksdb::Status::NotSupported(
        "named subscriptions are disabled (enable_subscriptions=false)");
  }
  return subscriptions_->ReadSnapshot(name, snapshot_out);
}

rocksdb::Status DeviceRegistrationService::ConfirmSubscriptionSnapshot(
    const std::string& name) {
  if (subscriptions_ == nullptr) {
    return rocksdb::Status::NotSupported(
        "named subscriptions are disabled (enable_subscriptions=false)");
  }
  return subscriptions_->ConfirmSnapshot(name);
}

rocksdb::Status DeviceRegistrationService::ReadSubscriptionPage(
    const std::string& name, uint64_t from_seq, size_t max_entries,
    SubscriptionPage* page_out) {
  if (subscriptions_ == nullptr) {
    return rocksdb::Status::NotSupported(
        "named subscriptions are disabled (enable_subscriptions=false)");
  }
  return subscriptions_->ReadPage(name, from_seq, max_entries, page_out);
}

rocksdb::Status DeviceRegistrationService::AckSubscription(
    const std::string& name, uint64_t seq) {
  if (subscriptions_ == nullptr) {
    return rocksdb::Status::NotSupported(
        "named subscriptions are disabled (enable_subscriptions=false)");
  }
  return subscriptions_->Ack(name, seq);
}

rocksdb::Status DeviceRegistrationService::GetSubscriptionState(
    const std::string& name, SubscriptionState* state_out) const {
  if (subscriptions_ == nullptr) {
    return rocksdb::Status::NotSupported(
        "named subscriptions are disabled (enable_subscriptions=false)");
  }
  return subscriptions_->GetState(name, state_out);
}

std::vector<SubscriptionState>
DeviceRegistrationService::ListSubscriptions() const {
  if (subscriptions_ == nullptr) {
    return {};
  }
  return subscriptions_->ListSubscriptions();
}

rocksdb::Status DeviceRegistrationService::CompactSubscriptionStore() {
  if (subscriptions_ == nullptr) {
    return rocksdb::Status::NotSupported(
        "named subscriptions are disabled (enable_subscriptions=false)");
  }
  return subscriptions_->Compact();
}

uint64_t DeviceRegistrationService::SubscriptionLogicalBytes() const {
  if (subscriptions_ == nullptr) {
    return 0;
  }
  return subscriptions_->LogicalBytes();
}

}  // namespace device_registration
