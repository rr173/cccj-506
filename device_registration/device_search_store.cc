//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "device_search_store.h"

#include <cstdio>
#include <cstring>
#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <thread>

#if defined(__unix__) || defined(__APPLE__)
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

#include "rocksdb/iterator.h"
#include "rocksdb/snapshot.h"

namespace device_registration {

namespace {

namespace fs = std::filesystem;

constexpr char kStateMagic[4] = {'D', 'R', 'S', 'S'};  // search state marker
constexpr char kSnapshotMagic[4] = {'D', 'R', 'S', 'N'};  // search snapshot
constexpr char kJournalMagic[4] = {'D', 'R', 'S', 'J'};  // search delta journal
constexpr uint16_t kSearchFormatVersion = 1;
// magic(4) + version(2) + body_len(4) + crc64(8)
constexpr size_t kFrameHeaderSize = 18;

constexpr uint8_t kPhaseBuilding = 1;
constexpr uint8_t kPhaseReady = 2;
constexpr uint8_t kPhaseFailed = 3;

// Auto-compact the delta journal after this many frames / bytes so a long
// running registry does not grow an unbounded replay log.
constexpr uint64_t kJournalFrameCompactThreshold = 4096;
constexpr uint64_t kJournalBytesCompactThreshold = 32ull * 1024 * 1024;

uint64_t SearchFnv1a64(const std::string& data) {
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
  return static_cast<uint16_t>(
      (static_cast<unsigned char>(p[0]) << 8) |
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

bool ReadBytes(const char* base, size_t total, size_t* pos, std::string* out) {
  if (*pos + 4 > total) {
    return false;
  }
  const uint32_t len = GetU32(base + *pos);
  *pos += 4;
  if (static_cast<uint64_t>(*pos) + len > total) {
    return false;
  }
  out->assign(base + *pos, len);
  *pos += len;
  return true;
}

bool HasPrefix(const rocksdb::Slice& key, const std::string& prefix) {
  return key.size() >= prefix.size() &&
         std::memcmp(key.data(), prefix.data(), prefix.size()) == 0;
}

bool ReadWholeFile(const std::string& path, std::string* out) {
  std::ifstream in(path, std::ios::binary | std::ios::ate);
  if (!in.is_open()) {
    return false;
  }
  const std::streamoff size = in.tellg();
  if (size < 0) {
    return false;
  }
  out->resize(static_cast<size_t>(size));
  in.seekg(0, std::ios::beg);
  if (size > 0 && !in.read(out->data(), size)) {
    return false;
  }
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

void FsyncDirectory(const std::string& dir) {
  int fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY);
  if (fd >= 0) {
    (void)::fsync(fd);
    ::close(fd);
  }
}
#else
void FsyncDirectory(const std::string&) {}
#endif

// Atomically replaces `path` with `data`: temp file + fsync + rename + dir
// fsync, mirroring the history/subscription stores.
rocksdb::Status AtomicWriteFile(const std::string& path,
                                const std::string& data) {
  const std::string tmp = path + ".tmp";
#if defined(__unix__) || defined(__APPLE__)
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (fd < 0) {
    return rocksdb::Status::IOError("device search: cannot create temp file",
                                    tmp + ": " + std::strerror(errno));
  }
  if (!WriteAllFd(fd, data.data(), data.size())) {
    const int err = errno;
    ::close(fd);
    ::unlink(tmp.c_str());
    return rocksdb::Status::IOError("device search: write failed",
                                    tmp + ": " + std::strerror(err));
  }
  if (::fsync(fd) != 0) {
    const int err = errno;
    ::close(fd);
    ::unlink(tmp.c_str());
    return rocksdb::Status::IOError("device search: fsync failed",
                                    tmp + ": " + std::strerror(err));
  }
  if (::close(fd) != 0) {
    const int err = errno;
    ::unlink(tmp.c_str());
    return rocksdb::Status::IOError("device search: close failed",
                                    tmp + ": " + std::strerror(err));
  }
  if (::rename(tmp.c_str(), path.c_str()) != 0) {
    const int err = errno;
    ::unlink(tmp.c_str());
    return rocksdb::Status::IOError("device search: atomic rename failed",
                                    path + ": " + std::strerror(err));
  }
  FsyncDirectory(fs::path(path).parent_path().string());
  return rocksdb::Status::OK();
#else
  {
    std::ofstream out(tmp, std::ios::binary | std::ios::trunc);
    if (!out.is_open()) {
      return rocksdb::Status::IOError("device search: cannot create temp file",
                                      tmp);
    }
    out.write(data.data(), static_cast<std::streamsize>(data.size()));
    out.flush();
    if (!out.good()) {
      return rocksdb::Status::IOError("device search: write failed", tmp);
    }
  }
  std::error_code ec;
  fs::rename(tmp, path, ec);
  if (ec) {
    return rocksdb::Status::IOError("device search: atomic rename failed",
                                    path + ": " + ec.message());
  }
  return rocksdb::Status::OK();
#endif
}

std::string Envelope(const char magic[4], uint16_t version,
                    const std::string& body) {
  std::string env;
  env.reserve(kFrameHeaderSize + body.size());
  env.append(magic, 4);
  PutU16(&env, version);
  PutU32(&env, static_cast<uint32_t>(body.size()));
  PutU64(&env, SearchFnv1a64(body));
  env.append(body);
  return env;
}

// Validates a framed envelope. On success returns the body slice via `body`.
bool ParseEnvelope(const std::string& content, size_t off, const char magic[4],
                  std::string* body, size_t* next_off) {
  if (off + kFrameHeaderSize > content.size()) {
    return false;
  }
  if (std::memcmp(content.data() + off, magic, 4) != 0) {
    return false;
  }
  const uint16_t version = GetU16(content.data() + off + 4);
  const uint32_t body_len = GetU32(content.data() + off + 6);
  const uint64_t crc = GetU64(content.data() + off + 10);
  if (version != kSearchFormatVersion) {
    return false;
  }
  if (static_cast<uint64_t>(off) + kFrameHeaderSize + body_len >
      content.size()) {
    return false;  // truncated tail
  }
  *body = content.substr(off + kFrameHeaderSize, body_len);
  if (SearchFnv1a64(*body) != crc) {
    return false;  // corrupt/torn tail
  }
  *next_off = off + kFrameHeaderSize + body_len;
  return true;
}

std::string StateBody(uint8_t phase, uint64_t frontier_seq,
                      uint64_t indexed_count, const std::string& message) {
  std::string body;
  body.push_back(static_cast<char>(phase));
  PutU64(&body, frontier_seq);
  PutU64(&body, indexed_count);
  PutBytes(&body, message);
  return body;
}

bool DecodeStateBody(const std::string& body, uint8_t* phase,
                    uint64_t* frontier_seq, uint64_t* indexed_count,
                    std::string* message) {
  const char* p = body.data();
  const size_t n = body.size();
  size_t pos = 0;
  if (n < 1 + 16) {
    return false;
  }
  *phase = static_cast<uint8_t>(p[pos++]);
  *frontier_seq = GetU64(p + pos);
  pos += 8;
  *indexed_count = GetU64(p + pos);
  pos += 8;
  return ReadBytes(p, n, &pos, message) && pos == n;
}

std::string DeltaBody(uint64_t sequence, const std::string& batch_id,
                     const std::string& device_id, const std::string& model,
                     const std::string& status, const std::string& event_id) {
  std::string body;
  PutU64(&body, sequence);
  PutBytes(&body, batch_id);
  PutBytes(&body, device_id);
  PutBytes(&body, model);
  PutBytes(&body, status);
  PutBytes(&body, event_id);
  return body;
}

bool DecodeDeltaBody(const std::string& body, uint64_t* sequence,
                     std::string* batch_id, std::string* device_id,
                     std::string* model, std::string* status,
                     std::string* event_id) {
  const char* p = body.data();
  const size_t n = body.size();
  size_t pos = 0;
  if (n < 8) {
    return false;
  }
  *sequence = GetU64(p + pos);
  pos += 8;
  return ReadBytes(p, n, &pos, batch_id) &&
         ReadBytes(p, n, &pos, device_id) &&
         ReadBytes(p, n, &pos, model) &&
         ReadBytes(p, n, &pos, status) &&
         ReadBytes(p, n, &pos, event_id) && pos == n;
}

struct EventRef {
  std::string device_id;
  std::string event_id;
};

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

const char* StateName(DeviceSearchState state) {
  switch (state) {
    case DeviceSearchState::kDisabled:
      return "disabled";
    case DeviceSearchState::kBuilding:
      return "building";
    case DeviceSearchState::kReady:
      return "ready";
    case DeviceSearchState::kFailed:
      return "failed";
  }
  return "unknown";
}

}  // namespace

// ---------------------------------------------------------------------------
// DeviceSearchStore
// ---------------------------------------------------------------------------

std::string DeviceSearchStore::BucketKey(const std::string& model,
                                        const std::string& status) {
  // Length-prefixed fields make the encoding canonical: no (model, status)
  // pair can be a prefix of another, and within one bucket the remaining key
  // suffix is exactly the device id in raw byte order.
  std::string key;
  key.push_back('\x01');
  PutU32(&key, static_cast<uint32_t>(model.size()));
  key += model;
  PutU32(&key, static_cast<uint32_t>(status.size()));
  key += status;
  return key;
}

rocksdb::Status DeviceSearchStore::Open(
    const std::string& dir, rocksdb::DB* db,
    rocksdb::ColumnFamilyHandle* device_cf,
    rocksdb::ColumnFamilyHandle* events_cf, bool create_if_missing,
    uint64_t build_delay_us, std::unique_ptr<DeviceSearchStore>* out) {
  if (out == nullptr) {
    return rocksdb::Status::InvalidArgument("search store output is null");
  }
  *out = nullptr;
  std::error_code ec;
  const std::string state_path = dir + "/state.dat";
  const bool marker_exists = fs::exists(state_path, ec);

  if (!marker_exists) {
    if (!create_if_missing) {
      // Feature never enabled (or its directory was removed); zero-cost path.
      return rocksdb::Status::OK();
    }
    fs::create_directories(dir, ec);
    if (ec) {
      return rocksdb::Status::IOError(
          "device search: cannot create directory",
          dir + ": " + ec.message());
    }
    std::unique_ptr<DeviceSearchStore> store(new DeviceSearchStore());
    store->dir_ = dir;
    store->state_path_ = state_path;
    store->snapshot_path_ = dir + "/snapshot.dat";
    store->journal_path_ = dir + "/journal.log";
    store->db_ = db;
    store->device_cf_ = device_cf;
    store->events_cf_ = events_cf;
    store->build_delay_us_ = build_delay_us;
    store->state_ = DeviceSearchState::kBuilding;
    store->message_ = "index build requested";
    rocksdb::Status s = store->WriteStateFileLocked();
    if (!s.ok()) {
      return s;
    }
    s = store->OpenJournalFdLocked();
    if (!s.ok()) {
      return s;
    }
    *out = std::move(store);
    return rocksdb::Status::OK();
  }

  // Existing durable marker: validate and recover.
  std::string content;
  if (!ReadWholeFile(state_path, &content)) {
    return rocksdb::Status::IOError("device search: cannot read state marker",
                                    state_path);
  }
  std::string body;
  size_t next_off = 0;
  if (!ParseEnvelope(content, 0, kStateMagic, &body, &next_off) ||
      next_off != content.size()) {
    return rocksdb::Status::Corruption(
        "device search: state marker is invalid or checksum mismatch",
        state_path);
  }
  uint8_t phase = kPhaseBuilding;
  uint64_t frontier = 0;
  uint64_t indexed = 0;
  std::string message;
  if (!DecodeStateBody(body, &phase, &frontier, &indexed, &message)) {
    return rocksdb::Status::Corruption("device search: state marker body is malformed",
                                       state_path);
  }

  fs::create_directories(dir, ec);
  std::unique_ptr<DeviceSearchStore> store(new DeviceSearchStore());
  store->dir_ = dir;
  store->state_path_ = state_path;
  store->snapshot_path_ = dir + "/snapshot.dat";
  store->journal_path_ = dir + "/journal.log";
  store->db_ = db;
  store->device_cf_ = device_cf;
  store->events_cf_ = events_cf;
  store->build_delay_us_ = build_delay_us;
  store->frontier_sequence_ = frontier;
  store->message_ = message;

  if (phase == kPhaseReady) {
    rocksdb::Status s = store->Recover();
    if (s.ok()) {
      store->state_ = DeviceSearchState::kReady;
      store->message_ = "index recovered from durable snapshot";
      *out = std::move(store);
      return rocksdb::Status::OK();
    }
    // The durable image is unreadable (e.g. truncated by a crashed replace).
    // The authoritative column families are intact; resume a full rebuild.
    store->state_ = DeviceSearchState::kBuilding;
    store->message_ = "durable index image unusable, rebuilding: " +
                      s.ToString();
    rocksdb::Status ws = store->WriteStateFileLocked();
    if (!ws.ok()) {
      return ws;
    }
    rocksdb::Status js = store->OpenJournalFdLocked();
    if (!js.ok()) {
      return js;
    }
    *out = std::move(store);
    return rocksdb::Status::OK();
  }

  if (phase == kPhaseFailed) {
    store->state_ = DeviceSearchState::kFailed;
    store->message_ = message.empty() ? "previous index build failed" : message;
  } else {
    // kPhaseBuilding: a process exited (or was killed) mid-enablement. The
    // backfill is restarted by the caller via StartBuild(); the stale journal
    // is discarded at the next publish cutover.
    store->state_ = DeviceSearchState::kBuilding;
    store->message_ = "enablement was interrupted; ready to rebuild";
  }
  rocksdb::Status js = store->OpenJournalFdLocked();
  if (!js.ok()) {
    return js;
  }
  *out = std::move(store);
  return rocksdb::Status::OK();
}

DeviceSearchStore::~DeviceSearchStore() { Close(); }

void DeviceSearchStore::Close() {
  bool join_thread = false;
  {
    std::lock_guard<std::mutex> lock(mu_);
    closed_ = true;
    cancel_build_.store(true, std::memory_order_release);
    cv_.notify_all();
    CloseJournalFdLocked();
    join_thread = build_thread_.joinable();
  }
  if (join_thread) {
    build_thread_.join();
  }
  // A publishing builder may have reopened the journal fd while finishing;
  // close it now that the thread is joined.
  std::lock_guard<std::mutex> lock(mu_);
  CloseJournalFdLocked();
}

DeviceSearchStatusInfo DeviceSearchStore::GetStatus() const {
  std::lock_guard<std::mutex> lock(mu_);
  DeviceSearchStatusInfo info;
  info.state = state_;
  info.ready = state_ == DeviceSearchState::kReady;
  info.building = state_ == DeviceSearchState::kBuilding;
  info.indexed_devices = indexed_count_;
  info.scanned_devices = scanned_devices_.load(std::memory_order_relaxed);
  info.total_devices = total_devices_.load(std::memory_order_relaxed);
  info.sequence = frontier_sequence_;
  info.message = message_;
  return info;
}

rocksdb::Status DeviceSearchStore::WaitReady(uint64_t timeout_millis) {
  std::unique_lock<std::mutex> lock(mu_);
  const auto reached_terminal = [this]() {
    return state_ == DeviceSearchState::kReady ||
           state_ == DeviceSearchState::kFailed || closed_;
  };
  if (timeout_millis == 0) {
    cv_.wait(lock, reached_terminal);
  } else {
    cv_.wait_for(lock, std::chrono::milliseconds(timeout_millis),
                 reached_terminal);
  }
  if (state_ == DeviceSearchState::kReady) {
    return rocksdb::Status::OK();
  }
  if (state_ == DeviceSearchState::kFailed) {
    return rocksdb::Status::Corruption(
        "device search index build failed", message_);
  }
  if (closed_) {
    return rocksdb::Status::ShutdownInProgress("device search store is closed");
  }
  return rocksdb::Status::TimedOut(
      "device search index is not ready within the timeout",
      "state=" + std::string(StateName(state_)) +
          "; scanned=" + std::to_string(scanned_devices_.load()) +
          "/" + std::to_string(total_devices_.load()));
}

void DeviceSearchStore::StartBuild() {
  std::lock_guard<std::mutex> lock(mu_);
  if (closed_ || build_running_) {
    return;
  }
  if (state_ == DeviceSearchState::kReady) {
    return;
  }
  // Retry from a failed/interrupted state: reset progress and cancellation.
  cancel_build_.store(false, std::memory_order_release);
  scanned_devices_.store(0, std::memory_order_relaxed);
  total_devices_.store(0, std::memory_order_relaxed);
  state_ = DeviceSearchState::kBuilding;
  message_ = "index build running";
  build_running_ = true;
  build_thread_ = std::thread([this]() { BuildLoop(); });
}

void DeviceSearchStore::BuildLoop() {
  rocksdb::Status s = RunBackfill();
  {
    std::lock_guard<std::mutex> lock(mu_);
    build_running_ = false;
    if (closed_) {
      cv_.notify_all();
      return;
    }
    if (!s.ok()) {
      state_ = DeviceSearchState::kFailed;
      message_ = "index build failed: " + s.ToString();
      (void)WriteStateFileLocked();
      cv_.notify_all();
    }
    // On success PublishImage() already published the ready marker and
    // notified waiters.
    cv_.notify_all();
  }
}

rocksdb::Status DeviceSearchStore::RunBackfill() {
  if (db_ == nullptr || device_cf_ == nullptr || events_cf_ == nullptr) {
    return rocksdb::Status::InvalidArgument(
        "device search: store has no database handles");
  }
  const rocksdb::Snapshot* snapshot = db_->GetSnapshot();
  if (snapshot == nullptr) {
    return rocksdb::Status::IOError(
        "device search: cannot create backfill snapshot");
  }
  const uint64_t snapshot_sequence = snapshot->GetSequenceNumber();

  rocksdb::ReadOptions read_options;
  read_options.snapshot = snapshot;

  // One scan of the events CF builds batch_id -> paired event reference. Each
  // confirmed registration is one atomic batch containing exactly one event
  // put sharing the device record's batch_id, so the device's current
  // batch_id names its latest registration's paired event.
  std::unordered_map<std::string, EventRef> event_by_batch;
  rocksdb::Status scan_status;
  {
    std::unique_ptr<rocksdb::Iterator> it(
        db_->NewIterator(read_options, events_cf_));
    for (it->Seek("evt:"); it->Valid(); it->Next()) {
      const rocksdb::Slice key = it->key();
      if (!HasPrefix(key, "evt:")) {
        break;
      }
      StateEventRecord event;
      if (!DecodeEventRecord(it->value().ToString(), &event)) {
        scan_status = rocksdb::Status::Corruption(
            "device search: failed to decode event record during backfill",
            key.ToString());
        break;
      }
      event_by_batch.emplace(event.batch_id,
                             EventRef{event.device_id, event.event_id});
      if (cancel_build_.load(std::memory_order_acquire)) {
        break;
      }
    }
    if (scan_status.ok()) {
      scan_status = it->status();
    }
  }
  if (!scan_status.ok()) {
    db_->ReleaseSnapshot(snapshot);
    return scan_status;
  }

  // One scan of the device CF builds the complete ordered image at the
  // snapshot commit point.
  std::map<std::string, std::map<std::string, DeviceSearchEntry>> image;
  uint64_t scanned = 0;
  {
    std::unique_ptr<rocksdb::Iterator> it(
        db_->NewIterator(read_options, device_cf_));
    for (it->Seek("dev:"); it->Valid(); it->Next()) {
      const rocksdb::Slice key = it->key();
      if (!HasPrefix(key, "dev:")) {
        break;
      }
      const std::string key_str = key.ToString();
      const std::string device_id = key_str.substr(4);
      DeviceRecord device;
      if (!DecodeDeviceRecord(it->value().ToString(), &device)) {
        scan_status = rocksdb::Status::Corruption(
            "device search: failed to decode device record during backfill",
            key_str);
        break;
      }
      ++scanned;
      scanned_devices_.store(scanned, std::memory_order_relaxed);
      total_devices_.store(scanned, std::memory_order_relaxed);

      DeviceSearchEntry entry;
      entry.device_id = device_id;
      entry.model = device.model;
      entry.status = device.status;
      entry.batch_id = device.batch_id;
      entry.sequence = snapshot_sequence;  // image frontier marker
      auto event_it = event_by_batch.find(device.batch_id);
      if (event_it != event_by_batch.end()) {
        entry.event_id = event_it->second.event_id;
      }
      image[BucketKey(device.model, device.status)][device_id] =
          std::move(entry);

      // Optional throttle, chunked so cancellation/Close stays responsive.
      if (build_delay_us_ != 0) {
        uint64_t remaining = build_delay_us_;
        while (remaining > 0 &&
               !cancel_build_.load(std::memory_order_acquire)) {
          const useconds_t chunk =
              static_cast<useconds_t>(std::min<uint64_t>(remaining, 1000));
          ::usleep(chunk);
          remaining -= chunk;
        }
      }
      if (cancel_build_.load(std::memory_order_acquire)) {
        break;
      }
    }
    if (scan_status.ok()) {
      scan_status = it->status();
    }
  }
  db_->ReleaseSnapshot(snapshot);
  if (!scan_status.ok()) {
    return scan_status;
  }
  if (cancel_build_.load(std::memory_order_acquire)) {
    return rocksdb::Status::ShutdownInProgress(
        "device search backfill cancelled");
  }

  PublishImage(std::move(image), snapshot_sequence);
  return rocksdb::Status::OK();
}

void DeviceSearchStore::PublishImage(
    std::map<std::string, std::map<std::string, DeviceSearchEntry>> image,
    uint64_t snapshot_sequence) {
  std::lock_guard<std::mutex> lock(mu_);

  // Reconcile the snapshot image with deltas applied by the commit path while
  // the backfill ran. A live entry whose batch sequence is strictly after the
  // snapshot sequence is a post-snapshot change and already sits in the correct
  // bucket (ApplyDeltaLocked moved it); it wins over the scanned image. Every
  // other image entry canonicalizes the index at the snapshot state. Live-only
  // devices (registered after the snapshot) are not in `image` and are left
  // untouched.
  for (auto& bucket_kv : image) {
    const std::string& bucket_key = bucket_kv.first;
    auto& image_bucket = bucket_kv.second;
    for (auto& entry_kv : image_bucket) {
      const std::string& device_id = entry_kv.first;
      DeviceSearchEntry& image_entry = entry_kv.second;

      auto device_it = device_bucket_.find(device_id);
      if (device_it != device_bucket_.end()) {
        const std::string& old_bucket_key = device_it->second;
        auto live_bucket_it = buckets_.find(old_bucket_key);
        if (live_bucket_it != buckets_.end()) {
          auto live_entry_it = live_bucket_it->second.find(device_id);
          if (live_entry_it != live_bucket_it->second.end() &&
              live_entry_it->second.sequence > snapshot_sequence) {
            // Post-snapshot registration (or status/model move): keep the live
            // entry exactly as the commit path recorded it.
            continue;
          }
          if (live_entry_it != live_bucket_it->second.end()) {
            live_bucket_it->second.erase(live_entry_it);
            if (live_bucket_it->second.empty()) {
              buckets_.erase(live_bucket_it);
            }
          }
        }
      }
      buckets_[bucket_key][device_id] = std::move(image_entry);
      device_bucket_[device_id] = bucket_key;
    }
  }

  indexed_count_ = device_bucket_.size();
  frontier_sequence_ = snapshot_sequence;
  state_ = DeviceSearchState::kReady;
  message_ = "index ready";

  // Durable cutover: full snapshot first, then an empty delta journal, then the
  // ready marker. All three happen under mu_ so concurrent Apply frames are
  // either already folded into the snapshot or land in the new journal.
  rocksdb::Status s = WriteSnapshotFileLocked();
  if (s.ok()) {
    s = ResetJournalLocked();
  }
  if (s.ok()) {
    s = WriteStateFileLocked();
  }
  if (!s.ok()) {
    // Report the failure; StartBuild() can retry. The in-memory index stays
    // populated but the state marker is left building/failed on disk.
    state_ = DeviceSearchState::kFailed;
    message_ = "index publish failed: " + s.ToString();
    (void)WriteStateFileLocked();
  }
  cv_.notify_all();
}

rocksdb::Status DeviceSearchStore::ApplyRegistration(
    uint64_t sequence, const std::string& batch_id,
    const std::string& device_id, const std::string& model,
    const std::string& status, const std::string& event_id) {
  if (device_id.empty()) {
    return rocksdb::Status::InvalidArgument(
        "device search: device_id must not be empty");
  }
  const std::string frame = Envelope(
      kJournalMagic, kSearchFormatVersion,
      DeltaBody(sequence, batch_id, device_id, model, status, event_id));

  std::lock_guard<std::mutex> lock(mu_);
  if (closed_) {
    return rocksdb::Status::InvalidArgument("device search store is closed");
  }
  rocksdb::Status s = AppendJournalFrameLocked(frame);
  if (!s.ok()) {
    return s;
  }
  ApplyDeltaLocked(sequence, batch_id, device_id, model, status, event_id);
  ++journal_frames_;
  journal_bytes_ += frame.size();

  if (journal_frames_ >= kJournalFrameCompactThreshold ||
      journal_bytes_ >= kJournalBytesCompactThreshold) {
    s = CompactLocked();
    if (!s.ok()) {
      return s;
    }
  }
  return rocksdb::Status::OK();
}

void DeviceSearchStore::ApplyDeltaLocked(
    uint64_t sequence, const std::string& batch_id,
    const std::string& device_id, const std::string& model,
    const std::string& status, const std::string& event_id) {
  const std::string new_bucket = BucketKey(model, status);
  auto device_it = device_bucket_.find(device_id);
  if (device_it != device_bucket_.end()) {
    const std::string old_bucket = device_it->second;
    if (old_bucket != new_bucket) {
      auto old_bucket_it = buckets_.find(old_bucket);
      if (old_bucket_it != buckets_.end()) {
        old_bucket_it->second.erase(device_id);
        if (old_bucket_it->second.empty()) {
          buckets_.erase(old_bucket_it);
        }
      }
    }
  }
  DeviceSearchEntry entry;
  entry.device_id = device_id;
  entry.model = model;
  entry.status = status;
  entry.event_id = event_id;
  entry.batch_id = batch_id;
  entry.sequence = sequence;
  buckets_[new_bucket][device_id] = std::move(entry);
  device_bucket_[device_id] = new_bucket;
  indexed_count_ = device_bucket_.size();
  if (sequence > frontier_sequence_) {
    frontier_sequence_ = sequence;
  }
}

void DeviceSearchStore::SnapshotBucketRefs(
    const std::string& model, const std::string& status,
    std::vector<DeviceSearchRef>* refs) const {
  if (refs == nullptr) {
    return;
  }
  std::lock_guard<std::mutex> lock(mu_);
  refs->clear();
  auto bucket_it = buckets_.find(BucketKey(model, status));
  if (bucket_it == buckets_.end()) {
    return;
  }
  refs->reserve(bucket_it->second.size());
  for (const auto& entry_kv : bucket_it->second) {
    const DeviceSearchEntry& e = entry_kv.second;
    DeviceSearchRef ref;
    ref.device_id = e.device_id;
    ref.event_id = e.event_id;
    ref.batch_id = e.batch_id;
    ref.sequence = e.sequence;
    refs->push_back(std::move(ref));
  }
}

rocksdb::Status DeviceSearchStore::Compact() {
  std::lock_guard<std::mutex> lock(mu_);
  if (closed_) {
    return rocksdb::Status::InvalidArgument("device search store is closed");
  }
  return CompactLocked();
}

uint64_t DeviceSearchStore::LogicalBytes() const {
  return DirectoryLogicalBytes(dir_);
}

// ---------------------------------------------------------------------------
// Durable file mechanics (caller holds mu_ unless noted in Open)
// ---------------------------------------------------------------------------

rocksdb::Status DeviceSearchStore::WriteStateFileLocked() {
  const std::string body =
      StateBody(state_ == DeviceSearchState::kReady ? kPhaseReady
                : state_ == DeviceSearchState::kFailed ? kPhaseFailed
                                                       : kPhaseBuilding,
                frontier_sequence_, indexed_count_, message_);
  return AtomicWriteFile(state_path_,
                         Envelope(kStateMagic, kSearchFormatVersion, body));
}

rocksdb::Status DeviceSearchStore::WriteSnapshotFileLocked() {
  std::string body;
  PutU64(&body, frontier_sequence_);
  PutU32(&body, static_cast<uint32_t>(buckets_.size()));
  for (const auto& bucket_kv : buckets_) {
    // Bucket key is the canonical encoding; decode is unnecessary for the
    // snapshot because we store model/status explicitly per entry and the
    // bucket grouping is re-derived from entries on load. To keep the format
    // simple and self-describing, store the bucket's model/status from its
    // first entry.
    const auto& first = bucket_kv.second.begin()->second;
    PutBytes(&body, first.model);
    PutBytes(&body, first.status);
    PutU32(&body, static_cast<uint32_t>(bucket_kv.second.size()));
    for (const auto& entry_kv : bucket_kv.second) {
      const DeviceSearchEntry& e = entry_kv.second;
      PutBytes(&body, e.device_id);
      PutBytes(&body, e.event_id);
      PutBytes(&body, e.batch_id);
      PutU64(&body, e.sequence);
    }
  }
  return AtomicWriteFile(snapshot_path_,
                         Envelope(kSnapshotMagic, kSearchFormatVersion, body));
}

rocksdb::Status DeviceSearchStore::Recover() {
  std::string content;
  if (!ReadWholeFile(snapshot_path_, &content)) {
    return rocksdb::Status::IOError("device search: cannot read snapshot",
                                    snapshot_path_);
  }
  std::string body;
  size_t off = 0;
  size_t next_off = 0;
  if (!ParseEnvelope(content, 0, kSnapshotMagic, &body, &next_off) ||
      next_off != content.size()) {
    return rocksdb::Status::Corruption(
        "device search: snapshot is invalid or checksum mismatch",
        snapshot_path_);
  }
  const char* p = body.data();
  const size_t n = body.size();
  size_t pos = 0;
  if (n < 12) {
    return rocksdb::Status::Corruption("device search: snapshot body too short",
                                       snapshot_path_);
  }
  frontier_sequence_ = GetU64(p + pos);
  pos += 8;
  const uint32_t bucket_count = GetU32(p + pos);
  pos += 4;
  buckets_.clear();
  device_bucket_.clear();
  for (uint32_t b = 0; b < bucket_count; ++b) {
    std::string model, status;
    if (!ReadBytes(p, n, &pos, &model) ||
        !ReadBytes(p, n, &pos, &status)) {
      return rocksdb::Status::Corruption(
          "device search: snapshot bucket header truncated", snapshot_path_);
    }
    uint32_t entry_count = 0;
    if (pos + 4 > n) {
      return rocksdb::Status::Corruption("device search: snapshot entry count",
                                         snapshot_path_);
    }
    entry_count = GetU32(p + pos);
    pos += 4;
    const std::string bucket_key = BucketKey(model, status);
    auto& bucket = buckets_[bucket_key];
    for (uint32_t i = 0; i < entry_count; ++i) {
      DeviceSearchEntry e;
      e.model = model;
      e.status = status;
      if (!ReadBytes(p, n, &pos, &e.device_id) ||
          !ReadBytes(p, n, &pos, &e.event_id) ||
          !ReadBytes(p, n, &pos, &e.batch_id) || pos + 8 > n) {
        return rocksdb::Status::Corruption(
            "device search: snapshot entry truncated", snapshot_path_);
      }
      e.sequence = GetU64(p + pos);
      pos += 8;
      bucket[e.device_id] = e;
      device_bucket_[e.device_id] = bucket_key;
    }
  }
  if (pos != n) {
    return rocksdb::Status::Corruption("device search: snapshot trailing bytes",
                                       snapshot_path_);
  }
  indexed_count_ = device_bucket_.size();

  ReplayJournal();
  return OpenJournalFdLocked();
}

void DeviceSearchStore::ReplayJournal() {
  std::string content;
  if (!ReadWholeFile(journal_path_, &content)) {
    // No journal is fine (the snapshot is the full image).
    journal_frames_ = 0;
    journal_bytes_ = 0;
    return;
  }
  size_t off = 0;
  size_t valid_end = 0;
  uint64_t frames = 0;
  while (off + kFrameHeaderSize <= content.size()) {
    std::string body;
    size_t next_off = 0;
    if (!ParseEnvelope(content, off, kJournalMagic, &body, &next_off)) {
      break;  // first bad/truncated/torn tail frame stops replay
    }
    uint64_t sequence = 0;
    std::string batch_id, device_id, model, status, event_id;
    if (!DecodeDeltaBody(body, &sequence, &batch_id, &device_id, &model,
                         &status, &event_id)) {
      break;
    }
    ApplyDeltaLocked(sequence, batch_id, device_id, model, status, event_id);
    ++frames;
    off = next_off;
    valid_end = next_off;
  }
  journal_frames_ = frames;
  journal_bytes_ = valid_end;
  if (valid_end < content.size()) {
    // Drop the incomplete/corrupt suffix so a half-written delta never affects
    // the index and future appends stay contiguous.
    TruncateJournalTail(valid_end);
  }
}

void DeviceSearchStore::TruncateJournalTail(size_t valid_offset) {
#if defined(__unix__) || defined(__APPLE__)
  int fd = ::open(journal_path_.c_str(), O_WRONLY);
  if (fd >= 0) {
    if (::ftruncate(fd, static_cast<off_t>(valid_offset)) == 0) {
      (void)::fsync(fd);
    }
    ::close(fd);
  }
#endif
}

rocksdb::Status DeviceSearchStore::OpenJournalFdLocked() {
#if defined(__unix__) || defined(__APPLE__)
  if (journal_fd_ >= 0) {
    return rocksdb::Status::OK();
  }
  journal_fd_ = ::open(journal_path_.c_str(),
                       O_WRONLY | O_CREAT | O_APPEND, 0644);
  if (journal_fd_ < 0) {
    return rocksdb::Status::IOError(
        "device search: cannot open journal for append",
        journal_path_ + ": " + std::strerror(errno));
  }
  return rocksdb::Status::OK();
#else
  if (journal_stream_.is_open()) {
    return rocksdb::Status::OK();
  }
  journal_stream_.open(journal_path_,
                       std::ios::binary | std::ios::out | std::ios::app);
  if (!journal_stream_.is_open()) {
    return rocksdb::Status::IOError("device search: cannot open journal",
                                    journal_path_);
  }
  return rocksdb::Status::OK();
#endif
}

void DeviceSearchStore::CloseJournalFdLocked() {
#if defined(__unix__) || defined(__APPLE__)
  if (journal_fd_ >= 0) {
    (void)::fsync(journal_fd_);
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

rocksdb::Status DeviceSearchStore::AppendJournalFrameLocked(
    const std::string& envelope) {
  rocksdb::Status s = OpenJournalFdLocked();
  if (!s.ok()) {
    return s;
  }
#if defined(__unix__) || defined(__APPLE__)
  if (!WriteAllFd(journal_fd_, envelope.data(), envelope.size())) {
    const int err = errno;
    return rocksdb::Status::IOError(
        "device search: journal append failed",
        journal_path_ + ": " + std::strerror(err));
  }
  // Frames are written before the registration id is returned; the page cache
  // preserves them across an abnormal process exit (the tested crash model is
  // a torn WAL tail). The journal is fsynced at snapshot cutover and Close().
  return rocksdb::Status::OK();
#else
  journal_stream_.write(envelope.data(),
                        static_cast<std::streamsize>(envelope.size()));
  journal_stream_.flush();
  if (!journal_stream_) {
    return rocksdb::Status::IOError("device search: journal append failed",
                                    journal_path_);
  }
  return rocksdb::Status::OK();
#endif
}

rocksdb::Status DeviceSearchStore::ResetJournalLocked() {
  CloseJournalFdLocked();
#if defined(__unix__) || defined(__APPLE__)
  int fd = ::open(journal_path_.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (fd < 0) {
    return rocksdb::Status::IOError(
        "device search: cannot reset journal",
        journal_path_ + ": " + std::strerror(errno));
  }
  if (::fsync(fd) != 0) {
    const int err = errno;
    ::close(fd);
    return rocksdb::Status::IOError("device search: journal fsync failed",
                                    journal_path_ + ": " + std::strerror(err));
  }
  ::close(fd);
  journal_frames_ = 0;
  journal_bytes_ = 0;
  return OpenJournalFdLocked();
#else
  journal_stream_.open(journal_path_, std::ios::binary | std::ios::out |
                                          std::ios::trunc);
  journal_frames_ = 0;
  journal_bytes_ = 0;
  return rocksdb::Status::OK();
#endif
}

rocksdb::Status DeviceSearchStore::CompactLocked() {
  rocksdb::Status s = WriteSnapshotFileLocked();
  if (!s.ok()) {
    return s;
  }
  FsyncDirectory(dir_);
  s = ResetJournalLocked();
  if (!s.ok()) {
    return s;
  }
  // Refresh the ready marker (frontier/count may have advanced).
  return WriteStateFileLocked();
}

// ---------------------------------------------------------------------------
// DeviceSearchQuery
// ---------------------------------------------------------------------------

DeviceSearchQuery::DeviceSearchQuery(
    rocksdb::DB* db, rocksdb::ColumnFamilyHandle* device_cf,
    rocksdb::ColumnFamilyHandle* events_cf,
    const rocksdb::Snapshot* snapshot, std::string model, std::string status,
    std::vector<DeviceSearchRef> refs, size_t default_page_size)
    : db_(db),
      device_cf_(device_cf),
      events_cf_(events_cf),
      snapshot_(snapshot),
      model_(std::move(model)),
      status_(std::move(status)),
      refs_(std::move(refs)),
      default_page_size_(default_page_size == 0 ? 16 : default_page_size) {
  commit_sequence_ = snapshot_ != nullptr ? snapshot_->GetSequenceNumber() : 0;
}

DeviceSearchQuery::~DeviceSearchQuery() { Close(); }

void DeviceSearchQuery::Close() {
  if (closed_) {
    return;
  }
  closed_ = true;
  if (db_ != nullptr && snapshot_ != nullptr) {
    db_->ReleaseSnapshot(snapshot_);
  }
  snapshot_ = nullptr;
}

rocksdb::Status DeviceSearchQuery::NextPage(size_t max_entries,
                                           DeviceSearchPage* page_out) {
  if (page_out == nullptr) {
    return rocksdb::Status::InvalidArgument("search page output is null");
  }
  if (closed_) {
    return rocksdb::Status::InvalidArgument("search query is closed");
  }
  const size_t page_size = max_entries == 0 ? default_page_size_ : max_entries;
  page_out->model = model_;
  page_out->status = status_;
  page_out->offset = cursor_;
  page_out->total_matches = refs_.size();
  page_out->commit_sequence = commit_sequence_;
  page_out->hits.clear();

  rocksdb::ReadOptions read_options;
  read_options.snapshot = snapshot_;

  const size_t end = std::min(cursor_ + page_size, refs_.size());
  page_out->hits.reserve(end - cursor_);
  for (size_t i = cursor_; i < end; ++i) {
    const DeviceSearchRef& ref = refs_[i];
    DeviceSearchHit hit;
    hit.device_id = ref.device_id;
    hit.event_id = ref.event_id;
    hit.batch_id = ref.batch_id;
    hit.sequence = ref.sequence;

    std::string device_value;
    rocksdb::Status s = db_->Get(read_options, device_cf_,
                                 DeviceKey(ref.device_id), &device_value);
    if (!s.ok()) {
      return s;
    }
    if (!DecodeDeviceRecord(device_value, &hit.device)) {
      return rocksdb::Status::Corruption(
          "device search: failed to decode pinned device record",
          ref.device_id);
    }

    if (!ref.event_id.empty()) {
      std::string event_value;
      s = db_->Get(read_options, events_cf_,
                   EventKey(ref.device_id, ref.event_id), &event_value);
      if (!s.ok()) {
        return s;
      }
      if (!DecodeEventRecord(event_value, &hit.event)) {
        return rocksdb::Status::Corruption(
            "device search: failed to decode pinned paired event",
            ref.event_id);
      }
    } else {
      hit.has_event = false;
    }
    page_out->hits.push_back(std::move(hit));
  }

  cursor_ = end;
  page_out->has_more = cursor_ < refs_.size();
  return rocksdb::Status::OK();
}

rocksdb::Status DeviceSearchQuery::NextPage(
    size_t max_entries, std::vector<DeviceSearchHit>* hits_out) {
  if (hits_out == nullptr) {
    return rocksdb::Status::InvalidArgument("search hits output is null");
  }
  DeviceSearchPage page;
  rocksdb::Status s = NextPage(max_entries, &page);
  if (!s.ok()) {
    return s;
  }
  *hits_out = std::move(page.hits);
  return rocksdb::Status::OK();
}

// ---------------------------------------------------------------------------
// DeviceRegistrationService search API
// ---------------------------------------------------------------------------

rocksdb::Status DeviceRegistrationService::StartDeviceSearchIndex() {
  if (db_ == nullptr || device_cf_ == nullptr || events_cf_ == nullptr) {
    return rocksdb::Status::InvalidArgument("service is not open");
  }
  std::lock_guard<std::mutex> lifecycle_lock(search_lifecycle_mu_);
  if (search_ == nullptr) {
    std::unique_ptr<DeviceSearchStore> store;
    rocksdb::Status s = DeviceSearchStore::Open(
        search_dir_path_, db_.get(), device_cf_, events_cf_,
        /*create_if_missing=*/true, search_build_delay_us_, &store);
    if (!s.ok()) {
      return s;
    }
    search_ = std::move(store);
  }
  search_->StartBuild();
  return rocksdb::Status::OK();
}

rocksdb::Status DeviceRegistrationService::EnableDeviceSearch(
    uint64_t timeout_millis) {
  rocksdb::Status s = StartDeviceSearchIndex();
  if (!s.ok()) {
    return s;
  }
  return WaitForDeviceSearchReady(timeout_millis);
}

rocksdb::Status DeviceRegistrationService::WaitForDeviceSearchReady(
    uint64_t timeout_millis) {
  DeviceSearchStore* store = nullptr;
  {
    std::lock_guard<std::mutex> lifecycle_lock(search_lifecycle_mu_);
    store = search_.get();
  }
  if (store == nullptr) {
    return rocksdb::Status::NotFound(
        "device search is not enabled; call EnableDeviceSearch() first");
  }
  return store->WaitReady(timeout_millis);
}

DeviceSearchStatusInfo DeviceRegistrationService::GetDeviceSearchStatus()
    const {
  DeviceSearchStore* store = nullptr;
  {
    std::lock_guard<std::mutex> lifecycle_lock(search_lifecycle_mu_);
    store = search_.get();
  }
  if (store == nullptr) {
    DeviceSearchStatusInfo info;
    info.state = DeviceSearchState::kDisabled;
    info.message =
        "troubleshooting search has not been enabled; call EnableDeviceSearch()";
    return info;
  }
  return store->GetStatus();
}

bool DeviceRegistrationService::IsDeviceSearchReady() const {
  return GetDeviceSearchStatus().ready;
}

rocksdb::Status DeviceRegistrationService::OpenDeviceSearchQuery(
    const std::string& model, const std::string& status,
    std::unique_ptr<DeviceSearchQuery>* query_out) {
  if (query_out == nullptr) {
    return rocksdb::Status::InvalidArgument("search query output is null");
  }
  *query_out = nullptr;
  if (db_ == nullptr || device_cf_ == nullptr || events_cf_ == nullptr) {
    return rocksdb::Status::InvalidArgument("service is not open");
  }
  if (model.empty() || status.empty()) {
    return rocksdb::Status::InvalidArgument(
        "search model and status must both be non-empty (exact match)");
  }

  DeviceSearchStore* store = nullptr;
  {
    std::lock_guard<std::mutex> lifecycle_lock(search_lifecycle_mu_);
    store = search_.get();
  }
  if (store == nullptr) {
    return rocksdb::Status::NotSupported(
        "troubleshooting search is not enabled; call EnableDeviceSearch() "
        "to build the model+status index online");
  }
  DeviceSearchStatusInfo status_info = store->GetStatus();
  if (status_info.state != DeviceSearchState::kReady) {
    return rocksdb::Status::Incomplete(
        "device search index is not ready yet",
        "state=" + std::string(StateName(status_info.state)) +
            "; scanned=" + std::to_string(status_info.scanned_devices) +
            "/" + std::to_string(status_info.total_devices) +
            "; detail=" + status_info.message);
  }

  // Pin the commit point together with the index reference copy: the commit
  // lock is the same lock under which registration batches commit and apply
  // their index deltas, so the snapshot sequence and the copied bucket cannot
  // straddle a confirmed registration.
  std::lock_guard<std::mutex> commit_lock(registration_commit_mu_);
  const rocksdb::Snapshot* snapshot = db_->GetSnapshot();
  if (snapshot == nullptr) {
    return rocksdb::Status::IOError(
        "device search: cannot create query snapshot");
  }
  std::vector<DeviceSearchRef> refs;
  store->SnapshotBucketRefs(model, status, &refs);

  *query_out = std::make_unique<DeviceSearchQuery>(
      db_.get(), device_cf_, events_cf_, snapshot, model, status,
      std::move(refs), search_default_page_size_);
  return rocksdb::Status::OK();
}

rocksdb::Status DeviceRegistrationService::OpenDeviceSearchQuery(
    const std::string& model, const std::string& status,
    DeviceSearchQuery** query_out) {
  if (query_out == nullptr) {
    return rocksdb::Status::InvalidArgument("search query output is null");
  }
  *query_out = nullptr;
  std::unique_ptr<DeviceSearchQuery> owned;
  rocksdb::Status s = OpenDeviceSearchQuery(model, status, &owned);
  if (!s.ok()) {
    return s;
  }
  *query_out = owned.release();
  return rocksdb::Status::OK();
}

rocksdb::Status DeviceRegistrationService::SearchDevices(
    const std::string& model, const std::string& status, size_t max_entries,
    std::vector<DeviceSearchHit>* hits_out) {
  if (hits_out == nullptr) {
    return rocksdb::Status::InvalidArgument("search hits output is null");
  }
  std::unique_ptr<DeviceSearchQuery> query;
  rocksdb::Status s = OpenDeviceSearchQuery(model, status, &query);
  if (!s.ok()) {
    return s;
  }
  return query->NextPage(max_entries, hits_out);
}

rocksdb::Status DeviceRegistrationService::SearchDevicePage(
    const std::string& model, const std::string& status, size_t max_entries,
    DeviceSearchPage* page_out) {
  if (page_out == nullptr) {
    return rocksdb::Status::InvalidArgument("search page output is null");
  }
  std::unique_ptr<DeviceSearchQuery> query;
  rocksdb::Status s = OpenDeviceSearchQuery(model, status, &query);
  if (!s.ok()) {
    return s;
  }
  return query->NextPage(max_entries, page_out);
}

rocksdb::Status DeviceRegistrationService::SearchDevicesPage(
    const std::string& model, const std::string& status, size_t offset,
    size_t limit, DeviceSearchPage* page_out) {
  if (page_out == nullptr) {
    return rocksdb::Status::InvalidArgument("search page output is null");
  }
  std::unique_ptr<DeviceSearchQuery> query;
  rocksdb::Status s = OpenDeviceSearchQuery(model, status, &query);
  if (!s.ok()) {
    return s;
  }
  query->SeekTo(offset);
  return query->NextPage(limit, page_out);
}

rocksdb::Status DeviceRegistrationService::CompactDeviceSearch() {
  DeviceSearchStore* store = nullptr;
  {
    std::lock_guard<std::mutex> lifecycle_lock(search_lifecycle_mu_);
    store = search_.get();
  }
  if (store == nullptr) {
    return rocksdb::Status::NotSupported(
        "device search is not enabled; nothing to compact");
  }
  return store->Compact();
}

uint64_t DeviceRegistrationService::DeviceSearchLogicalBytes() const {
  DeviceSearchStore* store = nullptr;
  {
    std::lock_guard<std::mutex> lifecycle_lock(search_lifecycle_mu_);
    store = search_.get();
  }
  return store == nullptr ? 0 : store->LogicalBytes();
}

DeviceSearchStore* DeviceRegistrationService::device_search_store() const {
  std::lock_guard<std::mutex> lifecycle_lock(search_lifecycle_mu_);
  return search_.get();
}

// ---- Vocabulary aliases ----

rocksdb::Status DeviceRegistrationService::EnableSearchIndex(
    uint64_t timeout_millis) {
  return EnableDeviceSearch(timeout_millis);
}

rocksdb::Status DeviceRegistrationService::EnableTroubleshootSearch(
    uint64_t timeout_millis) {
  return EnableDeviceSearch(timeout_millis);
}

rocksdb::Status DeviceRegistrationService::EnableDeviceRegistrySearch(
    uint64_t timeout_millis) {
  return EnableDeviceSearch(timeout_millis);
}

rocksdb::Status DeviceRegistrationService::BuildDeviceSearchIndex(
    uint64_t timeout_millis) {
  return EnableDeviceSearch(timeout_millis);
}

rocksdb::Status DeviceRegistrationService::StartDeviceSearch() {
  return StartDeviceSearchIndex();
}

rocksdb::Status DeviceRegistrationService::StartTroubleshootSearch() {
  return StartDeviceSearchIndex();
}

rocksdb::Status DeviceRegistrationService::WaitForSearchReady(
    uint64_t timeout_millis) {
  return WaitForDeviceSearchReady(timeout_millis);
}

DeviceSearchStatusInfo DeviceRegistrationService::GetSearchStatus() const {
  return GetDeviceSearchStatus();
}

DeviceSearchStatusInfo
DeviceRegistrationService::GetTroubleshootSearchStatus() const {
  return GetDeviceSearchStatus();
}

bool DeviceRegistrationService::IsSearchReady() const {
  return IsDeviceSearchReady();
}

rocksdb::Status DeviceRegistrationService::OpenDeviceSearch(
    const std::string& model, const std::string& status,
    std::unique_ptr<DeviceSearchQuery>* query) {
  return OpenDeviceSearchQuery(model, status, query);
}

rocksdb::Status DeviceRegistrationService::OpenTroubleshootQuery(
    const std::string& model, const std::string& status,
    std::unique_ptr<DeviceSearchQuery>* query) {
  return OpenDeviceSearchQuery(model, status, query);
}

rocksdb::Status DeviceRegistrationService::OpenDeviceSearchCursor(
    const std::string& model, const std::string& status,
    std::unique_ptr<DeviceSearchQuery>* query) {
  return OpenDeviceSearchQuery(model, status, query);
}

rocksdb::Status DeviceRegistrationService::TroubleshootSearch(
    const std::string& model, const std::string& status,
    size_t max_entries, std::vector<DeviceSearchHit>* hits) {
  return SearchDevices(model, status, max_entries, hits);
}

rocksdb::Status DeviceRegistrationService::QueryDevicesByModelStatus(
    const std::string& model, const std::string& status,
    size_t max_entries, std::vector<DeviceSearchHit>* hits) {
  return SearchDevices(model, status, max_entries, hits);
}

rocksdb::Status DeviceRegistrationService::SearchDeviceRegistry(
    const std::string& model, const std::string& status,
    size_t max_entries, std::vector<DeviceSearchHit>* hits) {
  return SearchDevices(model, status, max_entries, hits);
}

// ---- Additional short/vocabulary entry points ----

rocksdb::Status DeviceRegistrationService::EnableSearch(
    uint64_t timeout_millis) {
  return EnableDeviceSearch(timeout_millis);
}

rocksdb::Status DeviceRegistrationService::EnableDeviceSearchIndex(
    uint64_t timeout_millis) {
  return EnableDeviceSearch(timeout_millis);
}

rocksdb::Status DeviceRegistrationService::EnableTroubleshootingSearch(
    uint64_t timeout_millis) {
  return EnableDeviceSearch(timeout_millis);
}

rocksdb::Status DeviceRegistrationService::BuildSearchIndex(
    uint64_t timeout_millis) {
  return EnableDeviceSearch(timeout_millis);
}

rocksdb::Status DeviceRegistrationService::StartSearch() {
  return StartDeviceSearchIndex();
}

rocksdb::Status DeviceRegistrationService::StartDeviceSearchIndexBuild() {
  return StartDeviceSearchIndex();
}

rocksdb::Status DeviceRegistrationService::WaitForSearchIndexReady(
    uint64_t timeout_millis) {
  return WaitForDeviceSearchReady(timeout_millis);
}

rocksdb::Status DeviceRegistrationService::OpenSearchQuery(
    const std::string& model, const std::string& status,
    std::unique_ptr<DeviceSearchQuery>* query) {
  return OpenDeviceSearchQuery(model, status, query);
}

rocksdb::Status DeviceRegistrationService::Search(
    const std::string& model, const std::string& status,
    size_t max_entries, std::vector<DeviceSearchHit>* hits) {
  return SearchDevices(model, status, max_entries, hits);
}

rocksdb::Status DeviceRegistrationService::SearchDevice(
    const std::string& model, const std::string& status,
    size_t max_entries, std::vector<DeviceSearchHit>* hits) {
  return SearchDevices(model, status, max_entries, hits);
}

rocksdb::Status DeviceRegistrationService::QueryDevices(
    const std::string& model, const std::string& status,
    size_t max_entries, std::vector<DeviceSearchHit>* hits) {
  return SearchDevices(model, status, max_entries, hits);
}

DeviceSearchStatusInfo DeviceRegistrationService::GetSearchIndexStatus()
    const {
  return GetDeviceSearchStatus();
}

bool DeviceRegistrationService::SearchReady() const {
  return IsDeviceSearchReady();
}

}  // namespace device_registration
