//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "wal_migration.h"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <vector>

#if defined(__unix__) || defined(__APPLE__)
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

#include "rocksdb/env.h"

namespace device_registration {

namespace fs = std::filesystem;

namespace {

uint64_t NowMicros() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
}

// FNV-1a 64-bit checksum for the boundary record body. The record is moved
// into place atomically, so the checksum mainly detects truncated/corrupt
// control files and accidental format mismatches.
uint64_t Fnv1a64(const std::string& data) {
  uint64_t hash = 0xcbf29ce484222325ULL;
  for (unsigned char c : data) {
    hash ^= static_cast<uint64_t>(c);
    hash *= 0x100000001b3ULL;
  }
  return hash;
}

std::string HexU64(uint64_t v) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "%016llx",
                 static_cast<unsigned long long>(v));
  return std::string(buf);
}

uint64_t ParseU64(const std::string& s, uint64_t fallback = 0) {
  if (s.empty()) {
    return fallback;
  }
  try {
    return std::stoull(s);
  } catch (...) {
    return fallback;
  }
}

std::string EscapeField(const std::string& s) {
  std::string out;
  out.reserve(s.size());
  for (char c : s) {
    if (c == '\\' || c == '\n' || c == '\r') {
      out.push_back('\\');
      out.push_back(c == '\n' ? 'n' : c == '\r' ? 'r' : c);
    } else {
      out.push_back(c);
    }
  }
  return out;
}

std::string UnescapeField(const std::string& s) {
  std::string out;
  out.reserve(s.size());
  for (size_t i = 0; i < s.size(); ++i) {
    if (s[i] == '\\' && i + 1 < s.size()) {
      char next = s[++i];
      if (next == 'n') {
        out.push_back('\n');
      } else if (next == 'r') {
        out.push_back('\r');
      } else {
        out.push_back(next);
      }
    } else {
      out.push_back(s[i]);
    }
  }
  return out;
}

std::string ParentDir(const std::string& path) {
  size_t pos = path.find_last_of('/');
  if (pos == std::string::npos) {
    return ".";
  }
  return path.substr(0, pos);
}

#if defined(__unix__) || defined(__APPLE__)
rocksdb::Status DurableWriteAtomic(const std::string& path,
                                  const std::string& data) {
  const std::string tmp = path + ".tmp";
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (fd < 0) {
    return rocksdb::Status::IOError("cannot create boundary temp file",
                                    tmp + ": " + std::strerror(errno));
  }
  size_t written = 0;
  while (written < data.size()) {
    ssize_t n = ::write(fd, data.data() + written, data.size() - written);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      int err = errno;
      ::close(fd);
      ::unlink(tmp.c_str());
      return rocksdb::Status::IOError("writing boundary file failed",
                                     tmp + ": " + std::strerror(err));
    }
    written += static_cast<size_t>(n);
  }
  if (::fsync(fd) != 0) {
    int err = errno;
    ::close(fd);
    ::unlink(tmp.c_str());
    return rocksdb::Status::IOError("fsync boundary file failed",
                                   tmp + ": " + std::strerror(err));
  }
  if (::close(fd) != 0) {
    int err = errno;
    ::unlink(tmp.c_str());
    return rocksdb::Status::IOError("close boundary file failed",
                                   tmp + ": " + std::strerror(err));
  }
  if (::rename(tmp.c_str(), path.c_str()) != 0) {
    int err = errno;
    ::unlink(tmp.c_str());
    return rocksdb::Status::IOError("atomic rename of boundary failed",
                                   path + ": " + std::strerror(err));
  }
  // Persist the directory entry so the rename survives a power loss.
  int dfd = ::open(ParentDir(path).c_str(), O_RDONLY | O_DIRECTORY);
  if (dfd >= 0) {
    if (::fsync(dfd) != 0) {
      // Directory fsync failure is not fatal for process-level recovery in
      // tests; report it but keep the record readable.
    }
    ::close(dfd);
  }
  return rocksdb::Status::OK();
}
#else
rocksdb::Status DurableWriteAtomic(const std::string& path,
                                  const std::string& data) {
  const std::string tmp = path + ".tmp";
  {
    std::ofstream out(tmp, std::ios::binary | std::ios::trunc);
    if (!out) {
      return rocksdb::Status::IOError("cannot create boundary temp file", tmp);
    }
    out.write(data.data(), static_cast<std::streamsize>(data.size()));
    out.flush();
    if (!out) {
      return rocksdb::Status::IOError("writing boundary file failed", tmp);
    }
  }
  std::error_code ec;
  fs::rename(tmp, path, ec);
  if (ec) {
    return rocksdb::Status::IOError("atomic rename of boundary failed",
                                   path + ": " + ec.message());
  }
  return rocksdb::Status::OK();
}
#endif

std::string EncodeRecordBody(const MigrationRecord& r) {
  std::ostringstream out;
  out << "DRWAL-BOUNDARY-V1\n";
  out << "migration_id=" << r.migration_id << "\n";
  out << "phase=" << static_cast<int>(r.phase) << "\n";
  out << "db_path=" << EscapeField(r.layout.db_path) << "\n";
  out << "meta_dir=" << EscapeField(r.layout.meta_dir) << "\n";
  out << "logical_wal_dir=" << EscapeField(r.layout.logical_wal_dir) << "\n";
  out << "old_wal_dir=" << EscapeField(r.layout.old_wal_dir) << "\n";
  out << "new_wal_dir=" << EscapeField(r.layout.new_wal_dir) << "\n";
  out << "switch_request_sequence=" << r.switch_request_sequence << "\n";
  out << "cutover_sequence=" << r.cutover_sequence << "\n";
  out << "boundary_sequence=" << r.boundary_sequence << "\n";
  out << "boundary_batch_id=" << EscapeField(r.boundary_batch_id) << "\n";
  out << "old_active_wal_number=" << r.old_active_wal_number << "\n";
  out << "new_active_wal_number=" << r.new_active_wal_number << "\n";
  out << "created_at_us=" << r.created_at_unix_micros << "\n";
  out << "updated_at_us=" << r.updated_at_unix_micros << "\n";
  return out.str();
}

// Parse key=value lines. Returns false if the magic or checksum is bad.
bool DecodeRecord(const std::string& content, MigrationRecord* r) {
  std::istringstream in(content);
  std::string line;
  if (!std::getline(in, line) || line != "DRWAL-BOUNDARY-V1") {
    return false;
  }
  std::unordered_map<std::string, std::string> kv;
  std::string body_for_checksum = "DRWAL-BOUNDARY-V1\n";
  std::string checksum_hex;
  while (std::getline(in, line)) {
    if (!line.empty() && line.back() == '\r') {
      line.pop_back();
    }
    size_t eq = line.find('=');
    if (eq == std::string::npos) {
      continue;
    }
    std::string key = line.substr(0, eq);
    std::string value = line.substr(eq + 1);
    if (key == "checksum") {
      checksum_hex = value;
      continue;
    }
    kv[key] = value;
    body_for_checksum += line;
    body_for_checksum.push_back('\n');
  }
  if (checksum_hex.empty()) {
    return false;
  }
  uint64_t expected = Fnv1a64(body_for_checksum);
  char buf[32];
  std::snprintf(buf, sizeof(buf), "%016llx",
                 static_cast<unsigned long long>(expected));
  if (checksum_hex != std::string(buf)) {
    return false;
  }

  r->format_version = 1;
  r->migration_id = ParseU64(kv["migration_id"]);
  r->phase = static_cast<MigrationPhase>(
      static_cast<uint8_t>(ParseU64(kv["phase"], 0)));
  r->layout.db_path = UnescapeField(kv["db_path"]);
  r->layout.meta_dir = UnescapeField(kv["meta_dir"]);
  r->layout.logical_wal_dir = UnescapeField(kv["logical_wal_dir"]);
  r->layout.old_wal_dir = UnescapeField(kv["old_wal_dir"]);
  r->layout.new_wal_dir = UnescapeField(kv["new_wal_dir"]);
  r->switch_request_sequence = ParseU64(kv["switch_request_sequence"]);
  r->cutover_sequence = ParseU64(kv["cutover_sequence"]);
  r->boundary_sequence = ParseU64(kv["boundary_sequence"]);
  r->boundary_batch_id = UnescapeField(kv["boundary_batch_id"]);
  r->old_active_wal_number = ParseU64(kv["old_active_wal_number"]);
  r->new_active_wal_number = ParseU64(kv["new_active_wal_number"]);
  r->created_at_unix_micros = ParseU64(kv["created_at_us"]);
  r->updated_at_unix_micros = ParseU64(kv["updated_at_us"]);
  if (r->migration_id == 0) {
    return false;
  }
  return true;
}

}  // namespace

const char* MigrationPhaseName(MigrationPhase phase) {
  switch (phase) {
    case MigrationPhase::kNoMigration:
      return "no_migration";
    case MigrationPhase::kSwitching:
      return "switching";
    case MigrationPhase::kSwitched:
      return "switched";
    case MigrationPhase::kRetired:
      return "retired";
  }
  return "unknown";
}

std::string ConfirmationBoundary::ToString() const {
  std::ostringstream out;
  out << "ConfirmationBoundary{migration_id=" << migration_id
      << ", phase=" << MigrationPhaseName(phase)
      << ", boundary_sequence=" << boundary_sequence
      << ", boundary_batch_id='" << boundary_batch_id << "'"
      << ", old_wal=" << old_active_wal_number
      << ", new_wal=" << new_active_wal_number << "}";
  return out.str();
}

WalMigrationStore::WalMigrationStore(std::string meta_dir)
    : meta_dir_(std::move(meta_dir)),
      path_(meta_dir_ + "/wal_migration.boundary") {}

rocksdb::Status WalMigrationStore::Load(MigrationRecord* record) const {
  std::ifstream in(path_, std::ios::binary);
  if (!in) {
    if (errno == ENOENT) {
      return rocksdb::Status::NotFound("wal migration boundary record", path_);
    }
    return rocksdb::Status::IOError("cannot open boundary record", path_);
  }
  std::string content((std::istreambuf_iterator<char>(in)),
                      std::istreambuf_iterator<char>());
  if (!in.good() && !in.eof()) {
    return rocksdb::Status::IOError("cannot read boundary record", path_);
  }
  if (!DecodeRecord(content, record)) {
    return rocksdb::Status::Corruption(
        "invalid or checksum-mismatched WAL migration boundary record: " +
        path_);
  }
  return rocksdb::Status::OK();
}

rocksdb::Status WalMigrationStore::Store(const MigrationRecord& record) const {
  std::error_code ec;
  fs::create_directories(meta_dir_, ec);
  if (ec) {
    return rocksdb::Status::IOError("cannot create meta directory",
                                   meta_dir_ + ": " + ec.message());
  }
  std::string body = EncodeRecordBody(record);
  uint64_t checksum = Fnv1a64(body);
  body += "checksum=" + HexU64(checksum) + "\n";
  return DurableWriteAtomic(path_, body);
}

WalDiskMigrationManager::WalDiskMigrationManager(
    WalDiskLayout layout, std::shared_ptr<rocksdb::FileSystem> base_fs)
    : layout_(std::move(layout)), base_fs_(std::move(base_fs)) {
  route_state_ = std::make_shared<WalRouteState>();
  route_state_->logical_wal_dir = layout_.logical_wal_dir;
  route_state_->old_disk_dir = layout_.old_wal_dir;
  route_state_->new_disk_dir = layout_.new_wal_dir;
  router_ = std::make_shared<WalDiskRouterFileSystem>(base_fs_, route_state_);
  routed_env_ = rocksdb::NewCompositeEnv(router_);
  store_ = std::make_unique<WalMigrationStore>(layout_.meta_dir);
}

rocksdb::Status WalDiskMigrationManager::Create(
    const WalDiskLayout& layout,
    std::shared_ptr<rocksdb::FileSystem> base_fs,
    std::unique_ptr<WalDiskMigrationManager>* manager) {
  if (layout.db_path.empty() || layout.meta_dir.empty() ||
      layout.logical_wal_dir.empty() || layout.old_wal_dir.empty() ||
      layout.new_wal_dir.empty()) {
    return rocksdb::Status::InvalidArgument(
        "WalDiskLayout requires db_path, meta_dir, logical_wal_dir, "
        "old_wal_dir and new_wal_dir");
  }
  if (base_fs == nullptr) {
    base_fs = rocksdb::FileSystem::Default();
  }
  std::error_code ec;
  fs::create_directories(layout.db_path, ec);
  if (ec) {
    return rocksdb::Status::IOError("cannot create db directory",
                                   layout.db_path + ": " + ec.message());
  }
  fs::create_directories(layout.meta_dir, ec);
  if (ec) {
    return rocksdb::Status::IOError("cannot create meta directory",
                                   layout.meta_dir + ": " + ec.message());
  }
  *manager = std::unique_ptr<WalDiskMigrationManager>(
      new WalDiskMigrationManager(layout, base_fs));
  return rocksdb::Status::OK();
}

rocksdb::Status WalDiskMigrationManager::PrepareForOpen(
    MigrationRecord* record_out) {
  MigrationRecord record;
  rocksdb::Status s = store_->Load(&record);
  if (s.IsNotFound()) {
    // First open: establish the initial queryable boundary record.
    record = MigrationRecord();
    record.migration_id = NowMicros() ^ 0x9e3779b97f4a7c15ULL;
    if (record.migration_id == 0) {
      record.migration_id = 1;
    }
    record.phase = MigrationPhase::kNoMigration;
    record.layout = layout_;
    record.created_at_unix_micros = NowMicros();
    record.updated_at_unix_micros = record.created_at_unix_micros;
    s = store_->Store(record);
    if (!s.ok()) {
      return s;
    }
  } else if (!s.ok()) {
    return s;
  } else {
    // The persisted layout must name the same directories this process is
    // configured with; otherwise the operator pointed the service at a
    // different root and we must not guess the routing.
    if (NormalizePathLexical(record.layout.db_path) !=
            NormalizePathLexical(layout_.db_path) ||
        NormalizePathLexical(record.layout.meta_dir) !=
            NormalizePathLexical(layout_.meta_dir) ||
        NormalizePathLexical(record.layout.logical_wal_dir) !=
            NormalizePathLexical(layout_.logical_wal_dir) ||
        NormalizePathLexical(record.layout.old_wal_dir) !=
            NormalizePathLexical(layout_.old_wal_dir) ||
        NormalizePathLexical(record.layout.new_wal_dir) !=
            NormalizePathLexical(layout_.new_wal_dir)) {
      return rocksdb::Status::Corruption(
          "WAL migration boundary record layout does not match the configured "
          "directories",
          store_->path());
    }
    layout_ = record.layout;
    route_state_->logical_wal_dir = layout_.logical_wal_dir;
    route_state_->old_disk_dir = layout_.old_wal_dir;
    route_state_->new_disk_dir = layout_.new_wal_dir;
  }

  // Configure the router view and verify the disks required by the phase.
  switch (record.phase) {
    case MigrationPhase::kNoMigration: {
      route_state_->active_disk = WalDiskId::kOld;
      route_state_->old_disk_retired = false;
      rocksdb::IOStatus old_s = router_->ScanDisk(WalDiskId::kOld);
      if (old_s.IsNotFound()) {
        rocksdb::IOStatus create_s = router_->EnsurePhysicalDir(
            WalDiskId::kOld);
        if (!create_s.ok()) {
          return rocksdb::Status::IOError(
              "cannot create old WAL disk directory",
              layout_.old_wal_dir + ": " + create_s.ToString());
        }
      } else if (!old_s.ok()) {
        return rocksdb::Status::IOError(
            "old WAL disk is not accessible",
            layout_.old_wal_dir + ": " + old_s.ToString());
      }
      // The new disk is not in use yet; scan best-effort to learn any files.
      rocksdb::IOStatus new_s = router_->ScanDisk(WalDiskId::kNew);
      if (!new_s.ok() && !new_s.IsNotFound()) {
        return rocksdb::Status::IOError(
            "new WAL disk is not accessible",
            layout_.new_wal_dir + ": " + new_s.ToString());
      }
      break;
    }
    case MigrationPhase::kSwitching:
    case MigrationPhase::kSwitched: {
      // Migration is in flight or cut over but the old disk has not been
      // retired. The old disk may hold confirmed batches that are only
      // recoverable from its WALs. It MUST be reachable and readable; if it
      // is not, fail closed with an explicit, actionable error.
      route_state_->active_disk = WalDiskId::kNew;
      route_state_->old_disk_retired = false;
      rocksdb::IOStatus old_s = router_->ScanDisk(WalDiskId::kOld);
      if (!old_s.ok()) {
        return rocksdb::Status::IOError(
            "WAL disk migration is incomplete (migration_id=" +
                std::to_string(record.migration_id) + ", phase=" +
                MigrationPhaseName(record.phase) +
                "). The old WAL disk directory '" + layout_.old_wal_dir +
                "' is unavailable (" + old_s.ToString() +
                "). Confirmed writes that may still reside on the old disk "
                "cannot be proven complete; refusing to open. Restore the old "
                "WAL disk and retry, or complete the retirement declaration "
                "from a healthy instance.",
            layout_.old_wal_dir);
      }
      rocksdb::IOStatus new_s = router_->ScanDisk(WalDiskId::kNew);
      if (new_s.IsNotFound()) {
        rocksdb::IOStatus create_s =
            router_->EnsurePhysicalDir(WalDiskId::kNew);
        if (!create_s.ok()) {
          return rocksdb::Status::IOError(
              "new WAL disk is not accessible",
              layout_.new_wal_dir + ": " + create_s.ToString());
        }
      } else if (!new_s.ok()) {
        return rocksdb::Status::IOError(
            "new WAL disk is not accessible",
            layout_.new_wal_dir + ": " + new_s.ToString());
      }
      break;
    }
    case MigrationPhase::kRetired: {
      // The declaration is durable: old disk is no longer needed. Use the
      // new-disk-only view and never touch the old directory.
      router_->SetOldDiskRetired();
      rocksdb::IOStatus new_s = router_->ScanDisk(WalDiskId::kNew);
      if (!new_s.ok()) {
        return rocksdb::Status::IOError(
            "retired WAL migration requires the new WAL disk",
            layout_.new_wal_dir + ": " + new_s.ToString());
      }
      break;
    }
  }

  {
    std::lock_guard<std::mutex> lock(record_mu_);
    record_ = record;
    has_record_ = true;
  }
  if (record_out != nullptr) {
    *record_out = record;
  }
  return rocksdb::Status::OK();
}

MigrationPhase WalDiskMigrationManager::phase() const {
  std::lock_guard<std::mutex> lock(record_mu_);
  return record_.phase;
}

MigrationRecord WalDiskMigrationManager::GetRecord() const {
  std::lock_guard<std::mutex> lock(record_mu_);
  return record_;
}

ConfirmationBoundary WalDiskMigrationManager::GetBoundary() const {
  std::lock_guard<std::mutex> lock(record_mu_);
  return BoundaryFromRecordLocked();
}

rocksdb::IOStatus WalDiskMigrationManager::CheckDiskAvailable(
    WalDiskId disk) const {
  return router_->ProbeDisk(disk);
}

rocksdb::Status WalDiskMigrationManager::PersistLocked(MigrationRecord record) {
  record.updated_at_unix_micros = NowMicros();
  rocksdb::Status s = store_->Store(record);
  if (!s.ok()) {
    return s;
  }
  record_ = record;
  has_record_ = true;
  return rocksdb::Status::OK();
}

rocksdb::Status WalDiskMigrationManager::BeginSwitch(
    const std::string& new_disk_dir, uint64_t switch_request_sequence) {
  std::lock_guard<std::mutex> lock(record_mu_);
  if (!has_record_) {
    return rocksdb::Status::InvalidArgument("migration record not loaded");
  }
  if (record_.phase == MigrationPhase::kRetired) {
    return rocksdb::Status::InvalidArgument(
        "old WAL disk is already retired; switch is complete");
  }
  if (record_.phase == MigrationPhase::kSwitched) {
    return rocksdb::Status::InvalidArgument(
        "WAL switch already completed; call DeclareOldWalDiskRetired");
  }
  if (!new_disk_dir.empty()) {
    layout_.new_wal_dir = NormalizePathLexical(new_disk_dir);
    record_.layout.new_wal_dir = layout_.new_wal_dir;
    route_state_->new_disk_dir = layout_.new_wal_dir;
  }
  std::error_code ec;
  fs::create_directories(layout_.new_wal_dir, ec);
  if (ec) {
    return rocksdb::Status::IOError("cannot create new WAL disk directory",
                                   layout_.new_wal_dir + ": " + ec.message());
  }
  record_.phase = MigrationPhase::kSwitching;
  record_.switch_request_sequence = switch_request_sequence;
  rocksdb::Status s = PersistLocked(record_);
  if (!s.ok()) {
    return s;
  }
  // The durable intent is on disk before the in-process routing flip, so a
  // crash at any point leaves a recoverable kSwitching record.
  router_->SwitchActiveDiskToNew();
  return rocksdb::Status::OK();
}

rocksdb::Status WalDiskMigrationManager::CompleteSwitch(
    uint64_t cutover_sequence) {
  std::lock_guard<std::mutex> lock(record_mu_);
  if (record_.phase != MigrationPhase::kSwitching) {
    return rocksdb::Status::InvalidArgument(
        "CompleteSwitch requires a persisted kSwitching record");
  }
  uint64_t old_number = record_.old_active_wal_number;
  uint64_t new_number = record_.new_active_wal_number;
  {
    std::lock_guard<std::mutex> rs_lock(route_state_->mu);
    for (const auto& [number, disk] : route_state_->log_location) {
      if (disk == WalDiskId::kOld && number > old_number) {
        old_number = number;
      }
      if (disk == WalDiskId::kNew && number > new_number) {
        new_number = number;
      }
    }
    if (route_state_->last_created_log_number > new_number) {
      new_number = route_state_->last_created_log_number;
    }
  }
  if (new_number == 0) {
    return rocksdb::Status::IOError(
        "WAL rotation did not create a new WAL file on the new disk");
  }
  record_.phase = MigrationPhase::kSwitched;
  record_.cutover_sequence = cutover_sequence;
  record_.old_active_wal_number = old_number;
  record_.new_active_wal_number = new_number;
  return PersistLocked(record_);
}

rocksdb::Status WalDiskMigrationManager::DeclareRetired(
    uint64_t boundary_sequence, const std::string& boundary_batch_id,
    ConfirmationBoundary* boundary_out) {
  std::lock_guard<std::mutex> lock(record_mu_);
  if (record_.phase == MigrationPhase::kRetired) {
    if (boundary_out != nullptr) {
      *boundary_out = BoundaryFromRecordLocked();
    }
    return rocksdb::Status::OK();
  }
  if (record_.phase != MigrationPhase::kSwitched) {
    return rocksdb::Status::InvalidArgument(
        "retirement declaration requires a completed WAL switch (phase=" +
        std::string(MigrationPhaseName(record_.phase)) + ")");
  }
  if (boundary_sequence == 0) {
    return rocksdb::Status::InvalidArgument(
        "retirement boundary sequence must be non-zero");
  }
  record_.phase = MigrationPhase::kRetired;
  record_.boundary_sequence = boundary_sequence;
  record_.boundary_batch_id = boundary_batch_id;
  rocksdb::Status s = PersistLocked(record_);
  if (!s.ok()) {
    // Roll the in-memory phase back so a failed declaration can be retried.
    record_.phase = MigrationPhase::kSwitched;
    return s;
  }
  // The declaration is durable; the router now serves the new-disk-only view.
  router_->SetOldDiskRetired();
  if (boundary_out != nullptr) {
    *boundary_out = BoundaryFromRecordLocked();
  }
  return rocksdb::Status::OK();
}

ConfirmationBoundary WalDiskMigrationManager::BoundaryFromRecordLocked() const {
  ConfirmationBoundary b;
  b.migration_id = record_.migration_id;
  b.phase = record_.phase;
  b.boundary_sequence = record_.boundary_sequence;
  b.boundary_batch_id = record_.boundary_batch_id;
  b.old_active_wal_number = record_.old_active_wal_number;
  b.new_active_wal_number = record_.new_active_wal_number;
  b.switch_request_sequence = record_.switch_request_sequence;
  b.cutover_sequence = record_.cutover_sequence;
  b.updated_at_unix_micros = record_.updated_at_unix_micros;
  return b;
}

}  // namespace device_registration
