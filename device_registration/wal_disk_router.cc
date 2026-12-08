//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#include "wal_disk_router.h"

#include <algorithm>
#include <cctype>
#include <cstdio>
#include <iterator>

namespace device_registration {

const char* WalDiskIdName(WalDiskId disk) {
  return disk == WalDiskId::kOld ? "old-wal-disk" : "new-wal-disk";
}

std::string NormalizePathLexical(const std::string& path) {
  if (path.empty()) {
    return path;
  }
  const bool absolute = path[0] == '/';
  std::vector<std::string> parts;
  size_t i = 0;
  while (i < path.size()) {
    while (i < path.size() && path[i] == '/') {
      ++i;
    }
    size_t start = i;
    while (i < path.size() && path[i] != '/') {
      ++i;
    }
    std::string part = path.substr(start, i - start);
    if (part.empty() || part == ".") {
      continue;
    }
    if (part == "..") {
      if (!parts.empty() && parts.back() != "..") {
        parts.pop_back();
      } else if (!absolute) {
        parts.push_back("..");
      }
      continue;
    }
    parts.push_back(std::move(part));
  }
  std::string out;
  if (absolute) {
    out.push_back('/');
  }
  for (size_t p = 0; p < parts.size(); ++p) {
    if (p > 0 || !absolute) {
      if (!out.empty() && out.back() != '/') {
        out.push_back('/');
      }
    }
    out += parts[p];
  }
  if (absolute && out.size() == 1) {
    return "/";
  }
  return out;
}

std::string BasenameOf(const std::string& path) {
  size_t pos = path.find_last_of('/');
  if (pos == std::string::npos) {
    return path;
  }
  return path.substr(pos + 1);
}

bool ParseWalFileName(const std::string& basename, uint64_t* number) {
  static const std::string kSuffix = ".log";
  if (basename.size() <= kSuffix.size() ||
      basename.compare(basename.size() - kSuffix.size(), kSuffix.size(),
                       kSuffix) != 0) {
    return false;
  }
  std::string num_part = basename.substr(0, basename.size() - kSuffix.size());
  if (num_part.empty()) {
    return false;
  }
  uint64_t value = 0;
  for (char c : num_part) {
    if (c < '0' || c > '9') {
      return false;
    }
    value = value * 10 + static_cast<uint64_t>(c - '0');
  }
  if (number != nullptr) {
    *number = value;
  }
  return true;
}

namespace {

std::string JoinPath(const std::string& dir, const std::string& name) {
  if (dir.empty()) {
    return name;
  }
  if (dir.back() == '/') {
    return dir + name;
  }
  return dir + "/" + name;
}

}  // namespace

RoutedDirectory::RoutedDirectory(std::shared_ptr<rocksdb::FileSystem> base_fs,
                                 std::shared_ptr<WalRouteState> state,
                                 std::string logical_name)
    : base_fs_(std::move(base_fs)),
      state_(std::move(state)),
      logical_name_(std::move(logical_name)) {}

rocksdb::IOStatus RoutedDirectory::Fsync(const rocksdb::IOOptions& options,
                                         rocksdb::IODebugContext* dbg) {
  std::vector<WalDiskId> disks;
  {
    std::lock_guard<std::mutex> lock(state_->mu);
    disks.push_back(state_->active_disk);
    if (!state_->old_disk_retired) {
      disks.insert(disks.begin(), WalDiskId::kOld);
    }
  }
  rocksdb::IOStatus last;
  for (WalDiskId disk : disks) {
    const std::string& dir =
        disk == WalDiskId::kOld ? state_->old_disk_dir : state_->new_disk_dir;
    std::unique_ptr<rocksdb::FSDirectory> physical_dir;
    rocksdb::IOStatus s =
        base_fs_->NewDirectory(dir, options, &physical_dir, dbg);
    if (!s.ok()) {
      last = s;
      continue;
    }
    s = physical_dir->Fsync(options, dbg);
    if (!s.ok()) {
      last = s;
    }
    physical_dir->Close(options, dbg).PermitUncheckedError();
  }
  return last;
}

rocksdb::IOStatus RoutedDirectory::FsyncWithDirOptions(
    const rocksdb::IOOptions& options, rocksdb::IODebugContext* dbg,
    const rocksdb::DirFsyncOptions& fsync_options) {
  return Fsync(options, dbg);
}

rocksdb::IOStatus RoutedDirectory::Close(const rocksdb::IOOptions& /*options*/,
                                         rocksdb::IODebugContext* /*dbg*/) {
  // This handle owns no long-lived physical directory handle: Fsync() opens
  // and closes physical directory handles per call.
  closed_ = true;
  return rocksdb::IOStatus::OK();
}

WalDiskRouterFileSystem::WalDiskRouterFileSystem(
    std::shared_ptr<rocksdb::FileSystem> base_fs,
    std::shared_ptr<WalRouteState> state)
    : FileSystemWrapper(base_fs),
      base_fs_(std::move(base_fs)),
      state_(std::move(state)) {
  state_->logical_wal_dir = NormalizePathLexical(state_->logical_wal_dir);
  state_->old_disk_dir = NormalizePathLexical(state_->old_disk_dir);
  state_->new_disk_dir = NormalizePathLexical(state_->new_disk_dir);
}

void WalDiskRouterFileSystem::SwitchActiveDiskToNew() {
  std::lock_guard<std::mutex> lock(state_->mu);
  state_->active_disk = WalDiskId::kNew;
}

void WalDiskRouterFileSystem::SetOldDiskRetired() {
  std::lock_guard<std::mutex> lock(state_->mu);
  state_->old_disk_retired = true;
  state_->active_disk = WalDiskId::kNew;
}

WalDiskId WalDiskRouterFileSystem::ActiveDisk() const {
  std::lock_guard<std::mutex> lock(state_->mu);
  return state_->active_disk;
}

bool WalDiskRouterFileSystem::OldDiskRetired() const {
  std::lock_guard<std::mutex> lock(state_->mu);
  return state_->old_disk_retired;
}

bool WalDiskRouterFileSystem::IsLogicalWalPath(const std::string& path,
                                                std::string* relative) const {
  const std::string normalized = NormalizePathLexical(path);
  const std::string& logical = state_->logical_wal_dir;
  if (normalized == logical) {
    if (relative != nullptr) {
      relative->clear();
    }
    return true;
  }
  if (normalized.size() > logical.size() + 1 &&
      normalized.compare(0, logical.size(), logical) == 0 &&
      normalized[logical.size()] == '/') {
    if (relative != nullptr) {
      *relative = normalized.substr(logical.size() + 1);
    }
    return true;
  }
  return false;
}

std::string WalDiskRouterFileSystem::RoutePath(
    const std::string& logical_path) const {
  std::string relative;
  if (!IsLogicalWalPath(logical_path, &relative)) {
    return logical_path;
  }
  if (relative.empty()) {
    // The logical directory itself: route to the active physical directory.
    WalDiskId disk = ActiveDisk();
    return disk == WalDiskId::kOld ? state_->old_disk_dir
                                   : state_->new_disk_dir;
  }
  const std::string basename = BasenameOf(relative);
  uint64_t number = 0;
  if (ParseWalFileName(basename, &number)) {
    WalDiskId disk = ResolveExistingLogDisk(number, basename);
    const std::string& physical_dir =
        disk == WalDiskId::kOld ? state_->old_disk_dir : state_->new_disk_dir;
    return JoinPath(physical_dir, basename);
  }
  // Non-WAL file inside the logical WAL tree (e.g. a trash entry): keep it
  // on the active disk.
  WalDiskId disk = ActiveDisk();
  const std::string& physical_dir =
      disk == WalDiskId::kOld ? state_->old_disk_dir : state_->new_disk_dir;
  return JoinPath(physical_dir, relative);
}

WalDiskId WalDiskRouterFileSystem::ResolveExistingLogDisk(
    uint64_t number, const std::string& basename) const {
  {
    std::lock_guard<std::mutex> lock(state_->mu);
    auto it = state_->log_location.find(number);
    if (it != state_->log_location.end()) {
      return it->second;
    }
    if (state_->old_disk_retired) {
      return WalDiskId::kNew;
    }
  }
  // Route table miss (e.g. a WAL created by a previous incarnation whose
  // scan did not cover it, or a file created through ReuseWritableFile):
  // probe the physical directories. The old disk is checked first because
  // pre-switch numbers are smaller; the result is cached.
  const rocksdb::IOOptions io_opts;
  rocksdb::IODebugContext* dbg = nullptr;
  const std::string old_path = JoinPath(state_->old_disk_dir, basename);
  if (target()->FileExists(old_path, io_opts, dbg).ok()) {
    std::lock_guard<std::mutex> lock(state_->mu);
    state_->log_location[number] = WalDiskId::kOld;
    return WalDiskId::kOld;
  }
  const std::string new_path = JoinPath(state_->new_disk_dir, basename);
  if (target()->FileExists(new_path, io_opts, dbg).ok()) {
    std::lock_guard<std::mutex> lock(state_->mu);
    state_->log_location[number] = WalDiskId::kNew;
    return WalDiskId::kNew;
  }
  // Neither exists yet (a file about to be created): use the active disk.
  return ActiveDisk();
}

rocksdb::IOStatus WalDiskRouterFileSystem::EnsurePhysicalDir(WalDiskId disk) {
  const std::string& dir =
      disk == WalDiskId::kOld ? state_->old_disk_dir : state_->new_disk_dir;
  return target()->CreateDirIfMissing(dir, rocksdb::IOOptions(), nullptr);
}

rocksdb::IOStatus WalDiskRouterFileSystem::ScanPhysicalDir(
    WalDiskId disk, std::vector<std::string>* names) {
  const std::string& dir =
      disk == WalDiskId::kOld ? state_->old_disk_dir : state_->new_disk_dir;
  rocksdb::IOOptions io_opts;
  io_opts.do_not_recurse = true;
  std::vector<std::string> children;
  rocksdb::IOStatus s = target()->GetChildren(dir, io_opts, &children, nullptr);
  if (!s.ok()) {
    return s;
  }
  std::lock_guard<std::mutex> lock(state_->mu);
  for (const std::string& name : children) {
    uint64_t number = 0;
    if (ParseWalFileName(name, &number)) {
      state_->log_location[number] = disk;
    }
    if (names != nullptr) {
      names->push_back(name);
    }
  }
  return rocksdb::IOStatus::OK();
}

rocksdb::IOStatus WalDiskRouterFileSystem::RebuildRouteTable() {
  std::vector<std::string> old_names;
  rocksdb::IOStatus old_s = ScanPhysicalDir(WalDiskId::kOld, &old_names);
  if (!old_s.ok() && !state_->old_disk_retired) {
    // The old disk is a required recovery source before retirement. Surface
    // the failure so the service can fail closed with an explicit error.
    return old_s;
  }
  if (state_->old_disk_retired) {
    old_s.PermitUncheckedError();
  }
  rocksdb::IOStatus new_s = ScanPhysicalDir(WalDiskId::kNew, nullptr);
  return new_s.ok() ? old_s : new_s;
}

rocksdb::IOStatus WalDiskRouterFileSystem::ProbeDisk(WalDiskId disk) {
  const std::string& dir =
      disk == WalDiskId::kOld ? state_->old_disk_dir : state_->new_disk_dir;
  rocksdb::IOOptions io_opts;
  rocksdb::IOStatus s = target()->CreateDirIfMissing(dir, io_opts, nullptr);
  if (!s.ok()) {
    return s;
  }
  std::vector<std::string> children;
  io_opts.do_not_recurse = true;
  return target()->GetChildren(dir, io_opts, &children, nullptr);
}

rocksdb::IOStatus WalDiskRouterFileSystem::ScanDisk(WalDiskId disk) {
  return ScanPhysicalDir(disk, nullptr);
}

rocksdb::IOStatus WalDiskRouterFileSystem::NewSequentialFile(
    const std::string& f, const rocksdb::FileOptions& file_opts,
    std::unique_ptr<rocksdb::FSSequentialFile>* r,
    rocksdb::IODebugContext* dbg) {
  return target()->NewSequentialFile(RoutePath(f), file_opts, r, dbg);
}

rocksdb::IOStatus WalDiskRouterFileSystem::NewRandomAccessFile(
    const std::string& f, const rocksdb::FileOptions& file_opts,
    std::unique_ptr<rocksdb::FSRandomAccessFile>* r,
    rocksdb::IODebugContext* dbg) {
  return target()->NewRandomAccessFile(RoutePath(f), file_opts, r, dbg);
}

rocksdb::IOStatus WalDiskRouterFileSystem::NewWritableFile(
    const std::string& f, const rocksdb::FileOptions& file_opts,
    std::unique_ptr<rocksdb::FSWritableFile>* r,
    rocksdb::IODebugContext* dbg) {
  std::string relative;
  if (!IsLogicalWalPath(f, &relative)) {
    return target()->NewWritableFile(f, file_opts, r, dbg);
  }
  const std::string basename = BasenameOf(relative);
  uint64_t number = 0;
  WalDiskId disk = ActiveDisk();
  if (ParseWalFileName(basename, &number)) {
    std::lock_guard<std::mutex> lock(state_->mu);
    state_->log_location[number] = disk;
    state_->last_created_log_number = number;
    ++state_->wal_create_count;
  }
  rocksdb::IOStatus dir_s = EnsurePhysicalDir(disk);
  if (!dir_s.ok()) {
    return dir_s;
  }
  const std::string physical = RoutePath(f);
  return target()->NewWritableFile(physical, file_opts, r, dbg);
}

rocksdb::IOStatus WalDiskRouterFileSystem::ReopenWritableFile(
    const std::string& fname, const rocksdb::FileOptions& file_opts,
    std::unique_ptr<rocksdb::FSWritableFile>* result,
    rocksdb::IODebugContext* dbg) {
  return target()->ReopenWritableFile(RoutePath(fname), file_opts, result, dbg);
}

rocksdb::IOStatus WalDiskRouterFileSystem::ReuseWritableFile(
    const std::string& fname, const std::string& old_fname,
    const rocksdb::FileOptions& file_opts,
    std::unique_ptr<rocksdb::FSWritableFile>* r,
    rocksdb::IODebugContext* dbg) {
  // WAL recycling is disabled by the service, but route both arguments just in
  // case: a reuse stays within one physical disk.
  return target()->ReuseWritableFile(RoutePath(fname), RoutePath(old_fname),
                                    file_opts, r, dbg);
}

rocksdb::IOStatus WalDiskRouterFileSystem::NewRandomRWFile(
    const std::string& fname, const rocksdb::FileOptions& file_opts,
    std::unique_ptr<rocksdb::FSRandomRWFile>* result,
    rocksdb::IODebugContext* dbg) {
  return target()->NewRandomRWFile(RoutePath(fname), file_opts, result, dbg);
}

rocksdb::IOStatus WalDiskRouterFileSystem::NewDirectory(
    const std::string& name, const rocksdb::IOOptions& io_opts,
    std::unique_ptr<rocksdb::FSDirectory>* result,
    rocksdb::IODebugContext* dbg) {
  std::string relative;
  if (IsLogicalWalPath(name, &relative)) {
    // RocksDB fsyncs the WAL directory after creating/renaming WAL files.
    // Return a fan-out directory handle rather than routing to one path.
    *result = std::make_unique<RoutedDirectory>(base_fs_, state_, name);
    return rocksdb::IOStatus::OK();
  }
  return target()->NewDirectory(name, io_opts, result, dbg);
}

rocksdb::IOStatus WalDiskRouterFileSystem::FileExists(
    const std::string& f, const rocksdb::IOOptions& io_opts,
    rocksdb::IODebugContext* dbg) {
  return target()->FileExists(RoutePath(f), io_opts, dbg);
}

rocksdb::IOStatus WalDiskRouterFileSystem::GetChildren(
    const std::string& dir, const rocksdb::IOOptions& io_opts,
    std::vector<std::string>* r, rocksdb::IODebugContext* dbg) {
  std::string relative;
  const bool is_logical = IsLogicalWalPath(dir, &relative);
  if (!is_logical) {
    return target()->GetChildren(dir, io_opts, r, dbg);
  }
  if (!relative.empty()) {
    // A subdirectory of the logical WAL tree (e.g. an archival/trash dir):
    // route it to the active physical disk.
    return target()->GetChildren(RoutePath(dir), io_opts, r, dbg);
  }
  // Logical WAL root: merge the WAL listings of both physical disks.
  std::vector<std::string> merged;
  rocksdb::IOStatus old_s;
  if (!state_->old_disk_retired) {
    std::vector<std::string> old_names;
    old_s = ScanPhysicalDir(WalDiskId::kOld, &old_names);
    if (!old_s.ok()) {
      return old_s;
    }
    merged.insert(merged.end(), old_names.begin(), old_names.end());
  } else {
    old_s.PermitUncheckedError();
  }
  std::vector<std::string> new_names;
  rocksdb::IOStatus new_s = ScanPhysicalDir(WalDiskId::kNew, &new_names);
  if (!new_s.ok()) {
    return new_s;
  }
  merged.insert(merged.end(), new_names.begin(), new_names.end());
  // Deduplicate by basename (a number can only live on one disk, but be safe).
  std::sort(merged.begin(), merged.end());
  merged.erase(std::unique(merged.begin(), merged.end()), merged.end());
  if (r != nullptr) {
    *r = std::move(merged);
  }
  return rocksdb::IOStatus::OK();
}

rocksdb::IOStatus WalDiskRouterFileSystem::GetChildrenFileAttributes(
    const std::string& dir, const rocksdb::IOOptions& options,
    std::vector<rocksdb::FileAttributes>* result,
    rocksdb::IODebugContext* dbg) {
  std::vector<std::string> names;
  rocksdb::IOStatus s = GetChildren(dir, options, &names, dbg);
  if (!s.ok()) {
    return s;
  }
  if (result == nullptr) {
    return rocksdb::IOStatus::OK();
  }
  result->clear();
  const std::string logical_root =
      NormalizePathLexical(state_->logical_wal_dir);
  for (const std::string& name : names) {
    const std::string logical = JoinPath(logical_root, name);
    rocksdb::FileAttributes attr;
    attr.name = name;
    rocksdb::IOStatus fs =
        target()->GetFileSize(RoutePath(logical), options, &attr.size_bytes, dbg);
    if (!fs.ok()) {
      return fs;
    }
    result->push_back(attr);
  }
  return rocksdb::IOStatus::OK();
}

rocksdb::IOStatus WalDiskRouterFileSystem::DeleteFile(
    const std::string& f, const rocksdb::IOOptions& options,
    rocksdb::IODebugContext* dbg) {
  return target()->DeleteFile(RoutePath(f), options, dbg);
}

rocksdb::IOStatus WalDiskRouterFileSystem::Truncate(
    const std::string& fname, size_t size,
    const rocksdb::IOOptions& options, rocksdb::IODebugContext* dbg) {
  return target()->Truncate(RoutePath(fname), size, options, dbg);
}

rocksdb::IOStatus WalDiskRouterFileSystem::CreateDir(
    const std::string& d, const rocksdb::IOOptions& options,
    rocksdb::IODebugContext* dbg) {
  std::string relative;
  if (IsLogicalWalPath(d, &relative) && relative.empty()) {
    rocksdb::IOStatus s = EnsurePhysicalDir(WalDiskId::kNew);
    if (!s.ok()) {
      return s;
    }
    if (!state_->old_disk_retired) {
      s = EnsurePhysicalDir(WalDiskId::kOld);
      if (!s.ok()) {
        return s;
      }
    }
    return rocksdb::IOStatus::OK();
  }
  return target()->CreateDir(RoutePath(d), options, dbg);
}

rocksdb::IOStatus WalDiskRouterFileSystem::CreateDirIfMissing(
    const std::string& d, const rocksdb::IOOptions& options,
    rocksdb::IODebugContext* dbg) {
  std::string relative;
  if (IsLogicalWalPath(d, &relative) && relative.empty()) {
    rocksdb::IOStatus s = EnsurePhysicalDir(WalDiskId::kNew);
    if (!s.ok()) {
      return s;
    }
    if (!state_->old_disk_retired) {
      s = EnsurePhysicalDir(WalDiskId::kOld);
      if (!s.ok()) {
        return s;
      }
    }
    return rocksdb::IOStatus::OK();
  }
  return target()->CreateDirIfMissing(RoutePath(d), options, dbg);
}

rocksdb::IOStatus WalDiskRouterFileSystem::DeleteDir(
    const std::string& d, const rocksdb::IOOptions& options,
    rocksdb::IODebugContext* dbg) {
  return target()->DeleteDir(RoutePath(d), options, dbg);
}

rocksdb::IOStatus WalDiskRouterFileSystem::GetFileSize(
    const std::string& f, const rocksdb::IOOptions& options,
    uint64_t* s, rocksdb::IODebugContext* dbg) {
  return target()->GetFileSize(RoutePath(f), options, s, dbg);
}

rocksdb::IOStatus WalDiskRouterFileSystem::GetFileModificationTime(
    const std::string& fname, const rocksdb::IOOptions& options,
    uint64_t* file_mtime, rocksdb::IODebugContext* dbg) {
  return target()->GetFileModificationTime(RoutePath(fname), options,
                                           file_mtime, dbg);
}

rocksdb::IOStatus WalDiskRouterFileSystem::RenameFile(
    const std::string& s, const std::string& t,
    const rocksdb::IOOptions& options, rocksdb::IODebugContext* dbg) {
  return target()->RenameFile(RoutePath(s), RoutePath(t), options, dbg);
}

}  // namespace device_registration
