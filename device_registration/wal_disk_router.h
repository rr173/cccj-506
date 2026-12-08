//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

// WalDiskRouterFileSystem is a FileSystem decorator that routes RocksDB WAL
// file operations for one logical WAL directory to one of two physical
// directories (the "old" and "new" WAL disks).
//
// The logical WAL directory is the path passed to Options::wal_dir. It does
// not need to exist on the underlying filesystem: every operation whose path
// is inside it is rewritten to the physical directory that owns the WAL file
// number. WAL file numbers are globally monotonic in RocksDB, so the routing
// table (number -> disk) is unambiguous and can be rebuilt by scanning both
// physical directories after a restart.
//
// The router supports the WAL disk migration protocol implemented by
// WalDiskMigrationManager:
//   - initially every WAL is on the old disk;
//   - SwitchActiveDiskToNew() makes newly created WAL files land on the new
//     disk while already open writers keep their current file until RocksDB
//     rotates the WAL (the service forces a rotation through a flush);
//   - before the old disk is retired, GetChildren(logical_wal_dir) returns
//     the union of both physical directories, so recovery replays old and
//     new WALs in file-number order;
//   - SetOldDiskRetired() makes the router use the new disk only, so a
//     reopen with the old disk absent still works.
//
// The router is thread-safe for its routing state. File operations themselves
// are forwarded to the wrapped FileSystem.

#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "rocksdb/file_system.h"
#include "rocksdb/status.h"

namespace device_registration {

enum class WalDiskId : int { kOld = 0, kNew = 1 };

const char* WalDiskIdName(WalDiskId disk);

// Mutable routing state shared between the router and the migration manager.
// All fields except the immutable layout are guarded by `mu`.
struct WalRouteState {
  std::string logical_wal_dir;
  std::string old_disk_dir;
  std::string new_disk_dir;

  std::mutex mu;
  // Disk that newly created WAL files are routed to.
  WalDiskId active_disk = WalDiskId::kOld;
  // When true, the old disk is no longer part of the recovery view.
  bool old_disk_retired = false;
  // WAL file number -> physical disk. Populated from directory scans and
  // from creation calls.
  std::unordered_map<uint64_t, WalDiskId> log_location;
  // Highest WAL number created through this router in the current process.
  uint64_t last_created_log_number = 0;
  // Number of NewWritableFile calls observed for WAL files (tests/metrics).
  uint64_t wal_create_count = 0;
};

// Lexically normalize an absolute or relative path: collapse duplicate
// separators and "." components, resolve ".." lexically. This is deliberately
// not a realpath() call: the logical WAL path has no physical directory of
// its own and physical roots may themselves be symlinks in tests.
std::string NormalizePathLexical(const std::string& path);

// Parse a RocksDB WAL basename of the form "000123.log". Returns false when
// the name is not a WAL file name.
bool ParseWalFileName(const std::string& basename, uint64_t* number);

// Return the basename (last path component) of a path.
std::string BasenameOf(const std::string& path);

// A FSDirectory handle whose Fsync fans out to the physical directory that
// backs the logical WAL directory (both disks while migration is in flight).
class RoutedDirectory : public rocksdb::FSDirectory {
 public:
  RoutedDirectory(std::shared_ptr<rocksdb::FileSystem> base_fs,
                  std::shared_ptr<WalRouteState> state,
                  std::string logical_name);

  rocksdb::IOStatus Fsync(const rocksdb::IOOptions& options,
                          rocksdb::IODebugContext* dbg) override;
  rocksdb::IOStatus FsyncWithDirOptions(
      const rocksdb::IOOptions& options, rocksdb::IODebugContext* dbg,
      const rocksdb::DirFsyncOptions& fsync_options) override;
  rocksdb::IOStatus Close(const rocksdb::IOOptions& options,
                          rocksdb::IODebugContext* dbg) override;

 private:
  std::shared_ptr<rocksdb::FileSystem> base_fs_;
  std::shared_ptr<WalRouteState> state_;
  std::string logical_name_;
  bool closed_ = false;
};

class WalDiskRouterFileSystem : public rocksdb::FileSystemWrapper {
 public:
  WalDiskRouterFileSystem(std::shared_ptr<rocksdb::FileSystem> base_fs,
                         std::shared_ptr<WalRouteState> state);
  ~WalDiskRouterFileSystem() override = default;

  const char* Name() const override { return "WalDiskRouterFileSystem"; }

  const std::shared_ptr<WalRouteState>& route_state() const { return state_; }

  // Runtime cutover: new WAL files are created on the new disk.
  void SwitchActiveDiskToNew();
  // Retirement: old disk is removed from the recovery view and never touched.
  void SetOldDiskRetired();
  WalDiskId ActiveDisk() const;
  bool OldDiskRetired() const;

  // Rebuild log_location by scanning the physical directories that are part
  // of the current view. Must be called before DB::Open on a reopened DB.
  // Returns the first I/O error encountered while scanning a required disk.
  rocksdb::IOStatus RebuildRouteTable();

  // Explicit reachability probe for one physical disk directory.
  rocksdb::IOStatus ProbeDisk(WalDiskId disk);

  // Scan one physical disk directory and populate the WAL number->disk route
  // table. Does not create the directory.
  rocksdb::IOStatus ScanDisk(WalDiskId disk);

  // Create one physical disk directory if it is missing.
  rocksdb::IOStatus EnsurePhysicalDir(WalDiskId disk);

  // Map a logical WAL path to its physical path. For paths that are not WAL
  // paths under the logical directory, returns the input unchanged.
  std::string RoutePath(const std::string& logical_path) const;

  // ---- FileSystem overrides ----
  rocksdb::IOStatus NewSequentialFile(
      const std::string& f, const rocksdb::FileOptions& file_opts,
      std::unique_ptr<rocksdb::FSSequentialFile>* r,
      rocksdb::IODebugContext* dbg) override;
  rocksdb::IOStatus NewRandomAccessFile(
      const std::string& f, const rocksdb::FileOptions& file_opts,
      std::unique_ptr<rocksdb::FSRandomAccessFile>* r,
      rocksdb::IODebugContext* dbg) override;
  rocksdb::IOStatus NewWritableFile(
      const std::string& f, const rocksdb::FileOptions& file_opts,
      std::unique_ptr<rocksdb::FSWritableFile>* r,
      rocksdb::IODebugContext* dbg) override;
  rocksdb::IOStatus ReopenWritableFile(
      const std::string& fname, const rocksdb::FileOptions& file_opts,
      std::unique_ptr<rocksdb::FSWritableFile>* result,
      rocksdb::IODebugContext* dbg) override;
  rocksdb::IOStatus ReuseWritableFile(
      const std::string& fname, const std::string& old_fname,
      const rocksdb::FileOptions& file_opts,
      std::unique_ptr<rocksdb::FSWritableFile>* r,
      rocksdb::IODebugContext* dbg) override;
  rocksdb::IOStatus NewRandomRWFile(
      const std::string& fname, const rocksdb::FileOptions& file_opts,
      std::unique_ptr<rocksdb::FSRandomRWFile>* result,
      rocksdb::IODebugContext* dbg) override;
  rocksdb::IOStatus NewDirectory(const std::string& name,
                                 const rocksdb::IOOptions& io_opts,
                                 std::unique_ptr<rocksdb::FSDirectory>* result,
                                 rocksdb::IODebugContext* dbg) override;
  rocksdb::IOStatus FileExists(const std::string& f,
                               const rocksdb::IOOptions& io_opts,
                               rocksdb::IODebugContext* dbg) override;
  rocksdb::IOStatus GetChildren(
      const std::string& dir, const rocksdb::IOOptions& io_opts,
      std::vector<std::string>* r, rocksdb::IODebugContext* dbg) override;
  rocksdb::IOStatus GetChildrenFileAttributes(
      const std::string& dir, const rocksdb::IOOptions& options,
      std::vector<rocksdb::FileAttributes>* result,
      rocksdb::IODebugContext* dbg) override;
  rocksdb::IOStatus DeleteFile(const std::string& f,
                               const rocksdb::IOOptions& options,
                               rocksdb::IODebugContext* dbg) override;
  rocksdb::IOStatus Truncate(const std::string& fname, size_t size,
                             const rocksdb::IOOptions& options,
                             rocksdb::IODebugContext* dbg) override;
  rocksdb::IOStatus CreateDir(const std::string& d,
                              const rocksdb::IOOptions& options,
                              rocksdb::IODebugContext* dbg) override;
  rocksdb::IOStatus CreateDirIfMissing(
      const std::string& d, const rocksdb::IOOptions& options,
      rocksdb::IODebugContext* dbg) override;
  rocksdb::IOStatus DeleteDir(const std::string& d,
                              const rocksdb::IOOptions& options,
                              rocksdb::IODebugContext* dbg) override;
  rocksdb::IOStatus GetFileSize(const std::string& f,
                                const rocksdb::IOOptions& options,
                                uint64_t* s,
                                rocksdb::IODebugContext* dbg) override;
  rocksdb::IOStatus GetFileModificationTime(
      const std::string& fname, const rocksdb::IOOptions& options,
      uint64_t* file_mtime, rocksdb::IODebugContext* dbg) override;
  rocksdb::IOStatus RenameFile(const std::string& s, const std::string& t,
                               const rocksdb::IOOptions& options,
                               rocksdb::IODebugContext* dbg) override;

 private:
  // True when `path` is the logical WAL directory itself or a file inside it.
  bool IsLogicalWalPath(const std::string& path,
                        std::string* relative) const;
  // Choose the physical disk for an existing WAL file number. Falls back to
  // probing the physical directories when the route table has no entry.
  WalDiskId ResolveExistingLogDisk(uint64_t number,
                                   const std::string& basename) const;
  // List one physical directory and merge WAL entries into the route table.
  rocksdb::IOStatus ScanPhysicalDir(WalDiskId disk,
                                    std::vector<std::string>* names);

  std::shared_ptr<rocksdb::FileSystem> base_fs_;
  std::shared_ptr<WalRouteState> state_;
};

}  // namespace device_registration
