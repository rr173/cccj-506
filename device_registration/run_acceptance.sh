#!/usr/bin/env bash
#  Copyright (c) Meta Platforms, Inc. and affiliates.
#  This source code is licensed under both the GPLv2 (found in the
#  COPYING file in the root directory) and Apache 2.0 License
#  (found in the LICENSE.Apache file in the root directory).
#
# Build and run the device registration / WAL disk migration acceptance suite.
# Usage: ./run_acceptance.sh [gtest filter args...]
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

ROCKSDB_ROOT="${ROCKSDB_ROOT:-/workspace}"

if [ ! -f "$ROCKSDB_ROOT/librocksdb.a" ]; then
  echo "Building RocksDB static library at $ROCKSDB_ROOT (one-time)..."
  make -C "$ROCKSDB_ROOT" -j"$(nproc)" static_lib \
    AUTO_CLEAN=1 DISABLE_WARNING_AS_ERROR=1
fi

echo "Building device registration test binary..."
make -j"$(nproc)"

echo "Running acceptance tests..."
# Give each test case a generous timeout when run directly; the suite itself
# caps the long concurrency scenario internally.
./build/device_registration_test "$@"
