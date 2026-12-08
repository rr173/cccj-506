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

echo "Building device registration test binaries..."
make -j"$(nproc)"

echo "Running WAL migration / registration acceptance tests..."
# Give each test case a generous timeout when run directly; the suite itself
# caps the long concurrency scenario internally.
./build/device_registration_test "$@"

echo "Running batch-id history view acceptance tests..."
# The history suite includes the exact 64 MiB storage-budget benchmark; pass
# GTEST_ARGS via the environment or a filter to select a subset, e.g.
#   GTEST_ARGS='--gtest_filter=HistoryWindowTest.*' ./run_acceptance.sh
# Note: extra script arguments above are forwarded to the main suite only.
if [ -n "${GTEST_ARGS:-}" ]; then
  # shellcheck disable=SC2086
  ./build/device_history_test $GTEST_ARGS
else
  ./build/device_history_test
fi

echo "Running named-subscription acceptance tests..."
# Includes the mandated backlog scenario: four writers, 64 devices, 6,000
# sync registrations, an online follower, an offline receiver that acks
# nothing, drain after compaction, then cleanup with a 32 MiB logical-size
# budget and continued delivery across a restart.
if [ -n "${SUB_GTEST_ARGS:-}" ]; then
  # shellcheck disable=SC2086
  ./build/subscription_test $SUB_GTEST_ARGS
else
  ./build/subscription_test
fi
