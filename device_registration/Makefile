#  Copyright (c) Meta Platforms, Inc. and affiliates.
#  This source code is licensed under both the GPLv2 (found in the
#  COPYING file in the root directory) and Apache 2.0 License
#  (found in the LICENSE.Apache file in the root directory).
#
# Makefile for the device registration service + WAL disk migration module.
# Builds and runs the gtest suite against the RocksDB static library built
# from the repository root (/workspace).

ROCKSDB_ROOT ?= /workspace
GTEST_INC := $(ROCKSDB_ROOT)/third-party/gtest-1.8.1/fused-src
GTEST_ALL_SRC := $(GTEST_INC)/gtest/gtest-all.cc
# Extra arguments forwarded to the gtest binary, e.g.
#   make test GTEST_ARGS='--gtest_filter=*Headline*'
GTEST_ARGS ?=

CXX ?= g++
CXXSTD ?= -std=c++20
# The RocksDB static library produced by `make static_lib` is a release build
# compiled with -fno-rtti; match that so RTTI/typeinfo symbols link.
RTTI_FLAG := -fno-rtti
# Platform macros required when including RocksDB internal headers
# (db/write_batch_internal.h pulls in port/port_posix.h).
PLATFORM_DEFS := -DROCKSDB_PLATFORM_POSIX -DROCKSDB_LIB_IO_POSIX -DOS_LINUX
INCLUDES := -I$(ROCKSDB_ROOT) -I$(ROCKSDB_ROOT)/include -I$(GTEST_INC)
WARN := -Wall -Wextra -Wno-unused-parameter -Wno-unused-variable

BUILD_DIR := build
ROCKSDB_LIB := $(ROCKSDB_ROOT)/librocksdb.a
# Libraries the RocksDB build was configured with (see make_config.mk).
ROCKSDB_LDLIBS := -lpthread -lrt -ldl -lz -lbz2 -lzstd -lm

MODULE_SRCS := wal_disk_router.cc wal_migration.cc device_registration_service.cc subscription_store.cc device_search_store.cc
MODULE_OBJS := $(patsubst %.cc,$(BUILD_DIR)/%.o,$(MODULE_SRCS))
TEST_OBJ := $(BUILD_DIR)/device_registration_test.o
HIST_TEST_OBJ := $(BUILD_DIR)/device_history_test.o
SUB_TEST_OBJ := $(BUILD_DIR)/subscription_test.o
SEARCH_TEST_OBJ := $(BUILD_DIR)/device_search_test.o
GTEST_OBJ := $(BUILD_DIR)/gtest-all.o
TEST_BIN := $(BUILD_DIR)/device_registration_test
HIST_TEST_BIN := $(BUILD_DIR)/device_history_test
SUB_TEST_BIN := $(BUILD_DIR)/subscription_test
SEARCH_TEST_BIN := $(BUILD_DIR)/device_search_test
DEP_FILES := $(MODULE_OBJS:.o=.d) $(TEST_OBJ:.o=.d) $(HIST_TEST_OBJ:.o=.d) $(SUB_TEST_OBJ:.o=.d) $(SEARCH_TEST_OBJ:.o=.d)

.PHONY: all test clean gtest test-history history-bench test-subscription test-search search-bench

all: $(TEST_BIN) $(HIST_TEST_BIN) $(SUB_TEST_BIN) $(SEARCH_TEST_BIN)

$(BUILD_DIR):
	mkdir -p $(BUILD_DIR)

-include $(DEP_FILES)

$(BUILD_DIR)/%.o: %.cc | $(BUILD_DIR)
	$(CXX) $(CXXSTD) $(RTTI_FLAG) -O1 -g $(WARN) -MMD -MP $(PLATFORM_DEFS) $(INCLUDES) -c $< -o $@

# gtest 1.8.1 is older; build it with C++17 to avoid C++20 friction.
$(BUILD_DIR)/gtest-all.o: $(GTEST_ALL_SRC) | $(BUILD_DIR)
	$(CXX) -std=c++17 $(RTTI_FLAG) -O1 -g -Wall -Wno-unused-parameter $(INCLUDES) -c $< -o $@

$(TEST_OBJ): device_registration_test.cc device_registration_service.h wal_disk_router.h wal_migration.h | $(BUILD_DIR)
	$(CXX) $(CXXSTD) $(RTTI_FLAG) -O1 -g $(WARN) -MMD -MP $(PLATFORM_DEFS) $(INCLUDES) -c $< -o $@

$(HIST_TEST_OBJ): device_history_test.cc device_registration_service.h wal_disk_router.h wal_migration.h | $(BUILD_DIR)
	$(CXX) $(CXXSTD) $(RTTI_FLAG) -O1 -g $(WARN) -MMD -MP $(PLATFORM_DEFS) $(INCLUDES) -c $< -o $@

$(SUB_TEST_OBJ): subscription_test.cc device_registration_service.h subscription_store.h wal_disk_router.h wal_migration.h | $(BUILD_DIR)
	$(CXX) $(CXXSTD) $(RTTI_FLAG) -O1 -g $(WARN) -MMD -MP $(PLATFORM_DEFS) $(INCLUDES) -c $< -o $@

$(SEARCH_TEST_OBJ): device_search_test.cc device_registration_service.h device_search_store.h wal_disk_router.h wal_migration.h | $(BUILD_DIR)
	$(CXX) $(CXXSTD) $(RTTI_FLAG) -O1 -g $(WARN) -MMD -MP $(PLATFORM_DEFS) $(INCLUDES) -c $< -o $@

$(TEST_BIN): $(MODULE_OBJS) $(TEST_OBJ) $(GTEST_OBJ) $(ROCKSDB_LIB)
	$(CXX) $(CXXSTD) -O1 -g $(MODULE_OBJS) $(TEST_OBJ) $(GTEST_OBJ) \
	  $(ROCKSDB_LIB) $(ROCKSDB_LDLIBS) -o $@

$(HIST_TEST_BIN): $(MODULE_OBJS) $(HIST_TEST_OBJ) $(GTEST_OBJ) $(ROCKSDB_LIB)
	$(CXX) $(CXXSTD) -O1 -g $(MODULE_OBJS) $(HIST_TEST_OBJ) $(GTEST_OBJ) \
	  $(ROCKSDB_LIB) $(ROCKSDB_LDLIBS) -o $@

$(SUB_TEST_BIN): $(MODULE_OBJS) $(SUB_TEST_OBJ) $(GTEST_OBJ) $(ROCKSDB_LIB)
	$(CXX) $(CXXSTD) -O1 -g $(MODULE_OBJS) $(SUB_TEST_OBJ) $(GTEST_OBJ) \
	  $(ROCKSDB_LIB) $(ROCKSDB_LDLIBS) -o $@

$(SEARCH_TEST_BIN): $(MODULE_OBJS) $(SEARCH_TEST_OBJ) $(GTEST_OBJ) $(ROCKSDB_LIB)
	$(CXX) $(CXXSTD) -O1 -g $(MODULE_OBJS) $(SEARCH_TEST_OBJ) $(GTEST_OBJ) \
	  $(ROCKSDB_LIB) $(ROCKSDB_LDLIBS) -o $@

# Build and run the full suite. Extra gtest args via GTEST_ARGS, e.g.
#   make test GTEST_ARGS='--gtest_filter=*Headline*'
test: $(TEST_BIN)
	$(TEST_BIN) $(GTEST_ARGS)

# Build and run the batch-history view suite (includes the 64 MiB budget
# benchmark; filter with GTEST_ARGS, e.g.
#   make test-history GTEST_ARGS='--gtest_filter=HistoryWindowTest.*'
test-history: $(HIST_TEST_BIN)
	$(HIST_TEST_BIN) $(GTEST_ARGS)

# Run only the fast correctness tests, excluding the long storage benchmark.
test-history-fast: $(HIST_TEST_BIN)
	$(HIST_TEST_BIN) --gtest_filter='-*SixtyFourMiBBudget*' $(GTEST_ARGS)

# Build and run the named-subscription suite (includes the 32 MiB backlog
# acceptance scenario; filter with GTEST_ARGS).
test-subscription: $(SUB_TEST_BIN)
	$(SUB_TEST_BIN) $(GTEST_ARGS)

# Build and run the online troubleshooting search suite (includes the
# 32,768-device P95 benchmark; filter with GTEST_ARGS, e.g.
#   make test-search GTEST_ARGS='--gtest_filter=SearchCorrectnessTest.*').
test-search: $(SEARCH_TEST_BIN)
	$(SEARCH_TEST_BIN) $(GTEST_ARGS)

# Run only the fast search correctness/concurrency/crash tests, excluding the
# representative 32,768-device latency benchmark.
test-search-fast: $(SEARCH_TEST_BIN)
	$(SEARCH_TEST_BIN) --gtest_filter='-SearchPerformanceBenchmark.*' $(GTEST_ARGS)

# Run the representative P95 benchmark only.
search-bench: $(SEARCH_TEST_BIN)
	$(SEARCH_TEST_BIN) --gtest_filter='SearchPerformanceBenchmark.*' $(GTEST_ARGS)

clean:
	rm -rf $(BUILD_DIR)
