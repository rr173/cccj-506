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

MODULE_SRCS := wal_disk_router.cc wal_migration.cc device_registration_service.cc
MODULE_OBJS := $(patsubst %.cc,$(BUILD_DIR)/%.o,$(MODULE_SRCS))
TEST_OBJ := $(BUILD_DIR)/device_registration_test.o
GTEST_OBJ := $(BUILD_DIR)/gtest-all.o
TEST_BIN := $(BUILD_DIR)/device_registration_test

.PHONY: all test clean gtest

all: $(TEST_BIN)

$(BUILD_DIR):
	mkdir -p $(BUILD_DIR)

$(BUILD_DIR)/%.o: %.cc | $(BUILD_DIR)
	$(CXX) $(CXXSTD) $(RTTI_FLAG) -O1 -g $(WARN) $(PLATFORM_DEFS) $(INCLUDES) -c $< -o $@

# gtest 1.8.1 is older; build it with C++17 to avoid C++20 friction.
$(BUILD_DIR)/gtest-all.o: $(GTEST_ALL_SRC) | $(BUILD_DIR)
	$(CXX) -std=c++17 $(RTTI_FLAG) -O1 -g -Wall -Wno-unused-parameter $(INCLUDES) -c $< -o $@

$(TEST_OBJ): device_registration_test.cc | $(BUILD_DIR)
	$(CXX) $(CXXSTD) $(RTTI_FLAG) -O1 -g $(WARN) $(PLATFORM_DEFS) $(INCLUDES) -c $< -o $@

$(TEST_BIN): $(MODULE_OBJS) $(TEST_OBJ) $(GTEST_OBJ) $(ROCKSDB_LIB)
	$(CXX) $(CXXSTD) -O1 -g $(MODULE_OBJS) $(TEST_OBJ) $(GTEST_OBJ) \
	  $(ROCKSDB_LIB) $(ROCKSDB_LDLIBS) -o $@

# Build and run the full suite. Extra gtest args via GTEST_ARGS, e.g.
#   make test GTEST_ARGS='--gtest_filter=*Headline*'
test: $(TEST_BIN)
	$(TEST_BIN) $(GTEST_ARGS)

clean:
	rm -rf $(BUILD_DIR)
