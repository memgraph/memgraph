// Copyright 2026 Memgraph Ltd.
//
// Use of this software is governed by the Business Source License
// included in the file licenses/BSL.txt; by using this file, you agree to be bound by the terms of the Business Source
// License, and you may not use this file except in compliance with the Business Source License.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0, included in the file
// licenses/APL.txt.

#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include <string>

#include "flags/storage_mode.hpp"
#include "storage/v2/storage_mode.hpp"

namespace {

// SetCommandLineOption reports an empty string when a registered validator rejects the value,
// and a confirmation message when it accepts, so emptiness is the validator's verdict.
bool FlagAccepts(const char *value) { return !gflags::SetCommandLineOption("storage_mode", value).empty(); }

}  // namespace

TEST(StorageModeFlag, AcceptedValuesReachTheParsedMode) {
  ASSERT_TRUE(FlagAccepts("IN_MEMORY_ANALYTICAL"));
  EXPECT_EQ(memgraph::flags::ParseStorageMode(), memgraph::storage::StorageMode::IN_MEMORY_ANALYTICAL);

  ASSERT_TRUE(FlagAccepts("IN_MEMORY_TRANSACTIONAL"));
  EXPECT_EQ(memgraph::flags::ParseStorageMode(), memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL);
}

TEST(StorageModeFlag, RejectsOnDiskAsRemoved) {
  ASSERT_TRUE(FlagAccepts("IN_MEMORY_TRANSACTIONAL"));

  EXPECT_FALSE(FlagAccepts("ON_DISK_TRANSACTIONAL"));
  // A rejected value must leave the previously accepted one in place, so no code path downstream
  // of the validator can observe the removed mode.
  EXPECT_EQ(memgraph::flags::ParseStorageMode(), memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL);
}

TEST(StorageModeFlag, RejectsUnrecognisedValue) {
  ASSERT_TRUE(FlagAccepts("IN_MEMORY_TRANSACTIONAL"));

  EXPECT_FALSE(FlagAccepts("NOT_A_STORAGE_MODE"));
  EXPECT_FALSE(FlagAccepts(""));
  EXPECT_EQ(memgraph::flags::ParseStorageMode(), memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL);
}
