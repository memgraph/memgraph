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

// Writes the on-disk database that `disk_migration` reads back, into the directory named by
// MG_ON_DISK_FIXTURE_DIR. Run by hand while the on-disk storage mode still exists; its output is
// checked in so the importer keeps being tested once that mode is gone.
#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>

#include "disk_test_utils.hpp"
#include "storage/v2/disk/storage.hpp"
#include "storage/v2/indices/property_path.hpp"
#include "storage/v2/property_value.hpp"
#include "tests/test_commit_args_helper.hpp"

using memgraph::storage::PropertyPath;
using memgraph::storage::PropertyValue;

TEST(DiskFixtureGenerator, Write) {
  const char *target = std::getenv("MG_ON_DISK_FIXTURE_DIR");
  if (target == nullptr) GTEST_SKIP() << "set MG_ON_DISK_FIXTURE_DIR to write the fixture";

  const std::filesystem::path directory{target};
  std::filesystem::remove_all(directory);
  std::filesystem::create_directories(directory);

  auto config = memgraph::storage::Config{};
  memgraph::storage::UpdatePaths(config, directory);
  config.force_on_disk = true;

  auto disk = disk_test_utils::CreateDiskStorage(config);
  {
    auto acc = disk->UniqueAccess();
    ASSERT_TRUE(acc->CreateIndex(acc->NameToLabel("Person")).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = disk->UniqueAccess();
    ASSERT_TRUE(acc->CreateExistenceConstraint(acc->NameToLabel("Person"), acc->NameToProperty("name")).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = disk->UniqueAccess();
    ASSERT_TRUE(acc->CreateUniqueConstraint(acc->NameToLabel("Person"), {acc->NameToProperty("email")}).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = disk->Access(memgraph::storage::WRITE);

    auto alice = acc->CreateVertex();
    ASSERT_TRUE(alice.AddLabel(acc->NameToLabel("Person")).has_value());
    ASSERT_TRUE(alice.SetProperty(acc->NameToProperty("name"), PropertyValue("alice")).has_value());
    ASSERT_TRUE(alice.SetProperty(acc->NameToProperty("email"), PropertyValue("a@example.test")).has_value());
    ASSERT_TRUE(alice.SetProperty(acc->NameToProperty("age"), PropertyValue(int64_t{41})).has_value());

    auto bob = acc->CreateVertex();
    ASSERT_TRUE(bob.AddLabel(acc->NameToLabel("Person")).has_value());
    ASSERT_TRUE(bob.AddLabel(acc->NameToLabel("Admin")).has_value());
    ASSERT_TRUE(bob.SetProperty(acc->NameToProperty("name"), PropertyValue("bob")).has_value());
    ASSERT_TRUE(bob.SetProperty(acc->NameToProperty("email"), PropertyValue("b@example.test")).has_value());
    ASSERT_TRUE(bob.SetProperty(acc->NameToProperty("score"), PropertyValue(2.5)).has_value());
    ASSERT_TRUE(bob.SetProperty(acc->NameToProperty("active"), PropertyValue(true)).has_value());

    // No labels and no properties at all.
    auto bare = acc->CreateVertex();
    (void)bare;

    auto knows = acc->CreateEdge(&alice, &bob, acc->NameToEdgeType("KNOWS"));
    ASSERT_TRUE(knows.has_value());
    ASSERT_TRUE(knows->SetProperty(acc->NameToProperty("since"), PropertyValue(int64_t{2020})).has_value());
    // A value holding the delimiter the on-disk encoding separates fields with.
    ASSERT_TRUE(knows->SetProperty(acc->NameToProperty("note"), PropertyValue("a|b|c")).has_value());

    auto follows = acc->CreateEdge(&bob, &alice, acc->NameToEdgeType("FOLLOWS"));
    ASSERT_TRUE(follows.has_value());

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  disk.reset();

  std::cerr << "FIXTURE written to " << directory << "\n";
}
