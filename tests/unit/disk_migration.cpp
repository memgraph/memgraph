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

#include <gtest/gtest.h>

#include <filesystem>

#include "disk_test_utils.hpp"
#include "storage/v2/disk/storage.hpp"
#include "storage/v2/disk_migration/importer.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/view.hpp"
#include "tests/test_commit_args_helper.hpp"

using memgraph::storage::Gid;
using memgraph::storage::PropertyValue;
using memgraph::storage::View;

namespace {
constexpr const char *kTestSuite = "disk_migration";
}  // namespace

class DiskMigrationTest : public ::testing::Test {
 protected:
  memgraph::storage::Config disk_config = disk_test_utils::GenerateOnDiskConfig(kTestSuite);

  std::filesystem::path in_memory_directory =
      std::filesystem::temp_directory_path() / "MG_tests_unit_disk_migration_target";

  memgraph::storage::Config InMemoryConfig() const {
    memgraph::storage::Config config{};
    config.durability.storage_directory = in_memory_directory;
    return config;
  }

  void SetUp() override { std::filesystem::remove_all(in_memory_directory); }

  void TearDown() override {
    disk_test_utils::RemoveRocksDbDirs(kTestSuite);
    std::filesystem::remove_all(in_memory_directory);
  }
};

TEST_F(DiskMigrationTest, ImportsVertexLabelsAndProperties) {
  Gid gid{Gid::FromUint(0)};
  {
    auto disk = disk_test_utils::CreateDiskStorage(disk_config);
    auto acc = disk->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    ASSERT_TRUE(vertex.AddLabel(acc->NameToLabel("Person")).has_value());
    ASSERT_TRUE(vertex.SetProperty(acc->NameToProperty("name"), PropertyValue("alice")).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  memgraph::storage::InMemoryStorage mem{InMemoryConfig()};
  const auto imported = memgraph::storage::disk_migration::Import(disk_config, mem);
  EXPECT_EQ(imported.vertices, 1);
  EXPECT_EQ(imported.edges, 0);

  auto acc = mem.Access(memgraph::storage::READ);
  auto vertex = acc->FindVertex(gid, View::NEW);
  ASSERT_TRUE(vertex.has_value()) << "the imported vertex must keep its original gid";

  auto labels = vertex->Labels(View::NEW);
  ASSERT_TRUE(labels.has_value());
  ASSERT_EQ(labels->size(), 1);
  EXPECT_EQ(acc->LabelToName((*labels)[0]), "Person");

  auto properties = vertex->Properties(View::NEW);
  ASSERT_TRUE(properties.has_value());
  ASSERT_EQ(properties->size(), 1);
  EXPECT_EQ(acc->PropertyToName(properties->begin()->first), "name");
  EXPECT_EQ(properties->begin()->second, PropertyValue("alice"));
}

TEST_F(DiskMigrationTest, ImportsEdgesWithEndpointsTypeAndProperties) {
  Gid from_gid{Gid::FromUint(0)};
  Gid to_gid{Gid::FromUint(0)};
  Gid edge_gid{Gid::FromUint(0)};
  {
    auto disk = disk_test_utils::CreateDiskStorage(disk_config);
    auto acc = disk->Access(memgraph::storage::WRITE);
    auto from = acc->CreateVertex();
    auto to = acc->CreateVertex();
    from_gid = from.Gid();
    to_gid = to.Gid();

    auto edge = acc->CreateEdge(&from, &to, acc->NameToEdgeType("KNOWS"));
    ASSERT_TRUE(edge.has_value());
    edge_gid = edge->Gid();
    ASSERT_TRUE(edge->SetProperty(acc->NameToProperty("since"), PropertyValue(2020)).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  memgraph::storage::InMemoryStorage mem{InMemoryConfig()};
  const auto imported = memgraph::storage::disk_migration::Import(disk_config, mem);
  EXPECT_EQ(imported.vertices, 2);
  EXPECT_EQ(imported.edges, 1);

  auto acc = mem.Access(memgraph::storage::READ);
  auto from = acc->FindVertex(from_gid, View::NEW);
  ASSERT_TRUE(from.has_value());

  auto out_edges = from->OutEdges(View::NEW);
  ASSERT_TRUE(out_edges.has_value());
  ASSERT_EQ(out_edges->edges.size(), 1);

  auto edge = *out_edges->edges.begin();
  EXPECT_EQ(edge.Gid(), edge_gid) << "the imported edge must keep its original gid";
  EXPECT_EQ(acc->EdgeTypeToName(edge.EdgeType()), "KNOWS");
  EXPECT_EQ(edge.ToVertex().Gid(), to_gid);

  auto properties = edge.Properties(View::NEW);
  ASSERT_TRUE(properties.has_value());
  ASSERT_EQ(properties->size(), 1);
  EXPECT_EQ(acc->PropertyToName(properties->begin()->first), "since");
  EXPECT_EQ(properties->begin()->second, PropertyValue(2020));

  // The reverse direction has to be navigable too, not just the stored one.
  auto to = acc->FindVertex(to_gid, View::NEW);
  ASSERT_TRUE(to.has_value());
  auto in_edges = to->InEdges(View::NEW);
  ASSERT_TRUE(in_edges.has_value());
  EXPECT_EQ(in_edges->edges.size(), 1);
}

// An edge's properties are stored after a '|' delimiter in a binary buffer that may itself contain
// that byte. The value is carried across whole, rather than cut at the first one it contains.
TEST_F(DiskMigrationTest, RecoversEdgePropertyContainingTheDelimiter) {
  const PropertyValue written{"a|b|c"};
  {
    auto disk = disk_test_utils::CreateDiskStorage(disk_config);
    auto acc = disk->Access(memgraph::storage::WRITE);
    auto from = acc->CreateVertex();
    auto to = acc->CreateVertex();
    auto edge = acc->CreateEdge(&from, &to, acc->NameToEdgeType("E"));
    ASSERT_TRUE(edge.has_value());
    ASSERT_TRUE(edge->SetProperty(acc->NameToProperty("p"), written).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  memgraph::storage::InMemoryStorage mem{InMemoryConfig()};
  ASSERT_EQ(memgraph::storage::disk_migration::Import(disk_config, mem).edges, 1);

  auto acc = mem.Access(memgraph::storage::READ);
  size_t edges = 0;
  for (auto vertex : acc->Vertices(View::NEW)) {
    auto out_edges = vertex.OutEdges(View::NEW);
    ASSERT_TRUE(out_edges.has_value());
    for (auto edge : out_edges->edges) {
      ++edges;
      auto properties = edge.Properties(View::NEW);
      ASSERT_TRUE(properties.has_value());
      ASSERT_EQ(properties->size(), 1);
      EXPECT_EQ(properties->begin()->second, written);
    }
  }
  EXPECT_EQ(edges, 1);
}
