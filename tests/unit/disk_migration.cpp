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

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <filesystem>
#include <map>
#include <set>
#include <string>
#include <utility>

#include <iostream>

#include "dbms/database.hpp"
#include "disk_test_utils.hpp"
#include "kvstore/kvstore.hpp"
#include "storage/v2/disk/storage.hpp"
#include "storage/v2/disk_migration/importer.hpp"
#include "storage/v2/indices/property_path.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/view.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "utils/gatekeeper.hpp"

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

  std::filesystem::path elsewhere_directory =
      std::filesystem::temp_directory_path() / "MG_tests_unit_disk_migration_elsewhere";

  memgraph::storage::Config InMemoryConfig() const {
    memgraph::storage::Config config{};
    config.durability.storage_directory = in_memory_directory;
    return config;
  }

  void SetUp() override {
    std::filesystem::remove_all(in_memory_directory);
    std::filesystem::remove_all(elsewhere_directory);
  }

  void TearDown() override {
    disk_test_utils::RemoveRocksDbDirs(kTestSuite);
    std::filesystem::remove_all(in_memory_directory);
    std::filesystem::remove_all(elsewhere_directory);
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

TEST_F(DiskMigrationTest, ImportsIndexesAndConstraints) {
  {
    auto disk = disk_test_utils::CreateDiskStorage(disk_config);
    {
      auto acc = disk->UniqueAccess();
      ASSERT_TRUE(acc->CreateIndex(acc->NameToLabel("Person")).has_value());
      ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    }
    {
      auto acc = disk->UniqueAccess();
      ASSERT_TRUE(
          acc->CreateIndex(acc->NameToLabel("City"), {memgraph::storage::PropertyPath{acc->NameToProperty("zip")}})
              .has_value());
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
  }

  memgraph::storage::InMemoryStorage mem{InMemoryConfig()};
  memgraph::storage::disk_migration::Import(disk_config, mem);

  auto acc = mem.Access(memgraph::storage::READ);
  const auto indices = acc->ListAllIndices();
  const auto constraints = acc->ListAllConstraints();

  EXPECT_THAT(indices.label, ::testing::ElementsAre(acc->NameToLabel("Person")));

  EXPECT_THAT(constraints.existence,
              ::testing::ElementsAre(std::make_pair(acc->NameToLabel("Person"), acc->NameToProperty("name"))));
  EXPECT_THAT(constraints.unique,
              ::testing::ElementsAre(std::make_pair(
                  acc->NameToLabel("Person"), std::set<memgraph::storage::PropertyId>{acc->NameToProperty("email")})));
}

// The on-disk mode recorded a label-property index's property by reading the wrong member of a
// union, storing the low bytes of a heap pointer in place of the property id. The definition is
// therefore unrecoverable, so it is dropped rather than restored under a property nobody asked for.
TEST_F(DiskMigrationTest, DropsALabelPropertyIndexTheOnDiskModeDidNotRecord) {
  {
    auto disk = disk_test_utils::CreateDiskStorage(disk_config);
    auto acc = disk->UniqueAccess();
    ASSERT_TRUE(
        acc->CreateIndex(acc->NameToLabel("City"), {memgraph::storage::PropertyPath{acc->NameToProperty("zip")}})
            .has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  memgraph::storage::InMemoryStorage mem{InMemoryConfig()};
  memgraph::storage::disk_migration::Import(disk_config, mem);

  auto acc = mem.Access(memgraph::storage::READ);
  EXPECT_TRUE(acc->ListAllIndices().label_properties.empty())
      << "an index must not be restored on a property the on-disk mode never recorded";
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

// Opening a data directory that still holds an on-disk graph migrates it rather than refusing or
// quietly starting empty, and leaves the original RocksDB directories behind under an archive.
class DatabaseMigrationTest : public ::testing::Test {
 protected:
  std::filesystem::path data_directory =
      std::filesystem::temp_directory_path() / "MG_tests_unit_disk_migration_database";

  memgraph::storage::Config ConfigRootedHere() const {
    memgraph::storage::Config config{};
    memgraph::storage::UpdatePaths(config, data_directory);
    return config;
  }

  void SetUp() override { std::filesystem::remove_all(data_directory); }

  void TearDown() override { std::filesystem::remove_all(data_directory); }
};

TEST_F(DatabaseMigrationTest, MigratesAnOnDiskDataDirectoryAndArchivesIt) {
  auto on_disk_config = ConfigRootedHere();
  on_disk_config.force_on_disk = true;
  const auto main_storage_directory = on_disk_config.disk.main_storage_directory;

  Gid gid{Gid::FromUint(0)};
  {
    auto disk = disk_test_utils::CreateDiskStorage(on_disk_config);
    auto acc = disk->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    ASSERT_TRUE(vertex.AddLabel(acc->NameToLabel("Carried")).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  ASSERT_TRUE(std::filesystem::exists(main_storage_directory));

  memgraph::utils::Gatekeeper<memgraph::dbms::Database> gatekeeper{ConfigRootedHere()};
  auto db_acc = gatekeeper.access();
  ASSERT_TRUE(db_acc.has_value());
  auto *db = db_acc->get();

  EXPECT_EQ(db->GetStorageMode(), memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL)
      << "a migrated database must serve from memory";

  auto acc = db->storage()->Access(memgraph::storage::READ);
  auto vertex = acc->FindVertex(gid, View::NEW);
  ASSERT_TRUE(vertex.has_value()) << "the graph must survive the migration";
  auto labels = vertex->Labels(View::NEW);
  ASSERT_TRUE(labels.has_value());
  ASSERT_EQ(labels->size(), 1);
  EXPECT_EQ(acc->LabelToName((*labels)[0]), "Carried");

  EXPECT_FALSE(std::filesystem::exists(main_storage_directory))
      << "the migrated directory must not be left where it would be migrated again";
  EXPECT_TRUE(std::filesystem::exists(data_directory / "migrated_on_disk_storage" / main_storage_directory.filename()))
      << "the original data must be archived, not deleted";
}

// The on-disk directories default to paths relative to the working directory. A config whose paths
// were never re-rooted under its own data directory therefore names whatever the working directory
// happens to hold, which belongs to no database and must not be migrated into this one.
TEST_F(DiskMigrationTest, SeesOnlyAnOnDiskGraphInsideItsOwnDataDirectory) {
  // Shaped like a real database's config: the disk paths re-rooted under the data directory.
  memgraph::storage::Config contained{};
  memgraph::storage::UpdatePaths(contained, in_memory_directory);
  std::filesystem::create_directories(contained.disk.main_storage_directory);
  EXPECT_TRUE(memgraph::storage::disk_migration::HasOnDiskGraph(contained));

  // A config whose data directory was set but whose disk paths were left behind, so they name a
  // directory this database does not own.
  memgraph::storage::Config stray{};
  stray.durability.storage_directory = in_memory_directory;
  stray.disk.main_storage_directory = elsewhere_directory / "rocksdb_main_storage";
  std::filesystem::create_directories(stray.disk.main_storage_directory);
  EXPECT_FALSE(memgraph::storage::disk_migration::HasOnDiskGraph(stray))
      << "a directory outside the data directory is not this database's data";
}

// A database written by the on-disk storage mode, checked in because that mode no longer exists to
// write another. It is the only coverage the importer keeps once the mode is deleted, and it cannot
// be regenerated: treat a failure here as a change in the importer, never as a stale fixture.
class FrozenFixtureTest : public ::testing::Test {
 protected:
  std::filesystem::path working_directory =
      std::filesystem::temp_directory_path() / "MG_tests_unit_disk_migration_frozen";

  // Copied before use: opening the database recovers its WAL, which writes to the directory.
  memgraph::storage::Config ConfigOverACopyOfTheFixture() {
    const std::filesystem::path fixture{TEST_FIXTURE_DIR};
    std::filesystem::remove_all(working_directory);
    std::filesystem::create_directories(working_directory);
    std::filesystem::copy(fixture, working_directory, std::filesystem::copy_options::recursive);

    memgraph::storage::Config config{};
    memgraph::storage::UpdatePaths(config, working_directory);
    return config;
  }

  void TearDown() override { std::filesystem::remove_all(working_directory); }
};

TEST_F(FrozenFixtureTest, ImportsTheGraphTheOnDiskModeWrote) {
  const auto config = ConfigOverACopyOfTheFixture();
  ASSERT_TRUE(memgraph::storage::disk_migration::HasOnDiskGraph(config));

  memgraph::storage::Config in_memory_config{};
  in_memory_config.durability.storage_directory = working_directory / "in_memory";
  memgraph::storage::InMemoryStorage mem{in_memory_config};

  const auto imported = memgraph::storage::disk_migration::Import(config, mem);
  EXPECT_EQ(imported.vertices, 3);
  EXPECT_EQ(imported.edges, 2);

  auto acc = mem.Access(memgraph::storage::READ);

  // Every vertex, keyed by its name property so the assertions do not depend on gid allocation.
  std::map<std::string, std::pair<std::set<std::string>, std::map<std::string, PropertyValue>>> vertices;
  size_t unnamed = 0;
  for (auto vertex : acc->Vertices(View::NEW)) {
    auto labels = vertex.Labels(View::NEW);
    ASSERT_TRUE(labels.has_value());
    auto properties = vertex.Properties(View::NEW);
    ASSERT_TRUE(properties.has_value());

    std::set<std::string> label_names;
    for (auto label : *labels) label_names.insert(acc->LabelToName(label));
    std::map<std::string, PropertyValue> property_values;
    for (const auto &[id, value] : *properties) property_values.emplace(acc->PropertyToName(id), value);

    const auto name = property_values.find("name");
    if (name == property_values.end()) {
      EXPECT_TRUE(label_names.empty());
      EXPECT_TRUE(property_values.empty());
      ++unnamed;
      continue;
    }
    vertices.emplace(name->second.ValueString(), std::pair{label_names, property_values});
  }
  EXPECT_EQ(unnamed, 1) << "the vertex with no labels and no properties must survive";
  ASSERT_TRUE(vertices.contains("alice"));
  ASSERT_TRUE(vertices.contains("bob"));

  EXPECT_THAT(vertices["alice"].first, ::testing::ElementsAre("Person"));
  EXPECT_EQ(vertices["alice"].second["email"], PropertyValue("a@example.test"));
  EXPECT_EQ(vertices["alice"].second["age"], PropertyValue(int64_t{41}));

  EXPECT_THAT(vertices["bob"].first, ::testing::ElementsAre("Admin", "Person"));
  EXPECT_EQ(vertices["bob"].second["score"], PropertyValue(2.5));
  EXPECT_EQ(vertices["bob"].second["active"], PropertyValue(true));

  // Edges, by type, with the properties each carried.
  std::map<std::string, std::map<std::string, PropertyValue>> edges;
  for (auto vertex : acc->Vertices(View::NEW)) {
    auto out_edges = vertex.OutEdges(View::NEW);
    ASSERT_TRUE(out_edges.has_value());
    for (auto edge : out_edges->edges) {
      auto properties = edge.Properties(View::NEW);
      ASSERT_TRUE(properties.has_value());
      std::map<std::string, PropertyValue> property_values;
      for (const auto &[id, value] : *properties) property_values.emplace(acc->PropertyToName(id), value);
      edges.emplace(acc->EdgeTypeToName(edge.EdgeType()), std::move(property_values));
    }
  }
  ASSERT_TRUE(edges.contains("KNOWS"));
  ASSERT_TRUE(edges.contains("FOLLOWS"));
  EXPECT_EQ(edges["KNOWS"]["since"], PropertyValue(int64_t{2020}));
  EXPECT_EQ(edges["KNOWS"]["note"], PropertyValue("a|b|c"))
      << "a value holding the on-disk field delimiter must come across whole";
  EXPECT_TRUE(edges["FOLLOWS"].empty());

  const auto constraints = acc->ListAllConstraints();
  EXPECT_THAT(acc->ListAllIndices().label, ::testing::ElementsAre(acc->NameToLabel("Person")));
  EXPECT_THAT(constraints.existence,
              ::testing::ElementsAre(std::make_pair(acc->NameToLabel("Person"), acc->NameToProperty("name"))));
  EXPECT_THAT(constraints.unique,
              ::testing::ElementsAre(std::make_pair(
                  acc->NameToLabel("Person"), std::set<memgraph::storage::PropertyId>{acc->NameToProperty("email")})));
}
