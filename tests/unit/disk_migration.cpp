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

#include "dbms/database.hpp"
#include "storage/v2/config.hpp"
#include "storage/v2/disk_migration/importer.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/view.hpp"
#include "utils/gatekeeper.hpp"

using memgraph::storage::Gid;
using memgraph::storage::PropertyValue;
using memgraph::storage::View;

// The on-disk directories default to paths relative to the working directory. A config whose paths
// were never re-rooted under its own data directory therefore names whatever the working directory
// happens to hold, which belongs to no database and must not be migrated into this one.
TEST(OnDiskGraphDetection, SeesOnlyADirectoryInsideItsOwnDataDirectory) {
  const auto root = std::filesystem::temp_directory_path() / "MG_tests_unit_disk_detection";
  const auto elsewhere = std::filesystem::temp_directory_path() / "MG_tests_unit_disk_detection_elsewhere";
  std::filesystem::remove_all(root);
  std::filesystem::remove_all(elsewhere);

  // Shaped like a real database's config: the disk paths re-rooted under the data directory.
  memgraph::storage::Config contained{};
  memgraph::storage::UpdatePaths(contained, root);
  std::filesystem::create_directories(contained.disk.main_storage_directory);
  EXPECT_TRUE(memgraph::storage::disk_migration::HasOnDiskGraph(contained));

  // A config whose data directory was set but whose disk paths were left behind, so they name a
  // directory this database does not own.
  memgraph::storage::Config stray{};
  stray.durability.storage_directory = root;
  stray.disk.main_storage_directory = elsewhere / "rocksdb_main_storage";
  std::filesystem::create_directories(stray.disk.main_storage_directory);
  EXPECT_FALSE(memgraph::storage::disk_migration::HasOnDiskGraph(stray))
      << "a directory outside the data directory is not this database's data";

  std::filesystem::remove_all(root);
  std::filesystem::remove_all(elsewhere);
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
  const auto indices = acc->ListAllIndices();
  EXPECT_THAT(indices.label, ::testing::ElementsAre(acc->NameToLabel("Person")));

  // The fixture also holds a label-property index. The on-disk mode recorded its property by
  // reading the wrong member of a union, so the definition is unrecoverable and must be dropped
  // rather than restored under whichever property the stored bytes happen to name.
  EXPECT_TRUE(indices.label_properties.empty())
      << "an index must not be restored on a property the on-disk mode never recorded";

  EXPECT_THAT(constraints.existence,
              ::testing::ElementsAre(std::make_pair(acc->NameToLabel("Person"), acc->NameToProperty("name"))));
  EXPECT_THAT(constraints.unique,
              ::testing::ElementsAre(std::make_pair(
                  acc->NameToLabel("Person"), std::set<memgraph::storage::PropertyId>{acc->NameToProperty("email")})));
}

TEST_F(FrozenFixtureTest, ADatabaseOpeningOverItMigratesAndArchivesIt) {
  const auto config = ConfigOverACopyOfTheFixture();
  const auto main_storage_directory = config.disk.main_storage_directory;
  ASSERT_TRUE(std::filesystem::exists(main_storage_directory));

  memgraph::utils::Gatekeeper<memgraph::dbms::Database> gatekeeper{config};
  auto db_acc = gatekeeper.access();
  ASSERT_TRUE(db_acc.has_value());
  auto *db = db_acc->get();

  EXPECT_EQ(db->GetStorageMode(), memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL)
      << "a migrated database must serve from memory";

  auto acc = db->storage()->Access(memgraph::storage::READ);
  size_t vertices = 0;
  for (auto vertex : acc->Vertices(View::NEW)) {
    (void)vertex;
    ++vertices;
  }
  EXPECT_EQ(vertices, 3) << "the graph must survive the migration";

  EXPECT_FALSE(std::filesystem::exists(main_storage_directory))
      << "the migrated directory must not be left where it would be migrated again";
  EXPECT_TRUE(std::filesystem::exists(config.durability.storage_directory /
                                      memgraph::storage::disk_migration::kArchiveDirectory /
                                      main_storage_directory.filename()))
      << "the original data must be archived, not deleted";
}
