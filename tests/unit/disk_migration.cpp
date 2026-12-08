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

#include <unistd.h>
#include <filesystem>
#include <fstream>
#include <map>
#include <set>
#include <string>
#include <utility>

#include "dbms/database.hpp"
#include "dbms/database_info.hpp"
#include "flags/general.hpp"
#include "kvstore/kvstore.hpp"
#include "storage/v2/config.hpp"
#include "storage/v2/disk_migration/importer.hpp"
#include "storage/v2/disk_migration/rocksdb_serialization.hpp"
#include "storage/v2/disk_migration/rocksdb_storage.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/property_store.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/view.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "utils/exceptions.hpp"
#include "utils/gatekeeper.hpp"
#include "utils/stat.hpp"

using memgraph::storage::Gid;
using memgraph::storage::PropertyValue;
using memgraph::storage::View;

// A fixed path under the temporary directory belongs to every process running this binary at once,
// and two of them part-way through the same directory take each other's files away. Naming them
// after the process keeps each run's to itself.
std::filesystem::path TestDirectory(std::string_view name) {
  return std::filesystem::temp_directory_path() /
         ("MG_tests_unit_" + std::string{name} + "_" + std::to_string(::getpid()));
}

// The on-disk directories are derived from the data directory rather than configured, so the
// detection can only ever look inside the directory it is given: a RocksDB directory of the same
// name elsewhere belongs to another database and is unreachable from here.
TEST(OnDiskGraphDetection, LooksOnlyInsideTheGivenDataDirectory) {
  const auto root = TestDirectory("disk_detection");
  const auto elsewhere = TestDirectory("disk_detection_elsewhere");
  std::filesystem::remove_all(root);
  std::filesystem::remove_all(elsewhere);
  std::filesystem::create_directories(root);

  std::filesystem::create_directories(elsewhere / "rocksdb_main_storage");
  EXPECT_FALSE(memgraph::storage::disk_migration::HasOnDiskGraph(root))
      << "another directory's on-disk data is not this database's";

  std::filesystem::create_directories(root / "rocksdb_main_storage");
  EXPECT_TRUE(memgraph::storage::disk_migration::HasOnDiskGraph(root));

  std::filesystem::remove_all(root);
  std::filesystem::remove_all(elsewhere);
}

// A database written by the on-disk storage mode, checked in because that mode no longer exists to
// write another. It is the only coverage the importer keeps once the mode is deleted, and it cannot
// be regenerated: treat a failure here as a change in the importer, never as a stale fixture.
class FrozenFixtureTest : public ::testing::Test {
 protected:
  std::filesystem::path working_directory = TestDirectory("disk_migration_frozen");

  // Copied before use: opening the database recovers its WAL, which writes to the directory.
  std::filesystem::path DataDirectoryHoldingACopyOfTheFixture() {
    const std::filesystem::path fixture{TEST_FIXTURE_DIR};
    std::filesystem::remove_all(working_directory);
    std::filesystem::create_directories(working_directory);
    std::filesystem::copy(fixture, working_directory, std::filesystem::copy_options::recursive);
    return working_directory;
  }

  void TearDown() override { std::filesystem::remove_all(working_directory); }

  // The frozen fixture carries only scalar properties, and the mode that wrote it is gone, so a
  // value holding ids of its own has to be put there the way that mode would have: a vertex row
  // keyed "<labels>|<gid>" whose value is a property buffer, and a name for every id in it.
  //
  // The ids are chosen above anything the fixture used, so a key carried across unchanged names
  // nothing at all rather than happening to name something.
  static constexpr uint64_t kNestedGid = 900'001;
  static constexpr uint64_t kNestedId = 900;
  static constexpr uint64_t kInnerId = 901;
  static constexpr uint64_t kDeepId = 902;
  static constexpr uint64_t kLeafId = 903;

  void WriteAVertexCarryingNestedProperties(const std::filesystem::path &data_directory) {
    using memgraph::storage::PropertyId;
    using memgraph::storage::PropertyValue;

    {
      memgraph::kvstore::KVStore names{data_directory / "rocksdb_id_name_mapper"};
      ASSERT_TRUE(names.Put(std::to_string(kNestedId), "nested"));
      ASSERT_TRUE(names.Put(std::to_string(kInnerId), "inner"));
      ASSERT_TRUE(names.Put(std::to_string(kDeepId), "deep"));
      ASSERT_TRUE(names.Put(std::to_string(kLeafId), "leaf"));
    }

    memgraph::storage::PropertyStore store;
    ASSERT_TRUE(store.SetProperty(
        PropertyId::FromUint(kNestedId),
        PropertyValue(PropertyValue::map_t{{PropertyId::FromUint(kInnerId), PropertyValue(int64_t{7})}})));
    ASSERT_TRUE(store.SetProperty(PropertyId::FromUint(kDeepId),
                                  PropertyValue(PropertyValue::list_t{PropertyValue(PropertyValue::map_t{
                                      {PropertyId::FromUint(kLeafId), PropertyValue(std::string{"x"})}})})));

    memgraph::storage::RocksDBStorage on_disk;
    on_disk.options_.create_if_missing = false;
    on_disk.options_.comparator = new memgraph::storage::ComparatorWithU64TsImpl();
    on_disk.options_.compression = rocksdb::kNoCompression;
    on_disk.options_.wal_recovery_mode = rocksdb::WALRecoveryMode::kPointInTimeRecovery;
    on_disk.options_.wal_dir = data_directory / "rocksdb_wal";
    on_disk.options_.wal_compression = rocksdb::kNoCompression;

    std::vector<rocksdb::ColumnFamilyDescriptor> families;
    for (const auto *name : {"vertex", "edge", "default", "out_edges", "in_edges"}) {
      families.emplace_back(name, on_disk.options_);
    }

    std::vector<rocksdb::ColumnFamilyHandle *> handles;
    auto status = rocksdb::TransactionDB::Open(on_disk.options_,
                                               rocksdb::TransactionDBOptions(),
                                               (data_directory / "rocksdb_main_storage").string(),
                                               families,
                                               &handles,
                                               &on_disk.db_);
    ASSERT_TRUE(status.ok()) << status.ToString();

    const auto timestamp = memgraph::utils::StringTimestamp(1'000'000);
    status = on_disk.db_->Put(rocksdb::WriteOptions(),
                              handles.front(),
                              "|" + memgraph::storage::Gid::FromUint(kNestedGid).ToString(),
                              rocksdb::Slice{timestamp},
                              store.StringBuffer());
    EXPECT_TRUE(status.ok()) << status.ToString();

    for (auto *handle : handles) on_disk.db_->DestroyColumnFamilyHandle(handle);
  }
};

// A property value holds ids of its own: a map keys its entries by property ids, and a list can
// hold maps. Those ids are the on-disk database's, so a value stored unchanged keys its entries by
// whatever the receiving mapper has since given those numbers, which is a different name or no
// name at all.
TEST_F(FrozenFixtureTest, ReadsTheKeysInsideAPropertyValueUnderTheirOwnNames) {
  const auto data_directory = DataDirectoryHoldingACopyOfTheFixture();
  WriteAVertexCarryingNestedProperties(data_directory);

  memgraph::storage::Config in_memory_config{};
  in_memory_config.durability.storage_directory = working_directory / "in_memory";
  memgraph::storage::InMemoryStorage mem{in_memory_config};
  ASSERT_EQ(memgraph::storage::disk_migration::ImportGraph(data_directory, mem).vertices, 4);

  auto acc = mem.Access(memgraph::storage::READ);
  auto vertex = acc->FindVertex(memgraph::storage::Gid::FromUint(kNestedGid), View::NEW);
  ASSERT_TRUE(vertex.has_value());
  auto properties = vertex->Properties(View::NEW);
  ASSERT_TRUE(properties.has_value());

  std::map<std::string, PropertyValue> by_name;
  for (const auto &[id, value] : *properties) by_name.emplace(acc->PropertyToName(id), value);

  ASSERT_TRUE(by_name.contains("nested"));
  const auto &nested = by_name["nested"];
  ASSERT_TRUE(nested.IsMap());
  ASSERT_EQ(nested.ValueMap().size(), 1U);
  EXPECT_EQ(acc->PropertyToName(nested.ValueMap().begin()->first), "inner");
  EXPECT_EQ(nested.ValueMap().begin()->second, PropertyValue(int64_t{7}));

  ASSERT_TRUE(by_name.contains("deep"));
  const auto &deep = by_name["deep"];
  ASSERT_TRUE(deep.IsList());
  ASSERT_EQ(deep.ValueList().size(), 1U);
  ASSERT_TRUE(deep.ValueList().front().IsMap());
  const auto &leaf = deep.ValueList().front().ValueMap();
  ASSERT_EQ(leaf.size(), 1U);
  EXPECT_EQ(acc->PropertyToName(leaf.begin()->first), "leaf") << "a map inside a list is reached the same way";
  EXPECT_EQ(leaf.begin()->second, PropertyValue(std::string{"x"}));
}

TEST_F(FrozenFixtureTest, ImportsTheGraphTheOnDiskModeWrote) {
  const auto data_directory = DataDirectoryHoldingACopyOfTheFixture();
  ASSERT_TRUE(memgraph::storage::disk_migration::HasOnDiskGraph(data_directory));

  memgraph::storage::Config in_memory_config{};
  in_memory_config.durability.storage_directory = working_directory / "in_memory";
  memgraph::storage::InMemoryStorage mem{in_memory_config};

  const auto imported = memgraph::storage::disk_migration::ImportGraph(data_directory, mem);
  memgraph::storage::disk_migration::ImportSchema(data_directory, mem);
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

// Both questions are asked of every database that opens, including every one that never had
// anything to do with the withdrawn mode. A data directory that cannot be read answers neither,
// and has to say so rather than stopping the database from opening at all.
// Recording that a migration has started is what makes an interrupted one recoverable, so a
// startup that cannot record it must say so and stop. Writing to a file that could not be opened
// asserts rather than reporting, which would take the process down instead.
TEST(OnDiskMigrationMarker, RefusesWhenItCannotBeRecorded) {
  const auto root = TestDirectory("disk_unwritable_marker");
  std::filesystem::remove_all(root);
  const auto archive = root / memgraph::storage::disk_migration::kArchiveDirectory;
  std::filesystem::create_directories(archive);

  struct Restore {
    std::filesystem::path path;

    ~Restore() {
      std::error_code ignored;
      std::filesystem::permissions(path, std::filesystem::perms::owner_all, ignored);
      std::filesystem::remove_all(path.parent_path(), ignored);
    }
  } const restore{archive};

  // The directory is there, so creating it succeeds and only opening the file inside it fails.
  std::filesystem::permissions(archive, std::filesystem::perms::owner_read | std::filesystem::perms::owner_exec);

  EXPECT_THROW(memgraph::storage::disk_migration::BeginMigration(root), memgraph::utils::BasicException);
}

TEST(OnDiskGraphDetection, AnswersWithoutThrowingWhenTheDirectoryCannotBeRead) {
  const auto root = TestDirectory("disk_unreadable");
  std::filesystem::remove_all(root);
  std::filesystem::create_directories(root);

  struct Restore {
    std::filesystem::path path;

    ~Restore() {
      std::error_code ignored;
      std::filesystem::permissions(path, std::filesystem::perms::owner_all, ignored);
      std::filesystem::remove_all(path, ignored);
    }
  } const restore{root};

  std::filesystem::permissions(root, std::filesystem::perms::none);

  EXPECT_NO_THROW({ (void)memgraph::storage::disk_migration::HasOnDiskGraph(root); });
  EXPECT_NO_THROW({ (void)memgraph::storage::disk_migration::MigrationUnderway(root); });
}

// Detection sees the directory, not a readable database inside it, so the import has to survive
// being pointed at one it cannot open and say which directory refused.
TEST(OnDiskImport, ReportsADirectoryItCannotOpen) {
  const auto root = TestDirectory("disk_unopenable");
  std::filesystem::remove_all(root);
  std::filesystem::create_directories(root / "rocksdb_main_storage");
  ASSERT_TRUE(memgraph::storage::disk_migration::HasOnDiskGraph(root));

  memgraph::storage::Config config{};
  config.durability.storage_directory = root / "in_memory";
  memgraph::storage::InMemoryStorage mem{config};

  EXPECT_THROW(memgraph::storage::disk_migration::ImportGraph(root, mem), memgraph::utils::BasicException);

  std::filesystem::remove_all(root);
}

// Archiving the original is only safe if what replaced it is written down. Whether a database
// writes anything down is settled before it is constructed, and settled as "no" for an analytical
// one, so a migration has to put that right rather than inherit it.
TEST_F(FrozenFixtureTest, TheMigratedGraphOutlivesTheProcessWhateverDurabilityWasConfigured) {
  const auto data_directory = DataDirectoryHoldingACopyOfTheFixture();

  memgraph::storage::Config config{};
  memgraph::storage::UpdatePaths(config, data_directory);
  config.salient.storage_mode = memgraph::storage::StorageMode::IN_MEMORY_ANALYTICAL;
  config.durability.snapshot_wal_mode = memgraph::storage::Config::Durability::SnapshotWalMode::DISABLED;
  config.durability.recover_on_startup = true;

  {
    memgraph::utils::Gatekeeper<memgraph::dbms::Database> gatekeeper{config};
    auto db_acc = gatekeeper.access();
    ASSERT_TRUE(db_acc.has_value());
  }

  ASSERT_FALSE(memgraph::storage::disk_migration::HasOnDiskGraph(data_directory))
      << "the original has been archived, so it is no longer there to fall back on";

  memgraph::utils::Gatekeeper<memgraph::dbms::Database> reopened{config};
  auto db_acc = reopened.access();
  ASSERT_TRUE(db_acc.has_value());

  auto acc = db_acc->get()->storage()->Access(memgraph::storage::READ);
  size_t vertices = 0;
  for (auto vertex : acc->Vertices(View::NEW)) {
    (void)vertex;
    ++vertices;
  }
  EXPECT_EQ(vertices, 3) << "the graph must still be here, having been read in by the previous process";
}

// The graph and the schema commit separately, so a startup can die between them. The next one
// finds a graph already there and must finish the schema rather than deciding there is nothing
// left to do, or refusing because a graph it cannot account for is present.
TEST_F(FrozenFixtureTest, FinishesTheSchemaWhenAnEarlierStartupCommittedOnlyTheGraph) {
  const auto data_directory = DataDirectoryHoldingACopyOfTheFixture();

  // What a startup killed between the two commits leaves: marked, archived, graph in, schema not.
  memgraph::storage::disk_migration::BeginMigration(data_directory);
  const auto archive = memgraph::storage::disk_migration::Archive(data_directory);
  {
    memgraph::storage::Config seed{};
    memgraph::storage::UpdatePaths(seed, data_directory);
    memgraph::storage::InMemoryStorage mem{seed};
    memgraph::storage::disk_migration::ImportGraph(archive, mem);
    ASSERT_TRUE(mem.CreateSnapshot(true, "test").has_value()) << "the graph has to be here on the next open";
  }

  memgraph::storage::Config config{};
  memgraph::storage::UpdatePaths(config, data_directory);
  config.durability.recover_on_startup = true;
  memgraph::utils::Gatekeeper<memgraph::dbms::Database> gatekeeper{config};
  auto db_acc = gatekeeper.access();
  ASSERT_TRUE(db_acc.has_value()) << "a graph an earlier startup committed must not stop this one";

  auto acc = db_acc->get()->storage()->Access(memgraph::storage::READ);
  EXPECT_THAT(acc->ListAllIndices().label, ::testing::ElementsAre(acc->NameToLabel("Person")))
      << "the schema the earlier startup never got to must be recreated";
  EXPECT_FALSE(memgraph::storage::disk_migration::MigrationUnderway(data_directory));
}

// Detection looks at one of the eight directories, so an archive interrupted partway leaves that
// one moved and the rest behind. Archiving only when that one is still there would read a database
// whose schema was recorded in directories left outside the archive.
TEST_F(FrozenFixtureTest, FinishesAnArchiveAnEarlierStartupLeftPartlyDone) {
  const auto data_directory = DataDirectoryHoldingACopyOfTheFixture();

  memgraph::storage::disk_migration::BeginMigration(data_directory);
  const auto archive = data_directory / memgraph::storage::disk_migration::kArchiveDirectory;
  std::filesystem::rename(data_directory / "rocksdb_main_storage", archive / "rocksdb_main_storage");
  ASSERT_FALSE(memgraph::storage::disk_migration::HasOnDiskGraph(data_directory))
      << "the directory detection keys on has already moved";
  ASSERT_TRUE(std::filesystem::exists(data_directory / "rocksdb_durability"))
      << "while the one holding the schema has not";

  memgraph::storage::Config config{};
  memgraph::storage::UpdatePaths(config, data_directory);
  config.durability.recover_on_startup = true;
  memgraph::utils::Gatekeeper<memgraph::dbms::Database> gatekeeper{config};
  auto db_acc = gatekeeper.access();
  ASSERT_TRUE(db_acc.has_value());

  auto acc = db_acc->get()->storage()->Access(memgraph::storage::READ);
  EXPECT_THAT(acc->ListAllIndices().label, ::testing::ElementsAre(acc->NameToLabel("Person")))
      << "the schema must survive an archive that was interrupted";
  EXPECT_EQ(acc->ListAllConstraints().existence.size(), 1U);
}

// A migration that cannot read the data must leave it where the next attempt will look, so that
// fixing whatever refused the import and restarting is enough.
TEST(OnDiskImport, AFailedMigrationLeavesTheDataToBeFoundAgain) {
  const auto root = TestDirectory("disk_failed_migration");
  std::filesystem::remove_all(root);
  std::filesystem::create_directories(root / "rocksdb_main_storage");
  ASSERT_TRUE(memgraph::storage::disk_migration::HasOnDiskGraph(root));

  memgraph::storage::Config config{};
  memgraph::storage::UpdatePaths(config, root);
  config.durability.recover_on_startup = true;
  bool refused = false;
  try {
    memgraph::utils::Gatekeeper<memgraph::dbms::Database> gatekeeper{config};
    auto db_acc = gatekeeper.access();
  } catch (const memgraph::utils::BasicException &) {
    refused = true;
  }
  EXPECT_TRUE(refused) << "a database whose on-disk data cannot be read must not open silently";

  EXPECT_TRUE(memgraph::storage::disk_migration::HasOnDiskGraph(root))
      << "the on-disk data must be back where a retry looks for it";

  std::filesystem::remove_all(root);
}

// Only a database carrying on-disk data has its storage mode decided for it. Any other database
// keeps the mode it was configured with, which is the only record of an analytical tenant.
TEST(DatabaseStorageMode, OpeningADatabaseKeepsItsConfiguredMode) {
  const auto root = TestDirectory("disk_migration_mode");
  std::filesystem::remove_all(root);

  memgraph::storage::Config config{};
  memgraph::storage::UpdatePaths(config, root);
  config.salient.storage_mode = memgraph::storage::StorageMode::IN_MEMORY_ANALYTICAL;

  memgraph::utils::Gatekeeper<memgraph::dbms::Database> gatekeeper{config};
  auto db_acc = gatekeeper.access();
  ASSERT_TRUE(db_acc.has_value());

  EXPECT_EQ(db_acc->get()->GetStorageMode(), memgraph::storage::StorageMode::IN_MEMORY_ANALYTICAL);

  std::filesystem::remove_all(root);
}

// The on-disk mode wrote no snapshots or WAL, so in-memory durability in the same data directory
// is left over from an earlier in-memory life of it, and recovery replays it before the import
// runs. Merging the two would hand back data the operator deleted, and whether the gids happen to
// collide decides only whether they are told. The import refuses a target that already holds a
// graph.
TEST_F(FrozenFixtureTest, RefusesToImportOnTopOfAGraphThatIsAlreadyThere) {
  const auto data_directory = DataDirectoryHoldingACopyOfTheFixture();

  memgraph::storage::Config in_memory_config{};
  in_memory_config.durability.storage_directory = working_directory / "in_memory";
  memgraph::storage::InMemoryStorage mem{in_memory_config};
  {
    // A gid far above any the fixture uses. A colliding one would be refused by the gid check
    // alone, which is luck rather than a decision, and says nothing about the case that silently
    // merges.
    auto acc = mem.UniqueAccess();
    auto *repl_acc = static_cast<memgraph::storage::ReplicationAccessor *>(acc.get());
    ASSERT_TRUE(repl_acc->CreateVertexEx(memgraph::storage::Gid::FromUint(1'000'000)).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  EXPECT_THROW(memgraph::storage::disk_migration::ImportGraph(data_directory, mem), memgraph::utils::BasicException);
}

// Refusing has to leave the data directory as it was found. A migration recorded as started and
// then refused reads, on the next startup, as one an earlier startup imported and did not record:
// the recovered graph is taken for the imported one, and the on-disk data is archived unread.
TEST_F(FrozenFixtureTest, RefusingAnImportLeavesNothingBehindThatWouldSkipItNextTime) {
  const auto data_directory = DataDirectoryHoldingACopyOfTheFixture();

  // An earlier in-memory life of this data directory, which recovery replays before the import.
  {
    memgraph::storage::Config config{};
    memgraph::storage::UpdatePaths(config, data_directory);
    memgraph::storage::InMemoryStorage mem{config};
    {
      auto acc = mem.Access(memgraph::storage::WRITE);
      acc->CreateVertex();
      ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    }
    ASSERT_TRUE(mem.CreateSnapshot(true, "an earlier in-memory life").has_value());
  }

  const auto open_over_it = [&data_directory] {
    memgraph::storage::Config config{};
    memgraph::storage::UpdatePaths(config, data_directory);
    config.durability.recover_on_startup = true;
    memgraph::utils::Gatekeeper<memgraph::dbms::Database> gatekeeper{config};
    auto db_acc = gatekeeper.access();
  };

  EXPECT_THROW(open_over_it(), memgraph::utils::BasicException);
  EXPECT_FALSE(memgraph::storage::disk_migration::MigrationUnderway(data_directory))
      << "a migration that never began must not be recorded as underway";
  EXPECT_TRUE(memgraph::storage::disk_migration::HasOnDiskGraph(data_directory))
      << "and the on-disk data must still be where the next attempt looks";

  EXPECT_THROW(open_over_it(), memgraph::utils::BasicException)
      << "the second startup must refuse for the same reason, not archive the data unread";
  EXPECT_TRUE(memgraph::storage::disk_migration::HasOnDiskGraph(data_directory));
}

// Removing the marker is how a finished migration was recorded, so a removal that fails leaves a
// finished migration looking owed. Every later startup then redefines the schema the operator has
// since changed, and one that finds the graph emptied imports the archive over it again.
TEST_F(FrozenFixtureTest, DoesNotRunAgainOnceTheMigrationHasFinished) {
  const auto data_directory = DataDirectoryHoldingACopyOfTheFixture();

  const auto open_over_it = [&data_directory](auto &&use) {
    memgraph::storage::Config config{};
    memgraph::storage::UpdatePaths(config, data_directory);
    config.durability.recover_on_startup = true;
    config.durability.snapshot_on_exit = true;
    memgraph::utils::Gatekeeper<memgraph::dbms::Database> gatekeeper{config};
    auto db_acc = gatekeeper.access();
    ASSERT_TRUE(db_acc.has_value());
    use(*db_acc->get()->storage());
  };

  open_over_it([](memgraph::storage::Storage &storage) {
    auto acc = storage.UniqueAccess();
    ASSERT_TRUE(acc->DropIndex(acc->NameToLabel("Person")).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  });

  // What a removal that failed leaves behind.
  const auto marker = data_directory / memgraph::storage::disk_migration::kArchiveDirectory /
                      memgraph::storage::disk_migration::kIncompleteMarker;
  std::ofstream{marker} << "a marker that could not be removed\n";
  ASSERT_TRUE(std::filesystem::exists(marker));

  open_over_it([](memgraph::storage::Storage &storage) {
    auto acc = storage.Access(memgraph::storage::READ);
    EXPECT_TRUE(acc->ListAllIndices().label.empty()) << "a finished migration must not define the schema again";
    size_t vertices = 0;
    for (auto vertex : acc->Vertices(View::NEW)) {
      (void)vertex;
      ++vertices;
    }
    EXPECT_EQ(vertices, 3) << "nor import the archive a second time";
  });
}

// A startup killed after the archive but before the import committed leaves the data in the
// archive and nothing in the data directory to find. The marker is what the next startup reads to
// know the migration is owed, and it finishes it rather than coming up empty.
TEST_F(FrozenFixtureTest, ResumesAMigrationAnEarlierStartupDidNotFinish) {
  const auto data_directory = DataDirectoryHoldingACopyOfTheFixture();

  // Exactly what the interrupted startup had done: marked, archived, nothing imported.
  memgraph::storage::disk_migration::BeginMigration(data_directory);
  const auto archive = memgraph::storage::disk_migration::Archive(data_directory);
  ASSERT_FALSE(memgraph::storage::disk_migration::HasOnDiskGraph(data_directory))
      << "the interrupted state is one where nothing is left to find in the data directory";
  ASSERT_TRUE(memgraph::storage::disk_migration::MigrationUnderway(data_directory));

  memgraph::storage::Config config{};
  memgraph::storage::UpdatePaths(config, data_directory);
  config.durability.recover_on_startup = true;
  memgraph::utils::Gatekeeper<memgraph::dbms::Database> gatekeeper{config};
  auto db_acc = gatekeeper.access();
  ASSERT_TRUE(db_acc.has_value());

  auto acc = db_acc->get()->storage()->Access(memgraph::storage::READ);
  size_t vertices = 0;
  for (auto vertex : acc->Vertices(View::NEW)) {
    (void)vertex;
    ++vertices;
  }
  EXPECT_EQ(vertices, 3) << "the owed migration must be finished, not skipped";
  EXPECT_FALSE(memgraph::storage::disk_migration::MigrationUnderway(data_directory))
      << "and recorded as done, so the next startup does not look again";
}

// An on-disk dataset too large to read into memory needs a way to start the instance at all. The
// data is left where it is, so a later startup with more memory still finds it.
TEST_F(FrozenFixtureTest, LeavesTheDataAloneWhenMigrationIsTurnedOff) {
  const auto data_directory = DataDirectoryHoldingACopyOfTheFixture();
  const auto main_storage_directory = data_directory / "rocksdb_main_storage";

  const bool previous = FLAGS_storage_migrate_from_on_disk;
  FLAGS_storage_migrate_from_on_disk = false;

  struct Restore {
    bool to;

    ~Restore() { FLAGS_storage_migrate_from_on_disk = to; }
  } const restore{previous};

  memgraph::storage::Config config{};
  memgraph::storage::UpdatePaths(config, data_directory);
  config.durability.recover_on_startup = true;
  memgraph::utils::Gatekeeper<memgraph::dbms::Database> gatekeeper{config};
  auto db_acc = gatekeeper.access();
  ASSERT_TRUE(db_acc.has_value());

  auto acc = db_acc->get()->storage()->Access(memgraph::storage::READ);
  size_t vertices = 0;
  for (auto vertex : acc->Vertices(View::NEW)) {
    (void)vertex;
    ++vertices;
  }
  EXPECT_EQ(vertices, 0) << "nothing was read in";
  EXPECT_TRUE(std::filesystem::exists(main_storage_directory)) << "and nothing was moved";
  EXPECT_FALSE(memgraph::storage::disk_migration::MigrationUnderway(data_directory))
      << "a migration that was never started must not look interrupted";
}

// The import is safe to archive the original behind only because it is made durable. An instance
// that does not read its durability back gets the graph for one run and an empty database after
// it, and nothing looks at the archive again. The data is left where it is instead.
TEST_F(FrozenFixtureTest, LeavesTheDataAloneWhenRecoveryIsTurnedOff) {
  const auto data_directory = DataDirectoryHoldingACopyOfTheFixture();

  memgraph::storage::Config config{};
  memgraph::storage::UpdatePaths(config, data_directory);
  config.durability.recover_on_startup = false;
  memgraph::utils::Gatekeeper<memgraph::dbms::Database> gatekeeper{config};
  auto db_acc = gatekeeper.access();
  ASSERT_TRUE(db_acc.has_value());

  auto acc = db_acc->get()->storage()->Access(memgraph::storage::READ);
  size_t vertices = 0;
  for (auto vertex : acc->Vertices(View::NEW)) {
    (void)vertex;
    ++vertices;
  }
  EXPECT_EQ(vertices, 0) << "nothing was read in";
  EXPECT_TRUE(memgraph::storage::disk_migration::HasOnDiskGraph(data_directory)) << "and nothing was moved";
  EXPECT_FALSE(memgraph::storage::disk_migration::MigrationUnderway(data_directory))
      << "a migration that was never started must not look interrupted";
}

// Turning the migration off is the way out of one that keeps failing, so it has to leave the
// migration where it stands. Clearing the marker or moving the archive back would turn the escape
// hatch into the thing that loses the data.
TEST_F(FrozenFixtureTest, TurningMigrationOffLeavesOneAlreadyUnderwayWhereItStands) {
  const auto data_directory = DataDirectoryHoldingACopyOfTheFixture();

  // Marked and archived, with nothing imported: an interrupted startup.
  memgraph::storage::disk_migration::BeginMigration(data_directory);
  const auto archive = memgraph::storage::disk_migration::Archive(data_directory);
  ASSERT_TRUE(memgraph::storage::disk_migration::MigrationUnderway(data_directory));

  const bool previous = FLAGS_storage_migrate_from_on_disk;
  FLAGS_storage_migrate_from_on_disk = false;

  struct Restore {
    bool to;

    ~Restore() { FLAGS_storage_migrate_from_on_disk = to; }
  } const restore{previous};

  {
    memgraph::storage::Config config{};
    memgraph::storage::UpdatePaths(config, data_directory);
    config.durability.recover_on_startup = true;
    memgraph::utils::Gatekeeper<memgraph::dbms::Database> gatekeeper{config};
    auto db_acc = gatekeeper.access();
    ASSERT_TRUE(db_acc.has_value());
  }

  EXPECT_TRUE(memgraph::storage::disk_migration::MigrationUnderway(data_directory))
      << "the migration must still be owed";
  EXPECT_TRUE(std::filesystem::exists(archive / "rocksdb_main_storage")) << "and its data must still be in the archive";
}

// The archive is kept for the operator, not served, so what the database reports using on disk is
// what its own in-memory durability occupies. Counting the archive would report a migrated
// database as holding the whole dataset twice.
TEST_F(FrozenFixtureTest, ReportedDiskUsageLeavesOutTheArchive) {
  const auto data_directory = DataDirectoryHoldingACopyOfTheFixture();

  memgraph::storage::Config config{};
  memgraph::storage::UpdatePaths(config, data_directory);
  config.durability.recover_on_startup = true;
  memgraph::utils::Gatekeeper<memgraph::dbms::Database> gatekeeper{config};
  auto db_acc = gatekeeper.access();
  ASSERT_TRUE(db_acc.has_value());

  const auto archive = data_directory / memgraph::storage::disk_migration::kArchiveDirectory;
  const auto archived_bytes = memgraph::utils::GetDirDiskUsage<false>(archive);
  ASSERT_GT(archived_bytes, 0U) << "nothing was archived, so the exclusion would be untested";

  const auto reported = db_acc->get()->GetInfo().storage_info.disk_usage;
  EXPECT_LT(reported, memgraph::utils::GetDirDiskUsage<false>(data_directory))
      << "the archived bytes must not be reported as the database's own";
}

TEST_F(FrozenFixtureTest, ADatabaseOpeningOverItMigratesAndArchivesIt) {
  const auto data_directory = DataDirectoryHoldingACopyOfTheFixture();
  const auto main_storage_directory = data_directory / "rocksdb_main_storage";
  ASSERT_TRUE(std::filesystem::exists(main_storage_directory));

  memgraph::storage::Config config{};
  memgraph::storage::UpdatePaths(config, data_directory);
  config.durability.recover_on_startup = true;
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
  EXPECT_TRUE(std::filesystem::exists(data_directory / memgraph::storage::disk_migration::kArchiveDirectory /
                                      main_storage_directory.filename()))
      << "the original data must be archived, not deleted";
}
