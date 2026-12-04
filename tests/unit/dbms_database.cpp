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
#include <optional>

#include "dbms/database_handler.hpp"
#include "dbms/global.hpp"
#include "memory/db_arena.hpp"
#include "metrics/prometheus_metrics.hpp"

#include "license/license.hpp"
#include "query_plan_common.hpp"
#include "replication/state.hpp"
#include "storage/v2/view.hpp"
#include "tests/test_commit_args_helper.hpp"

std::filesystem::path storage_directory{std::filesystem::temp_directory_path() / "MG_test_unit_dbms_database"};

memgraph::storage::Config default_conf(std::string name = "") {
  return {.durability = {.storage_directory = storage_directory / name,
                         .snapshot_wal_mode =
                             memgraph::storage::Config::Durability::SnapshotWalMode::PERIODIC_SNAPSHOT_WITH_WAL},
          .disk = {.main_storage_directory = storage_directory / name / "disk"},
          .salient.name = name.empty() ? std::string{"memgraph"} : name};
}

class DBMS_Database : public ::testing::Test {
 protected:
  void SetUp() override { Clear(); }

  void TearDown() override { Clear(); }

 private:
  void Clear() {
    if (std::filesystem::exists(storage_directory)) {
      std::filesystem::remove_all(storage_directory);
    }
  }
};

#ifdef MG_ENTERPRISE
TEST_F(DBMS_Database, New) {
  memgraph::dbms::DatabaseHandler db_handler;
  {
    ASSERT_FALSE(db_handler.GetConfig("db1"));
  }
  {  // With custom config
    memgraph::storage::Config db_config{
        .durability = {.storage_directory = storage_directory / "db2",
                       .snapshot_wal_mode =
                           memgraph::storage::Config::Durability::SnapshotWalMode::PERIODIC_SNAPSHOT_WITH_WAL},
        .disk = {.main_storage_directory = storage_directory / "disk"},
        .salient.name = "db2"};
    auto db2 = db_handler.New(db_config, nullptr, {});
    ASSERT_TRUE(db2.has_value() && db2.value());
    ASSERT_TRUE(std::filesystem::exists(storage_directory / "db2"));
  }
  {
    // With default config
    auto db3 = db_handler.New(default_conf("db3"), nullptr, {});
    ASSERT_TRUE(db3.has_value() && db3.value());
    ASSERT_TRUE(std::filesystem::exists(storage_directory / "db3"));
    auto db4 = db_handler.New(default_conf("four"), nullptr, {});
    ASSERT_TRUE(db4.has_value() && db4.value());
    ASSERT_TRUE(std::filesystem::exists(storage_directory / "four"));
    auto db5 = db_handler.New(default_conf("db3"), nullptr, {});
    ASSERT_EQ(db5, std::unexpected{memgraph::dbms::NewError::EXISTS});
  }

  auto all = db_handler.All();
  std::sort(all.begin(), all.end());
  ASSERT_EQ(all.size(), 3);
  ASSERT_EQ(all[0], "db2");
  ASSERT_EQ(all[1], "db3");
  ASSERT_EQ(all[2], "four");
}

TEST_F(DBMS_Database, Get) {
  memgraph::dbms::DatabaseHandler db_handler;

  auto db1 = db_handler.New(default_conf("db1"), nullptr, {});
  auto db2 = db_handler.New(default_conf("db2"), nullptr, {});
  auto db3 = db_handler.New(default_conf("db3"), nullptr, {});

  ASSERT_TRUE(db1.has_value());
  ASSERT_TRUE(db2.has_value());
  ASSERT_TRUE(db3.has_value());

  auto get_db1 = db_handler.Get("db1");
  auto get_db2 = db_handler.Get("db2");
  auto get_db3 = db_handler.Get("db3");

  ASSERT_TRUE(get_db1 && *get_db1 == db1.value());
  ASSERT_TRUE(get_db2 && *get_db2 == db2.value());
  ASSERT_TRUE(get_db3 && *get_db3 == db3.value());

  ASSERT_FALSE(db_handler.Get("db123"));
  ASSERT_FALSE(db_handler.Get("db2 "));
  ASSERT_FALSE(db_handler.Get(" db3"));
}

TEST_F(DBMS_Database, Delete) {
  memgraph::dbms::DatabaseHandler db_handler;

  auto db1 = db_handler.New(default_conf("db1"), nullptr, {});
  auto db2 = db_handler.New(default_conf("db2"), nullptr, {});
  auto db3 = db_handler.New(default_conf("db3"), nullptr, {});

  ASSERT_TRUE(db1.has_value());
  ASSERT_TRUE(db2.has_value());
  ASSERT_TRUE(db3.has_value());

  {
    // Release accessor to storage
    db1.value().reset();
    // Delete from handler
    ASSERT_TRUE(db_handler.TryDelete("db1"));
    ASSERT_FALSE(db_handler.Get("db1"));
    auto all = db_handler.All();
    std::sort(all.begin(), all.end());
    ASSERT_EQ(all.size(), 2);
    ASSERT_EQ(all[0], "db2");
    ASSERT_EQ(all[1], "db3");
  }

  {
    ASSERT_THROW(db_handler.TryDelete("db0"), memgraph::utils::BasicException);
    ASSERT_THROW(db_handler.TryDelete("db1"), memgraph::utils::BasicException);
    auto all = db_handler.All();
    std::sort(all.begin(), all.end());
    ASSERT_EQ(all.size(), 2);
    ASSERT_EQ(all[0], "db2");
    ASSERT_EQ(all[1], "db3");
  }
}

TEST_F(DBMS_Database, DeleteAndRecover) {
  memgraph::license::global_license_checker.EnableTesting();
  memgraph::dbms::DatabaseHandler db_handler;

  {
    auto db1 = db_handler.New(default_conf("db1"), nullptr, {});
    auto db2 = db_handler.New(default_conf("db2"), nullptr, {});

    memgraph::storage::Config conf_w_snap{
        .durability = {.storage_directory = storage_directory / "db3",
                       .snapshot_wal_mode =
                           memgraph::storage::Config::Durability::SnapshotWalMode::PERIODIC_SNAPSHOT_WITH_WAL,
                       .snapshot_on_exit = true},
        .disk = {.main_storage_directory = storage_directory / "db3" / "disk"},
        .salient.name = "db3"};

    auto db3 = db_handler.New(conf_w_snap, nullptr, {});

    ASSERT_TRUE(db1.has_value());
    ASSERT_TRUE(db2.has_value());
    ASSERT_TRUE(db3.has_value());

    // Add data to graphs
    {
      const memgraph::memory::DbArenaScope arena_scope{&db1.value()->Arena()};
      auto storage_dba = db1.value()->Access(memgraph::storage::WRITE);
      memgraph::query::DbAccessor dba{storage_dba.get()};
      memgraph::query::VertexAccessor v1{dba.InsertVertex()};
      memgraph::query::VertexAccessor v2{dba.InsertVertex()};
      ASSERT_TRUE(v1.AddLabel(dba.NameToLabel("l11")).has_value());
      ASSERT_TRUE(v2.AddLabel(dba.NameToLabel("l12")).has_value());
      ASSERT_TRUE(dba.Commit(memgraph::tests::MakeMainCommitArgs()).has_value());
    }
    {
      const memgraph::memory::DbArenaScope arena_scope{&db3.value()->Arena()};
      auto storage_dba = db3.value()->Access(memgraph::storage::WRITE);
      memgraph::query::DbAccessor dba{storage_dba.get()};
      memgraph::query::VertexAccessor v1{dba.InsertVertex()};
      memgraph::query::VertexAccessor v2{dba.InsertVertex()};
      memgraph::query::VertexAccessor v3{dba.InsertVertex()};
      ASSERT_TRUE(v1.AddLabel(dba.NameToLabel("l31")).has_value());
      ASSERT_TRUE(v2.AddLabel(dba.NameToLabel("l32")).has_value());
      ASSERT_TRUE(v3.AddLabel(dba.NameToLabel("l33")).has_value());
      ASSERT_TRUE(dba.Commit(memgraph::tests::MakeMainCommitArgs()).has_value());
    }
  }

  // Delete from handler
  ASSERT_TRUE(db_handler.TryDelete("db1"));
  ASSERT_TRUE(db_handler.TryDelete("db2"));
  ASSERT_TRUE(db_handler.TryDelete("db3"));

  {
    // Recover graphs (only db3)
    auto db1 = db_handler.New(default_conf("db1"), nullptr, {});
    auto db2 = db_handler.New(default_conf("db2"), nullptr, {});

    memgraph::storage::Config conf_w_rec{
        .durability = {.storage_directory = storage_directory / "db3",
                       .recover_on_startup = true,
                       .snapshot_wal_mode =
                           memgraph::storage::Config::Durability::SnapshotWalMode::PERIODIC_SNAPSHOT_WITH_WAL},
        .disk = {.main_storage_directory = storage_directory / "db3" / "disk"},
        .salient.name = "db3"};

    auto db3 = db_handler.New(conf_w_rec, nullptr, {});

    // Check content
    {
      // Empty
      const memgraph::memory::DbArenaScope arena_scope{&db1.value()->Arena()};
      auto storage_dba = db1.value()->Access(memgraph::storage::WRITE);
      memgraph::query::DbAccessor dba{storage_dba.get()};
      ASSERT_EQ(dba.VerticesCount(), 0);
    }
    {
      // Empty
      const memgraph::memory::DbArenaScope arena_scope{&db2.value()->Arena()};
      auto storage_dba = db2.value()->Access(memgraph::storage::WRITE);
      memgraph::query::DbAccessor dba{storage_dba.get()};
      ASSERT_EQ(dba.VerticesCount(), 0);
    }
    {
      // Full
      const memgraph::memory::DbArenaScope arena_scope{&db3.value()->Arena()};
      auto storage_dba = db3.value()->Access(memgraph::storage::WRITE);
      memgraph::query::DbAccessor dba{storage_dba.get()};
      ASSERT_EQ(dba.VerticesCount(), 3);
    }
  }
}

// The metrics registration is made before recovery runs, so it must follow the uuid recovery adopts.
TEST_F(DBMS_Database, MetricsFollowUuidAdoptedDuringRecovery) {
  memgraph::license::global_license_checker.EnableTesting();
  memgraph::dbms::DatabaseHandler db_handler;

  auto make_conf = [](memgraph::utils::UUID uuid, bool recover) {
    memgraph::storage::Config conf{
        .durability = {.storage_directory = storage_directory / "recov",
                       .recover_on_startup = recover,
                       .snapshot_wal_mode =
                           memgraph::storage::Config::Durability::SnapshotWalMode::PERIODIC_SNAPSHOT_WITH_WAL,
                       .snapshot_on_exit = true},
        .disk = {.main_storage_directory = storage_directory / "recov" / "disk"},
        .salient.name = "recov"};
    conf.salient.uuid = uuid;
    return conf;
  };

  memgraph::utils::UUID const snapshot_uuid{};
  {
    auto db = db_handler.New(make_conf(snapshot_uuid, false), nullptr, {});
    ASSERT_TRUE(db.has_value());
    const memgraph::memory::DbArenaScope arena_scope{&db.value()->Arena()};
    auto storage_dba = db.value()->Access(memgraph::storage::WRITE);
    memgraph::query::DbAccessor dba{storage_dba.get()};
    dba.InsertVertex();
    ASSERT_TRUE(dba.Commit(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  ASSERT_TRUE(db_handler.TryDelete("recov"));

  // Rebuild from the snapshot, with a config carrying a different uuid.
  memgraph::utils::UUID const config_uuid{};
  ASSERT_NE(std::string(config_uuid), std::string(snapshot_uuid));
  auto db = db_handler.New(make_conf(config_uuid, true), nullptr, {});
  ASSERT_TRUE(db.has_value());

  ASSERT_EQ(std::string(db.value()->uuid()), std::string(snapshot_uuid));

  EXPECT_TRUE(memgraph::metrics::Metrics().GetDbMetricsInfo(db.value()->uuid()).has_value());
}

#endif
