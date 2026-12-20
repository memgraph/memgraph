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

#include <sys/resource.h>
#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <thread>
#include <vector>

#include "auth/auth.hpp"
#include "communication/bolt/v1/value.hpp"
#include "communication/result_stream_faker.hpp"
#include "dbms/dbms_handler.hpp"
#include "flags/run_time_configurable.hpp"
#include "glue/communication.hpp"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "interpreter_faker.hpp"
#include "license/license.hpp"
#include "mg_procedure.h"
#include "parameters/parameters.hpp"
#include "query/auth_checker.hpp"
#include "query/config.hpp"
#include "query/exceptions.hpp"
#include "query/interpreter.hpp"
#include "query/interpreter_context.hpp"
#include "query/metadata.hpp"
#include "query/procedure/mg_procedure_impl.hpp"
#include "query/stream.hpp"
#include "query/typed_value.hpp"
#include "query_common.hpp"
#include "replication/state.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/isolation_level.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/storage_mode.hpp"
#include "utils/logging.hpp"
#include "utils/lru_cache.hpp"
#include "utils/synchronized.hpp"
#include "versioning/version_store.hpp"

import memgraph.csv.parsing;

namespace {
std::set<std::string> GetDirs(auto path) {
  std::set<std::string> dirs;
  // Clean the unused directories
  for (const auto &entry : std::filesystem::directory_iterator(path)) {
    const auto &name = entry.path().filename().string();
    if (entry.is_directory() && !name.empty() && name.front() != '.') {
      dirs.emplace(name);
    }
  }
  return dirs;
}

auto RunMtQuery(auto &interpreter, const std::string &query, std::optional<std::string_view> res = std::nullopt) {
  auto [stream, qid] = interpreter.Prepare(query);
  ASSERT_EQ(stream.GetHeader().size(), 1U);
  EXPECT_EQ(stream.GetHeader()[0], "STATUS");
  interpreter.Pull(&stream, 1);
  ASSERT_EQ(stream.GetSummary().count("has_more"), 1);
  ASSERT_FALSE(stream.GetSummary().at("has_more").ValueBool());
  ASSERT_EQ(stream.GetResults()[0].size(), 1U);
  if (res) ASSERT_EQ(stream.GetResults()[0][0].ValueString(), *res);
}

auto RunQuery(auto &interpreter, const std::string &query) {
  auto [stream, qid] = interpreter.Prepare(query);
  interpreter.Pull(&stream);
  return stream.GetResults();
}

void UseDatabase(auto &interpreter, const std::string &name, std::optional<std::string_view> res = std::nullopt) {
  RunMtQuery(interpreter, "USE DATABASE " + name, res);
}

void DropDatabase(auto &interpreter, const std::string &name, std::optional<std::string_view> res = std::nullopt) {
  RunMtQuery(interpreter, "DROP DATABASE " + name, res);
}

void ForceDropDatabase(auto &interpreter, const std::string &name, std::string_view res) {
  RunMtQuery(interpreter, "DROP DATABASE " + name + " FORCE", res);
}

void RenameDatabase(auto &interpreter, const std::string &old_name, const std::string &new_name,
                    std::optional<std::string_view> res = std::nullopt) {
  RunMtQuery(interpreter, "RENAME DATABASE " + old_name + " TO " + new_name, res);
}

template <typename Pred>
bool PollUntil(Pred &&pred, std::chrono::steady_clock::duration timeout) {
  using clk = std::chrono::steady_clock;
  auto const deadline = clk::now() + timeout;
  while (!std::forward<Pred>(pred)()) {
    if (clk::now() >= deadline) return false;
    std::this_thread::sleep_for(std::chrono::milliseconds{10});
  }
  return true;
}

}  // namespace

class MultiTenantTest : public ::testing::Test {
 public:
  std::filesystem::path data_directory = std::filesystem::temp_directory_path() / "MG_tests_unit_multi_tenancy";

  MultiTenantTest() = default;

  memgraph::storage::Config config{
      [&]() {
        memgraph::storage::Config config{};
        UpdatePaths(config, data_directory);
        return config;
      }()  // iile
  };

  struct MinMemgraph {
    explicit MinMemgraph(const memgraph::storage::Config &conf)
        : settings{conf.durability.storage_directory / "settings"},
          auth{conf.durability.storage_directory / "auth", memgraph::auth::Auth::Config{/* default */}},
          parameters{conf.durability.storage_directory},
          repl_state{ReplicationStateRootPath(conf)},
          dbms{conf},
          interpreter_context{{},
                              &settings,
                              &parameters,
                              &dbms,
                              &repl_state,
                              system,
                              nullptr
#ifdef MG_ENTERPRISE
                              ,
                              nullptr,
                              nullptr
#endif
          } {
      memgraph::license::RegisterLicenseSettings(memgraph::license::global_license_checker, settings);
      memgraph::flags::run_time::Initialize(settings);
      memgraph::license::global_license_checker.EnableTesting();
    }

    auto NewInterpreter() { return InterpreterFaker{&interpreter_context, dbms.Get()}; }

    memgraph::utils::Settings settings;
    memgraph::auth::SynchedAuth auth;
    memgraph::system::System system;
    memgraph::parameters::Parameters parameters;
    memgraph::utils::Synchronized<memgraph::replication::ReplicationState, memgraph::utils::RWSpinLock> repl_state;
    memgraph::dbms::DbmsHandler dbms;
    memgraph::query::InterpreterContext interpreter_context;
  };

  void SetUp() override {
    TearDown();
    min_mg.emplace(config);
  }

  void TearDown() override {
    min_mg.reset();
    if (std::filesystem::exists(data_directory)) std::filesystem::remove_all(data_directory);
  }

  auto NewInterpreter() { return min_mg->NewInterpreter(); }

  auto &DBMS() { return min_mg->dbms; }

  auto &Parameters() { return min_mg->parameters; }

  // main() wires this arm; a test that exercises a uuid-retiring path has to wire it itself.
  void WireParameterPurge() {
    min_mg->dbms.SetOnUuidRetired(
        [this](memgraph::utils::UUID const &uuid) { [[maybe_unused]] auto purged = Parameters().DeleteScope(uuid); });
  }

  // Helper function to clean up databases before tests
  void CleanupDatabases() {
    auto interpreter = this->NewInterpreter();
    // Try to drop any existing test databases
    std::vector<std::string> test_dbs = {"rename_db1",
                                         "rename_db2",
                                         "rename_db3",
                                         "renamed_db1",
                                         "renamed_db2",
                                         "renamed_db3",
                                         "rename_error_db1",
                                         "rename_error_db2",
                                         "rename_concurrent_db",
                                         "renamed_concurrent_db",
                                         "rename_tx_db",
                                         "renamed_tx_db",
                                         "multi_rename_db1",
                                         "multi_rename_db2",
                                         "multi_rename_db3",
                                         "renamed_multi_db1",
                                         "renamed_multi_db2",
                                         "renamed_multi_db3"};

    for (const auto &db_name : test_dbs) {
      try {
        // First switch to default database to ensure we're not using the target database
        UseDatabase(interpreter, memgraph::dbms::kDefaultDB.data());
        DropDatabase(interpreter, db_name);
      } catch (...) {
        // Ignore errors if database doesn't exist or can't be dropped
      }
    }
  }

  std::optional<MinMemgraph> min_mg;
};

// SHOW BRANCHES FOR DATABASE lists the named database's branches (the caller's branch is not in it) and is prepared
// against it: the Bolt layer authorizes the prepared query against its reported database.
TEST_F(MultiTenantTest, ShowBranchesForDatabaseListsTheNamedDatabase) {
  min_mg.reset();
  config.experimental_versioning = true;
  min_mg.emplace(config);
  auto caller = this->NewInterpreter();
  RunMtQuery(caller, "CREATE DATABASE db1", "Successfully created database db1");
  ASSERT_TRUE(DBMS().Get("db1")->version_store()->CreateBranch("feature"));

  const auto rows = RunQuery(caller, "SHOW BRANCHES FOR DATABASE db1");
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][0].ValueString(), "main");
  EXPECT_FALSE(rows[0][2].ValueBool());
  EXPECT_EQ(rows[1][0].ValueString(), "feature");
  EXPECT_THROW(RunQuery(caller, "SHOW BRANCHES FOR DATABASE nope"), memgraph::query::QueryRuntimeException);
  const auto listed = caller.interpreter.Prepare(
      "SHOW BRANCHES FOR DATABASE db1", [](auto *) { return memgraph::storage::ExternalPropertyValue::map_t{}; }, {});
  EXPECT_EQ(listed.db, "db1");
}

// FOR DATABASE names its own database, so it does not need the session's.
TEST_F(MultiTenantTest, ShowBranchesForDatabaseWorksWithoutACurrentDatabase) {
  min_mg.reset();
  config.experimental_versioning = true;
  min_mg.emplace(config);
  auto caller = this->NewInterpreter();
  RunMtQuery(caller, "CREATE DATABASE db1", "Successfully created database db1");
  caller.interpreter.ResetDB();
  EXPECT_EQ(RunQuery(caller, "SHOW BRANCHES FOR DATABASE db1").size(), 1U);
}

// A procedure called inside `caller`'s open transaction on branch `b` of `db1` runs its queries on that branch.
class NestedQueryOnBranchTest : public MultiTenantTest {
 protected:
  void SetUp() override {
    config.experimental_versioning = true;
    config.durability.snapshot_wal_mode =
        memgraph::storage::Config::Durability::SnapshotWalMode::PERIODIC_SNAPSHOT_WITH_WAL;
    MultiTenantTest::SetUp();
    procedure_context_.emplace(memgraph::query::InterpreterConfig{},
                               &min_mg->settings,
                               &min_mg->parameters,
                               &DBMS(),
                               &min_mg->repl_state,
                               min_mg->system,
                               nullptr,
                               nullptr,
                               nullptr);
    ASSERT_TRUE(DBMS().New("db1").has_value());
    db1_.emplace(DBMS().Get("db1"));
    caller_.emplace(&min_mg->interpreter_context, *db1_);
    RunQuery(*caller_, "CREATE BRANCH b");
    RunQuery(*caller_, "USE BRANCH b");
    RunQuery(*caller_, "BEGIN");
    ctx_.user_or_role = memgraph::query::AllowEverythingAuthChecker{}.GenQueryUser(std::nullopt, {});
    graph_.emplace(&*caller_->interpreter.current_db_.execution_db_accessor_,
                   memgraph::storage::View::NEW,
                   &ctx_,
                   caller_->interpreter.current_db_.execution_db_accessor_->GetStorageMode());
    ASSERT_EQ(mgp_map_make_empty(&memory_, &params_), mgp_error::MGP_ERROR_NO_ERROR);
  }

  void TearDown() override {
    if (params_ != nullptr) mgp_map_destroy(params_);
    if (caller_) caller_->interpreter.Abort();
    graph_.reset();
    caller_.reset();
    if (procedure_context_) {
      // A query that fails to prepare leaves its interpreter behind, still holding the database.
      memgraph::query::InterpreterContextHolder::GetInstance().interpreters.WithLock([](auto &interpreters) {
        for (auto *interpreter : interpreters) interpreter->ResetDB();
        interpreters.clear();
      });
    }
    procedure_context_.reset();
    db1_.reset();
    MultiTenantTest::TearDown();
  }

  // mgp_execute_query, then pulls every row.
  mgp_error Nested(const char *query) {
    mgp_execution_result *result = nullptr;
    auto const error = mgp_execute_query(&*graph_, &memory_, query, params_, &result);
    if (result == nullptr) return error;
    mgp_map *row = nullptr;
    while (mgp_pull_one(result, &*graph_, &memory_, &row) == mgp_error::MGP_ERROR_NO_ERROR && row != nullptr) {
      mgp_map_destroy(row);
    }
    mgp_execution_result_destroy(result);
    return error;
  }

  // The nested session's setup alone, whose message mgp_execute_query does not pass on.
  void ExpectNestedSetupThrows(std::string_view message) {
    try {
      mgp_execution_result const result{&*graph_, mgp_execution_result::allocator_type{memory_.impl}};
      ADD_FAILURE() << "the nested session was set up";
    } catch (memgraph::query::QueryRuntimeException const &e) {
      EXPECT_EQ(std::string_view{e.what()}, message);
    }
  }

  int64_t CountOn(std::string_view branch, std::string_view label) {
    auto session = InterpreterFaker{&min_mg->interpreter_context, DBMS().Get("db1")};
    return RunQuery(
               session,
               "USING BRANCH " + std::string{branch} + " MATCH (n:" + std::string{label} + ") RETURN count(n)")[0][0]
        .ValueInt();
  }

  std::optional<memgraph::query::InterpreterContextLifetimeControl> procedure_context_;
  std::optional<memgraph::dbms::DatabaseAccess> db1_;
  std::optional<InterpreterFaker> caller_;
  memgraph::query::ExecutionContext ctx_;
  std::optional<mgp_graph> graph_;
  mgp_memory memory_{memgraph::utils::NewDeleteResource()};
  mgp_map *params_{nullptr};
};

TEST_F(NestedQueryOnBranchTest, RunsOnTheCallersBranch) {
  ASSERT_EQ(Nested("CREATE (:FromModule)"), mgp_error::MGP_ERROR_NO_ERROR);
  EXPECT_EQ(CountOn("b", "FromModule"), 1);
  EXPECT_EQ(CountOn("main", "FromModule"), 0);
}

TEST_F(NestedQueryOnBranchTest, BranchDroppedBeforeTheNestedQueryIsRefused) {
  ASSERT_TRUE((*db1_)->version_store()->DropBranch("b"));
  ExpectNestedSetupThrows("Branch 'b' no longer exists.");
  EXPECT_NE(Nested("CREATE (:FromModule)"), mgp_error::MGP_ERROR_NO_ERROR);
}

TEST_F(NestedQueryOnBranchTest, BranchDroppedBetweenNestedQueriesRefusesTheNext) {
  ASSERT_EQ(Nested("MATCH (n) RETURN count(n)"), mgp_error::MGP_ERROR_NO_ERROR);
  ASSERT_TRUE((*db1_)->version_store()->DropBranch("b"));
  ExpectNestedSetupThrows("Branch 'b' no longer exists.");
  EXPECT_NE(Nested("CREATE (:FromModule)"), mgp_error::MGP_ERROR_NO_ERROR);
}

// The nested session finds its database by name: once the caller's database was dropped and another created under that
// name, the name leads elsewhere.
TEST_F(NestedQueryOnBranchTest, DatabaseRecreatedUnderTheCallerIsRefused) {
  ASSERT_TRUE(DBMS().Delete("db1").has_value());
  ASSERT_TRUE(DBMS().New("db1").has_value());
  ExpectNestedSetupThrows("Database 'db1' changed while the procedure ran.");
  EXPECT_NE(Nested("CREATE (:FromModule)"), mgp_error::MGP_ERROR_NO_ERROR);
}

TEST_F(NestedQueryOnBranchTest, BranchStatementsAndUsingBranchAreRefused) {
  for (const auto *query : {"CREATE BRANCH c",
                            "SHOW BRANCHES",
                            "USE BRANCH main",
                            "USING BRANCH main CREATE (:FromModule)",
                            "USING BRANCH b CREATE (:FromModule)",
                            "CREATE INDEX ON :FromModule"}) {
    EXPECT_NE(Nested(query), mgp_error::MGP_ERROR_NO_ERROR) << query;
  }
  EXPECT_EQ(CountOn("main", "FromModule"), 0);
  EXPECT_EQ(CountOn("b", "FromModule"), 0);
  EXPECT_EQ((*db1_)->version_store()->List().size(), 1U);
}

TEST_F(MultiTenantTest, RenameNonExistingDB) {
  auto interpreter1 = this->NewInterpreter();
  ASSERT_THROW(RenameDatabase(interpreter1, "db1", "db1"), memgraph::query::QueryRuntimeException);
}

TEST_F(MultiTenantTest, SimpleCreateDrop) {
  // 1) Create multiple interpreters with the default db
  // 2) Create multiple databases using both
  // 3) Drop databases while the other is using

  // 1
  auto interpreter1 = this->NewInterpreter();
  auto interpreter2 = this->NewInterpreter();

  // 2
  auto create = [&](auto &interpreter, const std::string &name, bool success) {
    RunMtQuery(interpreter,
               "CREATE DATABASE " + name,
               success ? ("Successfully created database " + name) : (name + " already exists."));
  };

  create(interpreter1, "db1", true);
  create(interpreter1, "db1", false);
  create(interpreter2, "db1", false);
  create(interpreter2, "db2", true);
  create(interpreter1, "db2", false);
  create(interpreter2, "db3", true);
  create(interpreter2, "db4", true);

  // 3
  UseDatabase(interpreter1, "db2", "Using db2");
  UseDatabase(interpreter1, "db2", "Already using db2");
  UseDatabase(interpreter2, "db2", "Using db2");
  UseDatabase(interpreter1, "db4", "Using db4");

  ASSERT_THROW(DropDatabase(interpreter1, memgraph::dbms::kDefaultDB.data(), ""),
               memgraph::query::QueryRuntimeException);  // default db

  DropDatabase(interpreter1, "db1", "Successfully deleted db1");
  ASSERT_THROW(DropDatabase(interpreter2, "db1", ""), memgraph::query::QueryRuntimeException);  // No db1
  ASSERT_THROW(DropDatabase(interpreter1, "db1", ""), memgraph::query::QueryRuntimeException);  // No db1

  ASSERT_THROW(DropDatabase(interpreter1, "db2", ""), memgraph::query::QueryRuntimeException);  // i2 using db2
  ASSERT_THROW(DropDatabase(interpreter1, "db4", ""), memgraph::query::QueryRuntimeException);  // i1 using db4
}

TEST_F(MultiTenantTest, DbmsNewTryDelete) {
  // 1) Create multiple interpreters with the default db
  // 2) Create multiple databases using dbms
  // 3) Try delete databases while the interpreters are using them

  // 1
  auto interpreter1 = this->NewInterpreter();
  auto interpreter2 = this->NewInterpreter();

  // 2
  auto &dbms = DBMS();
  ASSERT_TRUE(dbms.New("db1").has_value());
  ASSERT_TRUE(dbms.New("db2").has_value());
  ASSERT_TRUE(dbms.New("db3").has_value());
  ASSERT_TRUE(dbms.New("db4").has_value());

  // 3
  UseDatabase(interpreter2, "db2", "Using db2");
  UseDatabase(interpreter1, "db4", "Using db4");

  ASSERT_TRUE(dbms.TryDelete("db1").has_value());
  ASSERT_FALSE(dbms.TryDelete("db2").has_value());
  ASSERT_TRUE(dbms.TryDelete("db3").has_value());
  ASSERT_FALSE(dbms.TryDelete("db4").has_value());
}

TEST_F(MultiTenantTest, DbmsUpdate) {
  // 1) Create multiple interpreters with the default db
  // 2) Create multiple databases using dbms
  // 3) Try to update databases

  auto &dbms = DBMS();

  // Update clean default db
  auto default_db = dbms.Get();
  const auto old_uuid = default_db->config().salient.uuid;
  const memgraph::utils::UUID new_uuid{/* random */};
  const memgraph::storage::SalientConfig &config{.name = "memgraph", .uuid = new_uuid};
  auto new_default = dbms.Update(config);
  ASSERT_TRUE(new_default.has_value());
  ASSERT_NE(new_uuid, old_uuid);
  ASSERT_EQ(default_db->storage(), new_default.value()->storage());

  // Add node to default
  auto interpreter1 = this->NewInterpreter();
  RunQuery(interpreter1, "CREATE (:Node)");

  // Fail to update dirty default db
  const memgraph::storage::SalientConfig &failing_config{.name = "memgraph", .uuid = {}};
  auto failed_update = dbms.Update(failing_config);
  ASSERT_FALSE(failed_update.has_value());

  // Succeed when updating with the same config
  auto same_update = dbms.Update(config);
  ASSERT_TRUE(same_update.has_value());
  ASSERT_EQ(new_default.value()->storage(), same_update.value()->storage());

  // Create new db
  auto db1 = dbms.New("db1");
  ASSERT_TRUE(db1.has_value());
  RunMtQuery(interpreter1, "USE DATABASE db1", "Using db1");
  RunQuery(interpreter1, "CREATE (:NewNode)");
  RunQuery(interpreter1, "CREATE (:NewNode)");
  const auto db1_config_old = db1.value()->config();

  // Begin a transaction on db1
  auto interpreter2 = this->NewInterpreter();
  RunMtQuery(interpreter2, "USE DATABASE db1", "Using db1");
  ASSERT_EQ(RunQuery(interpreter2, "SHOW DATABASE")[0][0].ValueString(), "db1");
  RunQuery(interpreter2, "BEGIN");

  // Update and check the new db in clean
  auto interpreter3 = this->NewInterpreter();
  const memgraph::storage::SalientConfig &db1_config_new{.name = "db1", .uuid = {}};
  auto new_db1 = dbms.Update(db1_config_new);
  ASSERT_TRUE(new_db1.has_value());
  ASSERT_NE(db1_config_new.uuid, db1_config_old.salient.uuid);
  RunMtQuery(interpreter3, "USE DATABASE db1", "Using db1");
  ASSERT_EQ(RunQuery(interpreter3, "MATCH(n) RETURN count(*)")[0][0].ValueInt(), 0);

  // Check that the interpreter1 is still valid, but lacking a db
  ASSERT_THROW(RunQuery(interpreter1, "CREATE (:Node)"), memgraph::query::DatabaseContextRequiredException);

  // Check that the interpreter2 is still valid and pointing to the old db1 (until commit)
  RunQuery(interpreter2, "CREATE (:NewNode)");
  ASSERT_EQ(RunQuery(interpreter2, "MATCH(n) RETURN count(*)")[0][0].ValueInt(), 3);
  RunQuery(interpreter2, "COMMIT");
  ASSERT_THROW(RunQuery(interpreter2, "MATCH(n) RETURN n"), memgraph::query::DatabaseContextRequiredException);
}

// A replica builds a tenant from MAIN's name and uuid and its own flags, so the tenant matches what a restart of the
// replica recovers it as.
TEST_F(MultiTenantTest, UpdateUsesLocalConfig) {
  min_mg.reset();
  config.salient.property_store_compression_level = memgraph::utils::CompressionLevel::HIGH;
  config.salient.items = {.properties_on_edges = true,
                          .enable_edges_metadata = true,
                          .enable_schema_metadata = true,
                          .enable_schema_info = true,
                          .enable_label_index_auto_creation = true,
                          .enable_edge_type_index_auto_creation = true,
                          .storage_light_edge = true,
                          .delta_on_identical_property_update = false,
                          .property_store_compression_enabled = true};
  min_mg.emplace(config);
  auto &dbms = DBMS();

  memgraph::storage::SalientConfig const from_main{.name = "tenant",
                                                   .uuid = memgraph::utils::UUID{},
                                                   .storage_mode = memgraph::storage::StorageMode::IN_MEMORY_ANALYTICAL,
                                                   .items = {.properties_on_edges = false}};
  auto expected = config.salient;
  expected.name = "tenant";
  expected.uuid = from_main.uuid;

  auto created = dbms.Update(from_main);
  ASSERT_TRUE(created.has_value());
  EXPECT_EQ(created.value()->config().salient, expected);

  // Drop-and-recreate under a new uuid takes the same path.
  auto from_main_recreated = from_main;
  from_main_recreated.uuid = memgraph::utils::UUID{};
  expected.uuid = from_main_recreated.uuid;
  auto recreated = dbms.Update(from_main_recreated);
  ASSERT_TRUE(recreated.has_value());
  EXPECT_EQ(recreated.value()->config().salient, expected);
}

// Rebinding the default database's uuid retires the old one. Rows left under it are unreachable, and
// the next recovery snapshot re-exports them to every replica.
TEST_F(MultiTenantTest, UpdateDiscardsRetiredUuidsParameters) {
  auto &dbms = DBMS();
  WireParameterPurge();

  auto default_db = dbms.Get();
  auto const old_uuid = std::string{default_db->config().salient.uuid};
  ASSERT_EQ(Parameters().SetParameter("on_default", R"("v")", old_uuid),
            memgraph::parameters::SetParameterResult::Success);
  ASSERT_EQ(Parameters().SetParameter("global", R"("g")", memgraph::parameters::kGlobalScope),
            memgraph::parameters::SetParameterResult::Success);

  memgraph::storage::SalientConfig const config{.name = "memgraph", .uuid = memgraph::utils::UUID{}};
  ASSERT_TRUE(dbms.Update(config).has_value());
  ASSERT_NE(std::string{config.uuid}, old_uuid);

  EXPECT_FALSE(Parameters().GetParameter("on_default", old_uuid).has_value());
  EXPECT_EQ(Parameters().GetParameter("global", memgraph::parameters::kGlobalScope), R"("g")");
}

// A rebind that fails must not take the parameters with it: the database keeps its uuid, so its
// parameters are still reachable and still correct.
TEST_F(MultiTenantTest, FailedUpdateKeepsParameters) {
  auto &dbms = DBMS();
  WireParameterPurge();
  auto interpreter = this->NewInterpreter();

  auto const uuid = std::string{dbms.Get()->config().salient.uuid};
  ASSERT_EQ(Parameters().SetParameter("on_default", R"("v")", uuid), memgraph::parameters::SetParameterResult::Success);

  // Dirty the default db so the in-place rebind refuses.
  RunQuery(interpreter, "CREATE (:Node)");
  memgraph::storage::SalientConfig const config{.name = "memgraph", .uuid = memgraph::utils::UUID{}};
  ASSERT_FALSE(dbms.Update(config).has_value());

  EXPECT_EQ(Parameters().GetParameter("on_default", uuid), R"("v")");
}

// A forced drop retires the uuid, so its parameters go too. Every other scope stays.
TEST_F(MultiTenantTest, ForcedDeleteDiscardsDroppedDatabasesParameters) {
  auto &dbms = DBMS();
  WireParameterPurge();

  auto db = dbms.New("params_db");
  ASSERT_TRUE(db.has_value());
  auto const db_uuid = std::string{db.value()->config().salient.uuid};
  auto const default_uuid = std::string{dbms.Get()->config().salient.uuid};
  db.value().reset();

  ASSERT_EQ(Parameters().SetParameter("on_dropped", R"("gone")", db_uuid),
            memgraph::parameters::SetParameterResult::Success);
  ASSERT_EQ(Parameters().SetParameter("on_default", R"("stays")", default_uuid),
            memgraph::parameters::SetParameterResult::Success);
  ASSERT_EQ(Parameters().SetParameter("global", R"("g")", memgraph::parameters::kGlobalScope),
            memgraph::parameters::SetParameterResult::Success);

  ASSERT_TRUE(dbms.Delete("params_db").has_value());

  EXPECT_FALSE(Parameters().GetParameter("on_dropped", db_uuid).has_value());
  EXPECT_EQ(Parameters().GetParameter("on_default", default_uuid), R"("stays")");
  EXPECT_EQ(Parameters().GetParameter("global", memgraph::parameters::kGlobalScope), R"("g")");
}

// DROP DATABASE without FORCE takes TryDelete, a different path from the forced Delete above.
TEST_F(MultiTenantTest, TryDeleteDiscardsDroppedDatabasesParameters) {
  auto &dbms = DBMS();
  WireParameterPurge();

  auto db = dbms.New("try_params_db");
  ASSERT_TRUE(db.has_value());
  auto const db_uuid = std::string{db.value()->config().salient.uuid};
  auto const default_uuid = std::string{dbms.Get()->config().salient.uuid};
  db.value().reset();

  ASSERT_EQ(Parameters().SetParameter("on_dropped", R"("gone")", db_uuid),
            memgraph::parameters::SetParameterResult::Success);
  ASSERT_EQ(Parameters().SetParameter("on_default", R"("stays")", default_uuid),
            memgraph::parameters::SetParameterResult::Success);
  ASSERT_EQ(Parameters().SetParameter("global", R"("g")", memgraph::parameters::kGlobalScope),
            memgraph::parameters::SetParameterResult::Success);

  ASSERT_TRUE(dbms.TryDelete("try_params_db").has_value());

  EXPECT_FALSE(Parameters().GetParameter("on_dropped", db_uuid).has_value());
  EXPECT_EQ(Parameters().GetParameter("on_default", default_uuid), R"("stays")");
  EXPECT_EQ(Parameters().GetParameter("global", memgraph::parameters::kGlobalScope), R"("g")");
}

TEST_F(MultiTenantTest, DbmsNewDelete) {
  // 1) Create multiple interpreters with the default db
  // 2) Create multiple databases using dbms
  // 3) Defer delete databases while the interpreters are using them
  // 4) Database should be a zombie until the using interpreter retries to query it
  // 5) Check it is deleted from disk

  // 1
  auto interpreter1 = this->NewInterpreter();
  auto interpreter2 = this->NewInterpreter();

  // 2
  auto &dbms = DBMS();
  ASSERT_TRUE(dbms.New("db1").has_value());
  ASSERT_TRUE(dbms.New("db2").has_value());
  ASSERT_TRUE(dbms.New("db3").has_value());
  ASSERT_TRUE(dbms.New("db4").has_value());

  // 3
  UseDatabase(interpreter2, "db2", "Using db2");
  UseDatabase(interpreter1, "db4", "Using db4");

  RunQuery(interpreter1, "CREATE (:Node{on:\"db4\"})");
  RunQuery(interpreter1, "CREATE (:Node{on:\"db4\"})");
  RunQuery(interpreter1, "CREATE (:Node{on:\"db4\"})");
  RunQuery(interpreter1, "CREATE (:Node{on:\"db4\"})");
  RunQuery(interpreter2, "CREATE (:Node{on:\"db2\"})");
  RunQuery(interpreter2, "CREATE (:Node{on:\"db2\"})");

  ASSERT_TRUE(dbms.Delete("db1").has_value());
  ASSERT_TRUE(dbms.Delete("db2").has_value());
  ASSERT_TRUE(dbms.Delete("db3").has_value());
  ASSERT_TRUE(dbms.Delete("db4").has_value());

  // 4
  ASSERT_EQ(dbms.All().size(), 1);
  // Reclamation is asynchronous: the background worker removes the unused databases' dirs shortly
  // after Delete() returns, while the in-use databases (db2, db4) remain on disk (held), but unusable.
  ASSERT_TRUE(PollUntil([&] { return GetDirs(data_directory / "databases").size() == 3; }, std::chrono::seconds{30}))
      << "Timed out after 30 s: expected 3 DB dirs (default + db2 + db4) to remain, got "
      << GetDirs(data_directory / "databases").size();
  ASSERT_EQ(GetDirs(data_directory / "databases").size(), 3)
      << "Expected unused DB dirs reclaimed and in-use ones (db2, db4) plus default to remain";
  ASSERT_THROW(RunQuery(interpreter1, "MATCH(:Node{on:db4}) RETURN count(*)"),
               memgraph::query::DatabaseContextRequiredException);
  ASSERT_THROW(RunQuery(interpreter2, "MATCH(:Node{on:db2}) RETURN count(*)"),
               memgraph::query::DatabaseContextRequiredException);

  // 5
  ASSERT_TRUE(PollUntil([&] { return GetDirs(data_directory / "databases").size() == 1; }, std::chrono::seconds{30}))
      << "Timed out after 30 s: expected only default DB dir to remain, got "
      << GetDirs(data_directory / "databases").size() << " dir(s)";
  ASSERT_THROW(RunQuery(interpreter1, "MATCH(n) RETURN n"), memgraph::query::DatabaseContextRequiredException);
  ASSERT_THROW(RunQuery(interpreter2, "MATCH(n) RETURN n"), memgraph::query::DatabaseContextRequiredException);
}

TEST_F(MultiTenantTest, DbmsNewDeleteWTx) {
  // 1) Create multiple interpreters with the default db
  // 2) Create multiple databases using dbms
  // 3) Defer delete databases while the interpreters are using them
  // 4) Interpreters that had an open transaction before should still be working
  // 5) New transactions on deleted databases should throw
  // 6) Switching databases should still be possible

  // 1
  auto interpreter1 = this->NewInterpreter();
  auto interpreter2 = this->NewInterpreter();

  // 2
  auto &dbms = DBMS();
  ASSERT_TRUE(dbms.New("db1").has_value());
  ASSERT_TRUE(dbms.New("db2").has_value());
  ASSERT_TRUE(dbms.New("db3").has_value());
  ASSERT_TRUE(dbms.New("db4").has_value());

  // 3
  UseDatabase(interpreter2, "db2", "Using db2");
  UseDatabase(interpreter1, "db4", "Using db4");

  RunQuery(interpreter1, "CREATE (:Node{on:\"db4\"})");
  RunQuery(interpreter1, "CREATE (:Node{on:\"db4\"})");
  RunQuery(interpreter1, "CREATE (:Node{on:\"db4\"})");
  RunQuery(interpreter1, "CREATE (:Node{on:\"db4\"})");
  RunQuery(interpreter2, "CREATE (:Node{on:\"db2\"})");
  RunQuery(interpreter2, "CREATE (:Node{on:\"db2\"})");

  RunQuery(interpreter1, "BEGIN");
  RunQuery(interpreter2, "BEGIN");

  ASSERT_TRUE(dbms.Delete("db1").has_value());
  ASSERT_TRUE(dbms.Delete("db2").has_value());
  ASSERT_TRUE(dbms.Delete("db3").has_value());
  ASSERT_TRUE(dbms.Delete("db4").has_value());

  // 4
  ASSERT_EQ(dbms.All().size(), 1);
  // Reclamation is asynchronous: the background worker removes the unused databases' dirs shortly
  // after Delete() returns, while the in-use databases (db2, db4) remain on disk (held) and usable
  // (open transactions keep them alive until commit/rollback).
  ASSERT_TRUE(PollUntil([&] { return GetDirs(data_directory / "databases").size() == 3; }, std::chrono::seconds{30}))
      << "Timed out after 30 s: expected 3 DB dirs (default + db2 + db4) to remain, got "
      << GetDirs(data_directory / "databases").size();
  ASSERT_EQ(GetDirs(data_directory / "databases").size(), 3)
      << "Expected unused DB dirs reclaimed and in-use ones (db2, db4) plus default to remain";
  ASSERT_EQ(RunQuery(interpreter1, "MATCH(:Node{on:\"db4\"}) RETURN count(*)")[0][0].ValueInt(), 4);
  ASSERT_EQ(RunQuery(interpreter2, "MATCH(:Node{on:\"db2\"}) RETURN count(*)")[0][0].ValueInt(), 2);
  RunQuery(interpreter1, "MATCH(n:Node{on:\"db4\"}) DELETE n");
  RunQuery(interpreter2, "CREATE(:Node{on:\"db2\"})");
  ASSERT_EQ(RunQuery(interpreter1, "MATCH(:Node{on:\"db4\"}) RETURN count(*)")[0][0].ValueInt(), 0);
  ASSERT_EQ(RunQuery(interpreter2, "MATCH(:Node{on:\"db2\"}) RETURN count(*)")[0][0].ValueInt(), 3);
  RunQuery(interpreter1, "COMMIT");
  RunQuery(interpreter2, "COMMIT");

  // 5
  ASSERT_TRUE(PollUntil([&] { return GetDirs(data_directory / "databases").size() == 1; }, std::chrono::seconds{30}))
      << "Timed out after 30 s: expected only default DB dir to remain, got "
      << GetDirs(data_directory / "databases").size() << " dir(s)";
  ASSERT_EQ(GetDirs(data_directory / "databases").size(), 1);  // Only the default database dir remains
  ASSERT_THROW(RunQuery(interpreter1, "MATCH(n) RETURN n"), memgraph::query::DatabaseContextRequiredException);
  ASSERT_THROW(RunQuery(interpreter2, "MATCH(n) RETURN n"), memgraph::query::DatabaseContextRequiredException);

  // 6
  UseDatabase(interpreter2, memgraph::dbms::kDefaultDB.data(), "Using memgraph");
  UseDatabase(interpreter1, memgraph::dbms::kDefaultDB.data(), "Using memgraph");
}

TEST_F(MultiTenantTest, ForceDropDatabase) {
  // 1) Create multiple interpreters with the default db
  // 2) Create multiple databases using both
  // 3) Test force drop database while databases are in use
  // 4) Verify that force drop bypasses normal usage checks
  // 5) Check that active transactions are properly handled

  // 1
  auto interpreter1 = this->NewInterpreter();
  auto interpreter2 = this->NewInterpreter();

  // 2
  auto create = [&](auto &interpreter, const std::string &name, bool success) {
    RunMtQuery(interpreter,
               "CREATE DATABASE " + name,
               success ? ("Successfully created database " + name) : (name + " already exists."));
  };

  create(interpreter1, "db1", true);
  create(interpreter2, "db2", true);

  // 3 - Use databases and create data
  UseDatabase(interpreter1, "db1", "Using db1");
  UseDatabase(interpreter2, "db1", "Using db1");

  // Create some data in the databases
  RunQuery(interpreter1, "CREATE (:Node{on:\"db1\"})");
  RunQuery(interpreter1, "CREATE (:Node{on:\"db1\"})");
  RunQuery(interpreter2, "CREATE (:Node{on:\"db1\"})");
  RunQuery(interpreter2, "CREATE (:Node{on:\"db1\"})");
  RunQuery(interpreter2, "CREATE (:Node{on:\"db1\"})");

  // 4 - Test force drop while databases are in use
  // Normal drop should fail when database is in use
  ASSERT_THROW(DropDatabase(interpreter1, "db1", ""), memgraph::query::QueryRuntimeException);
  ASSERT_THROW(DropDatabase(interpreter2, "db1", ""), memgraph::query::QueryRuntimeException);

  // Force drop should succeed even when database is in use
  ForceDropDatabase(interpreter1, "db1", "Successfully deleted db1");
  ForceDropDatabase(interpreter2, "db2", "Successfully deleted db2");

  // Verify databases are marked for deletion
  ASSERT_EQ(DBMS().All().size(), 1) << "Expected memgraph only; Got: " << memgraph::utils::Join(DBMS().All(), ", ");
  ASSERT_EQ(DBMS().All()[0], memgraph::dbms::kDefaultDB.data());

  // 5 - Check that active transactions are properly handled
  // Force drop should have terminated the transactions, so new queries should fail
  ASSERT_THROW(RunQuery(interpreter1, "CREATE (:Node{on:\"db1\"})"), memgraph::query::DatabaseContextRequiredException);
  ASSERT_THROW(RunQuery(interpreter2, "CREATE (:Node{on:\"db1\"})"), memgraph::query::DatabaseContextRequiredException);

  // Verify that the databases are no longer accessible
  ASSERT_THROW(UseDatabase(interpreter1, "db1", ""), memgraph::query::QueryRuntimeException);
  ASSERT_THROW(UseDatabase(interpreter2, "db2", ""), memgraph::query::QueryRuntimeException);

  // But switching to default database should still work
  UseDatabase(interpreter1, memgraph::dbms::kDefaultDB.data(), "Using memgraph");
  UseDatabase(interpreter2, memgraph::dbms::kDefaultDB.data(), "Using memgraph");

  // Verify we can still create databases and use them
  create(interpreter1, "newdb", true);
  UseDatabase(interpreter1, "newdb", "Using newdb");
  RunQuery(interpreter1, "CREATE (:Node{on:\"newdb\"})");
  ASSERT_EQ(RunQuery(interpreter1, "MATCH(:Node{on:\"newdb\"}) RETURN count(*)")[0][0].ValueInt(), 1);
}

TEST_F(MultiTenantTest, ForceDropDatabaseWithActiveTransactions) {
  // 1) Create multiple interpreters with the default db
  // 2) Create databases and start transactions
  // 3) Test force drop while transactions are active
  // 4) Verify transaction termination behavior
  // 5) Check cleanup and recovery

  // 1
  auto interpreter1 = this->NewInterpreter();
  auto interpreter2 = this->NewInterpreter();

  // 2
  auto &dbms = DBMS();
  ASSERT_TRUE(dbms.New("db1").has_value());
  ASSERT_TRUE(dbms.New("db2").has_value());

  UseDatabase(interpreter1, "db1", "Using db1");
  UseDatabase(interpreter2, "db2", "Using db2");

  // Create data and start transactions
  RunQuery(interpreter1, "CREATE (:Node{on:\"db1\"})");
  RunQuery(interpreter1, "CREATE (:Node{on:\"db1\"})");
  RunQuery(interpreter2, "CREATE (:Node{on:\"db2\"})");
  RunQuery(interpreter2, "CREATE (:Node{on:\"db2\"})");

  // Start transactions
  RunQuery(interpreter1, "BEGIN");

  // Verify transactions are active
  ASSERT_EQ(RunQuery(interpreter1, "MATCH(:Node{on:\"db1\"}) RETURN count(*)")[0][0].ValueInt(), 2);

  // 3 - Force drop while transactions are active
  ForceDropDatabase(interpreter2, "db1", "Successfully deleted db1");

  // 4 - Verify transaction termination behavior
  // Active transactions should abort as soon as possible
  try {
    RunQuery(interpreter1, "MATCH(:Node{on:\"db1\"}) RETURN count(*)");
  } catch (const memgraph::utils::BasicException &e) {
    ASSERT_TRUE(std::string_view(e.what()).starts_with("Transaction was asked to abort by another user."));
    interpreter1.Abort();  // Client will do this automatically
  }

  // 5 - Check cleanup and recovery
  // Verify databases are no longer accessible
  ASSERT_THROW(UseDatabase(interpreter1, "db1", ""), memgraph::query::QueryRuntimeException);

  // Switch back to default database
  UseDatabase(interpreter1, memgraph::dbms::kDefaultDB.data(), "Using memgraph");
  UseDatabase(interpreter2, memgraph::dbms::kDefaultDB.data(), "Using memgraph");

  // Verify we can still work with the default database
  RunQuery(interpreter1, "CREATE (:Node{on:\"default\"})");
  ASSERT_EQ(RunQuery(interpreter1, "MATCH(:Node{on:\"default\"}) RETURN count(*)")[0][0].ValueInt(), 1);

  // Verify database count is correct
  ASSERT_EQ(dbms.All().size(), 2);
}

TEST_F(MultiTenantTest, SimpleRenameDatabase) {
  // Clean up any existing test databases
  CleanupDatabases();

  // 1) Create multiple interpreters with the default db
  // 2) Create multiple databases using both
  // 3) Rename databases and verify data preservation

  // 1
  auto interpreter1 = this->NewInterpreter();
  auto interpreter2 = this->NewInterpreter();

  // 2
  auto create = [&](auto &interpreter, const std::string &name, bool success) {
    RunMtQuery(interpreter,
               "CREATE DATABASE " + name,
               success ? ("Successfully created database " + name) : (name + " already exists."));
  };

  create(interpreter1, "rename_db1", true);
  create(interpreter1, "rename_db2", true);
  create(interpreter1, "rename_db3", true);

  // Add data to databases
  UseDatabase(interpreter1, "rename_db1", "Using rename_db1");
  RunQuery(interpreter1, "CREATE (:Node{name:'db1_node', value:1})");
  RunQuery(interpreter1, "CREATE (:Node{name:'db1_node2', value:2})");

  UseDatabase(interpreter1, "rename_db2", "Using rename_db2");
  RunQuery(interpreter1, "CREATE (:Node{name:'db2_node', value:10})");

  UseDatabase(interpreter1, "rename_db3", "Using rename_db3");
  RunQuery(interpreter1, "CREATE (:Node{name:'db3_node', value:100})");

  // Switch back to default database before renaming
  UseDatabase(interpreter1, memgraph::dbms::kDefaultDB.data(), "Using memgraph");

  // 3 - Test successful rename
  RenameDatabase(interpreter1, "rename_db1", "renamed_db1", "Successfully renamed database rename_db1 to renamed_db1");

  // Verify data is preserved after rename
  UseDatabase(interpreter1, "renamed_db1", "Using renamed_db1");
  auto results = RunQuery(interpreter1, "MATCH (n:Node) RETURN n.name, n.value ORDER BY n.value");
  ASSERT_EQ(results.size(), 2U);
  ASSERT_EQ(results[0][0].ValueString(), "db1_node");
  ASSERT_EQ(results[0][1].ValueInt(), 1);
  ASSERT_EQ(results[1][0].ValueString(), "db1_node2");
  ASSERT_EQ(results[1][1].ValueInt(), 2);

  // Switch back to default database
  UseDatabase(interpreter1, memgraph::dbms::kDefaultDB.data(), "Using memgraph");

  // Verify other databases are unaffected
  UseDatabase(interpreter1, "rename_db2", "Using rename_db2");
  results = RunQuery(interpreter1, "MATCH (n:Node) RETURN n.name, n.value");
  ASSERT_EQ(results.size(), 1U);
  ASSERT_EQ(results[0][0].ValueString(), "db2_node");
  ASSERT_EQ(results[0][1].ValueInt(), 10);

  UseDatabase(interpreter1, memgraph::dbms::kDefaultDB.data(), "Using memgraph");

  UseDatabase(interpreter1, "rename_db3", "Using rename_db3");
  results = RunQuery(interpreter1, "MATCH (n:Node) RETURN n.name, n.value");
  ASSERT_EQ(results.size(), 1U);
  ASSERT_EQ(results[0][0].ValueString(), "db3_node");
  ASSERT_EQ(results[0][1].ValueInt(), 100);
}

TEST_F(MultiTenantTest, RenameDatabaseErrors) {
  // Clean up any existing test databases
  CleanupDatabases();

  // Test various error conditions for database rename

  auto interpreter1 = this->NewInterpreter();
  auto interpreter2 = this->NewInterpreter();

  // Create test databases
  RunMtQuery(interpreter1, "CREATE DATABASE rename_error_db1", "Successfully created database rename_error_db1");
  RunMtQuery(interpreter1, "CREATE DATABASE rename_error_db2", "Successfully created database rename_error_db2");

  // Test 1: Cannot rename default database
  ASSERT_THROW(RenameDatabase(interpreter1, memgraph::dbms::kDefaultDB.data(), "new_name", ""),
               memgraph::query::QueryRuntimeException);

  // Test 2: Cannot rename non-existent database
  ASSERT_THROW(RenameDatabase(interpreter1, "non_existent_db", "new_name", ""), memgraph::query::QueryRuntimeException);

  // Test 3: Cannot rename to existing database name
  ASSERT_THROW(RenameDatabase(interpreter1, "rename_error_db1", "rename_error_db2", ""),
               memgraph::query::QueryRuntimeException);
  // Test 5: Support renaming database that is currently in use
  UseDatabase(interpreter1, "rename_error_db1", "Using rename_error_db1");
  ASSERT_NO_THROW(RenameDatabase(
      interpreter2, "rename_error_db1", "new_name", "Successfully renamed database rename_error_db1 to new_name"));

  // Test 6: Support renaming database that another interpreter is using
  UseDatabase(interpreter2, "rename_error_db2", "Using rename_error_db2");
  ASSERT_NO_THROW(RenameDatabase(
      interpreter1, "rename_error_db2", "new_name2", "Successfully renamed database rename_error_db2 to new_name2"));
}

TEST_F(MultiTenantTest, InvalidDatabaseNames) {
  CleanupDatabases();
  auto interpreter = this->NewInterpreter();
  const auto quote = [](const std::string &name) { return "`" + name + "`"; };

  const std::vector<std::string> invalid{
      "", " ", " lead", "trail ", "new\nline", std::string("a\0b", 3), std::string(64, 'x')};
  for (const auto &name : invalid) {
    ASSERT_THROW(RunMtQuery(interpreter, "CREATE DATABASE " + quote(name)), memgraph::query::QueryRuntimeException);
  }

  ASSERT_NO_THROW(RunMtQuery(interpreter, "CREATE DATABASE " + quote(std::string(63, 'x'))));
  ASSERT_NO_THROW(RunMtQuery(interpreter, "CREATE DATABASE " + quote("a b..c/d")));

  RunMtQuery(interpreter, "CREATE DATABASE valid_src", "Successfully created database valid_src");
  ASSERT_THROW(RenameDatabase(interpreter, "valid_src", quote("bad\nname")), memgraph::query::QueryRuntimeException);
  UseDatabase(interpreter, "valid_src", "Using valid_src");
  ASSERT_NO_THROW(
      RenameDatabase(interpreter, "valid_src", "valid_dst", "Successfully renamed database valid_src to valid_dst"));
}

// '@' is reserved for Bolt's db="<database>@<branch>" only while versioning is on.
TEST_F(MultiTenantTest, DatabaseNameWithAtIsReservedWhenVersioningIsOn) {
  min_mg.reset();
  config.experimental_versioning = true;
  min_mg.emplace(config);
  auto interpreter = this->NewInterpreter();
  const auto refused = [](const std::string &name) {
    return ::testing::ThrowsMessage<memgraph::query::QueryException>(
        "Database name '" + name + "' is invalid: '@' is reserved for <database>@<branch> addressing.");
  };
  EXPECT_THAT([&] { RunMtQuery(interpreter, "CREATE DATABASE `a@b`"); }, refused("a@b"));
  RunMtQuery(interpreter, "CREATE DATABASE at_db", "Successfully created database at_db");
  EXPECT_THAT([&] { RenameDatabase(interpreter, "at_db", "`x@y`"); }, refused("x@y"));
  EXPECT_THROW(DBMS().Get("a@b"), memgraph::dbms::UnknownDatabaseException);
  EXPECT_NO_THROW(DBMS().Get("at_db"));
  EXPECT_FALSE(DBMS().New("a@b").has_value()) << "system replication creates through the same funnel";
}

// '@' names created with versioning off abort a start with it on, all of them named.
TEST_F(MultiTenantTest, StartupFailsOnDatabaseNameWithAtWhenVersioningIsOn) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  ASSERT_TRUE(DBMS().New("old_a").has_value());
  ASSERT_TRUE(DBMS().New("old_x").has_value());
  ASSERT_TRUE(DBMS().Rename("old_a", "a@b").has_value());
  ASSERT_TRUE(DBMS().Rename("old_x", "x@y").has_value());
  min_mg.reset();
  config.experimental_versioning = true;

  ASSERT_DEATH(
      {
        rlimit no_core{};
        setrlimit(RLIMIT_CORE, &no_core);
        memgraph::dbms::DbmsHandler handler{config};
      },
      "Database name\\(s\\) 'a@b', 'x@y' contain '@'");
}

TEST_F(MultiTenantTest, RenameDatabaseConcurrency) {
  // Clean up any existing test databases
  CleanupDatabases();

  // Test rename database with concurrent access patterns

  auto interpreter1 = this->NewInterpreter();
  auto interpreter2 = this->NewInterpreter();
  auto interpreter3 = this->NewInterpreter();

  // Create test database
  RunMtQuery(
      interpreter1, "CREATE DATABASE rename_concurrent_db", "Successfully created database rename_concurrent_db");

  // Add data
  UseDatabase(interpreter1, "rename_concurrent_db", "Using rename_concurrent_db");
  RunQuery(interpreter1, "CREATE (:Node{name:'test_node', value:42})");

  // Switch back to default database
  UseDatabase(interpreter1, memgraph::dbms::kDefaultDB.data(), "Using memgraph");

  // Test 1: Rename while another interpreter is using the database
  UseDatabase(interpreter2, "rename_concurrent_db", "Using rename_concurrent_db");
  ASSERT_NO_THROW(RenameDatabase(interpreter1,
                                 "rename_concurrent_db",
                                 "renamed_concurrent_db",
                                 "Successfully renamed database rename_concurrent_db to renamed_concurrent_db"));

  // Test 2: Rename after all interpreters stop using the database
  UseDatabase(interpreter2, memgraph::dbms::kDefaultDB.data(), "Using memgraph");
  RenameDatabase(interpreter1,
                 "renamed_concurrent_db",
                 "renamed_again_concurrent_db",
                 "Successfully renamed database renamed_concurrent_db to renamed_again_concurrent_db");

  // Test 3: Verify data is preserved and accessible with new name
  UseDatabase(interpreter3, "renamed_again_concurrent_db", "Using renamed_again_concurrent_db");
  auto results = RunQuery(interpreter3, "MATCH (n:Node) RETURN n.name, n.value");
  ASSERT_EQ(results.size(), 1U);
  ASSERT_EQ(results[0][0].ValueString(), "test_node");
  ASSERT_EQ(results[0][1].ValueInt(), 42);

  // Test 4: Verify old name no longer exists
  ASSERT_THROW(UseDatabase(interpreter1, "rename_concurrent_db"), memgraph::query::QueryRuntimeException);
  ASSERT_THROW(UseDatabase(interpreter1, "renamed_concurrent_db"), memgraph::query::QueryRuntimeException);
}

TEST_F(MultiTenantTest, RenameDatabaseWithTransactions) {
  // Clean up any existing test databases
  CleanupDatabases();

  // Test rename database behavior with active transactions

  auto interpreter1 = this->NewInterpreter();
  auto interpreter2 = this->NewInterpreter();

  // Create test database
  RunMtQuery(interpreter1, "CREATE DATABASE rename_tx_db", "Successfully created database rename_tx_db");

  // Add data and start transaction
  UseDatabase(interpreter1, "rename_tx_db", "Using rename_tx_db");
  RunQuery(interpreter1, "CREATE (:Node{name:'original_node', value:1})");
  RunQuery(interpreter1, "BEGIN");

  // Try to rename while transaction is active
  ASSERT_EQ(RunQuery(interpreter1, "SHOW DATABASE")[0][0].ValueString(), "rename_tx_db");
  ASSERT_NO_THROW(RenameDatabase(
      interpreter2, "rename_tx_db", "renamed_tx_db", "Successfully renamed database rename_tx_db to renamed_tx_db"));

  ASSERT_EQ(RunQuery(interpreter1, "SHOW DATABASE")[0][0].ValueString(), "renamed_tx_db");
  // Commit transaction and then rename
  RunQuery(interpreter1, "COMMIT");

  // Switch back to default database before renaming
  UseDatabase(interpreter1, memgraph::dbms::kDefaultDB.data(), "Using memgraph");

  RenameDatabase(interpreter2,
                 "renamed_tx_db",
                 "renamed_again_tx_db",
                 "Successfully renamed database renamed_tx_db to renamed_again_tx_db");

  // Verify data is preserved
  UseDatabase(interpreter1, "renamed_again_tx_db", "Using renamed_again_tx_db");
  auto results = RunQuery(interpreter1, "MATCH (n:Node) RETURN n.name, n.value");
  ASSERT_EQ(results.size(), 1U);
  ASSERT_EQ(results[0][0].ValueString(), "original_node");
  ASSERT_EQ(results[0][1].ValueInt(), 1);
}

TEST_F(MultiTenantTest, RenameDatabaseMultipleOperations) {
  // Clean up any existing test databases
  CleanupDatabases();

  // Test multiple rename operations and verify consistency

  auto interpreter1 = this->NewInterpreter();

  // Create test databases
  RunMtQuery(interpreter1, "CREATE DATABASE multi_rename_db1", "Successfully created database multi_rename_db1");
  RunMtQuery(interpreter1, "CREATE DATABASE multi_rename_db2", "Successfully created database multi_rename_db2");
  RunMtQuery(interpreter1, "CREATE DATABASE multi_rename_db3", "Successfully created database multi_rename_db3");

  const auto uuid_db1 = this->DBMS().Get("multi_rename_db1")->uuid();
  const auto uuid_db2 = this->DBMS().Get("multi_rename_db2")->uuid();
  const auto uuid_db3 = this->DBMS().Get("multi_rename_db3")->uuid();

  // Add data to each database
  UseDatabase(interpreter1, "multi_rename_db1");
  RunQuery(interpreter1, "CREATE (:Node{db:'db1', value:1})");

  UseDatabase(interpreter1, "multi_rename_db2");
  RunQuery(interpreter1, "CREATE (:Node{db:'db2', value:2})");

  UseDatabase(interpreter1, "multi_rename_db3");
  RunQuery(interpreter1, "CREATE (:Node{db:'db3', value:3})");

  // Switch back to default database before renaming
  UseDatabase(interpreter1, memgraph::dbms::kDefaultDB.data());

  // Show databases
  {
    auto results = RunQuery(interpreter1, "SHOW DATABASES");
    ASSERT_EQ(results.size(), 4U);
    std::set<std::string> expected_dbs = {"multi_rename_db1", "multi_rename_db2", "multi_rename_db3", "memgraph"};
    std::set<std::string> actual_dbs;
    for (const auto &row : results) {
      actual_dbs.insert(row[0].ValueString());
    }
    ASSERT_EQ(actual_dbs, expected_dbs);
  }

  // Perform multiple renames
  RenameDatabase(interpreter1,
                 "multi_rename_db1",
                 "renamed_multi_db1",
                 "Successfully renamed database multi_rename_db1 to renamed_multi_db1");
  RenameDatabase(interpreter1,
                 "multi_rename_db2",
                 "renamed_multi_db2",
                 "Successfully renamed database multi_rename_db2 to renamed_multi_db2");
  RenameDatabase(interpreter1,
                 "multi_rename_db3",
                 "renamed_multi_db3",
                 "Successfully renamed database multi_rename_db3 to renamed_multi_db3");

  // Verify all data is preserved
  UseDatabase(interpreter1, "renamed_multi_db1", "Using renamed_multi_db1");
  {
    auto db = this->DBMS().Get("renamed_multi_db1");
    ASSERT_EQ(db->name(), "renamed_multi_db1");
    ASSERT_EQ(db->uuid(), uuid_db1);
    ASSERT_EQ(db->storage()->name(), "renamed_multi_db1");
  }
  auto results = RunQuery(interpreter1, "MATCH (n:Node) RETURN n.db, n.value");
  ASSERT_EQ(results.size(), 1U);
  ASSERT_EQ(results[0][0].ValueString(), "db1");
  ASSERT_EQ(results[0][1].ValueInt(), 1);

  UseDatabase(interpreter1, "renamed_multi_db2", "Using renamed_multi_db2");
  {
    auto db = this->DBMS().Get("renamed_multi_db2");
    ASSERT_EQ(db->name(), "renamed_multi_db2");
    ASSERT_EQ(db->uuid(), uuid_db2);
    ASSERT_EQ(db->storage()->name(), "renamed_multi_db2");
  }
  results = RunQuery(interpreter1, "MATCH (n:Node) RETURN n.db, n.value");
  ASSERT_EQ(results.size(), 1U);
  ASSERT_EQ(results[0][0].ValueString(), "db2");
  ASSERT_EQ(results[0][1].ValueInt(), 2);

  UseDatabase(interpreter1, "renamed_multi_db3", "Using renamed_multi_db3");
  {
    auto db = this->DBMS().Get("renamed_multi_db3");
    ASSERT_EQ(db->name(), "renamed_multi_db3");
    ASSERT_EQ(db->uuid(), uuid_db3);
    ASSERT_EQ(db->storage()->name(), "renamed_multi_db3");
  }
  results = RunQuery(interpreter1, "MATCH (n:Node) RETURN n.db, n.value");
  ASSERT_EQ(results.size(), 1U);
  ASSERT_EQ(results[0][0].ValueString(), "db3");
  ASSERT_EQ(results[0][1].ValueInt(), 3);

  // Show databases
  {
    auto results = RunQuery(interpreter1, "SHOW DATABASES");
    ASSERT_EQ(results.size(), 4U);
    std::set<std::string> expected_dbs = {"renamed_multi_db1", "renamed_multi_db2", "renamed_multi_db3", "memgraph"};
    std::set<std::string> actual_dbs;
    for (const auto &row : results) {
      actual_dbs.insert(row[0].ValueString());
    }
    ASSERT_EQ(actual_dbs, expected_dbs);
  }

  // Verify old names no longer exist
  ASSERT_THROW(UseDatabase(interpreter1, "multi_rename_db1"), memgraph::query::QueryRuntimeException);
  ASSERT_THROW(UseDatabase(interpreter1, "multi_rename_db2"), memgraph::query::QueryRuntimeException);
  ASSERT_THROW(UseDatabase(interpreter1, "multi_rename_db3"), memgraph::query::QueryRuntimeException);
}
