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

// Graph Versioning: the branch management statements, their gate and their privileges. Sessions are attached to
// branches through the C++ API.

#include <chrono>
#include <filesystem>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "flags/coord_flag_env_handler.hpp"
#include "query/exceptions.hpp"
#include "query/frontend/opencypher/parser.hpp"
#include "query/query_user.hpp"
#include "utils/on_scope_exit.hpp"
#include "utils/temporal.hpp"
#include "versioning/branch_create.hpp"
#include "versioning/branch_info.hpp"
#include "versioning/gate.hpp"
#include "versioning/refusals.hpp"
#include "versioning_fixture.hpp"

using memgraph::tests::versioning_fixture::GateMessage;
using memgraph::tests::versioning_fixture::IntRows;
using memgraph::tests::versioning_fixture::Rows;
using memgraph::tests::versioning_fixture::ScopedDatabaseUser;
using memgraph::tests::versioning_fixture::ThrownMessage;
using memgraph::versioning::GateError;

namespace {

constexpr std::string_view kReplicaError =
    "Graph Versioning branches are not supported with replication in v1: branch operations are refused on a REPLICA. "
    "Run them on the MAIN instance.";

const std::vector<std::string> kBranchColumns{"name",
                                              "created_at",
                                              "current",
                                              "fork_timestamp",
                                              "age_seconds",
                                              "holds_back_main_gc",
                                              "main_unreleased_deltas",
                                              "unreleased_deltas",
                                              "status",
                                              "status_reason"};

void ExpectShowRefusedWith(InterpreterFaker &session, std::string_view message) {
  for (const auto *query : {"SHOW BRANCHES", "SHOW BRANCH", "USE BRANCH b"}) {
    EXPECT_EQ(ThrownMessage([&] { session.Interpret(query); }), message) << query;
  }
}

// Versioning flag on, no enterprise license.
class VersioningNoLicenseTest : public VersioningInterpreterTest {
 protected:
  void SetUp() override {
    VersioningInterpreterTest::SetUp();
    SetVersioningFlag(true);
  }
};

class VersioningMgmtTest : public VersioningGatedTest {
 protected:
  // Each InterpreterFaker ctor repoints interpreter_context.auth_checker at its own member, so it is reset to the
  // fixture's faker afterwards.
  std::vector<std::unique_ptr<InterpreterFaker>> SessionsOnBranch(int count, const std::string &name = "b") {
    std::vector<std::unique_ptr<InterpreterFaker>> sessions;
    for (int i = 0; i < count; ++i) {
      sessions.push_back(std::make_unique<InterpreterFaker>(&interpreter_context, db));
      Attach(sessions.back()->interpreter.current_db_, name);
    }
    interpreter_context.auth_checker = &faker.auth_checker;
    return sessions;
  }
};

}  // namespace

// CREATE BRANCH checks the flag, the license and the storage mode, then that the instance is MAIN, and reports the
// first failure.
TEST_F(VersioningInterpreterTest, CreateGateOrder) {
  faker.Interpret("STORAGE MODE IN_MEMORY_ANALYTICAL");
  const auto expect_refused_with = [&](std::string_view message) {
    EXPECT_EQ(ThrownMessage([&] { faker.Interpret("CREATE BRANCH 'a'"); }), message);
  };

  expect_refused_with(GateMessage(GateError::kDisabled));
  SetVersioningFlag(true);
  expect_refused_with(GateMessage(GateError::kNoLicense));
  memgraph::license::global_license_checker.EnableTesting();
  expect_refused_with(GateMessage(GateError::kUnsupportedStorageMode));
  faker.Interpret("STORAGE MODE IN_MEMORY_TRANSACTIONAL");
  ASSERT_TRUE(repl_state.Lock()->SetReplicationRoleReplica(
      memgraph::replication::ReplicationServerConfig{.repl_server =
                                                         memgraph::io::network::Endpoint("127.0.0.1", 30246)},
      /*maybe_main_uuid=*/std::nullopt));
  expect_refused_with(kReplicaError);
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("DROP BRANCH 'a'"); }), kReplicaError);
  EXPECT_TRUE(db->version_store()->Empty());
}

// Branch queries other than CREATE BRANCH check the flag and the storage mode, then that the instance is MAIN, and
// report the first failure.
TEST_F(VersioningInterpreterTest, ShowGateOrder) {
  memgraph::license::global_license_checker.EnableTesting();
  faker.Interpret("STORAGE MODE IN_MEMORY_ANALYTICAL");

  ExpectShowRefusedWith(faker, GateMessage(GateError::kDisabled));
  SetVersioningFlag(true);
  ExpectShowRefusedWith(faker, GateMessage(GateError::kUnsupportedStorageMode));
  faker.Interpret("STORAGE MODE IN_MEMORY_TRANSACTIONAL");
  ASSERT_TRUE(repl_state.Lock()->SetReplicationRoleReplica(
      memgraph::replication::ReplicationServerConfig{.repl_server =
                                                         memgraph::io::network::Endpoint("127.0.0.1", 30246)},
      /*maybe_main_uuid=*/std::nullopt));
  ExpectShowRefusedWith(faker, kReplicaError);
}

// A database gets its branch registry only when it starts in IN_MEMORY_TRANSACTIONAL.
TEST_F(VersioningGatedTest, DatabaseStartedInAnotherStorageModeHasNoBranches) {
  auto analytical_config = config;
  analytical_config.durability.storage_directory = data_directory / "analytical_db";
  analytical_config.salient.storage_mode = memgraph::storage::StorageMode::IN_MEMORY_ANALYTICAL;
  // Startup refuses versioning outside IN_MEMORY_TRANSACTIONAL, so such a database has no registry; the flag is flipped
  // on afterwards, as SetVersioningFlag does.
  analytical_config.experimental_versioning = false;
  memgraph::utils::Gatekeeper<memgraph::dbms::Database> gk{analytical_config, &kv, "analytical_db"};
  auto analytical_db = *gk.access();
  analytical_db->storage()->config_.experimental_versioning = true;
  InterpreterFaker session{&interpreter_context, analytical_db};
  session.Interpret("STORAGE MODE IN_MEMORY_TRANSACTIONAL");

  ExpectShowRefusedWith(session,
                        "Graph versioning is not available for this database: it did not start in "
                        "IN_MEMORY_TRANSACTIONAL storage mode.");
}

TEST_F(VersioningGatedTest, ShowBranchesListsMainFirstWithCurrent) {
  auto *version_store = db->version_store();
  ASSERT_TRUE(version_store->CreateBranch("feature"));
  ASSERT_TRUE(version_store->CreateBranch("other"));
  InterpreterFaker on_feature{&interpreter_context, db};
  Attach(on_feature.interpreter.current_db_, "feature");
  const auto created_at =
      memgraph::utils::LocalDateTime(version_store->Get("feature")->info.created_at_us).ToStringWTZ();

  {
    auto stream = faker.Interpret("SHOW BRANCHES");
    ASSERT_EQ(stream.GetHeader(), kBranchColumns);
    const auto &rows = stream.GetResults();
    ASSERT_EQ(rows.size(), 3U);
    EXPECT_EQ(rows[0][0].ValueString(), "main");
    EXPECT_TRUE(rows[0][1].type() == memgraph::communication::bolt::Value::Type::Null);
    EXPECT_TRUE(rows[0][2].ValueBool());
    EXPECT_EQ(rows[1][0].ValueString(), "feature");
    EXPECT_EQ(rows[1][1].ValueString(), created_at);
    EXPECT_FALSE(rows[1][2].ValueBool());
    EXPECT_EQ(rows[2][0].ValueString(), "other");
    for (const auto &row : rows) {
      EXPECT_EQ(row[8].ValueString(), "available") << row[0].ValueString();
      EXPECT_TRUE(row[9].type() == memgraph::communication::bolt::Value::Type::Null) << row[0].ValueString();
    }
  }
  {
    auto stream = on_feature.Interpret("SHOW BRANCHES");
    const auto &rows = stream.GetResults();
    ASSERT_EQ(rows.size(), 3U);
    EXPECT_FALSE(rows[0][2].ValueBool());
    EXPECT_TRUE(rows[1][2].ValueBool());
  }
}

// The columns an operator reads to find a forgotten branch holding main's GC back: the fork timestamp, the age, whether
// this is the oldest pin and main's unreleased delta count (a gauge, the same on every row). Main has no fork and no
// branch delta count.
TEST_F(VersioningGatedTest, ShowBranchesReportsForkPinAgeAndWhichBranchHoldsMainsGcBack) {
  auto *version_store = db->version_store();
  ASSERT_TRUE(version_store->CreateBranch("older"));
  faker.Interpret("CREATE (:A)");
  ASSERT_TRUE(version_store->CreateBranch("newer"));
  const auto older = *version_store->Get("older");
  const auto newer = *version_store->Get("newer");
  ASSERT_LT(older.fork_ts, newer.fork_ts);

  const auto expect_rows = [&](const std::string &query, size_t first) {
    auto stream = faker.Interpret(query);
    ASSERT_EQ(stream.GetHeader(), kBranchColumns) << query;
    const auto &rows = stream.GetResults();
    for (const auto &row : rows) {
      ASSERT_EQ(row.size(), kBranchColumns.size()) << query;
      if (row[0].ValueString() == "main") {
        EXPECT_TRUE(row[7].type() == memgraph::communication::bolt::Value::Type::Null) << query;
        EXPECT_TRUE(row[3].type() == memgraph::communication::bolt::Value::Type::Null) << query;
        EXPECT_TRUE(row[4].type() == memgraph::communication::bolt::Value::Type::Null) << query;
        EXPECT_TRUE(row[5].type() == memgraph::communication::bolt::Value::Type::Null) << query;
      } else if (row[0].ValueString() == "older") {
        EXPECT_EQ(row[3].ValueInt(), static_cast<int64_t>(older.fork_ts)) << query;
        EXPECT_GE(row[4].ValueInt(), 0) << query;
        EXPECT_TRUE(row[5].ValueBool()) << query;
      } else {
        EXPECT_EQ(row[0].ValueString(), "newer") << query;
        EXPECT_EQ(row[3].ValueInt(), static_cast<int64_t>(newer.fork_ts)) << query;
        EXPECT_GE(row[4].ValueInt(), 0) << query;
        EXPECT_FALSE(row[5].ValueBool()) << query;
      }
    }
    EXPECT_EQ(rows.size(), first) << query;
  };
  expect_rows("SHOW BRANCHES", 3U);
  expect_rows("SHOW BRANCH older", 1U);
}

// A branch that startup could not restore holds no pin, so it cannot be what holds main's GC back, whatever fork
// timestamp its ledger entry keeps.
TEST_F(VersioningGatedTest, AnUnavailableBranchDoesNotHoldBackMainsGc) {
  auto *version_store = db->version_store();
  ASSERT_TRUE(version_store->CreateBranch("lost"));
  faker.Interpret("CREATE (:A)");
  ASSERT_TRUE(version_store->CreateBranch("live"));
  version_store->MarkUnavailable(version_store->Get("lost")->info.id, "the write-ahead log is missing");

  auto stream = faker.Interpret("SHOW BRANCHES");
  const auto &rows = stream.GetResults();
  ASSERT_EQ(rows.size(), 3U);
  EXPECT_EQ(rows[1][0].ValueString(), "lost");
  EXPECT_FALSE(rows[1][5].ValueBool());
  EXPECT_EQ(rows[2][0].ValueString(), "live");
  EXPECT_TRUE(rows[2][5].ValueBool());
}

// SHOW BRANCH without a name reports the session's branch; a quoted name is a stripped literal, so the cached AST must
// not keep the first name it was parsed with.
TEST_F(VersioningGatedTest, ShowBranchReportsOneBranch) {
  ASSERT_TRUE(db->version_store()->CreateBranch("feature"));
  ASSERT_TRUE(db->version_store()->CreateBranch("other"));
  InterpreterFaker on_feature{&interpreter_context, db};
  Attach(on_feature.interpreter.current_db_, "feature");

  const auto row = [](InterpreterFaker &session, const std::string &query) {
    auto stream = session.Interpret(query);
    EXPECT_EQ(stream.GetHeader(), kBranchColumns) << query;
    EXPECT_EQ(stream.GetResults().size(), 1U) << query;
    const auto &r = stream.GetResults().at(0);
    return std::tuple{
        r[0].ValueString(), r[1].type() == memgraph::communication::bolt::Value::Type::Null, r[2].ValueBool()};
  };
  EXPECT_EQ(row(faker, "SHOW BRANCH"), std::tuple("main", true, true));
  EXPECT_EQ(row(on_feature, "SHOW BRANCH"), std::tuple("feature", false, true));
  EXPECT_EQ(row(on_feature, "SHOW BRANCH main"), std::tuple("main", true, false));
  EXPECT_EQ(row(faker, "SHOW BRANCH 'feature'"), std::tuple("feature", false, false));
  EXPECT_EQ(row(faker, "SHOW BRANCH 'other'"), std::tuple("other", false, false));
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("SHOW BRANCH 'nope'"); }), "Branch 'nope' does not exist.");
}

// Main's unreleased deltas and a branch's are separate gauges. Uncommitted writes are used because GC cannot release
// them, whatever its timing.
TEST_F(VersioningMgmtTest, ShowBranchesCountsMainsAndTheBranchsUnreleasedDeltasApart) {
  Fork("b");
  faker.interpreter.current_db_.SetBranch(nullptr);
  auto sessions = SessionsOnBranch(2);

  const auto counts = [&] {
    const auto stream = sessions[1]->Interpret("SHOW BRANCHES");
    int64_t main_deltas = -1;
    int64_t branch_deltas = -1;
    for (const auto &row : stream.GetResults()) {
      if (row[0].ValueString() == "main") {
        main_deltas = row[6].ValueInt();
      } else {
        branch_deltas = row[7].ValueInt();
      }
    }
    return std::pair{main_deltas, branch_deltas};
  };
  const auto [main_before, branch_before] = counts();
  EXPECT_EQ(branch_before, 0);

  sessions[0]->Interpret("BEGIN");
  sessions[0]->Interpret("CREATE (:A)");
  const auto [main_after_branch_write, branch_after_branch_write] = counts();
  EXPECT_GT(branch_after_branch_write, 0);
  EXPECT_LE(main_after_branch_write, main_before) << "a branch write is not main's";

  faker.Interpret("BEGIN");
  faker.Interpret("CREATE (:M)");
  const auto [main_after_main_write, branch_after_main_write] = counts();
  EXPECT_GT(main_after_main_write, main_after_branch_write);
  EXPECT_EQ(branch_after_main_write, branch_after_branch_write) << "a main write is not the branch's";

  faker.Interpret("ROLLBACK");
  sessions[0]->Interpret("ROLLBACK");
}

// A session whose database was dropped from under it has none left: every branch statement is refused like any other
// query, none aborts the server.
TEST_F(VersioningGatedTest, BranchStatementsWithoutACurrentDatabaseAreRefused) {
  faker.interpreter.ResetDB();
  for (const auto *query : {"SHOW BRANCH", "SHOW BRANCHES", "CREATE BRANCH x", "DROP BRANCH x", "USE BRANCH x"}) {
    EXPECT_EQ(ThrownMessage([&] { faker.Interpret(query); }), "Database required for query execution.") << query;
  }
}

TEST_F(VersioningGatedTest, BranchQueriesAreRefusedInExplicitTransactions) {
  faker.Interpret("BEGIN");
  for (const auto *query : {"SHOW BRANCHES", "CREATE BRANCH 'a'", "DROP BRANCH 'a'", "USE BRANCH 'a'"}) {
    EXPECT_THROW(faker.Interpret(query), memgraph::query::VersioningQueryInMulticommandTxException) << query;
  }
  faker.Interpret("ROLLBACK");
  EXPECT_TRUE(db->version_store()->Empty());
}

// A procedure's caller holds an accessor of its own, so no branch statement can run in its nested query; the
// refusal comes before any effect.
TEST_F(VersioningGatedTest, BranchStatementsAreRefusedInAProcedure) {
  faker.Interpret("CREATE BRANCH b");
  faker.Interpret("USE BRANCH b");
  InterpreterFaker nested{&interpreter_context, db};
  // The nested faker installed its own checker, which dies with it.
  interpreter_context.auth_checker = &faker.auth_checker;
  nested.interpreter.MarkNested();

  for (const auto *query : {"CREATE BRANCH z", "DROP BRANCH b", "USE BRANCH main", "SHOW BRANCHES", "SHOW BRANCH"}) {
    EXPECT_EQ(ThrownMessage([&] { nested.Interpret(query); }), "Branch statements cannot run inside a procedure.")
        << query;
  }
  EXPECT_EQ(faker.interpreter.current_db_.CurrentVersion(), "b");
  EXPECT_FALSE(nested.interpreter.current_db_.CurrentVersion().has_value());
  EXPECT_EQ(faker.Interpret("SHOW BRANCHES").GetResults().size(), 2U) << "main and b only: nothing created or dropped";
}

// A name that is not a plain identifier fails as a grammar error; for branch statements the message says to quote it.
TEST_F(VersioningGatedTest, BranchNameThatIsNotAnIdentifierGetsAQuotingHint) {
  for (const auto *query :
       {"SHOW BRANCH a-b", "show branch a.b", "SHOW BRANCH 007", "USING BRANCH a-b MATCH (n) RETURN n"}) {
    EXPECT_THAT(ThrownMessage([&] { faker.Interpret(query); }),
                ::testing::HasSubstr("quote it, for example 'my-branch' or `my-branch`."))
        << query;
  }
  for (const auto *query : {"MATCH (n RETURN n", "SHOW BRANCH x garbage", "SHOW DATABASE a-b"}) {
    EXPECT_THAT(ThrownMessage([&] { faker.Interpret(query); }), ::testing::Not(::testing::HasSubstr("quote it")))
        << query;
  }
  EXPECT_NO_THROW(memgraph::query::frontend::opencypher::Parser{"SHOW BRANCH `007`"});
}

// SHOW BRANCHES FOR DATABASE is authorized against the listed database, before the database is looked up.
TEST_F(VersioningGatedTest, ShowBranchesForDatabaseIsAuthorizedAgainstTheListedDatabase) {
  auto user = std::make_shared<ScopedDatabaseUser>(std::set<std::string, std::less<>>{"memgraph"});
  faker.interpreter.SetUser(user);
  EXPECT_THAT(ThrownMessage([&] { faker.Interpret("SHOW BRANCHES FOR DATABASE other_tenant"); }),
              ::testing::HasSubstr("not authorized to execute this query on database \"other_tenant\""));
  EXPECT_THAT(*user->asked_,
              ::testing::Contains(::testing::Pair(
                  "other_tenant", ::testing::ElementsAre(memgraph::query::AuthQuery::Privilege::BRANCH_USE))));
}

// The privilege is checked before the gate rows that follow the flag, so a user without it learns nothing about how
// versioning is set up.
TEST_F(VersioningInterpreterTest, ShowChecksThePrivilegeBeforeTheGate) {
  SetVersioningFlag(true);
  faker.Interpret("STORAGE MODE IN_MEMORY_ANALYTICAL");
  faker.interpreter.SetUser(std::make_shared<ScopedDatabaseUser>(std::set<std::string, std::less<>>{}));
  EXPECT_THAT(ThrownMessage([&] { faker.Interpret("SHOW BRANCH"); }),
              ::testing::HasSubstr("not authorized to execute this query"));
}

// With the flag off no grant makes a branch query work, so the disabled text comes before any branch privilege, for a
// user with the database and for one without it.
TEST_F(VersioningInterpreterTest, FlagOffRefusesBeforeTheBranchPrivilege) {
  auto denied = std::make_shared<ScopedDatabaseUser>(std::set<std::string, std::less<>>{"memgraph"});
  denied->denied_ = {memgraph::query::AuthQuery::Privilege::BRANCH_USE,
                     memgraph::query::AuthQuery::Privilege::BRANCH_EDIT};
  auto no_database = std::make_shared<ScopedDatabaseUser>(std::set<std::string, std::less<>>{});
  for (const auto &user : {denied, no_database}) {
    faker.interpreter.SetUser(user);
    for (const auto *query : {"SHOW BRANCH",
                              "SHOW BRANCHES",
                              "SHOW BRANCHES FOR DATABASE memgraph",
                              "CREATE BRANCH c",
                              "DROP BRANCH c",
                              "USE BRANCH b"}) {
      EXPECT_EQ(ThrownMessage([&] { faker.Interpret(query); }), GateMessage(GateError::kDisabled)) << query;
    }
  }
}

// A user with the database but without BRANCH_USE is told which privilege is missing.
TEST_F(VersioningGatedTest, ShowAndUseBranchNameAMissingBranchUse) {
  auto user = std::make_shared<ScopedDatabaseUser>(std::set<std::string, std::less<>>{"memgraph"});
  user->denied_ = {memgraph::query::AuthQuery::Privilege::BRANCH_USE};
  faker.interpreter.SetUser(user);
  for (const auto *query : {"SHOW BRANCH", "SHOW BRANCHES", "SHOW BRANCHES FOR DATABASE memgraph", "USE BRANCH b"}) {
    EXPECT_EQ(ThrownMessage([&] { faker.Interpret(query); }),
              "You are not authorized to execute this query on database \"memgraph\"! Missing privilege: BRANCH_USE. "
              "Ask your database administrator to grant it.")
        << query;
  }
}

// The privilege is checked before the gate's storage-mode row.
TEST_F(VersioningGatedTest, UseBranchChecksBranchUseBeforeTheStorageMode) {
  faker.Interpret("STORAGE MODE IN_MEMORY_ANALYTICAL");
  auto user = std::make_shared<ScopedDatabaseUser>(std::set<std::string, std::less<>>{"memgraph"});
  user->denied_ = {memgraph::query::AuthQuery::Privilege::BRANCH_USE};
  faker.interpreter.SetUser(user);
  EXPECT_THAT(ThrownMessage([&] { faker.Interpret("USE BRANCH b"); }),
              ::testing::HasSubstr("Missing privilege: BRANCH_USE."));
}

// Without the database there is no branch privilege to name, so the denial stays the generic one.
TEST_F(VersioningGatedTest, ShowWithoutTheDatabaseDoesNotNameAPrivilege) {
  faker.interpreter.SetUser(std::make_shared<ScopedDatabaseUser>(std::set<std::string, std::less<>>{}));
  EXPECT_THAT(ThrownMessage([&] { faker.Interpret("SHOW BRANCH"); }),
              ::testing::AllOf(::testing::StartsWith("You are not authorized to execute this query on database "
                                                     "\"memgraph\"! Please contact your database administrator."),
                               ::testing::Not(::testing::HasSubstr("Missing privilege"))));
}

// CREATE and DROP BRANCH need BRANCH_EDIT, and are authorized for nothing else: BRANCH_USE is not enough.
TEST_F(VersioningGatedTest, CreateAndDropBranchNeedBranchEdit) {
  ASSERT_TRUE(db->version_store()->CreateBranch("d"));
  auto user = std::make_shared<ScopedDatabaseUser>(std::set<std::string, std::less<>>{"memgraph"});
  faker.interpreter.SetUser(user);
  faker.Interpret("CREATE BRANCH c");
  faker.Interpret("DROP BRANCH d");
  EXPECT_THAT(*user->asked_, ::testing::Not(::testing::IsEmpty()));
  EXPECT_THAT(*user->asked_,
              ::testing::Each(::testing::Pair(
                  "memgraph", ::testing::ElementsAre(memgraph::query::AuthQuery::Privilege::BRANCH_EDIT))));
}

// BRANCH_USE does not stand in for BRANCH_EDIT, and the denial names the one that is missing.
TEST_F(VersioningGatedTest, CreateAndDropBranchNameAMissingBranchEdit) {
  ASSERT_TRUE(db->version_store()->CreateBranch("d"));
  auto user = std::make_shared<ScopedDatabaseUser>(std::set<std::string, std::less<>>{"memgraph"});
  user->denied_ = {memgraph::query::AuthQuery::Privilege::BRANCH_EDIT};
  faker.interpreter.SetUser(user);
  for (const auto *query : {"CREATE BRANCH c", "DROP BRANCH d"}) {
    EXPECT_EQ(ThrownMessage([&] { faker.Interpret(query); }),
              "You are not authorized to execute this query on database \"memgraph\"! Missing privilege: BRANCH_EDIT. "
              "Ask your database administrator to grant it.")
        << query;
  }
}

// The privilege is checked before the gate's storage-mode row.
TEST_F(VersioningGatedTest, CreateAndDropBranchCheckBranchEditBeforeTheStorageMode) {
  faker.Interpret("STORAGE MODE IN_MEMORY_ANALYTICAL");
  auto user = std::make_shared<ScopedDatabaseUser>(std::set<std::string, std::less<>>{"memgraph"});
  user->denied_ = {memgraph::query::AuthQuery::Privilege::BRANCH_EDIT};
  faker.interpreter.SetUser(user);
  for (const auto *query : {"CREATE BRANCH c", "DROP BRANCH d"}) {
    EXPECT_THAT(ThrownMessage([&] { faker.Interpret(query); }), ::testing::HasSubstr("Missing privilege: BRANCH_EDIT."))
        << query;
  }
}

// A tenant without a license is read-only, which listing its branches respects.
TEST_F(VersioningNoLicenseTest, ShowBranchesWorksOnAnUnlicensedTenant) {
  auto tenant_config = config;
  tenant_config.durability.storage_directory = data_directory / "tenant";
  tenant_config.salient.name = "tenant";
  memgraph::utils::Gatekeeper<memgraph::dbms::Database> gk{tenant_config, &kv, "tenant"};
  auto tenant = *gk.access();
  InterpreterFaker session{&interpreter_context, tenant};
  interpreter_context.auth_checker = &faker.auth_checker;
  for (const auto *query : {"SHOW BRANCHES", "SHOW BRANCH"}) {
    EXPECT_EQ(session.Interpret(query).GetResults().size(), 1U) << query;
  }
}

TEST_F(VersioningGatedTest, CreateAndDropBranch) {
  faker.Interpret("CREATE (:A)");
  {
    auto stream = faker.Interpret("CREATE BRANCH 'feature'");
    EXPECT_TRUE(stream.GetHeader().empty());
    EXPECT_TRUE(stream.GetResults().empty());
  }
  // The quoted name is a stripped literal: the cached AST must not keep the first one.
  faker.Interpret("CREATE BRANCH 'other'");
  faker.Interpret("CREATE BRANCH bare");
  EXPECT_FALSE(faker.interpreter.current_db_.CurrentVersion().has_value()) << "CREATE BRANCH does not switch";
  faker.Interpret("CREATE (:A)");
  EXPECT_EQ(IntRows(faker, "MATCH (n:A) RETURN count(n)"), (Rows{{2}}));
  EXPECT_EQ(faker.Interpret("SHOW BRANCHES").GetResults().size(), 4U);
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("CREATE BRANCH 'feature'"); }), "Branch 'feature' already exists.");

  // Issued from a branch, CREATE BRANCH still forks from main.
  Attach(faker.interpreter.current_db_, "feature");
  faker.Interpret("CREATE (:A)");
  faker.Interpret("CREATE BRANCH 'from_branch'");
  EXPECT_EQ(faker.interpreter.current_db_.CurrentVersion(), "feature") << "CREATE BRANCH does not move the session";
  faker.interpreter.current_db_.SetBranch(nullptr);
  InterpreterFaker other{&interpreter_context, db};
  interpreter_context.auth_checker = &faker.auth_checker;
  Attach(other.interpreter.current_db_, "from_branch");
  EXPECT_EQ(IntRows(other, "MATCH (n:A) RETURN count(n)"), (Rows{{2}}));
  other.interpreter.current_db_.SetBranch(nullptr);

  for (const auto *query :
       {"DROP BRANCH 'feature'", "DROP BRANCH 'other'", "DROP BRANCH bare", "DROP BRANCH from_branch"}) {
    EXPECT_TRUE(faker.Interpret(query).GetResults().empty()) << query;
  }
  EXPECT_TRUE(db->version_store()->Empty());
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("DROP BRANCH 'feature'"); }), "Branch 'feature' does not exist.");
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("DROP BRANCH main"); }), "Branch 'main' does not exist.");
}

// The statement validates the name; the rules themselves are pinned by the ValidateBranchName unit tests.
TEST_F(VersioningGatedTest, InvalidBranchNameRejected) {
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("CREATE BRANCH main"); }), "'main' is a reserved branch name.");
  EXPECT_THAT(ThrownMessage([&] { faker.Interpret("CREATE BRANCH ''"); }), ::testing::HasSubstr("Invalid branch name"));
  EXPECT_TRUE(db->version_store()->Empty());
}

// A branch whose files could not be recovered at startup is listed with status 'unavailable' and the reason; main and
// healthy branches are 'available' with no reason. DROP removes it, and its name stays taken until then.
TEST_F(VersioningGatedTest, AnUnavailableBranchIsListedWithItsReasonAndDrops) {
  auto *version_store = db->version_store();
  ASSERT_TRUE(version_store->CreateBranch("good"));
  const auto bad = version_store->CreateBranch("bad");
  ASSERT_TRUE(bad);
  version_store->MarkUnavailable(bad->id, "the write-ahead log directory is missing");

  auto stream = faker.Interpret("SHOW BRANCH bad");
  ASSERT_EQ(stream.GetHeader(), kBranchColumns);
  ASSERT_EQ(stream.GetResults().size(), 1U);
  EXPECT_EQ(stream.GetResults()[0][8].ValueString(), "unavailable");
  EXPECT_EQ(stream.GetResults()[0][9].ValueString(), "the write-ahead log directory is missing");

  EXPECT_THAT(ThrownMessage([&] { faker.Interpret("CREATE BRANCH bad"); }), ::testing::HasSubstr("already exists"));
  faker.Interpret("DROP BRANCH bad");
  EXPECT_FALSE(version_store->Exists("bad"));
  EXPECT_EQ(faker.Interpret("SHOW BRANCHES").GetResults().size(), 2U);
  faker.Interpret("CREATE BRANCH bad");
}

// DROP BRANCH is a registry operation, not a graph write: a tenant without a license can drop its branches, an
// unavailable one included, while CREATE stays refused.
TEST_F(VersioningNoLicenseTest, DropBranchWorksOnAnUnlicensedTenant) {
  auto tenant_config = config;
  tenant_config.durability.storage_directory = data_directory / "tenant";
  tenant_config.salient.name = "tenant";
  memgraph::utils::Gatekeeper<memgraph::dbms::Database> gk{tenant_config, &kv, "tenant"};
  auto tenant = *gk.access();
  InterpreterFaker session{&interpreter_context, tenant};
  interpreter_context.auth_checker = &faker.auth_checker;
  auto *version_store = tenant->version_store();
  ASSERT_TRUE(version_store->CreateBranch("live"));
  const auto lost = version_store->CreateBranch("lost");
  ASSERT_TRUE(lost);
  version_store->MarkUnavailable(lost->id, "the write-ahead log is missing");

  EXPECT_NE(ThrownMessage([&] { session.Interpret("CREATE BRANCH 'c'"); }), "<no exception>");
  for (const auto *name : {"live", "lost"}) {
    EXPECT_EQ(ThrownMessage([&] { session.Interpret(std::string{"DROP BRANCH "} + name); }), "<no exception>") << name;
    EXPECT_FALSE(version_store->Exists(name)) << name;
  }
}

// Without a valid license a branch stays readable and USE BRANCH still moves, so a session on one is never stuck.
TEST_F(VersioningGatedTest, WithoutLicenseBranchesAreReadOnly) {
  faker.Interpret("CREATE (:V {id: 1})");
  faker.Interpret("CREATE BRANCH 'keep'");
  Fork("b");
  faker.Interpret("CREATE (:V {id: 2})");

  memgraph::license::global_license_checker.DisableTesting();
  EXPECT_EQ(IntRows(faker, "MATCH (n:V) RETURN count(n)"), (Rows{{2}}));
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("CREATE (:V {id: 3})"); }), GateMessage(GateError::kNoLicense));
  faker.Interpret("USE BRANCH 'keep'");
  faker.Interpret("USE BRANCH main");
}

// DROP moves the session to main only when the branch it removes is the session's own, by id: dropping another branch
// leaves it where it is, and so does dropping a re-created branch of the name the session still holds a dropped one of.
TEST_F(VersioningGatedTest, DropMovesTheSessionToMainOnlyWhenItRemovesTheSessionsOwnBranch) {
  auto &current_db = faker.interpreter.current_db_;
  Fork();
  ASSERT_TRUE(db->version_store()->CreateBranch("other"));
  faker.Interpret("DROP BRANCH other");
  EXPECT_EQ(current_db.CurrentVersion(), "b");

  // Prepared while 'b' is the session's live branch; another session drops and re-creates 'b' before the pull.
  auto [stream, qid] = faker.Prepare("DROP BRANCH b");
  const auto dropped = db->version_store()->DropBranch("b");
  ASSERT_EQ(dropped.value(), memgraph::versioning::DropResult::kDropped);
  EXPECT_EQ(dropped->id, current_db.branch()->info().id) << "DropBranch names the branch it removed";
  ASSERT_TRUE(db->version_store()->CreateBranch("b"));
  faker.Pull(&stream, {}, qid);
  EXPECT_FALSE(db->version_store()->Exists("b"));
  EXPECT_EQ(current_db.CurrentVersion(), "b") << "a gone branch never falls back to main";
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("RETURN 1"); }),
            "Branch 'b' no longer exists. Run USE BRANCH or USE DATABASE to continue.");
  current_db.SetBranch(nullptr);

  Fork("c");
  faker.Interpret("DROP BRANCH c");
  EXPECT_FALSE(current_db.CurrentVersion().has_value()) << "dropping its own branch moves the session to main";
}

// A broken main came up empty after a failed recovery; a branch forked from it would hide that.
TEST_F(VersioningGatedTest, CreateBranchIsRefusedOnABrokenMainButDropAndShowAreNot) {
  faker.Interpret("CREATE BRANCH b");
  db->storage()->SetBroken(true);
  const memgraph::utils::OnScopeExit repair{[&] { db->storage()->SetBroken(false); }};
  EXPECT_THAT(ThrownMessage([&] { faker.Interpret("CREATE BRANCH c"); }), ::testing::HasSubstr("broken state"));
  EXPECT_FALSE(db->version_store()->Exists("c"));
  EXPECT_NO_THROW(faker.Interpret("SHOW BRANCHES"));
  EXPECT_NO_THROW(faker.Interpret("DROP BRANCH b"));
}

// The build runs on the statement's own hold: a second shared hold would queue behind an exclusive waiter that the
// first one blocks.
TEST_F(VersioningGatedTest, CreateBranchOnMainBuildsOnTheCallersHoldBehindAQueuedExclusive) {
  auto *main = static_cast<memgraph::storage::InMemoryStorage *>(db->storage());
  auto guard = memgraph::storage::AcquireGuardOrThrow(main, memgraph::storage::StorageAccessType::READ, std::nullopt);
  std::thread exclusive{[&] { std::ignore = main->UniqueAccess(); }};
  // A queued exclusive request turns new shared ones away.
  while (main->TryAccess(memgraph::storage::StorageAccessType::READ) != nullptr) std::this_thread::yield();
  // A regression deadlocks the build for good; fail loudly instead of hanging the run.
  auto built = std::async(std::launch::async, [&] {
    return memgraph::versioning::CreateBranchOnMain(
        *db->version_store(), *main, "queued", memgraph::storage::LentHold{guard});
  });
  if (built.wait_for(std::chrono::seconds{30}) != std::future_status::ready) {
    ADD_FAILURE() << "CreateBranchOnMain deadlocked behind a queued exclusive access";
    std::abort();
  }
  EXPECT_TRUE(built.get().has_value());
  EXPECT_TRUE(guard.owns_lock()) << "the hold goes back to its lender";
  guard.unlock();
  exclusive.join();
  EXPECT_TRUE(db->version_store()->Exists("queued"));
}

// The statement takes its own READ hold on PULL; a storage access timeout there is the retryable error the client gets
// for any query that cannot get its access, and leaves no branch behind.
TEST_F(VersioningGatedTest, CreateBranchThatCannotGetMainsReadHoldTimesOutAndLeavesNothing) {
  auto *main = static_cast<memgraph::storage::InMemoryStorage *>(db->storage());
  auto const branches_directory = config.durability.storage_directory / memgraph::versioning::kBranchesDirectory;
  {
    auto unique = main->UniqueAccess();
    EXPECT_THROW(faker.Interpret("CREATE BRANCH 'late'"), memgraph::storage::SharedAccessTimeout);
  }
  EXPECT_TRUE(db->version_store()->Empty());
  EXPECT_TRUE(!std::filesystem::exists(branches_directory) || std::filesystem::is_empty(branches_directory));
  faker.Interpret("CREATE BRANCH 'late'");
  auto const late = db->version_store()->Get("late");
  ASSERT_TRUE(late);
  // Fork timestamps are minted like transaction starts, so a pin the timed-out attempt left would be below this one.
  for (uint64_t ts = 0; ts < late->fork_ts; ++ts) {
    EXPECT_FALSE(main->HistoricalAccess(ts).has_value()) << "fork timestamp " << ts << " is still pinned";
  }
}

// A coordinator may demote the instance it manages at any time, so such an instance does not create branches.
TEST_F(VersioningGatedTest, CreateBranchIsRefusedOnACoordinatorManagedInstance) {
  auto &setup = memgraph::flags::CoordinationSetupInstance();
  const memgraph::utils::OnScopeExit restore{[&setup, port = setup.management_port] { setup.management_port = port; }};
  setup.management_port = 10011;
  ASSERT_TRUE(setup.IsDataInstanceManagedByCoordinator());
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("CREATE BRANCH c"); }),
            memgraph::versioning::kCreateBranchOnCoordinatorManaged);
  EXPECT_TRUE(db->version_store()->Empty());
}

// A new branch has its core from the start, as one recovered at startup does, instead of building it on first use.
TEST_F(VersioningGatedTest, CreateBranchBuildsTheCoreImmediately) {
  faker.Interpret("CREATE (:A)");
  faker.Interpret("CREATE BRANCH 'b'");
  auto checkout = db->version_store()->Checkout("b");
  ASSERT_TRUE(checkout) << checkout.error();
  EXPECT_NE((*checkout)->core(), nullptr);
}
