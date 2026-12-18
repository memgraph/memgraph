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

#include <algorithm>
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

#include "query/exceptions.hpp"
#include "query/frontend/opencypher/parser.hpp"
#include "query/query_user.hpp"
#include "utils/on_scope_exit.hpp"
#include "utils/temporal.hpp"
#include "versioning/gate.hpp"
#include "versioning_fixture.hpp"

using memgraph::tests::versioning_fixture::GateMessage;
using memgraph::tests::versioning_fixture::IntRows;
using memgraph::tests::versioning_fixture::Rows;
using memgraph::tests::versioning_fixture::ThrownMessage;
using memgraph::versioning::GateError;

namespace {

constexpr std::string_view kReplicaError =
    "Graph Versioning branches are not supported with replication in v1: branch operations are refused on a REPLICA. "
    "Run them on the MAIN instance.";

const std::vector<std::string> kBranchColumns{"name",
                                              "created_at",
                                              "sessions",
                                              "current",
                                              "fork_timestamp",
                                              "age_seconds",
                                              "holds_back_main_gc",
                                              "main_unreleased_deltas",
                                              "unreleased_deltas",
                                              "status",
                                              "status_reason"};

void ExpectShowRefusedWith(InterpreterFaker &session, std::string_view message) {
  for (const auto *query : {"SHOW BRANCHES", "SHOW BRANCH"}) {
    EXPECT_EQ(ThrownMessage([&] { session.Interpret(query); }), message) << query;
  }
}

// Authorizes every privilege, but only on the databases it was built with, and records what each database was asked
// for.
struct ScopedDatabaseUser final : memgraph::query::QueryUserOrRole {
  using Asked = std::vector<std::pair<std::string, std::vector<memgraph::query::AuthQuery::Privilege>>>;

  explicit ScopedDatabaseUser(std::set<std::string, std::less<>> dbs)
      : memgraph::query::QueryUserOrRole{"scoped", {}}, dbs_{std::move(dbs)} {}

  bool IsAuthorized(const std::vector<memgraph::query::AuthQuery::Privilege> &privileges,
                    std::optional<std::string_view> db_name, memgraph::query::UserPolicy * /*policy*/) const override {
    if (db_name) asked_->emplace_back(std::string{*db_name}, privileges);
    return !db_name || dbs_.contains(*db_name);
  }

  std::shared_ptr<QueryUserOrRole> clone() const override { return std::make_shared<ScopedDatabaseUser>(*this); }

  std::vector<std::string> GetRolenames(std::optional<std::string> /*db_name*/) const override { return {}; }

  bool CanImpersonate(const std::string & /*target*/, memgraph::query::UserPolicy * /*policy*/,
                      std::optional<std::string_view> /*db_name*/) const override {
    return false;
  }

  std::string GetDefaultDB() const override { return "memgraph"; }

  std::set<std::string, std::less<>> dbs_;
  std::shared_ptr<Asked> asked_ = std::make_shared<Asked>();
};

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

// Only creating branches needs the license: listing them works without it.
TEST_F(VersioningNoLicenseTest, ShowNeedsNoLicense) {
  EXPECT_EQ(faker.Interpret("SHOW BRANCHES").GetResults().size(), 1U);
  EXPECT_EQ(faker.Interpret("SHOW BRANCH").GetResults().size(), 1U);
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

TEST_F(VersioningGatedTest, ShowBranchesListsMainFirstWithSessionsAndCurrent) {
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
    EXPECT_EQ(rows[0][2].ValueInt(), 1);
    EXPECT_TRUE(rows[0][3].ValueBool());
    EXPECT_EQ(rows[1][0].ValueString(), "feature");
    EXPECT_EQ(rows[1][1].ValueString(), created_at);
    EXPECT_EQ(rows[1][2].ValueInt(), 1);
    EXPECT_FALSE(rows[1][3].ValueBool());
    EXPECT_EQ(rows[2][0].ValueString(), "other");
    EXPECT_EQ(rows[2][2].ValueInt(), 0);
    EXPECT_FALSE(rows[2][3].ValueBool());
  }
  {
    auto stream = on_feature.Interpret("SHOW BRANCHES");
    const auto &rows = stream.GetResults();
    ASSERT_EQ(rows.size(), 3U);
    EXPECT_FALSE(rows[0][3].ValueBool());
    EXPECT_TRUE(rows[1][3].ValueBool());
    EXPECT_FALSE(rows[2][3].ValueBool());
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
        EXPECT_TRUE(row[8].type() == memgraph::communication::bolt::Value::Type::Null) << query;
        EXPECT_TRUE(row[4].type() == memgraph::communication::bolt::Value::Type::Null) << query;
        EXPECT_TRUE(row[5].type() == memgraph::communication::bolt::Value::Type::Null) << query;
        EXPECT_TRUE(row[6].type() == memgraph::communication::bolt::Value::Type::Null) << query;
      } else if (row[0].ValueString() == "older") {
        EXPECT_EQ(row[4].ValueInt(), static_cast<int64_t>(older.fork_ts)) << query;
        EXPECT_TRUE(row[6].ValueBool()) << query;
      } else {
        EXPECT_EQ(row[0].ValueString(), "newer") << query;
        EXPECT_EQ(row[4].ValueInt(), static_cast<int64_t>(newer.fork_ts)) << query;
        EXPECT_FALSE(row[6].ValueBool()) << query;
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
  EXPECT_FALSE(rows[1][6].ValueBool());
  EXPECT_EQ(rows[2][0].ValueString(), "live");
  EXPECT_TRUE(rows[2][6].ValueBool());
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
    return std::tuple{r[0].ValueString(),
                      r[1].type() == memgraph::communication::bolt::Value::Type::Null,
                      r[2].ValueInt(),
                      r[3].ValueBool()};
  };
  EXPECT_EQ(row(faker, "SHOW BRANCH"), std::tuple("main", true, 1, true));
  EXPECT_EQ(row(on_feature, "SHOW BRANCH"), std::tuple("feature", false, 1, true));
  EXPECT_EQ(row(on_feature, "SHOW BRANCH main"), std::tuple("main", true, 1, false));
  EXPECT_EQ(row(faker, "SHOW BRANCH 'feature'"), std::tuple("feature", false, 1, false));
  EXPECT_EQ(row(faker, "SHOW BRANCH 'other'"), std::tuple("other", false, 0, false));
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("SHOW BRANCH 'nope'"); }), "Branch 'nope' does not exist.");
}

// Main's unreleased deltas and a branch's are separate gauges. Uncommitted writes are used because GC cannot release
// them, whatever its timing.
TEST_F(VersioningMgmtTest, ShowBranchesCountsMainsAndTheBranchsUnreleasedDeltasApart) {
  Fork("b");
  faker.interpreter.current_db_.LeaveBranch();
  auto sessions = SessionsOnBranch(2);

  const auto counts = [&] {
    const auto stream = sessions[1]->Interpret("SHOW BRANCHES");
    int64_t main_deltas = -1;
    int64_t branch_deltas = -1;
    for (const auto &row : stream.GetResults()) {
      if (row[0].ValueString() == "main") {
        main_deltas = row[7].ValueInt();
      } else {
        branch_deltas = row[8].ValueInt();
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
  for (const auto *query : {"SHOW BRANCH", "SHOW BRANCHES FOR DATABASE memgraph", "CREATE BRANCH x", "DROP BRANCH x"}) {
    EXPECT_THAT(ThrownMessage([&] { faker.Interpret(query); }), ::testing::StartsWith("Database required for"))
        << query;
  }
}

TEST_F(VersioningGatedTest, BranchQueriesAreRefusedInExplicitTransactions) {
  faker.Interpret("BEGIN");
  for (const auto *query : {"SHOW BRANCHES", "CREATE BRANCH 'a'", "DROP BRANCH 'a'"}) {
    EXPECT_THROW(faker.Interpret(query), memgraph::query::VersioningQueryInMulticommandTxException) << query;
  }
  faker.Interpret("ROLLBACK");
  EXPECT_TRUE(db->version_store()->Empty());
}

// A name that is not a plain identifier fails as a grammar error; for branch statements the message says to quote it.
TEST_F(VersioningGatedTest, BranchNameThatIsNotAnIdentifierGetsAQuotingHint) {
  for (const auto *query : {"SHOW BRANCH a-b", "show branch a.b", "SHOW BRANCH 007"}) {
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

// The privilege is checked before the gate, so a user without it learns nothing about how versioning is set up.
TEST_F(VersioningInterpreterTest, ShowChecksThePrivilegeBeforeTheGate) {
  faker.interpreter.SetUser(std::make_shared<ScopedDatabaseUser>(std::set<std::string, std::less<>>{}));
  EXPECT_THAT(ThrownMessage([&] { faker.Interpret("SHOW BRANCH"); }),
              ::testing::HasSubstr("not authorized to execute this query"));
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
  EXPECT_EQ(session.Interpret("SHOW BRANCHES").GetResults().size(), 1U);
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
  faker.interpreter.current_db_.LeaveBranch();
  InterpreterFaker other{&interpreter_context, db};
  interpreter_context.auth_checker = &faker.auth_checker;
  Attach(other.interpreter.current_db_, "from_branch");
  EXPECT_EQ(IntRows(other, "MATCH (n:A) RETURN count(n)"), (Rows{{2}}));
  other.interpreter.current_db_.LeaveBranch();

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
  EXPECT_EQ(stream.GetResults()[0][9].ValueString(), "unavailable");
  EXPECT_EQ(stream.GetResults()[0][10].ValueString(), "the write-ahead log directory is missing");

  EXPECT_THAT(ThrownMessage([&] { faker.Interpret("CREATE BRANCH bad"); }), ::testing::HasSubstr("already exists"));
  faker.Interpret("DROP BRANCH bad");
  EXPECT_FALSE(version_store->Exists("bad"));
  EXPECT_EQ(faker.Interpret("SHOW BRANCHES").GetResults().size(), 2U);
  faker.Interpret("CREATE BRANCH bad");
}

// Without a valid license branches stay readable and droppable, so a session on one is never stuck.
TEST_F(VersioningGatedTest, WithoutLicenseBranchesAreReadOnlyAndDroppable) {
  faker.Interpret("CREATE (:V {id: 1})");
  faker.Interpret("CREATE BRANCH 'keep'");
  Fork("b");
  faker.Interpret("CREATE (:V {id: 2})");

  memgraph::license::global_license_checker.DisableTesting();
  const auto no_license = GateMessage(GateError::kNoLicense);
  EXPECT_EQ(IntRows(faker, "MATCH (n:V) RETURN count(n)"), (Rows{{2}}));
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("CREATE (:V {id: 3})"); }), no_license);
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("CREATE BRANCH 'c'"); }), no_license);
  EXPECT_FALSE(db->version_store()->Exists("c"));
  EXPECT_EQ(faker.Interpret("SHOW BRANCHES").GetResults().size(), 3U);

  faker.Interpret("DROP BRANCH 'b'");
  faker.Interpret("DROP BRANCH 'keep'");
  EXPECT_TRUE(db->version_store()->Empty());
}

TEST_F(VersioningGatedTest, DroppingTheOwnBranchLeavesTheSessionOnMainAndARecreationStartsFresh) {
  faker.Interpret("CREATE (:K {v: 1})");
  Fork();
  faker.Interpret("CREATE (:B {v: 2})");
  faker.Interpret("DROP BRANCH b");
  EXPECT_FALSE(faker.interpreter.current_db_.CurrentVersion().has_value());
  EXPECT_EQ(faker.interpreter.current_db_.branch(), nullptr);
  faker.Interpret("CREATE (:K {v: 4})");
  EXPECT_EQ(IntRows(faker, "MATCH (n:K) RETURN n.v ORDER BY n.v"), (Rows{{1}, {4}})) << "writes now land on main";

  faker.Interpret("CREATE BRANCH b");
  Attach(faker.interpreter.current_db_, "b");
  EXPECT_EQ(IntRows(faker, "MATCH (n:K) RETURN n.v ORDER BY n.v"), (Rows{{1}, {4}}));
  EXPECT_EQ(IntRows(faker, "MATCH (n:B) RETURN count(n)"), (Rows{{0}})) << "the dropped branch's data must not return";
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

// CREATE BRANCH holds main shared from Prepare to commit, so the storage-global operations that refuse while branches
// exist (they check under exclusive access) cannot run between the gate and the effect.
TEST_F(VersioningGatedTest, CreateBranchHoldsMainSharedFromPrepareToCommit) {
  auto *main = static_cast<memgraph::storage::InMemoryStorage *>(db->storage());
  auto [stream, qid] = faker.Prepare("CREATE BRANCH 'held'");
  EXPECT_EQ(main->TryAccess(memgraph::storage::StorageAccessType::UNIQUE), nullptr);
  faker.Pull(&stream, {}, qid);
  EXPECT_TRUE(db->version_store()->Exists("held"));
  EXPECT_NE(main->TryAccess(memgraph::storage::StorageAccessType::UNIQUE), nullptr);
}

// The build runs on the statement's own hold: a second shared hold would queue behind an exclusive waiter that the
// first one blocks.
TEST_F(VersioningGatedTest, ExclusiveOperationQueuedBehindCreateBranchCannotDeadlockIt) {
  auto *main = static_cast<memgraph::storage::InMemoryStorage *>(db->storage());
  auto [stream, qid] = faker.Prepare("CREATE BRANCH 'queued'");
  std::thread exclusive{[&] { std::ignore = main->UniqueAccess(); }};
  // A queued exclusive request turns new shared ones away.
  while (main->TryAccess(memgraph::storage::StorageAccessType::READ) != nullptr) std::this_thread::yield();
  // A regression deadlocks the Pull for good; fail loudly instead of hanging the run.
  auto pulled = std::async(std::launch::async, [&] { faker.Pull(&stream, {}, qid); });
  if (pulled.wait_for(std::chrono::seconds{30}) != std::future_status::ready) {
    ADD_FAILURE() << "CREATE BRANCH deadlocked behind a queued exclusive access";
    std::abort();
  }
  pulled.get();
  exclusive.join();
  EXPECT_TRUE(db->version_store()->Exists("queued"));
}

// A procedure's caller holds an accessor, so the statements that wait for access of their own are refused.
TEST_F(VersioningGatedTest, BranchQueriesAreRefusedInAProcedure) {
  InterpreterFaker nested{&interpreter_context, db};
  interpreter_context.auth_checker = &faker.auth_checker;
  nested.interpreter.MarkNested();
  for (const auto *query : {"CREATE BRANCH 'a'", "SHOW BRANCHES"}) {
    EXPECT_EQ(ThrownMessage([&] { nested.Interpret(query); }), "Branch statements cannot run inside a procedure.")
        << query;
  }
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
