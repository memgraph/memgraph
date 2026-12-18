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

// Graph Versioning: USE BRANCH, the Bolt db="<database>@<branch>" pin, and what a session does on a branch that is
// dropped under it.

#include <chrono>
#include <cstdlib>
#include <future>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "query/exceptions.hpp"
#include "versioning/gate.hpp"
#include "versioning_fixture.hpp"

using memgraph::tests::versioning_fixture::GateMessage;
using memgraph::tests::versioning_fixture::IntRows;
using memgraph::tests::versioning_fixture::Rows;
using memgraph::tests::versioning_fixture::ScopedDatabaseUser;
using memgraph::tests::versioning_fixture::ThrownMessage;
using memgraph::versioning::GateError;

namespace {
void DropUnderSessions(memgraph::versioning::VersionStore *store, std::string_view name) {
  const auto dropped = store->DropBranch(name);
  ASSERT_TRUE(dropped) << dropped.error();
  ASSERT_EQ(*dropped, memgraph::versioning::DropResult::kDropped);
}

// Sessions on branch `name`, as a fresh session's SHOW BRANCHES reports them (that session counts under main). The new
// session's ctor repoints the context's auth checker, so it is put back to `session`'s.
size_t SessionsOn(InterpreterFaker &session, memgraph::query::InterpreterContext &context,
                  const memgraph::dbms::DatabaseAccess &db, std::string_view name) {
  InterpreterFaker observer{&context, db};
  context.auth_checker = &session.auth_checker;
  for (const auto &row : observer.Interpret("SHOW BRANCHES").GetResults()) {
    if (row[0].ValueString() == name) return static_cast<size_t>(row[2].ValueInt());
  }
  return 0;
}

constexpr std::string_view kDeadBranch = "Branch 'b' no longer exists. Run USE BRANCH or USE DATABASE to continue.";

std::string Status(InterpreterFaker &session, const std::string &query) {
  auto stream = session.Interpret(query);
  EXPECT_EQ(stream.GetHeader(), std::vector<std::string>{"STATUS"}) << query;
  EXPECT_EQ(stream.GetResults().size(), 1U) << query;
  return stream.GetResults().at(0).at(0).ValueString();
}

// The Bolt layer authorises the privileges Prepare returns, so the decision is exercised the same way.
std::string RefusalOf(InterpreterFaker &faker, const std::string &query) {
  auto const message = ThrownMessage([&] {
    auto prepared =
        faker.interpreter.Prepare(query, [](auto *) { return memgraph::storage::ExternalPropertyValue::map_t{}; }, {});
    faker.interpreter.CheckAuthorized(prepared.privileges, prepared.db);
  });
  faker.Abort();
  return message == "<no exception>" ? "" : message;
}
}  // namespace

// The session reads and writes the branch it switched to until it switches again; an unknown branch leaves it where it
// was.
TEST_F(VersioningGatedTest, UseBranchMovesTheSessionUntilTheNextSwitch) {
  faker.Interpret("CREATE (:A {v: 1})");
  faker.Interpret("CREATE BRANCH feature");
  auto &current_db = faker.interpreter.current_db_;

  EXPECT_EQ(Status(faker, "USE BRANCH main"), "Already using branch main");
  EXPECT_EQ(Status(faker, "USE BRANCH feature"), "Using branch feature");
  EXPECT_EQ(Status(faker, "USE BRANCH 'feature'"), "Already using branch feature");
  EXPECT_EQ(faker.Interpret("SHOW BRANCH").GetResults().at(0)[0].ValueString(), "feature");
  faker.Interpret("MATCH (n:A) SET n.v = 2");
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("USE BRANCH 'nope'"); }), "Branch 'nope' does not exist.");
  EXPECT_EQ(current_db.CurrentVersion(), "feature") << "a failed switch leaves the session where it was";

  EXPECT_EQ(Status(faker, "USE BRANCH main"), "Using branch main");
  EXPECT_FALSE(current_db.CurrentVersion().has_value());
  EXPECT_EQ(IntRows(faker, "MATCH (n:A) RETURN n.v"), (Rows{{1}}));
  faker.Interpret("CREATE (:A {v: 3})");
  faker.Interpret("USE BRANCH feature");
  EXPECT_EQ(IntRows(faker, "MATCH (n:A) RETURN n.v"), (Rows{{2}})) << "main's later write is not the branch's";
}

// The old branch is released only once the new one is attached: a switch that fails half-way (here `c` is unavailable)
// keeps the session on its branch.
TEST_F(VersioningGatedTest, AFailedSwitchKeepsTheSessionOnItsBranch) {
  faker.Interpret("CREATE BRANCH b");
  faker.Interpret("CREATE BRANCH c");
  faker.Interpret("CREATE BRANCH d");
  faker.Interpret("USE BRANCH b");
  faker.Interpret("CREATE (:OnB)");
  auto *store = db->version_store();
  store->MarkUnavailable(store->Get("c")->info.id, "the write-ahead log directory is missing");

  const auto message = ThrownMessage([&] { faker.Interpret("USE BRANCH c"); });
  EXPECT_THAT(message, ::testing::HasSubstr("Branch 'c' is unavailable: the write-ahead log directory is missing."));
  EXPECT_THAT(message, ::testing::HasSubstr("restart Memgraph"));
  EXPECT_THAT(message, ::testing::HasSubstr("DROP BRANCH 'c'"));
  EXPECT_EQ(faker.interpreter.current_db_.CurrentVersion(), "b");
  EXPECT_EQ(SessionsOn(faker, interpreter_context, db, "b"), 1U);
  EXPECT_EQ(SessionsOn(faker, interpreter_context, db, "c"), 0U);
  EXPECT_EQ(IntRows(faker, "MATCH (n:OnB) RETURN count(n)"), (Rows{{1}}));

  faker.Interpret("USE BRANCH d");
  EXPECT_EQ(SessionsOn(faker, interpreter_context, db, "b"), 0U);
  EXPECT_EQ(SessionsOn(faker, interpreter_context, db, "d"), 1U);
  EXPECT_EQ(IntRows(faker, "MATCH (n:OnB) RETURN count(n)"), (Rows{{0}}));
}

// USE BRANCH checks the flag and the storage mode, then that the instance is MAIN; a refusal leaves the session where
// it was.
TEST_F(VersioningInterpreterTest, UseBranchGateOrder) {
  memgraph::license::global_license_checker.EnableTesting();
  ASSERT_TRUE(db->version_store()->CreateBranch("b"));
  const auto refused_with = [&](const char *query) { return ThrownMessage([&] { faker.Interpret(query); }); };

  EXPECT_EQ(refused_with("USE BRANCH b"), GateMessage(GateError::kDisabled));
  EXPECT_EQ(refused_with("USING BRANCH b RETURN 1"), GateMessage(GateError::kDisabled));
  SetVersioningFlag(true);
  ASSERT_TRUE(repl_state.Lock()->SetReplicationRoleReplica(
      memgraph::replication::ReplicationServerConfig{.repl_server =
                                                         memgraph::io::network::Endpoint("127.0.0.1", 30246)},
      /*maybe_main_uuid=*/std::nullopt));
  for (const auto *query :
       {"USE BRANCH b", "USE BRANCH main", "USING BRANCH b MATCH (n) RETURN n", "USING BRANCH main RETURN 1"}) {
    EXPECT_EQ(refused_with(query),
              "Graph Versioning branches are not supported with replication in v1: branch operations are refused on a "
              "REPLICA. Run them on the MAIN instance.")
        << query;
  }
  EXPECT_FALSE(faker.interpreter.current_db_.CurrentVersion().has_value());
}

// A pinned session cannot switch branches; on a branch dropped under it, the answer is that it is gone.
TEST_F(VersioningGatedTest, ADatabasePinnedSessionCannotUseBranch) {
  faker.Interpret("CREATE BRANCH b");
  faker.Interpret("USE BRANCH b");
  auto &current_db = faker.interpreter.current_db_;
  current_db.SetCurrentDB(*db_gk.access(), /*in_explicit_db=*/true);
  for (const auto *query : {"USE BRANCH b", "USE BRANCH main"}) {
    EXPECT_EQ(ThrownMessage([&] { faker.Interpret(query); }),
              "Branch switching is prohibited if the session explicitly defines the database.")
        << query;
  }
  EXPECT_EQ(current_db.CurrentVersion(), "b");

  DropUnderSessions(db->version_store(), "b");
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("USE BRANCH main"); }), "Branch 'b' no longer exists.");
}

// BRANCH_USE is required to attach to a branch, not to go back to main; the database access is required for both.
TEST_F(VersioningGatedTest, UseBranchNeedsBranchUseExceptForMain) {
  faker.Interpret("CREATE BRANCH b");
  auto user = std::make_shared<ScopedDatabaseUser>(std::set<std::string, std::less<>>{"memgraph"});
  faker.interpreter.SetUser(user);
  using Privilege = memgraph::query::AuthQuery::Privilege;
  for (const auto &[query, privileges] : std::vector<std::pair<std::string, std::vector<Privilege>>>{
           {"USE BRANCH b", {Privilege::BRANCH_USE}}, {"USE BRANCH 'main'", {}}, {"USE BRANCH main", {}}}) {
    user->asked_->clear();
    EXPECT_EQ(RefusalOf(faker, query), "") << query;
    EXPECT_THAT(*user->asked_,
                ::testing::AllOf(::testing::Not(::testing::IsEmpty()),
                                 ::testing::Each(::testing::Pair("memgraph", privileges))))
        << query;
  }

  faker.interpreter.SetUser(std::make_shared<ScopedDatabaseUser>(std::set<std::string, std::less<>>{}));
  for (const auto *query : {"USE BRANCH b", "USE BRANCH main"}) {
    EXPECT_THAT(RefusalOf(faker, query),
                ::testing::StartsWith("You are not authorized to execute this query on database \"memgraph\"!"))
        << query;
  }
}

// USING BRANCH is refused before the target is looked up or attached, so a user without BRANCH_USE cannot probe which
// branches exist; main needs database access only.
TEST_F(VersioningGatedTest, UsingBranchChecksBranchUseBeforeAttaching) {
  faker.Interpret("CREATE BRANCH b");
  faker.Interpret("CREATE BRANCH bad");
  auto *store = db->version_store();
  store->MarkUnavailable(store->Get("bad")->info.id, "the write-ahead log directory is missing");

  faker.interpreter.SetUser(std::make_shared<ScopedDatabaseUser>(std::set<std::string, std::less<>>{}));
  for (const auto *target : {"nope", "b", "bad", "main"}) {
    EXPECT_THAT(RefusalOf(faker, fmt::format("USING BRANCH {} RETURN 1", target)),
                ::testing::StartsWith("You are not authorized to execute this query on database \"memgraph\"!"))
        << target;
  }

  auto user = std::make_shared<ScopedDatabaseUser>(std::set<std::string, std::less<>>{"memgraph"});
  faker.interpreter.SetUser(user);
  using Privilege = memgraph::query::AuthQuery::Privilege;
  for (const auto &[target, privileges] :
       std::vector<std::pair<std::string, std::vector<Privilege>>>{{"b", {Privilege::BRANCH_USE}}, {"main", {}}}) {
    user->asked_->clear();
    EXPECT_EQ(RefusalOf(faker, fmt::format("USING BRANCH {} RETURN 1", target)), "") << target;
    EXPECT_THAT(*user->asked_,
                ::testing::AllOf(::testing::Not(::testing::IsEmpty()),
                                 ::testing::Each(::testing::Pair("memgraph", privileges))))
        << target;
  }
}

// A branch dropped under the session never falls back to main: every query fails, it is counted nowhere on main, and
// USE BRANCH to main or another branch gets it out.
TEST_F(VersioningGatedTest, SessionOnDroppedBranchFailsEveryQueryUntilItSwitches) {
  faker.Interpret("CREATE (:A {x: 1})");
  faker.Interpret("CREATE BRANCH c");
  for (const auto *exit : {"main", "c"}) {
    SCOPED_TRACE(exit);
    faker.Interpret("CREATE BRANCH b");
    faker.Interpret("USE BRANCH b");
    DropUnderSessions(db->version_store(), "b");

    for (const auto *query :
         {"MATCH (n:A) RETURN n.x", "SHOW BRANCH", "CREATE (:B)", "USING BRANCH main MATCH (n) RETURN n"}) {
      EXPECT_EQ(ThrownMessage([&] { faker.Interpret(query); }), kDeadBranch) << query;
    }
    EXPECT_EQ(faker.interpreter.current_db_.CurrentVersion(), "b") << "the session is not silently moved to main";
    EXPECT_EQ(ThrownMessage([&] { faker.Interpret("BEGIN"); }), kDeadBranch);
    faker.Interpret("ROLLBACK");
    EXPECT_EQ(SessionsOn(faker, interpreter_context, db, "main"), 1U) << "only the observer is on main";

    EXPECT_EQ(Status(faker, std::string{"USE BRANCH "} + exit), std::string{"Using branch "} + exit);
    EXPECT_EQ(IntRows(faker, "MATCH (n:A) RETURN n.x"), (Rows{{1}}));
    EXPECT_EQ(IntRows(faker, "MATCH (n:B) RETURN count(n)"), (Rows{{0}}));
  }
}

// FREE MEMORY, CREATE SNAPSHOT, the data directory lock statements, SHOW SNAPSHOTS / NEXT SNAPSHOT and the global
// isolation level act on main: a session on a branch is told so, a session on main is not.
TEST_F(VersioningGatedTest, DatabaseWideStatementsFromABranchSessionSayTheyRanOnMain) {
  faker.Interpret("CREATE BRANCH b");
  const auto notifications = [&](const std::string &query) {
    auto const stream = faker.Interpret(query);
    std::vector<std::pair<std::string, std::string>> result;
    if (stream.GetSummary().contains("notifications")) {
      for (auto const &notification : stream.GetSummary().at("notifications").ValueList()) {
        auto const &map = notification.ValueMap();
        result.emplace_back(map.at("code").ValueString(), map.at("title").ValueString());
      }
    }
    return result;
  };
  const std::vector<std::string> on_main{
      "FREE MEMORY",
      "CREATE SNAPSHOT",
      "LOCK DATA DIRECTORY",
      "DATA DIRECTORY LOCK STATUS",
      "UNLOCK DATA DIRECTORY",
      "SHOW SNAPSHOTS",
      "SHOW NEXT SNAPSHOT",
      "SET GLOBAL TRANSACTION ISOLATION LEVEL READ COMMITTED",
  };

  for (const auto &query : on_main) EXPECT_TRUE(notifications(query).empty()) << query << " on main";
  faker.Interpret("USE BRANCH b");
  for (const auto &query : on_main) {
    EXPECT_EQ(notifications(query),
              (std::vector<std::pair<std::string, std::string>>{
                  {"RanOnMainFromBranch", "This statement ran on main, not on branch 'b'."}}))
        << query;
  }
  for (const auto *query : {"SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
                            "SET NEXT TRANSACTION ISOLATION LEVEL READ COMMITTED"}) {
    EXPECT_TRUE(notifications(query).empty()) << query;
  }
}

// The dead-branch error names USE DATABASE as the way out: it leaves a gone branch (on a REPLICA USE BRANCH is
// refused) and keeps a live one.
TEST_F(VersioningGatedTest, UseDatabaseLeavesADroppedBranchAndKeepsALiveOne) {
  db->Rename("tenant");
  faker.Interpret("CREATE BRANCH b");
  faker.Interpret("USE BRANCH b");
  EXPECT_EQ(Status(faker, "USE DATABASE tenant"), "Already using tenant");
  EXPECT_EQ(faker.interpreter.current_db_.CurrentVersion(), "b");

  DropUnderSessions(db->version_store(), "b");
  ASSERT_TRUE(repl_state.Lock()->SetReplicationRoleReplica(
      memgraph::replication::ReplicationServerConfig{.repl_server =
                                                         memgraph::io::network::Endpoint("127.0.0.1", 30246)},
      /*maybe_main_uuid=*/std::nullopt));
  EXPECT_THAT(ThrownMessage([&] { faker.Interpret("USE BRANCH main"); }), ::testing::HasSubstr("REPLICA"));
  EXPECT_EQ(Status(faker, "USE DATABASE tenant"), "Using tenant");
  EXPECT_FALSE(faker.interpreter.current_db_.CurrentVersion().has_value());
}

// An idle session on a branch holds none of main's locks: main's DDL is not blocked, and the branch keeps its fork
// point.
TEST_F(VersioningGatedTest, IdleBranchSessionDoesNotBlockMainDdl) {
  faker.Interpret("CREATE (:K {id: 1, v: 10}), (:K {id: 2, v: 20})");
  faker.Interpret("CREATE BRANCH b");
  InterpreterFaker other{&interpreter_context, db};
  other.Interpret("USE BRANCH b");
  ASSERT_EQ(IntRows(other, "MATCH (n:K) RETURN n.v ORDER BY n.id"), (Rows{{10}, {20}}));

  // A regression blocks the DDL for good; fail loudly instead of hanging the run.
  auto ddl = std::async(std::launch::async, [&] { faker.Interpret("CREATE INDEX ON :K(id)"); });
  if (ddl.wait_for(std::chrono::seconds{30}) != std::future_status::ready) {
    ADD_FAILURE() << "main's DDL blocked behind an idle branch session";
    std::abort();
  }
  ddl.get();
  faker.Interpret("MATCH (n:K {id: 1}) SET n.v = 11");
  EXPECT_EQ(IntRows(faker, "MATCH (n:K {id: 1}) RETURN n.v"), (Rows{{11}}));
  EXPECT_EQ(IntRows(other, "MATCH (n:K) RETURN n.v ORDER BY n.id"), (Rows{{10}, {20}}));
}

// Each USE BRANCH starts the next transaction on that branch's committed state, including another session's commits;
// a USE refused inside an open transaction keeps the session on its branch and snapshot.
TEST_F(VersioningGatedTest, SwitchingBranchesBetweenTransactionsSeesEachBranchsOwnSnapshot) {
  faker.Interpret("CREATE (:K {v: 1})");
  faker.Interpret("CREATE BRANCH x");
  faker.Interpret("CREATE BRANCH y");
  InterpreterFaker writer{&interpreter_context, db};
  interpreter_context.auth_checker = &faker.auth_checker;
  writer.Interpret("USE BRANCH x");
  constexpr auto kRead = "MATCH (n:K) RETURN n.v ORDER BY n.v";

  faker.Interpret("USE BRANCH x");
  faker.Interpret("BEGIN");
  EXPECT_EQ(IntRows(faker, kRead), (Rows{{1}}));
  writer.Interpret("MATCH (n:K) SET n.v = 10");
  writer.Interpret("CREATE (:K {v: 11})");
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("USE BRANCH y"); }),
            ThrownMessage([&] { faker.Interpret("USE BRANCH main"); }));
  EXPECT_EQ(IntRows(faker, kRead), (Rows{{1}})) << "a refused USE must not move the open snapshot";
  EXPECT_EQ(faker.interpreter.current_db_.CurrentVersion(), "x");
  faker.Interpret("ROLLBACK");  // the refusal leaves only a rollback possible
  EXPECT_EQ(IntRows(faker, kRead), (Rows{{10}, {11}}));

  faker.Interpret("USE BRANCH y");
  EXPECT_EQ(IntRows(faker, kRead), (Rows{{1}})) << "x's commits are not y's";
  faker.Interpret("CREATE (:K {v: 20})");
  faker.Interpret("USE BRANCH main");
  EXPECT_EQ(IntRows(faker, kRead), (Rows{{1}}));
  faker.Interpret("MATCH (n:K) SET n.v = 30");
  faker.Interpret("USE BRANCH x");
  EXPECT_EQ(IntRows(faker, kRead), (Rows{{10}, {11}}));
  writer.Interpret("MATCH (n:K {v: 11}) SET n.v = 12");
  EXPECT_EQ(IntRows(faker, kRead), (Rows{{10}, {12}})) << "the next transaction sees the other session's commit";
}

// Bolt db="<database>@<branch>": RuntimeConfig::Configure pins the session to the database (in_explicit_db) and calls
// SelectPinnedBranch with the branch part; these drive that pair without a Bolt session.
TEST_F(VersioningGatedTest, PinnedBranchRunsOnTheBranchAndAPlainPinIsMain) {
  faker.Interpret("CREATE BRANCH b");
  InterpreterFaker other{&interpreter_context, db};
  auto &current_db = faker.interpreter.current_db_;
  faker.interpreter.SetCurrentDB(*db_gk.access(), /*in_explicit_db=*/true);

  faker.interpreter.SelectPinnedBranch("b");
  EXPECT_EQ(current_db.CurrentVersion(), "b");
  faker.Interpret("CREATE (:OnB)");
  EXPECT_EQ(IntRows(faker, "MATCH (n:OnB) RETURN count(n)"), (Rows{{1}}));
  EXPECT_EQ(IntRows(other, "MATCH (n:OnB) RETURN count(n)"), (Rows{{0}})) << "the write is the branch's";

  faker.interpreter.SelectPinnedBranch(std::nullopt);
  EXPECT_FALSE(current_db.CurrentVersion().has_value());
  EXPECT_EQ(IntRows(faker, "MATCH (n:OnB) RETURN count(n)"), (Rows{{0}}));

  faker.interpreter.SelectPinnedBranch("b");
  faker.interpreter.SelectPinnedBranch("main");
  EXPECT_FALSE(current_db.CurrentVersion().has_value()) << "'x@main' is main";
}

TEST_F(VersioningGatedTest, PinnedBranchThatCannotBeEnteredLeavesTheSessionWhereItWas) {
  faker.Interpret("CREATE BRANCH b");
  faker.Interpret("CREATE BRANCH bad");
  auto *store = db->version_store();
  store->MarkUnavailable(store->Get("bad")->info.id, "the branch directory is not a directory");
  faker.interpreter.SetCurrentDB(*db_gk.access(), true);
  auto &current_db = faker.interpreter.current_db_;

  for (const auto *where : {"main", "b"}) {
    faker.interpreter.SelectPinnedBranch(std::string{where});
    EXPECT_EQ(ThrownMessage([&] { faker.interpreter.SelectPinnedBranch("nope"); }), "Branch 'nope' does not exist.");
    EXPECT_THAT(ThrownMessage([&] { faker.interpreter.SelectPinnedBranch("bad"); }),
                ::testing::HasSubstr("Branch 'bad' is unavailable: the branch directory is not a directory."));
    EXPECT_EQ(current_db.CurrentVersion() == "b", where == std::string_view{"b"}) << where;
  }
}

TEST_F(VersioningGatedTest, PinnedBranchPassesTheGateOfUseBranch) {
  faker.Interpret("CREATE BRANCH b");
  faker.interpreter.SetCurrentDB(*db_gk.access(), true);

  SetVersioningFlag(false);
  EXPECT_EQ(ThrownMessage([&] { faker.interpreter.SelectPinnedBranch("b"); }), GateMessage(GateError::kDisabled));
  EXPECT_NO_THROW(faker.interpreter.SelectPinnedBranch(std::nullopt)) << "no '@' part, no gate";
  SetVersioningFlag(true);

  ASSERT_TRUE(repl_state.Lock()->SetReplicationRoleReplica(
      memgraph::replication::ReplicationServerConfig{.repl_server =
                                                         memgraph::io::network::Endpoint("127.0.0.1", 30246)},
      /*maybe_main_uuid=*/std::nullopt));
  EXPECT_EQ(ThrownMessage([&] { faker.interpreter.SelectPinnedBranch("b"); }),
            "Graph Versioning branches are not supported with replication in v1: branch operations are refused on a "
            "REPLICA. Run them on the MAIN instance.");
}

// A db-pinned session cannot USE BRANCH, so Prepare checks BRANCH_USE for its attach on every query; main asks nothing.
TEST_F(VersioningGatedTest, PinnedBranchChecksBranchUseOnEveryQuery) {
  faker.Interpret("CREATE BRANCH b");
  auto user = std::make_shared<ScopedDatabaseUser>(std::set<std::string, std::less<>>{"memgraph"});
  faker.interpreter.SetUser(user);
  faker.interpreter.SetCurrentDB(*db_gk.access(), true);

  faker.interpreter.SelectPinnedBranch("b");
  user->asked_->clear();
  faker.Interpret("RETURN 1");
  EXPECT_THAT(
      *user->asked_,
      ::testing::Contains(::testing::Pair("memgraph", std::vector{memgraph::query::AuthQuery::Privilege::BRANCH_USE})));

  faker.interpreter.SelectPinnedBranch("main");
  user->asked_->clear();
  faker.Interpret("RETURN 1");
  EXPECT_THAT(*user->asked_,
              ::testing::Not(::testing::Contains(
                  ::testing::Pair("memgraph", std::vector{memgraph::query::AuthQuery::Privilege::BRANCH_USE}))));
}

TEST_F(VersioningGatedTest, PinnedSessionAllowsUsingBranch) {
  faker.Interpret("CREATE BRANCH b");
  faker.Interpret("USING BRANCH b CREATE (:OnB)");
  faker.interpreter.SetCurrentDB(*db_gk.access(), true);
  faker.interpreter.SelectPinnedBranch("b");

  EXPECT_EQ(IntRows(faker, "USING BRANCH main MATCH (n:OnB) RETURN count(n)"), (Rows{{0}}));
  EXPECT_EQ(faker.interpreter.current_db_.CurrentVersion(), "b") << "USING BRANCH changes no session state";
}

// The pin is by name: selecting it again (a Configure with changed metadata) must not follow the name to a re-created
// branch.
TEST_F(VersioningGatedTest, PinnedBranchDroppedFailsEveryTransactionUntilTheDbChanges) {
  faker.Interpret("CREATE (:K {v: 10})");
  faker.Interpret("CREATE BRANCH b");
  faker.interpreter.SetCurrentDB(*db_gk.access(), true);
  faker.interpreter.SelectPinnedBranch("b");
  faker.Interpret("CREATE (:K {v: 20})");
  ASSERT_EQ(*db->version_store()->DropBranch("b"), memgraph::versioning::DropResult::kDropped);

  for (const auto *query : {"MATCH (n:K) RETURN n.v", "CREATE (:K {v: 30})", "BEGIN"}) {
    EXPECT_EQ(ThrownMessage([&] { faker.Interpret(query); }), "Branch 'b' no longer exists.") << query;
  }
  faker.Interpret("ROLLBACK");
  EXPECT_EQ(faker.interpreter.current_db_.CurrentVersion(), "b");

  InterpreterFaker other{&interpreter_context, db};
  other.Interpret("CREATE BRANCH b");
  EXPECT_NO_THROW(faker.interpreter.SelectPinnedBranch("b"));
  EXPECT_THAT(ThrownMessage([&] { faker.Interpret("MATCH (n:K) RETURN n.v"); }),
              ::testing::HasSubstr("this connection stays on the dropped one"));

  faker.interpreter.SelectPinnedBranch(std::nullopt);
  EXPECT_EQ(IntRows(faker, "MATCH (n:K) RETURN n.v"), (Rows{{10}}));
}

// A db-pinned session that drops its own branch stays on it, so a later query cannot write to main by accident.
TEST_F(VersioningGatedTest, PinnedSessionDroppingItsOwnBranchStaysOnTheDeadOne) {
  faker.Interpret("CREATE (:K {v: 10})");
  faker.Interpret("CREATE BRANCH b");
  faker.interpreter.SetCurrentDB(*db_gk.access(), true);
  faker.interpreter.SelectPinnedBranch("b");
  faker.Interpret("DROP BRANCH b");

  EXPECT_EQ(faker.interpreter.current_db_.CurrentVersion(), "b");
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("CREATE (:K {v: 20})"); }), "Branch 'b' no longer exists.");

  faker.interpreter.SelectPinnedBranch(std::nullopt);
  EXPECT_EQ(IntRows(faker, "MATCH (n:K) RETURN count(n)"), (Rows{{1}}));
}
