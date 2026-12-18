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

// A session's branch state: its hold on the branch across database switches, detach/reattach, parking, nested sessions,
// a branch dropped under the session, and the per-session plan cache. A hold is observed through the branch's
// directory: a dropped branch loses it with its last holder.

#include <array>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "auth/models.hpp"
#include "glue/auth_checker.hpp"
#include "query/exceptions.hpp"
#include "query/interpreter.hpp"
#include "storage/v2/config.hpp"
#include "storage/v2/isolation_level.hpp"
#include "utils/gatekeeper.hpp"
#include "versioning_fixture.hpp"

using memgraph::tests::versioning_fixture::ExplainText;
using memgraph::tests::versioning_fixture::IntRows;
using memgraph::tests::versioning_fixture::PlanHasOperator;
using memgraph::tests::versioning_fixture::Rows;
using memgraph::tests::versioning_fixture::SortedNames;
using memgraph::tests::versioning_fixture::ThrownMessage;

// Every way out of a branch releases it and a parked one: the session switches database, resets its database, or ends.
TEST_F(VersioningGatedTest, EveryExitFromABranchReleasesItAndTheParkedOne) {
  auto &current_db = faker.interpreter.current_db_;
  auto same_db_acc_opt = db_gk.access();
  ASSERT_TRUE(same_db_acc_opt);
  memgraph::storage::Config other_config{};
  other_config.durability.storage_directory = data_directory / "other_db";
  memgraph::utils::Gatekeeper<memgraph::dbms::Database> other_gk{other_config};
  auto other_db_acc_opt = other_gk.access();
  ASSERT_TRUE(other_db_acc_opt);

  // The session sits on "other" with "b" parked; both are dropped, so only the session keeps them.
  auto const hold_two = [&](memgraph::query::CurrentDB &session_db) {
    EXPECT_TRUE(db->version_store()->CreateBranch("b"));
    EXPECT_TRUE(db->version_store()->CreateBranch("other"));
    Attach(session_db, "b");
    session_db.ParkSessionBranch();
    Attach(session_db, "other");
    return std::array{DropHeld("b"), DropHeld("other")};
  };
  auto const expect_released = [](std::array<std::filesystem::path, 2> const &directories) {
    for (auto const &directory : directories) EXPECT_FALSE(std::filesystem::exists(directory));
  };

  auto directories = hold_two(current_db);
  current_db.SetCurrentDB(*other_db_acc_opt, false);
  expect_released(directories);
  EXPECT_FALSE(current_db.CurrentVersion().has_value());
  EXPECT_EQ(current_db.branch(), nullptr);

  current_db.SetCurrentDB(*same_db_acc_opt, false);
  directories = hold_two(current_db);
  current_db.ResetDB();
  expect_released(directories);
  EXPECT_FALSE(current_db.CurrentVersion().has_value());
  EXPECT_EQ(current_db.branch(), nullptr);

  {
    memgraph::query::Interpreter ending{&interpreter_context, db};
    directories = hold_two(ending.current_db_);
  }
  expect_released(directories);

  // other_gk's destructor blocks until every accessor into it is released, and ResetDB left current_db without a
  // database; restore the fixture's database so teardown finds it as before.
  current_db.SetCurrentDB(*same_db_acc_opt, false);
}

// A session on a branch must release it while its DatabaseAccess still pins the store: once the database is marked for
// deletion, dropping the pin lets the deferred teardown destroy the VersionStore under a later release.
TEST_F(VersioningGatedTest, ReleaseDbIfMarkedLeavesTheBranch) {
  Fork("feature");
  auto &current_db = faker.interpreter.current_db_;
  auto const directory = DropHeld("feature");

  EXPECT_FALSE(current_db.ReleaseDbIfMarked()) << "an unmarked database must be kept";
  EXPECT_TRUE(std::filesystem::exists(directory));

  db.prepare_for_deletion();
  ASSERT_TRUE(current_db.ReleaseDbIfMarked());

  EXPECT_FALSE(std::filesystem::exists(directory)) << "the branch must be released with the database";
  EXPECT_EQ(current_db.branch(), nullptr);
  EXPECT_FALSE(current_db.CurrentVersion().has_value());
}

TEST_F(VersioningGatedTest, ReApplyingSameDatabaseAccessPreservesTheBranch) {
  Fork("feature");
  auto &current_db = faker.interpreter.current_db_;

  auto same_db_acc_opt = db_gk.access();
  ASSERT_TRUE(same_db_acc_opt);
  current_db.SetCurrentDB(*same_db_acc_opt, /*in_explicit_db=*/false);
  EXPECT_EQ(current_db.CurrentVersion(), "feature");
  EXPECT_NE(current_db.branch(), nullptr);
}

// Branch writes live in the branch's shared core, so they survive the session detaching and attaching again, and
// never reach main. Both commit paths run: the plain commit and the periodic commit's batches.
TEST_F(VersioningGatedTest, BranchStateSurvivesDetachReattach) {
  faker.Interpret("CREATE (:Person:Employee {id: 1})");
  faker.Interpret("CREATE (:User {id: 1})-[:E]->(:User {id: 2, age: 40, keep: 7})");
  faker.Interpret("CREATE (:RP {id: 1, p: 7, q: 8})");
  faker.Interpret("CREATE (:S)-[:E {w: 1}]->(:A)");
  Fork();
  auto &current_db = faker.interpreter.current_db_;

  faker.Interpret("CREATE (:M1 {v:1})");
  faker.Interpret("USING PERIODIC COMMIT 1 UNWIND [1, 2] AS i CREATE (:M2 {v: i})");
  faker.Interpret("BEGIN");
  faker.Interpret("MATCH (n:M1) SET n.v = 2");
  faker.Interpret("MATCH (n:Person {id: 1}) REMOVE n:Employee");
  faker.Interpret("MATCH (v:User {id: 2}) SET v.age = 99");
  faker.Interpret("MATCH (:S)-[e:E]->(:A) SET e.w = 99");
  faker.Interpret("MATCH (n:RP) REMOVE n.p");
  faker.Interpret("MATCH (n:RP) SET n.q = null");
  faker.Interpret("COMMIT");

  auto const check_branch = [&] {
    EXPECT_EQ(IntRows(faker, "MATCH (n:M1) RETURN n.v"), (Rows{{2}})) << "the create and the later SET must be visible";
    EXPECT_EQ(IntRows(faker, "MATCH (n:M2) RETURN n.v ORDER BY n.v"), (Rows{{1}, {2}}));
    auto labels = faker.Interpret("MATCH (n:Person {id: 1}) RETURN labels(n)");
    ASSERT_EQ(labels.GetResults().size(), 1U);
    EXPECT_EQ(SortedNames(labels.GetResults()[0][0]), (std::vector<std::string>{"Person"}));
    EXPECT_EQ(IntRows(faker, "MATCH (:User {id: 1})-[:E]->(v) RETURN v.age, v.keep"), (Rows{{99, 7}}));
    auto removed = faker.Interpret("MATCH (n:RP) RETURN keys(n), n.id");
    ASSERT_EQ(removed.GetResults().size(), 1U);
    EXPECT_EQ(SortedNames(removed.GetResults()[0][0]), (std::vector<std::string>{"id"}));
    EXPECT_EQ(removed.GetResults()[0][1].ValueInt(), 1);
    EXPECT_EQ(IntRows(faker, "MATCH (:S)-[e:E]->(:A) RETURN e.w"), (Rows{{99}}));
  };

  check_branch();

  current_db.LeaveBranch();
  Attach(current_db, "b");
  ASSERT_EQ(current_db.CurrentVersion(), "b");
  check_branch();

  current_db.LeaveBranch();
  EXPECT_EQ(IntRows(faker, "MATCH (n:M1) RETURN count(n)"), (Rows{{0}}));
  EXPECT_EQ(IntRows(faker, "MATCH (n:M2) RETURN count(n)"), (Rows{{0}}));
  EXPECT_EQ(IntRows(faker, "MATCH (n:Person:Employee) RETURN count(n)"), (Rows{{1}}));
  EXPECT_EQ(IntRows(faker, "MATCH (v:User {id: 2}) RETURN v.age"), (Rows{{40}}));
  EXPECT_EQ(IntRows(faker, "MATCH (n:RP) RETURN n.p, n.q"), (Rows{{7, 8}}));
  EXPECT_EQ(IntRows(faker, "MATCH (:S)-[e:E]->(:A) RETURN e.w"), (Rows{{1}}));
}

// A parked branch keeps its hold and comes back when the transaction ends, releasing what was attached meanwhile; a
// discarded one is released instead.
TEST_F(VersioningGatedTest, ParkedBranchIsRestoredAfterTheTransactionOrDiscarded) {
  ASSERT_TRUE(db->version_store()->CreateBranch("other"));
  ASSERT_TRUE(db->version_store()->CreateBranch("third"));
  Fork("b");
  auto &current_db = faker.interpreter.current_db_;
  auto const other_directory = db->version_store()->Checkout("other").value()->directory();

  current_db.ParkSessionBranch();
  EXPECT_FALSE(current_db.CurrentVersion().has_value());
  Attach(current_db, "other");
  EXPECT_EQ(IntRows(faker, "MATCH (n) RETURN count(n)"), (Rows{{0}}));
  EXPECT_EQ(current_db.CurrentVersion(), "b") << "the transaction's end restores the parked branch";
  ASSERT_TRUE(db->version_store()->DropBranch("other"));
  EXPECT_FALSE(std::filesystem::exists(other_directory)) << "the restore released the branch attached meanwhile";

  current_db.ParkSessionBranch();
  auto const parked_directory = DropHeld("b");  // The parked branch is still held.
  Attach(current_db, "third");
  current_db.DiscardParkedBranch();
  EXPECT_FALSE(std::filesystem::exists(parked_directory));
  EXPECT_EQ(IntRows(faker, "MATCH (n) RETURN count(n)"), (Rows{{0}}));
  EXPECT_EQ(current_db.CurrentVersion(), "third");
}

// A nested session (mgp_execute_query) joins the caller's branch with a hold of its own, released when it ends. A
// branch dropped under the caller, even one re-created under the same name, is refused with nothing held.
TEST_F(VersioningGatedTest, NestedSessionAttachesToTheCallersBranch) {
  Fork();
  auto &current_db = faker.interpreter.current_db_;
  auto outer_txn = current_db.branch()->core()->Access(current_db.branch(), memgraph::storage::READ);
  auto &outer = *outer_txn;

  std::optional<memgraph::query::Interpreter> nested{std::in_place, &interpreter_context, db};
  nested->current_db_.AttachBranchOf(outer);
  EXPECT_EQ(nested->current_db_.CurrentVersion(), "b");
  ASSERT_NE(nested->current_db_.branch(), nullptr);
  EXPECT_EQ(nested->current_db_.branch()->core(), &outer.core());

  auto const directory = DropHeld("b");
  ASSERT_TRUE(db->version_store()->CreateBranch("b"));
  {
    memgraph::query::Interpreter late{&interpreter_context, db};
    EXPECT_THROW(late.current_db_.AttachBranchOf(outer), memgraph::query::QueryRuntimeException);
    EXPECT_EQ(late.current_db_.branch(), nullptr);
    EXPECT_FALSE(late.current_db_.CurrentVersion().has_value());
  }

  current_db.LeaveBranch();
  outer_txn.reset();
  EXPECT_TRUE(std::filesystem::exists(directory)) << "the nested session still holds the dropped branch";
  nested.reset();
  EXPECT_FALSE(std::filesystem::exists(directory)) << "a destroyed session must release its hold";
}

// A branch dropped under the session never falls back to main: every query, with or without a transaction, fails until
// the session leaves it; the dead hold is released on the first refusal.
TEST_F(VersioningGatedTest, ABranchDroppedUnderTheSessionFailsEveryQueryUntilItLeaves) {
  Fork();
  auto &current_db = faker.interpreter.current_db_;
  ASSERT_EQ(db->version_store()->DropBranch("b").value(), memgraph::versioning::DropResult::kDropped);

  EXPECT_THROW(current_db.SetupDatabaseTransaction(std::nullopt, false, memgraph::storage::StorageAccessType::READ),
               memgraph::query::QueryRuntimeException)
      << "a transaction opened without Prepare must be refused too";
  EXPECT_EQ(current_db.branch(), nullptr);
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("SHOW VERSION"); }),
            "Branch 'b' no longer exists. Run USE BRANCH or USE DATABASE to continue.");
  EXPECT_EQ(current_db.branch(), nullptr);
  EXPECT_EQ(current_db.CurrentVersion(), "b");
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("MATCH (n) RETURN count(n)"); }),
            "Branch 'b' no longer exists. Run USE BRANCH or USE DATABASE to continue.");

  auto same_db_acc_opt = db_gk.access();
  ASSERT_TRUE(same_db_acc_opt);
  current_db.SetCurrentDB(*same_db_acc_opt, /*in_explicit_db=*/true);
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("RETURN 1"); }), "Branch 'b' no longer exists.")
      << "a db-pinned session gets no USE hint";

  current_db.LeaveBranch();
  EXPECT_EQ(IntRows(faker, "MATCH (n) RETURN count(n)"), (Rows{{0}}));
}

// USE BRANCH is refused on a REPLICA, so the hint for a session whose branch the demotion dropped names USE DATABASE
// only.
TEST_F(VersioningGatedTest, ABranchDroppedByDemotionTellsTheSessionToUseDatabaseOnly) {
  Fork();
  ASSERT_EQ(db->version_store()->DropBranch("b").value(), memgraph::versioning::DropResult::kDropped);
  ASSERT_TRUE(repl_state.Lock()->SetReplicationRoleReplica(
      memgraph::replication::ReplicationServerConfig{.repl_server =
                                                         memgraph::io::network::Endpoint("127.0.0.1", 30247)},
      /*maybe_main_uuid=*/std::nullopt));

  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("RETURN 1"); }),
            "Branch 'b' no longer exists: Graph Versioning branches are not supported with replication in v1, and "
            "this instance is a REPLICA. Run USE DATABASE to continue.");
  faker.interpreter.current_db_.LeaveBranch();
  EXPECT_EQ(IntRows(faker, "RETURN 1"), (Rows{{1}}));
}

// A session stays on the branch it attached to: after a drop and a re-create under the same name it keeps failing, and
// the message says why instead of claiming the branch is gone.
TEST_F(VersioningGatedTest, ABranchRecreatedUnderTheSameNameIsNotFollowedAndTheMessageSaysSo) {
  Fork();
  auto &current_db = faker.interpreter.current_db_;
  ASSERT_EQ(db->version_store()->DropBranch("b").value(), memgraph::versioning::DropResult::kDropped);
  ASSERT_TRUE(db->version_store()->CreateBranch("b").has_value());

  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("RETURN 1"); }),
            "Branch 'b' was dropped (a branch with the same name was created since). Run USE BRANCH b to use the new "
            "one, or USE DATABASE to continue.");

  auto same_db_acc_opt = db_gk.access();
  ASSERT_TRUE(same_db_acc_opt);
  current_db.SetCurrentDB(*same_db_acc_opt, /*in_explicit_db=*/true);
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("RETURN 1"); }),
            "Branch 'b' was dropped (a branch with the same name was created since); this connection stays on the "
            "dropped one. Reconnect, or change the client's database, to use the new 'b'.");

  ASSERT_EQ(db->version_store()->DropBranch("b").value(), memgraph::versioning::DropResult::kDropped);
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("RETURN 1"); }), "Branch 'b' no longer exists.")
      << "no branch of that name exists any more: the plain message";

  InterpreterFaker other{&interpreter_context, db};
  interpreter_context.auth_checker = &faker.auth_checker;
  other.Interpret("CREATE BRANCH b");
  current_db.SetCurrentDB(*same_db_acc_opt, /*in_explicit_db=*/false);
  faker.Interpret("USE BRANCH b");
  EXPECT_EQ(current_db.CurrentVersion(), "b");
  EXPECT_FALSE(current_db.BranchGone()) << "USE BRANCH attaches the new branch of that name";

  current_db.LeaveBranch();
  EXPECT_EQ(IntRows(faker, "MATCH (n) RETURN count(n)"), (Rows{{0}}));
}

// Plans are cached per session: the branch never reuses main's cached plan (built against main's indexes), and main's
// cache is never filled from the branch.
TEST_F(VersioningGatedTest, BranchPlansAreCachedApartFromMains) {
  faker.Interpret("CREATE (:User {id: 1, tag: 'main'})");

  Fork();

  // The index is created on main AFTER the fork, so the branch has no such index: main's cached plan for the query
  // below is a property-index scan, which -- reused on the branch -- would scan the branch storage's empty index.
  auto &current_db = faker.interpreter.current_db_;
  current_db.LeaveBranch();
  faker.Interpret("CREATE INDEX ON :User(id)");
  ASSERT_EQ(IntRows(faker, "MATCH (n:User {id: 1}) RETURN n.id"), (Rows{{1}}));
  ASSERT_TRUE(PlanHasOperator(ExplainText(faker, "MATCH (n:User {id: 1}) RETURN n.tag"), "ScanAllByLabelProperties"));
  const auto main_cached = db->plan_cache()->ReadLock()->size();

  Attach(current_db, "b");
  ASSERT_EQ(current_db.branch_plan_cache()->ReadLock()->size(), 0U) << "each attach starts with an empty cache";
  for (int run = 0; run < 2; ++run) {
    EXPECT_FALSE(PlanHasOperator(ExplainText(faker, "MATCH (n:User {id: 1}) RETURN n.tag"), "ScanAllByLabelProperties"))
        << "run " << run << ": the branch must plan against its own (index-less) view, not reuse main's cached plan";
  }
  EXPECT_EQ(current_db.branch_plan_cache()->ReadLock()->size(), 1U) << "the branch plan is cached per session";
  EXPECT_EQ(db->plan_cache()->ReadLock()->size(), main_cached) << "branch plans must not land in main's cache";
}

// A per-transaction isolation override reaches the branch transaction.
TEST_F(VersioningGatedTest, BranchTransactionHonoursAnIsolationLevelOverride) {
  Fork();
  auto &current_db = faker.interpreter.current_db_;
  using memgraph::storage::IsolationLevel;
  current_db.SetupDatabaseTransaction(
      IsolationLevel::READ_UNCOMMITTED, false, memgraph::storage::StorageAccessType::READ);
  EXPECT_EQ(current_db.db_transactional_accessor_->GetTransaction()->isolation_level, IsolationLevel::READ_UNCOMMITTED);
  current_db.CleanupDBTransaction(false);
}

// Branch writes are not collected for AFTER-commit triggers: their gids would be adapted onto main's gid space.
TEST_F(VersioningGatedTest, NoTriggerContextIsCollectedOnABranch) {
  faker.Interpret("CREATE TRIGGER t ON CREATE AFTER COMMIT EXECUTE CREATE (:Fired)");
  auto &current_db = faker.interpreter.current_db_;
  auto const collects = [&] {
    current_db.SetupDatabaseTransaction(
        std::nullopt, /*could_commit=*/true, memgraph::storage::StorageAccessType::WRITE);
    auto const collecting = current_db.trigger_context_collector_.has_value();
    current_db.CleanupDBTransaction(false);
    return collecting;
  };

  EXPECT_TRUE(collects()) << "main collects for its triggers";
  Fork();
  EXPECT_FALSE(collects());
}

// Opening a branch transaction waits for main's storage guard at most the storage access timeout: behind a queued
// UNIQUE request (SET STORAGE MODE, SET GLOBAL ISOLATION LEVEL) it throws like main's accessors instead of waiting
// forever.
TEST_F(VersioningGatedTest, BranchTransactionSetupTimesOutBehindAQueuedUniqueRequest) {
  Fork();
  auto &current_db = faker.interpreter.current_db_;
  auto holder = db->storage()->Access(memgraph::storage::StorageAccessType::READ);  // Main's guard, held shared.

  std::atomic<bool> unique_requested{false};
  std::thread unique([&] {
    unique_requested = true;
    auto accessor = db->storage()->UniqueAccess();
  });
  while (!unique_requested) std::this_thread::yield();
  std::this_thread::sleep_for(std::chrono::milliseconds(300));  // The request is queued behind `holder`.

  EXPECT_THROW(current_db.SetupDatabaseTransaction(std::nullopt, false, memgraph::storage::StorageAccessType::READ),
               memgraph::storage::SharedAccessTimeout);

  holder.reset();
  unique.join();
}

// Auth keys database grants on the owning database's name, so a branch transaction must report that name, not its
// storage's own, or a user granted the database by name loses fine-grained access on its branches.
TEST_F(VersioningGatedTest, BranchDbAccessorReportsTheOwningDatabaseNameToFineGrainedAuth) {
  Fork();
  auto &current_db = faker.interpreter.current_db_;
  auto branch_txn =
      current_db.branch()->core()->Access(current_db.branch(), memgraph::storage::StorageAccessType::READ);
  memgraph::query::DbAccessor dba{branch_txn.get()};
  ASSERT_NE(dba.branch_context(), nullptr);
  EXPECT_EQ(dba.DatabaseName(), db->name());

  memgraph::auth::User user{"u"};
  user.db_access().Grant(db->name());
  user.fine_grained_access_handler().label_permissions().Grant({"Person"}, memgraph::auth::FineGrainedPermission::READ);
  memgraph::glue::FineGrainedAuthChecker checker{user, &dba};
  std::array const labels{dba.NameToLabel("Person")};
  EXPECT_TRUE(checker.Has(labels, memgraph::query::AuthQuery::FineGrainedPrivilege::READ));
}

TEST_F(VersioningGatedTest, BranchDbAccessorNameFollowsRenameDatabase) {
  Fork();
  auto &current_db = faker.interpreter.current_db_;
  auto branch_txn =
      current_db.branch()->core()->Access(current_db.branch(), memgraph::storage::StorageAccessType::READ);
  memgraph::query::DbAccessor dba{branch_txn.get()};

  db->Rename("renamed");
  EXPECT_EQ(dba.DatabaseName(), "renamed");
  EXPECT_EQ(*dba.DatabaseNameView(), "renamed");
  EXPECT_EQ(dba.id(), "renamed");
}
