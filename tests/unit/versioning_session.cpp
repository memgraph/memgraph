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

// A session's branch state, held like its database: the hold across database switches, detach/reattach, a branch
// dropped under the session, and the branch's plan cache. A hold is observed through the branch's
// directory: a dropped branch loses it with its last holder.

#include <array>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <string>
#include <thread>
#include <tuple>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "auth/models.hpp"
#include "glue/auth_checker.hpp"
#include "memory/db_arena.hpp"
#include "query/exceptions.hpp"
#include "query/interpreter.hpp"
#include "storage/v2/config.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/isolation_level.hpp"
#include "utils/gatekeeper.hpp"
#include "versioning_fixture.hpp"

using memgraph::tests::versioning_fixture::ExplainText;
using memgraph::tests::versioning_fixture::IntRows;
using memgraph::tests::versioning_fixture::PlanHasOperator;
using memgraph::tests::versioning_fixture::Rows;
using memgraph::tests::versioning_fixture::SortedNames;
using memgraph::tests::versioning_fixture::ThrownMessage;

// Every way out of a branch releases it: the session switches database, resets its database, ends, or has its
// database marked for deletion.
TEST_F(VersioningGatedTest, EveryExitFromABranchReleasesIt) {
  auto &current_db = faker.interpreter.current_db_;
  auto same_db_acc_opt = db_gk.access();
  ASSERT_TRUE(same_db_acc_opt);
  memgraph::storage::Config other_config{};
  other_config.durability.storage_directory = data_directory / "other_db";
  memgraph::utils::Gatekeeper<memgraph::dbms::Database> other_gk{other_config};
  auto other_db_acc_opt = other_gk.access();
  ASSERT_TRUE(other_db_acc_opt);

  // The session sits on "b", which is dropped, so only the session keeps it.
  auto const hold = [&](memgraph::query::CurrentDB &session_db) {
    EXPECT_TRUE(db->version_store()->CreateBranch("b"));
    Attach(session_db, "b");
    return DropHeld("b");
  };

  auto directory = hold(current_db);
  current_db.SetCurrentDB(*other_db_acc_opt, false);
  EXPECT_FALSE(std::filesystem::exists(directory));
  EXPECT_FALSE(current_db.CurrentVersion().has_value());
  EXPECT_EQ(current_db.branch(), nullptr);

  current_db.SetCurrentDB(*same_db_acc_opt, false);
  directory = hold(current_db);
  current_db.ResetDB();
  EXPECT_FALSE(std::filesystem::exists(directory));
  EXPECT_FALSE(current_db.CurrentVersion().has_value());
  EXPECT_EQ(current_db.branch(), nullptr);

  {
    memgraph::query::Interpreter ending{&interpreter_context, db};
    directory = hold(ending.current_db_);
  }
  EXPECT_FALSE(std::filesystem::exists(directory));

  // A database marked for deletion is released only after the branch: the deferred teardown would otherwise destroy
  // the VersionStore under the branch's release.
  current_db.SetCurrentDB(*same_db_acc_opt, false);
  directory = hold(current_db);
  EXPECT_FALSE(current_db.ReleaseDbIfMarked()) << "an unmarked database must be kept";
  EXPECT_TRUE(std::filesystem::exists(directory));
  db.prepare_for_deletion();
  ASSERT_TRUE(current_db.ReleaseDbIfMarked());
  EXPECT_FALSE(std::filesystem::exists(directory));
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

// Branch writes live in the branch's shared core, so they survive the session detaching and attaching again,
// and never reach main. Both commit paths run: the plain commit and the periodic commit's batches.
TEST_F(VersioningGatedTest, BranchStateSurvivesDetachReattach) {
  faker.Interpret("CREATE (:Person:Employee {id: 1})");
  faker.Interpret("CREATE (:S)-[:E {w: 1}]->(:A)");
  Fork();
  auto &current_db = faker.interpreter.current_db_;

  faker.Interpret("CREATE (:M1 {v:1})");
  faker.Interpret("USING PERIODIC COMMIT 1 UNWIND [1, 2] AS i CREATE (:M2 {v: i})");
  faker.Interpret("BEGIN");
  faker.Interpret("MATCH (n:M1) SET n.v = 2");
  faker.Interpret("MATCH (n:Person {id: 1}) REMOVE n:Employee");
  faker.Interpret("MATCH (:S)-[e:E]->(:A) SET e.w = 99");
  faker.Interpret("COMMIT");

  auto const check_branch = [&] {
    EXPECT_EQ(IntRows(faker, "MATCH (n:M1) RETURN n.v"), (Rows{{2}})) << "the create and the later SET must be visible";
    EXPECT_EQ(IntRows(faker, "MATCH (n:M2) RETURN n.v ORDER BY n.v"), (Rows{{1}, {2}}));
    auto labels = faker.Interpret("MATCH (n:Person {id: 1}) RETURN labels(n)");
    ASSERT_EQ(labels.GetResults().size(), 1U);
    EXPECT_EQ(SortedNames(labels.GetResults()[0][0]), (std::vector<std::string>{"Person"}));
    EXPECT_EQ(IntRows(faker, "MATCH (:S)-[e:E]->(:A) RETURN e.w"), (Rows{{99}}));
  };

  check_branch();

  current_db.SetBranch(nullptr);
  Attach(current_db, "b");
  ASSERT_EQ(current_db.CurrentVersion(), "b");
  check_branch();

  current_db.SetBranch(nullptr);
  EXPECT_EQ(IntRows(faker, "MATCH (n:M1) RETURN count(n)"), (Rows{{0}}));
  EXPECT_EQ(IntRows(faker, "MATCH (n:M2) RETURN count(n)"), (Rows{{0}}));
  EXPECT_EQ(IntRows(faker, "MATCH (n:Person:Employee) RETURN count(n)"), (Rows{{1}}));
  EXPECT_EQ(IntRows(faker, "MATCH (:S)-[e:E]->(:A) RETURN e.w"), (Rows{{1}}));
}

// A branch dropped under the session never falls back to main: every query, with or without a transaction, fails until
// the session leaves it. Like a dropped database, the dead hold is released at the session's next query, not before.
TEST_F(VersioningGatedTest, ABranchDroppedUnderTheSessionFailsEveryQueryUntilItLeaves) {
  Fork();
  auto &current_db = faker.interpreter.current_db_;
  auto const directory = DropHeld("b");

  EXPECT_THROW(current_db.SetupDatabaseTransaction(std::nullopt, false, memgraph::storage::StorageAccessType::READ),
               memgraph::query::QueryRuntimeException)
      << "a transaction opened without Prepare must be refused too";
  EXPECT_NE(current_db.branch(), nullptr) << "an idle session keeps its hold until its next query";
  EXPECT_TRUE(std::filesystem::exists(directory));
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("SHOW VERSION"); }),
            "Branch 'b' no longer exists. Run USE BRANCH or USE DATABASE to continue.");
  EXPECT_EQ(current_db.branch(), nullptr);
  EXPECT_FALSE(std::filesystem::exists(directory)) << "the next query released the dead hold";
  EXPECT_EQ(current_db.CurrentVersion(), "b");
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("MATCH (n) RETURN count(n)"); }),
            "Branch 'b' no longer exists. Run USE BRANCH or USE DATABASE to continue.");

  auto same_db_acc_opt = db_gk.access();
  ASSERT_TRUE(same_db_acc_opt);
  current_db.SetCurrentDB(*same_db_acc_opt, /*in_explicit_db=*/true);
  EXPECT_EQ(current_db.CurrentVersion(), "b") << "re-applying the same database keeps the dropped branch";
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("RETURN 1"); }), "Branch 'b' no longer exists.")
      << "a db-pinned session gets no USE hint";

  current_db.SetBranch(nullptr);
  EXPECT_EQ(IntRows(faker, "MATCH (n) RETURN count(n)"), (Rows{{0}}));
}

// A transaction opened with BEGIN on a dropped branch is refused too, and the session can roll back and move on.
TEST_F(VersioningGatedTest, BeginOnADroppedBranchIsRefused) {
  Fork();
  ASSERT_EQ(db->version_store()->DropBranch("b").value(), memgraph::versioning::DropResult::kDropped);

  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("BEGIN"); }),
            "Branch 'b' no longer exists. Run USE BRANCH or USE DATABASE to continue.");
  EXPECT_EQ(faker.interpreter.current_db_.db_transactional_accessor_, nullptr);
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("ROLLBACK"); }), "<no exception>");

  faker.interpreter.current_db_.SetBranch(nullptr);
  EXPECT_EQ(IntRows(faker, "RETURN 1"), (Rows{{1}}));
}

// A branch dropped under an open explicit transaction keeps its hold until the transaction ends.
TEST_F(VersioningGatedTest, ABranchDroppedUnderAnOpenTransactionIsHeldUntilItEnds) {
  Fork();
  auto &current_db = faker.interpreter.current_db_;
  faker.Interpret("BEGIN");
  auto const directory = DropHeld("b");

  EXPECT_THROW(faker.Interpret("RETURN 1"), memgraph::query::QueryRuntimeException);
  EXPECT_NE(current_db.branch(), nullptr) << "the open transaction still uses the branch";
  EXPECT_TRUE(std::filesystem::exists(directory));

  faker.Interpret("ROLLBACK");
  EXPECT_THROW(faker.Interpret("RETURN 1"), memgraph::query::QueryRuntimeException);
  EXPECT_EQ(current_db.branch(), nullptr);
  EXPECT_FALSE(std::filesystem::exists(directory));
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
  faker.interpreter.current_db_.SetBranch(nullptr);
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

  current_db.SetBranch(nullptr);
  EXPECT_EQ(IntRows(faker, "MATCH (n) RETURN count(n)"), (Rows{{0}}));
}

// Plans are cached per branch, shared by its sessions like a database's: the branch never reuses main's cached plan
// (built against main's indexes), and main's cache is never filled from the branch.
TEST_F(VersioningGatedTest, BranchPlansAreCachedApartFromMainsAndSharedBySessions) {
  faker.Interpret("CREATE (:User {id: 1, tag: 'main'})");

  Fork();

  // The index is created on main AFTER the fork, so the branch has no such index: main's cached plan for the query
  // below is a property-index scan, which -- reused on the branch -- would scan the branch storage's empty index.
  auto &current_db = faker.interpreter.current_db_;
  current_db.SetBranch(nullptr);
  faker.Interpret("CREATE INDEX ON :User(id)");
  ASSERT_EQ(IntRows(faker, "MATCH (n:User {id: 1}) RETURN n.id"), (Rows{{1}}));
  ASSERT_TRUE(PlanHasOperator(ExplainText(faker, "MATCH (n:User {id: 1}) RETURN n.tag"), "ScanAllByLabelProperties"));
  const auto main_cached = db->plan_cache()->ReadLock()->size();

  Attach(current_db, "b");
  auto *const branch_cache = current_db.branch()->plan_cache();
  ASSERT_EQ(branch_cache->ReadLock()->size(), 0U) << "a new branch starts with an empty cache";
  for (int run = 0; run < 2; ++run) {
    EXPECT_FALSE(PlanHasOperator(ExplainText(faker, "MATCH (n:User {id: 1}) RETURN n.tag"), "ScanAllByLabelProperties"))
        << "run " << run << ": the branch must plan against its own (index-less) view, not reuse main's cached plan";
  }
  EXPECT_EQ(branch_cache->ReadLock()->size(), 1U) << "the branch plan is cached once";
  EXPECT_EQ(db->plan_cache()->ReadLock()->size(), main_cached) << "branch plans must not land in main's cache";

  InterpreterFaker other_session{&interpreter_context, db};
  Attach(other_session.interpreter.current_db_, "b");
  EXPECT_FALSE(
      PlanHasOperator(ExplainText(other_session, "MATCH (n:User {id: 1}) RETURN n.tag"), "ScanAllByLabelProperties"));
  EXPECT_EQ(branch_cache->ReadLock()->size(), 1U) << "a second session on the branch reuses the cached plan";
  ExplainText(other_session, "MATCH (n:User) RETURN n.tag");
  EXPECT_EQ(branch_cache->ReadLock()->size(), 2U) << "and its new plans are cached for the first session too";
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
// storage's own, or a user granted the database by name loses fine-grained access on its branches. The name follows
// RENAME DATABASE.
TEST_F(VersioningGatedTest, BranchDbAccessorReportsTheOwningDatabaseNameToFineGrainedAuth) {
  Fork();
  auto &current_db = faker.interpreter.current_db_;
  auto branch_txn = current_db.branch()->Access(memgraph::storage::StorageAccessType::READ);
  memgraph::query::DbAccessor dba{branch_txn.get()};
  ASSERT_NE(dba.branch_context(), nullptr);
  EXPECT_EQ(dba.DatabaseName(), db->name());

  memgraph::auth::User user{"u"};
  user.db_access().Grant(db->name());
  user.fine_grained_access_handler().label_permissions().Grant({"Person"}, memgraph::auth::FineGrainedPermission::READ);
  memgraph::glue::FineGrainedAuthChecker checker{user, &dba};
  std::array const labels{dba.NameToLabel("Person")};
  EXPECT_TRUE(checker.Has(labels, memgraph::query::AuthQuery::FineGrainedPrivilege::READ));

  db->Rename("renamed");
  EXPECT_EQ(dba.DatabaseName(), "renamed");
  EXPECT_EQ(*dba.DatabaseNameView(), "renamed");
  EXPECT_EQ(dba.id(), "renamed");
}

// A dropped branch a session still holds must not keep main's GC horizon: its own fork pin goes at DROP, and the dead
// handle refuses new transactions. The later release of the handle releases nothing twice.
TEST_F(VersioningGatedTest, ADroppedBranchHeldByASessionReleasesItsForkPinAtDrop) {
  Fork();
  auto *main = static_cast<memgraph::storage::InMemoryStorage *>(db->storage());
  auto const fork_ts = db->version_store()->Get("b")->fork_ts;
  ASSERT_TRUE(main->HistoricalAccess(fork_ts).has_value()) << "pinned while the branch exists";

  auto const directory = DropHeld("b");
  auto const reopened = main->HistoricalAccess(fork_ts);
  ASSERT_FALSE(reopened.has_value());
  EXPECT_EQ(reopened.error(), memgraph::storage::InMemoryStorage::HistoricalAccessError::ForkTimestampNotPinned);

  auto const &held = faker.interpreter.current_db_.branch();
  ASSERT_NE(held, nullptr);
  EXPECT_TRUE(held->dropped());
  EXPECT_THROW(held->Access(memgraph::storage::StorageAccessType::READ), memgraph::storage::InvalidOperationException);

  faker.interpreter.current_db_.SetBranch(nullptr);
  EXPECT_FALSE(std::filesystem::exists(directory));
}

// A transaction open on a branch keeps the fork timestamp pinned past DROP, so it is the dropped mark, not a missing
// pin, that refuses new transactions there; the open one still reads.
TEST_F(VersioningGatedTest, ADroppedBranchRefusesNewTransactionsWhileAnOpenOneStillReads) {
  // The scan is torn down on the test thread; give it the pool scope a query thread has.
  const memgraph::memory::DbArenaScope arena_scope{&db->Arena()};
  faker.Interpret("CREATE (:A), (:A)");
  Fork();
  auto const branch = faker.interpreter.current_db_.branch();
  auto open = branch->Access(memgraph::storage::StorageAccessType::READ);
  std::ignore = DropHeld("b");

  EXPECT_EQ(ThrownMessage([&] { std::ignore = branch->Access(memgraph::storage::StorageAccessType::READ); }),
            "The branch is no longer available: it was dropped.");
  memgraph::query::DbAccessor dba{open.get()};
  int vertices = 0;
  for (auto const &vertex : dba.Vertices(memgraph::storage::View::OLD)) {
    std::ignore = vertex;
    ++vertices;
  }
  EXPECT_EQ(vertices, 2);
}

// Writes on a branch dropped under an open transaction would vanish with it, so COMMIT is refused; a read-only
// transaction there still ends cleanly.
TEST_F(VersioningGatedTest, CommitIsRefusedForAWritingTransactionOnADroppedBranch) {
  Fork();
  faker.Interpret("BEGIN");
  faker.Interpret("CREATE (:W)");
  ASSERT_EQ(db->version_store()->DropBranch("b").value(), memgraph::versioning::DropResult::kDropped);
  EXPECT_THAT(ThrownMessage([&] { faker.Interpret("COMMIT"); }),
              ::testing::HasSubstr("Branch 'b' was dropped; the transaction cannot be committed."));
  faker.Interpret("ROLLBACK");
  faker.interpreter.current_db_.SetBranch(nullptr);

  Fork("r");
  faker.Interpret("BEGIN");
  EXPECT_EQ(IntRows(faker, "MATCH (n) RETURN count(n)"), (Rows{{0}}));
  ASSERT_EQ(db->version_store()->DropBranch("r").value(), memgraph::versioning::DropResult::kDropped);
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("COMMIT"); }), "<no exception>");
}
