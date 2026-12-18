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

#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "query/exceptions.hpp"
#include "versioning/gate.hpp"
#include "versioning_fixture.hpp"

using memgraph::tests::versioning_fixture::ExplainText;
using memgraph::tests::versioning_fixture::GateMessage;
using memgraph::tests::versioning_fixture::IntRows;
using memgraph::tests::versioning_fixture::PlanHasOperator;
using memgraph::tests::versioning_fixture::Rows;
using memgraph::tests::versioning_fixture::ThrownMessage;
using memgraph::versioning::GateError;

// The target is attached for the query only; the session's own branch is untouched, also when the query fails.
TEST_F(VersioningGatedTest, UsingBranchRunsOneQueryOnAnotherBranch) {
  faker.Interpret("CREATE (:Base)");
  faker.Interpret("CREATE BRANCH b");
  faker.Interpret("CREATE BRANCH c");
  faker.Interpret("USE BRANCH c");
  faker.Interpret("CREATE (:OnC {v: 3})");
  faker.Interpret("USE BRANCH b");
  faker.Interpret("CREATE (:OnB {v: 2})");

  EXPECT_EQ(IntRows(faker, "USING BRANCH c MATCH (n) WHERE n:OnB OR n:OnC RETURN n.v"), (Rows{{3}}));
  faker.Interpret("USING BRANCH 'c' CREATE (:AlsoOnC)");
  EXPECT_EQ(IntRows(faker, "USING PERIODIC COMMIT 1, BRANCH c UNWIND range(1, 3) AS i CREATE (:P) RETURN count(*)"),
            (Rows{{3}}));
  EXPECT_THROW(faker.Interpret("USING BRANCH c MATCH (n:OnC) RETURN 1 / (n.v - 3)"),
               memgraph::query::QueryRuntimeException);
  EXPECT_EQ(faker.interpreter.current_db_.CurrentVersion(), "b");

  EXPECT_EQ(IntRows(faker, "MATCH (n) WHERE n:OnB OR n:OnC OR n:AlsoOnC OR n:P RETURN n.v"), (Rows{{2}}));
  faker.Interpret("USE BRANCH c");
  EXPECT_EQ(IntRows(faker, "MATCH (n) WHERE n:AlsoOnC OR n:P RETURN count(n)"), (Rows{{4}}));
}

// An abort mid-PULL puts the session back on its branch and discards the query's writes.
TEST_F(VersioningGatedTest, AnAbortedUsingBranchQueryRestoresTheSessionsBranch) {
  faker.Interpret("CREATE BRANCH b");
  faker.Interpret("CREATE BRANCH c");
  faker.Interpret("USE BRANCH b");

  auto [stream, qid] = faker.Prepare("USING BRANCH c UNWIND range(1, 100) AS i CREATE (:X) RETURN i");
  faker.Pull(&stream, 10, qid);
  faker.Abort();
  EXPECT_EQ(faker.interpreter.current_db_.CurrentVersion(), "b");
  EXPECT_EQ(IntRows(faker, "USING BRANCH c MATCH (n:X) RETURN count(n)"), (Rows{{0}}));
}

// From a main session the target is attached for the query only; USING BRANCH main from a branch session writes main.
TEST_F(VersioningGatedTest, UsingBranchMainWhileOnABranchRunsOnMain) {
  faker.Interpret("CREATE BRANCH b");
  faker.Interpret("USING BRANCH b CREATE (:OnB)");
  EXPECT_FALSE(faker.interpreter.current_db_.CurrentVersion().has_value());
  EXPECT_EQ(IntRows(faker, "MATCH (n:OnB) RETURN count(n)"), (Rows{{0}}));
  EXPECT_EQ(IntRows(faker, "USING BRANCH b MATCH (n:OnB) RETURN count(n)"), (Rows{{1}}));

  faker.Interpret("USE BRANCH b");
  faker.Interpret("USING BRANCH main CREATE (:M)");
  EXPECT_EQ(faker.interpreter.current_db_.CurrentVersion(), "b");
  EXPECT_EQ(IntRows(faker, "MATCH (n:M) RETURN count(n)"), (Rows{{0}}));
  EXPECT_EQ(IntRows(faker, "USING BRANCH main MATCH (n:M) RETURN count(n)"), (Rows{{1}}));
}

TEST_F(VersioningGatedTest, UsingBranchIsHonouredByExplainAndProfile) {
  for (const auto *prefix : {"EXPLAIN", "PROFILE"}) {
    EXPECT_EQ(ThrownMessage([&] { faker.Interpret(std::string{prefix} + " USING BRANCH nope MATCH (n) RETURN n"); }),
              "Branch 'nope' does not exist.")
        << prefix;
  }
}

// The refusal fires after USING BRANCH attached the target, and the session's branch must be restored.
TEST_F(VersioningGatedTest, UsingBranchCombinesWithParallelExecutionOnlyOnMain) {
  faker.Interpret("CREATE (:N)");
  faker.Interpret("CREATE (:N)");
  faker.Interpret("CREATE BRANCH b");
  faker.Interpret("CREATE BRANCH c");
  faker.Interpret("USE BRANCH c");

  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("USING PARALLEL EXECUTION, BRANCH b MATCH (n:N) RETURN count(n)"); }),
            "USING PARALLEL EXECUTION is not supported on a branch in v1. Remove the directive, or run the query on "
            "main.");
  EXPECT_EQ(faker.interpreter.current_db_.CurrentVersion(), "c");
  EXPECT_EQ(IntRows(faker, "USING PARALLEL EXECUTION, BRANCH main MATCH (n:N) RETURN count(n)"), (Rows{{2}}));
  EXPECT_EQ(faker.interpreter.current_db_.CurrentVersion(), "c");
}

// `RETURN 1` touches no graph yet still validates the target.
TEST_F(VersioningGatedTest, UsingAnUnknownOrUnavailableBranchFailsAndLeavesTheSessionUsable) {
  faker.Interpret("CREATE BRANCH b");
  faker.Interpret("CREATE BRANCH bad");
  auto *store = db->version_store();
  store->MarkUnavailable(store->Get("bad")->info.id, "the write-ahead log directory is missing");
  faker.Interpret("USE BRANCH b");

  for (const auto &[query, message] : std::vector<std::pair<const char *, std::string_view>>{
           {"USING BRANCH 'nope' MATCH (n) RETURN n", "Branch 'nope' does not exist."},
           {"USING BRANCH 'nope' RETURN 1", "Branch 'nope' does not exist."},
           {"USING BRANCH bad MATCH (n) RETURN n",
            "Branch 'bad' is unavailable: the write-ahead log directory is missing."}}) {
    EXPECT_THAT(ThrownMessage([&] { faker.Interpret(query); }), ::testing::HasSubstr(message)) << query;
    EXPECT_EQ(faker.interpreter.current_db_.CurrentVersion(), "b") << query;
  }
}

TEST_F(VersioningGatedTest, UsingBranchIsRefusedInsideAnExplicitTransaction) {
  faker.Interpret("CREATE BRANCH b");
  faker.Interpret("USE BRANCH b");
  faker.Interpret("BEGIN");
  for (const auto *query : {"USING BRANCH b MATCH (n) RETURN n", "USING BRANCH main CREATE (:X)"}) {
    EXPECT_EQ(ThrownMessage([&] { faker.Interpret(query); }),
              "USING BRANCH is not allowed inside an explicit transaction.")
        << query;
  }
  faker.Interpret("ROLLBACK");
}

// A procedure's caller holds an accessor of its own, so the target cannot be attached under it.
TEST_F(VersioningGatedTest, UsingBranchIsRefusedInAProcedure) {
  faker.Interpret("CREATE BRANCH b");
  InterpreterFaker nested{&interpreter_context, db};
  interpreter_context.auth_checker = &faker.auth_checker;
  nested.interpreter.MarkNested();
  EXPECT_EQ(ThrownMessage([&] { nested.Interpret("USING BRANCH b MATCH (n) RETURN n"); }),
            "USING BRANCH cannot run inside a procedure.");
}

// Main stays writable without a license; writes on a branch are refused.
TEST_F(VersioningGatedTest, WithoutLicenseUsingBranchOnlyReads) {
  faker.Interpret("CREATE (:V)");
  faker.Interpret("CREATE BRANCH b");
  faker.Interpret("CREATE BRANCH c");
  faker.Interpret("USE BRANCH c");
  memgraph::license::global_license_checker.DisableTesting();

  EXPECT_EQ(IntRows(faker, "USING BRANCH b MATCH (n:V) RETURN count(n)"), (Rows{{1}}));
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("USING BRANCH b CREATE (:V)"); }), GateMessage(GateError::kNoLicense));
  faker.Interpret("USING BRANCH main CREATE (:V)");
}

// Quoted targets share one stripped query text ("USING BRANCH $0 ..."); main has an index created after the fork, the
// branch does not.
TEST_F(VersioningGatedTest, UsingBranchPlansFollowTheTargetNotTheQueryText) {
  faker.Interpret("CREATE (:User {id: 1, tag: 'main'})");
  faker.Interpret("CREATE BRANCH b");
  faker.Interpret("CREATE INDEX ON :User(id)");
  faker.Interpret("USING BRANCH b CREATE (:User {id: 100, tag: 'branch'})");
  const auto index_scan = [&](const std::string &target) {
    return PlanHasOperator(ExplainText(faker, "USING BRANCH " + target + " MATCH (n:User {id: 100}) RETURN n.tag"),
                           "ScanAllByLabelProperties");
  };

  for (int round = 0; round < 2; ++round) {
    EXPECT_TRUE(index_scan("'main'")) << round;
    EXPECT_FALSE(index_scan("'b'")) << round;
    EXPECT_EQ(faker.Interpret("USING BRANCH 'main' MATCH (n:User {id: 100}) RETURN n.tag").GetResults().size(), 0U);
    auto on_branch = faker.Interpret("USING BRANCH 'b' MATCH (n:User {id: 100}) RETURN n.tag");
    ASSERT_EQ(on_branch.GetResults().size(), 1U);
    EXPECT_EQ(on_branch.GetResults()[0][0].ValueString(), "branch");
  }

  // From a session on the branch, USING BRANCH main neither fills nor reads the branch's plan cache.
  faker.Interpret("USE BRANCH b");
  EXPECT_TRUE(index_scan("main"));
  EXPECT_FALSE(index_scan("'b'")) << "targeting the session's own branch plans in its cache, not main's";
  EXPECT_FALSE(
      PlanHasOperator(ExplainText(faker, "MATCH (n:User {id: 100}) RETURN n.tag"), "ScanAllByLabelProperties"));
}
