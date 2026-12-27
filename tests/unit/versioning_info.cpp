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

#include <chrono>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "query/db_accessor.hpp"
#include "query/exceptions.hpp"
#include "utils/exceptions.hpp"
#include "versioning/branch_stats.hpp"
#include "versioning_fixture.hpp"

namespace {

using Rows = std::vector<std::vector<std::string>>;

class VersioningInfoTest : public VersioningGatedTest {
 protected:
  void SetUp() override {
    VersioningGatedTest::SetUp();
    // Read on every write, so turning it on before any data exists is the same as the startup flag.
    db->storage()->config_.salient.items.enable_schema_metadata = true;
  }

  void BuildMain() {
    faker.Interpret("CREATE INDEX ON :A");
    faker.Interpret("CREATE INDEX ON :A(p)");
    faker.Interpret("CREATE (:A {p: 1}), (:A {p: 2})-[:R]->(:B)");
  }

  void ChangeBranch() {
    faker.Interpret("CREATE BRANCH b");
    faker.Interpret("USE BRANCH b");
    faker.Interpret("CREATE (:BranchOnly)-[:BR]->(:BranchOnly2)");
    faker.Interpret("MATCH (a:A {p: 1}) SET a:Added REMOVE a:A");
    faker.Interpret("MATCH (a:A {p: 2}) DETACH DELETE a");
  }

  Rows Show(const std::string &query) {
    Rows rows;
    for (const auto &row : faker.Interpret(query).GetResults()) {
      auto &out = rows.emplace_back();
      for (const auto &value : row) {
        if (value.IsString()) {
          out.push_back(value.ValueString());
        } else if (value.IsInt()) {
          out.push_back(std::to_string(value.ValueInt()));
        } else if (value.IsDouble()) {
          out.push_back(std::to_string(value.ValueDouble()));
        } else {
          out.emplace_back("?");
        }
      }
    }
    return rows;
  }

  std::multiset<std::string> FirstColumn(const std::string &query) {
    std::multiset<std::string> out;
    for (const auto &row : Show(query)) out.insert(row.at(0));
    return out;
  }

  // Index rows without the trailing approximate count.
  std::set<std::vector<std::string>> IndexDefinitions() {
    std::set<std::vector<std::string>> out;
    for (auto row : Show("SHOW INDEX INFO")) {
      row.pop_back();
      out.insert(std::move(row));
    }
    return out;
  }

  std::string StorageInfo(const std::string &key) {
    for (const auto &row : Show("SHOW STORAGE INFO ON CURRENT DATABASE")) {
      if (row.at(0) == key) return row.at(1);
    }
    return "<missing>";
  }
};

}  // namespace

// Main's definitions as of the fork (the list DUMP writes), never the indexes the branch keeps for its own scans.
TEST_F(VersioningInfoTest, IndexInfoOnABranchIsMainsAsOfTheFork) {
  BuildMain();
  faker.Interpret(R"(CREATE VECTOR INDEX vi ON :Doc(emb) WITH CONFIG {"dimension": 2, "capacity": 10})");
  faker.Interpret(R"(CREATE VECTOR EDGE INDEX ve ON :Rel(emb) WITH CONFIG {"dimension": 2, "capacity": 10})");
  const auto main_definitions = IndexDefinitions();
  ASSERT_EQ(main_definitions.size(), 4U);

  ChangeBranch();
  EXPECT_EQ(IndexDefinitions(), main_definitions);

  faker.Interpret("USE BRANCH main");
  faker.Interpret("CREATE INDEX ON :B");
  ASSERT_EQ(IndexDefinitions().size(), 5U);
  faker.Interpret("USE BRANCH b");
  EXPECT_EQ(IndexDefinitions(), main_definitions);
}

TEST_F(VersioningInfoTest, LabelAndEdgeTypeListingsAreMainsPlusTheBranchs) {
  BuildMain();
  ChangeBranch();
  const auto expect_names = [&](auto labels, auto edge_types) {
    EXPECT_THAT(FirstColumn("SHOW NODE_LABELS INFO"), labels);
    EXPECT_THAT(FirstColumn("SHOW EDGE_TYPES INFO"), edge_types);
  };
  using ::testing::UnorderedElementsAre;
  // Names main lists too, so each must appear once.
  faker.Interpret("CREATE (:A)-[:R]->(:B)");
  faker.Interpret("MATCH (a:Added), (b:B) CREATE (a)-[:BASE]->(b)");
  expect_names(UnorderedElementsAre("A", "B", "BranchOnly", "BranchOnly2", "Added"),
               UnorderedElementsAre("R", "BR", "BASE"));

  faker.Interpret("USE BRANCH main");
  expect_names(UnorderedElementsAre("A", "B"), UnorderedElementsAre("R"));

  // Names first written on main after the fork are listed on the branch too: main's current names.
  faker.Interpret("CREATE (:Later)-[:LATER]->(:Later)");
  faker.Interpret("USE BRANCH b");
  expect_names(UnorderedElementsAre("A", "B", "Later", "BranchOnly", "BranchOnly2", "Added"),
               UnorderedElementsAre("R", "LATER", "BR", "BASE"));
}

// Counts are main at the fork plus the branch's, less the committed deletes of base vertices; main's later writes are
// not in them.
TEST_F(VersioningInfoTest, StorageInfoCountsOnABranchAreMainAtTheForkPlusTheBranchs) {
  BuildMain();
  faker.Interpret("CREATE (:C)-[:S]->(:C)");
  EXPECT_EQ(StorageInfo("vertex_count"), "5");
  EXPECT_EQ(StorageInfo("branch"), "<missing>");

  // Vertices: 5 + 2 native - 1 deleted. Edges: 2 + 1 native - 1 with the deleted vertex - 1 deleted.
  ChangeBranch();
  faker.Interpret("MATCH ()-[s:S]->() DELETE s");
  faker.Interpret("USE BRANCH main");
  faker.Interpret("CREATE (:M)");
  faker.Interpret("USE BRANCH b");
  EXPECT_EQ(StorageInfo("vertex_count"), "6");
  EXPECT_EQ(StorageInfo("edge_count"), "1");
  EXPECT_EQ(StorageInfo("average_degree"), std::to_string(2.0 / 6));
  EXPECT_EQ(StorageInfo("branch"), "b");

  // An open transaction's deltas are not released, so the branch's figure is at least that many; main's is far below.
  InterpreterFaker writer{&interpreter_context, db};
  writer.Interpret("USE BRANCH b");
  writer.Interpret("BEGIN");
  writer.Interpret("UNWIND range(1, 1000) AS i CREATE ()");
  EXPECT_GE(std::stoull(StorageInfo("unreleased_delta_objects")), 1000U);
  writer.Interpret("ROLLBACK");
}

// The deleted-vertex correction needs a short accessor; with none, the figure is refused rather than overcounted. The
// timeout is the helper's argument, so no wait.
TEST_F(VersioningInfoTest, StorageInfoOnABranchFailsWhenTheAccessorIsUnavailable) {
  BuildMain();
  ChangeBranch();
  const auto branch = faker.interpreter.current_db_.branch();
  ASSERT_NE(branch, nullptr);
  auto unique = db->storage()->UniqueAccess();
  EXPECT_THAT([&] { memgraph::versioning::BranchStorageInfo(*branch, std::chrono::milliseconds{0}); },
              ::testing::ThrowsMessage<memgraph::utils::BasicException>(
                  ::testing::HasSubstr("Cannot count the vertices branch 'b' deleted")));
}

// A session on a dropped branch is refused, before and after its hold was released; never main's figures.
TEST_F(VersioningInfoTest, InfoAndDumpOnADroppedBranchAreRefused) {
  BuildMain();
  ChangeBranch();
  ASSERT_EQ(db->version_store()->DropBranch("b").value(), memgraph::versioning::DropResult::kDropped);
  for (int round = 0; round < 2; ++round) {
    for (const auto *query :
         {"SHOW STORAGE INFO ON CURRENT DATABASE", "SHOW NODE_LABELS INFO", "SHOW INDEX INFO", "DUMP DATABASE"}) {
      EXPECT_THAT([&] { faker.Interpret(query); },
                  ::testing::ThrowsMessage<memgraph::query::QueryRuntimeException>(
                      ::testing::HasSubstr("Branch 'b' no longer exists")))
          << query;
    }
    EXPECT_EQ(faker.interpreter.current_db_.branch(), nullptr) << "the first refusal released the hold";
  }
}

// Descriptions are main's: description() on a branch resolves main's value description.
TEST_F(VersioningInfoTest, DescriptionFunctionOnABranchIsMains) {
  faker.Interpret(R"(SET DESCRIPTION ON PROPERTY gender VALUE "1" "Male")");
  faker.Interpret("CREATE BRANCH b");
  faker.Interpret("USE BRANCH b");
  const auto rows = Show(R"(RETURN description("gender", "1"))");
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0].at(0), "Male");
}

// Text indexes are main's (as ListAllIndices lists them), so a procedure on a branch finds main's.
TEST_F(VersioningInfoTest, TextIndexExistsOnABranchIsMains) {
  faker.Interpret("CREATE TEXT INDEX ti ON :Doc");
  faker.Interpret("CREATE BRANCH b");
  faker.Interpret("USE BRANCH b");
  auto txn = faker.interpreter.current_db_.branch()->Access(memgraph::storage::StorageAccessType::READ);
  const memgraph::query::DbAccessor dba{txn.get()};
  EXPECT_TRUE(dba.TextIndexExists("ti"));
  EXPECT_FALSE(dba.TextIndexExists("missing"));
}
