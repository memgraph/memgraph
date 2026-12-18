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

// Main's definitions, never the indexes the branch keeps for its own scans.
TEST_F(VersioningInfoTest, IndexInfoOnABranchIsMains) {
  BuildMain();
  faker.Interpret(R"(CREATE VECTOR INDEX vi ON :Doc(emb) WITH CONFIG {"dimension": 2, "capacity": 10})");
  faker.Interpret(R"(CREATE VECTOR EDGE INDEX ve ON :Rel(emb) WITH CONFIG {"dimension": 2, "capacity": 10})");
  const auto main_definitions = IndexDefinitions();
  ASSERT_EQ(main_definitions.size(), 4U);

  ChangeBranch();
  EXPECT_EQ(IndexDefinitions(), main_definitions);

  // An index created on main after the fork is listed on the branch too: the listing is main's current one.
  faker.Interpret("USE BRANCH main");
  faker.Interpret("CREATE INDEX ON :B");
  const auto main_after = IndexDefinitions();
  ASSERT_EQ(main_after.size(), 5U);
  faker.Interpret("USE BRANCH b");
  EXPECT_EQ(IndexDefinitions(), main_after);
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
  expect_names(UnorderedElementsAre("A", "B", "BranchOnly", "BranchOnly2", "Added"), UnorderedElementsAre("R", "BR"));

  faker.Interpret("USE BRANCH main");
  expect_names(UnorderedElementsAre("A", "B"), UnorderedElementsAre("R"));

  // Names first written on main after the fork are listed on the branch too: main's current names.
  faker.Interpret("CREATE (:Later)-[:LATER]->(:Later)");
  faker.Interpret("USE BRANCH b");
  expect_names(UnorderedElementsAre("A", "B", "Later", "BranchOnly", "BranchOnly2", "Added"),
               UnorderedElementsAre("R", "LATER", "BR"));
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

  for (const auto &row : Show("SHOW STORAGE INFO")) EXPECT_NE(row.at(0), "vertex_count");
}

// The deleted-vertex correction needs a short accessor; with none, the figure is refused rather than overcounted. The
// timeout is the helper's argument, so no wait.
TEST_F(VersioningInfoTest, StorageInfoOnABranchFailsWhenTheAccessorIsUnavailable) {
  BuildMain();
  ChangeBranch();
  const auto branch = faker.interpreter.current_db_.branch();
  ASSERT_NE(branch, nullptr);
  auto unique = db->storage()->UniqueAccess();
  EXPECT_THROW(memgraph::versioning::BranchStorageInfo(branch, std::chrono::milliseconds{0}),
               memgraph::utils::BasicException);
}
