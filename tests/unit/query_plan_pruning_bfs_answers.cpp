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

// A pruning BFS answers a variable expansion the planner would otherwise walk depth-first, so the
// two must name the same vertices. Only the deduplicated form is rewritten, which makes the same
// pattern without DISTINCT the reference: whichever walk runs, the set of vertices is the query's
// answer, and DISTINCT may not add to it.
//
// A filter lambda decides an arrival: an edge together with the vertex crossing it led to. The
// same edge crossed the other way is a different arrival, which is what these tests turn on.

#include <set>
#include <string>

#include "gtest/gtest.h"

#include "query_execution_fixture.hpp"

template <typename StorageType>
class PruningBFSAnswers : public QueryExecutionFixture<StorageType> {
 protected:
  std::string SuiteName() const override { return "query_plan_pruning_bfs_answers"; }

  /// The single column of @p query, as a set, so that a deduplicated answer and the same answer
  /// with its repeats can be held to naming the same vertices.
  std::set<std::string> Ids(const std::string &query) {
    auto ids = std::set<std::string>{};
    for (auto const &row : this->Execute(query)) {
      ids.insert(row.at(0).ValueString());
    }
    return ids;
  }

  bool Prunes(const std::string &query) {
    for (auto const &row : this->Execute("EXPLAIN " + query)) {
      if (row.at(0).ValueString().find("PruningBFSExpand") != std::string::npos) return true;
    }
    return false;
  }
};

TYPED_TEST_SUITE(PruningBFSAnswers, StorageTypes);

// The walk a pruning BFS settles the source over arrives back at the source, and the filter
// lambda decides that arrival like any other.
TYPED_TEST(PruningBFSAnswers, AgreesWhenTheFilterLambdaRejectsArrivingAtTheSource) {
  this->Execute(
      "CREATE (a:N {id: 'A'}), (b:N {id: 'B'}) "
      "CREATE (a)-[:R]->(b) CREATE (b)-[:R]->(a)");

  auto const pattern = std::string{"MATCH (:N {id: 'A'})-[:R*1..2 (r, n | n.id <> 'A')]-(x) RETURN "};
  auto const deduplicated = this->Ids(pattern + "DISTINCT x.id");

  // Both ways round the cycle arrive at 'A' over an edge the lambda rejects, so no walk of length
  // one or two reaches it. 'B' is a single hop away either way.
  EXPECT_EQ(deduplicated, (std::set<std::string>{"B"}));
  EXPECT_EQ(deduplicated, this->Ids(pattern + "x.id"));
}

// Reaching the source over a walk that doubles back along a branch pairs each of that branch's
// edges with the vertex at its other end, which is not the vertex the branch arrived at.
TYPED_TEST(PruningBFSAnswers, AgreesWhenTheFilterLambdaRejectsADoubledBackBranch) {
  this->Execute(
      "CREATE (a:N {id: 'A', mid: false}), (w:N {id: 'W', mid: true}), "
      "       (n:N {id: 'N', mid: false}), (m:N {id: 'M', mid: true}) "
      "CREATE (a)-[:R {k: 0}]->(w) CREATE (w)-[:R {k: 1}]->(n) "
      "CREATE (a)-[:R {k: 0}]->(m) CREATE (m)-[:R {k: 1}]->(n)");

  auto const pattern = std::string{"MATCH (:N {id: 'A'})-[:R*1..4 (r, n | NOT (r.k = 1 AND n.mid))]-(x) RETURN "};
  auto const deduplicated = this->Ids(pattern + "DISTINCT x.id");

  // Each way round the cycle, the lambda rejects the inner edge arriving at 'W' or at 'M', so
  // neither closed walk stands and 'A' is unreachable. The lambda admits the arrival at 'A'
  // itself, which is what leaves the doubled-back branch as the only thing deciding this.
  EXPECT_EQ(deduplicated, (std::set<std::string>{"W", "M", "N"}));
  EXPECT_EQ(deduplicated, this->Ids(pattern + "x.id"));
}

// Following edges one way never doubles back along a branch, so a filter lambda costs the
// expansion nothing there.
TYPED_TEST(PruningBFSAnswers, PrunesADirectedExpansionWhoseFilterLambdaReadsTheInnerNode) {
  this->Execute(
      "CREATE (a:N {id: 'A'}), (b:N {id: 'B'}) "
      "CREATE (a)-[:R]->(b) CREATE (b)-[:R]->(a)");

  auto const pattern = std::string{"MATCH (:N {id: 'A'})-[:R*1..3 (r, n | n.id <> 'Z')]->(x) RETURN "};

  EXPECT_TRUE(this->Prunes(pattern + "DISTINCT x.id"));
  EXPECT_EQ(this->Ids(pattern + "DISTINCT x.id"), (std::set<std::string>{"A", "B"}));
  EXPECT_EQ(this->Ids(pattern + "DISTINCT x.id"), this->Ids(pattern + "x.id"));
}

// The same four-cycle and the same doubled-back branch, with a filter lambda over the edge alone.
// Crossing an edge the other way does not change what such a lambda says about it, so the arrivals
// the forward search admitted are still admitted when the walk doubles back over them.
TYPED_TEST(PruningBFSAnswers, PrunesAnUndirectedExpansionWhoseFilterLambdaReadsOnlyTheInnerEdge) {
  this->Execute(
      "CREATE (a:N {id: 'A'}), (w:N {id: 'W'}), (n:N {id: 'N'}), (m:N {id: 'M'}) "
      "CREATE (a)-[:R {ok: true}]->(w) CREATE (w)-[:R {ok: false}]->(n) "
      "CREATE (a)-[:R {ok: true}]->(m) CREATE (m)-[:R {ok: true}]->(n)");

  auto const pattern = std::string{"MATCH (:N {id: 'A'})-[:R*1..4 (r, n | r.ok)]-(x) RETURN "};

  // Every closed walk back to 'A' crosses the rejected edge, so 'A' is unreachable, and 'N' is
  // reachable only the way round that avoids it.
  EXPECT_TRUE(this->Prunes(pattern + "DISTINCT x.id"));
  EXPECT_EQ(this->Ids(pattern + "DISTINCT x.id"), (std::set<std::string>{"W", "M", "N"}));
  EXPECT_EQ(this->Ids(pattern + "DISTINCT x.id"), this->Ids(pattern + "x.id"));
}

// With no filter lambda every arrival is admitted, so a doubled-back branch decides nothing and
// crossing edges either way still prunes.
TYPED_TEST(PruningBFSAnswers, PrunesAnUnfilteredUndirectedExpansion) {
  this->Execute(
      "CREATE (a:N {id: 'A'}), (b:N {id: 'B'}) "
      "CREATE (a)-[:R]->(b) CREATE (b)-[:R]->(a)");

  auto const pattern = std::string{"MATCH (:N {id: 'A'})-[:R*1..2]-(x) RETURN "};

  EXPECT_TRUE(this->Prunes(pattern + "DISTINCT x.id"));
  EXPECT_EQ(this->Ids(pattern + "DISTINCT x.id"), (std::set<std::string>{"A", "B"}));
  EXPECT_EQ(this->Ids(pattern + "DISTINCT x.id"), this->Ids(pattern + "x.id"));
}
