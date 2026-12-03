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

/// Leiden community detection over the graph view.
///
/// The kernel takes the view, so these need no database. A heuristic cannot be
/// asked for a particular partition, so what is asserted is what must hold of
/// any answer it gives, and that it gives the same one twice.

#include <cstdint>
#include <memory>
#include <set>
#include <vector>

#include <gtest/gtest.h>
#include <mg_generate.hpp>
#include <mg_graph.hpp>

#include "algorithm/leiden.hpp"

namespace {

constexpr double kGamma = 1.0;
constexpr double kTheta = 0.01;
constexpr double kResolution = 0.01;
constexpr std::uint64_t kUnlimitedIterations = -1;

/// The community each node ends in, which is the last level of its hierarchy.
std::vector<std::uint64_t> FinalCommunities(const std::vector<std::vector<std::uint64_t>> &hierarchy) {
  std::vector<std::uint64_t> communities;
  communities.reserve(hierarchy.size());
  for (const auto &levels : hierarchy) communities.push_back(levels.back());
  return communities;
}

/// Two groups of five, joined by a single edge: any sensible partition keeps
/// the groups apart, and every partition must at least assign every node.
std::unique_ptr<mg_graph::Graph<>> TwoGroups() {
  return mg_generate::BuildGraph(
      10,
      {{0, 1}, {0, 2}, {0, 3}, {0, 4}, {1, 2}, {1, 3}, {1, 4}, {2, 3}, {2, 4}, {3, 4}, {5, 6},
       {5, 7}, {5, 8}, {5, 9}, {6, 7}, {6, 8}, {6, 9}, {7, 8}, {7, 9}, {8, 9}, {4, 5}},
      mg_graph::GraphType::kUndirectedGraph);
}

TEST(Leiden, EveryNodeGetsACommunity) {
  const auto graph = TwoGroups();
  const auto hierarchy = leiden_alg::GetCommunities(*graph, kGamma, kTheta, kResolution, kUnlimitedIterations);

  ASSERT_EQ(hierarchy.size(), graph->Nodes().size());
  for (const auto &levels : hierarchy) EXPECT_FALSE(levels.empty()) << "a node with no community in its hierarchy";
}

TEST(Leiden, TheSameGraphGivesTheSameAnswerTwice) {
  // A reader cannot act on a community assignment that changes between calls,
  // and nothing about the graph changed between these two. The graph has to be
  // big enough for the order nodes are visited in to matter: on a pair of
  // cliques every order converges to the same answer, which would make this
  // pass whatever the algorithm did with its randomness.
  const auto graph = mg_generate::GenRandomGraph(200, 600);

  const auto first = leiden_alg::GetCommunities(*graph, kGamma, kTheta, kResolution, kUnlimitedIterations);
  const auto second = leiden_alg::GetCommunities(*graph, kGamma, kTheta, kResolution, kUnlimitedIterations);

  EXPECT_EQ(FinalCommunities(first), FinalCommunities(second));
}

}  // namespace
