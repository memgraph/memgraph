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

/// Weakly connected components over the graph view.

#include <algorithm>
#include <cstdint>
#include <set>
#include <vector>

#include <gtest/gtest.h>
#include <mg_generate.hpp>
#include <mg_graph.hpp>

#include "algorithm/connectivity.hpp"

namespace {

/// The components as sets of nodes, so a comparison does not depend on which
/// number each component happened to be given.
std::set<std::set<std::uint64_t>> AsPartition(const std::vector<std::uint64_t> &component_of) {
  std::vector<std::set<std::uint64_t>> grouped;
  for (std::uint64_t node = 0; node < component_of.size(); ++node) {
    if (component_of[node] >= grouped.size()) grouped.resize(component_of[node] + 1);
    grouped[component_of[node]].insert(node);
  }
  std::set<std::set<std::uint64_t>> partition;
  for (auto &group : grouped) {
    if (!group.empty()) partition.insert(group);
  }
  return partition;
}

TEST(Connectivity, EmptyGraph) {
  const auto graph = mg_generate::BuildGraph(0, {}, mg_graph::GraphType::kUndirectedGraph);
  EXPECT_TRUE(connectivity_alg::GetWeaklyConnectedComponents(*graph).empty());
}

TEST(Connectivity, EachIsolatedNodeIsItsOwnComponent) {
  const auto graph = mg_generate::BuildGraph(3, {}, mg_graph::GraphType::kUndirectedGraph);
  const auto partition = AsPartition(connectivity_alg::GetWeaklyConnectedComponents(*graph));
  EXPECT_EQ(partition, (std::set<std::set<std::uint64_t>>{{0}, {1}, {2}}));
}

TEST(Connectivity, APathIsOneComponent) {
  const auto graph = mg_generate::BuildGraph(4, {{0, 1}, {1, 2}, {2, 3}}, mg_graph::GraphType::kUndirectedGraph);
  const auto partition = AsPartition(connectivity_alg::GetWeaklyConnectedComponents(*graph));
  EXPECT_EQ(partition, (std::set<std::set<std::uint64_t>>{{0, 1, 2, 3}}));
}

TEST(Connectivity, DisjointPiecesStayApart) {
  const auto graph = mg_generate::BuildGraph(5, {{0, 1}, {1, 2}, {3, 4}}, mg_graph::GraphType::kUndirectedGraph);
  const auto partition = AsPartition(connectivity_alg::GetWeaklyConnectedComponents(*graph));
  EXPECT_EQ(partition, (std::set<std::set<std::uint64_t>>{{0, 1, 2}, {3, 4}}));
}

TEST(Connectivity, DirectionDoesNotSeparate) {
  // Weakly connected: the edges point one way round a chain, and the chain is
  // still one component.
  const auto graph = mg_generate::BuildGraph(3, {{0, 1}, {2, 1}}, mg_graph::GraphType::kUndirectedGraph);
  const auto partition = AsPartition(connectivity_alg::GetWeaklyConnectedComponents(*graph));
  EXPECT_EQ(partition, (std::set<std::set<std::uint64_t>>{{0, 1, 2}}));
}

TEST(Connectivity, EveryNodeLandsInExactlyOneComponent) {
  for (unsigned seed = 1; seed <= 20; ++seed) {
    const auto graph = mg_generate::GenRandomGraph(10 + seed, 8 + seed);
    const auto component_of = connectivity_alg::GetWeaklyConnectedComponents(*graph);

    ASSERT_EQ(component_of.size(), graph->Nodes().size()) << "seed " << seed;
    // Two nodes joined by an edge are in the same component, and the component
    // count is at most the node count.
    for (const auto &edge : graph->Edges()) {
      EXPECT_EQ(component_of[edge.from], component_of[edge.to]) << "seed " << seed;
    }
    const std::set<std::uint64_t> distinct(component_of.begin(), component_of.end());
    EXPECT_LE(distinct.size(), graph->Nodes().size());
  }
}

TEST(Connectivity, SurvivesALongPath) {
  // A breadth-first search holds a frontier rather than a call stack, so the
  // length of the path should not matter. This pins that.
  constexpr std::size_t kNodes = 200000;
  std::vector<std::pair<std::uint64_t, std::uint64_t>> edges;
  edges.reserve(kNodes - 1);
  for (std::size_t i = 0; i + 1 < kNodes; ++i) edges.emplace_back(i, i + 1);
  const auto graph = mg_generate::BuildGraph(kNodes, edges, mg_graph::GraphType::kUndirectedGraph);

  const auto component_of = connectivity_alg::GetWeaklyConnectedComponents(*graph);
  ASSERT_EQ(component_of.size(), kNodes);
  EXPECT_EQ(std::ranges::count(component_of, component_of.front()), static_cast<std::ptrdiff_t>(kNodes));
}

}  // namespace
