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

/// The depth-first walk the graph algorithms share.

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include <gtest/gtest.h>
#include <mg_generate.hpp>
#include <mg_graph.hpp>
#include <mg_traverse.hpp>

namespace {

/// Records what the walk reported, so a test can assert the sequence.
struct Recorder : mg_traverse::DepthFirstVisitor {
  std::vector<std::string> events;

  void OnEnter(std::uint64_t node, std::uint64_t parent) {
    events.push_back("enter " + std::to_string(node) + " from " + std::to_string(parent));
  }

  void OnSkip(std::uint64_t node, std::uint64_t /*parent*/, const mg_graph::Neighbour<> &neighbour) {
    events.push_back("skip " + std::to_string(node) + "->" + std::to_string(neighbour.node_id));
  }

  void OnDescend(std::uint64_t node, const mg_graph::Neighbour<> &neighbour) {
    events.push_back("descend " + std::to_string(node) + "->" + std::to_string(neighbour.node_id));
  }

  void OnReturn(std::uint64_t node, const mg_graph::Neighbour<> &neighbour) {
    events.push_back("return " + std::to_string(node) + "<-" + std::to_string(neighbour.node_id));
  }

  void OnFinishComponent(std::uint64_t root) { events.push_back("finish " + std::to_string(root)); }
};

/// Counts how many nodes the walk entered.
struct Counter : mg_traverse::DepthFirstVisitor {
  std::uint64_t entered = 0;

  void OnEnter(std::uint64_t /*node*/, std::uint64_t /*parent*/) { ++entered; }
};

TEST(DepthFirst, EntersEveryNodeOnce) {
  const auto graph = mg_generate::BuildGraph(6, {{0, 1}, {1, 2}, {3, 4}}, mg_graph::GraphType::kUndirectedGraph);

  Counter counter;
  mg_traverse::DepthFirst(*graph, counter);

  EXPECT_EQ(counter.entered, 6U) << "including the node in no component";
}

TEST(DepthFirst, DescendsAndReturnsInOrder) {
  // 0 - 1 - 2, so the walk goes down to 2 and comes back up through 1.
  const auto graph = mg_generate::BuildGraph(3, {{0, 1}, {1, 2}}, mg_graph::GraphType::kUndirectedGraph);

  Recorder recorder;
  mg_traverse::DepthFirst(*graph, recorder);

  const std::vector<std::string> expected{
      "enter 0 from 0",
      "descend 0->1",
      "enter 1 from 0",
      "skip 1->0",
      "descend 1->2",
      "enter 2 from 1",
      "skip 2->1",
      "return 1<-2",
      "return 0<-1",
      "finish 0",
  };
  EXPECT_EQ(recorder.events, expected);
}

TEST(DepthFirst, ReportsTheEdgeBackToTheParentAsSkipped) {
  // The walk does not decide what to do about the edge it arrived on: it says
  // which neighbour was already seen and what the parent is, and the visitor
  // decides. A low-link algorithm ignores the parent; a bridge finder does too.
  const auto graph = mg_generate::BuildGraph(2, {{0, 1}}, mg_graph::GraphType::kUndirectedGraph);

  Recorder recorder;
  mg_traverse::DepthFirst(*graph, recorder);

  EXPECT_NE(std::ranges::find(recorder.events, "skip 1->0"), recorder.events.end())
      << "the edge back to the parent is reported, not hidden";
}

TEST(DepthFirst, VisitsEachNeighbourOfAParallelEdge) {
  // Two edges join 0 and 1. The second is not a way to reach a new node, so it
  // is skipped, but it is still reported: a bridge finder needs to know an edge
  // is not alone.
  const auto graph = mg_generate::BuildGraph(2, {{0, 1}, {0, 1}}, mg_graph::GraphType::kUndirectedGraph);

  Recorder recorder;
  mg_traverse::DepthFirst(*graph, recorder);

  EXPECT_EQ(std::ranges::count(recorder.events, "skip 1->0"), 2) << "both edges back to the parent are reported";
}

TEST(DepthFirst, SurvivesALongPath) {
  // The depth lives in a vector, so the length of the path does not bound what
  // the walk can take.
  constexpr std::size_t kNodes = 200000;
  std::vector<std::pair<std::uint64_t, std::uint64_t>> edges;
  edges.reserve(kNodes - 1);
  for (std::size_t i = 0; i + 1 < kNodes; ++i) edges.emplace_back(i, i + 1);
  const auto graph = mg_generate::BuildGraph(kNodes, edges, mg_graph::GraphType::kUndirectedGraph);

  Counter counter;
  mg_traverse::DepthFirst(*graph, counter);

  EXPECT_EQ(counter.entered, kNodes);
}

TEST(DepthFirst, SaysWhenEachComponentIsFinished) {
  // An algorithm that accumulates something per component, as a search for
  // biconnected components does on a stack of edges, needs to know where one
  // component's walk ended and the next began.
  const auto graph = mg_generate::BuildGraph(4, {{0, 1}, {2, 3}}, mg_graph::GraphType::kUndirectedGraph);

  Recorder recorder;
  mg_traverse::DepthFirst(*graph, recorder);

  std::vector<std::string> finishes;
  for (const auto &event : recorder.events) {
    if (event.starts_with("finish")) finishes.push_back(event);
  }
  EXPECT_EQ(finishes, (std::vector<std::string>{"finish 0", "finish 2"}));
}

}  // namespace
