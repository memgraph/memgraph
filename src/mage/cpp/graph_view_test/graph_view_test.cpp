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

/// Behaviour of the graph view every classic MAGE algorithm is handed.
///
/// These assert through the accessors the algorithms use, so they say nothing
/// about how the adjacency is stored and survive a change of representation.

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <span>
#include <thread>
#include <vector>

#include <gtest/gtest.h>
#include <mg_exceptions.hpp>
#include <mg_generate.hpp>
#include <mg_graph.hpp>

namespace {

using Endpoints = std::pair<std::uint64_t, std::uint64_t>;

/// Neighbour ids of `node`, sorted, so a comparison does not depend on the
/// order the adjacency happens to be stored in.
std::vector<std::uint64_t> NeighbourIds(const mg_graph::GraphView<> &graph, std::uint64_t node) {
  std::vector<std::uint64_t> ids;
  for (const auto &neighbour : graph.Neighbours(node)) ids.push_back(neighbour.node_id);
  std::ranges::sort(ids);
  return ids;
}

std::vector<std::uint64_t> InNeighbourIds(const mg_graph::GraphView<> &graph, std::uint64_t node) {
  std::vector<std::uint64_t> ids;
  for (const auto &neighbour : graph.InNeighbours(node)) ids.push_back(neighbour.node_id);
  std::ranges::sort(ids);
  return ids;
}

TEST(GraphView, DirectedAdjacencySeparatesOutFromIn) {
  // 0 -> 1 -> 2, and 0 -> 2, so node 0 has two out and no in, node 2 the
  // reverse, and node 1 one of each.
  const auto graph = mg_generate::BuildGraph(3, {{0, 1}, {1, 2}, {0, 2}}, mg_graph::GraphType::kDirectedGraph);

  EXPECT_EQ(NeighbourIds(*graph, 0), (std::vector<std::uint64_t>{1, 2}));
  EXPECT_EQ(NeighbourIds(*graph, 1), (std::vector<std::uint64_t>{2}));
  EXPECT_EQ(NeighbourIds(*graph, 2), (std::vector<std::uint64_t>{}));

  EXPECT_EQ(InNeighbourIds(*graph, 0), (std::vector<std::uint64_t>{}));
  EXPECT_EQ(InNeighbourIds(*graph, 1), (std::vector<std::uint64_t>{0}));
  EXPECT_EQ(InNeighbourIds(*graph, 2), (std::vector<std::uint64_t>{0, 1}));
}

TEST(GraphView, UndirectedAdjacencyReachesBothEndpoints) {
  const auto graph = mg_generate::BuildGraph(3, {{0, 1}, {1, 2}}, mg_graph::GraphType::kUndirectedGraph);

  EXPECT_EQ(NeighbourIds(*graph, 0), (std::vector<std::uint64_t>{1}));
  EXPECT_EQ(NeighbourIds(*graph, 1), (std::vector<std::uint64_t>{0, 2}));
  EXPECT_EQ(NeighbourIds(*graph, 2), (std::vector<std::uint64_t>{1}));
}

TEST(GraphView, EveryEdgeIsRecordedExactlyOnce) {
  const std::vector<Endpoints> edges{{0, 1}, {1, 2}, {0, 2}, {0, 1}};
  const auto graph = mg_generate::BuildGraph(3, edges, mg_graph::GraphType::kUndirectedGraph);

  ASSERT_EQ(graph->Edges().size(), edges.size());

  std::vector<Endpoints> recorded;
  for (const auto &edge : graph->Edges()) recorded.emplace_back(edge.from, edge.to);
  std::vector<Endpoints> expected = edges;
  std::ranges::sort(recorded);
  std::ranges::sort(expected);
  EXPECT_EQ(recorded, expected);

  // A parallel edge is a distinct edge, and its id is its own.
  std::vector<std::uint64_t> ids;
  for (const auto &edge : graph->Edges()) ids.push_back(edge.id);
  std::ranges::sort(ids);
  EXPECT_EQ(std::ranges::adjacent_find(ids), ids.end()) << "edge ids must be distinct";
}

TEST(GraphView, IdsMapBothWaysForNonContiguousMemgraphIds) {
  // Memgraph ids are whatever storage assigned; the view numbers its own nodes
  // from zero, and an algorithm has to be able to get back.
  const std::vector<std::uint64_t> memgraph_ids{10, 20, 30};
  const auto graph = mg_generate::BuildGraph(memgraph_ids, {{10, 20}, {20, 30}});

  ASSERT_EQ(graph->Nodes().size(), memgraph_ids.size());
  for (const auto memgraph_id : memgraph_ids) {
    const auto inner = graph->GetInnerNodeId(memgraph_id);
    EXPECT_LT(inner, memgraph_ids.size());
    EXPECT_EQ(graph->GetMemgraphNodeId(inner), memgraph_id);
    EXPECT_TRUE(graph->NodeExists(memgraph_id));
  }

  std::vector<std::uint64_t> inner_ids;
  for (const auto memgraph_id : memgraph_ids) inner_ids.push_back(graph->GetInnerNodeId(memgraph_id));
  std::ranges::sort(inner_ids);
  EXPECT_EQ(inner_ids, (std::vector<std::uint64_t>{0, 1, 2})) << "inner ids must be a permutation of [0, n)";
}

TEST(GraphView, EdgeIdsMapBothWaysForNonContiguousMemgraphIds) {
  // Edge ids come from storage too, and the view numbers its own edges from
  // zero, so the same round trip has to work for edges as for nodes.
  mg_graph::Graph<> graph(mg_graph::GraphType::kUndirectedGraph);
  graph.CreateNode(10);
  graph.CreateNode(20);
  graph.CreateNode(30);
  graph.CreateEdge(10, 20, 700);
  graph.CreateEdge(20, 30, 900);
  graph.Build({.edges_by_storage_id = true});

  ASSERT_EQ(graph.Edges().size(), 2U);
  for (const auto memgraph_edge_id : {700U, 900U}) {
    const auto inner = graph.GetInnerEdgeId(memgraph_edge_id);
    EXPECT_LT(inner, 2U);
    EXPECT_EQ(graph.GetMemgraphEdgeId(inner), memgraph_edge_id);
  }
  EXPECT_NE(graph.GetInnerEdgeId(700), graph.GetInnerEdgeId(900));
}

TEST(GraphView, DirectednessBelongsToTheViewNotTheEdge) {
  // Every builder in the tree decides directedness once for a whole view, so
  // the view holds it and an edge does not carry its own.
  mg_graph::Graph<> undirected(mg_graph::GraphType::kUndirectedGraph);
  undirected.CreateNode(1);
  undirected.CreateNode(2);
  undirected.CreateEdge(1, 2);
  undirected.Build();

  EXPECT_EQ(undirected.Neighbours(0).size(), 1U) << "an undirected edge reaches both endpoints";
  EXPECT_EQ(undirected.Neighbours(1).size(), 1U);
  EXPECT_TRUE(undirected.InNeighbours(1).empty()) << "an undirected view keeps no separate in adjacency";

  mg_graph::Graph<> directed(mg_graph::GraphType::kDirectedGraph);
  directed.CreateNode(1);
  directed.CreateNode(2);
  directed.CreateEdge(1, 2);
  directed.Build();

  EXPECT_EQ(directed.Neighbours(0).size(), 1U);
  EXPECT_TRUE(directed.Neighbours(1).empty()) << "a directed edge leaves its source only";
  EXPECT_EQ(directed.InNeighbours(1).size(), 1U);
}

TEST(GraphView, RefusesAQuestionItWasNotAskedToLookUp) {
  // Sealing builds an index only for a question the caller said it would ask,
  // so a caller that asks anyway has to be told. Answering from the empty array
  // would say the edge does not exist.
  mg_graph::Graph<> graph(mg_graph::GraphType::kUndirectedGraph);
  graph.CreateNode(10);
  graph.CreateNode(20);
  graph.CreateEdge(10, 20, 700);
  graph.Build();

  EXPECT_THROW(graph.GetInnerEdgeId(700), mg_exception::LogicException);
  EXPECT_THROW(graph.IncidentEdges(0), mg_exception::LogicException);

  mg_graph::Graph<> asked(mg_graph::GraphType::kUndirectedGraph);
  asked.CreateNode(10);
  asked.CreateNode(20);
  asked.CreateEdge(10, 20, 700);
  asked.Build({.incident_edges = true, .edges_by_storage_id = true});

  EXPECT_EQ(asked.GetInnerEdgeId(700), 0U);
  EXPECT_EQ(asked.IncidentEdges(0).size(), 1U);
}

TEST(GraphView, SealingReportsTheSameStorageEdgeTwice) {
  // Each stored edge reaches a builder once, so the same storage id arriving
  // twice means the builder is wrong. Saying so when the view is sealed costs
  // nothing per edge; noticing it per insertion costs a lookup per edge.
  mg_graph::Graph<> graph(mg_graph::GraphType::kUndirectedGraph);
  graph.CreateNode(10);
  graph.CreateNode(20);
  graph.CreateEdge(10, 20, 700);
  graph.CreateEdge(20, 10, 700);

  EXPECT_THROW(graph.Build({.edges_by_storage_id = true}), mg_exception::LogicException);
}

TEST(GraphView, EveryEdgeOfAWeightedViewHasAWeight) {
  // The weight array used to grow only for edges given a weight, while the
  // read was bounds-checked against the edge count, so a view with one of each
  // read past the end. A view is weighted or it is not, like it is directed or
  // it is not, and in a weighted one every edge has a weight.
  mg_graph::Graph<> graph(mg_graph::GraphType::kUndirectedGraph, mg_graph::Weighted::kYes);
  graph.CreateNode(1);
  graph.CreateNode(2);
  graph.CreateNode(3);
  graph.CreateEdge(1, 2, std::nullopt, 2.5);
  graph.CreateEdge(2, 3);
  graph.Build();

  ASSERT_TRUE(graph.IsWeighted());
  EXPECT_DOUBLE_EQ(graph.GetWeight(0), 2.5);
  EXPECT_DOUBLE_EQ(graph.GetWeight(1), 1.0) << "an edge given no weight carries the default";
}

TEST(GraphView, AnUnweightedViewHasNoWeightToGive) {
  mg_graph::Graph<> graph(mg_graph::GraphType::kUndirectedGraph);
  graph.CreateNode(1);
  graph.CreateNode(2);
  graph.CreateEdge(1, 2);
  graph.Build();

  EXPECT_FALSE(graph.IsWeighted());
  EXPECT_THROW(graph.GetWeight(0), mg_exception::LogicException);
}

TEST(GraphView, WeightsStayWithTheirEdges) {
  const auto graph = mg_generate::BuildWeightedGraph(
      3, {{{0, 1}, 0.5}, {{1, 2}, 2.5}, {{0, 2}, 7.0}}, mg_graph::GraphType::kUndirectedGraph);
  ASSERT_TRUE(graph->IsWeighted());

  // Reached the way an algorithm reaches a weight: from an endpoint, through
  // the adjacency, to the edge id.
  for (const auto &neighbour : graph->Neighbours(0)) {
    const double expected = neighbour.node_id == 1 ? 0.5 : 7.0;
    EXPECT_DOUBLE_EQ(graph->GetWeight(neighbour.edge_id), expected);
  }
  for (const auto &neighbour : graph->Neighbours(2)) {
    const double expected = neighbour.node_id == 1 ? 2.5 : 7.0;
    EXPECT_DOUBLE_EQ(graph->GetWeight(neighbour.edge_id), expected);
  }
}

TEST(GraphView, EdgesBetweenNodesFindsEveryParallelEdgeInEitherOrder) {
  // Two edges join 0 and 1, one joins 1 and 2, and nothing joins 0 and 2.
  const auto graph = mg_generate::BuildGraph(3, {{0, 1}, {1, 2}, {0, 1}}, mg_graph::GraphType::kUndirectedGraph);

  auto between = [&graph](std::uint64_t first, std::uint64_t second) {
    auto ids = graph->GetEdgesBetweenNodes(first, second);
    std::ranges::sort(ids);
    return ids;
  };

  EXPECT_EQ(between(0, 1).size(), 2U);
  EXPECT_EQ(between(0, 1), between(1, 0)) << "the query is symmetric";
  EXPECT_EQ(between(1, 2).size(), 1U);
  EXPECT_TRUE(between(0, 2).empty());

  // The ids returned are the ids of edges that really join those two nodes.
  for (const auto edge_id : between(0, 1)) {
    const auto &edge = graph->Edges()[edge_id];
    EXPECT_EQ(std::minmax(edge.from, edge.to), std::make_pair(std::uint64_t{0}, std::uint64_t{1}));
  }
}

TEST(GraphView, EdgesBetweenNodesReportsASelfLoopOnce) {
  // An undirected self loop reaches the same adjacency list twice, so any
  // implementation that reads it off the adjacency has to collapse the pair.
  const auto graph = mg_generate::BuildGraph(2, {{0, 0}, {0, 1}}, mg_graph::GraphType::kUndirectedGraph);

  EXPECT_EQ(graph->GetEdgesBetweenNodes(0, 0).size(), 1U);
  EXPECT_EQ(graph->GetEdgesBetweenNodes(0, 1).size(), 1U);
}

TEST(GraphView, EdgesBetweenNodesWorksOnADirectedViewInEitherOrder) {
  // The query names two nodes, not a direction, so it answers the same either
  // way round even when the view keeps out and in adjacency apart.
  const auto graph = mg_generate::BuildGraph(3, {{0, 1}, {2, 1}}, mg_graph::GraphType::kDirectedGraph);

  EXPECT_EQ(graph->GetEdgesBetweenNodes(0, 1).size(), 1U);
  EXPECT_EQ(graph->GetEdgesBetweenNodes(1, 0).size(), 1U);
  EXPECT_EQ(graph->GetEdgesBetweenNodes(1, 2).size(), 1U);
  EXPECT_EQ(graph->GetEdgesBetweenNodes(2, 1).size(), 1U);
  EXPECT_TRUE(graph->GetEdgesBetweenNodes(0, 2).empty());
}

TEST(GraphView, AdjacencyIsSortedByNeighbourId) {
  // Edges arrive in whatever order storage iterates them. An algorithm that
  // wants to intersect or search two adjacency lists needs them ordered, and
  // every algorithm that does it itself pays for it again.
  const auto graph = mg_generate::BuildGraph(5,
                                             {{0, 4}, {0, 1}, {0, 3}, {0, 2}, {4, 1}, {4, 0}},
                                             mg_graph::GraphType::kUndirectedGraph,
                                             {.incident_edges = true});

  for (const auto &node : graph->Nodes()) {
    std::vector<std::uint64_t> ids;
    for (const auto &neighbour : graph->Neighbours(node.id)) ids.push_back(neighbour.node_id);
    EXPECT_TRUE(std::ranges::is_sorted(ids)) << "adjacency of node " << node.id << " is not sorted";
  }
}

TEST(GraphViewLifetime, SpansStayValidWhileTheViewIsUnmodified) {
  // The accessors hand out a view into the view's own arrays. Holding several
  // at once, and reading them after further reads, has to stay valid: an
  // algorithm walking two adjacency lists together does exactly this. Run
  // under the address sanitiser for the claim to mean anything.
  const auto graph =
      mg_generate::GenRandomGraph(200, 800, mg_graph::GraphType::kUndirectedGraph, {.incident_edges = true});

  std::vector<std::span<const mg_graph::Neighbour<>>> held;
  held.reserve(graph->Nodes().size());
  for (const auto &node : graph->Nodes()) held.push_back(graph->Neighbours(node.id));

  // Reading everything else in between, so any reallocation would be noticed.
  std::size_t total = 0;
  for (const auto &node : graph->Nodes()) {
    total += graph->GetEdgesBetweenNodes(node.id, node.id).size();
    total += graph->IncidentEdges(node.id).size();
  }

  std::size_t from_held = 0;
  for (const auto &span : held) {
    for (const auto &neighbour : span) from_held += neighbour.node_id + neighbour.edge_id;
  }

  std::size_t from_fresh = 0;
  for (const auto &node : graph->Nodes()) {
    for (const auto &neighbour : graph->Neighbours(node.id)) from_fresh += neighbour.node_id + neighbour.edge_id;
  }
  EXPECT_EQ(from_held, from_fresh) << "a held span read something different from a fresh one";
  EXPECT_EQ(total, graph->Edges().size() * 2) << "each undirected edge is incident to both endpoints";
}

TEST(GraphViewLifetime, AdjacencyIsCorrectAgainAfterAMutation) {
  // A mutation produces the arrays again, so a span taken before it is stale by
  // contract. What the view owes a caller is that a span taken after the
  // mutation describes the mutated graph.
  auto graph = mg_generate::BuildGraph(4, {{0, 1}, {1, 2}}, mg_graph::GraphType::kUndirectedGraph);
  ASSERT_EQ(graph->Neighbours(1).size(), 2U);

  graph->CreateEdge(1, 3);
  EXPECT_EQ(graph->Neighbours(1).size(), 3U);
  EXPECT_EQ(graph->Neighbours(3).size(), 1U);

  graph->EraseEdge(1, 2);
  EXPECT_EQ(graph->Neighbours(1).size(), 2U);
  EXPECT_TRUE(graph->Neighbours(2).empty());

  // And the order survives a mutation, which is what the edge lookup needs.
  std::vector<std::uint64_t> ids;
  for (const auto &neighbour : graph->Neighbours(1)) ids.push_back(neighbour.node_id);
  EXPECT_TRUE(std::ranges::is_sorted(ids));
}

TEST(GraphViewDegenerate, ReadingAnUnsealedViewIsRefused) {
  // A view that has been filled but not sealed has no adjacency to read. The
  // one thing it must not do is answer "no neighbours", because a graph with
  // edges reporting none is a wrong answer nothing reports.
  mg_graph::Graph<> graph(mg_graph::GraphType::kUndirectedGraph);
  graph.CreateNode(1);
  graph.CreateNode(2);
  graph.CreateEdge(1, 2);

  EXPECT_THROW(graph.Neighbours(0), mg_exception::LogicException);
  EXPECT_THROW(graph.InNeighbours(0), mg_exception::LogicException);
  EXPECT_THROW(graph.IncidentEdges(0), mg_exception::LogicException);
  EXPECT_THROW(graph.GetEdgesBetweenNodes(0, 1), mg_exception::LogicException);

  graph.Build();
  EXPECT_EQ(graph.Neighbours(0).size(), 1U);
  EXPECT_EQ(graph.GetEdgesBetweenNodes(0, 1).size(), 1U);
}

TEST(GraphViewDegenerate, EmptyGraph) {
  const auto graph = mg_generate::BuildGraph(0, {}, mg_graph::GraphType::kUndirectedGraph);

  EXPECT_TRUE(graph->Empty());
  EXPECT_TRUE(graph->Nodes().empty());
  EXPECT_TRUE(graph->Edges().empty());
  EXPECT_TRUE(graph->GetEdgesBetweenNodes(0, 0).empty()) << "no node exists, so nothing joins anything";
}

TEST(GraphViewBounds, RefusesMoreNodesThanItsIndexCanCount) {
  // The view numbers its own nodes and edges in whatever type it was asked to
  // use. A graph with more of either than that type can count cannot be
  // numbered, and the numbers would silently start again from zero, so the
  // builder is told instead. An index a byte wide makes the bound reachable in
  // a test; the same arithmetic governs the wider ones.
  mg_graph::Graph<std::uint8_t> graph(mg_graph::GraphType::kUndirectedGraph);
  for (std::uint64_t id = 0; id < 255; ++id) {
    EXPECT_TRUE(graph.CreateNode(id).has_value()) << "node " << id << " should fit";
  }
  EXPECT_THROW(graph.CreateNode(255), mg_exception::OutOfRangeException);
}

TEST(GraphViewBounds, RefusesMoreEdgesThanItsIndexCanCount) {
  mg_graph::Graph<std::uint8_t> graph(mg_graph::GraphType::kUndirectedGraph);
  graph.CreateNode(0);
  graph.CreateNode(1);
  for (std::uint64_t edge = 0; edge < 255; ++edge) {
    graph.CreateEdge(0, 1, edge);
  }
  EXPECT_THROW(graph.CreateEdge(0, 1, 255), mg_exception::OutOfRangeException);
}

TEST(GraphViewDegenerate, NodesWithoutEdges) {
  const auto graph = mg_generate::BuildGraph(3, {}, mg_graph::GraphType::kUndirectedGraph, {.incident_edges = true});

  for (const auto &node : graph->Nodes()) {
    EXPECT_TRUE(graph->Neighbours(node.id).empty());
    EXPECT_TRUE(graph->InNeighbours(node.id).empty());
    EXPECT_TRUE(graph->IncidentEdges(node.id).empty());
  }
}

TEST(GraphViewDegenerate, AdjacencyOfTheFirstAndLastNode) {
  // The first and last node are where an offset array is read at its ends.
  const auto graph = mg_generate::BuildGraph(3, {{0, 1}, {1, 2}, {2, 0}}, mg_graph::GraphType::kUndirectedGraph);

  EXPECT_EQ(graph->Neighbours(0).size(), 2U);
  EXPECT_EQ(graph->Neighbours(2).size(), 2U);
  EXPECT_THROW(graph->Neighbours(3), mg_exception::InvalidIDException);
  EXPECT_THROW(graph->InNeighbours(3), mg_exception::InvalidIDException);
  EXPECT_THROW(graph->IncidentEdges(3), mg_exception::InvalidIDException);
}

TEST(GraphViewDegenerate, ErasingAnEdgeThatIsNotThere) {
  auto graph = mg_generate::BuildGraph(3, {{0, 1}}, mg_graph::GraphType::kUndirectedGraph);

  graph->EraseEdge(1, 2);
  EXPECT_EQ(graph->Neighbours(0).size(), 1U);

  graph->EraseEdge(0, 1);
  EXPECT_TRUE(graph->Neighbours(0).empty());

  // Erasing it again finds nothing to erase and leaves the view alone.
  graph->EraseEdge(0, 1);
  EXPECT_TRUE(graph->Neighbours(0).empty());
  EXPECT_TRUE(graph->GetEdgesBetweenNodes(0, 1).empty());
}

TEST(GraphViewDegenerate, SelfLoopAppearsInItsOwnAdjacency) {
  const auto graph = mg_generate::BuildGraph(2, {{0, 0}, {0, 1}}, mg_graph::GraphType::kUndirectedGraph);

  // An undirected self loop reaches node 0 from both ends, so it is in that
  // adjacency twice, and node 1 once.
  EXPECT_EQ(graph->Neighbours(0).size(), 3U);
  EXPECT_EQ(graph->Neighbours(1).size(), 1U);
}

/// Two procedures can run at once, each building its own view, and one view can
/// be read by several threads. Neither may mutate anything shared, which is why
/// the view is sealed by its builder rather than finished lazily on first read.
/// Run this under the thread sanitiser for the claim to mean anything.
TEST(GraphViewConcurrency, OneSealedViewIsSafeToReadFromManyThreads) {
  const auto graph = mg_generate::GenRandomGraph(400, 2000, mg_graph::GraphType::kUndirectedGraph);

  std::size_t expected = 0;
  for (const auto &node : graph->Nodes()) expected += graph->Neighbours(node.id).size();

  constexpr int kReaders = 8;
  std::vector<std::size_t> seen(kReaders, 0);
  std::vector<std::thread> readers;
  readers.reserve(kReaders);
  for (int reader = 0; reader < kReaders; ++reader) {
    readers.emplace_back([&graph, &seen, reader] {
      std::size_t total = 0;
      for (const auto &node : graph->Nodes()) {
        total += graph->Neighbours(node.id).size();
        for (const auto &neighbour : graph->Neighbours(node.id)) {
          total += graph->GetEdgesBetweenNodes(node.id, neighbour.node_id).empty() ? 1 : 0;
          total += graph->GetMemgraphNodeId(node.id) == node.id ? 0 : 1;
        }
      }
      seen[reader] = total;
    });
  }
  for (auto &reader : readers) reader.join();

  for (int reader = 0; reader < kReaders; ++reader) {
    EXPECT_EQ(seen[reader], expected) << "reader " << reader << " saw a different graph";
  }
}

TEST(GraphViewConcurrency, ViewsBuiltConcurrentlyAgree) {
  constexpr int kBuilders = 8;
  std::vector<std::size_t> degree_sums(kBuilders, 0);
  std::vector<std::thread> builders;
  builders.reserve(kBuilders);
  for (int builder = 0; builder < kBuilders; ++builder) {
    builders.emplace_back([&degree_sums, builder] {
      const auto graph =
          mg_generate::BuildGraph(5, {{0, 1}, {1, 2}, {2, 3}, {3, 4}, {4, 0}}, mg_graph::GraphType::kUndirectedGraph);
      std::size_t total = 0;
      for (const auto &node : graph->Nodes()) total += graph->Neighbours(node.id).size();
      degree_sums[builder] = total;
    });
  }
  for (auto &builder : builders) builder.join();

  for (const auto sum : degree_sums) EXPECT_EQ(sum, 10U);
}

}  // namespace
