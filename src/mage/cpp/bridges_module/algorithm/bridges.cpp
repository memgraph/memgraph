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

#include <algorithm>

#include <mg_traverse.hpp>

#include "bridges.hpp"

namespace bridges_util {

NodeState::NodeState(std::size_t number_of_nodes) {
  discovery.resize(number_of_nodes, 0);
  low_link.resize(number_of_nodes, 0);
}

void NodeState::Update(std::uint64_t node_id) {
  counter++;
  discovery[node_id] = counter;
  low_link[node_id] = counter;
}

/// What the walk reports, in bridge-finding terms: how early each node was
/// reached, and the earliest any node below it can reach back to.
///
/// An edge is a bridge when nothing below it reaches back past the node it
/// hangs from, and when it is the only edge joining the two: a second edge
/// between the same pair is a way back, so neither is a bridge.
struct BridgeFinder : mg_traverse::DepthFirstVisitor {
  NodeState *state;
  std::vector<mg_graph::Edge<>> *bridges;
  const mg_graph::GraphView<> *graph;

  void OnEnter(std::uint64_t node_id, std::uint64_t /*parent_id*/) { state->Update(node_id); }

  void OnSkip(std::uint64_t node_id, std::uint64_t parent_id, const mg_graph::Neighbour<> &neighbour) {
    if (neighbour.node_id == parent_id) return;
    state->low_link[node_id] = std::min(state->low_link[node_id], state->discovery[neighbour.node_id]);
  }

  void OnReturn(std::uint64_t node_id, const mg_graph::Neighbour<> &neighbour) {
    const auto child = neighbour.node_id;
    state->low_link[node_id] = std::min(state->low_link[node_id], state->low_link[child]);

    const auto &edge = graph->GetEdge(neighbour.edge_id);
    if (state->low_link[child] > state->discovery[node_id] &&
        graph->GetEdgesBetweenNodes(edge.from, edge.to).size() == 1) {
      bridges->push_back(edge);
    }
  }
};

}  // namespace bridges_util

namespace bridges_alg {

std::vector<mg_graph::Edge<>> GetBridges(const mg_graph::GraphView<> &graph) {
  bridges_util::NodeState state(graph.Nodes().size());
  std::vector<mg_graph::Edge<>> bridges;

  bridges_util::BridgeFinder finder{.state = &state, .bridges = &bridges, .graph = &graph};
  mg_traverse::DepthFirst(graph, finder);
  return bridges;
}

}  // namespace bridges_alg
