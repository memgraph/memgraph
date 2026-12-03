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

#include "bridges.hpp"

namespace bridges_util {

NodeState::NodeState(std::size_t number_of_nodes) {
  visited.resize(number_of_nodes, false);
  discovery.resize(number_of_nodes, 0);
  low_link.resize(number_of_nodes, 0);
}

void NodeState::Update(std::uint64_t node_id) {
  counter++;
  visited[node_id] = true;
  discovery[node_id] = counter;
  low_link[node_id] = counter;
}

/// One node's position in the search: which of its neighbours have been tried,
/// and the child it is waiting on.
struct Frame {
  std::uint64_t node_id;
  std::uint64_t parent_id;
  std::size_t next_neighbour = 0;
  std::uint64_t pending_child = 0;
  std::uint64_t pending_child_edge = 0;
  bool waiting_on_child = false;
};

/// Depth-first search over an explicit stack. The depth of this search is the
/// depth of the graph, which on a path is its length, so holding it in call
/// frames puts a limit on the size of graph the procedure survives.
void BridgeDfs(std::uint64_t node_id, std::uint64_t parent_id, NodeState *state, std::vector<mg_graph::Edge<>> *bridges,
               const mg_graph::GraphView<> &graph) {
  std::vector<Frame> frames;
  state->Update(node_id);
  frames.push_back({.node_id = node_id, .parent_id = parent_id});

  while (!frames.empty()) {
    if (frames.back().waiting_on_child) {
      const auto current = frames.back().node_id;
      const auto child = frames.back().pending_child;
      state->low_link[current] = std::min(state->low_link[current], state->low_link[child]);

      // An edge is a bridge when the subtree below it cannot reach back past
      // this node, and when it is the only edge joining the two.
      const auto &edge = graph.GetEdge(frames.back().pending_child_edge);
      if (state->low_link[child] > state->discovery[current] &&
          graph.GetEdgesBetweenNodes(edge.from, edge.to).size() == 1) {
        bridges->push_back(edge);
      }
      frames.back().waiting_on_child = false;
    }

    const auto current = frames.back().node_id;
    const auto parent = frames.back().parent_id;
    const auto adjacency = graph.Neighbours(current);
    bool descended = false;

    while (frames.back().next_neighbour < adjacency.size()) {
      const auto &neighbour = adjacency[frames.back().next_neighbour++];
      const auto next_id = neighbour.node_id;

      if (state->visited[next_id]) {
        if (next_id != parent) {
          state->low_link[current] = std::min(state->low_link[current], state->discovery[next_id]);
        }
        continue;
      }

      frames.back().pending_child = next_id;
      frames.back().pending_child_edge = neighbour.edge_id;
      frames.back().waiting_on_child = true;

      state->Update(next_id);
      frames.push_back({.node_id = next_id, .parent_id = current});
      descended = true;
      break;
    }

    if (!descended) frames.pop_back();
  }
}

}  // namespace bridges_util

namespace bridges_alg {

std::vector<mg_graph::Edge<>> GetBridges(const mg_graph::GraphView<> &graph) {
  auto number_of_nodes = graph.Nodes().size();
  bridges_util::NodeState state(number_of_nodes);

  std::vector<mg_graph::Edge<>> bridges;
  for (const auto &node : graph.Nodes()) {
    if (!state.visited[node.id]) {
      bridges_util::BridgeDfs(node.id, node.id, &state, &bridges, graph);
    }
  }
  return bridges;
}

}  // namespace bridges_alg
