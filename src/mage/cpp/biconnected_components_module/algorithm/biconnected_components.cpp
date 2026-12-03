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

#include "biconnected_components.hpp"

bcc_utility::NodeState::NodeState(std::uint64_t number_of_nodes) {
  visited.reserve(number_of_nodes);
  discovery.reserve(number_of_nodes);
  low_link.reserve(number_of_nodes);
}

void bcc_utility::NodeState::Update(std::uint64_t node_id) {
  counter++;
  visited[node_id] = true;
  discovery[node_id] = counter;
  low_link[node_id] = counter;
}

/// One node's position in the search: which of its neighbours have been tried,
/// how many children it has descended into, and the child it is waiting on.
namespace {
struct Frame {
  std::uint64_t node_id;
  std::uint64_t parent_id;
  std::size_t next_neighbour = 0;
  std::uint64_t child_count = 0;
  std::uint64_t pending_child = 0;
  std::uint64_t pending_child_edge = 0;
  bool waiting_on_child = false;
};

/// Everything the search does for a node once the child it descended into has
/// finished: carry the child's low link up, and if the child could not reach
/// past this node, close off a component here.
void FinishChild(Frame &frame, bcc_utility::NodeState *state, std::stack<mg_graph::Edge<>> *edge_stack,
                 std::vector<std::vector<mg_graph::Edge<>>> *bcc_edges,
                 std::vector<std::unordered_set<std::uint64_t>> *bcc_nodes,
                 std::unordered_set<std::uint64_t> &articulation_points) {
  const auto node_id = frame.node_id;
  const auto child = frame.pending_child;
  const auto root = node_id == frame.parent_id;

  state->low_link[node_id] = std::min(state->low_link[node_id], state->low_link[child]);

  if (((root && frame.child_count > 1) ||  // special case for root
       (!root && state->low_link[child] >= state->discovery[node_id])) &&
      !edge_stack->empty()) {
    articulation_points.insert(node_id);

    bcc_edges->emplace_back();
    bcc_nodes->emplace_back();
    while (edge_stack->top().id != frame.pending_child_edge) {
      bcc_edges->back().push_back(edge_stack->top());
      bcc_nodes->back().insert(edge_stack->top().from);
      bcc_nodes->back().insert(edge_stack->top().to);
      edge_stack->pop();
    }
    bcc_edges->back().push_back(edge_stack->top());
    bcc_nodes->back().insert(edge_stack->top().from);
    bcc_nodes->back().insert(edge_stack->top().to);
    edge_stack->pop();
  }
  frame.waiting_on_child = false;
}
}  // namespace

/// Depth-first search over an explicit stack. The depth of this search is the
/// depth of the graph, which on a path is its length, so holding it in call
/// frames puts a limit on the size of graph the procedure survives.
void bcc_utility::BccDFS(std::uint64_t node_id, std::uint64_t parent_id, bcc_utility::NodeState *state,
                         std::stack<mg_graph::Edge<>> *edge_stack,
                         std::vector<std::vector<mg_graph::Edge<>>> *bcc_edges,
                         std::vector<std::unordered_set<std::uint64_t>> *bcc_nodes, const mg_graph::GraphView<> &graph,
                         std::unordered_set<std::uint64_t> &articulation_points) {
  std::vector<Frame> frames;
  state->Update(node_id);
  frames.push_back({.node_id = node_id, .parent_id = parent_id});

  while (!frames.empty()) {
    if (frames.back().waiting_on_child) {
      FinishChild(frames.back(), state, edge_stack, bcc_edges, bcc_nodes, articulation_points);
    }

    const auto current = frames.back().node_id;
    const auto parent = frames.back().parent_id;
    const auto adjacency = graph.Neighbours(current);
    bool descended = false;

    while (frames.back().next_neighbour < adjacency.size()) {
      const auto &neighbour = adjacency[frames.back().next_neighbour++];
      const auto next_id = neighbour.node_id;
      const auto &edge = graph.GetEdge(neighbour.edge_id);

      if (state->visited[next_id]) {
        if (next_id != parent) {
          state->low_link[current] = std::min(state->low_link[current], state->discovery[next_id]);
          if (state->discovery[next_id] < state->discovery[current]) edge_stack->push(edge);
        }
        continue;
      }

      ++frames.back().child_count;
      edge_stack->push(edge);
      frames.back().pending_child = next_id;
      frames.back().pending_child_edge = edge.id;
      frames.back().waiting_on_child = true;

      state->Update(next_id);
      frames.push_back({.node_id = next_id, .parent_id = current});
      descended = true;
      break;
    }

    if (!descended) frames.pop_back();
  }
}

std::vector<std::vector<mg_graph::Edge<>>> bcc_algorithm::GetBiconnectedComponents(
    const mg_graph::GraphView<> &graph, std::unordered_set<std::uint64_t> &articulation_points,
    std::vector<std::unordered_set<std::uint64_t>> &bcc_nodes) {
  auto number_of_nodes = graph.Nodes().size();
  bcc_utility::NodeState state(number_of_nodes);

  std::vector<std::vector<mg_graph::Edge<>>> bcc_edges;
  std::stack<mg_graph::Edge<>> edge_stack;

  for (const auto &node : graph.Nodes()) {
    if (state.visited[node.id]) continue;

    BccDFS(node.id, node.id, &state, &edge_stack, &bcc_edges, &bcc_nodes, graph, articulation_points);

    // Any edges left on stack form a BCC
    if (!edge_stack.empty()) {
      bcc_edges.emplace_back();
      bcc_nodes.emplace_back();
      while (!edge_stack.empty()) {
        bcc_edges.back().push_back(edge_stack.top());
        bcc_nodes.back().insert(edge_stack.top().from);
        bcc_nodes.back().insert(edge_stack.top().to);
        edge_stack.pop();
      }
    }
  }

  return bcc_edges;
}
