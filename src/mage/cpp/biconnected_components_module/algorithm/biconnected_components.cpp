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

#include <limits>

#include <mg_traverse.hpp>

#include "biconnected_components.hpp"

bcc_utility::NodeState::NodeState(std::uint64_t number_of_nodes) {
  discovery.assign(number_of_nodes, 0);
  low_link.assign(number_of_nodes, 0);
}

void bcc_utility::NodeState::Update(std::uint64_t node_id) {
  counter++;
  discovery[node_id] = counter;
  low_link[node_id] = counter;
}

/// What the walk reports, in the terms this algorithm needs: how early each
/// node was reached, the earliest anything below it reaches back to, and a
/// stack of the edges seen on the way down.
///
/// A node closes off a component when a child of it cannot reach back past it.
/// The root is the exception: it closes one off only once it has more than one
/// child, since a root with a single child is not holding two pieces apart.
namespace {

struct ComponentFinder {
  bcc_utility::NodeState *state;
  std::stack<mg_graph::Edge<>> *edge_stack;
  std::vector<std::vector<mg_graph::Edge<>>> *bcc_edges;
  std::unordered_set<std::uint64_t> *articulation_points;
  std::vector<std::vector<std::uint64_t>> *bcc_nodes;
  const mg_graph::GraphView<> *graph;

  std::vector<std::uint64_t> children;
  std::vector<char> is_root;

  /// Which component each node was last put into, so a node joins the one being
  /// closed off at most once. Every edge of a component names both its ends, so
  /// without this each node would be named as many times as it has edges there.
  std::vector<std::uint64_t> in_component;

  void OnEnter(std::uint64_t node_id, std::uint64_t parent_id) {
    state->Update(node_id);
    is_root[node_id] = static_cast<char>(node_id == parent_id);
  }

  void OnSkip(std::uint64_t node_id, std::uint64_t parent_id, const mg_graph::Neighbour<> &neighbour) const {
    if (neighbour.node_id == parent_id) return;
    state->low_link[node_id] = std::min(state->low_link[node_id], state->discovery[neighbour.node_id]);
    if (state->discovery[neighbour.node_id] < state->discovery[node_id]) {
      edge_stack->push(graph->GetEdge(neighbour.edge_id));
    }
  }

  void OnDescend(std::uint64_t node_id, const mg_graph::Neighbour<> &neighbour) {
    ++children[node_id];
    edge_stack->push(graph->GetEdge(neighbour.edge_id));
  }

  void OnFinishComponent(std::uint64_t /*root*/) {
    if (edge_stack->empty()) return;
    bcc_edges->emplace_back();
    bcc_nodes->emplace_back();
    while (!edge_stack->empty()) Take();
  }

  void OnReturn(std::uint64_t node_id, const mg_graph::Neighbour<> &neighbour) {
    const auto child = neighbour.node_id;
    state->low_link[node_id] = std::min(state->low_link[node_id], state->low_link[child]);

    const bool root = is_root[node_id];
    const bool closes =
        (root && children[node_id] > 1) || (!root && state->low_link[child] >= state->discovery[node_id]);
    if (!closes || edge_stack->empty()) return;

    articulation_points->insert(node_id);
    bcc_edges->emplace_back();
    bcc_nodes->emplace_back();
    const auto boundary = neighbour.edge_id;
    while (edge_stack->top().id != boundary) {
      Take();
    }
    Take();
  }

 private:
  /// Puts a node in the component being closed off, unless it is there already.
  void Name(std::uint64_t node_id) {
    const auto component = bcc_nodes->size() - 1;
    if (in_component[node_id] == component) return;
    in_component[node_id] = component;
    bcc_nodes->back().push_back(node_id);
  }

  /// Moves the edge on top of the stack into the component being closed off.
  /// Not const: naming a node stamps which component it was last put into.
  void Take() {
    bcc_edges->back().push_back(edge_stack->top());
    Name(edge_stack->top().from);
    Name(edge_stack->top().to);
    edge_stack->pop();
  }
};

}  // namespace

std::vector<std::vector<mg_graph::Edge<>>> bcc_algorithm::GetBiconnectedComponents(
    const mg_graph::GraphView<> &graph, std::unordered_set<std::uint64_t> &articulation_points,
    std::vector<std::vector<std::uint64_t>> &bcc_nodes) {
  bcc_utility::NodeState state(graph.Nodes().size());
  std::vector<std::vector<mg_graph::Edge<>>> bcc_edges;
  std::stack<mg_graph::Edge<>> edge_stack;

  ComponentFinder finder{
      .state = &state,
      .edge_stack = &edge_stack,
      .bcc_edges = &bcc_edges,
      .articulation_points = &articulation_points,
      .bcc_nodes = &bcc_nodes,
      .graph = &graph,
      .children = std::vector<std::uint64_t>(graph.Nodes().size(), 0),
      .is_root = std::vector<char>(graph.Nodes().size(), 0),
      .in_component = std::vector<std::uint64_t>(graph.Nodes().size(), std::numeric_limits<std::uint64_t>::max())};
  mg_traverse::DepthFirst(graph, finder);
  return bcc_edges;
}
