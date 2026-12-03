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

#include "connectivity.hpp"

#include <limits>

namespace connectivity_alg {

std::vector<std::uint64_t> GetWeaklyConnectedComponents(const mg_graph::GraphView<> &graph) {
  static constexpr auto kUnassigned = std::numeric_limits<std::uint64_t>::max();

  const auto node_count = graph.Nodes().size();
  std::vector<std::uint64_t> component_of(node_count, kUnassigned);
  std::vector<std::uint64_t> frontier;

  std::uint64_t next_component = 0;
  for (const auto &node : graph.Nodes()) {
    if (component_of[node.id] != kUnassigned) continue;

    component_of[node.id] = next_component;
    frontier.push_back(node.id);
    while (!frontier.empty()) {
      const auto current = frontier.back();
      frontier.pop_back();
      for (const auto &neighbour : graph.Neighbours(current)) {
        if (component_of[neighbour.node_id] != kUnassigned) continue;
        component_of[neighbour.node_id] = next_component;
        frontier.push_back(neighbour.node_id);
      }
    }
    ++next_component;
  }
  return component_of;
}

}  // namespace connectivity_alg
