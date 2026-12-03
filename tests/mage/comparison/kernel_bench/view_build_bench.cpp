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

// Builds one large view the way a builder does, so the build can be put under
// heaptrack. No Memgraph: mg_generate drives CreateNode and CreateEdge exactly
// as mg_utils does when it reads the graph through the query module API.

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <utility>
#include <vector>

#include <mg_generate.hpp>
#include <mg_graph.hpp>

int main(int argc, char **argv) {
  const std::size_t nodes = argc > 1 ? std::strtoul(argv[1], nullptr, 10) : 100000;
  const std::size_t edges = argc > 2 ? std::strtoul(argv[2], nullptr, 10) : 500000;

  std::mt19937 rng(11);
  std::uniform_int_distribution<std::uint64_t> pick(0, nodes - 1);
  std::vector<std::pair<std::uint64_t, std::uint64_t>> edge_list;
  edge_list.reserve(edges);
  for (std::size_t i = 0; i < edges; ++i) edge_list.emplace_back(pick(rng), pick(rng));

  const auto started = std::chrono::steady_clock::now();
  const auto graph = mg_generate::BuildGraph(nodes, edge_list, mg_graph::GraphType::kUndirectedGraph);
  const auto elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count();

  std::size_t degree_sum = 0;
  for (const auto &node : graph->Nodes()) degree_sum += graph->Neighbours(node.id).size();
  std::printf("built %zu nodes, %zu edges in %.3fs; degree sum %zu\n",
              graph->Nodes().size(),
              graph->Edges().size(),
              elapsed,
              degree_sum);
  return 0;
}
