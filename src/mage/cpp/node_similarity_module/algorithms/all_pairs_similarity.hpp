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

/// Similarity between every pair of nodes, over the graph view's adjacency.
///
/// The view's adjacency is already ordered, so the neighbours two nodes share
/// can be counted by walking both lists once, without building a set for
/// either, and without a structure recording which pairs have been visited:
/// taking only pairs with `first < second` visits each once by construction.

#pragma once

#include <cstdint>
#include <span>
#include <vector>

#include <mg_graph.hpp>

namespace node_similarity_alg {

/// How much two nodes' neighbourhoods agree, counted over the nodes they share.
/// Jaccard divides that count by the nodes in either neighbourhood; overlap
/// divides it by the smaller of the two, so one neighbourhood contained in the
/// other scores one.
enum class Similarity : std::uint8_t { kJaccard, kOverlap };

struct SimilarPair {
  std::uint64_t first;
  std::uint64_t second;
  double similarity;
};

namespace detail {

/// Distinct neighbours of each node. Parallel edges put a neighbour in the
/// adjacency more than once, and a shared neighbour is shared once.
inline std::vector<std::uint64_t> DistinctDegrees(const mg_graph::GraphView<> &graph) {
  std::vector<std::uint64_t> degrees(graph.Nodes().size(), 0);
  for (const auto &node : graph.Nodes()) {
    std::uint64_t distinct = 0;
    std::uint64_t previous = 0;
    bool first = true;
    for (const auto &neighbour : graph.Neighbours(node.id)) {
      if (first || neighbour.node_id != previous) {
        ++distinct;
        previous = neighbour.node_id;
        first = false;
      }
    }
    degrees[node.id] = distinct;
  }
  return degrees;
}

/// Neighbours the two lists share, counted once each. Both are ordered by
/// neighbour id, so one walk settles it.
inline std::uint64_t SharedNeighbours(std::span<const mg_graph::Neighbour<>> left,
                                      std::span<const mg_graph::Neighbour<>> right) {
  std::uint64_t shared = 0;
  std::size_t first = 0;
  std::size_t second = 0;
  while (first < left.size() && second < right.size()) {
    const auto left_id = left[first].node_id;
    const auto right_id = right[second].node_id;
    if (left_id < right_id) {
      ++first;
    } else if (right_id < left_id) {
      ++second;
    } else {
      ++shared;
      while (first < left.size() && left[first].node_id == left_id) ++first;
      while (second < right.size() && right[second].node_id == right_id) ++second;
    }
  }
  return shared;
}

/// Keeps, for each node, the `top_k` partners it is most similar to, and drops
/// a pair only if neither endpoint counts the other among its own. Ties go to
/// the lower partner id, so the result does not depend on the order the pairs
/// were produced in.
///
/// A node selects only among partners it has some similarity with. Without
/// that, a node sharing nothing with anyone, which every pair scores zero for,
/// would still pull its lowest-numbered pairs into the result.
inline std::vector<SimilarPair> KeepTopK(std::vector<SimilarPair> pairs, std::size_t node_count, std::uint64_t top_k) {
  std::vector<std::vector<std::size_t>> by_node(node_count);
  for (std::size_t index = 0; index < pairs.size(); ++index) {
    if (pairs[index].similarity <= 0.0) continue;
    by_node[pairs[index].first].push_back(index);
    by_node[pairs[index].second].push_back(index);
  }

  std::vector<bool> keep(pairs.size(), false);
  for (std::uint64_t node = 0; node < node_count; ++node) {
    auto &candidates = by_node[node];
    const auto partner = [&pairs, node](std::size_t index) {
      return pairs[index].first == node ? pairs[index].second : pairs[index].first;
    };
    std::ranges::sort(candidates, [&pairs, &partner](std::size_t left, std::size_t right) {
      if (pairs[left].similarity != pairs[right].similarity) {
        return pairs[left].similarity > pairs[right].similarity;
      }
      return partner(left) < partner(right);
    });
    const auto kept = std::min<std::size_t>(candidates.size(), top_k);
    for (std::size_t rank = 0; rank < kept; ++rank) keep[candidates[rank]] = true;
  }

  std::vector<SimilarPair> result;
  for (std::size_t index = 0; index < pairs.size(); ++index) {
    if (keep[index]) result.push_back(pairs[index]);
  }
  return result;
}

}  // namespace detail

/// Every pair whose similarity is at least `cutoff`, keeping each node's
/// `top_k` best. Zero means no limit, for either: a cutoff of zero keeps
/// pairs with nothing in common.
inline std::vector<SimilarPair> AllPairsSimilarity(const mg_graph::GraphView<> &graph, Similarity mode, double cutoff,
                                                   std::uint64_t top_k) {
  const auto degrees = detail::DistinctDegrees(graph);
  const auto node_count = graph.Nodes().size();

  std::vector<SimilarPair> pairs;
  for (std::uint64_t first = 0; first < node_count; ++first) {
    const auto left = graph.Neighbours(first);
    for (std::uint64_t second = first + 1; second < node_count; ++second) {
      const auto shared = detail::SharedNeighbours(left, graph.Neighbours(second));
      double similarity = 0.0;
      if (shared != 0) {
        switch (mode) {
          case Similarity::kJaccard: {
            const auto united = degrees[first] + degrees[second] - shared;
            similarity = united == 0 ? 0.0 : static_cast<double>(shared) / static_cast<double>(united);
            break;
          }
          case Similarity::kOverlap: {
            const auto smaller = std::min(degrees[first], degrees[second]);
            similarity = smaller == 0 ? 0.0 : static_cast<double>(shared) / static_cast<double>(smaller);
            break;
          }
        }
      }
      if (similarity >= cutoff) pairs.push_back({first, second, similarity});
    }
  }
  if (top_k == 0) return pairs;
  return detail::KeepTopK(std::move(pairs), node_count, top_k);
}

}  // namespace node_similarity_alg
