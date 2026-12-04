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

/// All-pairs similarity over the graph view.
///
/// Taking the view rather than the database's own graph is what makes these
/// tests possible at all: the kernel needs adjacency, and the view already has
/// it, ordered.

#include <algorithm>
#include <cstdint>
#include <map>
#include <vector>

#include <gtest/gtest.h>
#include <mg_generate.hpp>
#include <mg_graph.hpp>

#include "algorithms/all_pairs_similarity.hpp"

namespace {

using node_similarity_alg::Similarity;

/// Pairs keyed by endpoints, so a test can name the pair it means.
std::map<std::pair<std::uint64_t, std::uint64_t>, double> AsMap(
    const std::vector<node_similarity_alg::SimilarPair> &pairs) {
  std::map<std::pair<std::uint64_t, std::uint64_t>, double> out;
  for (const auto &pair : pairs) out[{pair.first, pair.second}] = pair.similarity;
  return out;
}

TEST(AllPairsSimilarity, JaccardOverSharedNeighbours) {
  // Nodes 0 and 1 both point at 3; 0 also points at 2. So they share one
  // neighbour out of the two between them: 1/2.
  const auto graph = mg_generate::BuildGraph(4, {{0, 2}, {0, 3}, {1, 3}}, mg_graph::GraphType::kDirectedGraph);

  const auto pairs = node_similarity_alg::AllPairsSimilarity(*graph, Similarity::kJaccard, 0.0, 0);
  const auto similarity = AsMap(pairs);

  ASSERT_TRUE(similarity.contains({0, 1}));
  EXPECT_DOUBLE_EQ(similarity.at({0, 1}), 0.5);
}

TEST(AllPairsSimilarity, ZeroCutoffKeepsPairsWithNothingInCommon) {
  // What the procedure has always returned: every unordered pair, including the
  // ones that share no neighbour. A node count of n gives n(n-1)/2 of them.
  const auto graph = mg_generate::BuildGraph(4, {{0, 2}, {0, 3}, {1, 3}}, mg_graph::GraphType::kDirectedGraph);

  const auto pairs = node_similarity_alg::AllPairsSimilarity(*graph, Similarity::kJaccard, 0.0, 0);

  EXPECT_EQ(pairs.size(), 6U);
  EXPECT_EQ(std::ranges::count_if(pairs, [](const auto &pair) { return pair.similarity == 0.0; }), 5);
}

TEST(AllPairsSimilarity, CutoffKeepsOnlyPairsAtOrAboveIt) {
  const auto graph = mg_generate::BuildGraph(4, {{0, 2}, {0, 3}, {1, 3}}, mg_graph::GraphType::kDirectedGraph);

  const auto kept = node_similarity_alg::AllPairsSimilarity(*graph, Similarity::kJaccard, 0.5, 0);
  ASSERT_EQ(kept.size(), 1U);
  EXPECT_EQ(kept.front().first, 0U);
  EXPECT_EQ(kept.front().second, 1U);
  EXPECT_DOUBLE_EQ(kept.front().similarity, 0.5);

  // The cutoff is inclusive, so one just above it drops the pair.
  EXPECT_TRUE(node_similarity_alg::AllPairsSimilarity(*graph, Similarity::kJaccard, 0.51, 0).empty());
}

TEST(AllPairsSimilarity, ParallelEdgesDoNotChangeSimilarity) {
  // A neighbour reached twice is one neighbour. Without this the shared count
  // and the degrees both inflate, and by different amounts.
  const auto plain = mg_generate::BuildGraph(4, {{0, 2}, {0, 3}, {1, 3}}, mg_graph::GraphType::kDirectedGraph);
  const auto doubled =
      mg_generate::BuildGraph(4, {{0, 2}, {0, 3}, {0, 3}, {1, 3}, {1, 3}}, mg_graph::GraphType::kDirectedGraph);

  const auto from_plain = AsMap(node_similarity_alg::AllPairsSimilarity(*plain, Similarity::kJaccard, 0.0, 0));
  const auto from_doubled = AsMap(node_similarity_alg::AllPairsSimilarity(*doubled, Similarity::kJaccard, 0.0, 0));

  EXPECT_EQ(from_plain, from_doubled);
}

TEST(AllPairsSimilarity, TopKKeepsEachNodesBestPartners) {
  // 0 and 1 point at the same three nodes, 2 at two of them, 3 at one.
  // Jaccard: (0,1)=1, (0,2)=(1,2)=2/3, (0,3)=(1,3)=1/3, (2,3)=1/2.
  // With k=1, a pair survives if either endpoint counts the other its best:
  // 0 and 1 choose each other, 2 chooses the lower of its tied best, and 3
  // chooses 2.
  const auto graph = mg_generate::BuildGraph(
      7, {{0, 4}, {0, 5}, {0, 6}, {1, 4}, {1, 5}, {1, 6}, {2, 4}, {2, 5}, {3, 4}}, mg_graph::GraphType::kDirectedGraph);

  const auto pairs = node_similarity_alg::AllPairsSimilarity(*graph, Similarity::kJaccard, 0.0, 1);
  std::vector<std::pair<std::uint64_t, std::uint64_t>> kept;
  kept.reserve(pairs.size());
  for (const auto &pair : pairs) kept.emplace_back(pair.first, pair.second);
  std::ranges::sort(kept);

  const std::vector<std::pair<std::uint64_t, std::uint64_t>> expected{{0, 1}, {0, 2}, {2, 3}};
  EXPECT_EQ(kept, expected);
}

}  // namespace
