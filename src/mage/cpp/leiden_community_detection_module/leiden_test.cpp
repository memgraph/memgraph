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

/// Leiden community detection over the graph view.
///
/// The kernel takes the view, so these need no database. A heuristic cannot be
/// asked for a particular partition, so what is asserted is what must hold of
/// any answer it gives, and that it gives the same one twice.

#include <cstdint>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <vector>

#include <gtest/gtest.h>
#include <mg_generate.hpp>
#include <mg_graph.hpp>

#include "algorithm/leiden.hpp"

namespace {

constexpr double kGamma = 1.0;
constexpr double kTheta = 0.01;
constexpr double kResolution = 0.01;
constexpr std::uint64_t kUnlimitedIterations = -1;

/// The community each node ends in, which is the last level of its hierarchy.
std::vector<std::uint64_t> FinalCommunities(const std::vector<std::vector<std::uint64_t>> &hierarchy) {
  std::vector<std::uint64_t> communities;
  communities.reserve(hierarchy.size());
  for (const auto &levels : hierarchy) communities.push_back(levels.back());
  return communities;
}

/// Two groups of five, joined by a single edge: any sensible partition keeps
/// the groups apart, and every partition must at least assign every node.
std::unique_ptr<mg_graph::Graph<>> TwoGroups() {
  return mg_generate::BuildGraph(
      10,
      {{0, 1}, {0, 2}, {0, 3}, {0, 4}, {1, 2}, {1, 3}, {1, 4}, {2, 3}, {2, 4}, {3, 4}, {5, 6},
       {5, 7}, {5, 8}, {5, 9}, {6, 7}, {6, 8}, {6, 9}, {7, 8}, {7, 9}, {8, 9}, {4, 5}},
      mg_graph::GraphType::kUndirectedGraph);
}

TEST(Leiden, EveryNodeGetsACommunity) {
  const auto graph = TwoGroups();
  const auto hierarchy = leiden_alg::GetCommunities(*graph, kGamma, kTheta, kResolution, kUnlimitedIterations);

  ASSERT_EQ(hierarchy.size(), graph->Nodes().size());
  for (const auto &levels : hierarchy) EXPECT_FALSE(levels.empty()) << "a node with no community in its hierarchy";
}

constexpr std::uint64_t kPlantedGroups = 5;
constexpr std::uint64_t kPlantedPerGroup = 100;

/// Groups of nodes joined densely inside and sparsely between, so that the
/// grouping is the answer the algorithm should find. The generator is seeded,
/// so one call gives one graph.
///
/// Recovering this needs more than one pass: the groups are far too large for
/// a single round of local moving to assemble, so the algorithm has to
/// aggregate and work on the aggregated graph.
std::unique_ptr<mg_graph::Graph<>> PlantedPartition(double weight, double chance_together = 0.16, unsigned seed = 7,
                                                    std::uint64_t groups = kPlantedGroups,
                                                    std::uint64_t per_group = kPlantedPerGroup) {
  std::mt19937 rng(seed);
  std::uniform_real_distribution<double> coin(0.0, 1.0);
  const auto nodes = groups * per_group;

  std::vector<std::pair<std::pair<std::uint64_t, std::uint64_t>, double>> edges;
  for (std::uint64_t u = 0; u < nodes; ++u) {
    for (std::uint64_t v = u + 1; v < nodes; ++v) {
      const bool together = u / per_group == v / per_group;
      if (coin(rng) < (together ? chance_together : chance_together / 20.0)) edges.push_back({{u, v}, weight});
    }
  }
  return mg_generate::BuildWeightedGraph(nodes, edges, mg_graph::GraphType::kUndirectedGraph);
}

/// The group each node was planted in.
std::vector<std::uint64_t> PlantedTruth() {
  std::vector<std::uint64_t> truth(kPlantedGroups * kPlantedPerGroup);
  for (std::uint64_t i = 0; i < truth.size(); ++i) truth[i] = i / kPlantedPerGroup;
  return truth;
}

/// Whether two labellings group the nodes identically, whatever labels they use.
bool SameGrouping(const std::vector<std::uint64_t> &left, const std::vector<std::uint64_t> &right) {
  if (left.size() != right.size()) return false;
  std::map<std::uint64_t, std::uint64_t> left_to_right;
  std::map<std::uint64_t, std::uint64_t> right_to_left;
  for (std::size_t i = 0; i < left.size(); ++i) {
    const auto [l, l_fresh] = left_to_right.try_emplace(left[i], right[i]);
    const auto [r, r_fresh] = right_to_left.try_emplace(right[i], left[i]);
    if (l->second != right[i] || r->second != left[i]) return false;
  }
  return true;
}

/// Newman modularity of a partition, which is how well the partition explains
/// where the edges are: the share of edges falling inside communities, less the
/// share a graph with the same degrees would put there by chance.
double Modularity(const mg_graph::GraphView<> &graph, const std::vector<std::uint64_t> &community) {
  const auto edge_count = static_cast<double>(graph.Edges().size());
  if (edge_count == 0.0) return 0.0;

  std::map<std::uint64_t, double> inside;
  std::map<std::uint64_t, double> degree;
  for (const auto &node : graph.Nodes()) {
    degree[community[node.id]] += static_cast<double>(graph.Neighbours(node.id).size());
  }
  for (const auto &edge : graph.Edges()) {
    if (community[edge.from] == community[edge.to]) inside[community[edge.from]] += 1.0;
  }

  double quality = 0.0;
  for (const auto &[group, total_degree] : degree) {
    const auto share = total_degree / (2.0 * edge_count);
    quality += (inside.contains(group) ? inside.at(group) : 0.0) / edge_count - share * share;
  }
  return quality;
}

TEST(Leiden, APlantedPartitionIsExplainedAsWellAsTheGroupingThatBuiltIt) {
  // Modularity says how much of the edge placement a partition accounts for, so
  // the grouping the graph was built from sets the standard: an implementation
  // that reaches it has found structure as good as what is there. Falling well
  // short of it means communities were split apart or run together, which the
  // count of communities alone would not reveal.
  const auto graph = PlantedPartition(1.0);
  const auto truth = PlantedTruth();

  const auto hierarchy = leiden_alg::GetCommunities(*graph, kGamma, kTheta, kResolution, kUnlimitedIterations);

  const auto found = Modularity(*graph, FinalCommunities(hierarchy));
  const auto planted = Modularity(*graph, truth);
  EXPECT_GE(found, planted - 0.02) << "the partition explains the edges far worse than the planting does: " << found
                                   << " against " << planted;
}

TEST(Leiden, GroupsStillStandOutWhenTheyAreOnlyThinlyJoinedInside) {
  // Groups sparse enough that the quality function has to weigh a community by
  // what its nodes stand for. Recovering them is no longer automatic, so the
  // standard is explaining the edges nearly as well as the planting does
  // rather than reproducing it, and a partition that falls much further short
  // than this has collapsed groups together or broken them up.
  constexpr double kThinlyJoined = 0.08;
  constexpr double kShortfallAllowed = 0.10;

  for (const unsigned seed : {7U, 11U, 17U}) {
    const auto graph = PlantedPartition(1.0, kThinlyJoined, seed);
    const auto hierarchy = leiden_alg::GetCommunities(*graph, kGamma, kTheta, kResolution, kUnlimitedIterations);

    const auto found = Modularity(*graph, FinalCommunities(hierarchy));
    const auto planted = Modularity(*graph, PlantedTruth());
    EXPECT_GE(found, planted - kShortfallAllowed)
        << "on the graph grown from seed " << seed << " the partition explains the edges far worse than the "
        << "planting does: " << found << " against " << planted;
  }
}

TEST(Leiden, GroupsJoinedDenselyInsideAreRecoveredExactly) {
  // A planted partition is the one case where the right answer is known, and
  // these groups are separated far enough that any correct implementation
  // finds them. Each group is larger than one round of local moving can
  // assemble, so this only passes if the aggregated graph carries the weight
  // of the edges it stands for.
  const auto graph = PlantedPartition(1.0);

  const auto hierarchy = leiden_alg::GetCommunities(*graph, kGamma, kTheta, kResolution, kUnlimitedIterations);

  EXPECT_TRUE(SameGrouping(FinalCommunities(hierarchy), PlantedTruth())) << "the planted groups were not recovered";
}

TEST(Leiden, GroupsAreRecoveredWithinAFewPasses) {
  // Each pass either improves the partition or leaves it alone, so a planted
  // partition this well separated is assembled in a handful of passes. Asking
  // for a few and getting the groups back is what rules out a quality function
  // that moves nodes back and forth without settling.
  constexpr std::uint64_t kAFewPasses = 10;
  const auto graph = PlantedPartition(1.0);

  const auto hierarchy = leiden_alg::GetCommunities(*graph, kGamma, kTheta, kResolution, kAFewPasses);

  EXPECT_TRUE(SameGrouping(FinalCommunities(hierarchy), PlantedTruth()))
      << "the planted groups were not recovered within " << kAFewPasses << " passes";
}

TEST(Leiden, TheUnitEdgeWeightIsMeasuredInDoesNotChangeTheCommunities) {
  // Scaling every edge weight by one constant describes the same graph in a
  // different unit, so it cannot change which nodes belong together. The
  // quality function compares an edge weight against a penalty, and both sides
  // have to scale with the weights for that comparison to mean the same thing.
  // Scaling down matters as much as scaling up: it is what exposes a quantity
  // the algorithm compares against a fixed amount rather than against the
  // weights it was given.
  const auto in_grams = PlantedPartition(1.0);
  const auto expected =
      FinalCommunities(leiden_alg::GetCommunities(*in_grams, kGamma, kTheta, kResolution, kUnlimitedIterations));

  for (const double unit : {1000.0, 0.001}) {
    const auto rescaled = PlantedPartition(unit);
    const auto found = leiden_alg::GetCommunities(*rescaled, kGamma, kTheta, kResolution, kUnlimitedIterations);
    EXPECT_EQ(expected, FinalCommunities(found)) << "measuring every edge " << unit << " times heavier "
                                                 << "changed which nodes belong together";
  }
}

/// The community each node is in at one level of its hierarchy. A node whose
/// hierarchy is shorter than the level asked for has stopped moving, so it
/// stays where it last was.
std::vector<std::uint64_t> CommunitiesAtLevel(const std::vector<std::vector<std::uint64_t>> &hierarchy,
                                              std::size_t level) {
  std::vector<std::uint64_t> communities;
  communities.reserve(hierarchy.size());
  for (const auto &levels : hierarchy) communities.push_back(levels[std::min(level, levels.size() - 1)]);
  return communities;
}

TEST(Leiden, EachLevelExplainsTheEdgesAtLeastAsWellAsTheOneBefore) {
  // Every pass merges communities that belong together, so each level accounts
  // for the edges at least as well as the level under it. A level that
  // explains them worse means the pass that produced it took a step backwards,
  // and since the last level is the one reported, the answer a reader gets is
  // then worse than one the algorithm already had.
  constexpr double kNoiseAllowed = 1e-6;

  for (const double chance_together : {0.04, 0.08, 0.16}) {
    for (const unsigned seed : {7U, 11U}) {
      const auto graph = PlantedPartition(1.0, chance_together, seed);
      const auto hierarchy = leiden_alg::GetCommunities(*graph, kGamma, kTheta, kResolution, kUnlimitedIterations);

      std::size_t depth = 0;
      for (const auto &levels : hierarchy) depth = std::max(depth, levels.size());

      for (std::size_t level = 1; level < depth; ++level) {
        const auto under = Modularity(*graph, CommunitiesAtLevel(hierarchy, level - 1));
        const auto over = Modularity(*graph, CommunitiesAtLevel(hierarchy, level));
        EXPECT_GE(over, under - kNoiseAllowed)
            << "on the graph grown from seed " << seed << " with groups joined at " << chance_together << ", level "
            << level << " explains the edges worse than level " << (level - 1) << ": " << over << " against " << under;
      }
    }
  }
}

TEST(Leiden, AnswersAGraphThatTakesManyPassesToSettle) {
  // Sparse groups, numerous enough that the graph is still being shrunk after
  // several passes. Each pass renumbers the communities, and the numbering is
  // asked about both by community and by node; a partition handed straight on
  // from one pass holds one community per community rather than one per node,
  // so the two counts part company and only a graph that goes this deep tells
  // the difference.
  for (const unsigned seed : {1U, 2U, 3U, 4U, 5U}) {
    const auto graph = PlantedPartition(1.0, 0.02, seed, 10, 500);
    const auto hierarchy = leiden_alg::GetCommunities(*graph, kGamma, kTheta, kResolution, kUnlimitedIterations);

    ASSERT_EQ(hierarchy.size(), graph->Nodes().size()) << "seed " << seed;
    for (const auto &levels : hierarchy) {
      EXPECT_FALSE(levels.empty()) << "a node with no community in its hierarchy, seed " << seed;
    }
  }
}

TEST(Leiden, TheResolutionParameterHasNoBearingOnTheAnswer) {
  // The algorithm is tuned by the resolution gamma and the randomness theta,
  // and this third argument reaches nothing that decides a partition. It is
  // asserted rather than left implicit because a reader passing it is entitled
  // to know it does nothing, and because giving it back a meaning has to be a
  // decision rather than an accident: the only one it ever had was a fixed
  // amount an improvement had to beat, which depends on the unit edge weights
  // are measured in.
  const auto graph = PlantedPartition(1.0);
  const auto expected =
      FinalCommunities(leiden_alg::GetCommunities(*graph, kGamma, kTheta, kResolution, kUnlimitedIterations));

  for (const double resolution : {0.0, 1.0, 1e6}) {
    const auto found = leiden_alg::GetCommunities(*graph, kGamma, kTheta, resolution, kUnlimitedIterations);
    EXPECT_EQ(expected, FinalCommunities(found)) << "a resolution_parameter of " << resolution << " changed the answer";
  }
}

TEST(Leiden, TheSameGraphGivesTheSameAnswerTwice) {
  // A reader cannot act on a community assignment that changes between calls,
  // and nothing about the graph changed between these two. The graph has to be
  // big enough for the order nodes are visited in to matter: on a pair of
  // cliques every order converges to the same answer, which would make this
  // pass whatever the algorithm did with its randomness.
  const auto graph = mg_generate::GenRandomGraph(200, 600);

  const auto first = leiden_alg::GetCommunities(*graph, kGamma, kTheta, kResolution, kUnlimitedIterations);
  const auto second = leiden_alg::GetCommunities(*graph, kGamma, kTheta, kResolution, kUnlimitedIterations);

  EXPECT_EQ(FinalCommunities(first), FinalCommunities(second));
}

}  // namespace
