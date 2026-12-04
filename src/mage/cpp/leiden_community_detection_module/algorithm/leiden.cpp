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
#include <cmath>
#include <cstdint>
#include <deque>
#include <future>
#include <limits>
#include <memory>
#include <numeric>
#include <random>
#include <ranges>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <boost/container_hash/hash.hpp>
#include <boost/unordered/unordered_flat_set.hpp>

#include "data_structures/graph_view.hpp"
#include "leiden.hpp"

#include <random>
#include "leiden_utils/leiden_utils.hpp"

namespace leiden_alg {

namespace {
const double MAX_DOUBLE = std::numeric_limits<double>::max();

/// Moves each node to whichever neighbouring community it gains most by
/// joining, visiting nodes in a random order. Returns how many communities were
/// left empty, which is what decides whether the search has settled.
std::uint64_t MoveNodesFast(Partitions &partitions, const Graph &graph, double gamma, double resolution_parameter,
                            std::mt19937 &rng) {
  const auto community_count = partitions.communities.size();
  std::vector<double> edge_weights_per_community(community_count, 0.0);
  std::vector<char> visited(community_count, 0);
  std::vector<std::uint64_t> neighbor_communities(community_count, 0);
  std::uint64_t number_of_empty_communities = 0;

  // A community is penalised by its total node weight, not its member count:
  // after aggregation one node stands for however many were merged into it.
  std::vector<double> community_weight(community_count, 0.0);
  for (std::uint64_t community = 0; community < community_count; ++community) {
    for (const auto member : partitions.communities[community]) {
      community_weight[community] += graph.GetNodeWeight(member);
    }
  }

  // Nodes are numbered from zero, so a flag each says who is still waiting and
  // nothing needs looking up.
  std::vector<std::uint64_t> waiting;
  waiting.reserve(graph.Size());
  std::vector<char> is_waiting(graph.Size(), 1);
  for (std::uint64_t i = 0; i < graph.Size(); i++) {
    waiting.push_back(i);
  }
  std::shuffle(waiting.begin(), waiting.end(), rng);

  // A node rejoins the queue whenever a neighbour moves, so the queue keeps
  // growing as it is consumed. Dropping the consumed part once it is the larger
  // half holds the queue to about twice the graph, however often nodes rejoin.
  std::size_t next_in_line = 0;
  while (next_in_line < waiting.size()) {
    if (next_in_line > graph.Size() && next_in_line * 2 > waiting.size()) {
      waiting.erase(waiting.begin(), waiting.begin() + static_cast<std::ptrdiff_t>(next_in_line));
      next_in_line = 0;
    }
    auto node_id = waiting[next_in_line++];
    is_waiting[node_id] = 0;
    auto best_community = partitions.GetCommunityForNode(node_id);
    const auto current_community = best_community;

    std::uint64_t number_of_neighbor_communities = 0;

    for (const auto &[neighbor_id, weight] : graph.Neighbors(node_id)) {
      const auto community_id_of_neighbor = partitions.GetCommunityForNode(neighbor_id);
      if (!visited[community_id_of_neighbor]) {
        visited[community_id_of_neighbor] = 1;
        neighbor_communities[number_of_neighbor_communities++] = community_id_of_neighbor;
      }
      edge_weights_per_community[community_id_of_neighbor] += weight;
    }

    // What staying put is worth. The community it would leave behind does not
    // count the node itself.
    const auto node_weight = graph.GetNodeWeight(node_id);
    const auto current_delta = static_cast<double>(edge_weights_per_community[best_community]) -
                               gamma * node_weight * (community_weight[best_community] - node_weight);
    auto best_delta = current_delta;
    for (std::uint64_t i = 0; i < number_of_neighbor_communities; i++) {
      const auto community_id_of_neighbor = neighbor_communities[i];

      if (community_id_of_neighbor != best_community) {
        const auto delta = edge_weights_per_community[community_id_of_neighbor] -
                           gamma * node_weight * community_weight[community_id_of_neighbor];
        if (delta > best_delta) {
          best_delta = delta;
          best_community = community_id_of_neighbor;
        }
      }

      // Left clear for the next node, so neither array is ever walked whole.
      edge_weights_per_community[community_id_of_neighbor] = 0.0;
      visited[community_id_of_neighbor] = 0;
    }

    if (current_community != best_community) {
      auto &community = partitions.communities[partitions.GetCommunityForNode(node_id)];
      auto iterator = std::ranges::find(community, node_id);

      std::iter_swap(iterator, community.end() - 1);
      community.pop_back();
      if (community.empty()) {
        number_of_empty_communities++;
      }

      community_weight[current_community] -= node_weight;
      community_weight[best_community] += node_weight;
      partitions.communities[best_community].push_back(node_id);
      partitions.community_id[node_id] = best_community;

      for (const auto &[neighbor_id, _] : graph.Neighbors(node_id)) {
        if (!is_waiting[neighbor_id] && partitions.GetCommunityForNode(neighbor_id) != best_community) {
          waiting.push_back(neighbor_id);
          is_waiting[neighbor_id] = 1;
        }
      }
    }
  }

  return number_of_empty_communities;
}

Partitions CreateSingletonPartition(const Graph &graph) {
  Partitions partitions;
  for (std::uint64_t i = 0; i < graph.Size(); i++) {
    partitions.communities.push_back({i});
    partitions.community_id.push_back(i);
  }
  return partitions;
}

bool IsInSingletonCommunity(const Partitions &partitions, std::uint64_t node_id) {
  auto community_id = partitions.GetCommunityForNode(node_id);
  return partitions.communities[community_id].size() == 1;
}

/// The working room one pass of refinement needs. Three are indexed by
/// community. The other three are indexed by how many neighbouring communities
/// one node turned out to have, which cannot exceed its degree, so the largest
/// degree sizes them.
struct RefineScratch {
  std::vector<double> external_edge_weight;
  std::vector<char> visited;
  std::vector<double> edge_weights;
  std::vector<std::uint64_t> neighbor_communities;
  std::vector<double> probability_of_merging;
  std::vector<double> candidate_delta;

  RefineScratch(std::size_t communities, std::size_t largest_degree)
      : external_edge_weight(communities, 0.0),
        visited(communities, 0),
        edge_weights(communities, 0.0),
        neighbor_communities(largest_degree, 0),
        probability_of_merging(largest_degree, 0.0),
        candidate_delta(largest_degree, 0.0) {}
};

/// Counts the communities left empty, which is what decides whether the search
/// has settled.
void MergeNodesSubset(Partitions &refined_partitions, const Graph &graph, const Partitions &original_partitions,
                      std::uint64_t subset, double gamma, double theta, double resolution_parameter,
                      std::uint64_t &number_of_empty_communities, std::mt19937 &rng, RefineScratch &scratch) {
  auto &external_edge_weight = scratch.external_edge_weight;
  auto &neighbor_communities = scratch.neighbor_communities;
  auto &visited = scratch.visited;
  auto &edge_weights = scratch.edge_weights;
  auto &probability_of_merging = scratch.probability_of_merging;
  auto &candidate_delta = scratch.candidate_delta;
  double subset_weight = 0;

  const auto &subset_community = original_partitions.communities[subset];

  // The room is shared with the passes over the other subsets, so whatever this
  // one wrote has to be put back. Every node of the subset starts as its own
  // community, so the entries this subset can reach are those node ids and
  // whichever communities they end up merged into.
  const auto give_back_the_room = [&]() {
    for (const auto &node_id : subset_community) {
      external_edge_weight[node_id] = 0.0;
      external_edge_weight[refined_partitions.GetCommunityForNode(node_id)] = 0.0;
    }
  };

  // at the beginning all nodes are in singleton communities
  for (const auto &node_id : subset_community) {
    for (const auto &[neighbor_id, edge_weight] : graph.Neighbors(node_id)) {
      if (original_partitions.GetCommunityForNode(neighbor_id) == subset) {
        external_edge_weight[refined_partitions.GetCommunityForNode(node_id)] += edge_weight;
      }
    }
    subset_weight += graph.GetNodeWeight(node_id);
  }

  for (const auto &node_id : subset_community) {
    const auto current_community = refined_partitions.GetCommunityForNode(node_id);
    const auto node_weight = graph.GetNodeWeight(node_id);
    auto number_of_neighbor_communities = 0;
    // A node still on its own has not moved yet, and only one well enough
    // joined to the subset is worth moving. Writing |x| for the weight of x,
    // and S for the subset, that second test is gamma * |v| * (|S| - |v|).
    const auto right_term = gamma * node_weight * (subset_weight - node_weight);
    if (IsInSingletonCommunity(refined_partitions, node_id) && external_edge_weight[current_community] >= right_term) {
      auto total_cum_sum = 0.0;

      auto max_delta = 0.0;
      auto best_community = current_community;

      // find neighbor communities and calculate edge weights per each community
      for (const auto &[neighbor_id, weight] : graph.Neighbors(node_id)) {
        if (original_partitions.GetCommunityForNode(neighbor_id) == subset) {
          const auto refined_community = refined_partitions.GetCommunityForNode(neighbor_id);
          edge_weights[refined_community] += weight;
          if (!visited[refined_community]) {
            visited[refined_community] = 1;
            neighbor_communities[number_of_neighbor_communities++] = refined_community;
          }
        }
      }

      // What each candidate community is worth, and the best of them. Nothing
      // is exponentiated yet: a gain of more than about seven, which an
      // ordinary graph reaches, overflows exp(gain / theta) at the usual theta
      // and every weight becomes infinite together, which is how theta came to
      // make no difference.
      for (auto j = 0; j < number_of_neighbor_communities; j++) {
        const auto neighbor_community = neighbor_communities[j];
        candidate_delta[j] = 0.0;
        if (!refined_partitions.communities[neighbor_community].empty()) {
          // The same test for a community: gamma * |C| * (|S| - |C|).
          double neighbor_community_weight = 0.0;
          for (const auto member : refined_partitions.communities[neighbor_community]) {
            neighbor_community_weight += graph.GetNodeWeight(member);
          }
          const auto right_term = gamma * neighbor_community_weight * (subset_weight - neighbor_community_weight);
          if (external_edge_weight[neighbor_community] >= right_term) {
            const auto delta = edge_weights[neighbor_community] - gamma * node_weight * neighbor_community_weight;
            candidate_delta[j] = delta;

            if (delta > max_delta) {
              max_delta = delta;
              best_community = neighbor_community;
            }
          }
        }
        edge_weights[neighbor_community] = 0.0;
        visited[neighbor_community] = 0;
      }

      // Now the weights, measured down from the best candidate. The draw is on
      // the ratios between them, so taking the same amount off every gain
      // leaves the draw alone and holds the largest weight at one.
      //
      // Every slot carries the running total, including the candidates worth
      // nothing, so that a draw cannot land on a total an earlier node left.
      for (auto j = 0; j < number_of_neighbor_communities; j++) {
        if (candidate_delta[j] > 0.0) {
          total_cum_sum += std::exp((candidate_delta[j] - max_delta) / theta);
        }
        probability_of_merging[j] = total_cum_sum;
      }

      if (total_cum_sum > 0.0 && total_cum_sum < MAX_DOUBLE) {
        std::uniform_real_distribution<double> dis(0, total_cum_sum);
        const auto random_number = dis(rng);

        // find the best community based on the random number
        const auto last = probability_of_merging.begin() + static_cast<std::int64_t>(number_of_neighbor_communities);
        const auto best_community_index =
            std::lower_bound(probability_of_merging.begin(), last, random_number) - probability_of_merging.begin();
        best_community = neighbor_communities[best_community_index];
      }

      // A node that no merge improves keeps the singleton community it is in.
      // Moving it anyway would empty that community while still naming it as
      // the node's own, leaving the node in a community that does not hold it.
      if (best_community == current_community) continue;

      refined_partitions.communities[best_community].push_back(node_id);
      refined_partitions.community_id[node_id] = best_community;

      // The node is the whole community, so clearing it empties the community.
      refined_partitions.communities[current_community].clear();
      number_of_empty_communities++;

      for (const auto &[neighbor_id, weight] : graph.Neighbors(node_id)) {
        const auto neighbor_community = refined_partitions.GetCommunityForNode(neighbor_id);
        if (neighbor_community == subset) {
          if (neighbor_community == best_community) {
            external_edge_weight[best_community] -= weight;
          } else {
            external_edge_weight[best_community] += weight;
          }
        }
      }
    }
  }
  give_back_the_room();
}

/// Splits each community back apart and lets its members re-merge among
/// themselves, which is what keeps a community connected. A community holding
/// one node is left alone. Returns the refined partition and how many
/// communities were left empty.
std::pair<Partitions, std::uint64_t> RefinePartition(const Partitions &original_partitions, const Graph &graph,
                                                     double gamma, double theta, double resolution_parameter,
                                                     std::mt19937 &rng) {
  auto refined_partitions = CreateSingletonPartition(graph);
  std::uint64_t number_of_empty_communities = 0;

  std::size_t largest_degree = 0;
  for (const auto &adjacency : graph.adjacency_list) largest_degree = std::max(largest_degree, adjacency.size());
  RefineScratch scratch(refined_partitions.communities.size(), largest_degree + 1);

  for (std::uint64_t i = 0; i < original_partitions.communities.size(); i++) {
    if (original_partitions.communities[i].size() > 1) {
      MergeNodesSubset(refined_partitions,
                       graph,
                       original_partitions,
                       i,
                       gamma,
                       theta,
                       resolution_parameter,
                       number_of_empty_communities,
                       rng,
                       scratch);
    }
  }
  return {refined_partitions, number_of_empty_communities};
}

/// Turns each community into a single node and rebuilds the adjacency between
/// them, recording the level in the dendrogram as it goes. That recording runs
/// on its own thread, since it touches nothing the aggregation reads.
std::pair<Partitions, Graph> AggregateGraph(const Partitions &refined_partitions, const Graph &graph,
                                            const Partitions &original_partitions, Dendrogram &intermediary_communities,
                                            std::uint64_t current_level) {
  std::vector<std::vector<std::uint64_t>> remapped_communities;  // nodes and communities should go from 0 to n
  // Asked by community in one place and by node in another, and the two counts
  // differ: a partition handed straight on from the local moving holds one
  // community per community it made, not one per node. So this is as long as
  // the greater of the two. A refined community keeps the number of the node it
  // grew from, so a node that is not one of those reads the absent value, and
  // that is how the loop below finds which communities survived.
  constexpr auto kNoNewCommunity = std::numeric_limits<std::uint64_t>::max();
  std::vector<std::uint64_t> old_community_to_new_community(
      std::max(refined_partitions.communities.size(), graph.Size()), kNoNewCommunity);
  std::uint64_t new_community_id = 0;
  Partitions new_partitions;
  Graph aggregated_graph;

  intermediary_communities.emplace_back();
  // remap communities to go from 0 to n -> this is important since we are using vectors everywhere and positions are
  // important
  for (std::uint64_t i = 0; i < refined_partitions.communities.size(); i++) {
    const auto &community = refined_partitions.communities[i];
    if (!community.empty()) {
      remapped_communities.push_back(community);
      old_community_to_new_community[i] = new_community_id;
      new_community_id++;
    }
  }

  // we can run this in parallel since we are not modifying the same data as in the main thread
  auto future = std::async(std::launch::async,
                           CreateIntermediaryCommunities,
                           std::ref(intermediary_communities),
                           std::ref(remapped_communities),
                           current_level);

  // An aggregated edge stands for every edge running between the two
  // communities, so it carries their total weight. Both endpoints are community
  // numbers running from zero, so the edges can be counted into place and the
  // weights summed by sorting, with no table keyed by anything.
  std::vector<std::uint64_t> outgoing(new_community_id + 1, 0);
  std::vector<std::pair<std::uint64_t, double>> aggregated_edges;

  // now we now that max size of the new adjacency list is new_community_id because communities become nodes
  aggregated_graph.adjacency_list.resize(new_community_id);
  aggregated_graph.node_weights.resize(new_community_id, 0.0);

  // Count how many edges leave each community, so the edges can be placed
  // without growing anything.
  const auto community_of = [&](std::uint64_t node) {
    return old_community_to_new_community[refined_partitions.GetCommunityForNode(node)];
  };
  for (std::uint64_t i = 0; i < graph.adjacency_list.size(); i++) {
    const auto from = community_of(i);
    for (const auto &[neighbor_id, weight] : graph.adjacency_list[i]) {
      if (from != community_of(neighbor_id)) ++outgoing[from + 1];
    }
  }
  for (std::uint64_t community = 0; community < new_community_id; ++community) {
    outgoing[community + 1] += outgoing[community];
  }

  aggregated_edges.resize(outgoing[new_community_id]);
  auto filled = outgoing;
  for (std::uint64_t i = 0; i < graph.adjacency_list.size(); i++) {
    const auto from = community_of(i);
    for (const auto &[neighbor_id, weight] : graph.adjacency_list[i]) {
      const auto to = community_of(neighbor_id);
      if (from == to) continue;
      aggregated_edges[filled[from]++] = {to, weight};
    }
  }

  // A node's weight carries over from the nodes it stands for. It cannot be
  // worked out from the aggregated edges, because the edges running inside a
  // community are not among them, and the resolution is measured against the
  // whole graph's weight at every level.
  for (std::uint64_t node = 0; node < graph.adjacency_list.size(); ++node) {
    const auto new_node = old_community_to_new_community[refined_partitions.GetCommunityForNode(node)];
    aggregated_graph.UpdateNodeWeight(new_node, graph.GetNodeWeight(node));
  }

  // Each community's slice holds one entry per edge leaving it, several of
  // which may run to the same place. Sorting the slice brings those together,
  // and the adjacency takes one entry per neighbour with their weights summed.
  // Ordering by neighbour also makes the result the same whatever order the
  // edges arrived in.
  for (std::uint64_t from = 0; from < new_community_id; ++from) {
    const auto begin = aggregated_edges.begin() + static_cast<std::ptrdiff_t>(outgoing[from]);
    const auto end = aggregated_edges.begin() + static_cast<std::ptrdiff_t>(outgoing[from + 1]);
    std::sort(begin, end, [](const auto &left, const auto &right) { return left.first < right.first; });

    auto &adjacency = aggregated_graph.adjacency_list[from];
    for (auto edge = begin; edge != end;) {
      auto next = edge + 1;
      double total_weight = edge->second;
      while (next != end && next->first == edge->first) {
        total_weight += next->second;
        ++next;
      }
      adjacency.emplace_back(edge->first, total_weight);
      edge = next;
    }
  }

  // Each community that survived the refinement becomes one node of the new
  // graph, and the new graph starts out partitioned the way the graph it came
  // from was before the refinement split it. So each new node joins whichever
  // community the nodes it stands for were in.
  //
  // Which community that is comes from a node the community holds, not from its
  // number: a community's number is the number of the node it grew from, and
  // that node may since have moved elsewhere.
  new_partitions.communities.reserve(remapped_communities.size());
  new_partitions.community_id.assign(new_community_id, 0);

  std::vector<std::uint64_t> where_it_belongs(original_partitions.communities.size(), kNoNewCommunity);
  for (std::uint64_t old_community = 0; old_community < refined_partitions.communities.size(); ++old_community) {
    const auto &members = refined_partitions.communities[old_community];
    if (members.empty()) continue;

    const auto new_node = old_community_to_new_community[old_community];
    const auto belongs_to = original_partitions.GetCommunityForNode(members.front());
    if (where_it_belongs[belongs_to] == kNoNewCommunity) {
      where_it_belongs[belongs_to] = new_partitions.communities.size();
      new_partitions.communities.emplace_back();
    }
    const auto new_community = where_it_belongs[belongs_to];
    new_partitions.communities[new_community].push_back(new_node);
    new_partitions.community_id[new_node] = new_community;
  }

  future.wait();

  return {new_partitions, aggregated_graph};
}

bool AllSingletonCommunities(const Partitions &partitions) {
  return std::ranges::all_of(partitions.communities, [](const auto &community) { return community.size() == 1; });
}

/// Reads the graph as undirected and groups it, starting with every node on its
/// own and then repeatedly moving nodes between communities, splitting each
/// community to check it is connected, and collapsing what is left into one
/// node per community. It gives back a level per collapse, each naming the
/// community every node of the level below went into. It stops when a pass
/// moves nothing, or after max_iterations.
Dendrogram Leiden(const mg_graph::GraphView<> &memgraph_graph, double gamma, double theta, double resolution_parameter,
                  std::uint64_t max_iterations, std::mt19937 &rng) {
  if (memgraph_graph.Nodes().empty()) {
    return {};
  }

  // Nothing joins these nodes, so each is a community of its own. Two levels,
  // because a reader walks up from the bottom one and needs a level above it to
  // read the community from.
  if (memgraph_graph.Edges().empty()) {
    Dendrogram each_node_on_its_own(2, std::vector<std::uint64_t>(memgraph_graph.Nodes().size()));
    std::iota(each_node_on_its_own[0].begin(), each_node_on_its_own[0].end(), 0);
    each_node_on_its_own[1] = each_node_on_its_own[0];
    return each_node_on_its_own;
  }

  Graph graph(memgraph_graph.Nodes().size());
  Partitions partitions;
  Dendrogram intermediary_communities;  // level -> community_ids
  intermediary_communities.emplace_back();
  std::uint64_t level = 0;
  double sum_of_weights = 0.0;
  // Which edges have been taken already. Membership is the whole question, so
  // there is nothing to store against the key, and one table holds the lot.
  boost::unordered_flat_set<std::pair<std::uint64_t, std::uint64_t>,
                            boost::hash<std::pair<std::uint64_t, std::uint64_t>>>
      edge_taken;
  edge_taken.reserve(memgraph_graph.Edges().size());

  // The view knows each node's degree, so the graph Leiden reads into sizes
  // every adjacency before it starts filling them.
  for (const auto &node : memgraph_graph.Nodes()) {
    graph.adjacency_list[node.id].reserve(memgraph_graph.Neighbours(node.id).size());
  }
  for (const auto &[id, from, to] : memgraph_graph.Edges()) {
    const auto edge_weight = memgraph_graph.IsWeighted() ? memgraph_graph.GetWeight(id)
                                                         : 1.0;  // Make it positive and cast to Double, fixed to 1.0
    // always add the edge, because the algorithm works on undirected graphs

    if (edge_taken.contains(std::make_pair(from, to)) || edge_taken.contains(std::make_pair(to, from))) {
      continue;
    }

    graph.AddEdge(from, to, edge_weight);
    graph.AddEdge(to, from, edge_weight);
    graph.UpdateNodeWeight(from, edge_weight);
    graph.UpdateNodeWeight(to, edge_weight);
    edge_taken.insert(std::make_pair(to, from));
    sum_of_weights += edge_weight;
  }
  edge_taken.clear();
  const bool any_isolated_nodes = memgraph_graph.Nodes().size() != graph.Size();

  // initialize partitions and leafs of the dendrogram
  partitions = CreateSingletonPartition(graph);
  // The bottom level holds a slot for every node, filled in when the first
  // aggregation says which node each becomes.
  intermediary_communities[0].assign(memgraph_graph.Nodes().size(), 0);

  // A node's weight is its degree, so the null model is twice the total edge
  // weight, not the edge count.
  gamma /= (2.0 * sum_of_weights);
  bool done = false;
  std::uint64_t number_of_iterations = 0;
  while (!done) {
    number_of_iterations++;
    const auto empty_communities = MoveNodesFast(partitions, graph, gamma, resolution_parameter, rng);
    done = AllSingletonCommunities(partitions);
    if (!done) {
      auto [refined_partitions, refined_empty_communities] =
          RefinePartition(partitions, graph, gamma, theta, resolution_parameter, rng);
      // if there are no isolated nodes and we have only one non-empty community, we can stop -> otherwise, we will end
      // up with all nodes in the same community which doesn't make sense
      if (refined_empty_communities == (refined_partitions.communities.size() - 1) && !any_isolated_nodes) {
        done = true;
      }
      // this means that no nodes were moved to a different community -> we will use communities from MoveNodesFast
      else if (refined_empty_communities == 0) {
        // this check is mandatory because we can end up with all nodes in the same community
        if (empty_communities == partitions.communities.size() - 1) {
          done = true;
          continue;
        }
        refined_partitions = std::move(partitions);
        std::tie(partitions, graph) =
            AggregateGraph(refined_partitions, graph, refined_partitions, intermediary_communities, level);
      } else {
        std::tie(partitions, graph) =
            AggregateGraph(refined_partitions, graph, partitions, intermediary_communities, level);
      }
      level++;
    }
    if (number_of_iterations >= max_iterations) {
      done = true;
    }
  }

  // One last level, saying which community the search settled each of the
  // remaining nodes in. Every level before this one says which node of the
  // level above a node became, which is the shape of the aggregation rather
  // than an answer: the loop always ends without aggregating, so without this
  // the reported answer would be the grouping the last refinement split the
  // graph into and not the one the search converged on.
  {
    std::vector<std::uint64_t> settled(partitions.communities.size(), 0);
    std::uint64_t next = 0;
    for (std::uint64_t community = 0; community < partitions.communities.size(); ++community) {
      if (!partitions.communities[community].empty()) settled[community] = next++;
    }
    intermediary_communities.emplace_back();
    auto &last = intermediary_communities[intermediary_communities.size() - 2];
    for (std::uint64_t node = 0; node < last.size(); ++node) {
      last[node] = settled[partitions.GetCommunityForNode(node)];
    }
    intermediary_communities.back().assign(next, 0);
  }

  return intermediary_communities;
}
}  // namespace

std::vector<std::vector<std::uint64_t>> GetCommunities(const mg_graph::GraphView<> &graph, double gamma, double theta,
                                                       double resolution_parameter, std::uint64_t max_iterations,
                                                       std::uint64_t random_seed) {
  std::vector<std::vector<std::uint64_t>> node_and_community_hierarchy;  // node_id -> list of community_ids
  node_and_community_hierarchy.reserve(graph.Nodes().size());
  std::mt19937 rng(static_cast<std::mt19937::result_type>(random_seed));
  const auto communities_hierarchy = Leiden(graph, gamma, theta, resolution_parameter, max_iterations, rng);
  if (!communities_hierarchy.empty()) {
    // Walk upwards from each node. The bottom level is the node itself, so it
    // is not reported; every level above says which node this one became.
    for (std::uint64_t node = 0; node < communities_hierarchy[0].size(); ++node) {
      std::vector<std::uint64_t> community_ids;
      community_ids.reserve(communities_hierarchy.size());
      auto current = node;
      for (std::size_t level = 0; level + 1 < communities_hierarchy.size(); ++level) {
        current = communities_hierarchy[level][current];
        community_ids.push_back(current);
      }

      if (community_ids.empty()) {
        throw std::runtime_error("No communities detected.");
      }
      node_and_community_hierarchy.emplace_back(std::move(community_ids));
    }
  }

  return node_and_community_hierarchy;
}

}  // namespace leiden_alg
