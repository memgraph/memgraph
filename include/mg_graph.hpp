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

/// @file graph.hpp
/// This file contains the graph definitions.

#pragma once

#include <algorithm>
#include <limits>
#include <optional>
#include <span>
#include <unordered_map>
#include <unordered_set>

#include <boost/unordered/unordered_flat_map.hpp>

#include "data_structures/graph_data.hpp"
#include "data_structures/graph_view.hpp"
#include "mg_exceptions.hpp"

namespace mg_graph {

enum class GraphType : std::uint8_t { kDirectedGraph, kUndirectedGraph };

/// What a caller wants looked up, beyond the adjacency every reader needs.
///
/// Each of these costs an array as long as the graph and a sort to put it in
/// order, which is worth paying only for a reader that asks a question it
/// answers. Sealing builds neither unless asked, so a reader that only walks
/// neighbours carries neither.
struct Indexes {
  /// Serves IncidentEdges.
  bool incident_edges = false;
  /// Serves GetInnerEdgeId, and is what notices two edges claiming one storage
  /// id. Going the other way, from the view's own edge id to the stored one,
  /// needs no index.
  bool edges_by_storage_id = false;
};

/// Whether a view carries a weight for each of its edges. Like directedness,
/// this is a property of the whole view: a builder decides it before any edge,
/// and an edge of a weighted view always has a weight.
enum class Weighted : std::uint8_t { kNo, kYes };

/// Graph representation.
template <typename TSize = std::uint32_t>
class Graph : public GraphView<TSize> {
  using typename GraphView<TSize>::TNode;
  using typename GraphView<TSize>::TEdge;
  using typename GraphView<TSize>::TNeighbour;

  static_assert(std::is_unsigned_v<TSize>,
                "mg_graph::Graph expects the type to be an unsigned integer type\n"
                "only (uint8_t, uint16_t, uint32_t, or uint64_t).");

 public:
  /// A view is directed or not as a whole: every builder in the tree decides it
  /// once, before any edge, so an edge does not carry its own.
  explicit Graph(GraphType graph_type = GraphType::kDirectedGraph, Weighted weighted = Weighted::kNo)
      : graph_type_(graph_type), weighted_(weighted) {}

  GraphType Type() const { return graph_type_; }

  /// Gets all graph nodes.
  ///
  /// @return Vector of nodes
  const std::vector<TNode> &Nodes() const override { return nodes_; }

  /// Gets all graph edges.
  ///
  /// This method always returns a complete list of edges. If some edges are
  /// deleted with EraseEdge method, this method will return also deleted edges.
  /// Deleted edges will have invalid edge id. Method CheckIfEdgeValid is used
  /// for checking the edge. Recommendation is to use EraseEdge method only in
  /// test cases.
  /// @return Vector of edges.
  const std::vector<TEdge> &Edges() const override { return edges_; }

  /// Gets the edges between two neighbour nodes.
  ///
  /// @param[in] first node id
  /// @param[in] second node id
  ///
  /// @return     Iterator range
  ///
  /// Answered from the ordered adjacency of `first`, which is why the view
  /// orders it: a separate index over node pairs costs an allocation per edge
  /// in every view, to serve the two algorithms that ask this question.
  ///
  /// The query names two nodes rather than a direction, so a directed view
  /// looks in both of `first`'s adjacency lists. An undirected self loop
  /// appears twice in one list, so the result is deduplicated.
  std::vector<TSize> GetEdgesBetweenNodes(TSize first, TSize second) const override {
    std::vector<TSize> edge_ids;
    if (first >= nodes_.size() || second >= nodes_.size()) return edge_ids;
    RequireSealed();

    const auto collect = [this, second, &edge_ids](std::span<const TNeighbour> adjacency) {
      auto it = std::lower_bound(adjacency.begin(), adjacency.end(), second, [](const TNeighbour &neighbour, TSize id) {
        return neighbour.node_id < id;
      });
      for (; it != adjacency.end() && it->node_id == second; ++it) {
        if (IsEdgeValid(it->edge_id)) edge_ids.push_back(it->edge_id);
      }
    };
    collect(Slice(out_neighbours_, out_offsets_, first));
    collect(Slice(in_neighbours_, in_offsets_, first));

    std::sort(edge_ids.begin(), edge_ids.end());
    edge_ids.erase(std::unique(edge_ids.begin(), edge_ids.end()), edge_ids.end());
    return edge_ids;
  }

  /// Gets all incident edges ids.
  ///
  /// @return all incident edges
  /// Needs the incident-edge index, so a view sealed without it refuses rather
  /// than answering from an array that was never filled.
  std::span<const TSize> IncidentEdges(TSize node_id) const override {
    if (node_id >= nodes_.size()) {
      throw mg_exception::InvalidIDException();
    }
    RequireSealed();
    RequireIndex(indexes_.incident_edges);

    return Slice(incident_edges_, incident_offsets_, node_id);
  }

  /// Gets neighbour nodes.
  ///
  /// @param[in] node_id target node id
  ///
  /// @return vector of neighbours
  std::span<const TNeighbour> Neighbours(TSize node_id) const override {
    if (node_id >= nodes_.size()) {
      throw mg_exception::InvalidIDException();
    }
    RequireSealed();

    return Slice(out_neighbours_, out_offsets_, node_id);
  }

  /// Gets out-neighbour nodes.
  ///
  /// @param[in] node_id target node id
  ///
  /// @return vector of neighbours
  std::span<const TNeighbour> OutNeighbours(TSize node_id) const override { return Neighbours(node_id); }

  /// Gets in-neighbour nodes.
  ///
  /// @param[in] node_id target node id
  ///
  /// @return vector of neighbours
  std::span<const TNeighbour> InNeighbours(TSize node_id) const override {
    if (node_id >= nodes_.size()) {
      throw mg_exception::InvalidIDException();
    }
    RequireSealed();

    return Slice(in_neighbours_, in_offsets_, node_id);
  }

  /// Gets node with node id.
  ///
  /// @param[in] node_id node id
  ///
  /// @return target Node struct
  const TNode &GetNode(TSize node_id) const override {
    if (node_id >= nodes_.size()) {
      throw mg_exception::InvalidIDException();
    }

    return nodes_[node_id];
  }

  /// Gets Edge with edge id.
  ///
  /// @param[in] edge_id edge id
  ///
  /// @return Edge struct
  const TEdge &GetEdge(TSize edge_id) const override {
    if (edge_id >= edges_.size()) {
      throw mg_exception::InvalidIDException();
    }
    return edges_[edge_id];
  }

  /// Gets edge weight by edge ID.
  ///
  /// @param[in] edge_id edge ID
  ///
  /// @return double weight
  /// Throws on an unweighted view, which has no weight to give, and so cannot
  /// read past the end of an array that was never filled.
  double GetWeight(TSize edge_id) const override {
    if (weighted_ == Weighted::kNo) {
      throw mg_exception::LogicException();
    }
    if (edge_id >= edges_.size()) {
      throw mg_exception::InvalidIDException();
    }
    return weights_[edge_id];
  }

  ///
  ///@brief Return true if graph has weights on edges.
  ///
  bool IsWeighted() const override { return weighted_ == Weighted::kYes; }

  /// Creates a node.
  ///
  /// @return     Created node id
  std::optional<TSize> CreateNode(std::uint64_t memgraph_id) {
    if (memgraph_to_inner_id_.find(memgraph_id) != memgraph_to_inner_id_.end()) {
      return std::nullopt;
    }

    RequireRoomFor(nodes_.size());
    const bool was_built = built_;
    auto id = static_cast<TSize>(nodes_.size());
    nodes_.push_back({id});

    inner_to_memgraph_id_.push_back(memgraph_id);
    memgraph_to_inner_id_.emplace(memgraph_id, id);
    if (was_built) Rebuild();
    return id;
  }

  /// Creates a directed/undirected edge (per graph type) in the GraphView.
  /// Edges are defined by three Memgraph IDs: (source_node, destination_node, edge). If no edge ID is given, the
  /// assumed value is (M + 1) for a GraphView with M edges.
  ///
  /// Throws an exception if the endpoints are not in the graph.
  ///
  ///@param memgraph_id_from -- source node’s Memgraph ID
  ///@param memgraph_id_to -- destination node’s Memgraph ID
  ///@param graph_type -- graph type (directed or undirected)
  ///@param memgraph_edge_id -- edge’s Memgraph ID
  ///@param weighted -- whether the graph is weighted
  ///@param weight -- edge weight
  ///
  /// @return new edge’s inner ID
  ///
  /// `weight` is recorded only by a weighted view, where an edge given none
  /// carries the default.
  std::optional<TSize> CreateEdge(std::uint64_t memgraph_id_from, std::uint64_t memgraph_id_to,
                                  std::optional<std::uint64_t> memgraph_edge_id = std::nullopt,
                                  std::optional<double> weight = std::nullopt) {
    std::uint64_t edge_id = (!memgraph_edge_id) ? edges_.size() : *memgraph_edge_id;

    auto fromOpt = GetInnerNodeIdOpt(memgraph_id_from);
    auto toOpt = GetInnerNodeIdOpt(memgraph_id_to);
    if (!fromOpt || !toOpt) {
      return std::nullopt;
    }

    auto from = *fromOpt;
    auto to = *toOpt;

    RequireRoomFor(edges_.size());
    auto id = static_cast<TSize>(edges_.size());
    inner_to_memgraph_edge_id_.push_back(edge_id);

    const bool was_built = built_;
    edges_.push_back({id, from, to});
    if (weighted_ == Weighted::kYes) weights_.push_back(weight.value_or(kDefaultWeight));

    if (was_built) Rebuild();
    return id;
  }

  /// Gets all valid edges.
  ///
  /// Edge is valid if is not deleted with EraseEdge method.
  ///
  /// @return Vector of valid edges
  std::vector<TEdge> ExistingEdges() const {
    std::vector<TEdge> edges_out;
    edges_out.reserve(edges_.size());
    for (const auto &edge : edges_) {
      if (edge.id == k_deleted_edge_id_) continue;
      edges_out.push_back(edge);
    }
    return edges_out;
  }

  /// Checks if edge is valid.
  ///
  /// Edge is valid if is created and if is not deleted.
  ///
  /// @return true if edge is valid, otherwise returns false
  bool IsEdgeValid(TSize edge_id) const {
    if (edge_id >= edges_.size()) {
      return false;
    }
    if (edges_[edge_id].id == k_deleted_edge_id_) {
      return false;
    }
    return true;
  }

  /// Removes edge from graph.
  ///
  /// Recommendation is to use this method only in the tests.
  ///
  /// @param[in] node_from node id of node on same edge
  /// @param[in] node_to node id of node on same edge
  void EraseEdge(TSize node_from, TSize node_to) {
    if (node_from >= nodes_.size()) {
      throw mg_exception::InvalidIDException();
    }
    if (node_to >= nodes_.size()) {
      throw mg_exception::InvalidIDException();
    }

    const auto joining = GetEdgesBetweenNodes(node_from, node_to);
    if (joining.empty()) {
      return;
    }
    // Marking the edge deleted is what removes it: the adjacency is produced
    // from the edge list, and a deleted edge is skipped there.
    edges_[joining.front()].id = Graph::k_deleted_edge_id_;
    Rebuild();
  }

  ///
  /// Returns the GraphView ID from Memgraph's internal ID
  ///
  /// @param node_id Memgraphs's inner ID
  ///
  TSize GetInnerNodeId(std::uint64_t memgraph_id) const override {
    if (memgraph_to_inner_id_.find(memgraph_id) == memgraph_to_inner_id_.end()) {
      throw mg_exception::InvalidIDException();
    }
    return memgraph_to_inner_id_.at(memgraph_id);
  }

  ///
  /// Returns the GraphView ID from Memgraph's internal ID
  ///
  /// @param node_id Memgraphs's inner ID
  ///
  std::optional<TSize> GetInnerNodeIdOpt(std::uint64_t memgraph_id) const override {
    auto it = memgraph_to_inner_id_.find(memgraph_id);
    if (it != memgraph_to_inner_id_.end()) {
      return it->second;
    }
    if (IsTransactional()) {
      throw mg_exception::InvalidIDException();
    }
    return std::nullopt;
  }

  ///
  /// Returns the Memgraph database ID from graph view
  ///
  /// @param node_id view's inner ID
  ///
  std::uint64_t GetMemgraphNodeId(TSize node_id) const override {
    if (node_id >= inner_to_memgraph_id_.size()) {
      throw mg_exception::InvalidIDException();
    }
    return inner_to_memgraph_id_[node_id];
  }

  ///
  /// Returns all graph nodes’ Memgraph IDs
  ///
  std::unordered_set<std::uint64_t> GetMemgraphNodeIDs() const {
    std::unordered_set<std::uint64_t> memgraph_node_ids;
    for (const auto [memgraph_node_id, _] : this->memgraph_to_inner_id_) {
      memgraph_node_ids.insert(memgraph_node_id);
    }

    return memgraph_node_ids;
  }

  ///
  /// Returns the GraphView ID from Memgraph's internal edge ID
  ///
  /// @param memgraph_id Memgraphs's inner edge ID
  ///
  TSize GetInnerEdgeId(std::uint64_t memgraph_id) const override {
    RequireSealed();
    RequireIndex(indexes_.edges_by_storage_id);
    const auto it = std::lower_bound(edges_by_memgraph_id_.begin(),
                                     edges_by_memgraph_id_.end(),
                                     memgraph_id,
                                     [](const auto &entry, std::uint64_t id) { return entry.first < id; });
    if (it == edges_by_memgraph_id_.end() || it->first != memgraph_id) {
      throw mg_exception::InvalidIDException();
    }
    return it->second;
  }

  ///
  /// Returns the Memgraph database edge ID from graph view
  ///
  /// @param edge_id view's inner edge ID
  ///
  std::uint64_t GetMemgraphEdgeId(TSize edge_id) const override {
    if (edge_id >= inner_to_memgraph_edge_id_.size()) {
      throw mg_exception::InvalidIDException();
    }
    return inner_to_memgraph_edge_id_[edge_id];
  }

  bool NodeExists(std::uint64_t memgraph_id) const override {
    return memgraph_to_inner_id_.find(memgraph_id) != memgraph_to_inner_id_.end();
  }

  bool Empty() const override { return nodes_.empty(); }

  /// Removes all edges and nodes from graph.
  void Clear() {
    out_neighbours_.clear();
    in_neighbours_.clear();
    incident_edges_.clear();
    out_offsets_.clear();
    in_offsets_.clear();
    incident_offsets_.clear();
    nodes_.clear();
    edges_.clear();
    weights_.clear();
    memgraph_to_inner_id_.clear();
    inner_to_memgraph_id_.clear();
    edges_by_memgraph_id_.clear();
    built_ = false;
  }

  void SetIsTransactional(bool is_transactional) { is_transactional_ = is_transactional; }

  bool IsTransactional() const { return is_transactional_; }

  /// Sizes the view's storage ahead of a build. The counts need only be
  /// approximate: they decide how much is allocated once rather than grown.
  void Reserve(std::size_t node_count, std::size_t edge_count) {
    nodes_.reserve(node_count);
    inner_to_memgraph_id_.reserve(node_count);
    memgraph_to_inner_id_.reserve(node_count);
    edges_.reserve(edge_count);
    if (weighted_ == Weighted::kYes) weights_.reserve(edge_count);
    inner_to_memgraph_edge_id_.reserve(edge_count);
  }

  /// Puts the view in the form its readers expect, which every builder must do
  /// before handing the view to an algorithm. Idempotent.
  ///
  /// Ordering each adjacency list by neighbour id is what lets an algorithm
  /// intersect or search two of them without sorting them first, and what lets
  /// the view answer which edges join two nodes without a second index. Edges
  /// arrive in storage order, so the order cannot be an invariant of insertion
  /// without making each insertion linear in the node's degree.
  void Build(Indexes wanted = {}) {
    if (built_) return;
    indexes_ = wanted;
    const auto node_count = nodes_.size();
    const bool undirected = graph_type_ == GraphType::kUndirectedGraph;

    out_offsets_.assign(node_count + 1, 0);
    in_offsets_.assign(node_count + 1, 0);
    incident_offsets_.assign(indexes_.incident_edges ? node_count + 1 : 0, 0);

    const auto count = [&](TSize node_id, std::vector<TSize> &offsets) { ++offsets[node_id + 1]; };
    for (TSize id = 0; id < edges_.size(); ++id) {
      if (!IsEdgeValid(id)) continue;
      const auto &edge = edges_[id];
      count(edge.from, out_offsets_);
      if (indexes_.incident_edges) count(edge.from, incident_offsets_);
      if (undirected) {
        count(edge.to, out_offsets_);
        if (indexes_.incident_edges) count(edge.to, incident_offsets_);
      } else {
        count(edge.to, in_offsets_);
      }
    }
    for (std::size_t node_id = 0; node_id < node_count; ++node_id) {
      out_offsets_[node_id + 1] += out_offsets_[node_id];
      in_offsets_[node_id + 1] += in_offsets_[node_id];
      if (indexes_.incident_edges) incident_offsets_[node_id + 1] += incident_offsets_[node_id];
    }

    // Neighbour has no default constructor, so the fill value is explicit;
    // every element is overwritten below.
    out_neighbours_.assign(out_offsets_.back(), TNeighbour(0, 0));
    in_neighbours_.assign(in_offsets_.back(), TNeighbour(0, 0));
    incident_edges_.assign(indexes_.incident_edges ? incident_offsets_.back() : 0, 0);
    auto out_cursor = out_offsets_;
    auto in_cursor = in_offsets_;
    auto incident_cursor = incident_offsets_;
    for (TSize id = 0; id < edges_.size(); ++id) {
      if (!IsEdgeValid(id)) continue;
      const auto &edge = edges_[id];
      out_neighbours_[out_cursor[edge.from]++] = TNeighbour(edge.to, id);
      if (indexes_.incident_edges) incident_edges_[incident_cursor[edge.from]++] = id;
      if (undirected) {
        out_neighbours_[out_cursor[edge.to]++] = TNeighbour(edge.from, id);
        if (indexes_.incident_edges) incident_edges_[incident_cursor[edge.to]++] = id;
      } else {
        in_neighbours_[in_cursor[edge.to]++] = TNeighbour(edge.from, id);
      }
    }

    // An index from storage edge id to the view's own, sorted so it can be
    // searched, and so two edges claiming one storage id sit next to each
    // other. A builder reaches each stored edge once, so that means the
    // builder is wrong, and saying so here costs nothing per edge.
    edges_by_memgraph_id_.clear();
    if (indexes_.edges_by_storage_id) {
      edges_by_memgraph_id_.reserve(inner_to_memgraph_edge_id_.size());
      for (TSize id = 0; id < inner_to_memgraph_edge_id_.size(); ++id) {
        edges_by_memgraph_id_.emplace_back(inner_to_memgraph_edge_id_[id], id);
      }
      std::sort(edges_by_memgraph_id_.begin(), edges_by_memgraph_id_.end(), [](const auto &left, const auto &right) {
        return left.first < right.first;
      });
      if (std::adjacent_find(
              edges_by_memgraph_id_.begin(), edges_by_memgraph_id_.end(), [](const auto &left, const auto &right) {
                return left.first == right.first;
              }) != edges_by_memgraph_id_.end()) {
        throw mg_exception::LogicException();
      }
    }

    // Each slice is ordered so an algorithm can intersect or search two of
    // them, and so the view can answer which edges join two nodes.
    for (std::size_t node_id = 0; node_id < node_count; ++node_id) {
      SortSlice(out_neighbours_, out_offsets_, node_id, NeighbourLess);
      SortSlice(in_neighbours_, in_offsets_, node_id, NeighbourLess);
      if (indexes_.incident_edges) SortSlice(incident_edges_, incident_offsets_, node_id, std::less<TSize>{});
    }
    built_ = true;
  }

 private:
  /// The view numbers its own nodes and edges in TSize. One more than this type
  /// can count cannot be numbered, and the number would start again from zero,
  /// so the builder is told rather than given a view that quietly collides.
  static void RequireRoomFor(std::size_t count) {
    if (count >= std::numeric_limits<TSize>::max()) {
      throw mg_exception::OutOfRangeException();
    }
  }

  /// A reader asking a question the view was not asked to look up gets told,
  /// rather than an answer from an array nothing filled.
  static void RequireIndex(bool present) {
    if (!present) throw mg_exception::LogicException();
  }

  /// A view that has been filled but not sealed holds no adjacency. Answering
  /// from it would report a graph with edges as having none, so it refuses.
  void RequireSealed() const {
    if (!built_) throw mg_exception::LogicException();
  }

  /// Adjacency order: by neighbour, then by edge, so parallel edges to one
  /// neighbour sit together and the order is total.
  static bool NeighbourLess(const TNeighbour &left, const TNeighbour &right) {
    if (left.node_id != right.node_id) return left.node_id < right.node_id;
    return left.edge_id < right.edge_id;
  }

  /// A packed array cannot absorb an insertion in place, so a mutation of an
  /// already sealed view produces the arrays again. Only the builders and the
  /// tests mutate, and the builders do it before sealing.
  void Rebuild() {
    built_ = false;
    Build();
  }

  template <typename TValue>
  static std::span<const TValue> Slice(const std::vector<TValue> &values, const std::vector<TSize> &offsets,
                                       TSize node_id) {
    if (offsets.empty()) return {};
    return {values.data() + offsets[node_id], offsets[node_id + 1] - offsets[node_id]};
  }

  template <typename TValue, typename TLess>
  static void SortSlice(std::vector<TValue> &values, const std::vector<TSize> &offsets, std::size_t node_id,
                        TLess less) {
    std::sort(values.begin() + offsets[node_id], values.begin() + offsets[node_id + 1], less);
  }

  // Constant is used for marking deleted edges.
  // If edge id is equal to constant, edge is deleted.
  static constexpr inline TSize k_deleted_edge_id_ = std::numeric_limits<TSize>::max();

  // Compressed sparse row: one array of entries per direction, with a per-node
  // offset into it. `out_` holds both directions of an undirected edge.
  std::vector<TNeighbour> out_neighbours_;
  std::vector<TNeighbour> in_neighbours_;
  std::vector<TSize> incident_edges_;
  std::vector<TSize> out_offsets_;
  std::vector<TSize> in_offsets_;
  std::vector<TSize> incident_offsets_;

  std::vector<double> weights_;

  std::vector<TNode> nodes_;
  std::vector<TEdge> edges_;

  std::vector<std::uint64_t> inner_to_memgraph_id_;
  /// Open addressing, so the whole table is one block rather than a node per
  /// node of the graph. A builder resolves both endpoints of every edge
  /// through this while the view is still filling, so it cannot be a sorted
  /// array built at sealing the way the edge index is.
  boost::unordered_flat_map<std::uint64_t, TSize> memgraph_to_inner_id_;

  std::vector<std::uint64_t> inner_to_memgraph_edge_id_;
  // Storage edge id to the view's own, sorted, produced when the view is
  // sealed. A map kept per insertion costs an allocation for every edge.
  std::vector<std::pair<std::uint64_t, TSize>> edges_by_memgraph_id_;

  static constexpr double kDefaultWeight = 1.0;

  GraphType graph_type_;
  Weighted weighted_ = Weighted::kNo;
  bool built_ = false;
  Indexes indexes_{};
  bool is_transactional_ = false;
};
}  // namespace mg_graph
