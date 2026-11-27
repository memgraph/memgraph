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

module;

#include <algorithm>
#include <cassert>
#include <concepts>
#include <span>
#include <type_traits>
#include <utility>

#include <boost/container/small_vector.hpp>
#include <boost/unordered/unordered_flat_set.hpp>

export module memgraph.planner.core.egraph:eclass;

import memgraph.planner.core.eids;

export namespace memgraph::planner::core {

namespace detail {
struct EClassBase {
  explicit EClassBase(ENodeId initial_enode_id);

  /**
   * @brief Add a parent reference (needed for congruence maintenance)
   */
  inline void add_parent(ENodeId parent_enode_id) { parents_.insert(parent_enode_id); }

  /**
   * @brief Remove a parent reference
   */
  inline void remove_parent(ENodeId parent_enode_id) { parents_.erase(parent_enode_id); }

  /**
   * @brief Remove an e-node from this class (used for duplicate removal)
   */
  void remove_node(ENodeId enode_id);

  /**
   * @brief Get the number of e-nodes in this class
   */
  [[nodiscard]] inline auto size() const -> size_t { return nodes_.size(); }

  [[nodiscard]] inline auto nodes() const -> std::span<ENodeId const> { return nodes_; }

  [[nodiscard]] inline auto representative() const -> ENodeId { return nodes_.front(); }

  // TODO: does this need to be a set? do we use O(1) contains/lookup?
  //       maybe needed for ematching later, leave for now
  [[nodiscard]] inline auto parents() const -> boost::unordered_flat_set<ENodeId> const & { return parents_; }

  void merge_with(EClassBase &other);

 private:
  boost::container::small_vector<ENodeId, 4> nodes_;
  boost::unordered_flat_set<ENodeId> parents_;
};

inline EClassBase::EClassBase(ENodeId initial_enode_id) {
  parents_.reserve(16);
  nodes_.push_back(initial_enode_id);
}

inline void EClassBase::remove_node(ENodeId enode_id) {
  auto it = std::ranges::find(nodes_, enode_id);
  if (it != nodes_.end()) {
    nodes_.erase(it);
  }
}

inline void EClassBase::merge_with(EClassBase &other) {
  // Simple optimization: swap if other is significantly larger
  if (other.nodes_.size() > nodes_.size()) {
    nodes_.swap(other.nodes_);
    parents_.swap(other.parents_);
  }

  // Append other's nodes. Duplicates are structurally impossible:
  // each e-node belongs to exactly one e-class, and merge transfers ownership.
  nodes_.insert(nodes_.end(), other.nodes_.begin(), other.nodes_.end());

  // TODO: should parents ever be made canonical to reduce the set of equivalent parents
  parents_.insert(other.parents_.begin(), other.parents_.end());
}

}  // namespace detail

/**
 * @brief Equivalence class containing semantically equivalent e-nodes
 *
 * @details
 * An E-class represents a set of e-nodes that are known to be semantically
 * equivalent.
 *
 * A conforming `Analysis` holds its facts by value. Incremental arming learns
 * that a fact moved only from the merge that moved it, so an analysis whose
 * facts live behind a pointer, or which computes one lazily on read, can change
 * behind the `const` accessor below and leave a newly matching rewrite unarmed.
 */
template <typename Analysis>
struct EClass : private detail::EClassBase {
  explicit EClass(ENodeId initial_enode_id) : EClassBase(initial_enode_id) {}

  EClass(ENodeId initial_enode_id, Analysis analysis)
      : EClassBase(initial_enode_id), analysis_data(std::move(analysis)) {}

  /// The e-class's analysis facts. Every writer only ever adds a fact, so a
  /// reader never sees one it was told about withdrawn.
  [[nodiscard]] inline auto analysis() const -> Analysis const & { return analysis_data; }

  using EClassBase::add_parent;
  using EClassBase::nodes;
  using EClassBase::parents;
  using EClassBase::remove_node;
  using EClassBase::remove_parent;
  using EClassBase::representative;
  using EClassBase::size;

  /**
   * @brief Merge of another e-class into this one
   */
  void merge_with(EClass &&other) {
    EClassBase::merge_with(other);

    // Combine per-e-class facts and flag any contradiction. Analyses that carry
    // no facts (e.g. NoAnalysis) supply a no-op merge.
    analysis_data.merge(other.analysis_data);
  }

 private:
  /// Mutable access for the analysis refresh, which widens the facts in place
  /// rather than diffing against a copy: an analysis holding a string, list or
  /// map would allocate on every such copy.
  ///
  /// The caller owes what merge otherwise guarantees - a fact may be added,
  /// never retracted, since retracting one unsays something a rewrite has
  /// already been allowed to rely on. Granted rather than published, because
  /// anyone holding a mutable graph reaches every e-class through it.
  inline auto analysis_for_refresh() -> Analysis & { return analysis_data; }

  template <typename S, typename A>
  friend struct EGraph;

  Analysis analysis_data;
};

}  // namespace memgraph::planner::core
