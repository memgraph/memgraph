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
#include <cstdint>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include <boost/container/small_vector.hpp>

export module memgraph.planner.core.egraph:eclass;

import memgraph.planner.core.eids;

export namespace memgraph::planner::core {

namespace detail {

/**
 * The e-nodes that have an e-class as a child: the e-class's parents.
 *
 * A vector, since the e-graph only appends and scans: an e-node is added once
 * per distinct child when it is created, and congruence repair reads the whole
 * list. While a rebuild is pending the list may hold an e-node twice (a merge
 * joined two classes sharing that parent) or an e-node rebuild found to
 * duplicate another. `compact` removes both, and rebuild compacts every list
 * it disturbed before it returns.
 */
class ParentList {
 public:
  using value_type = ENodeId;
  using const_iterator = std::vector<ENodeId>::const_iterator;

  /// Records `id` as a parent. A new e-node is added to each of its children
  /// in turn, so one naming this class as several children is the last entry
  /// each time.
  inline void add(ENodeId id) {
    if (ids_.empty() || ids_.back() != id) ids_.push_back(id);
  }

  /// Takes every parent of `other`, keeping the larger buffer.
  inline void absorb(ParentList &other) {
    if (other.ids_.size() > ids_.size()) {
      ids_.swap(other.ids_);
      std::swap(may_repeat_, other.may_repeat_);
    }
    if (other.ids_.empty()) return;
    ids_.insert(ids_.end(), other.ids_.begin(), other.ids_.end());
    may_repeat_ = true;
    other.ids_.clear();
  }

  /// In the e-node marks `compact` reads: set for an e-node rebuild has found
  /// to duplicate another.
  static constexpr std::uint8_t kDead = 1;
  /// Scratch bit `compact` sets and clears again before returning.
  static constexpr std::uint8_t kKept = 2;
  /// Set on an e-class's id while rebuild's compaction has it queued; the
  /// e-graph owns this bit, which compact() leaves alone.
  static constexpr std::uint8_t kQueued = 4;

  /// Drops repeated entries and dead e-nodes, keeping first-seen order.
  /// `marks` holds a byte per e-node id. Linear in the list's length: a class
  /// read by many e-nodes is compacted each time rebuild repairs it, and any
  /// quadratic dedup would make merging two such classes prohibitively slow.
  inline void compact(std::span<std::uint8_t> marks) {
    std::size_t kept = 0;
    if (may_repeat_) {
      for (auto const id : ids_) {
        auto &mark = marks[id.value_of()];
        if ((mark & (kDead | kKept)) != 0) continue;
        mark |= kKept;
        ids_[kept++] = id;
      }
      ids_.resize(kept);
      for (auto const id : ids_) marks[id.value_of()] &= ~kKept;
      may_repeat_ = false;
      return;
    }
    for (auto const id : ids_) {
      if ((marks[id.value_of()] & kDead) == 0) ids_[kept++] = id;
    }
    ids_.resize(kept);
  }

  [[nodiscard]] inline auto ids() const -> std::span<ENodeId const> { return ids_; }

  [[nodiscard]] inline auto begin() const -> const_iterator { return ids_.begin(); }

  [[nodiscard]] inline auto end() const -> const_iterator { return ids_.end(); }

  [[nodiscard]] inline auto size() const -> std::size_t { return ids_.size(); }

  [[nodiscard]] inline auto empty() const -> bool { return ids_.empty(); }

 private:
  std::vector<ENodeId> ids_;
  bool may_repeat_ = false;
};

struct EClassBase {
  explicit EClassBase(ENodeId initial_enode_id);

  /**
   * @brief Add a parent reference (needed for congruence maintenance)
   */
  inline void add_parent(ENodeId parent_enode_id) { parents_.add(parent_enode_id); }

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

  [[nodiscard]] inline auto parents() const -> ParentList const & { return parents_; }

  /// For the e-graph's rebuild, which compacts the list.
  [[nodiscard]] inline auto parents_for_rebuild() -> ParentList & { return parents_; }

  void merge_with(EClassBase &other);

 private:
  boost::container::small_vector<ENodeId, 4> nodes_;
  ParentList parents_;
};

inline EClassBase::EClassBase(ENodeId initial_enode_id) { nodes_.push_back(initial_enode_id); }

inline void EClassBase::remove_node(ENodeId enode_id) {
  auto it = std::ranges::find(nodes_, enode_id);
  if (it != nodes_.end()) {
    nodes_.erase(it);
  }
}

inline void EClassBase::merge_with(EClassBase &other) {
  // Fold the smaller container into the larger, each on its own size: a class
  // with few e-nodes can still be read by many parents.
  if (other.nodes_.size() > nodes_.size()) {
    nodes_.swap(other.nodes_);
  }

  // Append other's nodes. Duplicates are structurally impossible:
  // each e-node belongs to exactly one e-class, and merge transfers ownership.
  nodes_.insert(nodes_.end(), other.nodes_.begin(), other.nodes_.end());

  parents_.absorb(other.parents_);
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
