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

#pragma once

#include <algorithm>
#include <iterator>
#include <span>
#include <vector>

#include <boost/unordered/unordered_flat_map.hpp>
#include <boost/unordered/unordered_flat_set.hpp>

#include "planner/pattern/pattern.hpp"

import memgraph.planner.core.egraph;

namespace memgraph::planner::core::pattern {

/**
 * @brief Symbol index for fast candidate lookup in e-matching
 *
 * Maintains an index from symbols to e-classes containing that symbol.
 * Used by VM-based pattern matching (VMExecutor) to get initial candidates
 * for index-driven iteration.
 *
 * Index maintenance:
 * - rebuild() does a full index rebuild from the e-graph
 * - rebuild(span) does incremental update for new e-classes only
 * - retire(span) renames the ids a merge absorbed to their surviving class;
 *   pair it with every incremental update
 *
 * Usage:
 * @code
 *   MatcherIndex<Symbol, Analysis> index(egraph);
 *   vm::VMExecutor<Symbol, Analysis> vm_executor(egraph);
 *   EMatchContext ctx;
 *   std::vector<PatternMatch> matches;
 *   vm_executor.execute(compiled_matcher, index, ctx, matches);
 *
 *   // After adding new e-classes, update index incrementally
 *   index.rebuild_index(new_eclasses);
 * @endcode
 *
 * @tparam Symbol Must satisfy ENodeSymbol concept
 * @tparam Analysis E-graph analysis type (can be NoAnalysis)
 */
template <typename Symbol, typename Analysis>
class MatcherIndex {
 public:
  /**
   * @brief Construct MatcherIndex with e-graph reference and build initial index
   *
   * @param egraph The e-graph to match against (reference must remain valid)
   */
  explicit MatcherIndex(EGraph<Symbol, Analysis> const &egraph);

  /**
   * @brief Full rebuild of the symbol index
   *
   * Call after major e-graph changes or merges that may have invalidated
   * the index.
   */
  void rebuild_index() { rebuild_index_full(); }

  /**
   * @brief Incremental update for newly added e-classes
   *
   * More efficient than full rebuild during saturation loops.
   * Only updates index entries for the specified new e-classes.
   * Handles canonicalization and duplicates internally.
   *
   * @note This only adds; an absorbed id is dropped by retire(), which the
   * caller owes the index in the same pass.
   *
   * @param new_eclasses E-class IDs that were added since last rebuild (may be non-canonical)
   */
  void rebuild_index(std::span<EClassId const> new_eclasses);

  /**
   * @brief Rename entries for e-class ids a merge absorbed to the surviving class
   *
   * An absorbed id still names the surviving class through the union-find, so an
   * entry left behind makes root iteration visit that class once per absorbed
   * id. Dropping the entry is not enough: the survivor now holds the absorbed
   * class's e-nodes, and a symbol only those held would lose its last entry.
   * Feed it the e-graph's retired-set after a rebuild, so the survivor is
   * canonical.
   *
   * @param retired E-class IDs that no longer name a class
   */
  void retire(std::span<EClassId const> retired);

  /**
   * @brief Get candidate e-classes for a given symbol
   *
   * Returns all e-classes that contain at least one e-node with the given symbol.
   * Used by VMExecutor for index-driven candidate lookup. Candidates are
   * canonicalized to handle stale index entries from merged e-classes.
   *
   * @param sym The symbol to look up
   * @param candidates Output vector to append candidate e-class IDs to (cleared first)
   */
  void candidates_for_symbol(Symbol sym, std::vector<EClassId> &candidates) const;

  /**
   * @brief Get all e-classes for wildcard/variable pattern matching
   *
   * Returns all canonical e-classes. Used when a pattern's root is a variable
   * or wildcard (not a symbol) and thus cannot use the symbol index.
   *
   * @param candidates Output vector to append candidate e-class IDs to (cleared first)
   */
  void all_candidates(std::vector<EClassId> &candidates) const {
    auto ids = egraph_->canonical_eclass_ids();
    candidates.assign(ids.begin(), ids.end());
  }

  /**
   * @brief The e-classes holding a symbol, ascending by id, without copying
   *
   * Empty if no e-class holds it. Valid until the next index modification
   * (rebuild, incremental update or retire).
   *
   * Used by VMExecutor for IterSymbolEClasses. Ascending, so a root loop walks
   * the e-classes, and the e-nodes they hold, in the order they were created:
   * neighbouring ids share cache lines, where hash order reached each one cold.
   *
   * @pre E-graph must be in canonical state (rebuild() called after merges)
   */
  [[nodiscard]] auto eclasses_for_symbol(Symbol sym) const -> std::span<EClassId const> {
    if (auto it = index_.find(sym); it != index_.end()) return it->second;
    return {};
  }

 private:
  void rebuild_index_full();

  /// Appends `id` to `ids`, which stays ascending and distinct unless `id`
  /// sorts before its last element; `unsorted` collects those lists.
  void append(std::vector<EClassId> &ids, EClassId id) {
    if (!ids.empty() && ids.back() >= id) {
      if (ids.back() == id) return;
      unsorted_.push_back(&ids);
    }
    ids.push_back(id);
  }

  /// Sorts and dedupes every list an append left out of order.
  void restore_order() {
    for (auto *ids : unsorted_) {
      std::ranges::sort(*ids);
      auto const [first, last] = std::ranges::unique(*ids);
      ids->erase(first, last);
    }
    unsorted_.clear();
  }

  /// Each symbol's e-classes, ascending and distinct between operations.
  using IndexType = boost::unordered_flat_map<Symbol, std::vector<EClassId>>;

  EGraph<Symbol, Analysis> const *egraph_;
  IndexType index_;
  // Scratch reused across calls.
  std::vector<std::vector<EClassId> *> unsorted_;
  std::vector<EClassId> retiring_;
  std::vector<EClassId> hits_;
  std::vector<EClassId> survivors_;
  std::vector<EClassId> kept_;
};

// ========================================================================
// MatcherIndex Implementation
// ========================================================================

template <typename Symbol, typename Analysis>
MatcherIndex<Symbol, Analysis>::MatcherIndex(EGraph<Symbol, Analysis> const &egraph) : egraph_(&egraph) {
  rebuild_index();
}

template <typename Symbol, typename Analysis>
void MatcherIndex<Symbol, Analysis>::rebuild_index_full() {
  index_.clear();

  // Canonical e-classes come in id order, so each list is built ascending.
  for (auto const &[eclass_id, eclass] : egraph_->canonical_classes()) {
    for (auto const &enode_id : eclass.nodes()) {
      append(index_[egraph_->get_enode(enode_id).symbol()], eclass_id);
    }
  }
  restore_order();
}

template <typename Symbol, typename Analysis>
void MatcherIndex<Symbol, Analysis>::rebuild_index(std::span<EClassId const> new_eclasses) {
  for (auto eclass_id : new_eclasses) {
    // Canonicalize - input may contain stale IDs from before rebuild
    auto canonical_id = egraph_->find(eclass_id);
    auto const &eclass = egraph_->eclass(canonical_id);
    for (auto const &enode_id : eclass.nodes()) {
      append(index_[egraph_->get_enode(enode_id).symbol()], canonical_id);
    }
  }
  restore_order();
}

template <typename Symbol, typename Analysis>
void MatcherIndex<Symbol, Analysis>::retire(std::span<EClassId const> retired) {
  if (retired.empty()) return;

  // The merge erased the absorbed class, so which symbols its id was indexed
  // under is no longer answerable and every list has to be searched. A list
  // holding none of the ids costs a binary search per id; only a list holding
  // some is rewritten, once, however many it holds.
  retiring_.assign(retired.begin(), retired.end());
  std::ranges::sort(retiring_);
  for (auto &[_, ids] : index_) {
    hits_.clear();
    for (auto const id : retiring_) {
      if (std::ranges::binary_search(ids, id)) hits_.push_back(id);
    }
    if (hits_.empty()) continue;
    survivors_.clear();
    for (auto const id : hits_) survivors_.push_back(egraph_->find(id));
    std::ranges::sort(survivors_);
    kept_.clear();
    std::ranges::set_difference(ids, hits_, std::back_inserter(kept_));
    ids.clear();
    std::ranges::set_union(kept_, survivors_, std::back_inserter(ids));
  }
}

template <typename Symbol, typename Analysis>
void MatcherIndex<Symbol, Analysis>::candidates_for_symbol(Symbol sym, std::vector<EClassId> &candidates) const {
  candidates.clear();
  if (auto it = index_.find(sym); it != index_.end()) {
    candidates.reserve(it->second.size());
    for (auto id : it->second) {
      candidates.push_back(egraph_->find(id));
    }
  }
}

}  // namespace memgraph::planner::core::pattern
