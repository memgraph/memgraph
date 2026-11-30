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

#include <cstddef>
#include <functional>

#include <boost/functional/hash.hpp>

#include "utils/small_vector.hpp"

export module memgraph.planner.core.egraph:enode;

import memgraph.planner.core.eids;
import memgraph.planner.core.concepts;
import memgraph.planner.core.union_find;

export namespace memgraph::planner::core {

/**
 * @brief Processing context for ENode operations
 *
 * @details
 * Provides reusable temporary storage specifically for ENode operations,
 * eliminating allocation overhead in hot paths.
 */
struct ENodeContext {
  utils::small_vector<EClassId> canonical_children_buffer;
};

namespace detail {

struct ENodeBase {
  explicit ENodeBase(uint64_t disambiguator, utils::small_vector<EClassId> children = {})
      : disambiguator_(disambiguator), children_(std::move(children)) {}

  friend bool operator==(ENodeBase const &lhs, ENodeBase const &rhs) = default;

  /// @return Number of child e-classes (0 for leaf nodes)
  [[nodiscard]] inline auto arity() const -> std::size_t { return children_.size(); }

  /// @return true if this e-node has no children (variable/constant)
  [[nodiscard]] inline auto is_leaf() const -> bool { return children_.empty(); }

  /// Returns copy with children updated to canonical e-class IDs via union-find
  /// @param uf Union-find structure (will be modified for path compression)
  auto canonicalize(UnionFind &uf) const -> ENodeBase;

  /// Returns copy with children updated to canonical e-class IDs via union-find using context buffer
  /// @param uf Union-find structure (will be modified for path compression)
  /// @param ctx ENode context containing reusable buffer for canonical children
  auto canonicalize(UnionFind &uf, ENodeContext &ctx) const -> ENodeBase;

  /// In-place canonicalization that modifies this node's children
  /// @param uf Union-find structure (will be modified for path compression)
  /// @return true if any child was modified (i.e., canonicalization was needed)
  /// @note Hash needs to be recomputed after calling this if it returns true
  auto canonicalize_in_place(UnionFind &uf) -> bool;

  inline auto children() const -> utils::small_vector<EClassId> const & { return children_; }

  inline auto disambiguator() const -> uint64_t { return disambiguator_; }

  [[nodiscard]] auto compute_hash() const -> std::size_t;

 private:
  /// Unique ID for leaf nodes to distinguish identical symbols with different values
  uint64_t disambiguator_ = 0;

  /// E-class IDs of child nodes. Empty for leaves, N elements for N-ary operators.
  /// SmallVector avoids heap allocation for ≤2 children.
  utils::small_vector<EClassId> children_{};
};

inline auto ENodeBase::canonicalize(UnionFind &uf) const -> ENodeBase {
  bool needs_canonicalization = false;
  for (auto child : children_) {
    if (EClassId{uf.Find(child.value_of())} != child) {
      needs_canonicalization = true;
      break;
    }
  }

  if (!needs_canonicalization) {
    return *this;
  }

  auto canonical_children = utils::small_vector<EClassId>{};
  canonical_children.reserve(children_.size());

  for (auto const child : children_) {
    // NOTE: UnionFind is mutable, so we are using the path halving optimization here
    canonical_children.emplace_back(EClassId{uf.Find(child.value_of())});
  }
  return ENodeBase{disambiguator_, std::move(canonical_children)};
}

inline auto ENodeBase::canonicalize_in_place(UnionFind &uf) -> bool {
  if (children_.empty()) {
    // Leaf nodes are always canonical (disambiguator doesn't change)
    return false;
  }

  bool changed = false;
  for (auto &child : children_) {
    auto canonical_child = EClassId{uf.Find(child.value_of())};
    if (canonical_child != child) {
      child = canonical_child;
      changed = true;
    }
  }
  return changed;
}

inline auto ENodeBase::canonicalize(UnionFind &uf, ENodeContext &ctx) const -> ENodeBase {
  if (children_.empty()) {
    return *this;
  }

  // Single pass: gather canonical children and check if canonicalization is needed
  auto &canonical_children = ctx.canonical_children_buffer;
  canonical_children.clear();
  canonical_children.reserve(children_.size());

  bool needs_canonicalization = false;
  for (auto child : children_) {
    auto canonical_child = EClassId{uf.Find(child.value_of())};
    canonical_children.emplace_back(canonical_child);
    if (canonical_child != child) {
      needs_canonicalization = true;
    }
  }

  if (!needs_canonicalization) {
    return *this;
  }

  return ENodeBase{disambiguator_, utils::small_vector<EClassId>(canonical_children.begin(), canonical_children.end())};
}

inline auto ENodeBase::compute_hash() const -> std::size_t {
  auto seed = std::size_t{};
  boost::hash_combine(seed, disambiguator_);
  for (auto const &child : children_) {
    boost::hash_combine(seed, child);
  }
  return seed;
}

}  // namespace detail

/**
 * @brief E-node: Expression node in an e-graph with symbol and child e-class references
 *
 * Represents expressions as flat structures: symbol + list of child e-class IDs.
 * Example: "f(g(x), y)" = ENode{symbol: "f", children: [id_of_g_x, id_of_y]}
 *
 * @tparam Symbol Must satisfy ENodeSymbol concept (hashable, trivially copyable, ==)
 */
template <typename Symbol>
  requires ENodeSymbol<Symbol>
struct ENode : private detail::ENodeBase {
  ENode(Symbol sym, utils::small_vector<EClassId> kids, uint64_t const disambig = 0)
      : ENodeBase{disambig, std::move(kids)}, symbol_(std::move(sym)) {}

  // Convenience constructor with initializer_list for easier construction
  ENode(Symbol sym, std::initializer_list<EClassId> const kids, uint64_t const disambig = 0)
      : ENodeBase(disambig, utils::small_vector(kids)), symbol_(std::move(sym)) {}

  ENode(ENode const &other) = default;
  ENode(ENode &&other) noexcept = default;
  auto operator=(ENode const &other) -> ENode & = default;
  auto operator=(ENode &&other) noexcept -> ENode & = default;

  friend auto operator==(ENode const &lhs, ENode const &rhs) -> bool = default;

  using ENodeBase::arity;
  using ENodeBase::children;
  using ENodeBase::disambiguator;
  using ENodeBase::is_leaf;

  /// Returns copy with canonical child e-class IDs (modifies uf for path compression)
  auto canonicalize(UnionFind &uf) const -> ENode { return ENode{symbol_, ENodeBase::canonicalize(uf)}; }

  /// In-place canonicalization that modifies this node's children and recomputes hash
  /// @param uf Union-find structure (will be modified for path compression)
  /// @return true if any child was modified (i.e., canonicalization was needed)
  auto canonicalize_in_place(UnionFind &uf) -> bool {
    bool changed = ENodeBase::canonicalize_in_place(uf);
    if (changed) {
      hash_value_ = compute_hash();
    }
    return changed;
  }

  /// @return Pre-computed hash value (computed once at construction)
  /// @note Hash uses non-canonical children; canonicalize first for hash-consing
  [[nodiscard]] inline auto hash() const -> std::size_t { return hash_value_; }

  inline auto symbol() const -> Symbol const & { return symbol_; }

 private:
  ENode(Symbol sym, ENodeBase base) : ENodeBase(std::move(base)), symbol_(sym) {}

  /// Computes hash using boost::hash_combine (called once during construction)
  [[nodiscard]] auto compute_hash() const -> std::size_t {
    std::size_t seed = ENodeBase::compute_hash();
    boost::hash_combine(seed, std::hash<Symbol>{}(symbol_));
    return seed;
  }

  /// Operation symbol: "+", "*", "f", variable names, etc.
  Symbol symbol_;

  /// Hash value computed once at construction for O(1) hash() calls
  /// MUST be declared after symbol_ to ensure correct initialization order
  std::size_t hash_value_ = compute_hash();
};

template <typename Symbol>
struct ENodeRef {
  // Constructor needs to be public for hashcons to create ENodeRef instances
  explicit ENodeRef(ENode<Symbol> const &enode) : ptr_(&enode) {}

  inline auto value() const -> const ENode<Symbol> & { return *ptr_; }

  friend bool operator==(const ENodeRef &lhs, const ENodeRef &rhs) { return *lhs.ptr_ == *rhs.ptr_; }

  friend bool operator==(const ENodeRef &lhs, const ENode<Symbol> &rhs) { return *lhs.ptr_ == rhs; }

  friend bool operator==(const ENode<Symbol> &lhs, const ENodeRef &rhs) { return lhs == *rhs.ptr_; }

  [[nodiscard]] inline auto hash() const -> std::size_t { return ptr_->hash(); }

 private:
  ENode<Symbol> const *ptr_;
};

/// The hashcons's hasher: an e-node's cached hash, already mixed by
/// hash_combine at every step, so the table is told not to mix it again on
/// every probe.
template <typename Symbol>
struct ENodeRefHash {
  using is_avalanching = std::true_type;

  auto operator()(ENodeRef<Symbol> const &node_ref) const -> std::size_t { return node_ref.hash(); }
};

// Boost hash support via ADL (Argument Dependent Lookup)
// Boost expects a free function named hash_value in the same namespace
template <typename Symbol>
std::size_t hash_value(const ENodeRef<Symbol> &node_ref) {
  return node_ref.hash();
}

}  // namespace memgraph::planner::core

// std::hash specializations in global namespace
export template <typename Symbol>
struct std::hash<memgraph::planner::core::ENode<Symbol>> {
  inline std::size_t operator()(memgraph::planner::core::ENode<Symbol> const &node) const noexcept {
    return node.hash();
  }
};

export template <typename Symbol>
struct std::hash<memgraph::planner::core::ENodeRef<Symbol>> {
  std::size_t operator()(memgraph::planner::core::ENodeRef<Symbol> const &node_ref) const noexcept {
    return node_ref.hash();
  }
};
