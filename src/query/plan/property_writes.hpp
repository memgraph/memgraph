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
#include <array>
#include <cstdint>
#include <utility>
#include <vector>

#include "query/plan/operator.hpp"

namespace memgraph::query::plan {

/// Where the frontend interned a property's name, which is what the AST carries in place of the
/// name itself. Both the names an `AstStorage` holds and the ids an `EvaluationContext` resolves
/// them to are indexed by it, so nothing holding one needs the name as well. Not a
/// `storage::PropertyId`, which is what names a property to the storage engine.
class AstPropertyIndex {
 public:
  explicit AstPropertyIndex(PropertyIx const &property) : value_{property.ix} {}

  [[nodiscard]] auto Position() const -> size_t { return static_cast<size_t>(value_); }

  friend bool operator==(AstPropertyIndex const &, AstPropertyIndex const &) = default;
  friend auto operator<=>(AstPropertyIndex const &, AstPropertyIndex const &) = default;

 private:
  int64_t value_;
};

/// Which properties a plan may write, which is what decides whether two reads of one property can
/// answer differently. A read of a property nothing writes answers the same at either view, so a
/// slot holding it stands in for either read.
///
/// Which record a write lands on is deliberately not part of this. A projection binds a new symbol
/// to the record it was given, so a write through one symbol reaches a record a slot holds under
/// another, and naming the symbol would call that write somebody else's.
class PropertyWrites {
 public:
  void Note(AstPropertyIndex property) { properties_.push_back(property); }

  void NoteEverything() { everything_ = true; }

  [[nodiscard]] auto MayWrite(AstPropertyIndex property) const -> bool {
    return everything_ || std::ranges::find(properties_, property) != properties_.end();
  }

 private:
  bool everything_{false};
  std::vector<AstPropertyIndex> properties_;
};

/// What one operator may write to the properties a row has already read.
///
/// Every operator says so below, and an operator saying nothing is a compile error rather than a
/// silent answer of nothing: the table is folded over the list of operators the visitor is built
/// from, which an operator has to be in to be visited at all.
///
/// An operator that writes properties it cannot name, and one holding a branch this does not walk,
/// both answer for everything. That costs a saving where a plan writes, and never an answer.
template <class TOperator>
struct OperatorWrites;

/// Declared here so an operator holding a branch can ask this of it rather than answer for
/// everything. Defined below, once the table every answer goes through is built.
inline void NotePropertyWrites(LogicalOperator const &op, PropertyWrites &writes);

namespace impl {

struct WritesNothing {
  static void Note(LogicalOperator const &, PropertyWrites &) {}
};

struct WritesEverything {
  static void Note(LogicalOperator const &, PropertyWrites &writes) { writes.NoteEverything(); }
};

/// A write to one property, named by the index the frontend interned it at. `n[key]` names a property no
/// index holds until the row runs, so it answers for every property rather than for none.
template <class TOperator>
void NoteOneProperty(TOperator const &op, PropertyWrites &writes) {
  if (op.property_ix_) {
    writes.Note(AstPropertyIndex{*op.property_ix_});
  } else {
    writes.NoteEverything();
  }
}

}  // namespace impl

// NOLINTNEXTLINE(bugprone-macro-parentheses)
#define MG_PROPERTY_WRITES(TOp, Answer) \
  template <>                           \
  struct OperatorWrites<TOp> : impl::Answer {}

MG_PROPERTY_WRITES(Once, WritesNothing);
MG_PROPERTY_WRITES(CreateNode, WritesNothing);
MG_PROPERTY_WRITES(CreateExpand, WritesNothing);
MG_PROPERTY_WRITES(ScanAll, WritesNothing);
MG_PROPERTY_WRITES(ScanAllByLabel, WritesNothing);
MG_PROPERTY_WRITES(ScanAllByLabelProperties, WritesNothing);
MG_PROPERTY_WRITES(ScanAllById, WritesNothing);
MG_PROPERTY_WRITES(ScanAllByEdge, WritesNothing);
MG_PROPERTY_WRITES(ScanAllByEdgeType, WritesNothing);
MG_PROPERTY_WRITES(ScanAllByEdgeTypeProperty, WritesNothing);
MG_PROPERTY_WRITES(ScanAllByEdgeProperty, WritesNothing);
MG_PROPERTY_WRITES(ScanAllByEdgeId, WritesNothing);
MG_PROPERTY_WRITES(ScanAllByVertexProperty, WritesNothing);
MG_PROPERTY_WRITES(ScanAllByPointDistance, WritesNothing);
MG_PROPERTY_WRITES(ScanAllByPointWithinbbox, WritesNothing);
MG_PROPERTY_WRITES(Expand, WritesNothing);
MG_PROPERTY_WRITES(ExpandVariable, WritesNothing);
MG_PROPERTY_WRITES(ConstructNamedPath, WritesNothing);

template <>
struct OperatorWrites<Filter> {
  /// A pattern filter is a plan of its own, reached from the filter rather than from its input, so
  /// the walk up the inputs never arrives there. Asked of each such plan instead of assumed either
  /// way: a predicate holding only a read keeps what a slot saves it, and one holding a write says
  /// so.
  static void Note(Filter const &op, PropertyWrites &writes) {
    for (auto const &pattern_filter : op.pattern_filters_) {
      if (pattern_filter) NotePropertyWrites(*pattern_filter, writes);
    }
  }
};

MG_PROPERTY_WRITES(Produce, WritesNothing);
MG_PROPERTY_WRITES(Delete, WritesEverything);

template <>
struct OperatorWrites<SetProperty> {
  static void Note(SetProperty const &op, PropertyWrites &writes) { impl::NoteOneProperty(op, writes); }
};

MG_PROPERTY_WRITES(SetProperties, WritesEverything);
MG_PROPERTY_WRITES(SetLabels, WritesEverything);

template <>
struct OperatorWrites<RemoveProperty> {
  static void Note(RemoveProperty const &op, PropertyWrites &writes) { impl::NoteOneProperty(op, writes); }
};

MG_PROPERTY_WRITES(RemoveLabels, WritesEverything);
MG_PROPERTY_WRITES(EdgeUniquenessFilter, WritesNothing);
MG_PROPERTY_WRITES(Accumulate, WritesNothing);
MG_PROPERTY_WRITES(Aggregate, WritesNothing);
MG_PROPERTY_WRITES(Skip, WritesNothing);
MG_PROPERTY_WRITES(Limit, WritesNothing);
MG_PROPERTY_WRITES(OrderBy, WritesNothing);
MG_PROPERTY_WRITES(Merge, WritesEverything);
MG_PROPERTY_WRITES(Optional, WritesEverything);
MG_PROPERTY_WRITES(Unwind, WritesNothing);
MG_PROPERTY_WRITES(CardinalityScale, WritesNothing);
MG_PROPERTY_WRITES(Distinct, WritesNothing);
MG_PROPERTY_WRITES(Union, WritesEverything);
MG_PROPERTY_WRITES(Cartesian, WritesEverything);
MG_PROPERTY_WRITES(CallProcedure, WritesEverything);
MG_PROPERTY_WRITES(LoadCsv, WritesNothing);
MG_PROPERTY_WRITES(Foreach, WritesEverything);
MG_PROPERTY_WRITES(EmptyResult, WritesNothing);
MG_PROPERTY_WRITES(EvaluatePatternFilter, WritesEverything);
MG_PROPERTY_WRITES(Apply, WritesEverything);
MG_PROPERTY_WRITES(IndexedJoin, WritesEverything);
MG_PROPERTY_WRITES(HashJoin, WritesEverything);
MG_PROPERTY_WRITES(RollUpApply, WritesEverything);
MG_PROPERTY_WRITES(Conditional, WritesEverything);
MG_PROPERTY_WRITES(PeriodicCommit, WritesNothing);
MG_PROPERTY_WRITES(PeriodicSubquery, WritesEverything);
MG_PROPERTY_WRITES(SetNestedProperty, WritesEverything);
MG_PROPERTY_WRITES(RemoveNestedProperty, WritesEverything);
MG_PROPERTY_WRITES(LoadParquet, WritesNothing);
MG_PROPERTY_WRITES(LoadJsonl, WritesNothing);
MG_PROPERTY_WRITES(AggregateParallel, WritesNothing);
MG_PROPERTY_WRITES(OrderByParallel, WritesNothing);
MG_PROPERTY_WRITES(ScanParallel, WritesNothing);
MG_PROPERTY_WRITES(ScanParallelByLabel, WritesNothing);
MG_PROPERTY_WRITES(ScanParallelByLabelProperties, WritesNothing);
MG_PROPERTY_WRITES(ScanParallelByEdgeType, WritesNothing);
MG_PROPERTY_WRITES(ScanParallelByEdgeTypeProperty, WritesNothing);
MG_PROPERTY_WRITES(ScanParallelByEdge, WritesNothing);
MG_PROPERTY_WRITES(ScanParallelByEdgeProperty, WritesNothing);
MG_PROPERTY_WRITES(ScanParallelByVertexProperty, WritesNothing);
MG_PROPERTY_WRITES(ScanChunk, WritesNothing);
MG_PROPERTY_WRITES(ScanChunkByEdge, WritesNothing);
MG_PROPERTY_WRITES(ParallelMerge, WritesEverything);
MG_PROPERTY_WRITES(PrefetchProperties, WritesNothing);

#undef MG_PROPERTY_WRITES

namespace impl {

/// The operators the visitor is built from, taken from the visitor itself so that this cannot name
/// a different set.
template <class TVisitor>
struct VisitedOperators;

template <class... TOperators>
struct VisitedOperators<utils::CompositeVisitor<TOperators...>> {
  static_assert((requires(TOperators const &op, PropertyWrites &writes) {
                  OperatorWrites<TOperators>::Note(op, writes);
                } && ...),
                "every logical operator has to say what it may write: give it an OperatorWrites specialisation");

  using Noter = void (*)(LogicalOperator const &, PropertyWrites &);
  using Entry = std::pair<utils::TypeId, Noter>;

  /// Built once rather than at compile time, because an operator's type info is defined in its own
  /// translation unit.
  static auto const &Table() {
    static auto const table = std::array<Entry, sizeof...(TOperators)>{
        {{TOperators::kType.id, [](LogicalOperator const &op, PropertyWrites &writes) {
            OperatorWrites<TOperators>::Note(static_cast<TOperators const &>(op), writes);
          }}...}};
    return table;
  }
};

using OperatorTable = VisitedOperators<LogicalOperatorCompositeVisitor>;

}  // namespace impl

/// What `op` and everything it reads from may write.
///
/// Walks the operators one input at a time. An operator with no single input is one this does not
/// follow, so what lies beyond it answers for everything, which is why a branch nobody has taught
/// this to walk costs a saving rather than an answer.
inline void NotePropertyWrites(LogicalOperator const &op, PropertyWrites &writes) {
  auto const &table = impl::OperatorTable::Table();
  for (auto const *at = &op; at != nullptr;) {
    auto const found = std::ranges::find(table, at->GetTypeInfo().id, &impl::OperatorTable::Entry::first);
    if (found == table.end()) {
      // Not an operator the visitor knows, so nothing here can say what it writes.
      writes.NoteEverything();
      return;
    }
    found->second(*at, writes);

    if (!at->HasSingleInput()) {
      // Once is where a plan ends; anything else without a single input holds more than this walk
      // follows.
      if (at->GetTypeInfo().id != Once::kType.id) writes.NoteEverything();
      return;
    }
    at = at->input().get();
  }
}

/// What a whole plan may write.
[[nodiscard]] inline auto PropertyWritesOf(LogicalOperator const &root) -> PropertyWrites {
  auto writes = PropertyWrites{};
  NotePropertyWrites(root, writes);
  return writes;
}

}  // namespace memgraph::query::plan
