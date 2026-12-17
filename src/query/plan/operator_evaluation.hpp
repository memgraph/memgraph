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
#include <optional>
#include <type_traits>
#include <utility>

#include "query/plan/operator.hpp"
#include "storage/v2/view.hpp"

namespace memgraph::query::plan {

/// What one operator does with a row, as far as reading several of a record's properties at once is
/// concerned. Five facts, each needed in more than one place and each quiet when wrong:
///
///   - `kEvaluatesAt`, the view its expressions read a record at. A read standing in for one of its
///     lookups has to be made at the same view, or it answers what the operator would never have
///     seen. Empty where no pass serves the operator, which is not the same as evaluating nothing
///     against a record: a sort, an unwind and every write evaluate one, and are empty here because
///     nothing reads a view for them yet. Giving one a pass means deriving its view rather than
///     reading the empty one as the answer.
///   - `kKeepsSlotsFilledBelow`, whether a slot filled below it still holds that read above it. An
///     operator qualifies only if it writes no record, restores no row from the symbols it was told
///     to carry, and does not end the transaction the read was made in. The last is the one an
///     operator fails while looking harmless: committing part way through a query leaves a slot
///     holding what another transaction read.
///   - `kKeepsSlotsAcrossACommit`, whether that answer survives a query which commits part way
///     through. An operator handing on one row for each row it reads keeps its slots either way,
///     since nothing of its own runs between filling one and reading it. One handing on many rows
///     for a single read has a commit land between two of them, and from there a lookup reads the
///     record again and sees what the commit made visible while the slot still holds what the
///     record said before it.
///   - `kCommitsPartWayThrough`, whether running it ends the transaction its input's reads were
///     made in before the query is done. This is what makes the fact above load-bearing, so the two
///     are answered in one place: an operator that commits and is not named here leaves a slot
///     kept across an expansion holding what the record said before the commit.
///   - `ForEachExpression`, where its expressions are, for an operator a pass may serve.
///
/// Every operator answers the first four, and one saying nothing is a compile error rather than a
/// silent answer: the specialisations are folded over the list of operators the visitor is built
/// from, which an operator has to be in to be visited at all.
template <class TOperator>
struct OperatorEvaluation;

/// No pass serves this operator, and a filled slot does not outlive it.
struct EvaluatesNoRecord {
  static constexpr auto kEvaluatesAt = std::optional<storage::View>{};
  static constexpr bool kKeepsSlotsFilledBelow = false;
  static constexpr bool kKeepsSlotsAcrossACommit = false;
  static constexpr bool kCommitsPartWayThrough = false;
};

/// The same, except that every row it hands on was made from the input row it is holding. Nothing
/// of its own runs between a slot being filled below and being read above, whatever it does with
/// the rows it reads.
struct EvaluatesNoRecordAndKeepsSlots {
  static constexpr auto kEvaluatesAt = std::optional<storage::View>{};
  static constexpr bool kKeepsSlotsFilledBelow = true;
  static constexpr bool kKeepsSlotsAcrossACommit = true;
  static constexpr bool kCommitsPartWayThrough = false;
};

/// The same, for an operator handing on rows made from an input row it has moved past. A query that
/// commits part way through can commit between two of them, and the rows after that carry a slot
/// the record has moved on from.
struct EvaluatesNoRecordAndKeepsSlotsUntilACommit {
  static constexpr auto kEvaluatesAt = std::optional<storage::View>{};
  static constexpr bool kKeepsSlotsFilledBelow = true;
  static constexpr bool kKeepsSlotsAcrossACommit = false;
  static constexpr bool kCommitsPartWayThrough = false;
};

/// An operator that ends the transaction its input's reads were made in before the query is done.
struct EvaluatesNoRecordAndCommits {
  static constexpr auto kEvaluatesAt = std::optional<storage::View>{};
  static constexpr bool kKeepsSlotsFilledBelow = false;
  static constexpr bool kKeepsSlotsAcrossACommit = false;
  static constexpr bool kCommitsPartWayThrough = true;
};

/// Names what one operator does with a row.
// NOLINTNEXTLINE(bugprone-macro-parentheses)
#define MG_OPERATOR_EVALUATION(TOp, Answer) \
  template <>                               \
  struct OperatorEvaluation<TOp> : Answer {}

MG_OPERATOR_EVALUATION(Once, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(CreateNode, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(CreateExpand, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanAll, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanAllByLabel, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanAllByLabelProperties, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanAllById, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanAllByEdge, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanAllByEdgeType, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanAllByEdgeTypeProperty, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanAllByEdgeProperty, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanAllByEdgeId, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanAllByVertexProperty, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanAllByPointDistance, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanAllByPointWithinbbox, EvaluatesNoRecord);

/// An expansion binds its edge and its node, and binds nothing where it expands into a symbol the row
/// already holds, so the record a slot was read from is still that record for every row it makes from
/// one input row. It makes many of them, so a commit between two reaches that record before the later
/// rows do.
MG_OPERATOR_EVALUATION(Expand, EvaluatesNoRecordAndKeepsSlotsUntilACommit);
MG_OPERATOR_EVALUATION(ExpandVariable, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ConstructNamedPath, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(Delete, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(SetProperty, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(SetProperties, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(SetLabels, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(RemoveProperty, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(RemoveLabels, EvaluatesNoRecord);

/// Decides whether a row's relationships are distinct and hands on the rows it keeps.
MG_OPERATOR_EVALUATION(EdgeUniquenessFilter, EvaluatesNoRecordAndKeepsSlots);
MG_OPERATOR_EVALUATION(Accumulate, EvaluatesNoRecord);

/// Counts rows through and hands each on as its input left it.
MG_OPERATOR_EVALUATION(Skip, EvaluatesNoRecordAndKeepsSlots);

/// Counts rows through and hands each on as its input left it.
MG_OPERATOR_EVALUATION(Limit, EvaluatesNoRecordAndKeepsSlots);
MG_OPERATOR_EVALUATION(Merge, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(Optional, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(Unwind, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(CardinalityScale, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(Distinct, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(Union, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(Cartesian, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(CallProcedure, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(LoadCsv, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(Foreach, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(EmptyResult, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(EvaluatePatternFilter, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(Apply, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(IndexedJoin, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(HashJoin, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(RollUpApply, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(Conditional, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(PeriodicCommit, EvaluatesNoRecordAndCommits);
MG_OPERATOR_EVALUATION(PeriodicSubquery, EvaluatesNoRecordAndCommits);
MG_OPERATOR_EVALUATION(SetNestedProperty, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(RemoveNestedProperty, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(LoadParquet, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(LoadJsonl, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(AggregateParallel, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(OrderByParallel, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanParallel, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanParallelByLabel, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanParallelByLabelProperties, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanParallelByEdgeType, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanParallelByEdgeTypeProperty, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanParallelByEdge, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanParallelByEdgeProperty, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanParallelByVertexProperty, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanChunk, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ScanChunkByEdge, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(ParallelMerge, EvaluatesNoRecord);
MG_OPERATOR_EVALUATION(PrefetchProperties, EvaluatesNoRecord);

/// A projection returns the values its expressions read, at the view a row's own writes left.
template <>
struct OperatorEvaluation<Produce> {
  static constexpr auto kEvaluatesAt = std::optional<storage::View>{storage::View::NEW};
  static constexpr bool kKeepsTheValue = true;
  static constexpr bool kKeepsSlotsFilledBelow = false;
  static constexpr bool kKeepsSlotsAcrossACommit = false;
  static constexpr bool kCommitsPartWayThrough = false;

  template <class TEach>
  static void ForEachExpression(Produce &op, TEach &&each) {
    for (auto *&named : op.named_expressions_) each(named);
  }
};

/// A sort reads each key against the record as the row was produced, which is the old view, and
/// keeps none of what it reads: once the rows are in order the keys are gone. It rebuilds each row
/// it hands on from the symbols it was told to remember, so a slot filled below it holds whatever
/// the last row of the collecting sweep left and is not offered above.
template <>
struct OperatorEvaluation<OrderBy> {
  static constexpr auto kEvaluatesAt = std::optional<storage::View>{storage::View::OLD};
  static constexpr bool kKeepsTheValue = false;
  static constexpr bool kKeepsSlotsFilledBelow = false;
  static constexpr bool kKeepsSlotsAcrossACommit = false;
  static constexpr bool kCommitsPartWayThrough = false;

  template <class TEach>
  static void ForEachExpression(OrderBy &op, TEach &&each) {
    for (auto *&sort_key : op.order_by_) each(sort_key);
  }
};

/// A predicate tests a row against the record as the row was produced, which is the old view, and
/// hands on the rows it keeps with the frame as it found it.
template <>
struct OperatorEvaluation<Filter> {
  static constexpr auto kEvaluatesAt = std::optional<storage::View>{storage::View::OLD};
  static constexpr bool kKeepsTheValue = false;
  static constexpr bool kKeepsSlotsFilledBelow = true;
  static constexpr bool kKeepsSlotsAcrossACommit = true;
  static constexpr bool kCommitsPartWayThrough = false;

  template <class TEach>
  static void ForEachExpression(Filter &op, TEach &&each) {
    if (op.expression_) each(op.expression_);
  }
};

/// An aggregation consumes its values at the view a row's own writes left. A secondary argument,
/// which a map collection and the graph projections take, is left out however many lookups it
/// holds: it is reached only once the row's first value is accepted, so a Null value, or a repeat a
/// distinct aggregation ignores, never evaluates it.
template <>
struct OperatorEvaluation<Aggregate> {
  static constexpr auto kEvaluatesAt = std::optional<storage::View>{storage::View::NEW};
  static constexpr bool kKeepsTheValue = false;
  static constexpr bool kKeepsSlotsFilledBelow = false;
  static constexpr bool kKeepsSlotsAcrossACommit = false;
  static constexpr bool kCommitsPartWayThrough = false;

  template <class TEach>
  static void ForEachExpression(Aggregate &op, TEach &&each) {
    for (auto &aggregation : op.aggregations_) {
      if (aggregation.arg1) each(aggregation.arg1);
    }
    for (auto *&group_by : op.group_by_) each(group_by);
  }
};

/// The view `TOperator`'s expressions read a record at. Its cursor and anything standing in for one
/// of its lookups both take it from here, so the two cannot come to disagree.
template <class TOperator>
inline constexpr auto kEvaluatedAt = OperatorEvaluation<TOperator>::kEvaluatesAt.value();

#undef MG_OPERATOR_EVALUATION

namespace impl {

template <class TVisitor>
struct EvaluationOfOperators;

template <class... TOperators>
struct EvaluationOfOperators<utils::CompositeVisitor<TOperators...>> {
  static_assert(((requires {
                   OperatorEvaluation<TOperators>::kEvaluatesAt;
                   OperatorEvaluation<TOperators>::kKeepsSlotsFilledBelow;
                   OperatorEvaluation<TOperators>::kKeepsSlotsAcrossACommit;
                   OperatorEvaluation<TOperators>::kCommitsPartWayThrough;
                 }) && ...),
                "every logical operator has to say which view it evaluates a record at, whether a slot filled "
                "below it survives, whether that holds across a commit, and whether it commits: give it an "
                "OperatorEvaluation specialisation");

  // The walk that asks whether a plan commits intercepts these two by name, so a third would be
  // read as committing here and walked past there, which is how a stale slot gets back in.
  static_assert(((!OperatorEvaluation<TOperators>::kCommitsPartWayThrough ||
                  std::is_same_v<TOperators, PeriodicCommit> || std::is_same_v<TOperators, PeriodicSubquery>) &&
                 ...),
                "a new operator that commits part way through has to be intercepted by CommitsPartWayThrough "
                "in prefetch_properties.hpp as well as answering here");

  struct Entry {
    utils::TypeId type;
    bool keeps_slots;
    bool across_a_commit;
  };

  /// Built once rather than at compile time, because an operator's type info is defined in its own
  /// translation unit.
  static auto const &KeepsSlotsTable() {
    static auto const table =
        std::array<Entry, sizeof...(TOperators)>{{{TOperators::kType.id,
                                                   OperatorEvaluation<TOperators>::kKeepsSlotsFilledBelow,
                                                   OperatorEvaluation<TOperators>::kKeepsSlotsAcrossACommit}...}};
    return table;
  }
};

using OperatorEvaluationTable = EvaluationOfOperators<LogicalOperatorCompositeVisitor>;

/// Naming the table is not instantiating it, so the check above would otherwise hold only while
/// something below reads the table, and stop holding when something no longer does.
static_assert(sizeof(OperatorEvaluationTable) > 0);

}  // namespace impl

/// Whether a slot a pass below `op` filled still holds that read above it. An operator this does
/// not know answers no, which costs a saving and never an answer.
///
/// `a_commit_may_intervene` says the query commits part way through, which an operator handing on
/// many rows for one read cannot keep a slot across.
[[nodiscard]] inline auto KeepsSlotsFilledBelow(LogicalOperator const &op, bool a_commit_may_intervene) -> bool {
  auto const &table = impl::OperatorEvaluationTable::KeepsSlotsTable();
  auto const found = std::ranges::find(table, op.GetTypeInfo().id, &impl::OperatorEvaluationTable::Entry::type);
  if (found == table.end() || !found->keeps_slots) return false;
  return found->across_a_commit || !a_commit_may_intervene;
}

}  // namespace memgraph::query::plan
