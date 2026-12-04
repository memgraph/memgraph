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

#include <cstdint>
#include <ostream>
#include <string>

#include "query/plan/operator.hpp"

namespace memgraph::query::plan {

/// Whether an action reaches the graph, and in which direction.
///
/// NONE describes an action that neither reads the graph nor writes it, R one that reads, W one
/// that writes, and RW one that does both.
enum class RWType : uint8_t { NONE, R, W, RW };

namespace detail {

/// What a plan's operators have said so far, and the one rule for combining a further answer with
/// it. Held apart from the operators' own answers so that a specialisation below can reach it.
struct RWTypeState : public virtual HierarchicalLogicalOperatorVisitor {
  using HierarchicalLogicalOperatorVisitor::PostVisit;
  using HierarchicalLogicalOperatorVisitor::PreVisit;
  using HierarchicalLogicalOperatorVisitor::Visit;

  using RWType = plan::RWType;

  RWType type{RWType::NONE};

  void UpdateType(RWType op_type);
};

}  // namespace detail

/// Names what one operator's own action does to the graph.
// NOLINTNEXTLINE(bugprone-macro-parentheses)
#define MG_RW_TYPE(TOp, Answer) \
  template <>                   \
  struct OperatorRWType<TOp> : detail::Answer {}

/// Names the branches the walk goes down, for an operator holding more than one.
// NOLINTNEXTLINE(bugprone-macro-parentheses)
#define MG_RW_BRANCHES(TOp, ...) \
  template <>                    \
  struct OperatorRWType<TOp> : detail::VisitsBranches<__VA_ARGS__> {}

/// Whether one operator's own action reads the graph, writes it, both, or neither, and whether the
/// walk carries on into what it reads from. An operator holding branches walks each itself.
///
/// Every operator says so below, and one saying nothing is a compile error rather than an action
/// nobody counted: a plan built from operators that name no type is reported as touching no graph
/// at all.
template <class TOperator>
struct OperatorRWType;

namespace detail {

/// An operator whose own action is one type, and whose single input the walk carries on into.
template <RWType kType, bool kContinueVisiting = true>
struct Contributes {
  static bool Visit(LogicalOperator &, RWTypeState &state) {
    state.UpdateType(kType);
    return kContinueVisiting;
  }
};

/// Neither reads the graph nor writes it. Covers an operator working on rows an operator below
/// produced, and one reading a source that is not the graph.
using TouchesNoGraph = Contributes<RWType::NONE>;
using Reads = Contributes<RWType::R>;
using Writes = Contributes<RWType::W>;
/// Both reads and writes, which is the answer for a whole plan whatever lies below, so the walk
/// stops here.
using ReadsAndWrites = Contributes<RWType::RW, false>;

/// Walks each of an operator's branches and stops, which is how an operator with more than one
/// input answers for all of them.
template <auto... kBranches>
struct VisitsBranches {
  static bool Visit(auto &op, RWTypeState &state) {
    (((op.*kBranches)->Accept(state)), ...);
    return false;
  }
};

}  // namespace detail

MG_RW_TYPE(Once, TouchesNoGraph);
MG_RW_TYPE(CreateNode, Writes);
MG_RW_TYPE(CreateExpand, ReadsAndWrites);
MG_RW_TYPE(ScanAll, Reads);
MG_RW_TYPE(ScanAllByLabel, Reads);
MG_RW_TYPE(ScanAllByLabelProperties, Reads);
MG_RW_TYPE(ScanAllById, Reads);
MG_RW_TYPE(ScanAllByEdge, Reads);
MG_RW_TYPE(ScanAllByEdgeType, Reads);
MG_RW_TYPE(ScanAllByEdgeTypeProperty, Reads);
MG_RW_TYPE(ScanAllByEdgeProperty, Reads);
MG_RW_TYPE(ScanAllByEdgeId, Reads);
MG_RW_TYPE(ScanAllByVertexProperty, Reads);
MG_RW_TYPE(ScanAllByPointDistance, Reads);
MG_RW_TYPE(ScanAllByPointWithinbbox, Reads);
MG_RW_TYPE(Expand, Reads);
MG_RW_TYPE(ExpandVariable, Reads);
MG_RW_TYPE(ConstructNamedPath, Reads);
MG_RW_TYPE(Filter, TouchesNoGraph);
MG_RW_TYPE(Produce, TouchesNoGraph);
MG_RW_TYPE(Delete, Writes);
MG_RW_TYPE(SetProperty, Writes);
MG_RW_TYPE(SetProperties, Writes);
MG_RW_TYPE(SetLabels, Writes);
MG_RW_TYPE(RemoveProperty, Writes);
MG_RW_TYPE(RemoveLabels, Writes);
MG_RW_TYPE(EdgeUniquenessFilter, TouchesNoGraph);
MG_RW_TYPE(Accumulate, TouchesNoGraph);
MG_RW_TYPE(Aggregate, TouchesNoGraph);
MG_RW_TYPE(Skip, TouchesNoGraph);
MG_RW_TYPE(Limit, TouchesNoGraph);
MG_RW_TYPE(OrderBy, TouchesNoGraph);
MG_RW_TYPE(Merge, ReadsAndWrites);
MG_RW_TYPE(Optional, TouchesNoGraph);
MG_RW_TYPE(Unwind, TouchesNoGraph);
MG_RW_TYPE(CardinalityScale, TouchesNoGraph);
MG_RW_TYPE(Distinct, TouchesNoGraph);
MG_RW_BRANCHES(Union, &Union::left_op_, &Union::right_op_);
MG_RW_BRANCHES(Cartesian, &Cartesian::left_op_, &Cartesian::right_op_);

template <>
struct OperatorRWType<CallProcedure> {
  static bool Visit(CallProcedure &op, detail::RWTypeState &state) {
    if (op.graph_access_ == GraphAccess::Write) {
      state.UpdateType(RWType::RW);
      return false;
    }
    state.UpdateType(RWType::R);
    return true;
  }
};

MG_RW_TYPE(LoadCsv, TouchesNoGraph);
MG_RW_TYPE(Foreach, ReadsAndWrites);
MG_RW_TYPE(EmptyResult, TouchesNoGraph);

/// The pattern it folds to a value is a plan of its own, which the operator holding this one walks.
MG_RW_TYPE(EvaluatePatternFilter, TouchesNoGraph);
MG_RW_BRANCHES(Apply, &Apply::input_, &Apply::subquery_);
MG_RW_BRANCHES(IndexedJoin, &IndexedJoin::main_branch_, &IndexedJoin::sub_branch_);
MG_RW_BRANCHES(HashJoin, &HashJoin::left_op_, &HashJoin::right_op_);
MG_RW_BRANCHES(RollUpApply, &RollUpApply::input_, &RollUpApply::list_collection_branch_);
MG_RW_TYPE(Conditional, TouchesNoGraph);
MG_RW_TYPE(PeriodicCommit, TouchesNoGraph);
MG_RW_BRANCHES(PeriodicSubquery, &PeriodicSubquery::input_, &PeriodicSubquery::subquery_);
MG_RW_TYPE(SetNestedProperty, Writes);
MG_RW_TYPE(RemoveNestedProperty, Writes);
MG_RW_TYPE(LoadParquet, TouchesNoGraph);
MG_RW_TYPE(LoadJsonl, TouchesNoGraph);
MG_RW_TYPE(AggregateParallel, TouchesNoGraph);
MG_RW_TYPE(OrderByParallel, TouchesNoGraph);
MG_RW_TYPE(ScanParallel, Reads);
MG_RW_TYPE(ScanParallelByLabel, Reads);
MG_RW_TYPE(ScanParallelByLabelProperties, Reads);
MG_RW_TYPE(ScanParallelByEdge, Reads);
MG_RW_TYPE(ScanParallelByEdgeType, Reads);
MG_RW_TYPE(ScanParallelByEdgeTypeProperty, Reads);
MG_RW_TYPE(ScanParallelByEdgeProperty, Reads);
MG_RW_TYPE(ScanParallelByVertexProperty, Reads);

/// A chunk of a scan an operator above hands out, which the scan itself has already answered for.
MG_RW_TYPE(ScanChunk, TouchesNoGraph);
MG_RW_TYPE(ScanChunkByEdge, TouchesNoGraph);
MG_RW_TYPE(ParallelMerge, TouchesNoGraph);

/// Reading properties of records an operator below produced is not a read of the graph in its own
/// right: whatever produced those records has said so itself.
MG_RW_TYPE(CacheProperties, TouchesNoGraph);

#undef MG_RW_TYPE
#undef MG_RW_BRANCHES

namespace detail {

/// Declares one `PreVisit` per operator, each asking that operator what it does. Recursive so that
/// the set it declares is the set it is given, leaving no operator to a default that would count
/// its action as nothing.
template <class TBase, class... TOperators>
struct DeclaresRWTypes;

template <class TBase>
struct DeclaresRWTypes<TBase> : TBase {};

template <class TBase, class THead, class... TTail>
struct DeclaresRWTypes<TBase, THead, TTail...> : DeclaresRWTypes<TBase, TTail...> {
  using DeclaresRWTypes<TBase, TTail...>::PreVisit;

  bool PreVisit(THead &op) override { return OperatorRWType<THead>::Visit(op, *this); }
};

/// The operators the visitor is built from, taken from the visitor itself so that this cannot name
/// a different set.
template <class TBase, class TVisitor>
struct DeclaresEveryVisitedOperator;

template <class TBase, class... TOperators>
struct DeclaresEveryVisitedOperator<TBase, utils::CompositeVisitor<TOperators...>> {
  static_assert((requires(TOperators &op, RWTypeState &state) { OperatorRWType<TOperators>::Visit(op, state); } && ...),
                "every logical operator has to say whether it reads or writes the graph: give it an OperatorRWType "
                "specialisation");

  using Type = DeclaresRWTypes<TBase, TOperators...>;
};

}  // namespace detail

struct ReadWriteTypeChecker
    : public detail::DeclaresEveryVisitedOperator<detail::RWTypeState, LogicalOperatorCompositeVisitor>::Type {
  ReadWriteTypeChecker() = default;

  ReadWriteTypeChecker(const ReadWriteTypeChecker &) = delete;
  ReadWriteTypeChecker(ReadWriteTypeChecker &&) = delete;

  ReadWriteTypeChecker &operator=(const ReadWriteTypeChecker &) = delete;
  ReadWriteTypeChecker &operator=(ReadWriteTypeChecker &&) = delete;

  void InferRWType(LogicalOperator &root);
  static std::string TypeToString(const RWType type);

  bool Visit(Once &) override;
};

/// Reaching storage is a different question from reading the graph: a call to a procedure that declared
/// it touches no graph stays a read, which is what clients and the read counters are told, but it reaches
/// no storage. Derives from ReadWriteTypeChecker so every other operator keeps one classification, and an
/// operator added later is covered by the type it declares there.
struct StorageAccessChecker : ReadWriteTypeChecker {
  using ReadWriteTypeChecker::PreVisit;

  bool PreVisit(CallProcedure &op) override;
};

/// True if executing `plan` needs a storage transaction.
bool PlanRequiresStorageAccess(const LogicalOperator &plan);

inline std::ostream &operator<<(std::ostream &os, RWType type) {
  switch (type) {
    using enum RWType;
    case NONE:
      return os << "NONE";
    case R:
      return os << "READ";
    case W:
      return os << "WRITE";
    case RW:
      return os << "READ-WRITE";
  }
  return os;
}

}  // namespace memgraph::query::plan
