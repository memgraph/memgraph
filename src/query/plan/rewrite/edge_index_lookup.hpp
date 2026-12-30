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

/// @file
/// This file provides a plan rewriter which replaces `ScanAll` and `Expand`
/// operations with `ScanAllByEdgeType` if possible. The public entrypoint is
/// `RewriteWithEdgeIndexRewriter`.

#pragma once

#include <algorithm>
#include <memory>
#include <optional>
#include <ranges>
#include <unordered_set>
#include <vector>

#include <gflags/gflags.h>

#include "query/db_accessor.hpp"
#include "query/plan/operator.hpp"
#include "query/plan/preprocess.hpp"
#include "query/plan/rewrite/general.hpp"
#include "query/plan/rewrite/order_by_elimination.hpp"
#include "storage/v2/id_types.hpp"

namespace memgraph::query::plan {

namespace impl {

template <class TDbAccessor>
class EdgeIndexRewriter final : public HierarchicalLogicalOperatorVisitor {
 public:
  EdgeIndexRewriter(SymbolTable *symbol_table, AstStorage *ast_storage, TDbAccessor *db,
                    bool parallel_execution = false, std::unordered_set<Symbol> inherited_bound_symbols = {})
      : symbol_table_(symbol_table),
        ast_storage_(ast_storage),
        db_(db),
        order_by_eliminator_(db, prev_ops_, parallel_execution),
        inherited_bound_symbols_(std::move(inherited_bound_symbols)) {}

  using HierarchicalLogicalOperatorVisitor::PostVisit;
  using HierarchicalLogicalOperatorVisitor::PreVisit;
  using HierarchicalLogicalOperatorVisitor::Visit;

  bool Visit(Once &) override { return true; }

  bool PreVisit(Filter &op) override {
    prev_ops_.push_back(&op);
    filters_.AddOperatorFilters(op.expression_, *symbol_table_, *ast_storage_);

    return true;
  }

  bool PostVisit(Filter &op) override {
    prev_ops_.pop_back();

    ExpressionRemovalResult removal = RemoveExpressions(op.expression_, filter_exprs_for_removal_, ast_storage_);
    op.expression_ = removal.trimmed_expression;
    if (op.expression_) {
      op.all_filters_ = Filters::FromExpression(op.expression_, *symbol_table_, *ast_storage_);
    }

    // Filters are pushed down as far as they can go.
    // If there is a Cartesian after, that means that the filter is working on data from both branches.
    // In that case, we need to convert the Cartesian into a Join
    if (removal.did_remove) {
      LogicalOperator *input = op.input().get();
      LogicalOperator *parent = &op;

      // Find first possible branching point
      while (input->HasSingleInput()) {
        parent = input;
        input = input->input().get();
      }

      const bool is_child_cartesian = input->GetTypeInfo() == Cartesian::kType;
      if (is_child_cartesian) {
        std::unordered_set<Symbol> modified_symbols;
        // Number of symbols is small
        for (const auto &filter : op.all_filters_) {
          modified_symbols.insert(filter.used_symbols.begin(), filter.used_symbols.end());
        }
        auto does_modify = [&]() {
          const auto &symbols = input->ModifiedSymbols(*symbol_table_);
          return std::ranges::any_of(
              symbols, [&modified_symbols](const auto &sym_in) { return modified_symbols.contains(sym_in); });
        };
        if (does_modify()) {
          // if we removed something from filter in front of a Cartesian, then we are doing a join from
          // 2 different branches
          auto *cartesian = dynamic_cast<Cartesian *>(input);
          auto indexed_join = std::make_shared<IndexedJoin>(cartesian->left_op_, cartesian->right_op_);
          parent->set_input(indexed_join);
        }
      }
    }

    if (!op.expression_) {
      // if we emptied all the expressions from the filter, then we don't need this operator anymore
      SetOnParent(op.input());
    }

    return true;
  }

  bool PreVisit(ScanAll &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(ScanAll &op) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(ScanAllByVertexProperty &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(ScanAllByVertexProperty &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(ScanAllByPointDistance &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(ScanAllByPointDistance &op) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(ScanAllByPointWithinbbox &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(ScanAllByPointWithinbbox &op) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(Expand &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(Expand &op) override {
    prev_ops_.pop_back();
    // The edge scan replaces the ScanAll and writes both endpoints: the ScanAll must bind the Expand's start node,
    // and the Expand's end node must be free.
    const auto *scan =
        op.input()->GetTypeInfo() == ScanAll::kType ? static_cast<const ScanAll *>(op.input().get()) : nullptr;
    if (!scan || scan->output_symbol_ != op.input_symbol_ || op.common_.existing_node) {
      return true;
    }

    ScanByEdgeCommon common{.edge_symbol = op.common_.edge_symbol,
                            .node1_symbol = op.input_symbol_,
                            .node2_symbol = op.common_.node_symbol,
                            .direction = op.common_.direction,
                            .edge_types = op.common_.edge_types};
    auto indexed_scan = TryGenScanByEdgeIndex(op, common);
    if (indexed_scan) {
      // The indexed scan keeps the ScanAll as its (possibly indirect) input: unlink it.
      auto current = indexed_scan;
      while (current->input().get() != scan) {
        current = current->input();
      }
      current->set_input(scan->input());

      TryRecordEdgeScan(indexed_scan.get());
      SetOnParent(std::move(indexed_scan));
    }
    return true;
  }

  bool PreVisit(ExpandVariable &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(ExpandVariable &expand) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(Merge &op) override {
    prev_ops_.push_back(&op);
    op.input()->Accept(*this);
    RewriteBranch(&op.merge_match_);
    return false;
  }

  bool PostVisit(Merge &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(Optional &op) override {
    prev_ops_.push_back(&op);
    op.input()->Accept(*this);
    RewriteBranch(&op.optional_);
    return false;
  }

  bool PostVisit(Optional &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(Cartesian &op) override {
    prev_ops_.push_back(&op);
    RewriteBranch(&op.left_op_);

    // we add the symbols that we encountered in the left part of the cartesian
    // the reason for that is that in right part of the cartesian, we could be
    // possibly using an indexed operation instead of a scan all
    additional_bound_symbols_.insert(op.left_symbols_.begin(), op.left_symbols_.end());
    op.right_op_->Accept(*this);

    return false;
  }

  bool PostVisit(Cartesian &) override {
    prev_ops_.pop_back();

    // clear cartesian symbols as we exited the cartesian operator
    additional_bound_symbols_.clear();

    return true;
  }

  bool PreVisit(IndexedJoin &op) override {
    prev_ops_.push_back(&op);
    RewriteBranch(&op.main_branch_);
    RewriteBranch(&op.sub_branch_);
    return false;
  }

  bool PostVisit(IndexedJoin &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(HashJoin &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(HashJoin &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(Union &op) override {
    prev_ops_.push_back(&op);
    RewriteBranch(&op.left_op_);
    RewriteBranch(&op.right_op_);
    return false;
  }

  bool PostVisit(Union &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(CreateNode &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(CreateNode &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(CreateExpand &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(CreateExpand &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(ScanAllByLabel &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(ScanAllByLabel &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(ScanAllByLabelProperties &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(ScanAllByLabelProperties &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(ScanAllById &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(ScanAllById &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(ScanAllByEdge &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(ScanAllByEdge &scan) override {
    prev_ops_.pop_back();
    auto indexed_scan = TryGenScanByEdgeIndex(scan, scan.common_);
    if (indexed_scan) {
      TryRecordEdgeScan(indexed_scan.get());
      SetOnParent(std::move(indexed_scan));
    }
    return true;
  }

  bool PreVisit(ScanAllByEdgeType &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(ScanAllByEdgeType &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(ScanAllByEdgeTypeProperty &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(ScanAllByEdgeTypeProperty &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(ScanAllByEdgeProperty &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(ScanAllByEdgeProperty &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(ScanAllByEdgeId &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(ScanAllByEdgeId &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(ConstructNamedPath &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(ConstructNamedPath &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(Produce &op) override {
    prev_ops_.push_back(&op);
    order_by_eliminator_.ResolveAliases(&op);
    return true;
  }

  bool PostVisit(Produce &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(PrefetchProperties &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(PrefetchProperties &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(EmptyResult &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(EmptyResult &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(Delete &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(Delete &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(SetProperty &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(SetProperty &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(SetProperties &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(SetProperties &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(SetLabels &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(SetLabels &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(RemoveProperty &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(RemoveProperty &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(RemoveLabels &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(RemoveLabels &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(EdgeUniquenessFilter &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(EdgeUniquenessFilter &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(Accumulate &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(Accumulate &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(Aggregate &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(Aggregate &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(Skip &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(Skip &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(Limit &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(Limit &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(OrderBy &op) override {
    prev_ops_.push_back(&op);
    order_by_eliminator_.PushOrderBy(op);
    return true;
  }

  bool PostVisit(OrderBy &op) override {
    prev_ops_.pop_back();
    if (order_by_eliminator_.TryEliminate()) {
      SetOnParent(op.input());
    }
    return true;
  }

  bool PreVisit(Unwind &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(Unwind &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(Distinct &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(Distinct &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(CallProcedure &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(CallProcedure &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(Foreach &op) override {
    prev_ops_.push_back(&op);
    op.input()->Accept(*this);
    RewriteBranch(&op.update_clauses_);
    return false;
  }

  bool PostVisit(Foreach &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(EvaluatePatternFilter &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(EvaluatePatternFilter & /*op*/) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(Apply &op) override {
    prev_ops_.push_back(&op);
    op.input()->Accept(*this);
    RewriteBranch(&op.subquery_, InheritedFor(op));
    return false;
  }

  bool PostVisit(Apply & /*op*/) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(LoadCsv &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(LoadCsv & /*op*/) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(LoadParquet &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(LoadParquet & /*op*/) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(LoadJsonl &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(LoadJsonl & /*op*/) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(RollUpApply &op) override {
    prev_ops_.push_back(&op);
    op.input()->Accept(*this);
    // The branch runs on the row the input produced, so it can use an index on what the input bound.
    RewriteBranch(&op.list_collection_branch_, InheritedFor(op));
    return false;
  }

  bool PostVisit(RollUpApply &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(Conditional &op) override {
    prev_ops_.push_back(&op);
    op.input()->Accept(*this);
    auto const inherited = InheritedFor(op);
    for (auto &branch : op.branches_) {
      for (auto &fold : branch.pattern_filters) RewriteBranch(&fold, inherited);
      RewriteBranch(&branch.plan, inherited);
    }
    return false;
  }

  bool PostVisit(Conditional &) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(PeriodicCommit &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(PeriodicCommit & /*op*/) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(PeriodicSubquery &op) override {
    prev_ops_.push_back(&op);
    op.input()->Accept(*this);
    RewriteBranch(&op.subquery_, InheritedFor(op));
    return false;
  }

  bool PostVisit(PeriodicSubquery & /*op*/) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(SetNestedProperty &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(SetNestedProperty & /*op*/) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(RemoveNestedProperty &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(RemoveNestedProperty & /*op*/) override {
    prev_ops_.pop_back();
    return true;
  }

  std::shared_ptr<LogicalOperator> new_root_;

 private:
  SymbolTable *symbol_table_;
  AstStorage *ast_storage_;
  TDbAccessor *db_;
  // Collected filters, pending for examination if they can be used for advanced
  // lookup operations (by index, node ID, ...).
  Filters filters_;
  // Expressions which no longer need a plain Filter operator.
  std::unordered_set<Expression *> filter_exprs_for_removal_;
  std::vector<LogicalOperator *> prev_ops_;
  OrderByEliminator<TDbAccessor> order_by_eliminator_;
  std::unordered_set<Symbol> additional_bound_symbols_;
  // See IndexLookupRewriter::inherited_bound_symbols_.
  std::unordered_set<Symbol> const inherited_bound_symbols_;

  struct ExpressionRangeResult {
    std::shared_ptr<LogicalOperator> input;
    ExpressionRange range;
  };

  auto MakeExpressionRange(PropertyFilter const &prop_filter, std::shared_ptr<LogicalOperator> const &input)
      -> ExpressionRangeResult {
    if (prop_filter.lower_bound_ || prop_filter.upper_bound_) {
      return {input, ExpressionRange::Range(prop_filter.lower_bound_, prop_filter.upper_bound_)};
    }
    switch (prop_filter.type_) {
      case PropertyFilter::Type::REGEX_MATCH:
        return {input, ExpressionRange::RegexMatch(prop_filter.value_)};
      case PropertyFilter::Type::STARTS_WITH:
        return {input, ExpressionRange::StartsWith(prop_filter.value_)};
      case PropertyFilter::Type::CONTAINS:
        return {input, ExpressionRange::Contains(prop_filter.value_)};
      case PropertyFilter::Type::ENDS_WITH:
        return {input, ExpressionRange::EndsWith(prop_filter.value_)};
      case PropertyFilter::Type::IN: {
        auto *membership_list = utils::Downcast<ListLiteral>(prop_filter.value_);
        auto unwound = UnwindMembershipList(*symbol_table_, ast_storage_, input, prop_filter.value_);
        return {std::move(unwound.op), ExpressionRange::In(unwound.element, membership_list)};
      }
      case PropertyFilter::Type::IS_NOT_NULL:
        return {input, ExpressionRange::IsNotNull()};
      default:
        MG_ASSERT(prop_filter.value_, "Property filter should either have bounds or a value expression.");
        return {input, ExpressionRange::Equal(prop_filter.value_)};
    }
  }

  /// Try to record a newly-created edge scan for ORDER BY elimination.
  /// GenScanByEdgeIndex may wrap the scan in a Filter (for edge-type checking
  /// on global property indexes), so we look through one level of Filter.
  /// Dispatches to NotifyScan with the concrete scan type, or std::nullopt if
  /// the operator is not an ordered edge scan.
  void TryRecordEdgeScan(LogicalOperator *op) {
    using ProvidedScan = typename OrderByEliminator<TDbAccessor>::ProvidedScan;
    const auto *target = (op->GetTypeInfo() == Filter::kType) ? op->input().get() : op;

    // A value scan fed by an Unwind is invoked once per unwound element (e.g.
    // an `x IN list` lowering, or a user UNWIND driving the lookup). When the
    // lookup value derives from the element the results follow element order,
    // not property order, so the scan cannot be assumed to provide ordered
    // iteration and must not eliminate an ORDER BY. Suppressing is conservative:
    // if the value is element-independent the scan is still ordered, but at
    // worst we keep an unnecessary sort rather than risk dropping a needed one.
    if (target->input() && target->input()->GetTypeInfo() == Unwind::kType) {
      order_by_eliminator_.NotifyScan(std::nullopt);
      return;
    }

    std::optional<ProvidedScan> scan;
    if (const auto *etp = dynamic_cast<const ScanAllByEdgeTypeProperty *>(target)) {
      scan = etp;
    } else if (const auto *ep = dynamic_cast<const ScanAllByEdgeProperty *>(target)) {
      scan = ep;
    }
    order_by_eliminator_.NotifyScan(scan);
  }

  struct EdgeTypePropertyIndexInfo {
    std::optional<LabelIx> edge_type_from_filter{};
    std::optional<storage::EdgeTypeId> edge_type_from_relationship{};
    // FilterInfo with PropertyFilter.
    FilterInfo filter;
    int64_t edge_count;
  };

  struct EdgePropertyIndexInfo {
    // FilterInfo with PropertyFilter.
    FilterInfo filter;
    int64_t edge_count;
  };

  struct CandidateIndex {
    std::optional<LabelIx> edge_type_from_filter{};
    std::optional<storage::EdgeTypeId> edge_type_from_relationship{};
    PropertyIx property;
    FilterInfo filter;
  };

  storage::EdgeTypeId GetEdgeType(const EdgeTypeIx &edge_type) { return db_->NameToEdgeType(edge_type.name); }

  storage::EdgeTypeId GetEdgeType(const LabelIx &edge_type) {
    return storage::EdgeTypeId::FromUint(db_->NameToLabel(edge_type.name).AsUint());
  }

  storage::EdgeTypeId GetEdgeType(const EdgeTypePropertyIndexInfo &info) {
    return info.edge_type_from_filter.has_value() ? GetEdgeType(info.edge_type_from_filter.value())
                                                  : info.edge_type_from_relationship.value();
  }

  storage::EdgeTypeId GetEdgeType(const CandidateIndex &candidate) {
    return candidate.edge_type_from_filter.has_value() ? GetEdgeType(candidate.edge_type_from_filter.value())
                                                       : candidate.edge_type_from_relationship.value();
  }

  bool FoundIndexWithFilteredLabel(const EdgeTypePropertyIndexInfo &info) {
    return info.edge_type_from_filter.has_value();
  }

  EdgeTypePropertyIndexInfo ConstructEdgeTypePropertyIndexInfo(CandidateIndex candidate, int64_t edge_count) {
    if (candidate.edge_type_from_relationship.has_value()) {
      return EdgeTypePropertyIndexInfo{.edge_type_from_relationship = candidate.edge_type_from_relationship,
                                       .filter = candidate.filter,
                                       .edge_count = edge_count};
    }

    return EdgeTypePropertyIndexInfo{
        .edge_type_from_filter = candidate.edge_type_from_filter, .filter = candidate.filter, .edge_count = edge_count};
  }

  EdgePropertyIndexInfo ConstructEdgePropertyIndexInfo(CandidateIndex candidate, int64_t edge_count) {
    return EdgePropertyIndexInfo{.filter = candidate.filter, .edge_count = edge_count};
  }

  storage::PropertyId GetProperty(const PropertyIx &prop) { return db_->NameToProperty(prop.name); }

  // A scan bound is evaluated where the scan runs, so a filter whose value expression reads a symbol
  // this branch does not have cannot key one. The node rewriter checks this the same way; without it
  // the planner emits a scan it cannot execute and every candidate plan is rejected as invalid.
  static bool AreBound(const std::unordered_set<Symbol> &bound_symbols, const auto &used_symbols) {
    return std::ranges::all_of(used_symbols, [&bound_symbols](Symbol const &s) { return bound_symbols.contains(s); });
  }

  std::vector<CandidateIndex> GetCandidateIndicesFromFilter(const Symbol &symbol,
                                                            const std::unordered_set<Symbol> &bound_symbols) {
    std::vector<CandidateIndex> candidate_indices{};
    for (const auto &edge_type : filters_.FilteredLabels(symbol)) {
      for (const auto &filter : filters_.PropertyFilters(symbol)) {
        if (filter.property_filter->is_symbol_in_value_ || !AreBound(bound_symbols, filter.used_symbols) ||
            IsCorrelatedStringPredicate(symbol, filter)) {
          // Skip filter expressions which use the symbol whose property we are
          // looking up or aren't bound. We cannot scan by such expressions. For
          // example, in `n.a = 2 + n.b` both sides of `=` refer to `n`, so we
          // cannot scan `n` by property index.
          continue;
        }

        // Edge indexes are single-property; a nested lookup like `e.a.b` has a
        // multi-element path that no edge index covers, so it must stay a Filter
        // rather than be misread as a filter on the outer key.
        if (filter.property_filter->property_ids_.path.size() != 1) {
          continue;
        }
        const auto &property = filter.property_filter->property_ids_.path[0];
        if (!db_->EdgeTypePropertyIndexReady(GetEdgeType(edge_type), GetProperty(property))) {
          continue;
        }
        candidate_indices.push_back({.edge_type_from_filter = edge_type, .property = property, .filter = filter});
      }
    }

    return candidate_indices;
  }

  std::vector<CandidateIndex> GetCandidatePropertyIndicesFromFilter(const Symbol &symbol,
                                                                    const std::unordered_set<Symbol> &bound_symbols) {
    std::vector<CandidateIndex> candidate_indices{};
    for (const auto &filter : filters_.PropertyFilters(symbol)) {
      if (filter.property_filter->is_symbol_in_value_ || !AreBound(bound_symbols, filter.used_symbols) ||
          IsCorrelatedStringPredicate(symbol, filter)) {
        // Skip filter expressions which use the symbol whose property we are
        // looking up or aren't bound. We cannot scan by such expressions. For
        // example, in `n.a = 2 + n.b` both sides of `=` refer to `n`, so we
        // cannot scan `n` by property index.
        continue;
      }

      // Skip nested lookups: a single-property edge index cannot cover a multi-element path.
      if (filter.property_filter->property_ids_.path.size() != 1) {
        continue;
      }
      const auto &property = filter.property_filter->property_ids_.path[0];
      if (!db_->EdgePropertyIndexReady(GetProperty(property))) {
        continue;
      }
      candidate_indices.push_back({.property = property, .filter = filter});
    }

    return candidate_indices;
  }

  std::vector<CandidateIndex> GetCandidateIndicesFromRelationship(
      const Symbol &symbol, const std::optional<storage::EdgeTypeId> edge_type_from_relationship,
      const std::unordered_set<Symbol> &bound_symbols) {
    std::vector<CandidateIndex> candidate_indices{};
    for (const auto &filter : filters_.PropertyFilters(symbol)) {
      if (filter.property_filter->is_symbol_in_value_ || !AreBound(bound_symbols, filter.used_symbols) ||
          IsCorrelatedStringPredicate(symbol, filter)) {
        // Skip filter expressions which use the symbol whose property we are
        // looking up or aren't bound. We cannot scan by such expressions. For
        // example, in `n.a = 2 + n.b` both sides of `=` refer to `n`, so we
        // cannot scan `n` by property index.
        continue;
      }

      // Skip nested lookups: a single-property edge index cannot cover a multi-element path.
      if (filter.property_filter->property_ids_.path.size() != 1) {
        continue;
      }
      const auto &property = filter.property_filter->property_ids_.path[0];
      if (!db_->EdgeTypePropertyIndexReady(edge_type_from_relationship.value(), GetProperty(property))) {
        continue;
      }
      candidate_indices.push_back(
          {.edge_type_from_relationship = edge_type_from_relationship.value(), .property = property, .filter = filter});
    }

    return candidate_indices;
  }

  std::vector<CandidateIndex> GetCandidateIndices(const Symbol &symbol,
                                                  const std::optional<storage::EdgeTypeId> edge_type_from_relationship,
                                                  const std::unordered_set<Symbol> &bound_symbols) {
    if (edge_type_from_relationship) {
      return GetCandidateIndicesFromRelationship(symbol, edge_type_from_relationship, bound_symbols);
    } else {
      return GetCandidateIndicesFromFilter(symbol, bound_symbols);
    }
  }

  std::vector<CandidateIndex> GetCandidatePropertyIndices(const Symbol &symbol,
                                                          const std::unordered_set<Symbol> &bound_symbols) {
    return GetCandidatePropertyIndicesFromFilter(symbol, bound_symbols);
  }

  std::optional<LabelIx> FindBestEdgeTypeIndex(const std::unordered_set<LabelIx> &edge_types) {
    MG_ASSERT(!edge_types.empty(), "Trying to find the best edge type without any edge types.");

    std::optional<LabelIx> best_edge_type;
    for (const auto &edge_type : edge_types) {
      if (!db_->EdgeTypeIndexReady(GetEdgeType(edge_type))) continue;
      if (!best_edge_type) {
        best_edge_type = edge_type;
        continue;
      }
      if (db_->EdgesCount(GetEdgeType(edge_type)) < db_->EdgesCount(GetEdgeType(*best_edge_type)))
        best_edge_type = edge_type;
    }
    return best_edge_type;
  }

  std::optional<EdgeTypePropertyIndexInfo> FindBestEdgeTypePropertyIndex(
      const Symbol &symbol, const std::optional<storage::EdgeTypeId> edge_type_from_relationship,
      const std::unordered_set<Symbol> &bound_symbols) {
    auto candidate_indices = GetCandidateIndices(symbol, edge_type_from_relationship, bound_symbols);

    std::optional<EdgeTypePropertyIndexInfo> found;
    for (const auto &candidate_index : candidate_indices) {
      int64_t edge_count = db_->EdgesCount(GetEdgeType(candidate_index), GetProperty(candidate_index.property));
      if (!found || edge_count < found->edge_count) {
        found = ConstructEdgeTypePropertyIndexInfo(candidate_index, edge_count);
      }
    }
    return found;
  }

  std::optional<EdgePropertyIndexInfo> FindBestEdgePropertyIndex(const Symbol &symbol,
                                                                 const std::unordered_set<Symbol> &bound_symbols) {
    auto candidate_indices = GetCandidatePropertyIndices(symbol, bound_symbols);

    std::optional<EdgePropertyIndexInfo> found;
    for (const auto &candidate_index : candidate_indices) {
      int64_t edge_count = db_->EdgesCount(GetProperty(candidate_index.property));
      if (!found || edge_count < found->edge_count) {
        found = ConstructEdgePropertyIndexInfo(candidate_index, edge_count);
      }
    }
    return found;
  }

  bool DefaultPreVisit() override { throw utils::NotYetImplemented("Operator not yet covered by EdgeIndexRewriter"); }

  template <class TOperator>
  auto GenScanByEdgeIndex(const TOperator &op, const ScanByEdgeCommon &common) -> std::shared_ptr<LogicalOperator> {
    const auto &input = op.input();
    const auto &view = op.view_;

    const auto &modified_symbols = op.ModifiedSymbols(*symbol_table_);

    std::unordered_set<Symbol> bound_symbols(modified_symbols.begin(), modified_symbols.end());
    bound_symbols.insert(additional_bound_symbols_.begin(), additional_bound_symbols_.end());
    bound_symbols.insert(inherited_bound_symbols_.begin(), inherited_bound_symbols_.end());

    auto are_bound = [&bound_symbols](const auto &used_symbols) {
      for (const auto &used_symbol : used_symbols) {
        if (!bound_symbols.contains(used_symbol)) {
          return false;
        }
      }
      return true;
    };

    for (const auto &filter : filters_.IdFilters(common.edge_symbol)) {
      if (filter.id_filter->is_symbol_in_value_ || !are_bound(filter.used_symbols)) continue;
      // ScanAllByEdgeId carries no edge types, and we erase the id filter below,
      // so a typed pattern must keep its Expand instead of matching the wrong edge.
      if (!common.edge_types.empty()) continue;
      auto *value = filter.id_filter->value_;
      filter_exprs_for_removal_.insert(filter.expression);
      filters_.EraseFilter(filter);
      if (filter.id_filter->type_ == IdFilter::Type::IN) {
        auto unwound = UnwindMembershipList(*symbol_table_, ast_storage_, input, value);
        return std::make_unique<ScanAllByEdgeId>(std::move(unwound.op),
                                                 common.edge_symbol,
                                                 common.node1_symbol,
                                                 common.node2_symbol,
                                                 common.direction,
                                                 unwound.element,
                                                 view,
                                                 /*expects_string_id=*/false);
      }
      return std::make_unique<ScanAllByEdgeId>(input,
                                               common.edge_symbol,
                                               common.node1_symbol,
                                               common.node2_symbol,
                                               common.direction,
                                               value,
                                               view,
                                               filter.id_filter->expects_string_id_);
    }

    if (common.edge_types.size() > 1) {
      // we don't know how to resolve if there can be either of multiple edge types
      return nullptr;
    }

    std::optional<storage::EdgeTypeId> edge_type_from_relationship{};
    if (!common.edge_types.empty()) {
      // if there is already something in a relationship, we will consider that one first, rather
      // than the filters
      edge_type_from_relationship.emplace(common.edge_types[0]);
    }

    const auto filter_edge_types = filters_.FilteredLabels(common.edge_symbol);

    auto found_index = FindBestEdgeTypePropertyIndex(common.edge_symbol, edge_type_from_relationship, bound_symbols);
    if (found_index) {
      // Copy the property filter and then erase it from filters.
      const auto prop_filter = *found_index->filter.property_filter;
      if (!PropertyFilter::RequiresPostFilterOnEdgeScan(prop_filter.type_)) {
        filter_exprs_for_removal_.insert(found_index->filter.expression);
      }
      filters_.EraseFilter(found_index->filter);
      if (FoundIndexWithFilteredLabel(found_index.value())) {
        std::vector<Expression *> removed_expressions;
        filters_.EraseLabelFilter(common.edge_symbol, found_index->edge_type_from_filter.value(), &removed_expressions);
        filter_exprs_for_removal_.insert(removed_expressions.begin(), removed_expressions.end());
      }
      auto [scan_input, range] = MakeExpressionRange(prop_filter, input);
      return std::make_unique<ScanAllByEdgeTypeProperty>(scan_input,
                                                         common.edge_symbol,
                                                         common.node1_symbol,
                                                         common.node2_symbol,
                                                         common.direction,
                                                         GetEdgeType(found_index.value()),
                                                         GetProperty(prop_filter.property_ids_.path[0]),
                                                         std::move(range),
                                                         view);
    }

    // if no edge type property index found, we try to see if we can add an index from the relationship
    if (edge_type_from_relationship.has_value() && db_->EdgeTypeIndexReady(edge_type_from_relationship.value())) {
      return std::make_unique<ScanAllByEdgeType>(input,
                                                 common.edge_symbol,
                                                 common.node1_symbol,
                                                 common.node2_symbol,
                                                 common.direction,
                                                 edge_type_from_relationship.value(),
                                                 view);
    }

    // if there was no edge type found in the relationship, then see in the filters if any
    if (!filter_edge_types.empty()) {
      auto maybe_edge_type = FindBestEdgeTypeIndex(filter_edge_types);
      if (maybe_edge_type) {
        const auto &edge_type = *maybe_edge_type;

        std::vector<Expression *> removed_expressions;
        filters_.EraseLabelFilter(common.edge_symbol, edge_type, &removed_expressions);
        filter_exprs_for_removal_.insert(removed_expressions.begin(), removed_expressions.end());
        return std::make_unique<ScanAllByEdgeType>(input,
                                                   common.edge_symbol,
                                                   common.node1_symbol,
                                                   common.node2_symbol,
                                                   common.direction,
                                                   GetEdgeType(edge_type),
                                                   view);
      }
    }

    auto found_property_index = FindBestEdgePropertyIndex(common.edge_symbol, bound_symbols);
    if (!found_property_index) {
      return nullptr;
    }

    auto const build_scan_edgeproperty = [&]() -> std::shared_ptr<LogicalOperator> {
      // Copy the property filter and then erase it from filters.
      const auto prop_filter = *found_property_index->filter.property_filter;
      if (!PropertyFilter::RequiresPostFilterOnEdgeScan(prop_filter.type_)) {
        filter_exprs_for_removal_.insert(found_property_index->filter.expression);
      }
      filters_.EraseFilter(found_property_index->filter);
      auto [scan_input, range] = MakeExpressionRange(prop_filter, input);
      return std::make_shared<ScanAllByEdgeProperty>(scan_input,
                                                     common.edge_symbol,
                                                     common.node1_symbol,
                                                     common.node2_symbol,
                                                     common.direction,
                                                     GetProperty(prop_filter.property_ids_.path[0]),
                                                     std::move(range),
                                                     view);
    };

    std::shared_ptr<LogicalOperator> result = build_scan_edgeproperty();

    if (!common.edge_types.empty()) {
      // Need to convert storage EdgeTypeId into EdgeTypeIx
      auto const id_to_ix = [&](const storage::EdgeTypeId et) -> EdgeTypeIx {
        return ast_storage_->GetEdgeTypeIx(db_->EdgeTypeToName(et));
      };
      auto valid_edge_types =
          common.edge_types | std::ranges::views::transform(id_to_ix) | std::ranges::to<std::vector>();

      // build new filter
      auto *edge_identifier = ast_storage_->Create<Identifier>(common.edge_symbol.name());
      edge_identifier->MapTo(common.edge_symbol);
      auto *test = ast_storage_->Create<EdgeTypesTest>(edge_identifier, std::move(valid_edge_types));
      auto filter = std::make_shared<Filter>(result, std::vector<std::shared_ptr<LogicalOperator>>{}, test);

      // Need to populate the all_filters
      auto all_filters = Filters::FromExpression(filter->expression_, *symbol_table_, *ast_storage_);
      filter->all_filters_ = std::move(all_filters);
      result = std::move(filter);
    }

    return result;
  }

  /// GenScanByEdgeIndex, unless the scan would replace the direct child of a HashJoin, which SetOnParent cannot do:
  /// either `op` itself, or a Filter above it that the scan leaves without a condition.
  template <class TOperator>
  auto TryGenScanByEdgeIndex(const TOperator &op, const ScanByEdgeCommon &common) -> std::shared_ptr<LogicalOperator> {
    const auto is_hash_join = [](const LogicalOperator *ancestor) {
      return ancestor->GetTypeInfo() == HashJoin::kType;
    };
    if (std::ranges::none_of(prev_ops_, is_hash_join)) return GenScanByEdgeIndex(op, common);
    if (is_hash_join(prev_ops_.back())) return nullptr;

    auto filters_before = filters_;
    auto removals_before = filter_exprs_for_removal_;
    auto indexed_scan = GenScanByEdgeIndex(op, common);
    if (!indexed_scan) return nullptr;

    for (const auto &[parent, child] : std::views::pairwise(prev_ops_)) {
      if (!is_hash_join(parent) || child->GetTypeInfo() != Filter::kType) continue;
      auto *condition = static_cast<const Filter *>(child)->expression_;
      // Workaround, only to avoid a crash: PostVisit(Filter) would remove this Filter, because no condition is left,
      // and SetOnParent cannot put the scan under the HashJoin. The TODO at SetOnParent describes the real fix.
      if (!RemoveExpressions(condition, filter_exprs_for_removal_, ast_storage_).trimmed_expression) {
        filters_ = std::move(filters_before);
        filter_exprs_for_removal_ = std::move(removals_before);
        return nullptr;
      }
    }
    return indexed_scan;
  }

  // TODO: Handle a HashJoin parent here, then delete TryGenScanByEdgeIndex. A HashJoin has two inputs, so this function
  // must know which side it replaces.
  // Fix two other defects first. In both, the index scan searches for a value that does not exist yet, so it finds no
  // edge and the query silently loses rows. Examples with an index on :R(k):
  //  - The search value is a property of the edge's own end node, which is unknown until the scan finds the edge:
  //      MATCH (c:C), (a)-[r:R]->(b) WHERE a.v = c.v AND r.k = b.v RETURN r
  //  - The search value comes from a WHERE after a SET. The scan runs before the SET, so no edge has the value yet, and
  //    the SET writes nothing:
  //      MATCH (c:C), (a)-[r:R]->(b) WHERE a.v = c.v SET r.k = 7 WITH * WHERE r.k = 7 RETURN r
  // Both queries are right today only because TryGenScanByEdgeIndex does not use the index under the HashJoin.
  void SetOnParent(const std::shared_ptr<LogicalOperator> &input) {
    MG_ASSERT(input);
    if (prev_ops_.empty()) {
      MG_ASSERT(!new_root_);
      new_root_ = input;
      return;
    }

    auto *parent = prev_ops_.back();
    if (parent->HasSingleInput()) {
      parent->set_input(input);
      return;
    }

    if (parent->GetTypeInfo() == Cartesian::kType) {
      auto *parent_cartesian = dynamic_cast<Cartesian *>(parent);
      parent_cartesian->right_op_ = input;
      parent_cartesian->right_symbols_ = input->ModifiedSymbols(*symbol_table_);
      return;
    }

    if (parent->GetTypeInfo() == plan::RollUpApply::kType) {
      auto *parent_rollup = dynamic_cast<plan::RollUpApply *>(parent);
      parent_rollup->input_ = input;
      return;
    }

    // if we're sure that we want to set on parent, this should never happen
    LOG_FATAL("Error during index rewriting of the query!");
  }

  // A subquery branch additionally inherits whatever its input side has bound.
  auto InheritedFor(const LogicalOperator &op) const -> std::unordered_set<Symbol> {
    auto const input_symbols = op.input()->ModifiedSymbols(*symbol_table_);
    return {input_symbols.begin(), input_symbols.end()};
  }

  // Every branch gets a fresh rewriter, so what this one inherited has to be handed down explicitly or
  // a Union/Merge/Optional branch inside a subquery would lose the enclosing scope again.
  void RewriteBranch(std::shared_ptr<LogicalOperator> *branch, std::unordered_set<Symbol> inherited = {}) {
    inherited.insert(inherited_bound_symbols_.begin(), inherited_bound_symbols_.end());
    EdgeIndexRewriter<TDbAccessor> rewriter(symbol_table_, ast_storage_, db_, false, std::move(inherited));
    (*branch)->Accept(rewriter);
    if (rewriter.new_root_) {
      *branch = rewriter.new_root_;
    }
  }
};

}  // namespace impl

template <class TDbAccessor>
std::unique_ptr<LogicalOperator> RewriteWithEdgeIndexRewriter(std::unique_ptr<LogicalOperator> root_op,
                                                              SymbolTable *symbol_table, AstStorage *ast_storage,
                                                              TDbAccessor *db, bool parallel_execution = false) {
  impl::EdgeIndexRewriter<TDbAccessor> rewriter(symbol_table, ast_storage, db, parallel_execution);
  root_op->Accept(rewriter);
  if (rewriter.new_root_) {
    return rewriter.new_root_->Clone(ast_storage);
  }
  return root_op;
}

}  // namespace memgraph::query::plan
