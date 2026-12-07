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
/// This file provides a plan rewriter which replaces `Filter` and `ScanAll`
/// operations with `ScanAllBy<Index>` if possible. The public entrypoint is
/// `RewriteWithIndexLookup`.

#pragma once

#include <algorithm>
#include <cmath>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include <gflags/gflags.h>
#include <range/v3/all.hpp>

#include "frontend/ast/ast.hpp"
#include "frontend/ast/ast_storage.hpp"
#include "query/plan/cost_constants.hpp"
#include "query/plan/operator.hpp"
#include "query/plan/preprocess.hpp"
#include "query/plan/read_write_type_checker.hpp"
#include "query/plan/rewrite/balanced_union.hpp"
#include "query/plan/rewrite/general.hpp"
#include "query/plan/rewrite/order_by_elimination.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/indices/label_properties_indices_info.hpp"
#include "storage/v2/indices/label_property_index_stats.hpp"
#include "utils/on_scope_exit.hpp"

import memgraph.utils.fnv;

DECLARE_int64(query_vertex_count_to_expand_existing);

namespace memgraph::query::plan {

namespace {
template <class TDbAccessor>
auto property_path_converter(TDbAccessor *db) {
  return [=](PropertyIxPath const &property_path) -> storage::PropertyPath {
    return property_path.path |
           ranges::views::transform([&](auto const &prop_ix) { return db->NameToProperty(prop_ix.name); }) |
           ranges::to_vector;
  };
}
}  // namespace

// Sum the estimated vertex count for each element in an IN-list on a single
// index slot. Resolves each element at plan time and calls VerticesCount with
// pvrs[slot] set to that element's value. All other entries in pvrs must
// already be resolved.
template <typename TDbAccessor>
auto EstimateInListSum(TDbAccessor *db, storage::LabelId label, std::vector<storage::PropertyPath> const &properties,
                       ListLiteral const &list, size_t slot, std::vector<storage::PropertyValueRange> &pvrs,
                       Parameters const &parameters) -> std::optional<double> {
  auto *mapper = db->GetNameIdMapper();
  double sum = 0.0;
  for (auto *elem : list.elements_) {
    auto resolved = ExpressionRange::Equal(elem).ResolveAtPlantime(parameters, mapper);
    if (!resolved) return std::nullopt;
    pvrs[slot] = *resolved;
    sum += db->VerticesCount(label, properties, pvrs);
  }
  return sum;
}

/// The slots whose range is an `IN` list unresolved at plan time, left open so each can be counted on its own.
/// Shared, because the estimate and the Unwind factor above it must agree on which slots those are.
inline auto TakeUnresolvedInSlots(std::vector<ExpressionRange> const &expression_ranges,
                                  std::vector<std::optional<storage::PropertyValueRange>> &maybe_ranges)
    -> std::vector<size_t> {
  std::vector<size_t> in_slots;
  for (size_t slot = 0; slot != expression_ranges.size(); ++slot) {
    if (maybe_ranges[slot] || !expression_ranges[slot].membership_list_) continue;
    in_slots.push_back(slot);
    maybe_ranges[slot] = storage::PropertyValueRange::IsNotNull();
  }
  return in_slots;
}

/// Rows a label-properties scan yields when an `IN` list on it is only known once the query runs. Each list is
/// counted element by element; several are combined by assuming they vary independently, which the clamp to the
/// whole range keeps honest. Absent when no estimate can be made, so each caller supplies its own fallback.
///
/// Neither floored nor divided here: whether an Unwind above the scan has already multiplied the cardinality by
/// the list length differs between the callers, so it belongs with the caller that knows.
template <typename TDbAccessor>
auto EstimateInListRows(TDbAccessor *db, storage::LabelId label, std::vector<storage::PropertyPath> const &properties,
                        std::vector<ExpressionRange> const &expression_ranges,
                        std::vector<std::optional<storage::PropertyValueRange>> maybe_ranges,
                        Parameters const &parameters) -> std::optional<double> {
  auto const in_slots = TakeUnresolvedInSlots(expression_ranges, maybe_ranges);
  if (in_slots.empty()) return std::nullopt;
  // A slot that is neither resolved nor an IN list leaves the whole shape unknown.
  if (ranges::any_of(maybe_ranges, [](auto const &pvr) { return pvr == std::nullopt; })) return std::nullopt;

  auto pvrs = maybe_ranges | ranges::views::transform([](auto const &opt) { return *opt; }) | ranges::to_vector;
  if (in_slots.size() == 1) {
    return EstimateInListSum(db,
                             label,
                             properties,
                             *expression_ranges[in_slots.front()].membership_list_,
                             in_slots.front(),
                             pvrs,
                             parameters);
  }

  auto const total = db->VerticesCount(label, properties, pvrs);
  if (total == 0) return 0.0;
  double result = 1.0;
  for (auto slot : in_slots) {
    auto const marginal =
        EstimateInListSum(db, label, properties, *expression_ranges[slot].membership_list_, slot, pvrs, parameters);
    if (!marginal) return std::nullopt;
    result *= *marginal;
    // The next list is counted with this one open again, as the others already are.
    pvrs[slot] = storage::PropertyValueRange::IsNotNull();
  }
  result /= std::pow(static_cast<double>(total), static_cast<double>(in_slots.size() - 1));
  return std::min(result, static_cast<double>(total));
}

/// The range a property filter stands for. An `IN` carries its list separately, since the scan reads one element
/// per input row rather than the list.
inline auto FilterToExpressionRange(FilterInfo const &filter, ListLiteral *membership_list = nullptr)
    -> ExpressionRange {
  DMG_ASSERT(filter.property_filter);
  switch (filter.property_filter->type_) {
    case PropertyFilter::Type::EQUAL:
      return ExpressionRange::Equal(filter.property_filter->value_);
    case PropertyFilter::Type::IN:
      return ExpressionRange::In(filter.property_filter->value_, membership_list);
    case PropertyFilter::Type::REGEX_MATCH:
      return ExpressionRange::RegexMatch(filter.property_filter->value_);
    case PropertyFilter::Type::STARTS_WITH:
      return ExpressionRange::StartsWith(filter.property_filter->value_);
    case PropertyFilter::Type::CONTAINS:
      return ExpressionRange::Contains(filter.property_filter->value_);
    case PropertyFilter::Type::ENDS_WITH:
      return ExpressionRange::EndsWith(filter.property_filter->value_);
    case PropertyFilter::Type::RANGE:
      return ExpressionRange::Range(filter.property_filter->lower_bound_, filter.property_filter->upper_bound_);
    case PropertyFilter::Type::IS_NOT_NULL:
      return ExpressionRange::IsNotNull();
  }
}

/// Holds a given query's index hints after sorting them by type
struct IndexHints {
  IndexHints() = default;

  template <class TDbAccessor>
  IndexHints(std::vector<IndexHint> index_hints, TDbAccessor *db) {
    for (const auto &index_hint : index_hints) {
      const auto index_type = index_hint.index_type_;
      const auto label_name = index_hint.label_ix_.name;
      if (index_type == IndexHint::IndexType::LABEL) {
        if (!db->LabelIndexReady(db->NameToLabel(label_name))) {
          spdlog::debug("Index for label {} doesn't exist", label_name);
          continue;
        }
        label_index_hints_.emplace_back(index_hint);
      } else if (index_type == IndexHint::IndexType::LABEL_PROPERTIES) {
        auto properties =
            index_hint.property_ixs_ | ranges::views::transform(property_path_converter(db)) | ranges::to_vector;

        // Fetching the corresponding index to the hint
        if (!db->LabelPropertyIndexReady(db->NameToLabel(label_name), properties)) {
          auto property_names = index_hint.property_ixs_ |
                                ranges::views::transform([&](auto &&path) { return fmt::format("{}", path); }) |
                                ranges::views::join(", ") | ranges::to<std::string>;
          spdlog::debug("Index for label doesn't exist: {} with properties {}", label_name, property_names);
          continue;
        }
        label_property_index_hints_.emplace_back(index_hint);
      } else if (index_type == IndexHint::IndexType::POINT) {
        auto property_name = index_hint.property_ixs_[0].path[0].name;
        if (!db->PointIndexExists(db->NameToLabel(label_name), db->NameToProperty(property_name))) {
          spdlog::debug("Point index for label {} and property {} doesn't exist", label_name, property_name);
          continue;
        }
        point_index_hints_.emplace_back(index_hint);
      } else if (index_type == IndexHint::IndexType::VERTEX_PROPERTY) {
        auto property_name = index_hint.property_ixs_[0].path[0].name;
        if (!db->VertexPropertyIndexReady(db->NameToProperty(property_name))) {
          spdlog::debug("Vertex-property index for property {} doesn't exist", property_name);
          continue;
        }
        vertex_property_index_hints_.emplace_back(index_hint);
      }
    }
  }

  template <class TDbAccessor>
  bool HasLabelIndex(TDbAccessor *db, storage::LabelId label) const {
    return std::ranges::any_of(label_index_hints_,
                               [&](auto const &hint) { return db->NameToLabel(hint.label_ix_.name) == label; });
  }

  template <class TDbAccessor>
  bool HasLabelPropertiesIndex(TDbAccessor *db, storage::LabelId label,
                               std::span<storage::PropertyPath const> property_paths) const {
    for (const auto &[index_type, label_hint, properties_prefix] : label_property_index_hints_) {
      auto label_id = db->NameToLabel(label_hint.name);
      if (label_id != label) continue;

      auto property_ids = properties_prefix | ranges::views::transform(property_path_converter(db)) | ranges::to_vector;
      // Check if paths are the same
      for (const auto &path : property_paths) {
        if (std::ranges::contains(property_ids, path)) {
          return true;
        }
      }
    }
    return false;
  }

  // TODO: look into making index hints work for point indexes
  template <class TDbAccessor>
  bool HasPointIndex(TDbAccessor *db, storage::LabelId label, storage::PropertyId property) const {
    return std::ranges::any_of(point_index_hints_, [&](auto const &hint) {
      return db->NameToLabel(hint.label_ix_.name) == label &&
             db->NameToProperty(hint.property_ixs_[0].path[0].name) == property;
    });
  }

  template <class TDbAccessor>
  bool HasVertexPropertyIndex(TDbAccessor *db, storage::PropertyId property) const {
    return std::ranges::any_of(vertex_property_index_hints_, [&](auto const &hint) {
      return db->NameToProperty(hint.property_ixs_[0].path[0].name) == property;
    });
  }

  std::vector<IndexHint> label_index_hints_{};
  std::vector<IndexHint> label_property_index_hints_{};
  std::vector<IndexHint> point_index_hints_{};  // TODO: check this is used somewhere
  std::vector<IndexHint> vertex_property_index_hints_{};
};

namespace impl {

/// Flags every operator that lets a scan meet writes while it is open: a write by this query, or a periodic
/// commit, which renews the snapshot so the scan sees other transactions' commits.
struct ScanMayMeetWritesChecker : ReadWriteTypeChecker {
  using ReadWriteTypeChecker::PreVisit;

  bool PreVisit(PeriodicCommit & /*op*/) override {
    UpdateType(RWType::RW);
    return false;
  }
};

/// A label-property index entry stays where the scan started only if the plan never writes and the transaction
/// cannot see a concurrent commit; a label index entry does not move when a property changes.
template <class TDbAccessor>
bool CanSeekBesideLabelDisjunction(LogicalOperator &root, TDbAccessor *db) {
  if (!db->IsSnapshotStable()) return false;
  ScanMayMeetWritesChecker checker;
  checker.InferRWType(root);
  return checker.type == ReadWriteTypeChecker::RWType::NONE || checker.type == ReadWriteTypeChecker::RWType::R;
}

struct HashPair {
  template <class T1, class T2>
  std::size_t operator()(const std::pair<T1, T2> &pair) const {
    return utils::HashCombine<T1, T2>{}(pair.first, pair.second);
  }
};

template <class TDbAccessor>
class IndexLookupRewriter final : public HierarchicalLogicalOperatorVisitor {
 public:
  IndexLookupRewriter(SymbolTable *symbol_table, AstStorage *ast_storage, TDbAccessor *db, IndexHints index_hints,
                      const Parameters &parameters, bool parallel_execution = false,
                      std::unordered_set<Symbol> inherited_bound_symbols = {}, bool or_seek_allowed = false)
      : symbol_table_(symbol_table),
        ast_storage_(ast_storage),
        db_(db),
        index_hints_(std::move(index_hints)),
        parameters_(parameters),
        order_by_eliminator_(db, prev_ops_, parallel_execution),
        inherited_bound_symbols_(std::move(inherited_bound_symbols)),
        or_seek_allowed_(or_seek_allowed) {}

  using HierarchicalLogicalOperatorVisitor::PostVisit;
  using HierarchicalLogicalOperatorVisitor::PreVisit;
  using HierarchicalLogicalOperatorVisitor::Visit;

  bool Visit(Once &) override { return true; }

  bool PreVisit(Filter &op) override {
    prev_ops_.push_back(&op);
    filters_.AddOperatorFilters(op.expression_, *symbol_table_, *ast_storage_);
    return true;
  }

  // Remove no longer needed Filter in PostVisit, this should be the last thing
  // Filter::Accept does, so it should be safe to remove the last reference and
  // free the memory.
  bool PostVisit(Filter &op) override {
    prev_ops_.pop_back();

    // Predicates we consumed here. The Cartesian decision below needs these, not the leftovers. Collected the
    // same way as the ones the removal set was built from, so a filter is the same filter in both.
    std::vector<FilterInfo> removed_filters;
    {
      Filters own_filters;
      own_filters.AddOperatorFilters(op.expression_, *symbol_table_, *ast_storage_);
      for (auto const &filter : own_filters) {
        if (filter_exprs_for_removal_.contains(filter.expression)) {
          removed_filters.push_back(filter);
        }
      }
    }

    ExpressionRemovalResult removal = RemoveExpressions(op.expression_, filter_exprs_for_removal_, ast_storage_);
    op.expression_ = removal.trimmed_expression;
    if (op.expression_) {
      op.all_filters_ = Filters::FromExpression(op.expression_, *symbol_table_, *ast_storage_);
    }

    // A Cartesian pulls its right branch once per pass, not once per left row, so it cannot feed a
    // seek keyed on the other branch. Convert only when a consumed filter created such a dependency.
    // Every node predicate that keys a seek is consumed by the scan, so removal detects them all.
    if (removal.did_remove) {
      LogicalOperator *input = op.input().get();
      LogicalOperator *parent = &op;

      // Find first possible branching point
      while (input->HasSingleInput()) {
        parent = input;
        input = input->input().get();
      }

      if (input->GetTypeInfo() == Cartesian::kType) {
        auto *cartesian = dynamic_cast<Cartesian *>(input);
        // A one-sided predicate, or one on an inherited symbol, leaves the branches independent.
        // Converting those costs a re-execution per main row and forfeits JoinRewriter's HashJoin.
        auto spans_both_branches = [cartesian](FilterInfo const &filter) {
          auto touches = [&filter](std::vector<Symbol> const &side) {
            return std::ranges::any_of(side, [&filter](Symbol const &s) { return filter.used_symbols.contains(s); });
          };
          return touches(cartesian->left_symbols_) && touches(cartesian->right_symbols_);
        };
        if (std::ranges::any_of(removed_filters, spans_both_branches)) {
          parent->set_input(std::make_shared<IndexedJoin>(cartesian->left_op_, cartesian->right_op_));
        }
      }
    }

    if (!op.expression_) {
      // if we emptied all the expressions from the filter, then we don't need this operator anymore
      SetOnParent(op.input());
    }

    return true;
  }

  bool PreVisit(ScanAllByEdge &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(ScanAllByEdge &op) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(ScanAllByEdgeId &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(ScanAllByEdgeId &op) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(ScanAllByEdgeType &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(ScanAllByEdgeType &op) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(ScanAllByEdgeTypeProperty &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(ScanAllByEdgeTypeProperty &op) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(ScanAllByEdgeProperty &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(ScanAllByEdgeProperty &op) override {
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

  bool PreVisit(ScanAll &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  // Replace ScanAll with ScanAllBy<Index> in PostVisit, because removal of
  // ScanAll may remove the last reference and thus free the memory. PostVisit
  // should be the last thing ScanAll::Accept does, so it should be safe.
  bool PostVisit(ScanAll &scan) override {
    prev_ops_.pop_back();
    auto [indexed_scan, has_in_filter] = GenScanByIndex(scan);

    using ProvidedScan = OrderByEliminator<TDbAccessor>::ProvidedScan;
    std::optional<ProvidedScan> provided;
    if (indexed_scan && !has_in_filter) {
      auto const *target = indexed_scan.get();
      // A value scan fed by an Unwind is invoked once per unwound element
      // (e.g. a user UNWIND driving an equality lookup). When the lookup value
      // derives from the element the results follow element order, not
      // property order, so the scan cannot be assumed to provide ordered
      // iteration and must not eliminate an ORDER BY. Suppressing is
      // conservative: an element-independent value is still ordered, but at
      // worst we keep an unnecessary sort. The IN-list lowering is already
      // covered by has_in_filter.
      bool const fed_by_unwind = target->input() && target->input()->GetTypeInfo() == Unwind::kType;
      if (!fed_by_unwind) {
        if (auto *s = dynamic_cast<ScanAllByLabelProperties const *>(target)) {
          provided = s;
        } else if (auto *s = dynamic_cast<ScanAllByVertexProperty const *>(target)) {
          provided = s;
        }
      }
    }
    order_by_eliminator_.NotifyScan(provided);

    if (indexed_scan) {
      SetOnParent(std::move(indexed_scan));
    }
    return true;
  }

  bool PreVisit(Expand &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  bool PostVisit(Expand & /*expand*/) override {
    prev_ops_.pop_back();
    return true;
  }

  bool PreVisit(ExpandVariable &op) override {
    prev_ops_.push_back(&op);
    return true;
  }

  // See if it might be better to do ScanAllBy<Index> of the destination and
  // then do ExpandVariable to existing.
  bool PostVisit(ExpandVariable &expand) override {
    // Popped last, so ExpansionMeetsNode finds this expand while its destination is costed.
    utils::OnScopeExit const pop{[this] { prev_ops_.pop_back(); }};
    if (expand.common_.existing_node) {
      return true;
    }
    ScanAll dst_scan(expand.input(), expand.common_.node_symbol, storage::View::OLD);

    if (expand.type_ == EdgeAtom::Type::BREADTH_FIRST) {
      // When accumulated path is used, we cannot use ST shortest path algorithm.
      if (expand.filter_lambda_.accumulated_path_symbol) {
        return false;
      }

      auto destination_result = FindBestScanByIndex(dst_scan);
      // If it has an index check that its not a point index
      bool destination_has_index =
          destination_result.has_value() ? HasIndexedSource(destination_result->operator_) : false;
      bool source_has_index = HasIndexedSource(expand.input());

      if (destination_has_index && source_has_index) {
        // Both source and destination have indices - check if STShortestPath is beneficial
        // Estimate cardinalities: source from existing operator, destination from FindBestScanByIndex result
        double source_cardinality = EstimateIndexedScanCardinality(expand.input().get());
        double destination_cardinality = EstimateIndexedScanCardinality(destination_result->operator_.get());

        if (ShouldUseSTShortestPath(source_cardinality, destination_cardinality, expand.common_.direction)) {
          ApplyScanByIndex(destination_result->metadata_);
          expand.set_input(std::move(destination_result->operator_));
          expand.common_.existing_node = true;
        }
      }
    } else {
      auto [indexed_scan, _] = GenScanByIndex(dst_scan, FLAGS_query_vertex_count_to_expand_existing);
      if (indexed_scan) {
        expand.set_input(std::move(indexed_scan));
        expand.common_.existing_node = true;
      }
    }
    return true;
  }

  // The following operators may only use index lookup in filters inside of
  // their own branches. So we handle them all the same.
  //  * Input operator is visited with the current visitor.
  //  * Custom operator branches are visited with a new visitor.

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

  // Rewriting Cartesian assumes that the input plan will have Filter operations
  // as soon as they are possible. Therefore we do not track filters above
  // Cartesian because they should be irrelevant.
  //
  // For example, the following plan is not expected to be an input to
  // IndexLookupRewriter.
  //
  // Filter n.prop = 16
  // |
  // Cartesian
  // |
  // |\
  // | ScanAll (n)
  // |
  // ScanAll (m)
  //
  // Instead, the equivalent set of operations should be done this way:
  //
  // Cartesian
  // |
  // |\
  // | Filter n.prop = 16
  // | |
  // | ScanAll (n)
  // |
  // ScanAll (m)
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

  bool PostVisit(IndexedJoin & /*unused*/) override {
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

  // The remaining operators should work by just traversing into their input.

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
    // The branch sees the outer scope's symbols, but pass them to the child rewriter rather than
    // seeding additional_bound_symbols_ and descending with `*this`: a branch-internal SetOnParent
    // would then overwrite Apply::input_, i.e. the outer plan.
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
    return false;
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
  IndexHints index_hints_;
  const Parameters &parameters_;
  OrderByEliminator<TDbAccessor> order_by_eliminator_;

  // additional symbols that are present from other non-main branches but have influence on indexing
  std::unordered_set<Symbol> additional_bound_symbols_;
  // Enclosing scope's symbols: live on the frame, but not produced by this branch, so they must stay
  // out of the plan - ModifiedSymbols has consumers that read it as "produced by this subtree".
  std::unordered_set<Symbol> const inherited_bound_symbols_;
  // Whether this query may seek beside a label disjunction: set once per query, copied into every branch rewriter.
  bool const or_seek_allowed_;

  struct LabelPropertyIndex {
    LabelIx label;
    std::vector<storage::PropertyPath> properties;  // need props ids to associate
                                                    // this with the actual index
    // FilterInfos, each with a PropertyFilter.
    std::vector<FilterInfo> filters;
    int64_t vertex_count;
    std::optional<storage::LabelPropertyIndexStats> index_stats;
    storage::IndexOrder order{storage::IndexOrder::ASC};
  };

  struct PointLabelPropertyIndex {
    LabelIx label;
    // FilterInfo with PropertyFilter.
    FilterInfo filter;
    int64_t vertex_count;
  };

  struct IndexGroup {
    std::vector<std::variant<LabelIx, LabelPropertyIndex>> indices;
    int64_t vertex_count;
    int64_t num_of_index_hints;
  };

  bool DefaultPreVisit() override { throw utils::NotYetImplemented("optimizing index lookup"); }

  void SetOnParent(std::shared_ptr<LogicalOperator> input) {
    MG_ASSERT(input);
    if (prev_ops_.empty()) {
      MG_ASSERT(!new_root_);
      new_root_ = std::move(input);
      return;
    }

    auto *parent = prev_ops_.back();
    if (parent->HasSingleInput()) {
      parent->set_input(std::move(input));
      return;
    }

    if (parent->GetTypeInfo() == Cartesian::kType) {
      auto *parent_cartesian = dynamic_cast<Cartesian *>(parent);
      parent_cartesian->right_op_ = std::move(input);
      parent_cartesian->right_symbols_ = parent_cartesian->right_op_->ModifiedSymbols(*symbol_table_);
      return;
    }

    if (parent->GetTypeInfo() == plan::RollUpApply::kType) {
      auto *parent_rollup = dynamic_cast<plan::RollUpApply *>(parent);
      parent_rollup->input_ = std::move(input);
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
    IndexLookupRewriter<TDbAccessor> rewriter(
        symbol_table_, ast_storage_, db_, index_hints_, parameters_, false, std::move(inherited), or_seek_allowed_);
    (*branch)->Accept(rewriter);
    if (rewriter.new_root_) {
      *branch = rewriter.new_root_;
    }
  }

  storage::LabelId GetLabel(const LabelIx &label) { return db_->NameToLabel(label.name); }

  storage::PropertyId GetProperty(const PropertyIx &prop) { return db_->NameToProperty(prop.name); }

  std::optional<LabelIx> FindBestLabelIndex(const std::unordered_set<LabelIx> &labels) {
    MG_ASSERT(!labels.empty(), "Trying to find the best label without any labels.");

    for (const auto &[index_type, label, _] : index_hints_.label_index_hints_) {
      if (labels.contains(label)) {
        return label;
      }
    }

    std::optional<LabelIx> best_label;
    for (const auto &label : labels) {
      if (!db_->LabelIndexReady(GetLabel(label))) continue;
      if (!best_label) {
        best_label = label;
        continue;
      }
      if (db_->VerticesCount(GetLabel(label)) < db_->VerticesCount(GetLabel(*best_label))) best_label = label;
    }
    return best_label;
  }

  struct PointIndexInfo {
    storage::LabelId label_{};
    storage::PropertyId property_{};
  };

  struct PointIndexCandidate {
    FilterInfo filter_;    // filter that can be replaced/augmented by a scan over a given index
    PointIndexInfo info_;  // exact label+property used to lookup relevant index
  };

  using CandidatePointIndices = std::unordered_map<std::pair<LabelIx, PropertyIx>, PointIndexCandidate, HashPair>;

  auto GetCandidatePointIndices(const Symbol &symbol, const std::unordered_set<Symbol> &bound_symbols)
      -> CandidatePointIndices {
    auto are_bound = [&bound_symbols](const auto &used_symbols) {
      for (const auto &used_symbol : used_symbols) {
        if (!bound_symbols.contains(used_symbol)) {
          return false;
        }
      }
      return true;
    };

    auto candidate_point_indices = CandidatePointIndices{};
    for (const auto &label : filters_.FilteredLabels(symbol)) {
      for (const auto &filter : filters_.PointFilters(symbol)) {
        if (!are_bound(filter.used_symbols)) {
          // TODO: better more accurate comment
          // Skip filter expressions which use the symbol whose property we are
          // looking up or aren't bound. We cannot scan by such expressions. For
          // example, in `n.a = 2 + n.b` both sides of `=` refer to `n`, so we
          // cannot scan `n` by property index.
          continue;
        }

        const auto &property = filter.point_filter->property_;
        auto storage_label = GetLabel(label);
        auto storage_property = GetProperty(property);
        if (!db_->PointIndexExists(storage_label, storage_property)) {
          continue;
        }
        candidate_point_indices.insert(
            {std::pair{label, property}, {filter, {.label_ = storage_label, .property_ = storage_property}}});
      }
    }

    return candidate_point_indices;
  }

  auto FindBestPointLabelPropertyIndex(const Symbol &symbol, const std::unordered_set<Symbol> &bound_symbols)
      -> std::optional<PointLabelPropertyIndex> {
    auto candidate_point_indices = GetCandidatePointIndices(symbol, bound_symbols);

    // TODO: Can point_index_hints_ be populated?
    //  indexHints: INDEX indexHint ( ',' indexHint )* ;
    //  indexHint: ':' labelName ( '(' propertyKeyName ')' )? ;

    // First match with the provided hints
    for (const auto &[index_type, label, properties] : index_hints_.point_index_hints_) {
      auto property_ix = properties[0].path[0];
      auto filter_it = candidate_point_indices.find(std::make_pair(label, property_ix));
      if (filter_it != candidate_point_indices.cend()) {
        // TODO: isn't .vertex_count as max value wrong?
        return PointLabelPropertyIndex{.label = label,
                                       .filter = filter_it->second.filter_,
                                       .vertex_count = std::numeric_limits<std::int64_t>::max()};
      }
    }

    // Second find a good candidate
    std::optional<PointLabelPropertyIndex> found;
    for (const auto &[key, info] : candidate_point_indices) {
      const auto &[label, _] = key;

      // TODO: ATM we are looking at index size, are there other situations to select a candidate index over another?
      auto vertex_count = db_->VerticesPointCount(info.info_.label_, info.info_.property_);
      if (!vertex_count) continue;

      if (!found || vertex_count < found->vertex_count) {
        // TODO: can we introduce stats for point indices?
        found.emplace(label, info.filter_, *vertex_count);
        continue;
      }
    }
    return found;
  }

  struct LabelPropertiesIndexInfo {
    storage::LabelId label_{};
    std::vector<storage::PropertyPath> properties_{};
    storage::IndexOrder order_{storage::IndexOrder::ASC};
  };

  struct LabelPropertiesIndexCandidate {
    std::vector<FilterInfo> filters_;  // filters that can be replaced/augmented by a scan over a given index
    LabelPropertiesIndexInfo info_;    // exact label+properties used to lookup relevant index
  };

  using CandidateLabelPropertiesIndices =
      std::multimap<std::pair<LabelIx, std::vector<query::PropertyIxPath>>, LabelPropertiesIndexCandidate, std::less<>>;

  // Whether a scan of `scanned_symbol` may read this filter's value expression. Every path that
  // hands a filter to a scan asks here, so none of them can admit a value the scan cannot evaluate
  // where it runs.
  static bool CanKeyIndexScan(const Symbol &scanned_symbol, const std::unordered_set<Symbol> &bound_symbols,
                              FilterInfo const &filter) {
    // Skip filter expressions which use the symbol whose property we are
    // looking up or aren't bound. We cannot scan by such expressions. For
    // example, in `n.a = 2 + n.b` both sides of `=` refer to `n`, so we
    // cannot scan `n` by property index.

    // TODO: technically we could filter for existance of n.a or n.b, BUT ATM when we replace
    //       scan+filter with index based scanby we remove the associated filter
    //       `n.a = 2 + n.b` would an example of a filter that could be enhanced by an index but does not
    //       remove the need for the filter
    if (filter.property_filter->is_symbol_in_value_) return false;
    if (!std::ranges::all_of(filter.used_symbols, [&](Symbol const &s) { return bound_symbols.contains(s); })) {
      return false;
    }
    return !IsCorrelatedStringPredicate(scanned_symbol, filter);
  }

  // With include_or_labels=false only labels every row must carry are candidates, so the index can serve the
  // scan alone; the OR-label groups stay as a residual Filter.
  auto GetCandidateLabelPropertiesIndices(const Symbol &symbol, const std::unordered_set<Symbol> &bound_symbols,
                                          bool include_or_labels = true) -> CandidateLabelPropertiesIndices {
    auto candidate_label_properties_indices = CandidateLabelPropertiesIndices{};

    namespace r = ranges;
    namespace rv = r::views;

    auto as_storage_label = [&](auto const &label) { return GetLabel(label); };
    auto valid_filter = [&](auto const &filter) { return CanKeyIndexScan(symbol, bound_symbols, filter); };
    auto as_propertyIX = [&](auto const &filter) -> auto const & { return filter.property_filter->property_ids_; };
    auto as_property_path = [&](auto const &filter) -> storage::PropertyPath {
      std::vector<storage::PropertyId> storage_property_ids;
      for (auto const &property : filter.property_filter->property_ids_.path) {
        storage_property_ids.emplace_back(GetProperty(property));
      }
      return {std::move(storage_property_ids)};
    };

    auto labelIXs = filters_.FilteredLabels(symbol) | r::to_vector;
    auto or_labels = include_or_labels ? filters_.FilteredOrLabels(symbol) : std::vector<std::vector<LabelIx>>{};
    for (auto const &label_vec : or_labels) {
      labelIXs.insert(
          labelIXs.end(), std::make_move_iterator(label_vec.begin()), std::make_move_iterator(label_vec.end()));
    }
    auto property_filters1 = filters_.PropertyFilters(symbol);
    auto property_filters = property_filters1 | rv::filter(valid_filter) | r::to_vector;
    auto labels = labelIXs | rv::transform(as_storage_label) | r::to_vector;
    ranges::stable_sort(property_filters, {}, as_property_path);
    auto properties = property_filters | rv::transform(as_property_path) | r::to_vector;

    // TODO: extract as a common util if this is ever needed elsewhere.
    auto filters_grouped_by_property = std::map<storage::PropertyPath, std::vector<FilterInfo>>{};
    auto grouped = ranges::views::zip(properties, property_filters) |
                   ranges::views::chunk_by([&](auto &&a, auto &&b) { return a.first == b.first; });
    for (auto &&group : grouped) {
      auto prop = group.front().first;
      auto &group_for_prop = filters_grouped_by_property[prop];
      for (auto const &[_, filter] : group) {
        group_for_prop.emplace_back(filter);
      }
    }

    properties = filters_grouped_by_property | rv::keys | r::to_vector;

    for (auto const &[label_pos, properties_poses, index_label, index_properties, index_order] :
         db_->RelevantLabelPropertiesIndicesInfo(labels, properties)) {
      // properties_poses: [5,3,-1,4]
      constexpr long MISSING = -1;
      auto first_missing = std::ranges::find(properties_poses, MISSING);
      auto prop_positions_prefix = std::ranges::subrange{properties_poses.begin(), first_missing};
      // properties_prefix: [5,3]
      if (prop_positions_prefix.empty()) continue;

      auto to_filters = [&](auto &&property_position) {
        return filters_grouped_by_property[properties[property_position]];
      };
      auto filters = prop_positions_prefix | rv::transform(to_filters) | r::to_vector;

      auto const &label = labelIXs[label_pos];
      utils::cartesian_product(filters, [&](std::vector<FilterInfo> const &filters) {
        // filters [n.E < 42, 10 < n.C]

        auto prop_ixs = filters | rv::transform(as_propertyIX) | r::to_vector;
        // prop_ixs [E, C]

        candidate_label_properties_indices.insert(
            {std::make_pair(label, prop_ixs),
             LabelPropertiesIndexCandidate{
                 .filters_ = filters,
                 .info_ = {.label_ = index_label, .properties_ = index_properties, .order_ = index_order}}});
      });
    }

    return candidate_label_properties_indices;
  }

  // Finds the label-property combination. The first criteria based on number of vertices indexed -> if one index has
  // 10x less than the other one, always choose the smaller one. Otherwise, choose the index with smallest average group
  // size based on key distribution. If average group size is equal, choose the index that has distribution closer to
  // uniform distribution. Conditions based on average group size and key distribution can be only taken into account if
  // the user has run `ANALYZE GRAPH` query before If the index cannot be found, nullopt is returned.
  auto FindBestLabelPropertiesIndex(const Symbol &symbol, const std::unordered_set<Symbol> &bound_symbols)
      -> std::optional<LabelPropertyIndex> {
    /*
     * Comparator function between two indices. If new index has >= 10x vertices than the existing, it cannot be
     * better. If it is <= 10x in number of vertices, check average group size of property values. The index with
     * smaller average group size is better. If the average group size is the same, choose the one closer to the
     * uniform distribution
     * @param found: Current best label-property index.
     * @param new_stats: Label-property index candidate.
     * @param vertex_count: New index's number of vertices.
     * @return -1 if the new index is better, 0 if they are equal and 1 if the existing one is better.
     */
    auto compare_indices = [](std::optional<LabelPropertyIndex> &found,
                              std::optional<storage::LabelPropertyIndexStats> &new_stats,
                              int vertex_count) {
      if (!new_stats) {
        return 0;
      }

      if (found->vertex_count < vertex_count / 10.0) {
        return 1;
      }
      int cmp_avg_group = utils::CompareDecimal(new_stats->avg_group_size, found->index_stats->avg_group_size);
      if (cmp_avg_group != 0) return cmp_avg_group;
      return utils::CompareDecimal(new_stats->statistic, found->index_stats->statistic);
    };

    auto const candidate_label_properties_indices =
        GetCandidateLabelPropertiesIndices(symbol, bound_symbols, /*include_or_labels=*/false);

    // try and match requested hint with candidate index
    for (const auto &[index_type, label, properties] : index_hints_.label_property_index_hints_) {
      auto it = candidate_label_properties_indices.find(std::make_pair(label, properties));
      if (it == candidate_label_properties_indices.end()) continue;
      // Hints may only ask for exact matches on the candidate index
      if (it->second.info_.properties_.size() != properties.size()) continue;

      return LabelPropertyIndex{.label = label,
                                .properties = it->second.info_.properties_,
                                .filters = it->second.filters_,
                                .vertex_count = std::numeric_limits<std::int64_t>::max(),
                                .order = it->second.info_.order_};
    }

    std::optional<LabelPropertyIndex> found;

    namespace r = ranges;
    namespace rv = r::views;

    auto is_better_type = [](std::span<FilterInfo const> candidate_filters, LabelPropertyIndex const &found) {
      auto to_score = [](auto const &filters) {
        auto filter_type_score = [](FilterInfo const &fi) -> double {
          // Given cardinality is the same which would be prefered as the cost of a per element cost
          switch (fi.property_filter->type_) {
            using enum PropertyFilter::Type;
            case IS_NOT_NULL:
              return 20.0;  // cheapest, just a raw scan of the index skip list
            case EQUAL:
              return 10.0;
            case RANGE: {
              if (fi.property_filter->lower_bound_ && fi.property_filter->upper_bound_) {
                return 7.0;
              } else {
                return 6.0;
              }
            }
            case REGEX_MATCH:
            case CONTAINS:
            case ENDS_WITH:
              return 5.0;  // string scan + post-filter is more expensive
            case STARTS_WITH:
              return 5.5;  // prefix-bounded range is slightly cheaper than full string scan
            case IN:
              return 1.0;  // ATM multiple scans...not a good prederence
          }
        };

        return r::fold_left(filters | rv::transform(filter_type_score), 1.0, std::multiplies<>{});
      };

      return to_score(found.filters) < to_score(candidate_filters);
    };

    auto const counted_rows = RowsAdmittedByEach(candidate_label_properties_indices | rv::values);

    std::size_t candidate_index = 0;
    for (const auto &[key, candidate] : candidate_label_properties_indices) {
      const auto &[label_ix, prop_ixs] = key;
      auto const at = candidate_index++;

      auto const &storage_label = candidate.info_.label_;
      auto const &storage_properties = candidate.info_.properties_;

      // Index selection priority (most to least important):
      // 1. The index with 10x fewer vertices is better (dramatic cardinality difference)
      // 2. The index that satisfies MORE query filters is better (reduces post-filtering)
      // 3. If same filter coverage, prefer simpler index structure (less storage overhead)
      // 4. The index with smaller avg_group_size is better (requires ANALYZE GRAPH)
      // 5. The index with distribution closer to uniform is better (requires ANALYZE GRAPH)
      // 6. The index with fewer vertices is better (minor tie-breaker)
      // 7. The index with more optimized filter type is better (final tie-breaker)

      int64_t vertex_count = counted_rows ? (*counted_rows)[at] : db_->VerticesCount(storage_label, storage_properties);
      std::optional<storage::LabelPropertyIndexStats> new_stats = db_->GetIndexStats(storage_label, storage_properties);
      auto const make_label_property_index = [&]() -> LabelPropertyIndex {
        return {
            label_ix, candidate.info_.properties_, candidate.filters_, vertex_count, new_stats, candidate.info_.order_};
      };

      if (!found) {
        // this sets LabelPropertyIndex which communitcates which fiters are to be replaced by a LabelPropertyIndex
        found = make_label_property_index();
        continue;
      }

      // Obvious order of magnitude better?
      if (vertex_count * 10 < found->vertex_count) {
        found = make_label_property_index();
        continue;
      }

      // Prefer index that satisfies MORE filters (reduces post-filtering overhead)
      // An index covering more query filters will be more selective
      if (candidate.filters_.size() > found->filters.size()) {
        found = make_label_property_index();
        continue;
      }

      // If same filter coverage, prefer simpler index structure (less storage overhead)
      if (candidate.filters_.size() == found->filters.size() &&
          candidate.info_.properties_.size() < found->properties.size()) {
        found = make_label_property_index();
        continue;
      }

      // An average group size says how many rows one equality yields. Where every candidate's bounds could
      // be counted, that count already says how many rows this scan yields, whatever the filter is, so it
      // decides. Statistics rank only what no count could reach, which is a list read an element per row.
      int const cmp_res = counted_rows ? 0 : compare_indices(found, new_stats, vertex_count);
      if (cmp_res == -1 ||
          (cmp_res == 0 && (vertex_count < found->vertex_count ||
                            (vertex_count == found->vertex_count && is_better_type(candidate.filters_, *found))))) {
        found = make_label_property_index();
        continue;
      }

      // Tie-breaker: prefer the index whose order matches the pending ORDER BY direction.
      if (auto pending_dir = order_by_eliminator_.PendingOrderDirection();
          pending_dir && vertex_count == found->vertex_count && candidate.filters_.size() == found->filters.size()) {
        auto desired_order = *pending_dir == Ordering::DESC ? storage::IndexOrder::DESC : storage::IndexOrder::ASC;
        if (candidate.info_.order_ == desired_order && found->order != desired_order) {
          found = make_label_property_index();
          continue;
        }
      }
    }
    return found;
  }

  /// What each candidate's bounds admit, in the order given, or absent if even one could not be counted.
  /// Ranking is all or nothing: every candidate by what its bounds admit, or every candidate by what its
  /// index holds. Mixing the two compares unlike numbers, and the candidate that cannot be counted loses
  /// every time. Absent is a different answer from an empty list, which is what no candidates would give.
  auto RowsAdmittedByEach(std::ranges::range auto &&candidates) -> std::optional<std::vector<int64_t>> {
    std::vector<int64_t> admitted;
    for (auto const &candidate : candidates) {
      auto const estimate =
          RowsAdmittedByCandidate(candidate.info_.label_, candidate.info_.properties_, candidate.filters_);
      if (!estimate) return std::nullopt;
      admitted.push_back(*estimate);
    }
    return admitted;
  }

  /// How many entries this candidate's own filters admit, which is what its scan would read. How many the index
  /// holds says nothing about that: a bound admitting one entry of a large index beats one admitting most of a
  /// small index. Absent when a value is not known until the query runs, and for a list.
  ///
  /// A list could be counted here, element by element, the way the scan's cost already is. Measured, it moved
  /// no shape's execution and added a count per element per candidate to every planning run, so a list is left
  /// to the statistics instead. They are the right question for one: a list is a set of equalities, which is
  /// what an average group size describes.
  auto RowsAdmittedByCandidate(storage::LabelId label, std::vector<storage::PropertyPath> const &properties,
                               std::vector<FilterInfo> const &filters) -> std::optional<int64_t> {
    if (filters.size() > properties.size()) return std::nullopt;
    if (std::ranges::any_of(filters, [](FilterInfo const &f) {
          return !f.property_filter || f.property_filter->type_ == PropertyFilter::Type::IN;
        })) {
      return std::nullopt;
    }
    auto *mapper = db_->GetNameIdMapper();
    std::vector<storage::PropertyValueRange> ranges;
    ranges.reserve(properties.size());
    for (auto const &filter : filters) {
      auto resolved = FilterToExpressionRange(filter).ResolveAtPlantime(parameters_, mapper);
      if (!resolved) return std::nullopt;
      ranges.push_back(*std::move(resolved));
    }
    // The scan is given one range per filter and checks no slot past them, so a slot no filter covers is left
    // out here too, rather than padded with a range that would drop the entries holding no value there.
    // Counting the index whole instead would make an index the query covers in part look worse than one it
    // covers entirely.
    return db_->VerticesCount(label, properties, ranges);
  }

  // Find the best index group for the given symbol. Firstly, we prioritize the group with most index hints.
  // After that the best index group is determined by the number of vertices in
  // the whole group combined. The group is constructed by trying to find the best LabelPropertyIndex and if not
  // possible then LabelIndex. If there is no LabelIndex, the group is empty.
  // TODO: Find a better way to determine best index than just number of vertices
  IndexGroup FindBestIndexGroup(const Symbol &symbol, const std::unordered_set<Symbol> &bound_symbols,
                                const std::vector<std::vector<LabelIx>> &or_labels) {
    IndexGroup best_group = {
        .indices = {}, .vertex_count = std::numeric_limits<std::int64_t>::max(), .num_of_index_hints = 0};
    auto candidate_label_properties_indices = GetCandidateLabelPropertiesIndices(symbol, bound_symbols);

    auto indices_with_label = [&](LabelIx label) {
      std::vector<LabelPropertiesIndexCandidate> indices;
      for (const auto &[key, candidate] : candidate_label_properties_indices) {
        if (key.first == label) {
          indices.push_back(candidate);
        }
      }
      return indices;
    };

    // Iterate through label groups and attempt to construct index groups
    for (const auto &group : or_labels) {
      IndexGroup current_group = {.indices = {}, .vertex_count = 0, .num_of_index_hints = 0};

      for (const auto &label : group) {
        auto label_id = GetLabel(label);
        int64_t best_vertex_count = std::numeric_limits<std::int64_t>::max();
        std::optional<LabelPropertiesIndexCandidate> best_label_property_index;
        bool best_has_hint = false;
        auto indices = indices_with_label(label);
        auto const counted_rows = RowsAdmittedByEach(indices);
        std::size_t at = 0;

        // Try to find the best LabelPropertyIndex
        for (const auto &label_prop : indices) {
          auto storage_properties = label_prop.info_.properties_;
          auto vertex_count = counted_rows ? (*counted_rows)[at++] : db_->VerticesCount(label_id, storage_properties);
          bool has_hint = index_hints_.HasLabelPropertiesIndex(db_, label_id, storage_properties);
          if (vertex_count < best_vertex_count || (has_hint && !best_has_hint)) {
            if (!best_has_hint && has_hint) {
              current_group.num_of_index_hints++;
            }
            best_has_hint = has_hint;
            best_vertex_count = vertex_count;
            best_label_property_index = label_prop;
          }
        }

        // Check if there is a LabelIndex available
        auto label_index_exists = db_->LabelIndexReady(label_id);
        if (label_index_exists && !best_has_hint && index_hints_.HasLabelIndex(db_, label_id)) {
          // LabelIndex is available and has hint
          best_vertex_count = db_->VerticesCount(label_id);
          current_group.num_of_index_hints++;
          current_group.indices.push_back(label);
        } else if (best_label_property_index) {
          // LabelPropertyIndex is available
          current_group.indices.emplace_back(
              LabelPropertyIndex{.label = label,
                                 .properties = std::move(best_label_property_index->info_.properties_),
                                 .filters = std::move(best_label_property_index->filters_),
                                 .vertex_count = best_vertex_count,
                                 .index_stats = {},
                                 .order = best_label_property_index->info_.order_});
        } else {  // Try LabelIndex as a fallback
          if (!label_index_exists) continue;
          best_vertex_count = db_->VerticesCount(label_id);
          if (best_vertex_count > 0) {
            current_group.indices.push_back(label);
          }
        }

        current_group.vertex_count += best_vertex_count;
      }

      if (current_group.indices.size() != group.size()) {
        continue;  // Skip if index isn't found for all labels in the group -> use ScanAll + Filter
      }

      // Prioritize groups with more index hints; if equal, use the lowest vertex count
      if (current_group.num_of_index_hints > best_group.num_of_index_hints ||
          (current_group.num_of_index_hints == best_group.num_of_index_hints &&
           current_group.vertex_count < best_group.vertex_count)) {
        best_group = std::move(current_group);
      }
    }

    return best_group;
  }

  struct ScanByIndexResult;

  // Beside a label disjunction the seek may replace only a full scan, then must beat it: more hints first, as in
  // FindBestIndexGroup, then fewer rows; on a tie only a narrowing seek wins, as IS NOT NULL reads every row.
  bool OrSeekWins(const LabelPropertyIndex &seek, const Symbol &symbol, const std::unordered_set<Symbol> &bound_symbols,
                  const std::unordered_set<LabelIx> &labels, const std::vector<std::vector<LabelIx>> &or_labels,
                  ScanByIndexResult const *vertex_prop) {
    auto const seek_label = GetLabel(seek.label);
    int64_t const seek_hints = index_hints_.HasLabelPropertiesIndex(db_, seek_label, seek.properties) ? 1 : 0;
    // Expansion cost ignores degree, so a seek at an expansion could steer the plan into a dense traversal.
    if (seek_hints == 0 && ExpansionMeetsNode(symbol)) return false;
    // A hinted seek carries vertex_count INT64_MAX, so the real count is read here.
    int64_t const seek_count = db_->VerticesCount(seek_label, seek.properties);
    int64_t scan_hints = 0;
    int64_t scan_count = std::numeric_limits<int64_t>::max();
    // Whether the competing scan seeks by a filter: it reads only the matching entries, not its whole count.
    bool scan_narrows = false;
    // The seek's label is one of labels, so labels is never empty here.
    if (auto const label = FindBestLabelIndex(labels)) {
      scan_hints = index_hints_.HasLabelIndex(db_, GetLabel(*label)) ? 1 : 0;
      scan_count = db_->VerticesCount(GetLabel(*label));
    } else if (auto const group = FindBestIndexGroup(symbol, bound_symbols, or_labels); !group.indices.empty()) {
      scan_hints = group.num_of_index_hints;
      scan_count = group.vertex_count;
      scan_narrows = std::ranges::any_of(group.indices, [](auto const &index) {
        auto const *member = std::get_if<LabelPropertyIndex>(&index);
        // A composite index counts every vertex holding any of its properties, more than IS NOT NULL reads.
        return member && (member->properties.size() > 1 || Narrows(member->filters));
      });
    }
    if (vertex_prop && vertex_prop->estimated_count < scan_count) {
      scan_count = vertex_prop->estimated_count;
      // FindBestVertexPropertyScan erases only the filter it scans by.
      scan_narrows = Narrows(vertex_prop->metadata_.filters_to_erase);
    }
    if (seek_hints != scan_hints) return seek_hints > scan_hints;
    if (scan_narrows) return false;
    if (auto const lookups = InLookups(seek.filters); lookups && *lookups > 1) {
      // Without an index scan the seek competes with ScanAll over every vertex.
      auto const scanned = scan_count == std::numeric_limits<int64_t>::max() ? db_->VerticesCount() : scan_count;
      if (*lookups > (scanned - 1) / kInLookupCost) return false;
    }
    return seek_count < scan_count || (Narrows(seek.filters) && seek_count == scan_count);
  }

  // One index lookup per IN list element costs about 12 scanned vertices when it finds its vertex
  // (measured against label scans that reject early); the scan builds each list once.
  static constexpr int64_t kInLookupCost = 12;

  static bool IsInFilter(FilterInfo const &filter) {
    return filter.property_filter && filter.property_filter->type_ == PropertyFilter::Type::IN;
  }

  // Whether an index scan by these filters reads less than its whole index: not every filter is IS NOT NULL.
  static bool Narrows(std::span<FilterInfo const> filters) {
    return !std::ranges::all_of(filters, [](FilterInfo const &filter) {
      return filter.property_filter->type_ == PropertyFilter::Type::IS_NOT_NULL;
    });
  }

  // The rows a seek's IN filters unwind: the product of the list lengths in index order, up to an empty or null
  // list, which ends the Unwinds after it; nullopt when a length is unknown at plan time.
  std::optional<int64_t> InLookups(std::vector<FilterInfo> const &filters) const {
    int64_t lookups = 1;
    for (auto const &filter : filters | std::views::filter(IsInFilter)) {
      auto const length = PlanTimeListLength(filter.property_filter->value_);
      if (!length) return std::nullopt;
      if (*length == 0) return lookups;
      lookups = lookups > std::numeric_limits<int64_t>::max() / *length ? std::numeric_limits<int64_t>::max()
                                                                        : lookups * *length;
    }
    return lookups;
  }

  // The length of a literal list, or of a list parameter's value (null counts as empty), at plan time.
  std::optional<int64_t> PlanTimeListLength(Expression *list) const {
    if (auto const *literal = utils::Downcast<ListLiteral>(list))
      return static_cast<int64_t>(literal->elements_.size());
    auto const *param = utils::Downcast<ParameterLookup>(list);
    auto const *value = param ? parameters_.MaybeAtTokenPosition(param->token_position_) : nullptr;
    if (value && value->IsAnyList()) return static_cast<int64_t>(value->ListSize());
    if (value && value->IsNull()) return 0;
    return std::nullopt;
  }

  // Whether an expansion of this query part starts or ends at the node: the variable-start planner may have
  // picked that plan for the seek's low count. A later part (above a Produce) cannot move this part's start.
  bool ExpansionMeetsNode(const Symbol &node) const {
    for (auto const *op : prev_ops_ | std::views::reverse) {
      if (op->GetTypeInfo() == Produce::kType) return false;
      if (auto const *expand = dynamic_cast<Expand const *>(op)) {
        if (expand->input_symbol_ == node || expand->common_.node_symbol == node) return true;
      } else if (auto const *expand = dynamic_cast<ExpandVariable const *>(op)) {
        if (expand->input_symbol_ == node || expand->common_.node_symbol == node) return true;
      }
    }
    return false;
  }

  // Checks if the input operator uses an index (indicating we know the source cardinality).
  bool HasIndexedSource(std::shared_ptr<LogicalOperator> input_op) {
    if (!input_op) {
      return false;
    }
    const auto &type_info = input_op->GetTypeInfo();
    // if the input is filtered, we need to check if the filter uses an index
    if (type_info == Filter::kType) {
      return HasIndexedSource(input_op->input());
    }

    return type_info == ScanAllByLabel::kType || type_info == ScanAllByLabelProperties::kType ||
           type_info == ScanAllById::kType || type_info == ScanAllByVertexProperty::kType;
  }

  // Estimates whether STShortestPath (pairwise bidirectional BFS) is beneficial
  // compared to SingleSourceShortestPath.
  // TODO: Add point index support, currently point index doesn't allow for exact cardinality estimation, only the whole
  // index count.
  bool ShouldUseSTShortestPath(double source_cnt, double target_cnt, EdgeAtom::Direction direction) {
    if (source_cnt == 0 || target_cnt == 0) return false;

    const double vertex_cnt = db_->VerticesCount();
    const double edge_cnt = db_->EdgesCount();
    if (vertex_cnt == 0 || edge_cnt == 0) return false;

    // 1. Pair explosion guard
    if (source_cnt * target_cnt > 1024) return false;

    // 2. Balance heuristic.
    // Bidirectional search is most effective when the source and target sets are
    // somewhat balanced. However, thanks to the exponential savings of d^(h/2),
    // it can still win even with significant imbalance.
    const double ratio = std::max(source_cnt, target_cnt) / std::min(source_cnt, target_cnt);
    if (ratio > 10.0) return false;

    // 3. Branching factor (cheap structural hint)
    // edge_cnt is the number of edges in the graph, mg doesn't support bidirectional edges
    const bool undirected = (direction == EdgeAtom::Direction::BOTH);
    const double branching_factor_estimate = undirected ? edge_cnt / vertex_cnt : (edge_cnt / vertex_cnt) / 2.0;

    // If graph is chain-like or tree-like, bidirectional shines
    if (branching_factor_estimate <= 2.0) return true;

    // 4. Otherwise fall back to conservative math.
    // We estimate the "effective diameter" (h) using the Random Graph model: h = log_d(V).
    double hop_count_estimate = std::log(vertex_cnt) / std::log(std::max(branching_factor_estimate, 1.01));
    // Clamp the estimate to realistic bounds:
    // - 2.0: Heuristic is unreliable for trivial 1-hop connections.
    // - 12.0: Prevents exponential explosion in the math for sparse/disconnected graphs.
    hop_count_estimate = std::clamp(hop_count_estimate, 2.0, 12.0);

    // Bidirectional BFS is beneficial if the meeting point frontier (d^(h/2)) is reached
    // much faster than the full single-source traversal to the target.

    // Given both cursors use similar PMR-based structures, a factor of 4.0 is a
    // reasonable middle ground to account for setup/teardown of the two frontiers
    // for every pair, especially since the current STShortestPath implementation
    // does not share traversal work between different source-sink pairs.
    const double bidirectional_overhead_factor = 4.0;
    const double estimated_midpoint_frontier = std::pow(branching_factor_estimate, hop_count_estimate / 2.0);

    return std::max(source_cnt, target_cnt) < (estimated_midpoint_frontier / bidirectional_overhead_factor);
  }

  // Estimates cardinality for indexed scan operators only.
  // Since we only call this when we know the operator uses an index, we only need
  // to handle the indexed scan operator types.
  double EstimateIndexedScanCardinality(LogicalOperator *op) {
    MG_ASSERT(op, "Input operator is null");

    const auto &type_info = op->GetTypeInfo();
    if (type_info == ScanAllById::kType) {
      return 1.0;
    }
    if (type_info == ScanAllByLabel::kType) {
      auto *scan_op = dynamic_cast<ScanAllByLabel *>(op);
      return static_cast<double>(db_->VerticesCount(scan_op->label_));
    }
    if (type_info == ScanAllByLabelProperties::kType) {
      auto *scan_op = dynamic_cast<ScanAllByLabelProperties *>(op);

      auto maybe_propertyvalue_ranges =
          scan_op->expression_ranges_ | ranges::views::transform([&](ExpressionRange const &er) {
            return er.ResolveAtPlantime(parameters_, db_->GetStorageAccessor()->GetNameIdMapper());
          }) |
          ranges::to_vector;

      auto cardinality = std::invoke([&]() -> double {
        if (ranges::none_of(maybe_propertyvalue_ranges, [](auto &&pvr) { return pvr == std::nullopt; })) {
          auto propertyvalue_ranges = maybe_propertyvalue_ranges |
                                      ranges::views::transform([](auto &&optional) { return *optional; }) |
                                      ranges::to_vector;

          return db_->VerticesCount(scan_op->label_, scan_op->properties_, propertyvalue_ranges);
        }
        auto const rows = EstimateInListRows(db_,
                                             scan_op->label_,
                                             scan_op->properties_,
                                             scan_op->expression_ranges_,
                                             std::move(maybe_propertyvalue_ranges),
                                             parameters_);
        return rows.value_or(db_->VerticesCount(scan_op->label_, scan_op->properties_) * CardParam::kFilter);
      });
      return static_cast<double>(cardinality);
    }
    if (type_info == ScanAllByVertexProperty::kType) {
      auto *scan_op = dynamic_cast<ScanAllByVertexProperty *>(op);
      auto *mapper = db_->GetStorageAccessor()->GetNameIdMapper();
      if (auto pvr = scan_op->expression_range_.ResolveAtPlantime(parameters_, mapper)) {
        // An empty range carries no bounds, which counted as unbounded would estimate the whole
        // property rather than the nothing it matches.
        if (pvr->type_ == storage::PropertyRangeType::INVALID) return 0.0;
        if (pvr->type_ == storage::PropertyRangeType::IS_NOT_NULL) {
          return static_cast<double>(db_->VerticesCount(scan_op->property_));
        }
        if (pvr->type_ == storage::PropertyRangeType::BOUNDED && pvr->lower_ && pvr->upper_ &&
            pvr->lower_->value() == pvr->upper_->value()) {
          return static_cast<double>(db_->VerticesCount(scan_op->property_, pvr->lower_->value()));
        }
        return static_cast<double>(db_->VerticesCount(scan_op->property_, pvr->lower_, pvr->upper_));
      }
      if (auto *list = scan_op->expression_range_.membership_list_) {
        double sum = 0.0;
        for (auto *elem : list->elements_) {
          auto resolved = ExpressionRange::Equal(elem).ResolveAtPlantime(parameters_, mapper);
          if (!resolved) return static_cast<double>(db_->VerticesCount(scan_op->property_));
          // The same rule the single-value path above follows: an empty range carries no bounds,
          // and it counts for nothing rather than being read as one.
          if (resolved->type_ == storage::PropertyRangeType::INVALID) continue;
          sum += db_->VerticesCount(scan_op->property_, resolved->lower_->value());
        }
        return sum;
      }
      return static_cast<double>(db_->VerticesCount(scan_op->property_));
    }
    // For other operators, traverse to find the underlying scan
    // This handles cases like Filter -> ScanAllByLabel
    if (op->HasSingleInput()) {
      return EstimateIndexedScanCardinality(op->input().get());
    }

    // this should never be reached because HasIndexedSource should filter out all other types of indices
    spdlog::error("Unknown indexed scan operator type");
    return static_cast<double>(db_->VerticesCount());
  }

  // Metadata about what needs to be erased when applying an indexed scan.
  struct ScanByIndexMetadata {
    std::vector<FilterInfo> filters_to_erase;
    std::vector<Expression *> expressions_to_mark_for_removal;
    std::vector<LabelIx> labels_to_erase;   // For EraseLabelFilter or EraseOrLabelFilter
    bool is_or_label_filter = false;        // If true, use EraseOrLabelFilter instead of EraseLabelFilter
    bool all_property_filters_same = true;  // For OR labels: whether all filters are the same
    Symbol node_symbol;                     // Needed for EraseLabelFilter/EraseOrLabelFilter
  };

  struct ScanByIndexResult {
    std::shared_ptr<LogicalOperator> operator_;
    ScanByIndexMetadata metadata_;
    bool has_in_filter = false;    // true when an IN-list filter was rewritten to Unwind + equality scan
    int64_t estimated_count = -1;  // approximate row count, set by some index lookups for comparison
  };

  std::optional<ScanByIndexResult> FindBestVertexPropertyScan(
      Symbol const &node_symbol, std::unordered_set<Symbol> const &bound_symbols,
      std::shared_ptr<LogicalOperator> input, storage::View view, ScanByIndexMetadata metadata,
      std::optional<int64_t> const &max_vertex_count = std::nullopt) {
    auto property_filters = filters_.PropertyFilters(node_symbol);

    struct Candidate {
      FilterInfo filter;
      storage::PropertyId property;
      int64_t estimated_count;
      bool has_hint;
    };

    std::optional<Candidate> best;

    for (auto const &filter : property_filters) {
      if (!CanKeyIndexScan(node_symbol, bound_symbols, filter)) continue;
      if (filter.property_filter->property_ids_.path.size() != 1) continue;
      auto const &prop_ix = filter.property_filter->property_ids_.path[0];
      auto property = GetProperty(prop_ix);
      if (!db_->VertexPropertyIndexReady(property)) continue;
      auto const total = db_->VerticesCount(property);
      auto const estimated = filter.property_filter->type_ == PropertyFilter::Type::IS_NOT_NULL
                                 ? total
                                 : static_cast<int64_t>(total * CardParam::kFilter);
      auto const has_hint = index_hints_.HasVertexPropertyIndex(db_, property);
      if (!best || (has_hint && !best->has_hint) || estimated < best->estimated_count) {
        best = Candidate{filter, property, estimated, has_hint};
      }
    }

    if (!best) return std::nullopt;
    if (max_vertex_count && best->estimated_count > *max_vertex_count) return std::nullopt;

    auto const &prop_filter = *best->filter.property_filter;
    if (!PropertyFilter::RequiresPostFilterOnNodeScan(prop_filter.type_)) {
      metadata.expressions_to_mark_for_removal.push_back(best->filter.expression);
    }
    metadata.filters_to_erase.push_back(best->filter);

    auto const estimated_count = best->estimated_count;

    if (prop_filter.lower_bound_ || prop_filter.upper_bound_) {
      return ScanByIndexResult{std::make_shared<ScanAllByVertexProperty>(
                                   input,
                                   node_symbol,
                                   best->property,
                                   ExpressionRange::Range(prop_filter.lower_bound_, prop_filter.upper_bound_),
                                   view),
                               std::move(metadata),
                               false,
                               estimated_count};
    }
    auto const make_string_range = [&]() -> std::optional<ExpressionRange> {
      switch (prop_filter.type_) {
        case PropertyFilter::Type::REGEX_MATCH:
          return ExpressionRange::RegexMatch(prop_filter.value_);
        case PropertyFilter::Type::STARTS_WITH:
          return ExpressionRange::StartsWith(prop_filter.value_);
        case PropertyFilter::Type::CONTAINS:
          return ExpressionRange::Contains(prop_filter.value_);
        case PropertyFilter::Type::ENDS_WITH:
          return ExpressionRange::EndsWith(prop_filter.value_);
        default:
          return std::nullopt;
      }
    };
    if (auto range = make_string_range()) {
      return ScanByIndexResult{
          std::make_shared<ScanAllByVertexProperty>(input, node_symbol, best->property, std::move(*range), view),
          std::move(metadata),
          false,
          estimated_count};
    }
    if (prop_filter.type_ == PropertyFilter::Type::IN) {
      auto *membership_list = utils::Downcast<ListLiteral>(prop_filter.value_);
      auto unwound = UnwindMembershipList(*symbol_table_, ast_storage_, input, prop_filter.value_);
      return ScanByIndexResult{
          std::make_shared<ScanAllByVertexProperty>(std::move(unwound.op),
                                                    node_symbol,
                                                    best->property,
                                                    ExpressionRange::In(unwound.element, membership_list),
                                                    view),
          std::move(metadata),
          true,
          estimated_count};
    }
    if (prop_filter.type_ == PropertyFilter::Type::IS_NOT_NULL) {
      return ScanByIndexResult{std::make_shared<ScanAllByVertexProperty>(
                                   input, node_symbol, best->property, ExpressionRange::IsNotNull(), view),
                               std::move(metadata),
                               false,
                               estimated_count};
    }
    MG_ASSERT(prop_filter.value_, "Property filter should either have bounds or a value expression.");
    return ScanByIndexResult{std::make_shared<ScanAllByVertexProperty>(
                                 input, node_symbol, best->property, ExpressionRange::Equal(prop_filter.value_), view),
                             std::move(metadata),
                             false,
                             estimated_count};
  }

  // Finds the best indexed scan operator for the given ScanAll without applying side effects.
  // Returns the operator and metadata about what needs to be erased.
  // This works because all filters are stored globally during the Previsit(Filter)
  std::optional<ScanByIndexResult> FindBestScanByIndex(const ScanAll &scan,
                                                       const std::optional<int64_t> &max_vertex_count = std::nullopt) {
    auto input = scan.input();
    const auto &node_symbol = scan.output_symbol_;
    const auto &view = scan.view_;

    const auto &modified_symbols = scan.ModifiedSymbols(*symbol_table_);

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

    auto const to_expression_range = [](auto &&filter, ListLiteral *membership_list = nullptr) -> ExpressionRange {
      return FilterToExpressionRange(filter, membership_list);
    };

    // Lower an `x IN list` filter to a per-element index scan: chain
    // Unwind(toSet(coalesce(list_expr, []))) onto `input` and return the
    // anonymous identifier bound to each unwound element for the caller's scan.
    auto unwind_membership_list = [&](Expression *list_expr) -> Identifier * {
      auto unwound = UnwindMembershipList(*symbol_table_, ast_storage_, input, list_expr);
      input = std::move(unwound.op);
      return unwound.element;
    };

    // TODO(buda): ScanAllByLabelProperty + Filter should be considered
    // here once the operator and the right cardinality estimation exist.
    // TODO: Currently IN uses unwind, this means multiple scans, this could be better
    //  performance if we use single scan
    auto make_unwinds = [&](FilterInfo const &filter_info) -> FilterInfo {
      if (filter_info.property_filter->type_ == PropertyFilter::Type::IN) {
        FilterInfo cpy = filter_info;
        cpy.property_filter->value_ = unwind_membership_list(filter_info.property_filter->value_);
        return cpy;
      }
      return filter_info;
    };

    auto const capture_membership_list = [](FilterInfo const &fi) -> ListLiteral * {
      if (fi.property_filter && fi.property_filter->type_ == PropertyFilter::Type::IN)
        return utils::Downcast<ListLiteral>(fi.property_filter->value_);
      return nullptr;
    };

    ScanByIndexMetadata metadata;
    metadata.node_symbol = node_symbol;

    // First, try to see if we can find a vertex by ID.
    if (!max_vertex_count || *max_vertex_count >= 1) {
      for (const auto &filter : filters_.IdFilters(node_symbol)) {
        if (filter.id_filter->is_symbol_in_value_ || !are_bound(filter.used_symbols)) continue;
        auto *value = filter.id_filter->value_;
        metadata.filters_to_erase.push_back(filter);
        metadata.expressions_to_mark_for_removal.push_back(filter.expression);
        if (filter.id_filter->type_ == IdFilter::Type::IN) {
          // has_in_filter is set below so order-by elimination is disabled and
          // an ORDER BY id(n) over the unwound scan is not wrongly elided.
          auto *element = unwind_membership_list(value);
          return ScanByIndexResult{
              std::make_shared<ScanAllById>(input, node_symbol, element, view, /*expects_string_id=*/false),
              std::move(metadata),
              /*has_in_filter=*/true};
        }
        return ScanByIndexResult{
            std::make_shared<ScanAllById>(input, node_symbol, value, view, filter.id_filter->expects_string_id_),
            std::move(metadata)};
      }
    }
    auto labels = filters_.FilteredLabels(node_symbol);
    auto or_labels = filters_.FilteredOrLabels(node_symbol);
    if (labels.empty() && or_labels.empty()) {
      return FindBestVertexPropertyScan(node_symbol, bound_symbols, input, view, metadata, max_vertex_count);
    }

    // Point index prefered over regular label+property index
    // TODO: figure out how to make NEW work
    if (view == storage::View::OLD) {
      auto found_index = FindBestPointLabelPropertyIndex(node_symbol, bound_symbols);

      if (found_index) {
        FilterInfo const &filter = found_index->filter;
        auto const &point_filter = filter.point_filter.value();

        metadata.filters_to_erase.push_back(filter);
        metadata.labels_to_erase.push_back(found_index->label);
        metadata.expressions_to_mark_for_removal.push_back(filter.expression);

        std::unique_ptr<LogicalOperator> op;
        switch (point_filter.function_) {
          using enum PointFilter::Function;
          case DISTANCE: {
            op = std::make_unique<ScanAllByPointDistance>(input,
                                                          node_symbol,
                                                          GetLabel(found_index->label),
                                                          GetProperty(point_filter.property_),
                                                          point_filter.distance_.cmp_value_,  // uses the CRS from here
                                                          point_filter.distance_.boundary_value_,
                                                          point_filter.distance_.boundary_condition_);
            break;
          }
          case WITHINBBOX: {
            auto *expr = std::invoke([&]() -> Expression * {
              // if condition known at plan time, use PrimitiveLiteral
              if (point_filter.withinbbox_.condition_) {
                auto is_inside = point_filter.withinbbox_.condition_ == WithinBBoxCondition::INSIDE;

                auto *new_expr = ast_storage_->Create<PrimitiveLiteral>();
                new_expr->value_ = storage::ExternalPropertyValue{is_inside};
                return new_expr;
              }
              // else use provided evaluation time expression
              return point_filter.withinbbox_.boundary_value_;
            });
            op = std::make_unique<ScanAllByPointWithinbbox>(input,
                                                            node_symbol,
                                                            GetLabel(found_index->label),
                                                            GetProperty(point_filter.property_),
                                                            point_filter.withinbbox_.bottom_left_,
                                                            point_filter.withinbbox_.top_right_,
                                                            expr);
            break;
          }
        }
        return ScanByIndexResult{std::move(op), std::move(metadata)};
      }
    }
    // Global vertex-property index: a hint on it overrides label+property, else it may beat a label-only scan and,
    // beside a label disjunction, replace the scan the seek competes with.
    auto vertex_prop_result =
        FindBestVertexPropertyScan(node_symbol, bound_symbols, input, view, metadata, max_vertex_count);
    if (!index_hints_.vertex_property_index_hints_.empty() && vertex_prop_result) return std::move(*vertex_prop_result);

    std::optional<LabelPropertyIndex> found_index = FindBestLabelPropertiesIndex(node_symbol, bound_symbols);
    if (found_index &&
        // Use label+property index if we satisfy max_vertex_count.
        (!max_vertex_count || *max_vertex_count >= found_index->vertex_count) &&
        (or_labels.empty() || (or_seek_allowed_ && OrSeekWins(*found_index,
                                                              node_symbol,
                                                              bound_symbols,
                                                              labels,
                                                              or_labels,
                                                              vertex_prop_result ? &*vertex_prop_result : nullptr)))) {
      // When a selected filter is IS_NOT_NULL but a string predicate (CONTAINS/ENDS_WITH/REGEX)
      // exists for the same property, upgrade to the string predicate. Both scan the same index
      // range, but the string predicate attaches a ValuePredicate enabling index skip scan.
      std::vector<FilterInfo> superseded_filters;
      for (auto &filter_info : found_index->filters) {
        if (filter_info.property_filter->type_ != PropertyFilter::Type::IS_NOT_NULL) continue;
        for (auto const &candidate : filters_.PropertyFilters(node_symbol)) {
          if (candidate.property_filter->property_ids_ != filter_info.property_filter->property_ids_) continue;
          auto const ct = candidate.property_filter->type_;
          if (ct != PropertyFilter::Type::CONTAINS && ct != PropertyFilter::Type::ENDS_WITH &&
              ct != PropertyFilter::Type::REGEX_MATCH)
            continue;
          if (!CanKeyIndexScan(node_symbol, bound_symbols, candidate)) continue;
          superseded_filters.push_back(filter_info);
          filter_info = candidate;
          break;
        }
      }
      for (auto const &f : superseded_filters) {
        metadata.filters_to_erase.push_back(f);
        metadata.expressions_to_mark_for_removal.push_back(f.expression);
      }

      // Collect metadata for filter cleanup
      for (auto const &filter_info : found_index->filters) {
        const PropertyFilter prop_filter = *filter_info.property_filter;

        if (!PropertyFilter::RequiresPostFilterOnNodeScan(prop_filter.type_)) {
          metadata.expressions_to_mark_for_removal.push_back(filter_info.expression);
        }

        metadata.filters_to_erase.push_back(filter_info);
      }
      metadata.labels_to_erase.push_back(found_index->label);

      const bool has_in = std::ranges::any_of(found_index->filters, [](const FilterInfo &f) {
        return f.property_filter && f.property_filter->type_ == PropertyFilter::Type::IN;
      });
      // Capture original IN list member expressions before make_unwinds
      // replaces them with anonymous symbols
      auto membership_lists =
          found_index->filters | ranges::views::transform(capture_membership_list) | ranges::to_vector;
      auto value_expressions = found_index->filters | ranges::views::transform(make_unwinds) | ranges::to_vector;
      auto expr_ranges =
          ranges::views::zip(value_expressions, membership_lists) |
          ranges::views::transform([&](auto const &pair) { return to_expression_range(pair.first, pair.second); }) |
          ranges::to_vector;

      auto op = std::make_unique<ScanAllByLabelProperties>(input,
                                                           node_symbol,
                                                           GetLabel(found_index->label),
                                                           std::move(found_index->properties),
                                                           std::move(expr_ranges),
                                                           view);
      op->index_order_ = found_index->order;
      return ScanByIndexResult{std::move(op), std::move(metadata), has_in};
    }

    if (!labels.empty()) {
      auto maybe_label = FindBestLabelIndex(labels);
      if (maybe_label) {
        const auto &label = *maybe_label;
        auto const label_count = db_->VerticesCount(GetLabel(label));
        if (!max_vertex_count || label_count <= *max_vertex_count) {
          if (vertex_prop_result && vertex_prop_result->estimated_count < label_count) {
            return std::move(*vertex_prop_result);
          }
          metadata.labels_to_erase.push_back(label);
          auto op = std::make_unique<ScanAllByLabel>(input, node_symbol, GetLabel(label), view);
          return ScanByIndexResult{std::move(op), std::move(metadata)};
        }
      }
    }
    if (!or_labels.empty()) {
      auto best_group = FindBestIndexGroup(node_symbol, bound_symbols, or_labels);
      // If we satisfy max_vertex_count and if there is a group for which we can find an index let's use it and chain
      // it in unions
      if ((!max_vertex_count || best_group.vertex_count <= *max_vertex_count) && !best_group.indices.empty()) {
        // Prefer vertex-property scan only if it has a lower estimated count than the OR-labels union
        if (vertex_prop_result && vertex_prop_result->estimated_count < best_group.vertex_count) {
          return std::move(*vertex_prop_result);
        }
        // Collect one index scan per disjoined label, then fold them into a
        // balanced Union tree with a single deduplicating Distinct on top.
        std::vector<std::unique_ptr<LogicalOperator>> scans;
        scans.reserve(best_group.indices.size());
        metadata.labels_to_erase.reserve(best_group.indices.size());
        std::optional<std::vector<storage::PropertyPath>>
            filtered_property_ids;  // Used to check if all indices uses the same filter
        metadata.all_property_filters_same =
            true;  // Used to check if all indices uses the same filter -> if yes we can remove the filter
        for (const auto &index : best_group.indices) {
          if (std::holds_alternative<LabelIx>(index)) {
            metadata.all_property_filters_same = false;
            metadata.labels_to_erase.push_back(std::get<LabelIx>(index));
            scans.push_back(
                std::make_unique<ScanAllByLabel>(input, node_symbol, GetLabel(std::get<LabelIx>(index)), view));
          } else {
            auto &label_property_index = std::get<LabelPropertyIndex>(index);
            metadata.labels_to_erase.push_back(label_property_index.label);
            if (filtered_property_ids && *filtered_property_ids != label_property_index.properties) {
              metadata.all_property_filters_same = false;
            }
            filtered_property_ids = label_property_index.properties;
            // Filter cleanup, track which expressions to remove
            for (auto const &filter_info : label_property_index.filters) {
              const PropertyFilter prop_filter = *filter_info.property_filter;
              if (!PropertyFilter::RequiresPostFilterOnNodeScan(prop_filter.type_)) {
                metadata.expressions_to_mark_for_removal.push_back(filter_info.expression);
              }
            }
            auto or_membership_lists =
                label_property_index.filters | ranges::views::transform(capture_membership_list) | ranges::to_vector;
            auto value_expressions =
                label_property_index.filters | ranges::views::transform(make_unwinds) | ranges::to_vector;
            auto expr_ranges = ranges::views::zip(value_expressions, or_membership_lists) |
                               ranges::views::transform(
                                   [&](auto const &pair) { return to_expression_range(pair.first, pair.second); }) |
                               ranges::to_vector;
            auto label_property_index_scan =
                std::make_unique<ScanAllByLabelProperties>(input,
                                                           node_symbol,
                                                           GetLabel(label_property_index.label),
                                                           std::move(label_property_index.properties),
                                                           std::move(expr_ranges),
                                                           view);
            label_property_index_scan->index_order_ = label_property_index.order;
            scans.push_back(std::move(label_property_index_scan));
          }
        }
        metadata.is_or_label_filter = true;
        return ScanByIndexResult{BalancedDisjunctionUnion(std::move(scans), node_symbol), std::move(metadata)};
      }
    }
    if (vertex_prop_result) return std::move(*vertex_prop_result);
    return std::nullopt;
  }

  // Applies the side effects of using an indexed scan (erases filters, marks expressions for removal).
  void ApplyScanByIndex(const ScanByIndexMetadata &metadata) {
    // Erase filters
    for (const auto &filter : metadata.filters_to_erase) {
      filters_.EraseFilter(filter);
    }

    // Erase label filters and collect removed expressions
    std::vector<Expression *> removed_expressions;
    if (metadata.is_or_label_filter) {
      filters_.EraseOrLabelFilter(metadata.node_symbol, metadata.labels_to_erase, &removed_expressions);
    } else {
      for (const auto &label : metadata.labels_to_erase) {
        std::vector<Expression *> label_removed_expressions;
        filters_.EraseLabelFilter(metadata.node_symbol, label, &label_removed_expressions);
        removed_expressions.insert(
            removed_expressions.end(), label_removed_expressions.begin(), label_removed_expressions.end());
      }
    }

    // Mark expressions for removal
    if (!metadata.is_or_label_filter || metadata.all_property_filters_same) {
      filter_exprs_for_removal_.insert(metadata.expressions_to_mark_for_removal.begin(),
                                       metadata.expressions_to_mark_for_removal.end());
    }
    filter_exprs_for_removal_.insert(removed_expressions.begin(), removed_expressions.end());
  }

  // Creates a ScanAll by the best possible index for the `node_symbol`. If the node
  // does not have at least a label, no indexed lookup can be created and
  // `nullptr` is returned. The operator is chained after `input`. Optional
  // `max_vertex_count` controls, whether no operator should be created if the
  // vertex count in the best index exceeds this number. In such a case,
  // `nullptr` is returned and `input` is not chained.
  // In case of a "or" expression on labels the Distinct operator will be returned with the
  // Union operator as input. Union will have as input the ScanAll operator.
  // TODO: Add new operator instead of Distinct + Union
  struct GenScanResult {
    std::shared_ptr<LogicalOperator> op;
    bool has_in_filter = false;
  };

  GenScanResult GenScanByIndex(const ScanAll &scan, const std::optional<int64_t> &max_vertex_count = std::nullopt) {
    auto result = FindBestScanByIndex(scan, max_vertex_count);
    if (!result) {
      return {};
    }
    ApplyScanByIndex(result->metadata_);
    return {std::move(result->operator_), result->has_in_filter};
  }
};

}  // namespace impl

template <class TDbAccessor>
std::unique_ptr<LogicalOperator> RewriteWithIndexLookup(std::unique_ptr<LogicalOperator> root_op,
                                                        SymbolTable *symbol_table, AstStorage *ast_storage,
                                                        TDbAccessor *db, IndexHints index_hints,
                                                        const Parameters &parameters, bool parallel_execution = false) {
  // Parallel execution keeps the label scan: a parallel seek builds index chunks once per IN element.
  bool const or_seek_allowed = !parallel_execution && impl::CanSeekBesideLabelDisjunction(*root_op, db);
  impl::IndexLookupRewriter<TDbAccessor> rewriter(
      symbol_table, ast_storage, db, index_hints, parameters, parallel_execution, {}, or_seek_allowed);
  root_op->Accept(rewriter);
  if (rewriter.new_root_) {
    // The root operator was removed (e.g., OrderBy elimination or Filter removal).
    // Since the internal tree uses shared_ptr but this function returns unique_ptr,
    // we clone the new root subtree to get a properly-owned unique_ptr hierarchy.
    return rewriter.new_root_->Clone(ast_storage);
  }
  return root_op;
}

}  // namespace memgraph::query::plan
