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
#include <cmath>
#include <concepts>
#include <optional>
#include <vector>

#include <range/v3/all.hpp>

#include "query/frontend/ast/ast.hpp"
#include "query/frontend/ast/ast_visitor.hpp"
#include "query/frontend/semantic/symbol_table.hpp"
#include "query/parameters.hpp"
#include "query/plan/cost_constants.hpp"
#include "query/plan/list_length_bucket.hpp"
#include "query/plan/operator.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/indices/label_property_index.hpp"
#include "storage/v2/indices/property_path.hpp"
#include "utils/typeinfo.hpp"

namespace memgraph::query::plan {

// The `IN` -> `Unwind` lowering wraps the original list in toSet(coalesce(list, [])).
// Returns that list as written if the expression has that form, else `nullptr`.
inline auto ExtractListFromInUnwind(Expression *expr) -> Expression * {
  auto *func = utils::Downcast<Function>(expr);
  if (!func || func->function_name_ != "TOSET" || func->arguments_.size() != 1) return nullptr;
  auto *coalesce = utils::Downcast<Coalesce>(func->arguments_[0]);
  if (!coalesce || coalesce->expressions_.empty()) return nullptr;
  return coalesce->expressions_[0];
}

/// Rows an Unwind of `list` yields, as far as planning can tell: a literal's element count, or the upper end of a
/// parameter list's length bucket. A null or empty list counts one row: a zero would wipe out every cost after it.
inline auto ListLengthAtPlantime(Expression const *list, Parameters const &parameters) -> std::optional<double> {
  auto const at_least_one_row = [](double length) { return std::max(length, 1.0); };
  if (auto const *literal = utils::Downcast<ListLiteral const>(list)) {
    return at_least_one_row(static_cast<double>(literal->elements_.size()));
  }
  auto const *lookup = utils::Downcast<ParameterLookup const>(list);
  if (!lookup) return std::nullopt;
  auto const *value = parameters.MaybeAtTokenPosition(lookup->token_position_);
  if (!value) return std::nullopt;
  if (value->IsNull()) return 1.0;
  if (!value->IsAnyList()) return std::nullopt;
  return at_least_one_row(BucketUpper(ListLengthBucket(value->ListSize())));
}

/// The IN list of `range` when it is written as a literal, whose elements can be read one by one.
inline auto MembershipLiteral(ExpressionRange const &range) -> ListLiteral * {
  return utils::Downcast<ListLiteral>(range.membership_list_);
}

// Sums VerticesCount over the elements of a literal IN list at pvrs[slot]; other slots must be resolved.
// Absent for a non-literal list or an element unresolved at plan time.
template <typename TDbAccessor>
auto EstimateInListSum(TDbAccessor *db, storage::LabelId label, std::vector<storage::PropertyPath> const &properties,
                       Expression *list, size_t slot, std::vector<storage::PropertyValueRange> &pvrs,
                       Parameters const &parameters) -> std::optional<double> {
  auto *literal = utils::Downcast<ListLiteral>(list);
  if (!literal) return std::nullopt;
  auto *mapper = db->GetNameIdMapper();
  double sum = 0.0;
  for (auto *elem : literal->elements_) {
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

/// Rows a label-properties scan yields over runtime IN lists, lists combined as independent and clamped to the range.
/// Not floored or divided by the list length. Absent when a slot is neither resolved nor an IN list.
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
                             expression_ranges[in_slots.front()].membership_list_,
                             in_slots.front(),
                             pvrs,
                             parameters);
  }

  auto const total = db->VerticesCount(label, properties, pvrs);
  if (total == 0) return 0.0;
  double result = 1.0;
  for (auto slot : in_slots) {
    auto const marginal =
        EstimateInListSum(db, label, properties, expression_ranges[slot].membership_list_, slot, pvrs, parameters);
    if (!marginal) return std::nullopt;
    result *= *marginal;
    // The next list is counted with this one open again, as the others already are.
    pvrs[slot] = storage::PropertyValueRange::IsNotNull();
  }
  result /= std::pow(static_cast<double>(total), static_cast<double>(in_slots.size() - 1));
  return std::min(result, static_cast<double>(total));
}

/// Whether `expression` reads a matched vertex, edge or path: a join key, priced at kFilter of the index. The average
/// group made an IndexedJoin on large groups beat the HashJoin, over-priced as a nested loop: up to 710x slower.
// TODO: price join keys by Σg²/n once HashJoin/Cartesian are priced as executed and seek rows are calibrated.
inline bool ReadsMatchedElement(Expression *expression, SymbolTable const &table) {
  class Reader : public HierarchicalTreeVisitor {
   public:
    explicit Reader(SymbolTable const &table) : table_(table) {}

    using HierarchicalTreeVisitor::PostVisit;
    using HierarchicalTreeVisitor::PreVisit;
    using HierarchicalTreeVisitor::Visit;

    bool Visit(Identifier &ident) override {
      // Unmapped identifiers (unit-built plans) carry no type.
      if (ident.symbol_pos_ < 0) return true;
      using enum Symbol::Type;
      auto const type = table_.at(ident).type();
      found |= type == VERTEX || type == EDGE || type == EDGE_LIST || type == PATH;
      return true;
    }

    bool Visit(PrimitiveLiteral &) override { return true; }

    bool Visit(ParameterLookup &) override { return true; }

    bool Visit(EnumValueAccess &) override { return true; }

    bool found{false};

   private:
    SymbolTable const &table_;
  };

  if (!expression) return false;
  Reader reader{table};
  expression->Accept(reader);
  return reader.found;
}

/// Rows a label-properties seek yields when a slot is unknown: open it, narrow by min(1, G(u+1)/G(u)), times list
/// lengths. G(k) = average group over the first k slots, G(0) = entries. Absent for an unresolved range or length.
template <typename TDbAccessor, std::invocable<Expression const *> TListLength>
auto EstimateUnknownLabelPropertiesRows(TDbAccessor *db, storage::LabelId label,
                                        std::vector<storage::PropertyPath> const &properties,
                                        std::vector<ExpressionRange> const &expression_ranges,
                                        std::vector<std::optional<storage::PropertyValueRange>> maybe_ranges,
                                        Parameters const &parameters, SymbolTable const &table,
                                        TListLength const &list_length) -> std::optional<double> {
  auto *mapper = db->GetStorageAccessor()->GetNameIdMapper();
  auto const resolves = [&](ListLiteral const *list) {
    return list && std::ranges::all_of(list->elements_, [&](Expression *elem) {
             return ExpressionRange::Equal(elem).ResolveAtPlantime(parameters, mapper).has_value();
           });
  };
  std::vector<size_t> unknown_slots;
  double lengths = 1.0;
  for (size_t slot = 0; slot != expression_ranges.size(); ++slot) {
    if (maybe_ranges[slot]) continue;
    auto const &range = expression_ranges[slot];
    auto *value = range.membership_list_ ? range.membership_list_ : range.lower_ ? range.lower_->value() : nullptr;
    if (ReadsMatchedElement(value, table)) return std::nullopt;  // a join key: the caller's kFilter of the index
    if (range.membership_list_) {
      if (resolves(MembershipLiteral(range))) continue;  // counted per element below
      std::optional<double> const length = list_length(range.membership_list_);
      if (!length) return std::nullopt;
      lengths *= *length;
    } else if (range.type_ != ExpressionRange::Type::EQUAL) {
      return std::nullopt;
    }
    unknown_slots.push_back(slot);
    maybe_ranges[slot] = storage::PropertyValueRange::IsNotNull();
  }

  auto const entries = static_cast<double>(db->VerticesCount(label, properties));
  if (entries <= 0) return 0.0;
  auto const open_rows = [&]() -> double {
    if (ranges::none_of(maybe_ranges, [](auto const &pvr) { return pvr == std::nullopt; })) {
      auto pvrs = maybe_ranges | ranges::views::transform([](auto const &opt) { return *opt; }) | ranges::to_vector;
      return static_cast<double>(db->VerticesCount(label, properties, pvrs));
    }
    return EstimateInListRows(db, label, properties, expression_ranges, maybe_ranges, parameters).value_or(entries);
  }();

  // ANALYZE measured the group over every slot; storage estimates every shorter prefix.
  auto const stats = db->GetIndexStats(label, properties);
  auto const group = [&](size_t prefix) -> double {
    if (prefix == 0) return entries;
    if (prefix == properties.size() && stats) return stats->avg_group_size;
    return db->AverageVertexGroupSize(label, properties, prefix);
  };
  double rows = open_rows * lengths;
  for (auto slot : unknown_slots) {
    auto const wider = group(slot);
    if (wider > 0) rows *= std::min(1.0, group(slot + 1) / wider);
  }
  return std::min(rows, entries);
}

}  // namespace memgraph::query::plan
