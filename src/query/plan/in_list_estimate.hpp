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
#include <optional>
#include <vector>

#include <range/v3/all.hpp>

#include "query/frontend/ast/ast.hpp"
#include "query/parameters.hpp"
#include "query/plan/operator.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/indices/label_property_index.hpp"
#include "storage/v2/indices/property_path.hpp"
#include "utils/typeinfo.hpp"

namespace memgraph::query::plan {

// The `IN` -> `Unwind` lowering wraps the original list in toSet(coalesce(list, [])).
// Extracts and returns the inner `ListLiteral` if the expression matches that
// form, else returns `nullptr`.
inline auto ExtractListFromInUnwind(Expression *expr) -> ListLiteral * {
  auto *func = utils::Downcast<Function>(expr);
  if (!func || func->function_name_ != "TOSET" || func->arguments_.size() != 1) return nullptr;
  auto *coalesce = utils::Downcast<Coalesce>(func->arguments_[0]);
  if (!coalesce || coalesce->expressions_.empty()) return nullptr;
  return utils::Downcast<ListLiteral>(coalesce->expressions_[0]);
}

/// The IN list of `range` when it is written as a literal, whose elements can be read one by one.
inline auto MembershipLiteral(ExpressionRange const &range) -> ListLiteral * {
  return utils::Downcast<ListLiteral>(range.membership_list_);
}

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
    if (maybe_ranges[slot] || !MembershipLiteral(expression_ranges[slot])) continue;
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
                             *MembershipLiteral(expression_ranges[in_slots.front()]),
                             in_slots.front(),
                             pvrs,
                             parameters);
  }

  auto const total = db->VerticesCount(label, properties, pvrs);
  if (total == 0) return 0.0;
  double result = 1.0;
  for (auto slot : in_slots) {
    auto const marginal =
        EstimateInListSum(db, label, properties, *MembershipLiteral(expression_ranges[slot]), slot, pvrs, parameters);
    if (!marginal) return std::nullopt;
    result *= *marginal;
    // The next list is counted with this one open again, as the others already are.
    pvrs[slot] = storage::PropertyValueRange::IsNotNull();
  }
  result /= std::pow(static_cast<double>(total), static_cast<double>(in_slots.size() - 1));
  return std::min(result, static_cast<double>(total));
}

}  // namespace memgraph::query::plan
