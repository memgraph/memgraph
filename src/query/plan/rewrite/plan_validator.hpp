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
#include <cstdint>

#include "query/plan/operator.hpp"

namespace memgraph::query::plan {

/// Ordered from best to worst.
enum class PlanValidity : uint8_t {
  VALID,
  /// Scans an edge type or type+property index in an OPTIONAL MATCH that depends on its input. Used only when no
  /// plan is valid: cost can underestimate the expansions above it. Edge id and global property scans stay VALID.
  LAST_RESORT,
  INVALID,
};

namespace impl {

class PlanValidator final : public HierarchicalLogicalOperatorVisitor {
 public:
  PlanValidator(const SymbolTable &symbol_table) : symbol_table_(symbol_table) {}

  ~PlanValidator() override = default;

  using HierarchicalLogicalOperatorVisitor::PostVisit;
  using HierarchicalLogicalOperatorVisitor::PreVisit;
  using HierarchicalLogicalOperatorVisitor::Visit;

  bool Visit(Once &t) override { return true; }

  bool PreVisit(ScanAllByEdge &op) override {
    validity_ = PlanValidity::INVALID;
    return false;
  }

  bool PreVisit(ScanAllByEdgeType & /*op*/) override { return RateEdgeIndexScan(); }

  bool PreVisit(ScanAllByEdgeTypeProperty & /*op*/) override { return RateEdgeIndexScan(); }

  bool PreVisit(ScanParallelByEdge &op) override {
    validity_ = PlanValidity::INVALID;
    return false;
  }

  bool PreVisit(ScanParallelByEdgeType & /*op*/) override { return RateEdgeIndexScan(); }

  bool PreVisit(ScanParallelByEdgeTypeProperty & /*op*/) override { return RateEdgeIndexScan(); }

  bool PreVisit(Optional &op) override {
    // A separate validator rates the input branch, so the flag for the optional branch does not reach it.
    auto input_validator = PlanValidator{symbol_table_};
    op.input_->Accept(input_validator);
    validity_ = std::max(validity_, input_validator.validity_);

    auto input_modified_symbols = op.input_->ModifiedSymbols(symbol_table_);
    auto optional_modified_symbols = op.optional_->ModifiedSymbols(symbol_table_);

    std::unordered_set<Symbol> input_symbols(input_modified_symbols.begin(), input_modified_symbols.end());
    std::vector<Symbol> intersection;
    for (auto symbol : optional_modified_symbols) {
      if (input_symbols.count(symbol)) {
        intersection.push_back(symbol);
        break;
      }
    }

    if (!intersection.empty()) {
      scope_.should_avoid_edge_index_scan_ = true;
    }

    op.optional_->Accept(*this);

    scope_.should_avoid_edge_index_scan_ = false;

    // we have manually gotten through the input and the optional so we can quit the execution
    return false;
  }

  PlanValidity Validity() const { return validity_; }

 private:
  struct Scope {
    bool should_avoid_edge_index_scan_{false};
  };

  const SymbolTable &symbol_table_;
  PlanValidity validity_{PlanValidity::VALID};
  Scope scope_;

  // The walk goes on: an operator below can still make the plan invalid.
  bool RateEdgeIndexScan() {
    if (scope_.should_avoid_edge_index_scan_) validity_ = std::max(validity_, PlanValidity::LAST_RESORT);
    return true;
  }
};

}  // namespace impl

inline PlanValidity ValidatePlan(LogicalOperator &root_op, const SymbolTable &symbol_table) {
  auto validator = impl::PlanValidator{symbol_table};
  root_op.Accept(validator);
  return validator.Validity();
}

}  // namespace memgraph::query::plan
