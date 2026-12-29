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

#include <algorithm>

#include <gtest/gtest.h>
#include <memory>
#include <string>
#include <tuple>
#include <vector>

#include "query/db_accessor.hpp"
#include "query/frontend/ast/ast.hpp"
#include "query/frontend/semantic/symbol_table.hpp"
#include "query/plan/cost_estimator.hpp"
#include "query/plan/operator.hpp"
#include "query/plan/rewrite/index_lookup.hpp"
#include "query/plan/vertex_count_cache.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/storage.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "utils/bound.hpp"
#include "utils/skip_list.hpp"

using namespace memgraph::query;
using namespace memgraph::query::plan;
namespace ms = memgraph::storage;

/** A fixture for cost estimation. Sets up the database
 * and accessor (adds some vertices). Provides convenience
 * functions for creating the logical plan. Note that the
 * resulting plan is NOT fit for execution, only for cost
 * estimation testing. */
class QueryCostEstimator : public ::testing::Test {
 protected:
  std::unique_ptr<ms::Storage> db = std::make_unique<ms::InMemoryStorage>();
  std::optional<std::unique_ptr<ms::Storage::Accessor>> storage_dba;
  std::optional<memgraph::query::DbAccessor> dba;
  ms::LabelId label = db->NameToLabel("label");
  ms::PropertyId prop_a = db->NameToProperty("a");
  ms::PropertyId prop_b = db->NameToProperty("b");
  ms::PropertyId prop_c = db->NameToProperty("c");
  ms::PropertyId prop_d = db->NameToProperty("d");

  // we incrementally build the logical operator plan
  // start it off with Once
  std::shared_ptr<LogicalOperator> last_op_ = std::make_shared<Once>();

  AstStorage storage_;
  SymbolTable symbol_table_;
  Parameters parameters_;
  int symbol_count = 0;

  void SetUp() override {
    {
      auto unique_acc = db->UniqueAccess();
      ASSERT_TRUE(unique_acc->CreateIndex(label).has_value());
      ASSERT_TRUE(unique_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    }
    {
      auto unique_acc = db->UniqueAccess();
      ASSERT_TRUE(unique_acc->CreateIndex(label, {prop_a}).has_value());
      ASSERT_TRUE(unique_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    }
    {
      auto unique_acc = db->UniqueAccess();
      ASSERT_TRUE(unique_acc->CreateIndex(label, {prop_c, prop_a, prop_b}).has_value());
      ASSERT_TRUE(unique_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    }
    {
      auto unique_acc = db->UniqueAccess();
      ASSERT_TRUE(unique_acc->CreateIndex(label, {ms::PropertyPath{prop_d, prop_a}, ms::PropertyPath{prop_d, prop_b}})
                      .has_value());
      ASSERT_TRUE(unique_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    }
    storage_dba.emplace(db->Access(memgraph::storage::WRITE));
    dba.emplace(storage_dba->get());
  }

  Symbol NextSymbol() { return symbol_table_.CreateSymbol("Symbol" + std::to_string(symbol_count++), true); }

  /** Adds the given number of vertices to the DB, of which
   * the given numbers are labeled and have a property set. */
  void AddVertices(int vertex_count, int labeled_count, int property_count = 0) {
    for (int i = 0; i < vertex_count; i++) {
      auto vertex = dba->InsertVertex();
      if (i < labeled_count) {
        ASSERT_TRUE(vertex.AddLabel(label).has_value());
      }
      if (i < property_count) {
        ASSERT_TRUE(vertex.SetProperty(prop_a, ms::PropertyValue(i)).has_value());
        ASSERT_TRUE(vertex.SetProperty(prop_b, ms::PropertyValue(i)).has_value());
        ASSERT_TRUE(vertex.SetProperty(prop_c, ms::PropertyValue(i)).has_value());

        ASSERT_TRUE(vertex
                        .SetProperty(prop_d,
                                     ms::PropertyValue{ms::PropertyValue::map_t{{prop_a, ms::PropertyValue(i)},
                                                                                {prop_b, ms::PropertyValue(i)}}})
                        .has_value());
      }
    }

    dba->AdvanceCommand();
  }

  auto Cost() {
    CostEstimator<memgraph::query::DbAccessor> cost_estimator(
        &*dba, symbol_table_, parameters_, memgraph::query::plan::IndexHints());
    last_op_->Accept(cost_estimator);
    return cost_estimator.cost();
  }

  auto Cardinality() {
    CostEstimator<memgraph::query::DbAccessor> cost_estimator(
        &*dba, symbol_table_, parameters_, memgraph::query::plan::IndexHints());
    last_op_->Accept(cost_estimator);
    return cost_estimator.cardinality();
  }

  template <typename TLogicalOperator, typename... TArgs>
  void MakeOp(TArgs... args) {
    last_op_ = std::make_shared<TLogicalOperator>(args...);
  }

  template <typename TValue>
  Expression *Literal(TValue value) {
    return storage_.Create<PrimitiveLiteral>(value);
  }

  template <typename TValue>
  Expression *Parameter(TValue value) {
    int token_position = parameters_.size();
    parameters_.Add(token_position, ms::ExternalPropertyValue(value));
    return storage_.Create<ParameterLookup>(token_position);
  }

  /// A parameter holding a list of `size` integers.
  Expression *ParamList(std::size_t size) {
    return Parameter(
        ms::ExternalPropertyValue(std::vector<ms::ExternalPropertyValue>(size, ms::ExternalPropertyValue(1))));
  }

  auto InclusiveBound(Expression *expression) {
    return std::make_optional(memgraph::utils::MakeBoundInclusive(expression));
  };

  const std::nullopt_t nullopt = std::nullopt;
};

// multiply with 1 to avoid linker error (possibly fixed in CLang >= 3.81)
#define EXPECT_COST(COST) EXPECT_FLOAT_EQ(Cost(), 1 * COST)

/// What a scan costs when its walk is exactly its result, over an index holding `arity` properties.
/// Yielding a row costs more on a wider index, so the arity has to be named.
inline double ScanCost(double rows, std::size_t arity) {
  return rows * (CostParam::kScanAllByLabelPropertiesEntry + CostParam::kScanAllByLabelPropertiesRow +
                 static_cast<double>(arity) * CostParam::kScanAllByLabelPropertiesRowPerSlot);
}

TEST_F(QueryCostEstimator, Once) { EXPECT_COST(0); }

TEST_F(QueryCostEstimator, ScanAll) {
  AddVertices(100, 30, 20);
  MakeOp<ScanAll>(last_op_, NextSymbol());
  EXPECT_COST(100 * CostParam::kScanAll);
}

TEST_F(QueryCostEstimator, ScanAllByLabelCardinality) {
  AddVertices(100, 30, 20);
  MakeOp<ScanAllByLabel>(last_op_, NextSymbol(), label);
  EXPECT_COST(30 * CostParam::kScanAllByLabel);
}

TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesConstant) {
  AddVertices(100, 30, 20);
  for (auto *const_val : {Literal(12), Parameter(12)}) {
    MakeOp<ScanAllByLabelProperties>(nullptr,
                                     NextSymbol(),
                                     label,
                                     std::vector{ms::PropertyPath{prop_a}},
                                     std::vector{ExpressionRange::Equal(const_val)});
    EXPECT_COST(CostParam::kIndexSeekProbe + 1 * CostParam::kScanAllByLabelProperties);
  }
}

TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesEqualToAListHoldingNull) {
  // Equality against a value holding a Null answers Null for every row, so the
  // scan finds nothing and the estimate has to say so.
  AddVertices(100, 30, 20);
  // A vertex that does hold the sought value, so the index counts it. Without
  // one, an exact-value range over a value nothing holds already estimates the
  // minimum, and the rule below would make no difference.
  {
    auto vertex = dba->InsertVertex();
    ASSERT_TRUE(vertex.AddLabel(label).has_value());
    ASSERT_TRUE(
        vertex
            .SetProperty(prop_a,
                         ms::PropertyValue{std::vector<ms::PropertyValue>{ms::PropertyValue{}, ms::PropertyValue{}}})
            .has_value());
    dba->AdvanceCommand();
  }

  // A parameter, because that is what the planner can resolve: a list literal is
  // not known until the query runs, and is estimated as an unknown either way.
  auto *held_null =
      Parameter(std::vector<ms::ExternalPropertyValue>{ms::ExternalPropertyValue(), ms::ExternalPropertyValue()});
  MakeOp<ScanAllByLabelProperties>(nullptr,
                                   NextSymbol(),
                                   label,
                                   std::vector{ms::PropertyPath{prop_a}},
                                   std::vector{ExpressionRange::Equal(held_null)});
  // No entry can match, so the scan is charged only what everything is charged.
  EXPECT_COST(CostParam::kMinimumCost);
}

TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesConstExpr) {
  AddVertices(100, 30, 20);
  for (auto *const_val : {Literal(12), Parameter(12)}) {
    MakeOp<ScanAllByLabelProperties>(
        nullptr,
        NextSymbol(),
        label,
        std::vector{ms::PropertyPath{prop_a}},
        std::vector{ExpressionRange::Equal(storage_.Create<UnaryPlusOperator>(const_val))});
    // Not folded, so the value is unknown at plan time and priced by the index's average group: every key is unique.
    EXPECT_COST(CostParam::kIndexSeekProbe + 1 * CostParam::kScanAllByLabelProperties);
  }
}

TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesUpperConstant) {
  AddVertices(100, 30, 20);
  for (auto *const_val : {Literal(12), Parameter(12)}) {
    MakeOp<ScanAllByLabelProperties>(nullptr,
                                     NextSymbol(),
                                     label,
                                     std::vector{ms::PropertyPath{prop_a}},
                                     std::vector{ExpressionRange::Range(std::nullopt, InclusiveBound(const_val))});
    // cardinality estimation is exact for very small indexes
    EXPECT_COST(CostParam::kIndexSeekProbe + 13 * CostParam::kScanAllByLabelProperties);
  }
}

TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesLowerConstant) {
  AddVertices(100, 30, 20);
  for (auto *const_val : {Literal(17), Parameter(17)}) {
    MakeOp<ScanAllByLabelProperties>(nullptr,
                                     NextSymbol(),
                                     label,
                                     std::vector{ms::PropertyPath{prop_a}},
                                     std::vector{ExpressionRange::Range(InclusiveBound(const_val), std::nullopt)});
    // cardinality estimation is exact for very small indexes
    EXPECT_COST(CostParam::kIndexSeekProbe + 3 * CostParam::kScanAllByLabelProperties);
  }
}

TEST_F(QueryCostEstimator, ScanAllByLabelPropertieRangeConstExpr) {
  AddVertices(100, 30, 20);
  for (auto *const_val : {Literal(12), Parameter(12)}) {
    auto bound = std::make_optional(
        memgraph::utils::MakeBoundInclusive(static_cast<Expression *>(storage_.Create<UnaryPlusOperator>(const_val))));

    MakeOp<ScanAllByLabelProperties>(nullptr,
                                     NextSymbol(),
                                     label,
                                     std::vector{ms::PropertyPath{prop_a}},
                                     std::vector{ExpressionRange::Range(bound, std::nullopt)});

    EXPECT_COST(CostParam::kIndexSeekProbe + 20 * CardParam::kFilter * CostParam::kScanAllByLabelProperties);
  }
}

TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesComposite) {
  AddVertices(100, 30, 20);
  for (auto *const_val : {Literal(12), Parameter(12)}) {
    auto bound = InclusiveBound(const_val);

    MakeOp<ScanAllByLabelProperties>(
        nullptr,
        NextSymbol(),
        label,
        std::vector{ms::PropertyPath{prop_c}, ms::PropertyPath{prop_a}, ms::PropertyPath{prop_b}},
        std::vector{ExpressionRange::Range(bound, bound),
                    ExpressionRange::Range(bound, bound),
                    ExpressionRange::Range(bound, bound)});

    EXPECT_COST(CostParam::kIndexSeekProbe + ScanCost(1, 3));
  }
}

// The floor belongs to the planner, which knows a zero would wipe out a product of cardinalities. Storage
// reports what it holds. A range an entry could come to satisfy is costed at one row; a range no value can
// satisfy keeps its zero, and the two shapes have to stay apart here.
TEST_F(QueryCostEstimator, AnEmptyRangeCostsARowAndAnImpossibleOneCostsNothing) {
  AddVertices(100, 30, 20);
  auto const cost_of = [&](ExpressionRange range) {
    MakeOp<ScanAllByLabelProperties>(
        nullptr, NextSymbol(), label, std::vector{ms::PropertyPath{prop_a}}, std::vector{std::move(range)});
    return Cost();
  };

  // No vertex holds 1000, but one could before the scan runs.
  auto const absent = InclusiveBound(Literal(1000));
  EXPECT_FLOAT_EQ(cost_of(ExpressionRange::Range(absent, absent)), CostParam::kIndexSeekProbe + ScanCost(1, 1));

  // No value is at once at least an integer and at most a string, whatever the index comes to hold.
  EXPECT_FLOAT_EQ(cost_of(ExpressionRange::Range(InclusiveBound(Literal(1)), InclusiveBound(Literal("a")))),
                  1 * CostParam::kMinimumCost);
}

// A value no entry holds is still a value an entry could hold by the time the scan runs, so the range costs a row
// rather than nothing. Only a range no value can satisfy costs nothing.
TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesComposite_CostsARowWhenNoEntryHoldsTheValue) {
  AddVertices(100, 30, 20);
  auto b_bound = InclusiveBound(Literal(1000));
  for (auto *const_val : {Literal(12), Parameter(12)}) {
    auto bound = InclusiveBound(const_val);

    MakeOp<ScanAllByLabelProperties>(
        nullptr,
        NextSymbol(),
        label,
        std::vector{ms::PropertyPath{prop_c}, ms::PropertyPath{prop_a}, ms::PropertyPath{prop_b}},
        std::vector{ExpressionRange::Range(bound, bound),
                    ExpressionRange::Range(b_bound, b_bound),
                    ExpressionRange::Range(bound, bound)});

    EXPECT_COST(CostParam::kIndexSeekProbe + ScanCost(1, 3));
  }
}

TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesComposite_EstimateCostWhenOpCannotUseExactValues) {
  AddVertices(100, 30, 20);

  for (auto *const_val : {Literal(12), Parameter(12)}) {
    auto bound = InclusiveBound(const_val);
    auto b_bound = std::make_optional(
        memgraph::utils::MakeBoundInclusive(static_cast<Expression *>(storage_.Create<UnaryPlusOperator>(const_val))));

    MakeOp<ScanAllByLabelProperties>(
        nullptr,
        NextSymbol(),
        label,
        std::vector{ms::PropertyPath{prop_c}, ms::PropertyPath{prop_a}, ms::PropertyPath{prop_b}},
        std::vector{ExpressionRange::Range(bound, bound),
                    ExpressionRange::Range(b_bound, b_bound),
                    ExpressionRange::Range(bound, bound)});

    // This computation is based on having 60 vertices in the index. Technically
    // incorrect, as we only have 20, but each time we set a property `a`, `b`,
    // or `c`, an new index entry is created. We over-estimate the cost by
    // a factor or 3. We could account for this in the costing?
    EXPECT_COST(CostParam::kIndexSeekProbe + ScanCost(15, 3));
  }
}

TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesCompositeNested) {
  AddVertices(100, 30, 20);
  for (auto *const_val : {Literal(12), Parameter(12)}) {
    auto bound = InclusiveBound(const_val);

    MakeOp<ScanAllByLabelProperties>(
        nullptr,
        NextSymbol(),
        label,
        std::vector{ms::PropertyPath{prop_d, prop_a}, ms::PropertyPath{prop_d, prop_b}},
        std::vector{ExpressionRange::Range(bound, bound), ExpressionRange::Range(bound, bound)});

    EXPECT_COST(CostParam::kIndexSeekProbe + ScanCost(1, 2));
  }
}

// The same over nested property paths.
TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesCompositeNested_CostsARowWhenNoEntryHoldsTheValue) {
  AddVertices(100, 30, 20);
  auto b_bound = InclusiveBound(Literal(1000));
  for (auto *const_val : {Literal(12), Parameter(12)}) {
    auto bound = InclusiveBound(const_val);

    MakeOp<ScanAllByLabelProperties>(
        nullptr,
        NextSymbol(),
        label,
        std::vector{ms::PropertyPath{prop_d, prop_a}, ms::PropertyPath{prop_d, prop_b}},
        std::vector{ExpressionRange::Range(bound, bound), ExpressionRange::Range(b_bound, b_bound)});

    EXPECT_COST(CostParam::kIndexSeekProbe + ScanCost(1, 2));
  }
}

TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesCompositeNested_EstimateCostWhenOpCannotUseExactValues) {
  AddVertices(100, 30, 20);

  for (auto *const_val : {Literal(12), Parameter(12)}) {
    auto bound = InclusiveBound(const_val);
    auto b_bound = std::make_optional(
        memgraph::utils::MakeBoundInclusive(static_cast<Expression *>(storage_.Create<UnaryPlusOperator>(const_val))));

    MakeOp<ScanAllByLabelProperties>(
        nullptr,
        NextSymbol(),
        label,
        std::vector{ms::PropertyPath{prop_d, prop_a}, ms::PropertyPath{prop_d, prop_b}},
        std::vector{ExpressionRange::Range(bound, bound), ExpressionRange::Range(b_bound, b_bound)});

    EXPECT_COST(CostParam::kIndexSeekProbe + ScanCost(5, 2));
  }
}

// A symbol table hands out a fresh symbol per binding and never merges by name, so spelling a later,
// unrelated symbol the same way must leave the earlier one's cost untouched.
// An average degree is an edge count divided by the population it was read from, so expanding from a
// whole population traverses every edge once and two scans of different populations agree on the
// total. A blanket per-row guess answers a multiple of the population instead, which does not.
TEST_F(QueryCostEstimator, ExpandingAWholePopulationIsEstimatedToTraverseEveryEdge) {
  AddVertices(100, 30, 20);
  constexpr int kEdges = 120;
  {
    auto from = dba->InsertVertex();
    auto to = dba->InsertVertex();
    for (int i = 0; i < kEdges; ++i) {
      ASSERT_TRUE(dba->InsertEdge(&from, &to, dba->NameToEdgeType("edge")).has_value());
    }
    dba->AdvanceCommand();
  }

  // The label holds 30 vertices and the index 20, so the two scans reach the same edges from
  // different populations.
  auto const after_expanding = [&](bool from_the_index) {
    auto const &scanned = symbol_table_.CreateSymbol("n", true);
    auto plan = std::shared_ptr<LogicalOperator>(std::make_shared<Once>());
    if (from_the_index) {
      plan = std::make_shared<ScanAllByLabelProperties>(
          plan, scanned, label, std::vector{ms::PropertyPath{prop_a}}, std::vector{ExpressionRange::IsNotNull()});
    } else {
      plan = std::make_shared<ScanAllByLabel>(plan, scanned, label);
    }
    plan = std::make_shared<Expand>(plan,
                                    scanned,
                                    NextSymbol(),
                                    NextSymbol(),
                                    EdgeAtom::Direction::OUT,
                                    std::vector<ms::EdgeTypeId>{},
                                    false,
                                    ms::View::OLD);
    last_op_ = plan;
    return Cardinality();
  };

  EXPECT_FLOAT_EQ(after_expanding(false), kEdges);
  EXPECT_FLOAT_EQ(after_expanding(true), kEdges);
}

TEST_F(QueryCostEstimator, SymbolStatisticsSurviveAReusedName) {
  AddVertices(100, 30, 20);
  {
    // Enough edges that the two scans imply different degrees. The label holds 30 vertices and the
    // index 20, so 120 edges mean 4 per vertex against 6, which the estimate's floor of one cannot
    // flatten into agreement.
    auto from = dba->InsertVertex();
    auto to = dba->InsertVertex();
    for (int i = 0; i < 120; ++i) {
      ASSERT_TRUE(dba->InsertEdge(&from, &to, dba->NameToEdgeType("edge")).has_value());
    }
    dba->AdvanceCommand();
  }

  // One plan, built twice. The only difference is what the second scan's symbol is called.
  auto const cost_of = [&](std::string const &second_scan_name) {
    auto const &scanned = symbol_table_.CreateSymbol("n", true);
    auto const &other = symbol_table_.CreateSymbol(second_scan_name, true);
    auto plan = std::shared_ptr<LogicalOperator>(std::make_shared<Once>());
    plan = std::make_shared<ScanAllByLabel>(plan, scanned, label);
    plan = std::make_shared<ScanAllByLabelProperties>(
        plan, other, label, std::vector{ms::PropertyPath{prop_a}}, std::vector{ExpressionRange::IsNotNull()});
    plan = std::make_shared<Expand>(plan,
                                    scanned,
                                    NextSymbol(),
                                    NextSymbol(),
                                    EdgeAtom::Direction::OUT,
                                    std::vector<ms::EdgeTypeId>{},
                                    false,
                                    ms::View::OLD);
    last_op_ = plan;
    return Cost();
  };

  EXPECT_FLOAT_EQ(cost_of("n"), cost_of("something_else"));
}

// WITH compiles to a Produce, and the symbol generator mints a fresh symbol for every named
// expression, so the value on its far side has a different frame position from the one the scan
// bound. What the scan found still describes it and has to reach it there. Otherwise an expand after
// a WITH is costed from a blanket guess, and two orderings of the same two expands come out equal.
TEST_F(QueryCostEstimator, WhatAScanLearnedSurvivesAWith) {
  AddVertices(100, 30, 20);
  {
    auto from = dba->InsertVertex();
    auto to = dba->InsertVertex();
    for (int i = 0; i < 120; ++i) {
      ASSERT_TRUE(dba->InsertEdge(&from, &to, dba->NameToEdgeType("edge")).has_value());
    }
    dba->AdvanceCommand();
  }

  auto const expand_after = [&](bool through_a_with) {
    auto const &scanned = symbol_table_.CreateSymbol("n", true);
    auto plan = std::shared_ptr<LogicalOperator>(std::make_shared<Once>());
    plan = std::make_shared<ScanAllByLabel>(plan, scanned, label);
    auto expanded_from = scanned;
    if (through_a_with) {
      // A fresh symbol for the named expression, as the symbol generator makes it, with the
      // identifier inside still referring to the scanned one.
      auto const &carried = symbol_table_.CreateSymbol("n", true);
      auto *ident = storage_.Create<Identifier>("n");
      ident->symbol_pos_ = static_cast<int32_t>(scanned.position());
      auto *projected = storage_.Create<NamedExpression>("n", ident);
      projected->symbol_pos_ = static_cast<int32_t>(carried.position());
      plan = std::make_shared<Produce>(plan, std::vector<NamedExpression *>{projected});
      expanded_from = carried;
    }
    plan = std::make_shared<Expand>(plan,
                                    expanded_from,
                                    NextSymbol(),
                                    NextSymbol(),
                                    EdgeAtom::Direction::OUT,
                                    std::vector<ms::EdgeTypeId>{},
                                    false,
                                    ms::View::OLD);
    last_op_ = plan;
    return Cost();
  };

  EXPECT_FLOAT_EQ(expand_after(false), expand_after(true));
}

// The same crossing, with the two sides sharing a frame position. Keeps the simpler shape covered.
TEST_F(QueryCostEstimator, WhatAScanLearnedSurvivesAProduce) {
  AddVertices(100, 30, 20);
  {
    auto from = dba->InsertVertex();
    auto to = dba->InsertVertex();
    for (int i = 0; i < 120; ++i) {
      ASSERT_TRUE(dba->InsertEdge(&from, &to, dba->NameToEdgeType("edge")).has_value());
    }
    dba->AdvanceCommand();
  }
  auto const &n = symbol_table_.CreateSymbol("n", true);

  auto const expand_after = [&](bool through_a_produce) {
    auto plan = std::shared_ptr<LogicalOperator>(std::make_shared<Once>());
    plan = std::make_shared<ScanAllByLabel>(plan, n, label);
    if (through_a_produce) {
      auto *ident = storage_.Create<Identifier>("n");
      ident->symbol_pos_ = static_cast<int32_t>(n.position());
      auto *carried = storage_.Create<NamedExpression>("n", ident);
      carried->symbol_pos_ = static_cast<int32_t>(n.position());
      plan = std::make_shared<Produce>(plan, std::vector<NamedExpression *>{carried});
    }
    plan = std::make_shared<Expand>(plan,
                                    n,
                                    NextSymbol(),
                                    NextSymbol(),
                                    EdgeAtom::Direction::OUT,
                                    std::vector<ms::EdgeTypeId>{},
                                    false,
                                    ms::View::OLD);
    last_op_ = plan;
    return Cost();
  };

  EXPECT_FLOAT_EQ(expand_after(false), expand_after(true));
}

// A parallel scan leaves what it found for the ScanChunk above it to pick up. Only a scan that found
// something may be picked up, so a chunk whose own scan found nothing has to come away with nothing.
// Two parallel sections in one plan is a shape the planner builds, and the second one reaching into
// what the first left would attach one scan's statistics to another scan's symbol.
TEST_F(QueryCostEstimator, AChunkTakesNothingFromAnEarlierParallelSection) {
  AddVertices(100, 30, 20);
  {
    auto from = dba->InsertVertex();
    auto to = dba->InsertVertex();
    for (int i = 0; i < 120; ++i) {
      ASSERT_TRUE(dba->InsertEdge(&from, &to, dba->NameToEdgeType("edge")).has_value());
    }
    dba->AdvanceCommand();
  }
  // Statistics exist only once they are gathered, and they are what the relay carries.
  dba->SetIndexStats(label, memgraph::storage::LabelIndexStats{.count = 30, .avg_degree = 7.0});

  // A plain parallel scan over every vertex, bound through its own chunk, then expanded from. The
  // only difference is whether a labelled parallel section ran before it.
  auto const expand_after_a_plain_scan = [&](bool a_labelled_section_first) {
    auto plan = std::shared_ptr<LogicalOperator>(std::make_shared<Once>());
    if (a_labelled_section_first) {
      auto const &earlier = symbol_table_.CreateSymbol("earlier", true);
      auto const &earlier_state = symbol_table_.CreateSymbol("earlier_state", true);
      plan = std::make_shared<ScanParallelByLabel>(plan, ms::View::OLD, 1, earlier_state, label);
      plan = std::make_shared<ScanChunk>(std::make_shared<ParallelMerge>(plan), earlier, ms::View::OLD, earlier_state);
    }
    auto const &scanned = symbol_table_.CreateSymbol("m", true);
    auto const &state = symbol_table_.CreateSymbol("state", true);
    plan = std::make_shared<ScanParallel>(plan, ms::View::OLD, 1, state);
    plan = std::make_shared<ScanChunk>(std::make_shared<ParallelMerge>(plan), scanned, ms::View::OLD, state);
    plan = std::make_shared<Expand>(plan,
                                    scanned,
                                    NextSymbol(),
                                    NextSymbol(),
                                    EdgeAtom::Direction::OUT,
                                    std::vector<ms::EdgeTypeId>{},
                                    false,
                                    ms::View::OLD);
    last_op_ = plan;
    return Cardinality();
  };

  auto const alone = expand_after_a_plain_scan(false);
  auto const after_a_labelled_section = expand_after_a_plain_scan(true);
  // The labelled section multiplies the cardinality by its own rows, and the fixture gives it 30.
  // Past that the two agree, because the plain scan learned nothing about its symbol either way.
  EXPECT_FLOAT_EQ(after_a_labelled_section, alone * 30);
}

// A parallel scan has no output symbol of its own; ScanChunk above it owns the symbol. What the scan
// found therefore has to reach the chunk, as the gathered statistics already do. Otherwise the same
// expand is costed from a real degree or from a blanket guess, decided by whether the plan happened
// to be parallelised.
TEST_F(QueryCostEstimator, WhatAParallelScanLearnedReachesItsChunk) {
  AddVertices(100, 30, 20);
  {
    auto from = dba->InsertVertex();
    auto to = dba->InsertVertex();
    for (int i = 0; i < 120; ++i) {
      ASSERT_TRUE(dba->InsertEdge(&from, &to, dba->NameToEdgeType("edge")).has_value());
    }
    dba->AdvanceCommand();
  }

  // One scan of one index, reached two ways. Nothing opens a parallel section, so both plans are
  // costed over one thread and only the binding operator differs.
  auto const expand_after = [&](bool parallel) {
    auto const &scanned = symbol_table_.CreateSymbol("n", true);
    auto const &state = symbol_table_.CreateSymbol("state", true);
    auto plan = std::shared_ptr<LogicalOperator>(std::make_shared<Once>());
    if (parallel) {
      plan = std::make_shared<ScanParallelByLabelProperties>(plan,
                                                             ms::View::OLD,
                                                             1,
                                                             state,
                                                             label,
                                                             std::vector{ms::PropertyPath{prop_a}},
                                                             std::vector{ExpressionRange::IsNotNull()});
      plan = std::make_shared<ScanChunk>(std::make_shared<ParallelMerge>(plan), scanned, ms::View::OLD, state);
    } else {
      plan = std::make_shared<ScanAllByLabelProperties>(
          plan, scanned, label, std::vector{ms::PropertyPath{prop_a}}, std::vector{ExpressionRange::IsNotNull()});
    }
    plan = std::make_shared<Expand>(plan,
                                    scanned,
                                    NextSymbol(),
                                    NextSymbol(),
                                    EdgeAtom::Direction::OUT,
                                    std::vector<ms::EdgeTypeId>{},
                                    false,
                                    ms::View::OLD);
    last_op_ = plan;
    return Cost();
  };

  EXPECT_FLOAT_EQ(expand_after(true), expand_after(false));
}

TEST_F(QueryCostEstimator, Expand) {
  MakeOp<Expand>(last_op_,
                 NextSymbol(),
                 NextSymbol(),
                 NextSymbol(),
                 EdgeAtom::Direction::IN,
                 std::vector<ms::EdgeTypeId>{},
                 false,
                 ms::View::OLD);
  EXPECT_COST(CardParam::kExpand * CostParam::kExpand);
}

TEST_F(QueryCostEstimator, ExpandVariable) {
  MakeOp<ExpandVariable>(last_op_,
                         NextSymbol(),
                         NextSymbol(),
                         NextSymbol(),
                         EdgeAtom::Type::DEPTH_FIRST,
                         EdgeAtom::Direction::IN,
                         std::vector<ms::EdgeTypeId>{},
                         false,
                         nullptr,
                         nullptr,
                         false,
                         ExpansionLambda{NextSymbol(), NextSymbol(), nullptr},
                         std::nullopt,
                         std::nullopt,
                         nullptr);
  EXPECT_COST(CardParam::kExpandVariable * CostParam::kExpandVariable);
}

TEST_F(QueryCostEstimator, ForeachListLiteral) {
  constexpr size_t list_expr_sz = 10;
  std::shared_ptr<LogicalOperator> create = std::make_shared<CreateNode>(std::make_shared<Once>(), NodeCreationInfo{});
  MakeOp<memgraph::query::plan::Foreach>(
      last_op_, create, storage_.Create<ListLiteral>(std::vector<Expression *>(list_expr_sz, nullptr)), NextSymbol());
  EXPECT_COST(CostParam::kForeach * list_expr_sz);
}

TEST_F(QueryCostEstimator, Foreach) {
  std::shared_ptr<LogicalOperator> create = std::make_shared<CreateNode>(std::make_shared<Once>(), NodeCreationInfo{});
  MakeOp<memgraph::query::plan::Foreach>(last_op_, create, storage_.Create<Identifier>(), NextSymbol());
  EXPECT_COST(CostParam::kForeach * MiscParam::kForeachNoLiteral);
}

TEST_F(QueryCostEstimator, SubqueryCartesian) {
  auto no_vertices = 4;
  AddVertices(no_vertices, 0, 0);
  std::shared_ptr<LogicalOperator> input = std::make_shared<ScanAll>(std::make_shared<Once>(), NextSymbol());
  std::shared_ptr<LogicalOperator> subquery = std::make_shared<ScanAll>(std::make_shared<Once>(), NextSymbol());
  MakeOp<memgraph::query::plan::Apply>(input, subquery, memgraph::query::plan::OnEmptyBranch::kDropRow);
  EXPECT_COST(CostParam::kSubquery * no_vertices * no_vertices + no_vertices);
}

TEST_F(QueryCostEstimator, UnitSubquery) {
  auto no_vertices = 4;
  AddVertices(no_vertices, 0, 0);
  std::shared_ptr<LogicalOperator> input = std::make_shared<Once>();
  std::shared_ptr<LogicalOperator> subquery = std::make_shared<ScanAll>(std::make_shared<Once>(), NextSymbol());
  MakeOp<memgraph::query::plan::Apply>(input, subquery, memgraph::query::plan::OnEmptyBranch::kDropRow);
  EXPECT_COST(CostParam::kSubquery * no_vertices);
}

TEST_F(QueryCostEstimator, Union) {
  auto no_vertices = 4;
  AddVertices(no_vertices, 0, 0);

  std::vector<Symbol> union_symbols{NextSymbol()};
  std::shared_ptr<LogicalOperator> left_op = std::make_shared<ScanAll>(std::make_shared<Once>(), NextSymbol());
  std::shared_ptr<LogicalOperator> right_op = std::make_shared<ScanAll>(std::make_shared<Once>(), NextSymbol());
  MakeOp<memgraph::query::plan::Union>(
      left_op, right_op, union_symbols, left_op->OutputSymbols(symbol_table_), right_op->OutputSymbols(symbol_table_));
  EXPECT_COST(CostParam::kUnion * (no_vertices + no_vertices));
}

TEST_F(QueryCostEstimator, DistinctPaysPerInputRow) {
  auto const no_vertices = 4;
  AddVertices(no_vertices, 0, 0);
  auto input = std::make_shared<ScanAll>(std::make_shared<Once>(), NextSymbol());
  MakeOp<Distinct>(input, std::vector<Symbol>{NextSymbol()});
  EXPECT_COST(no_vertices * CostParam::kScanAll + no_vertices * CostParam::kDistinct);
}

TEST_F(QueryCostEstimator, DistinctKeepsCardinality) {
  auto const no_vertices = 4;
  AddVertices(no_vertices, 0, 0);
  auto input = std::make_shared<ScanAll>(std::make_shared<Once>(), NextSymbol());
  MakeOp<Distinct>(input, std::vector<Symbol>{NextSymbol()});
  EXPECT_FLOAT_EQ(Cardinality(), no_vertices);
}

TEST_F(QueryCostEstimator, Conditional) {
  // MATCH (n) CALL (n) { WHEN true THEN MATCH (b), (c) RETURN b WHEN true THEN MATCH (a) RETURN a }, then a Filter:
  // taking a branch costs the predicates up to it plus its body; the costliest case and the widest body multiply the
  // input's, as in an Apply. The widest body comes first, so neither the last body nor a sum stands in for it.
  auto no_vertices = 4;
  AddVertices(no_vertices, 0, 0);
  std::shared_ptr<LogicalOperator> input = std::make_shared<ScanAll>(std::make_shared<Once>(), NextSymbol());
  std::shared_ptr<LogicalOperator> wide =
      std::make_shared<ScanAll>(std::make_shared<ScanAll>(std::make_shared<Once>(), NextSymbol()), NextSymbol());
  std::shared_ptr<LogicalOperator> narrow = std::make_shared<ScanAll>(std::make_shared<Once>(), NextSymbol());
  auto conditional =
      std::make_shared<Conditional>(input,
                                    std::vector<Conditional::Branch>{{.predicate = Literal(true), .plan = wide},
                                                                     {.predicate = Literal(true), .plan = narrow}},
                                    std::vector<Symbol>{NextSymbol()});
  MakeOp<Filter>(conditional, std::vector<std::shared_ptr<LogicalOperator>>{}, Literal(true));
  // The wide body's first scan costs 4 rows, its second 4 * 4; the narrow branch also pays the first predicate.
  auto const wide_cost = CostParam::kFilter + (no_vertices + no_vertices * no_vertices) * CostParam::kScanAll;
  auto const narrow_cost = 2 * CostParam::kFilter + no_vertices * CostParam::kScanAll;
  auto const wide_cardinality = no_vertices * no_vertices;
  EXPECT_COST(no_vertices * CostParam::kScanAll +
              no_vertices * (wide_cost + CostParam::kConditionalTieBreak * (wide_cost + narrow_cost)) +
              no_vertices * wide_cardinality * CostParam::kFilter);
}

TEST_F(QueryCostEstimator, ConditionalLateBranchPaysForEarlierPredicates) {
  // MATCH (n) CALL (n) { WHEN true THEN MATCH (a) RETURN a WHEN EXISTS { MATCH (b), (c) } THEN RETURN 1 AS a }:
  // the first branch has the costlier body, the second the costlier predicate, so neither summing every predicate and
  // body nor leaving out the predicates before a branch gives the costliest case.
  auto no_vertices = 4;
  AddVertices(no_vertices, 0, 0);
  std::shared_ptr<LogicalOperator> input = std::make_shared<ScanAll>(std::make_shared<Once>(), NextSymbol());
  std::shared_ptr<LogicalOperator> scan_body = std::make_shared<ScanAll>(std::make_shared<Once>(), NextSymbol());
  std::shared_ptr<LogicalOperator> fold =
      std::make_shared<ScanAll>(std::make_shared<ScanAll>(std::make_shared<Once>(), NextSymbol()), NextSymbol());
  MakeOp<Conditional>(input,
                      std::vector<Conditional::Branch>{
                          {.predicate = Literal(true), .plan = scan_body},
                          {.predicate = Literal(true), .pattern_filters = {fold}, .plan = std::make_shared<Once>()}},
                      std::vector<Symbol>{NextSymbol()});
  auto const fold_cost = (no_vertices + no_vertices * no_vertices) * CostParam::kScanAll;
  auto const scan_branch_cost = CostParam::kFilter + no_vertices * CostParam::kScanAll;
  auto const fold_branch_cost = CostParam::kFilter + fold_cost;
  EXPECT_COST(no_vertices * CostParam::kScanAll +
              no_vertices *
                  (fold_branch_cost + CostParam::kConditionalTieBreak * (scan_branch_cost + fold_branch_cost)));
}

TEST_F(QueryCostEstimator, ConditionalCheaperOtherBranchBreaksATie) {
  // WHEN true THEN MATCH (a), (b) RETURN a ELSE <body>: two plans with the same costliest branch differ only in the
  // other one, as plan variants do, and the cheaper must win.
  AddVertices(4, 0, 0);
  auto const cost_with_else = [&](std::shared_ptr<LogicalOperator> else_body) {
    std::shared_ptr<LogicalOperator> costliest =
        std::make_shared<ScanAll>(std::make_shared<ScanAll>(std::make_shared<Once>(), NextSymbol()), NextSymbol());
    MakeOp<Conditional>(std::make_shared<Once>(),
                        std::vector<Conditional::Branch>{{.predicate = Literal(true), .plan = costliest},
                                                         {.plan = std::move(else_body)}},
                        std::vector<Symbol>{NextSymbol()});
    return Cost();
  };
  EXPECT_LT(cost_with_else(std::make_shared<Once>()),
            cost_with_else(std::make_shared<ScanAll>(std::make_shared<Once>(), NextSymbol())));
}

// Helper for testing an operations cost and cardinality.
// Only for operations that first increment cost, then modify cardinality.
// Intentially a macro (instead of function) for better test feedback.
#define TEST_OP(OP, OP_COST_PARAM, OP_CARD_PARAM) \
  OP;                                             \
  EXPECT_COST(OP_COST_PARAM);                     \
  OP;                                             \
  EXPECT_COST(OP_COST_PARAM + OP_CARD_PARAM * OP_COST_PARAM);

TEST_F(QueryCostEstimator, Filter) {
  TEST_OP(MakeOp<Filter>(last_op_, std::vector<std::shared_ptr<LogicalOperator>>{}, Literal(true)),
          CostParam::kFilter,
          CardParam::kFilter);
}

TEST_F(QueryCostEstimator, EdgeUniquenessFilter) {
  TEST_OP(MakeOp<EdgeUniquenessFilter>(last_op_, NextSymbol(), std::vector<Symbol>()),
          CostParam::kEdgeUniquenessFilter,
          CardParam::kEdgeUniquenessFilter);
}

TEST_F(QueryCostEstimator, UnwindLiteral) {
  TEST_OP(MakeOp<memgraph::query::plan::Unwind>(
              last_op_, storage_.Create<ListLiteral>(std::vector<Expression *>(7, nullptr)), NextSymbol()),
          CostParam::kUnwind,
          7);
}

TEST_F(QueryCostEstimator, UnwindNoLiteral) {
  TEST_OP(MakeOp<memgraph::query::plan::Unwind>(last_op_, nullptr, NextSymbol()),
          CostParam::kUnwind,
          MiscParam::kUnwindNoLiteral);
}

namespace {
// Helper to build the toSet(coalesce(list, [])) AST pattern produced by IN-to-Unwind lowering.
Expression *MakeInUnwindOf(AstStorage &storage, Expression *list) {
  auto *empty_list = storage.Create<ListLiteral>(std::vector<Expression *>{});
  auto *coalesced = storage.Create<Coalesce>(std::vector<Expression *>{list, empty_list});
  auto *toset = storage.Create<Function>();
  toset->function_name_ = "TOSET";
  toset->arguments_ = {coalesced};
  return toset;
}

Expression *MakeInUnwindExpression(AstStorage &storage, std::vector<Expression *> elements) {
  return MakeInUnwindOf(storage, storage.Create<ListLiteral>(std::move(elements)));
}
}  // namespace

// -- A list's length read at plan time: a $param list counts as the upper end of its size's bit_width bucket --

TEST_F(QueryCostEstimator, UnwindOfParamListPricesItsBucket) {
  // Five elements: bit_width 3, so 2^3 - 1 = 7 rows.
  MakeOp<memgraph::query::plan::Unwind>(last_op_, MakeInUnwindOf(storage_, ParamList(5)), NextSymbol());
  EXPECT_FLOAT_EQ(Cardinality(), 7);
}

TEST_F(QueryCostEstimator, UserUnwindOfParamListPricesItsBucket) {
  MakeOp<memgraph::query::plan::Unwind>(last_op_, ParamList(5), NextSymbol());
  EXPECT_FLOAT_EQ(Cardinality(), 7);
}

TEST_F(QueryCostEstimator, ServerParamNumericListPricesItsBucket) {
  auto elements = std::vector<ms::ExternalPropertyValue>{};
  for (auto i = 1; i <= 5; ++i) elements.emplace_back(i);
  auto *list = Parameter(ms::ExternalPropertyValue{ms::IntListTag{}, elements});
  MakeOp<memgraph::query::plan::Unwind>(last_op_, MakeInUnwindOf(storage_, list), NextSymbol());
  EXPECT_FLOAT_EQ(Cardinality(), 7);
}

// A null or empty list yields no row, but a zero would wipe out every cost after it, so it counts as one row.
TEST_F(QueryCostEstimator, NullParamListPricesOneRow) {
  MakeOp<memgraph::query::plan::Unwind>(
      last_op_, MakeInUnwindOf(storage_, Parameter(ms::ExternalPropertyValue())), NextSymbol());
  EXPECT_FLOAT_EQ(Cardinality(), 1);
}

TEST_F(QueryCostEstimator, EmptyParamListPricesOneRow) {
  MakeOp<memgraph::query::plan::Unwind>(last_op_, MakeInUnwindOf(storage_, ParamList(0)), NextSymbol());
  EXPECT_FLOAT_EQ(Cardinality(), 1);
}

TEST_F(QueryCostEstimator, UnwindOfVariableListKeepsTen) {
  MakeOp<memgraph::query::plan::Unwind>(
      last_op_, MakeInUnwindOf(storage_, storage_.Create<Identifier>("l")), NextSymbol());
  EXPECT_FLOAT_EQ(Cardinality(), MiscParam::kUnwindNoLiteral);
  last_op_ = std::make_shared<Once>();
  MakeOp<memgraph::query::plan::Unwind>(last_op_, storage_.Create<Identifier>("l"), NextSymbol());
  EXPECT_FLOAT_EQ(Cardinality(), MiscParam::kUnwindNoLiteral);
}

TEST_F(QueryCostEstimator, LiteralListWithAnUnresolvedElementKeepsItsLength) {
  auto *x = storage_.Create<Identifier>("x");
  MakeOp<memgraph::query::plan::Unwind>(
      last_op_,
      storage_.Create<ListLiteral>(std::vector<Expression *>{x, storage_.Create<Identifier>("y")}),
      NextSymbol());
  EXPECT_FLOAT_EQ(Cardinality(), 2);
  last_op_ = std::make_shared<Once>();
  MakeOp<memgraph::query::plan::Unwind>(last_op_, MakeInUnwindExpression(storage_, {x, Literal(1)}), NextSymbol());
  EXPECT_FLOAT_EQ(Cardinality(), 2);
}

TEST_F(QueryCostEstimator, UnwindInLowering) {
  auto *expr = MakeInUnwindExpression(storage_, {Literal(1), Literal(2), Literal(3)});
  TEST_OP(MakeOp<memgraph::query::plan::Unwind>(last_op_, expr, NextSymbol()), CostParam::kUnwind, 3);
}

// -- IN-list cardinality estimation tests --

TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesInList) {
  AddVertices(100, 30, 20);
  // IN [12]: 1 element, matches 1 vertex. Unwind factor = 1, scan sum = 1.
  // Current estimate: 1 * 1 = 1 (no double-count for single element).
  auto *list = storage_.Create<ListLiteral>(std::vector<Expression *>{Literal(12)});
  auto *unwind_expr = MakeInUnwindExpression(storage_, {Literal(12)});
  MakeOp<memgraph::query::plan::Unwind>(last_op_, unwind_expr, NextSymbol());
  auto *unwind_sym = storage_.Create<Identifier>("anon_sym");
  MakeOp<ScanAllByLabelProperties>(last_op_,
                                   NextSymbol(),
                                   label,
                                   std::vector{ms::PropertyPath{prop_a}},
                                   std::vector{ExpressionRange::In(unwind_sym, list)});
  EXPECT_COST(CostParam::kUnwind + 1 * (CostParam::kIndexSeekProbe + CostParam::kScanAllByLabelProperties));
}

TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesInListMultipleElements) {
  AddVertices(100, 30, 20);
  // IN [5, 10]: 2 elements, each matches 1 vertex. Unwind factor = 2, scan per-row = 1.
  auto *list = storage_.Create<ListLiteral>(std::vector<Expression *>{Literal(5), Literal(10)});
  auto *unwind_expr = MakeInUnwindExpression(storage_, {Literal(5), Literal(10)});
  MakeOp<memgraph::query::plan::Unwind>(last_op_, unwind_expr, NextSymbol());
  auto *unwind_sym = storage_.Create<Identifier>("anon_sym");
  MakeOp<ScanAllByLabelProperties>(last_op_,
                                   NextSymbol(),
                                   label,
                                   std::vector{ms::PropertyPath{prop_a}},
                                   std::vector{ExpressionRange::In(unwind_sym, list)});
  // Scan returns per-row factor: S / n = 2 / 2 = 1. Cardinality = 2 * 1 = 2.
  EXPECT_COST(CostParam::kUnwind + 2 * (CostParam::kIndexSeekProbe + CostParam::kScanAllByLabelProperties));
}

// An element no one can read until the query runs leaves the scan with no estimate, so it falls back to a
// blanket guess. The guess stands for the whole scan, and the Unwind above multiplies whatever it is given by
// the list length, so it is spread across the input rows exactly as a real estimate would be.
TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesInListNoElementResolvesAtPlanTime) {
  AddVertices(100, 30, 20);
  std::vector<Expression *> const elements{storage_.Create<Identifier>("x"), storage_.Create<Identifier>("y")};
  auto *list = storage_.Create<ListLiteral>(elements);
  auto *unwind_expr = MakeInUnwindExpression(storage_, elements);
  MakeOp<memgraph::query::plan::Unwind>(last_op_, unwind_expr, NextSymbol());
  auto *unwind_sym = storage_.Create<Identifier>("anon_sym");
  MakeOp<ScanAllByLabelProperties>(last_op_,
                                   NextSymbol(),
                                   label,
                                   std::vector{ms::PropertyPath{prop_a}},
                                   std::vector{ExpressionRange::In(unwind_sym, list)});
  // Each unknown element is priced by the index's average group, one row of 20 unique keys: two rows over the
  // list, spread over the two input rows the Unwind feeds in.
  auto const per_input_row = 1.0;
  EXPECT_COST(CostParam::kUnwind +
              2 * (CostParam::kIndexSeekProbe + per_input_row * CostParam::kScanAllByLabelProperties));
}

TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesInListNonexistentValue) {
  AddVertices(100, 30, 20);
  // IN [999]: one element, held by no entry, so the scan is costed at the one row an empty range reports.
  auto *list = storage_.Create<ListLiteral>(std::vector<Expression *>{Literal(999)});
  auto *unwind_expr = MakeInUnwindExpression(storage_, {Literal(999)});
  MakeOp<memgraph::query::plan::Unwind>(last_op_, unwind_expr, NextSymbol());
  auto *unwind_sym = storage_.Create<Identifier>("anon_sym");
  MakeOp<ScanAllByLabelProperties>(last_op_,
                                   NextSymbol(),
                                   label,
                                   std::vector{ms::PropertyPath{prop_a}},
                                   std::vector{ExpressionRange::In(unwind_sym, list)});
  EXPECT_COST(CostParam::kUnwind + CostParam::kIndexSeekProbe + ScanCost(1, 1));
}

TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesMultipleInLists) {
  AddVertices(100, 30, 20);
  // Composite index on (prop_c, prop_a, prop_b). All three properties are set to the same
  // value i for each vertex, so only diagonal entries (i,i,i) exist.
  // prop_c = 5 (resolved), prop_a IN [5, 10] (unresolved), prop_b IN [5, 10] (unresolved).
  // True matches: only (5,5,5). Independence estimate: S_a * S_b / T = 1 * 1 / 1 = 1.
  // Unwind factors: 2 * 2 = 4. Scan per-row = 1 / 4 = 0.25. Final cardinality = 1.
  auto *list_a = storage_.Create<ListLiteral>(std::vector<Expression *>{Literal(5), Literal(10)});
  auto *list_b = storage_.Create<ListLiteral>(std::vector<Expression *>{Literal(5), Literal(10)});
  // Chain two Unwinds (the real plan has two Unwinds for two IN clauses)
  auto *unwind_expr_a = MakeInUnwindExpression(storage_, {Literal(5), Literal(10)});
  MakeOp<memgraph::query::plan::Unwind>(last_op_, unwind_expr_a, NextSymbol());
  auto *unwind_expr_b = MakeInUnwindExpression(storage_, {Literal(5), Literal(10)});
  MakeOp<memgraph::query::plan::Unwind>(last_op_, unwind_expr_b, NextSymbol());
  auto *sym_a = storage_.Create<Identifier>("anon_a");
  auto *sym_b = storage_.Create<Identifier>("anon_b");
  MakeOp<ScanAllByLabelProperties>(
      last_op_,
      NextSymbol(),
      label,
      std::vector{ms::PropertyPath{prop_c}, ms::PropertyPath{prop_a}, ms::PropertyPath{prop_b}},
      std::vector{
          ExpressionRange::Equal(Literal(5)), ExpressionRange::In(sym_a, list_a), ExpressionRange::In(sym_b, list_b)});
  // Unwind 1: cost += 1 * kUnwind, cardinality = 2
  // Unwind 2: cost += 2 * kUnwind, cardinality = 4
  // Scan: independence result = 1, unwind_factor = 4, per-row = 0.25. cardinality = 4 * 0.25 = 1.
  EXPECT_COST(3 * CostParam::kUnwind + 4 * CostParam::kIndexSeekProbe + ScanCost(1, 3));
}

// The same two lists, over a prefix no entry carries. Counting the lists against a range that holds
// nothing answers none, and an answer of none is read the same way here as anywhere: a range that can
// come to hold a row is costed at one. A single list and several of them agree on that.
TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesMultipleInListsOverAnEmptyPrefix) {
  AddVertices(100, 30, 20);
  // No vertex carries prop_c = 999, so the range the lists are counted against is empty.
  auto *list_a = storage_.Create<ListLiteral>(std::vector<Expression *>{Literal(5), Literal(10)});
  auto *list_b = storage_.Create<ListLiteral>(std::vector<Expression *>{Literal(5), Literal(10)});
  auto *unwind_expr_a = MakeInUnwindExpression(storage_, {Literal(5), Literal(10)});
  MakeOp<memgraph::query::plan::Unwind>(last_op_, unwind_expr_a, NextSymbol());
  auto *unwind_expr_b = MakeInUnwindExpression(storage_, {Literal(5), Literal(10)});
  MakeOp<memgraph::query::plan::Unwind>(last_op_, unwind_expr_b, NextSymbol());
  auto *sym_a = storage_.Create<Identifier>("anon_a");
  auto *sym_b = storage_.Create<Identifier>("anon_b");
  MakeOp<ScanAllByLabelProperties>(
      last_op_,
      NextSymbol(),
      label,
      std::vector{ms::PropertyPath{prop_c}, ms::PropertyPath{prop_a}, ms::PropertyPath{prop_b}},
      std::vector{ExpressionRange::Equal(Literal(999)),
                  ExpressionRange::In(sym_a, list_a),
                  ExpressionRange::In(sym_b, list_b)});
  EXPECT_COST(3 * CostParam::kUnwind + 4 * CostParam::kIndexSeekProbe + ScanCost(1, 3));
}

// -- Indexes too large for the exact walk: the count is scaled from a sample --

// A point stays exact; a wide range is scaled from a sample, so it is only approximately right.
TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesCostTracksLargeIndex) {
  memgraph::utils::detail::thread_local_mt19937().seed(7);
  AddVertices(2000, 2000, 2000);
  MakeOp<ScanAllByLabelProperties>(nullptr,
                                   NextSymbol(),
                                   label,
                                   std::vector{ms::PropertyPath{prop_a}},
                                   std::vector{ExpressionRange::Equal(Literal(7))});
  EXPECT_COST(CostParam::kIndexSeekProbe + 1 * CostParam::kScanAllByLabelProperties);
  MakeOp<ScanAllByLabelProperties>(
      nullptr,
      NextSymbol(),
      label,
      std::vector{ms::PropertyPath{prop_a}},
      std::vector{ExpressionRange::Range(std::nullopt,
                                         std::make_optional(memgraph::utils::MakeBoundExclusive(Literal(1000))))});
  EXPECT_GE(Cost(), 500 * CostParam::kScanAllByLabelProperties);
  EXPECT_LE(Cost(), 2000 * CostParam::kScanAllByLabelProperties);
}

// Each element of a list is counted on its own: `a` holds every value twice, so each element is two rows.
TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesInListLargeIndex) {
  for (int i = 0; i < 2000; ++i) {
    auto vertex = dba->InsertVertex();
    ASSERT_TRUE(vertex.AddLabel(label).has_value());
    ASSERT_TRUE(vertex.SetProperty(prop_a, ms::PropertyValue(i % 1000)).has_value());
  }
  dba->AdvanceCommand();
  auto const cost_of = [&](std::vector<Expression *> const &elements) {
    MakeOp<memgraph::query::plan::Unwind>(
        std::make_shared<Once>(), MakeInUnwindExpression(storage_, elements), NextSymbol());
    MakeOp<ScanAllByLabelProperties>(
        last_op_,
        NextSymbol(),
        label,
        std::vector{ms::PropertyPath{prop_a}},
        std::vector{ExpressionRange::In(storage_.Create<Identifier>("anon"), storage_.Create<ListLiteral>(elements))});
    return Cost();
  };
  EXPECT_FLOAT_EQ(cost_of({Literal(5), Literal(6)}),
                  CostParam::kUnwind + 2 * CostParam::kIndexSeekProbe + 4 * CostParam::kScanAllByLabelProperties);
  // A Null element matches nothing; the parameter is resolved at plan time.
  EXPECT_FLOAT_EQ(cost_of({Parameter(5), Literal(ms::ExternalPropertyValue())}),
                  CostParam::kUnwind + 2 * CostParam::kIndexSeekProbe + 2 * CostParam::kScanAllByLabelProperties);
}

// Two IN slots of a composite index: c = 0 AND a IN [1, 2] AND b IN [3, 4] holds 4 rows of 2000 (a = i % 40,
// b = i / 40); the later slot's marginal is spread over the whole index.
TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesTwoInSlotsLargeIndex) {
  memgraph::utils::detail::thread_local_mt19937().seed(7);
  for (int i = 0; i < 2000; ++i) {
    auto vertex = dba->InsertVertex();
    ASSERT_TRUE(vertex.AddLabel(label).has_value());
    ASSERT_TRUE(vertex.SetProperty(prop_c, ms::PropertyValue(0)).has_value());
    ASSERT_TRUE(vertex.SetProperty(prop_a, ms::PropertyValue(i % 40)).has_value());
    ASSERT_TRUE(vertex.SetProperty(prop_b, ms::PropertyValue(i / 40)).has_value());
  }
  dba->AdvanceCommand();
  MakeOp<memgraph::query::plan::Unwind>(
      last_op_, MakeInUnwindExpression(storage_, {Literal(1), Literal(2)}), NextSymbol());
  MakeOp<memgraph::query::plan::Unwind>(
      last_op_, MakeInUnwindExpression(storage_, {Literal(3), Literal(4)}), NextSymbol());
  MakeOp<ScanAllByLabelProperties>(
      last_op_,
      NextSymbol(),
      label,
      std::vector{ms::PropertyPath{prop_c}, ms::PropertyPath{prop_a}, ms::PropertyPath{prop_b}},
      std::vector{
          ExpressionRange::Equal(Literal(0)),
          ExpressionRange::In(storage_.Create<Identifier>("anon_a"),
                              storage_.Create<ListLiteral>(std::vector<Expression *>{Literal(1), Literal(2)})),
          ExpressionRange::In(storage_.Create<Identifier>("anon_b"),
                              storage_.Create<ListLiteral>(std::vector<Expression *>{Literal(3), Literal(4)}))});
  auto const scan_rows =
      (Cost() - 3 * CostParam::kUnwind - 4 * CostParam::kIndexSeekProbe) / CostParam::kScanAllByLabelProperties;
  EXPECT_GE(scan_rows, 2);
  EXPECT_LE(scan_rows, 8);
}

// A scan pays for every entry it steps over, and a selective later slot makes that far more than the rows it
// yields. The cost takes the entries; the cardinality passed on keeps taking the rows.
TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesCostsWhatTheScanWalks) {
  // Properties before the label, so each vertex leaves one entry rather than one per property set.
  for (int i = 0; i < 400; ++i) {
    auto vertex = dba->InsertVertex();
    ASSERT_TRUE(vertex.SetProperty(prop_c, ms::PropertyValue(0)).has_value());
    ASSERT_TRUE(vertex.SetProperty(prop_a, ms::PropertyValue(i % 40)).has_value());
    ASSERT_TRUE(vertex.SetProperty(prop_b, ms::PropertyValue(i / 40)).has_value());
    ASSERT_TRUE(vertex.AddLabel(label).has_value());
  }
  dba->AdvanceCommand();
  // The walk runs from (0, 0, 3) to (0, 39, 3), which is 391 of the 400 entries. Forty of them hold b = 3.
  MakeOp<ScanAllByLabelProperties>(
      nullptr,
      NextSymbol(),
      label,
      std::vector{ms::PropertyPath{prop_c}, ms::PropertyPath{prop_a}, ms::PropertyPath{prop_b}},
      std::vector{ExpressionRange::Equal(Literal(0)),
                  ExpressionRange::Range(std::make_optional(memgraph::utils::MakeBoundInclusive(Literal(0))),
                                         std::make_optional(memgraph::utils::MakeBoundInclusive(Literal(39)))),
                  ExpressionRange::Equal(Literal(3))});
  EXPECT_FLOAT_EQ(
      Cost(),
      CostParam::kIndexSeekProbe + 391 * CostParam::kScanAllByLabelPropertiesEntry +
          40 * (CostParam::kScanAllByLabelPropertiesRow + 3 * CostParam::kScanAllByLabelPropertiesRowPerSlot));
  EXPECT_FLOAT_EQ(Cardinality(), 40);
}

#undef TEST_OP

// -- Per-probe cost: a property seek positions its index once per input row, whatever it then yields --

class QueryCostEstimatorSeekProbe : public QueryCostEstimator {
 protected:
  static constexpr double kInputRows = 4;
  ms::PropertyId prop_v = db->NameToProperty("v");
  ms::PropertyId prop_e = db->NameToProperty("e");
  ms::EdgeTypeId edge_type = db->NameToEdgeType("E");

  void SetUp() override {
    auto const commit_index = [&](auto create) {
      auto unique_acc = db->UniqueAccess();
      ASSERT_TRUE(create(*unique_acc).has_value());
      ASSERT_TRUE(unique_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    };
    commit_index([&](auto &acc) { return acc.CreateGlobalVertexIndex(prop_v); });
    commit_index([&](auto &acc) { return acc.CreateIndex(edge_type, prop_e); });
    commit_index([&](auto &acc) { return acc.CreateGlobalEdgeIndex(prop_e); });
    QueryCostEstimator::SetUp();

    // Each index holds the value 1 once, so every seek below yields one row per input row.
    AddVertices(100, 30, 20);
    auto from = dba->InsertVertex();
    ASSERT_TRUE(from.SetProperty(prop_v, ms::PropertyValue(1)).has_value());
    auto to = dba->InsertVertex();
    auto edge = dba->InsertEdge(&from, &to, edge_type);
    ASSERT_TRUE(edge.has_value());
    ASSERT_TRUE(edge->SetProperty(prop_e, ms::PropertyValue(1)).has_value());
    dba->AdvanceCommand();
  }

  std::shared_ptr<LogicalOperator> UnwindOfFourRows() {
    auto *list =
        storage_.Create<ListLiteral>(std::vector<Expression *>{Literal(1), Literal(2), Literal(3), Literal(4)});
    return std::make_shared<memgraph::query::plan::Unwind>(std::make_shared<Once>(), list, NextSymbol());
  }

  std::shared_ptr<LogicalOperator> SeekOnA(std::shared_ptr<LogicalOperator> input) {
    return std::make_shared<ScanAllByLabelProperties>(input,
                                                      NextSymbol(),
                                                      label,
                                                      std::vector{ms::PropertyPath{prop_a}},
                                                      std::vector{ExpressionRange::Equal(Literal(12))});
  }

  /// What `SeekOnA` costs on one input row: its probe, then the one entry it reads and yields.
  static double SeekOnACost() { return CostParam::kIndexSeekProbe + ScanCost(1, 1); }

  double AllVertices() { return static_cast<double>(dba->VerticesCount()); }
};

TEST_F(QueryCostEstimatorSeekProbe, LabelPropertiesSeekPaysAProbePerInputRow) {
  auto const expected = CostParam::kUnwind + kInputRows * SeekOnACost();
  last_op_ = SeekOnA(UnwindOfFourRows());
  EXPECT_COST(expected);
  MakeOp<ScanParallelByLabelProperties>(UnwindOfFourRows(),
                                        ms::View::OLD,
                                        2,
                                        NextSymbol(),
                                        label,
                                        std::vector{ms::PropertyPath{prop_a}},
                                        std::vector{ExpressionRange::Equal(Literal(12))});
  EXPECT_COST(expected);
}

TEST_F(QueryCostEstimatorSeekProbe, VertexPropertySeekPaysAProbePerInputRow) {
  auto const expected =
      CostParam::kUnwind + kInputRows * (CostParam::kIndexSeekProbe + 1 * CostParam::kScanAllByVertexProperty);
  MakeOp<ScanAllByVertexProperty>(UnwindOfFourRows(), NextSymbol(), prop_v, ExpressionRange::Equal(Literal(1)));
  EXPECT_COST(expected);
  MakeOp<ScanParallelByVertexProperty>(
      UnwindOfFourRows(), ms::View::OLD, 2, NextSymbol(), prop_v, ExpressionRange::Equal(Literal(1)));
  EXPECT_COST(expected);
}

TEST_F(QueryCostEstimatorSeekProbe, EdgeTypePropertySeekPaysAProbePerInputRow) {
  auto const expected =
      CostParam::kUnwind + kInputRows * (CostParam::kIndexSeekProbe + 1 * CostParam::kScanAllByEdgeTypeProperty);
  MakeOp<ScanAllByEdgeTypeProperty>(UnwindOfFourRows(),
                                    NextSymbol(),
                                    NextSymbol(),
                                    NextSymbol(),
                                    EdgeAtom::Direction::OUT,
                                    edge_type,
                                    prop_e,
                                    ExpressionRange::Equal(Literal(1)));
  EXPECT_COST(expected);
  MakeOp<ScanParallelByEdgeTypeProperty>(
      UnwindOfFourRows(), ms::View::OLD, 2, NextSymbol(), edge_type, prop_e, ExpressionRange::Equal(Literal(1)));
  EXPECT_COST(expected);
}

TEST_F(QueryCostEstimatorSeekProbe, EdgePropertySeekPaysAProbePerInputRow) {
  auto const expected =
      CostParam::kUnwind + kInputRows * (CostParam::kIndexSeekProbe + 1 * CostParam::kScanAllByEdgeProperty);
  MakeOp<ScanAllByEdgeProperty>(UnwindOfFourRows(),
                                NextSymbol(),
                                NextSymbol(),
                                NextSymbol(),
                                EdgeAtom::Direction::OUT,
                                prop_e,
                                ExpressionRange::Equal(Literal(1)));
  EXPECT_COST(expected);
  MakeOp<ScanParallelByEdgeProperty>(
      UnwindOfFourRows(), ms::View::OLD, 2, NextSymbol(), prop_e, ExpressionRange::Equal(Literal(1)));
  EXPECT_COST(expected);
}

// A literal IN list on an edge index is counted element by element, as on a vertex index: 1 IN [1, 3] holds one
// entry and 3 none, so each of the two unwound rows yields (1 + 0) / 2.
TEST_F(QueryCostEstimatorSeekProbe, EdgeLiteralInCountsEachElement) {
  auto const in_list = [&] {
    auto *list = storage_.Create<ListLiteral>(std::vector<Expression *>{Literal(1), Literal(3)});
    auto unwind = std::make_shared<memgraph::query::plan::Unwind>(
        std::make_shared<Once>(), MakeInUnwindOf(storage_, list), NextSymbol());
    return std::pair{unwind, ExpressionRange::In(storage_.Create<Identifier>("anon_e"), list)};
  };
  auto const expected = 2 * (1.0 + 0.0) / 2;
  {
    auto [input, range] = in_list();
    MakeOp<ScanAllByEdgeTypeProperty>(
        input, NextSymbol(), NextSymbol(), NextSymbol(), EdgeAtom::Direction::OUT, edge_type, prop_e, range);
    EXPECT_FLOAT_EQ(Cardinality(), expected);
  }
  {
    auto [input, range] = in_list();
    MakeOp<ScanAllByEdgeProperty>(
        input, NextSymbol(), NextSymbol(), NextSymbol(), EdgeAtom::Direction::OUT, prop_e, range);
    EXPECT_FLOAT_EQ(Cardinality(), expected);
  }
}

TEST_F(QueryCostEstimatorSeekProbe, IndexedJoinPaysAProbePerOuterRow) {
  auto outer = std::make_shared<ScanAll>(std::make_shared<Once>(), NextSymbol());
  MakeOp<IndexedJoin>(outer, SeekOnA(std::make_shared<Once>()));
  EXPECT_COST(AllVertices() * CostParam::kScanAll + AllVertices() * SeekOnACost());
}

TEST_F(QueryCostEstimatorSeekProbe, ApplyBodySeekPaysAProbe) {
  auto outer = std::make_shared<ScanAll>(std::make_shared<Once>(), NextSymbol());
  MakeOp<memgraph::query::plan::Apply>(
      outer, SeekOnA(std::make_shared<Once>()), memgraph::query::plan::OnEmptyBranch::kDropRow);
  EXPECT_COST(AllVertices() * CostParam::kScanAll + AllVertices() * SeekOnACost());
}

TEST_F(QueryCostEstimatorSeekProbe, PatternFilterBranchSeekPaysAProbe) {
  auto outer = std::make_shared<ScanAll>(std::make_shared<Once>(), NextSymbol());
  MakeOp<Filter>(
      outer, std::vector<std::shared_ptr<LogicalOperator>>{SeekOnA(std::make_shared<Once>())}, Literal(true));
  // A pattern filter costs at least a plain filter per row.
  EXPECT_COST(AllVertices() * CostParam::kScanAll + AllVertices() * std::max(SeekOnACost(), CostParam::kFilter));
}

TEST_F(QueryCostEstimatorSeekProbe, ConditionalBranchSeekPaysAProbe) {
  auto outer = std::make_shared<ScanAll>(std::make_shared<Once>(), NextSymbol());
  MakeOp<Conditional>(
      outer,
      std::vector<Conditional::Branch>{{.predicate = Literal(true), .plan = SeekOnA(std::make_shared<Once>())}},
      std::vector<Symbol>{NextSymbol()});
  auto const branch_cost = CostParam::kFilter + SeekOnACost();
  EXPECT_COST(AllVertices() * CostParam::kScanAll +
              AllVertices() * (branch_cost + CostParam::kConditionalTieBreak * branch_cost));
}

// -- An equality whose value is unknown at plan time is priced by the index's average group --

/// No vertex of its own, so each index stays at most kSkipListGroupSampleNodes entries, where the group is exact.
class QueryCostEstimatorUnknownValue : public QueryCostEstimator {
 protected:
  /// Labelled vertices with c = i % groups, a = i, b = i: the composite (c, a, b) holds c groups of n / groups.
  void AddGroupedVertices(int n, int groups) {
    for (int i = 0; i < n; ++i) {
      // Properties before the label, so the vertex enters each index once rather than once per property set.
      auto vertex = dba->InsertVertex();
      ASSERT_TRUE(vertex.SetProperty(prop_c, ms::PropertyValue(i % groups)).has_value());
      ASSERT_TRUE(vertex.SetProperty(prop_a, ms::PropertyValue(1000 + i)).has_value());
      ASSERT_TRUE(vertex.SetProperty(prop_b, ms::PropertyValue(1000 + i)).has_value());
      ASSERT_TRUE(vertex.AddLabel(label).has_value());
    }
    dba->AdvanceCommand();
  }

  Expression *Unknown() { return storage_.Create<Identifier>("x"); }

  std::shared_ptr<LogicalOperator> CompositeSeek(std::vector<ExpressionRange> ranges) {
    return std::make_shared<ScanAllByLabelProperties>(
        std::make_shared<Once>(),
        NextSymbol(),
        label,
        std::vector{ms::PropertyPath{prop_c}, ms::PropertyPath{prop_a}, ms::PropertyPath{prop_b}},
        std::move(ranges));
  }
};

// Each index below holds every key once, so an unknown value matches one row.
TEST_F(QueryCostEstimatorSeekProbe, UnknownEqualityPricesTheAverageGroup) {
  auto *unknown = storage_.Create<Identifier>("x");
  auto *unknown_column =
      storage_.Create<PropertyLookup>(storage_.Create<Identifier>("row"), storage_.GetPropertyIx("id"));
  for (auto *value : std::vector<Expression *>{unknown, unknown_column}) {
    MakeOp<ScanAllByLabelProperties>(std::make_shared<Once>(),
                                     NextSymbol(),
                                     label,
                                     std::vector{ms::PropertyPath{prop_a}},
                                     std::vector{ExpressionRange::Equal(value)});
    EXPECT_FLOAT_EQ(Cardinality(), 1) << "label-property";
    MakeOp<ScanParallelByLabelProperties>(std::make_shared<Once>(),
                                          ms::View::OLD,
                                          2,
                                          NextSymbol(),
                                          label,
                                          std::vector{ms::PropertyPath{prop_a}},
                                          std::vector{ExpressionRange::Equal(value)});
    EXPECT_FLOAT_EQ(Cardinality(), 1) << "parallel label-property";
    MakeOp<ScanAllByVertexProperty>(std::make_shared<Once>(), NextSymbol(), prop_v, ExpressionRange::Equal(value));
    EXPECT_FLOAT_EQ(Cardinality(), 1) << "vertex-property";
    MakeOp<ScanParallelByVertexProperty>(
        std::make_shared<Once>(), ms::View::OLD, 2, NextSymbol(), prop_v, ExpressionRange::Equal(value));
    EXPECT_FLOAT_EQ(Cardinality(), 1) << "parallel vertex-property";
    MakeOp<ScanAllByEdgeTypeProperty>(std::make_shared<Once>(),
                                      NextSymbol(),
                                      NextSymbol(),
                                      NextSymbol(),
                                      EdgeAtom::Direction::OUT,
                                      edge_type,
                                      prop_e,
                                      ExpressionRange::Equal(value));
    EXPECT_FLOAT_EQ(Cardinality(), 1) << "edge-type-property";
    MakeOp<ScanParallelByEdgeTypeProperty>(
        std::make_shared<Once>(), ms::View::OLD, 2, NextSymbol(), edge_type, prop_e, ExpressionRange::Equal(value));
    EXPECT_FLOAT_EQ(Cardinality(), 1) << "parallel edge-type-property";
    MakeOp<ScanAllByEdgeProperty>(std::make_shared<Once>(),
                                  NextSymbol(),
                                  NextSymbol(),
                                  NextSymbol(),
                                  EdgeAtom::Direction::OUT,
                                  prop_e,
                                  ExpressionRange::Equal(value));
    EXPECT_FLOAT_EQ(Cardinality(), 1) << "edge-property";
    MakeOp<ScanParallelByEdgeProperty>(
        std::make_shared<Once>(), ms::View::OLD, 2, NextSymbol(), prop_e, ExpressionRange::Equal(value));
    EXPECT_FLOAT_EQ(Cardinality(), 1) << "parallel edge-property";
  }
}

TEST_F(QueryCostEstimatorUnknownValue, UnknownCompositePrefixUsesThePrefixGroup) {
  AddGroupedVertices(60, 6);
  // R_open = 60 entries narrowed by G(1) / G(0) = 10 / 60: one c group.
  last_op_ =
      CompositeSeek({ExpressionRange::Equal(Unknown()), ExpressionRange::IsNotNull(), ExpressionRange::IsNotNull()});
  EXPECT_FLOAT_EQ(Cardinality(), 10);
}

TEST_F(QueryCostEstimatorUnknownValue, KnownSlotBetweenUnknownSlotsCountsOnce) {
  // 64 tuples, counted exactly: G(0..3) = 64, 16, 8, 4. c and b unknown, a = 101 known.
  for (int i = 0; i < 64; ++i) {
    auto vertex = dba->InsertVertex();
    ASSERT_TRUE(vertex.SetProperty(prop_c, ms::PropertyValue(100 + i / 16)).has_value());
    ASSERT_TRUE(vertex.SetProperty(prop_a, ms::PropertyValue(100 + (i / 8) % 2)).has_value());
    ASSERT_TRUE(vertex.SetProperty(prop_b, ms::PropertyValue(100 + (i / 4) % 2)).has_value());
    ASSERT_TRUE(vertex.AddLabel(label).has_value());
  }
  dba->AdvanceCommand();
  // a = 101 opens 32; each unknown slot narrows by its own ratio: 32 * (16 / 64) * (4 / 8) = 4.
  last_op_ = CompositeSeek({ExpressionRange::Equal(Unknown()),
                            ExpressionRange::Equal(Literal(101)),
                            ExpressionRange::Equal(storage_.Create<Identifier>("y"))});
  EXPECT_FLOAT_EQ(Cardinality(), 4);
  // The planner's cache memoises each prefix's group apart.
  VertexCountCache cache{&*dba};
  CostEstimator<VertexCountCache> cached(&cache, symbol_table_, parameters_, memgraph::query::plan::IndexHints());
  last_op_->Accept(cached);
  EXPECT_FLOAT_EQ(cached.cardinality(), 4);
}

TEST_F(QueryCostEstimatorUnknownValue, ParamListElementsUseTheAverageGroup) {
  // IN $l over the unique a index: 5 elements count as 7, each one row.
  AddVertices(20, 20, 20);
  MakeOp<memgraph::query::plan::Unwind>(last_op_, MakeInUnwindOf(storage_, ParamList(5)), NextSymbol());
  MakeOp<ScanAllByLabelProperties>(last_op_,
                                   NextSymbol(),
                                   label,
                                   std::vector{ms::PropertyPath{prop_a}},
                                   std::vector{ExpressionRange::In(storage_.Create<Identifier>("anon"), ParamList(5))});
  EXPECT_FLOAT_EQ(Cardinality(), 7);
}

TEST_F(QueryCostEstimatorUnknownValue, ParamListIsCappedAtTheIndex) {
  // IN $l over the unique a index: 40 elements count as 63, more than the 20 entries the index holds.
  AddVertices(20, 20, 20);
  MakeOp<memgraph::query::plan::Unwind>(last_op_, MakeInUnwindOf(storage_, ParamList(40)), NextSymbol());
  MakeOp<ScanAllByLabelProperties>(
      last_op_,
      NextSymbol(),
      label,
      std::vector{ms::PropertyPath{prop_a}},
      std::vector{ExpressionRange::In(storage_.Create<Identifier>("anon"), ParamList(40))});
  EXPECT_FLOAT_EQ(Cardinality(), 20);
}

TEST_F(QueryCostEstimatorUnknownValue, AnalyzeStatsGroupWinsWhenPresent) {
  // ANALYZE saw groups of 10 on a; later writes make them groups of 40, and the statistic still wins.
  (*storage_dba)
      ->SetIndexStats(
          label,
          std::vector{ms::PropertyPath{prop_a}},
          ms::LabelPropertyIndexStats{
              .count = 60, .distinct_values_count = 6, .statistic = 0, .avg_group_size = 10, .avg_degree = 0});
  for (int i = 0; i < 240; ++i) {
    auto vertex = dba->InsertVertex();
    ASSERT_TRUE(vertex.SetProperty(prop_a, ms::PropertyValue(500 + i % 6)).has_value());
    ASSERT_TRUE(vertex.AddLabel(label).has_value());
  }
  dba->AdvanceCommand();
  MakeOp<ScanAllByLabelProperties>(std::make_shared<Once>(),
                                   NextSymbol(),
                                   label,
                                   std::vector{ms::PropertyPath{prop_a}},
                                   std::vector{ExpressionRange::Equal(Unknown())});
  EXPECT_FLOAT_EQ(Cardinality(), 10);
}

TEST_F(QueryCostEstimatorUnknownValue, UnknownSlotAfterARangeOverPrices) {
  AddGroupedVertices(60, 6);
  // c >= 4 keeps 20 entries; a unknown narrows them by G(2) / G(1) = 1 / 10, giving 2 where one row matches: the
  // ratio holds after a point prefix and over-prices after a range. Accepted, and pinned here.
  last_op_ = CompositeSeek({ExpressionRange::Range(InclusiveBound(Literal(4)), std::nullopt),
                            ExpressionRange::Equal(Unknown()),
                            ExpressionRange::IsNotNull()});
  EXPECT_FLOAT_EQ(Cardinality(), 2);
}

TEST_F(QueryCostEstimatorUnknownValue, RangeWithRuntimeBoundKeepsTheFilterFraction) {
  AddVertices(20, 20, 20);
  MakeOp<ScanAllByLabelProperties>(std::make_shared<Once>(),
                                   NextSymbol(),
                                   label,
                                   std::vector{ms::PropertyPath{prop_a}},
                                   std::vector{ExpressionRange::Range(InclusiveBound(Unknown()), std::nullopt)});
  EXPECT_FLOAT_EQ(Cardinality(), 20 * CardParam::kFilter);
}

TEST_F(QueryCostEstimator, EmptyIndexPricesNothing) {
  MakeOp<ScanAllByLabelProperties>(std::make_shared<Once>(),
                                   NextSymbol(),
                                   label,
                                   std::vector{ms::PropertyPath{prop_a}},
                                   std::vector{ExpressionRange::Equal(storage_.Create<Identifier>("x"))});
  EXPECT_FLOAT_EQ(Cardinality(), 0);
}

// -- A value read from another matched element (a join key) is priced at kFilter of the index --

namespace {
/// An identifier bound to a fresh symbol of `type`, as the symbol generator binds a pattern variable.
Identifier *MappedIdentifier(AstStorage &storage, SymbolTable &table, std::string const &name, Symbol::Type type) {
  return storage.Create<Identifier>(name)->MapTo(table.CreateSymbol(name, true, type));
}
}  // namespace

TEST_F(QueryCostEstimatorSeekProbe, MatchedElementValueKeepsTheFilterFraction) {
  auto *b_x = storage_.Create<PropertyLookup>(MappedIdentifier(storage_, symbol_table_, "b", Symbol::Type::VERTEX),
                                              storage_.GetPropertyIx("x"));
  auto *e_x = storage_.Create<PropertyLookup>(MappedIdentifier(storage_, symbol_table_, "e", Symbol::Type::EDGE),
                                              storage_.GetPropertyIx("x"));
  auto *p_plus_one = storage_.Create<AdditionOperator>(
      MappedIdentifier(storage_, symbol_table_, "p", Symbol::Type::PATH), storage_.Create<PrimitiveLiteral>(1));
  for (auto *value : std::vector<Expression *>{b_x, e_x, p_plus_one}) {
    MakeOp<ScanAllByLabelProperties>(std::make_shared<Once>(),
                                     NextSymbol(),
                                     label,
                                     std::vector{ms::PropertyPath{prop_a}},
                                     std::vector{ExpressionRange::Equal(value)});
    EXPECT_FLOAT_EQ(Cardinality(), 20 * CardParam::kFilter) << "label-property";
    MakeOp<ScanParallelByLabelProperties>(std::make_shared<Once>(),
                                          ms::View::OLD,
                                          2,
                                          NextSymbol(),
                                          label,
                                          std::vector{ms::PropertyPath{prop_a}},
                                          std::vector{ExpressionRange::Equal(value)});
    EXPECT_FLOAT_EQ(Cardinality(), 20 * CardParam::kFilter) << "parallel label-property";
    MakeOp<ScanAllByVertexProperty>(std::make_shared<Once>(), NextSymbol(), prop_v, ExpressionRange::Equal(value));
    EXPECT_FLOAT_EQ(Cardinality(), CardParam::kFilter) << "vertex-property";
    MakeOp<ScanParallelByVertexProperty>(
        std::make_shared<Once>(), ms::View::OLD, 2, NextSymbol(), prop_v, ExpressionRange::Equal(value));
    EXPECT_FLOAT_EQ(Cardinality(), CardParam::kFilter) << "parallel vertex-property";
    MakeOp<ScanAllByEdgeTypeProperty>(std::make_shared<Once>(),
                                      NextSymbol(),
                                      NextSymbol(),
                                      NextSymbol(),
                                      EdgeAtom::Direction::OUT,
                                      edge_type,
                                      prop_e,
                                      ExpressionRange::Equal(value));
    EXPECT_FLOAT_EQ(Cardinality(), CardParam::kFilter) << "edge-type-property";
    MakeOp<ScanAllByEdgeProperty>(std::make_shared<Once>(),
                                  NextSymbol(),
                                  NextSymbol(),
                                  NextSymbol(),
                                  EdgeAtom::Direction::OUT,
                                  prop_e,
                                  ExpressionRange::Equal(value));
    EXPECT_FLOAT_EQ(Cardinality(), CardParam::kFilter) << "edge-property";
  }
}

// IN over a matched element's list: a quarter of the 20 unique keys, spread over the default 10 elements the
// Unwind feeds in; the average group would give one row per element.
TEST_F(QueryCostEstimatorSeekProbe, MatchedElementListKeepsTheFilterFraction) {
  auto *b_xs = storage_.Create<PropertyLookup>(MappedIdentifier(storage_, symbol_table_, "b", Symbol::Type::VERTEX),
                                               storage_.GetPropertyIx("xs"));
  MakeOp<ScanAllByLabelProperties>(std::make_shared<Once>(),
                                   NextSymbol(),
                                   label,
                                   std::vector{ms::PropertyPath{prop_a}},
                                   std::vector{ExpressionRange::In(storage_.Create<Identifier>("anon"), b_xs)});
  EXPECT_FLOAT_EQ(Cardinality(), 20 * CardParam::kFilter / MiscParam::kUnwindNoLiteral);
}

// An unwound column is an ANY-typed value, not a join key: it keeps the average group.
TEST_F(QueryCostEstimatorSeekProbe, UnwoundColumnKeepsTheAverageGroup) {
  auto *row_id = storage_.Create<PropertyLookup>(MappedIdentifier(storage_, symbol_table_, "row", Symbol::Type::ANY),
                                                 storage_.GetPropertyIx("id"));
  MakeOp<ScanAllByVertexProperty>(std::make_shared<Once>(), NextSymbol(), prop_v, ExpressionRange::Equal(row_id));
  EXPECT_FLOAT_EQ(Cardinality(), 1);
}

TEST_F(QueryCostEstimatorUnknownValue, MatchedElementInACompositePrefixKeepsTheFilterFraction) {
  AddGroupedVertices(60, 6);
  auto *b_x = storage_.Create<PropertyLookup>(MappedIdentifier(storage_, symbol_table_, "b", Symbol::Type::VERTEX),
                                              storage_.GetPropertyIx("x"));
  // The join key sits behind an unknown slot; read as a second unknown it would narrow to G(2) = 1 row.
  last_op_ =
      CompositeSeek({ExpressionRange::Equal(Unknown()), ExpressionRange::Equal(b_x), ExpressionRange::IsNotNull()});
  EXPECT_FLOAT_EQ(Cardinality(), 60 * CardParam::kFilter);
}

// -- Single-property indexes holding 12 values in groups of 5, so an average group is above the one-row floor --

class QueryCostEstimatorGroupedSeek : public QueryCostEstimator {
 protected:
  static constexpr double kEntries = 60;
  static constexpr double kGroup = 5;
  static constexpr double kInputRows = 4;
  ms::PropertyId prop_v = db->NameToProperty("v");
  ms::PropertyId prop_e = db->NameToProperty("e");
  ms::EdgeTypeId edge_type = db->NameToEdgeType("E");

  void SetUp() override {
    auto const commit_index = [&](auto create) {
      auto unique_acc = db->UniqueAccess();
      ASSERT_TRUE(create(*unique_acc).has_value());
      ASSERT_TRUE(unique_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    };
    commit_index([&](auto &acc) { return acc.CreateGlobalVertexIndex(prop_v); });
    commit_index([&](auto &acc) { return acc.CreateIndex(edge_type, prop_e); });
    commit_index([&](auto &acc) { return acc.CreateGlobalEdgeIndex(prop_e); });
    QueryCostEstimator::SetUp();
    auto from = dba->InsertVertex();
    auto to = dba->InsertVertex();
    for (int i = 0; i < static_cast<int>(kEntries); ++i) {
      auto vertex = dba->InsertVertex();
      ASSERT_TRUE(vertex.SetProperty(prop_v, ms::PropertyValue(i % 12)).has_value());
      auto edge = dba->InsertEdge(&from, &to, edge_type);
      ASSERT_TRUE(edge.has_value());
      ASSERT_TRUE(edge->SetProperty(prop_e, ms::PropertyValue(i % 12)).has_value());
    }
    dba->AdvanceCommand();
  }

  std::shared_ptr<LogicalOperator> UnwindOfFourRows() {
    auto *list =
        storage_.Create<ListLiteral>(std::vector<Expression *>{Literal(1), Literal(2), Literal(3), Literal(4)});
    return std::make_shared<memgraph::query::plan::Unwind>(std::make_shared<Once>(), list, NextSymbol());
  }

  /// One seek per single-property index kind, each over `range` and fed by `input`, with its per-row cost.
  std::vector<std::tuple<std::string, std::shared_ptr<LogicalOperator>, double>> Seeks(
      std::shared_ptr<LogicalOperator> const &input, ExpressionRange const &range) {
    return {
        {"vertex-property",
         std::make_shared<ScanAllByVertexProperty>(input, NextSymbol(), prop_v, range),
         CostParam::kScanAllByVertexProperty},
        {"parallel vertex-property",
         std::make_shared<ScanParallelByVertexProperty>(input, ms::View::OLD, 2, NextSymbol(), prop_v, range),
         CostParam::kScanAllByVertexProperty},
        {"edge-type-property",
         std::make_shared<ScanAllByEdgeTypeProperty>(
             input, NextSymbol(), NextSymbol(), NextSymbol(), EdgeAtom::Direction::OUT, edge_type, prop_e, range),
         CostParam::kScanAllByEdgeTypeProperty},
        {"parallel edge-type-property",
         std::make_shared<ScanParallelByEdgeTypeProperty>(
             input, ms::View::OLD, 2, NextSymbol(), edge_type, prop_e, range),
         CostParam::kScanAllByEdgeTypeProperty},
        {"edge-property",
         std::make_shared<ScanAllByEdgeProperty>(
             input, NextSymbol(), NextSymbol(), NextSymbol(), EdgeAtom::Direction::OUT, prop_e, range),
         CostParam::kScanAllByEdgeProperty},
        {"parallel edge-property",
         std::make_shared<ScanParallelByEdgeProperty>(input, ms::View::OLD, 2, NextSymbol(), prop_e, range),
         CostParam::kScanAllByEdgeProperty},
    };
  }

  /// A property of a matched vertex `b`: a join key.
  Expression *MatchedProperty() {
    return storage_.Create<PropertyLookup>(MappedIdentifier(storage_, symbol_table_, "b", Symbol::Type::VERTEX),
                                           storage_.GetPropertyIx("x"));
  }
};

TEST_F(QueryCostEstimatorGroupedSeek, UnknownEqualityPricesTheAverageGroup) {
  for (auto const &[what, seek, per_row] : Seeks(std::make_shared<Once>(), ExpressionRange::Equal(Literal(3)))) {
    last_op_ = seek;
    ASSERT_FLOAT_EQ(Cardinality(), kGroup) << what << ": the fixture holds each value " << kGroup << " times";
  }
  for (auto const &[what, seek, per_row] :
       Seeks(std::make_shared<Once>(), ExpressionRange::Equal(storage_.Create<Identifier>("x")))) {
    last_op_ = seek;
    EXPECT_FLOAT_EQ(Cardinality(), kGroup) << what;
  }
}

// The probe is charged per input row before the seek multiplies the rows, so 5 rows per probe pay it once.
TEST_F(QueryCostEstimatorGroupedSeek, SeekPaysItsProbePerInputRow) {
  for (auto const &[what, seek, per_row] : Seeks(UnwindOfFourRows(), ExpressionRange::Equal(Literal(3)))) {
    last_op_ = seek;
    EXPECT_FLOAT_EQ(Cardinality(), kInputRows * kGroup) << what;
    EXPECT_FLOAT_EQ(Cost(), CostParam::kUnwind + kInputRows * (CostParam::kIndexSeekProbe + kGroup * per_row)) << what;
  }
}

// IN over a matched element's list keeps a quarter of the index per value: 15 rows, so the default 10 values cap at
// the 60 entries, 6 per value. The average group would give 5.
TEST_F(QueryCostEstimatorGroupedSeek, MatchedElementListKeepsTheFilterFraction) {
  auto const range = ExpressionRange::In(storage_.Create<Identifier>("anon"), MatchedProperty());
  for (auto const &[what, seek, per_row] : Seeks(std::make_shared<Once>(), range)) {
    last_op_ = seek;
    EXPECT_FLOAT_EQ(Cardinality(), kEntries / MiscParam::kUnwindNoLiteral) << what;
  }
}

// Any read of a matched element in the value makes it a join key: a quarter of the index, not the average group.
TEST_F(QueryCostEstimatorGroupedSeek, ValueReadingAMatchedElementKeepsTheFilterFraction) {
  auto *size_of_r = storage_.Create<Function>(
      "SIZE", std::vector<Expression *>{MappedIdentifier(storage_, symbol_table_, "r", Symbol::Type::EDGE_LIST)});
  // The ANY-typed k is read after b, and must not clear what b set.
  auto *b_x_plus_k = storage_.Create<AdditionOperator>(
      MatchedProperty(), MappedIdentifier(storage_, symbol_table_, "k", Symbol::Type::ANY));
  for (auto *value : std::vector<Expression *>{size_of_r, b_x_plus_k}) {
    for (auto const &[what, seek, per_row] : Seeks(std::make_shared<Once>(), ExpressionRange::Equal(value))) {
      last_op_ = seek;
      EXPECT_FLOAT_EQ(Cardinality(), kEntries * CardParam::kFilter) << what;
    }
  }
}

// IN $l with 40 elements counts as 63 values of 5 rows each, capped at the 60 entries the index holds.
TEST_F(QueryCostEstimatorGroupedSeek, ParamListIsCappedAtTheIndex) {
  for (auto const &[what, seek, per_row] :
       Seeks(std::make_shared<memgraph::query::plan::Unwind>(
                 std::make_shared<Once>(), MakeInUnwindOf(storage_, ParamList(40)), NextSymbol()),
             ExpressionRange::In(storage_.Create<Identifier>("anon"), ParamList(40)))) {
    last_op_ = seek;
    EXPECT_FLOAT_EQ(Cardinality(), kEntries) << what;
  }
}

// -- A list named by a WITH or imported by a CALL keeps the length it was written with --

namespace {
/// `WITH expression AS name` above `input`, and an identifier that reads the new column.
std::pair<std::shared_ptr<LogicalOperator>, Expression *> ProjectList(AstStorage &storage, SymbolTable &table,
                                                                      std::shared_ptr<LogicalOperator> const &input,
                                                                      Expression *expression) {
  auto const symbol = table.CreateSymbol("xs", true, Symbol::Type::ANY);
  auto *named = storage.Create<NamedExpression>("xs", expression)->MapTo(symbol);
  return {std::make_shared<Produce>(input, std::vector<NamedExpression *>{named}),
          storage.Create<Identifier>("xs")->MapTo(symbol)};
}
}  // namespace

// 40 elements count as 63, so the seek is capped at the 60 entries; ten unknown values would yield 50.
TEST_F(QueryCostEstimatorGroupedSeek, ProjectedParamListPricesLikeTheParameter) {
  auto const seeks = [&](std::shared_ptr<LogicalOperator> const &input, Expression *list) {
    return Seeks(std::make_shared<memgraph::query::plan::Unwind>(input, MakeInUnwindOf(storage_, list), NextSymbol()),
                 ExpressionRange::In(storage_.Create<Identifier>("anon"), list));
  };
  auto *param = ParamList(40);
  auto const [with, xs] = ProjectList(storage_, symbol_table_, std::make_shared<Once>(), param);
  auto const direct = seeks(std::make_shared<Once>(), param);
  auto const projected = seeks(with, xs);
  for (size_t i = 0; i != direct.size(); ++i) {
    auto const &what = std::get<0>(direct[i]);
    last_op_ = std::get<1>(direct[i]);
    auto const cost = Cost();
    last_op_ = std::get<1>(projected[i]);
    EXPECT_FLOAT_EQ(Cardinality(), kEntries) << what;
    EXPECT_FLOAT_EQ(Cost(), cost) << what;
  }
}

// 40 elements count as 63, capped at the 20 entries. A length read by only the Unwind or only the seek misses 20.
TEST_F(QueryCostEstimatorUnknownValue, ProjectedParamListIsCappedAtTheIndex) {
  AddVertices(20, 20, 20);
  auto const [with, xs] = ProjectList(storage_, symbol_table_, last_op_, ParamList(40));
  MakeOp<memgraph::query::plan::Unwind>(with, MakeInUnwindOf(storage_, xs), NextSymbol());
  MakeOp<ScanAllByLabelProperties>(last_op_,
                                   NextSymbol(),
                                   label,
                                   std::vector{ms::PropertyPath{prop_a}},
                                   std::vector{ExpressionRange::In(storage_.Create<Identifier>("anon"), xs)});
  EXPECT_FLOAT_EQ(Cardinality(), 20);
}

TEST_F(QueryCostEstimator, ProjectedListKeepsItsLengthThroughARename) {
  auto *x = storage_.Create<Identifier>("x");
  auto *y = storage_.Create<Identifier>("y");
  for (auto const &[list, length] : std::vector<std::pair<Expression *, double>>{
           {ParamList(40), 63}, {storage_.Create<ListLiteral>(std::vector<Expression *>{x, y}), 2}}) {
    auto const [with, xs] = ProjectList(storage_, symbol_table_, std::make_shared<Once>(), list);
    auto const [renamed, ys] = ProjectList(storage_, symbol_table_, with, xs);
    MakeOp<memgraph::query::plan::Unwind>(renamed, ys, NextSymbol());
    EXPECT_FLOAT_EQ(Cardinality(), length);
  }
}

// Every branch estimates apart from its input. The body's own WITH does not name the list, and must not hide it.
TEST_F(QueryCostEstimator, BranchesReadAListProjectedBeforeThem) {
  auto const plans = [&](std::shared_ptr<LogicalOperator> const &input, Expression *list) {
    auto const body = [&]() -> std::shared_ptr<LogicalOperator> {
      auto const with = ProjectList(storage_, symbol_table_, std::make_shared<Once>(), Literal(1)).first;
      auto const rows = std::make_shared<memgraph::query::plan::Unwind>(with, list, NextSymbol());
      // Charged per row of the list, so the length shows in the cost as well as in the cardinality.
      return std::make_shared<memgraph::query::plan::Unwind>(
          rows, storage_.Create<ListLiteral>(std::vector<Expression *>{Literal(1)}), NextSymbol());
    };
    using Branch = memgraph::query::plan::Conditional::Branch;
    auto const legs = std::make_shared<memgraph::query::plan::Union>(
        body(), body(), std::vector<Symbol>{}, std::vector<Symbol>{}, std::vector<Symbol>{});
    return std::vector<std::pair<std::string, std::shared_ptr<LogicalOperator>>>{
        {"Apply",
         std::make_shared<memgraph::query::plan::Apply>(input, body(), memgraph::query::plan::OnEmptyBranch::kDropRow)},
        {"Union inside Apply",
         std::make_shared<memgraph::query::plan::Apply>(input, legs, memgraph::query::plan::OnEmptyBranch::kDropRow)},
        {"IndexedJoin", std::make_shared<IndexedJoin>(input, body())},
        {"Conditional",
         std::make_shared<memgraph::query::plan::Conditional>(
             input, std::vector<Branch>{{.plan = body()}}, std::vector<Symbol>{})},
        {"pattern filter",
         std::make_shared<Filter>(input, std::vector<std::shared_ptr<LogicalOperator>>{body()}, Literal(true))}};
  };
  auto *param = ParamList(40);
  auto const [with, xs] = ProjectList(storage_, symbol_table_, std::make_shared<Once>(), param);
  auto const direct = plans(std::make_shared<Once>(), param);
  auto const projected = plans(with, xs);
  for (size_t i = 0; i != direct.size(); ++i) {
    auto const &what = direct[i].first;
    last_op_ = direct[i].second;
    auto const cost = Cost();
    auto const cardinality = Cardinality();
    last_op_ = projected[i].second;
    EXPECT_FLOAT_EQ(Cost(), cost) << what;
    EXPECT_FLOAT_EQ(Cardinality(), cardinality) << what;
  }
}

// `CALL { RETURN $l AS xs }`: the body's column is the symbol the outer query reads.
TEST_F(QueryCostEstimator, ListReturnedByACallKeepsItsLength) {
  auto const [body, xs] = ProjectList(storage_, symbol_table_, std::make_shared<Once>(), ParamList(40));
  auto const call = std::make_shared<memgraph::query::plan::Apply>(
      std::make_shared<Once>(), body, memgraph::query::plan::OnEmptyBranch::kDropRow);
  MakeOp<memgraph::query::plan::Unwind>(call, xs, NextSymbol());
  EXPECT_FLOAT_EQ(Cardinality(), 63);
}

// A list built per row has no length at plan time. A new column named xs is not the xs before it.
TEST_F(QueryCostEstimator, ProjectedRuntimeListKeepsTen) {
  auto const with = ProjectList(storage_, symbol_table_, std::make_shared<Once>(), ParamList(40)).first;
  auto *collected = MappedIdentifier(storage_, symbol_table_, "xs", Symbol::Type::ANY);
  auto *b_list = storage_.Create<PropertyLookup>(MappedIdentifier(storage_, symbol_table_, "b", Symbol::Type::VERTEX),
                                                 storage_.GetPropertyIx("list"));
  for (auto *list : std::vector<Expression *>{collected, b_list}) {
    auto const [rebound, xs] = ProjectList(storage_, symbol_table_, with, list);
    MakeOp<memgraph::query::plan::Unwind>(rebound, xs, NextSymbol());
    EXPECT_FLOAT_EQ(Cardinality(), MiscParam::kUnwindNoLiteral);
  }
}

namespace {
/// The planner's cache, counting how often the estimator asks for a vertex-property average group.
class GroupSizeCountingCache : public VertexCountCache {
 public:
  using VertexCountCache::AverageVertexGroupSize;
  using VertexCountCache::VertexCountCache;

  double AverageVertexGroupSize(ms::PropertyId property) {
    ++calls;
    return VertexCountCache::AverageVertexGroupSize(property);
  }

  int calls{0};
};
}  // namespace

// The average group is sampled only for a value unknown at plan time, never for a list whose elements all resolve.
TEST_F(QueryCostEstimatorGroupedSeek, AverageGroupIsReadOnlyForAnUnknownValue) {
  auto const calls_for = [&](ExpressionRange range) {
    GroupSizeCountingCache cache{&*dba};
    CostEstimator<GroupSizeCountingCache> estimator(
        &cache, symbol_table_, parameters_, memgraph::query::plan::IndexHints());
    ScanAllByVertexProperty(std::make_shared<Once>(), NextSymbol(), prop_v, std::move(range)).Accept(estimator);
    return cache.calls;
  };
  auto const literal_in = [&](std::vector<Expression *> elements) {
    return ExpressionRange::In(storage_.Create<Identifier>("anon"), storage_.Create<ListLiteral>(std::move(elements)));
  };
  EXPECT_EQ(calls_for(ExpressionRange::Equal(Literal(3))), 0);
  EXPECT_EQ(calls_for(literal_in({Literal(1), Literal(2)})), 0);
  EXPECT_EQ(calls_for(literal_in({Literal(1), storage_.Create<Identifier>("x")})), 1);
}

#undef EXPECT_COST

TEST_F(QueryCostEstimator, OrderByHasNonZeroCost) {
  // A plan with OrderBy should have higher cost than the same plan without it.
  // This matters because index-scan rewriting can eliminate an OrderBy when the
  // scan already provides the required order; if OrderBy is free the cost
  // estimator cannot prefer the plan without the sort.
  AddVertices(100, 30, 20);  // ScanAll cardinality ~ 100
  MakeOp<ScanAll>(last_op_, NextSymbol());
  const auto cost_without_order_by = Cost();

  // add an OrderBy on top of the same ScanAll
  const auto sym = NextSymbol();
  MakeOp<OrderBy>(last_op_, std::vector<SortItem>{{Ordering::ASC, Literal(1)}}, std::vector<Symbol>{sym});
  const auto cost_with_order_by = Cost();

  EXPECT_GT(cost_with_order_by, cost_without_order_by);
}

// DESC index should produce the same cost as ASC index for the same data.
TEST_F(QueryCostEstimator, ScanAllByLabelPropertiesDescSameCostAsAsc) {
  AddVertices(100, 30, 20);

  // ASC cost (index already created in SetUp)
  MakeOp<ScanAllByLabelProperties>(nullptr,
                                   NextSymbol(),
                                   label,
                                   std::vector{ms::PropertyPath{prop_a}},
                                   std::vector{ExpressionRange::Equal(Literal(12))});
  static_cast<ScanAllByLabelProperties *>(last_op_.get())->index_order_ = ms::IndexOrder::ASC;
  auto asc_cost = Cost();

  // DESC cost — uses the same VerticesCount path (order-independent), so cost must match
  MakeOp<ScanAllByLabelProperties>(nullptr,
                                   NextSymbol(),
                                   label,
                                   std::vector{ms::PropertyPath{prop_a}},
                                   std::vector{ExpressionRange::Equal(Literal(12))});
  static_cast<ScanAllByLabelProperties *>(last_op_.get())->index_order_ = ms::IndexOrder::DESC;
  auto desc_cost = Cost();

  EXPECT_FLOAT_EQ(asc_cost, desc_cost);
}

TEST_F(QueryCostEstimator, ExtractListFromInUnwindNonMatching) {
  EXPECT_EQ(ExtractListFromInUnwind(nullptr), nullptr);
  EXPECT_EQ(ExtractListFromInUnwind(Literal(42)), nullptr);
  auto *plain_list = storage_.Create<ListLiteral>(std::vector<Expression *>{Literal(1)});
  EXPECT_EQ(ExtractListFromInUnwind(plain_list), nullptr);
}

TEST_F(QueryCostEstimator, ExtractListFromInUnwindMatching) {
  auto *expr = MakeInUnwindExpression(storage_, {Literal(1), Literal(2)});
  auto *extracted = memgraph::utils::Downcast<ListLiteral>(ExtractListFromInUnwind(expr));
  ASSERT_NE(extracted, nullptr);
  EXPECT_EQ(extracted->elements_.size(), 2);

  // A parameter list is returned as written, so its length can be read from the parameters.
  auto *param = ParamList(3);
  EXPECT_EQ(ExtractListFromInUnwind(MakeInUnwindOf(storage_, param)), param);
}

/** A fixture for the string predicates, whose scan is narrowed to the string type rather than to a
 * span around the search term. Holds a global property index over values spread across the
 * alphabet, so an estimate that mistook the search term for a bound would move as the term moves. */
class QueryCostEstimatorStringPredicates : public ::testing::Test {
 protected:
  std::unique_ptr<ms::Storage> db = std::make_unique<ms::InMemoryStorage>();
  std::optional<std::unique_ptr<ms::Storage::Accessor>> storage_dba;
  std::optional<memgraph::query::DbAccessor> dba;
  ms::PropertyId prop = db->NameToProperty("s");
  ms::PropertyId mixed = db->NameToProperty("mixed");

  std::shared_ptr<LogicalOperator> last_op_ = std::make_shared<Once>();
  AstStorage storage_;
  SymbolTable symbol_table_;
  Parameters parameters_;
  int symbol_count = 0;

  // The index count a range estimate returns is exact only while the index stays under the size
  // at which SkipListLayerForCountEstimation starts sampling upper skip-list layers. Above it the
  // estimate is a random sample whose spread swamps the ratios these tests compare.
  static constexpr int kStringCount = 400;

  void SetUp() override {
    {
      auto unique_acc = db->UniqueAccess();
      ASSERT_TRUE(unique_acc->CreateGlobalVertexIndex(prop).has_value());
      ASSERT_TRUE(unique_acc->CreateGlobalVertexIndex(mixed).has_value());
      ASSERT_TRUE(unique_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    }
    storage_dba.emplace(db->Access(memgraph::storage::WRITE));
    dba.emplace(storage_dba->get());
    // Spread across the alphabet, so a term mistaken for a bound would cut the count differently
    // depending on the letter it starts with.
    for (int i = 0; i < kStringCount; ++i) {
      auto vertex = dba->InsertVertex();
      auto value = std::string(1, static_cast<char>('a' + i % 26)) + std::to_string(i);
      ASSERT_TRUE(vertex.SetProperty(prop, ms::PropertyValue(std::move(value))).has_value());
    }
    // A property whose values are mostly numbers: a string predicate reads only the tail of it.
    for (int i = 0; i < kStringCount; ++i) {
      auto vertex = dba->InsertVertex();
      auto value = i % 10 == 0 ? ms::PropertyValue(std::to_string(i)) : ms::PropertyValue(i);
      ASSERT_TRUE(vertex.SetProperty(mixed, std::move(value)).has_value());
    }
    dba->AdvanceCommand();
  }

  Symbol NextSymbol() { return symbol_table_.CreateSymbol("Symbol" + std::to_string(symbol_count++), true); }

  template <typename TValue>
  Expression *Literal(TValue value) {
    return storage_.Create<PrimitiveLiteral>(value);
  }

  template <typename TValue>
  Expression *Parameter(TValue value) {
    int token_position = parameters_.size();
    parameters_.Add(token_position, ms::ExternalPropertyValue(value));
    return storage_.Create<ParameterLookup>(token_position);
  }

  double CostOf(ExpressionRange range) { return CostOfProperty(prop, range); }

  double CostOfProperty(ms::PropertyId property, ExpressionRange range) {
    last_op_ = std::make_shared<ScanAllByVertexProperty>(nullptr, NextSymbol(), property, range);
    CostEstimator<memgraph::query::DbAccessor> cost_estimator(
        &*dba, symbol_table_, parameters_, memgraph::query::plan::IndexHints());
    last_op_->Accept(cost_estimator);
    return cost_estimator.cost();
  }
};

TEST_F(QueryCostEstimatorStringPredicates, EstimateDoesNotMoveWithTheSearchTerm) {
  // Query stripping turns the term into a parameter and the plan cache is keyed on the stripped
  // text, so a plan costed against one call's term would be handed to every other term. The
  // estimate therefore has to be the same for all of them, non-strings included.
  auto const reference = CostOf(ExpressionRange::Contains(Literal("a")));
  for (auto *term : {Literal("a"), Literal("m"), Literal("z"), Literal("zzzz"), Parameter("z"), Literal(5)}) {
    EXPECT_FLOAT_EQ(CostOf(ExpressionRange::Contains(term)), reference);
    EXPECT_FLOAT_EQ(CostOf(ExpressionRange::EndsWith(term)), reference);
    EXPECT_FLOAT_EQ(CostOf(ExpressionRange::RegexMatch(term)), reference);
  }
}

TEST_F(QueryCostEstimatorStringPredicates, EstimateCoversTheStringsTheScanReads) {
  // Every value here is a string, so the band these predicates read is the whole property. An
  // estimate far below it would make the scan look free and win comparisons it should lose.
  auto const whole_property = CostOf(ExpressionRange::IsNotNull());
  ASSERT_GT(whole_property, 0.0);
  EXPECT_GT(CostOf(ExpressionRange::Contains(Literal("a"))), whole_property / 2);
}

TEST_F(QueryCostEstimatorStringPredicates, EstimateNarrowsToTheStringsWhenMostValuesAreNot) {
  // A string predicate reads the property's string values, not the numbers sorted below them, and
  // the band those occupy is the same whatever the search term is.
  auto const whole_property = CostOfProperty(mixed, ExpressionRange::IsNotNull());
  auto const string_band = CostOfProperty(mixed, ExpressionRange::Contains(Literal("a")));
  EXPECT_LT(string_band, whole_property / 2);
  EXPECT_GT(string_band, CostParam::kMinimumCost);
}

TEST_F(QueryCostEstimatorStringPredicates, InListElementHoldingNullCountsForNothing) {
  // An element holding a Null matches nothing, and the empty range that says so carries no bounds
  // at all. Reading a bound it never set is undefined, and a Debug build asserts on it, so this
  // covers the estimator rather than the answer: the scan is over a global property index, which
  // is the only shape that reads an IN list's elements one by one.
  auto *sought = Literal(std::string(1, 'a') + "0");
  // Each list pays the one probe; only the rows read after it are averaged over the elements.
  auto const reads = [&](ExpressionRange range) { return CostOf(std::move(range)) - CostParam::kIndexSeekProbe; };
  auto const one_element =
      reads(ExpressionRange::In(sought, storage_.Create<ListLiteral>(std::vector<Expression *>{sought})));

  // The Null element still costs an Unwind row, so it lowers the per-row average rather than
  // vanishing from it. Halving it is what a second element matching nothing has to mean.
  auto *held_null =
      storage_.Create<ListLiteral>(std::vector<Expression *>{sought, Literal(ms::ExternalPropertyValue())});
  EXPECT_FLOAT_EQ(reads(ExpressionRange::In(sought, held_null)), one_element / 2);

  // A Null nested inside an element is undecidable for the same reason, so it counts the same.
  auto *held_nested_null = storage_.Create<ListLiteral>(
      std::vector<Expression *>{sought, Literal(std::vector<ms::ExternalPropertyValue>{ms::ExternalPropertyValue()})});
  EXPECT_FLOAT_EQ(reads(ExpressionRange::In(sought, held_nested_null)), one_element / 2);
}

TEST_F(QueryCostEstimatorStringPredicates, StartsWithStillNarrowsToItsPrefix) {
  // The prefix is a real bound on what matches, and STARTS_WITH already accepts that its plan is
  // settled by the term. This pins the line between the two: only the prefix seek reads it.
  EXPECT_LT(CostOf(ExpressionRange::StartsWith(Literal("a"))), CostOf(ExpressionRange::IsNotNull()));
}

// TODO test cost when ScanAll, Expand, Accumulate, Limit
// vs cost for SA, Expand, Limit
