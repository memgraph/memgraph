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

#include <memory>
#include <vector>

#include <gtest/gtest.h>

#include "query/frontend/ast/ast.hpp"
#include "query/frontend/semantic/symbol_table.hpp"
#include "query/plan/operator.hpp"
#include "query/plan/rewrite/pruning_bfs.hpp"

using namespace memgraph::query;
using namespace memgraph::query::plan;

namespace {

// Plan shapes that no Cypher query produces today, so that the rewriter is
// pinned to its own contract rather than to what the planner happens to emit.
class PruningBFSRewriteTest : public ::testing::Test {
 protected:
  AstStorage storage;
  SymbolTable symbol_table;

  Symbol source_sym = symbol_table.CreateSymbol("source", true);
  Symbol target_sym = symbol_table.CreateSymbol("target", true);
  Symbol edge_sym = symbol_table.CreateSymbol("edges", true);
  Symbol inner_edge_sym = symbol_table.CreateSymbol("inner_edge", false);
  Symbol inner_node_sym = symbol_table.CreateSymbol("inner_node", false);

  std::shared_ptr<ExpandVariable> expand;

  /// Knobs the tests vary; defaults describe a plan the rewrite accepts.
  Expression *lower_bound = nullptr;
  bool deduplicates = true;
  EdgeAtom::Direction direction = EdgeAtom::Direction::OUT;
  Expression *filter_expression = nullptr;

  /// Once -> ScanAll -> ExpandVariable -> `above` -> Distinct -> Produce, where
  /// `above` is built from the expansion by the caller.
  std::unique_ptr<LogicalOperator> MakePlan(
      std::function<std::shared_ptr<LogicalOperator>(std::shared_ptr<LogicalOperator>)> const &above) {
    auto scan = std::make_shared<ScanAll>(nullptr, source_sym);
    expand = std::make_shared<ExpandVariable>(scan,
                                              source_sym,
                                              target_sym,
                                              edge_sym,
                                              EdgeAtom::Type::DEPTH_FIRST,
                                              direction,
                                              std::vector<memgraph::storage::EdgeTypeId>{},
                                              false,
                                              lower_bound,
                                              nullptr,
                                              false,
                                              ExpansionLambda{inner_edge_sym, inner_node_sym, filter_expression},
                                              std::nullopt,
                                              std::nullopt,
                                              nullptr);
    std::shared_ptr<LogicalOperator> top = above(expand);
    if (deduplicates) {
      top = std::make_shared<Distinct>(std::move(top), std::vector<Symbol>{target_sym});
    }
    auto *named = storage.Create<NamedExpression>("target", storage.Create<Identifier>("target")->MapTo(target_sym));
    return std::make_unique<Produce>(std::move(top), std::vector<NamedExpression *>{named});
  }

  Expression *Edges() { return storage.Create<Identifier>("edges")->MapTo(edge_sym); }

  /// `WHEN predicate THEN RETURN column AS x` over @p input, with @p folds as the predicate's folds.
  std::shared_ptr<LogicalOperator> ConditionalOver(std::shared_ptr<LogicalOperator> input, Expression *predicate,
                                                   Expression *column,
                                                   std::vector<std::shared_ptr<LogicalOperator>> folds = {}) {
    auto x = symbol_table.CreateSymbol("x", true);
    auto *named = storage.Create<NamedExpression>("x", column)->MapTo(x);
    return std::make_shared<Conditional>(
        std::move(input),
        std::vector<Conditional::Branch>{
            {.predicate = predicate,
             .pattern_filters = std::move(folds),
             .plan = std::make_shared<Produce>(nullptr, std::vector<NamedExpression *>{named})}},
        std::vector<Symbol>{x});
  }

  /// A bound that only the parameters of a particular execution settle, as query
  /// stripping produces for a written-out bound. Its value is out of the plan's
  /// reach, but it reads no symbol, so the cursor can settle it.
  Expression *SuppliedBound() { return storage.Create<ParameterLookup>(0); }

  /// A lambda predicate over the vertex an edge led to, reading nothing outside the lambda, so
  /// that what the rewrite makes of it turns on the expansion's direction alone.
  Expression *InnerNodePredicate() {
    auto *inner_node = storage.Create<Identifier>("inner_node")->MapTo(inner_node_sym);
    return storage.Create<PropertyLookup>(inner_node, storage.GetPropertyIx("open"));
  }

  /// A lambda predicate over the edge an expansion crosses, reading neither the vertex that edge
  /// led to nor anything outside the lambda.
  Expression *InnerEdgePredicate() {
    auto *inner_edge = storage.Create<Identifier>("inner_edge")->MapTo(inner_edge_sym);
    return storage.Create<PropertyLookup>(inner_edge, storage.GetPropertyIx("open"));
  }

  /// A property of the row being expanded, which no plan can settle.
  Expression *RowProperty() {
    auto *identifier = storage.Create<Identifier>("source")->MapTo(source_sym);
    return storage.Create<PropertyLookup>(identifier, storage.GetPropertyIx("depth"));
  }

  /// A bound read from the row being expanded, which no plan can settle.
  Expression *BoundFromTheRow() { return RowProperty(); }

  EdgeAtom::Type RewrittenType(
      std::function<std::shared_ptr<LogicalOperator>(std::shared_ptr<LogicalOperator>)> const &above) {
    auto plan = RewriteWithPruningBFS(MakePlan(above), &symbol_table);
    return expand->type_;
  }
};

TEST_F(PruningBFSRewriteTest, RewritesWhenNothingAboveReadsTheEdges) {
  auto const type = RewrittenType([](auto input) { return input; });
  EXPECT_EQ(type, EdgeAtom::Type::PRUNING_BFS);
}

TEST_F(PruningBFSRewriteTest, DoesNotRewriteWhenAFilterExpressionReadsTheEdges) {
  // A Filter carrying only `expression_` still evaluates it, so the symbols it
  // names are read whether or not `all_filters_` describes them.
  auto const type = RewrittenType([this](auto input) {
    auto *reads_edges = storage.Create<Identifier>("edges")->MapTo(edge_sym);
    return std::static_pointer_cast<LogicalOperator>(
        std::make_shared<Filter>(input, std::vector<std::shared_ptr<LogicalOperator>>{}, reads_edges));
  });
  EXPECT_EQ(type, EdgeAtom::Type::DEPTH_FIRST);
}

TEST_F(PruningBFSRewriteTest, DoesNotRewriteWhenAConditionalPredicateReadsTheEdges) {
  // CALL (edges) { WHEN edges IS NULL THEN RETURN 1 AS x }
  auto const type = RewrittenType([this](auto input) {
    return ConditionalOver(input, storage.Create<IsNullOperator>(Edges()), storage.Create<PrimitiveLiteral>(1));
  });
  EXPECT_EQ(type, EdgeAtom::Type::DEPTH_FIRST);
}

TEST_F(PruningBFSRewriteTest, DoesNotRewriteWhenAConditionalBranchReadsTheEdges) {
  // CALL (edges) { WHEN true THEN RETURN edges AS x }
  auto const type = RewrittenType(
      [this](auto input) { return ConditionalOver(input, storage.Create<PrimitiveLiteral>(true), Edges()); });
  EXPECT_EQ(type, EdgeAtom::Type::DEPTH_FIRST);
}

TEST_F(PruningBFSRewriteTest, DoesNotRewriteWhenAConditionalFoldReadsTheEdges) {
  // CALL (edges) { WHEN EXISTS { WITH edges WHERE edges IS NULL } THEN RETURN 1 AS x }: only the fold reads the edges.
  auto const type = RewrittenType([this](auto input) {
    auto fold_input = std::make_shared<Filter>(std::make_shared<Once>(),
                                               std::vector<std::shared_ptr<LogicalOperator>>{},
                                               storage.Create<IsNullOperator>(Edges()));
    auto exists_sym = symbol_table.CreateAnonymousSymbol();
    auto fold = std::make_shared<EvaluatePatternFilter>(fold_input, exists_sym, Fold::kBool);
    return ConditionalOver(
        input, storage.Create<Identifier>("exists")->MapTo(exists_sym), storage.Create<PrimitiveLiteral>(1), {fold});
  });
  EXPECT_EQ(type, EdgeAtom::Type::DEPTH_FIRST);
}

TEST_F(PruningBFSRewriteTest, RewritesBelowAConditionalThatReadsNoEdges) {
  // CALL () { WHEN true THEN RETURN 1 AS x }
  auto const type = RewrittenType([this](auto input) {
    return ConditionalOver(input, storage.Create<PrimitiveLiteral>(true), storage.Create<PrimitiveLiteral>(1));
  });
  EXPECT_EQ(type, EdgeAtom::Type::PRUNING_BFS);
}

TEST_F(PruningBFSRewriteTest, DoesNotRewriteBelowAWriteProcedure) {
  // A write procedure runs once per row, so collapsing duplicate rows changes
  // how many times its side effects happen.
  auto const type = RewrittenType([this](auto input) {
    return std::static_pointer_cast<LogicalOperator>(std::make_shared<plan::CallProcedure>(input,
                                                                                           "mock.write",
                                                                                           std::vector<Expression *>{},
                                                                                           std::vector<std::string>{},
                                                                                           std::vector<Symbol>{},
                                                                                           nullptr,
                                                                                           1UL,
                                                                                           GraphAccess::Write,
                                                                                           /*procedure_id=*/0));
  });
  EXPECT_EQ(type, EdgeAtom::Type::DEPTH_FIRST);
}

TEST_F(PruningBFSRewriteTest, RewritesBelowAReadProcedure) {
  auto const type = RewrittenType([this](auto input) {
    return std::static_pointer_cast<LogicalOperator>(std::make_shared<plan::CallProcedure>(input,
                                                                                           "mock.read",
                                                                                           std::vector<Expression *>{},
                                                                                           std::vector<std::string>{},
                                                                                           std::vector<Symbol>{},
                                                                                           nullptr,
                                                                                           1UL,
                                                                                           GraphAccess::Read,
                                                                                           /*procedure_id=*/0));
  });
  EXPECT_EQ(type, EdgeAtom::Type::PRUNING_BFS);
}

// === The bound belongs to the cursor, not the plan ===

TEST_F(PruningBFSRewriteTest, MarksAnExpansionWhoseBoundOnlyTheParametersSettle) {
  // The value is out of reach here, and does not need to be: the cursor reads it
  // before it pulls a row, so leaving the plan free of it costs nothing.
  lower_bound = SuppliedBound();
  auto const type = RewrittenType([](auto input) { return input; });
  EXPECT_EQ(type, EdgeAtom::Type::PRUNING_BFS);
}

TEST_F(PruningBFSRewriteTest, LeavesAnExpansionWhoseBoundTheRowSupplies) {
  // A property lookup is neither a literal nor a parameter, so the bound is not
  // resolvable and the expansion stays depth-first.
  lower_bound = BoundFromTheRow();
  auto const type = RewrittenType([](auto input) { return input; });
  EXPECT_EQ(type, EdgeAtom::Type::DEPTH_FIRST);
}

TEST_F(PruningBFSRewriteTest, LeavesAnExpansionWhoseBoundIsANonTrivialExpression) {
  // An addition of two literals reads no symbol but is neither a literal nor a
  // parameter, so ConstExternalPropertyValue cannot resolve it.
  auto *lhs = storage.Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue{static_cast<int64_t>(0)}, 0);
  auto *rhs = storage.Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue{static_cast<int64_t>(1)}, 0);
  auto *add = storage.Create<AdditionOperator>();
  add->expression1_ = lhs;
  add->expression2_ = rhs;
  lower_bound = add;
  auto const type = RewrittenType([](auto input) { return input; });
  EXPECT_EQ(type, EdgeAtom::Type::DEPTH_FIRST);
}

TEST_F(PruningBFSRewriteTest, MarksAnExpansionWithNoBoundAtAll) {
  auto const type = RewrittenType([](auto input) { return input; });
  EXPECT_EQ(type, EdgeAtom::Type::PRUNING_BFS);
}

TEST_F(PruningBFSRewriteTest, LeavesAnUndirectedExpansionWhoseFilterLambdaReadsTheInnerNode) {
  direction = EdgeAtom::Direction::BOTH;
  filter_expression = InnerNodePredicate();
  auto const type = RewrittenType([](auto input) { return input; });
  EXPECT_EQ(type, EdgeAtom::Type::DEPTH_FIRST);
}

// Doubling back pairs an edge with the vertex at its other end, which a predicate reading no
// vertex cannot tell from the pairing the search already admitted the edge on.
TEST_F(PruningBFSRewriteTest, MarksAnUndirectedExpansionWhoseFilterLambdaReadsOnlyTheInnerEdge) {
  direction = EdgeAtom::Direction::BOTH;
  filter_expression = InnerEdgePredicate();
  auto const type = RewrittenType([](auto input) { return input; });
  EXPECT_EQ(type, EdgeAtom::Type::PRUNING_BFS);
}

// A predicate reading only the row the expansion starts from holds one value throughout it, so
// doubling back cannot change that either.
TEST_F(PruningBFSRewriteTest, MarksAnUndirectedExpansionWhoseFilterLambdaReadsNeitherInnerSymbol) {
  direction = EdgeAtom::Direction::BOTH;
  filter_expression = RowProperty();
  auto const type = RewrittenType([](auto input) { return input; });
  EXPECT_EQ(type, EdgeAtom::Type::PRUNING_BFS);
}

TEST_F(PruningBFSRewriteTest, MarksAnUndirectedExpansionWithNoFilterLambda) {
  direction = EdgeAtom::Direction::BOTH;
  auto const type = RewrittenType([](auto input) { return input; });
  EXPECT_EQ(type, EdgeAtom::Type::PRUNING_BFS);
}

// Following edges one way doubles back along nothing, so the inner node costs it nothing.
TEST_F(PruningBFSRewriteTest, MarksADirectedExpansionWhoseFilterLambdaReadsTheInnerNode) {
  filter_expression = InnerNodePredicate();
  auto const type = RewrittenType([](auto input) { return input; });
  EXPECT_EQ(type, EdgeAtom::Type::PRUNING_BFS);
}

}  // namespace
