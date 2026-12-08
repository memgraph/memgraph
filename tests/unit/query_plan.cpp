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

#include "query_plan_checker.hpp"

#include <unistd.h>
#include <cmath>
#include <filesystem>
#include <iostream>
#include <list>
#include <memory>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <tuple>
#include <typeinfo>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <numeric>
#include "flags/run_time_configurable.hpp"
#include "prefetch_properties_flag_guard.hpp"
#include "query/exceptions.hpp"
#include "query/frontend/ast/ast.hpp"
#include "query/frontend/semantic/symbol_generator.hpp"
#include "query/frontend/semantic/symbol_table.hpp"
#include "query/plan/operator.hpp"

#include "query/plan/planner.hpp"
#include "query/plan/read_write_type_checker.hpp"
#include "query/plan/rewrite/balanced_union.hpp"
#include "query/plan/rewrite/prefetch_properties.hpp"
#include "query/plan/used_index_checker.hpp"

#include "query_common.hpp"
#include "utils/bound.hpp"
#include "utils/on_scope_exit.hpp"
#include "utils/settings.hpp"

// NOLINTNEXTLINE (cppcoreguidelines-avoid-non-const-global-variables)
DECLARE_bool(query_cache_properties);

namespace memgraph::query {
::std::ostream &operator<<(::std::ostream &os, const Symbol &sym) {
  return os << "Symbol{\"" << sym.name() << "\" [" << sym.position() << "] " << Symbol::TypeToString(sym.type()) << "}";
}
}  // namespace memgraph::query

using namespace memgraph::query::plan;
using memgraph::query::AstStorage;
using memgraph::query::CypherUnion;
using memgraph::query::EdgeAtom;
using memgraph::query::LabelsTest;
using memgraph::query::SingleQuery;
using memgraph::query::Symbol;
using memgraph::query::SymbolTable;
using Type = memgraph::query::EdgeAtom::Type;
using Direction = memgraph::query::EdgeAtom::Direction;
using Bound = memgraph::utils::Bound<memgraph::query::Expression *>;
namespace ms = memgraph::storage;

namespace {

/// Walks down the single-input chain from @p root and returns the first operator of type TOp, or nullptr.
template <class TOp>
TOp *FindOpOfType(memgraph::query::plan::LogicalOperator *root) {
  for (auto *op = root; op != nullptr;) {
    if (auto *found = dynamic_cast<TOp *>(op)) return found;
    if (!op->HasSingleInput()) return nullptr;
    op = op->input().get();
  }
  return nullptr;
}

class Planner {
 public:
  template <class TDbAccessor>
  Planner(QueryParts query_parts, PlanningContext<TDbAccessor> context,
          const std::vector<memgraph::query::IndexHint> &index_hints) {
    memgraph::query::Parameters parameters;
    PostProcessor post_processor(parameters, index_hints, context.db);
    plan_ = MakeLogicalPlanForSingleQuery<RuleBasedPlanner>(query_parts, &context);
    plan_ = post_processor.Rewrite(std::move(plan_), &context);
  }

  auto &plan() { return *plan_; }

 private:
  std::unique_ptr<LogicalOperator> plan_;
};

template <class... TChecker>
auto CheckPlan(LogicalOperator &plan, const SymbolTable &symbol_table, TChecker... checker) {
  std::list<BaseOpChecker *> checkers{&checker...};
  PlanChecker plan_checker(checkers, symbol_table);
  plan.Accept(plan_checker);
  EXPECT_TRUE(plan_checker.checkers_.empty());
}

template <class TPlanner, class... TChecker>
auto CheckPlan(memgraph::query::CypherQuery *query, AstStorage &storage, TChecker... checker) {
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  FakeDbAccessor dba;
  auto planner = MakePlanner<TPlanner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, checker...);
}

class TestPlanner : public ::testing::Test {
 public:
  AstStorage storage;

  // node:Label1 OR node:Label2, the label disjunction the OR-group tests put beside a seek.
  auto *OrLabelGroup(std::string const &node) {
    return OR(LABELS_TEST(IDENT(node), std::vector{this->storage.GetLabelIx("Label1")}),
              LABELS_TEST(IDENT(node), std::vector{this->storage.GetLabelIx("Label2")}));
  }

  // (node:Label1 OR node:Label2) AND node.prop = lit.
  auto *OrGroupBesideSeek(FakeDbAccessor &dba, std::string const &node, memgraph::storage::PropertyId prop,
                          memgraph::query::Expression *lit) {
    return AND(OrLabelGroup(node), EQ(PROPERTY_LOOKUP(dba, node, prop), lit));
  }

  // MATCH (n:Label3) WHERE (n:Label1 OR n:Label2) AND n.prop = lit RETURN n.
  auto *OrGroupBesideSeekQuery(FakeDbAccessor &dba, memgraph::storage::PropertyId prop,
                               memgraph::query::Expression *lit) {
    return QUERY(
        SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label3"))), WHERE(OrGroupBesideSeek(dba, "n", prop, lit)), RETURN("n")));
  }
};

// Counts for the expansion tests: seek 5 (fits the expand-to-existing maximum), Label3 scan 100, union 50 + 50.
void SetOrGroupExpansionCounts(FakeDbAccessor &dba, memgraph::storage::PropertyId prop) {
  dba.SetIndexCount(dba.Label("Label1"), 50);
  dba.SetIndexCount(dba.Label("Label2"), 50);
  dba.SetIndexCount(dba.Label("Label3"), 100);
  dba.SetIndexCount(dba.Label("Label3"), prop, 5);
}

using PlannerTypes = ::testing::Types<Planner>;

void DeleteListContent(std::list<BaseOpChecker *> *list) {
  for (BaseOpChecker *ptr : *list) {
    delete ptr;
  }
}

TEST_F(TestPlanner, MatchNodeReturn) {
  // Test MATCH (n) RETURN n
  FakeDbAccessor dba;
  auto *as_n = NEXPR("n", IDENT("n"));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(as_n)));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectProduce());
}

TEST_F(TestPlanner, CreateNodeReturn) {
  // Test CREATE (n) RETURN n AS n
  FakeDbAccessor dba;
  auto ident_n = IDENT("n");
  auto query = QUERY(SINGLE_QUERY(CREATE(PATTERN(NODE("n"))), RETURN(ident_n, AS("n"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto acc = ExpectAccumulate({symbol_table.at(*ident_n)});
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectCreateNode(), acc, ExpectProduce());
}

TEST_F(TestPlanner, CreateExpand) {
  // Test CREATE (n) -[r :rel1]-> (m)
  auto relationship = "relationship";
  auto *query = QUERY(SINGLE_QUERY(CREATE(PATTERN(NODE("n"), EDGE("r", Direction::OUT, {relationship}), NODE("m")))));
  CheckPlan<Planner>(query, storage, ExpectCreateNode(), ExpectCreateExpand(), ExpectEmptyResult());
}

TEST_F(TestPlanner, CreateMultipleNode) {
  // Test CREATE (n), (m)
  auto *query = QUERY(SINGLE_QUERY(CREATE(PATTERN(NODE("n")), PATTERN(NODE("m")))));
  CheckPlan<Planner>(query, storage, ExpectCreateNode(), ExpectCreateNode(), ExpectEmptyResult());
}

TEST_F(TestPlanner, CreateNodeExpandNode) {
  // Test CREATE (n) -[r :rel]-> (m), (l)
  auto relationship = "rel";
  auto *query = QUERY(SINGLE_QUERY(
      CREATE(PATTERN(NODE("n"), EDGE("r", Direction::OUT, {relationship}), NODE("m")), PATTERN(NODE("l")))));
  CheckPlan<Planner>(query, storage, ExpectCreateNode(), ExpectCreateExpand(), ExpectCreateNode(), ExpectEmptyResult());
}

TEST_F(TestPlanner, CreateNamedPattern) {
  // Test CREATE p = (n) -[r :rel]-> (m)
  auto relationship = "rel";
  auto *query =
      QUERY(SINGLE_QUERY(CREATE(NAMED_PATTERN("p", NODE("n"), EDGE("r", Direction::OUT, {relationship}), NODE("m")))));
  CheckPlan<Planner>(
      query, storage, ExpectCreateNode(), ExpectCreateExpand(), ExpectConstructNamedPath(), ExpectEmptyResult());
}

TEST_F(TestPlanner, MatchCreateExpand) {
  // Test MATCH (n) CREATE (n) -[r :rel1]-> (m)
  auto relationship = "relationship";
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   CREATE(PATTERN(NODE("n"), EDGE("r", Direction::OUT, {relationship}), NODE("m")))));
  CheckPlan<Planner>(query, storage, ExpectScanAll(), ExpectCreateExpand(), ExpectEmptyResult());
}

TEST_F(TestPlanner, MatchLabeledNodes) {
  // Test MATCH (n :label) RETURN n
  FakeDbAccessor dba;
  auto label = "label";
  auto *as_n = NEXPR("n", IDENT("n"));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", label))), RETURN(as_n)));
  {
    // Without created label index
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectProduce());
  }
  {
    // With created label index
    dba.SetIndexCount(dba.Label(label), 0);
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAllByLabel(), ExpectProduce());
  }
}

TEST_F(TestPlanner, MatchPathReturn) {
  // Test MATCH (n) -[r :relationship]- (m) RETURN n
  FakeDbAccessor dba;
  auto relationship = "relationship";
  auto *as_n = NEXPR("n", IDENT("n"));
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r", Direction::BOTH, {relationship}), NODE("m"))), RETURN(as_n)));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectExpand(), ExpectProduce());
}

TEST_F(TestPlanner, MatchNamedPatternReturn) {
  // Test MATCH p = (n) -[r :relationship]- (m) RETURN p
  FakeDbAccessor dba;
  auto relationship = "relationship";
  auto *as_p = NEXPR("p", IDENT("p"));
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(NAMED_PATTERN("p", NODE("n"), EDGE("r", Direction::BOTH, {relationship}), NODE("m"))), RETURN(as_p)));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectExpand(), ExpectConstructNamedPath(), ExpectProduce());
}

TEST_F(TestPlanner, MatchNamedPatternWithPredicateReturn) {
  // Test MATCH p = (n) -[r :relationship]- (m) WHERE 2 = p RETURN p
  FakeDbAccessor dba;
  auto relationship = "relationship";
  auto *as_p = NEXPR("p", IDENT("p"));
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(NAMED_PATTERN("p", NODE("n"), EDGE("r", Direction::BOTH, {relationship}), NODE("m"))),
                         WHERE(EQ(LITERAL(2), IDENT("p"))),
                         RETURN(as_p)));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectExpand(),
            ExpectConstructNamedPath(),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, OptionalMatchNamedPatternReturn) {
  // Test OPTIONAL MATCH p = (n) -[r]- (m) RETURN p
  FakeDbAccessor dba;
  auto node_n = NODE("n");
  auto edge = EDGE("r");
  auto node_m = NODE("m");
  auto pattern = NAMED_PATTERN("p", node_n, edge, node_m);
  auto as_p = AS("p");
  auto *query = QUERY(SINGLE_QUERY(OPTIONAL_MATCH(pattern), RETURN("p", as_p)));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto get_symbol = [&symbol_table](const auto *ast_node) { return symbol_table.at(*ast_node->identifier_); };
  std::vector<Symbol> optional_symbols{get_symbol(pattern), get_symbol(node_n), get_symbol(edge), get_symbol(node_m)};
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  std::list<BaseOpChecker *> optional{new ExpectScanAll(), new ExpectExpand(), new ExpectConstructNamedPath()};
  CheckPlan(planner.plan(), symbol_table, ExpectOptional(optional_symbols, optional), ExpectProduce());
  DeleteListContent(&optional);
}

TEST_F(TestPlanner, MatchWhereReturn) {
  // Test MATCH (n) WHERE n.property < 42 RETURN n
  FakeDbAccessor dba;
  auto property = dba.Property("property");
  auto *as_n = NEXPR("n", IDENT("n"));
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n"))), WHERE(LESS(PROPERTY_LOOKUP(dba, "n", property), LITERAL(42))), RETURN(as_n)));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, MatchDelete) {
  // Test MATCH (n) DELETE n
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), DELETE(IDENT("n"))));
  CheckPlan<Planner>(query, storage, ExpectScanAll(), ExpectDelete(), ExpectEmptyResult());
}

TEST_F(TestPlanner, MatchNodeSet) {
  // Test MATCH (n) SET n.prop = 42, n = n, n :label
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto label = "label";
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   SET(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(42)),
                                   SET("n", IDENT("n")),
                                   SET("n", {label})));
  CheckPlan<Planner>(query,
                     storage,
                     ExpectScanAll(),
                     ExpectSetProperty(),
                     ExpectSetProperties(),
                     ExpectSetLabels(),
                     ExpectEmptyResult());
}

TEST_F(TestPlanner, MatchRemove) {
  // Test MATCH (n) REMOVE n.prop REMOVE n :label
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto label = "label";
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), REMOVE(PROPERTY_LOOKUP(dba, "n", prop)), REMOVE("n", {label})));
  CheckPlan<Planner>(
      query, storage, ExpectScanAll(), ExpectRemoveProperty(), ExpectRemoveLabels(), ExpectEmptyResult());
}

TEST_F(TestPlanner, MatchMultiPattern) {
  // Test MATCH (n) -[r]- (m), (j) -[e]- (i) RETURN n
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")), PATTERN(NODE("j"), EDGE("e"), NODE("i"))), RETURN("n")));
  // We expect the expansions after the first to have a uniqueness filter in a
  // single MATCH clause.
  std::list<BaseOpChecker *> left_cartesian_ops{new ExpectScanAll(), new ExpectExpand()};
  std::list<BaseOpChecker *> right_cartesian_ops{new ExpectScanAll(), new ExpectExpand()};

  CheckPlan<Planner>(query,
                     storage,
                     ExpectCartesian(left_cartesian_ops, right_cartesian_ops),
                     ExpectEdgeUniquenessFilter(),
                     ExpectProduce());

  DeleteListContent(&left_cartesian_ops);
  DeleteListContent(&right_cartesian_ops);
}

namespace {
std::unordered_set<memgraph::query::Symbol> SymbolsIn(memgraph::query::Expression *expression,
                                                      const memgraph::query::SymbolTable &symbol_table) {
  memgraph::query::plan::UsedSymbolsCollector collector{symbol_table};
  expression->Accept(collector);
  return collector.symbols_;
}

void ExpectJoinConditionEvaluableOnItsBranches(const memgraph::query::plan::HashJoin &join,
                                               const memgraph::query::SymbolTable &symbol_table) {
  const std::unordered_set<memgraph::query::Symbol> left{join.left_symbols_.begin(), join.left_symbols_.end()};
  const std::unordered_set<memgraph::query::Symbol> right{join.right_symbols_.begin(), join.right_symbols_.end()};

  for (const auto &symbol : SymbolsIn(join.hash_join_condition_->expression1_, symbol_table)) {
    EXPECT_TRUE(left.contains(symbol)) << "build side reads " << symbol.name() << ", which the left branch does not "
                                       << "bind";
  }
  for (const auto &symbol : SymbolsIn(join.hash_join_condition_->expression2_, symbol_table)) {
    EXPECT_TRUE(right.contains(symbol)) << "probe side reads " << symbol.name() << ", which the right branch does not "
                                        << "bind";
  }
}
}  // namespace

TEST_F(TestPlanner, MatchMultiPatternWithHashJoin) {
  // Test MATCH (a:label)-[r1]->(b), (c:label)-[r2]->(d) WHERE c.id = a.id return a, b, c, d;
  FakeDbAccessor dba;
  const auto label_name = "label";
  const auto property = PROPERTY_PAIR(dba, "id");

  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("a", label_name), EDGE("r1"), NODE("b")),
                         PATTERN(NODE("c", label_name), EDGE("r2"), NODE("d"))),
                   WHERE(EQ(PROPERTY_LOOKUP(dba, "c", property.second), PROPERTY_LOOKUP(dba, "a", property.second))),
                   RETURN("a", "b", "c", "d")));

  std::list<BaseOpChecker *> left_indexed_join_ops{new ExpectScanAll(), new ExpectFilter(), new ExpectExpand()};
  std::list<BaseOpChecker *> right_indexed_join_ops{new ExpectScanAll(), new ExpectFilter(), new ExpectExpand()};

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectHashJoin(left_indexed_join_ops, right_indexed_join_ops),
            ExpectEdgeUniquenessFilter(),
            ExpectProduce());
  ExpectJoinConditionEvaluableOnItsBranches(*FindOpOfType<HashJoin>(&planner.plan()), symbol_table);

  DeleteListContent(&left_indexed_join_ops);
  DeleteListContent(&right_indexed_join_ops);
}

TEST_F(TestPlanner, MatchMultiPatternWithAsymmetricHashJoin) {
  // Test MATCH (a:label)-[r1]->(b), (c:label)-[r2]->(d) WHERE c.id = a.id2 return a, b, c, d;
  FakeDbAccessor dba;
  const auto label_name = "label";
  const auto property_1 = PROPERTY_PAIR(dba, "id");
  const auto property_2 = PROPERTY_PAIR(dba, "id2");

  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("a", label_name), EDGE("r1"), NODE("b")),
            PATTERN(NODE("c", label_name), EDGE("r2"), NODE("d"))),
      WHERE(EQ(PROPERTY_LOOKUP(dba, "c", property_1.second), PROPERTY_LOOKUP(dba, "a", property_2.second))),
      RETURN("a", "b", "c", "d")));

  std::list<BaseOpChecker *> left_indexed_join_ops{new ExpectScanAll(), new ExpectFilter(), new ExpectExpand()};
  std::list<BaseOpChecker *> right_indexed_join_ops{new ExpectScanAll(), new ExpectFilter(), new ExpectExpand()};

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectHashJoin(left_indexed_join_ops, right_indexed_join_ops),
            ExpectEdgeUniquenessFilter(),
            ExpectProduce());
  ExpectJoinConditionEvaluableOnItsBranches(*FindOpOfType<HashJoin>(&planner.plan()), symbol_table);

  DeleteListContent(&left_indexed_join_ops);
  DeleteListContent(&right_indexed_join_ops);
}

TEST_F(TestPlanner, MatchMultiPatternEqualityWithinOnePatternIsNotAJoin) {
  // Test MATCH (x:label) MATCH (a)-[r]->(b) WHERE a.id = b.id RETURN a
  // Both sides of the equality come from the second pattern, so it constrains that pattern alone and the two
  // patterns remain a cartesian product.
  FakeDbAccessor dba;
  const auto property = PROPERTY_PAIR(dba, "id");

  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("x", "label"))),
                   MATCH(PATTERN(NODE("a"), EDGE("r"), NODE("b"))),
                   WHERE(EQ(PROPERTY_LOOKUP(dba, "a", property.second), PROPERTY_LOOKUP(dba, "b", property.second))),
                   RETURN("a")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  EXPECT_EQ(FindOpOfType<HashJoin>(&planner.plan()), nullptr);
  EXPECT_NE(FindOpOfType<Cartesian>(&planner.plan()), nullptr);
}

TEST_F(TestPlanner, MatchMultiPatternJoinsOnTheEqualityThatSpansThePatterns) {
  // Test MATCH (x:label) MATCH (a)-[r]->(b) WHERE a.id = b.id AND a.id = x.id RETURN a
  // The equality spanning both patterns is a join condition, and the one confined to the second pattern does
  // not cost us that join.
  FakeDbAccessor dba;
  const auto property = PROPERTY_PAIR(dba, "id");

  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("x", "label"))),
      MATCH(PATTERN(NODE("a"), EDGE("r"), NODE("b"))),
      WHERE(AND(EQ(PROPERTY_LOOKUP(dba, "a", property.second), PROPERTY_LOOKUP(dba, "b", property.second)),
                EQ(PROPERTY_LOOKUP(dba, "a", property.second), PROPERTY_LOOKUP(dba, "x", property.second)))),
      RETURN("a")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *join = FindOpOfType<HashJoin>(&planner.plan());
  ASSERT_NE(join, nullptr);
  ExpectJoinConditionEvaluableOnItsBranches(*join, symbol_table);
}

TEST_F(TestPlanner, MatchMultiPatternWithIndexJoin) {
  // Test MATCH (a:label)-[r1]->(b), (c:label)-[r2]->(d) WHERE c.id = a.id return a, b, c, d;
  FakeDbAccessor dba;
  const auto label_name = "label";
  const auto label = dba.Label(label_name);
  const auto property = PROPERTY_PAIR(dba, "id");
  dba.SetIndexCount(label, 1);
  dba.SetIndexCount(label, property.second, 1);

  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("a", label_name), EDGE("r1"), NODE("b")),
                         PATTERN(NODE("c", label_name), EDGE("r2"), NODE("d"))),
                   WHERE(EQ(PROPERTY_LOOKUP(dba, "c", property.second), PROPERTY_LOOKUP(dba, "a", property.second))),
                   RETURN("a", "b", "c", "d")));

  auto c_prop = PROPERTY_LOOKUP(dba, "c", property);
  std::list<BaseOpChecker *> left_indexed_join_ops{new ExpectScanAllByLabel(), new ExpectExpand()};
  std::list<BaseOpChecker *> right_indexed_join_ops{
      new ExpectScanAllByLabelProperties(
          label, std::vector{ms::PropertyPath{property.second}}, {ExpressionRange::Equal(c_prop)}),
      new ExpectExpand()};

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectIndexedJoin(left_indexed_join_ops, right_indexed_join_ops),
            ExpectEdgeUniquenessFilter(),
            ExpectProduce());

  DeleteListContent(&left_indexed_join_ops);
  DeleteListContent(&right_indexed_join_ops);
}

TEST_F(TestPlanner, MatchMultiPatternSameStart) {
  // Test MATCH (n), (n) -[e]- (m) RETURN n
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n")), PATTERN(NODE("n"), EDGE("e"), NODE("m"))), RETURN("n")));
  // We expect the second pattern to generate only an Expand, since another
  // ScanAll would be redundant.
  CheckPlan<Planner>(query, storage, ExpectScanAll(), ExpectExpand(), ExpectProduce());
}

TEST_F(TestPlanner, MatchMultiPatternSameExpandStart) {
  // Test MATCH (n) -[r]- (m), (m) -[e]- (l) RETURN n
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")), PATTERN(NODE("m"), EDGE("e"), NODE("l"))), RETURN("n")));
  // We expect the second pattern to generate only an Expand. Another
  // ScanAll would be redundant, as it would generate the nodes obtained from
  // expansion. Additionally, a uniqueness filter is expected.
  CheckPlan<Planner>(
      query, storage, ExpectScanAll(), ExpectExpand(), ExpectExpand(), ExpectEdgeUniquenessFilter(), ExpectProduce());
}

TEST_F(TestPlanner, MultiMatch) {
  // Test MATCH (n) -[r]- (m) MATCH (j) -[e]- (i) -[f]- (h) RETURN n
  FakeDbAccessor dba;
  auto *node_n = NODE("n");
  auto *edge_r = EDGE("r");
  auto *node_m = NODE("m");
  auto *node_j = NODE("j");
  auto *edge_e = EDGE("e");
  auto *node_i = NODE("i");
  auto *edge_f = EDGE("f");
  auto *node_h = NODE("h");
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(node_n, edge_r, node_m)), MATCH(PATTERN(node_j, edge_e, node_i, edge_f, node_h)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  // Multiple MATCH clauses form a Cartesian product, so the uniqueness should
  // not cross MATCH boundaries.
  std::list<BaseOpChecker *> left_cartesian_ops{new ExpectScanAll(), new ExpectExpand()};
  std::list<BaseOpChecker *> right_cartesian_ops{
      new ExpectScanAll(), new ExpectExpand(), new ExpectExpand(), new ExpectEdgeUniquenessFilter()};
  CheckPlan(planner.plan(), symbol_table, ExpectCartesian(left_cartesian_ops, right_cartesian_ops), ExpectProduce());

  DeleteListContent(&left_cartesian_ops);
  DeleteListContent(&right_cartesian_ops);
}

TEST_F(TestPlanner, MultiMatchSameStart) {
  // Test MATCH (n) MATCH (n) -[r]- (m) RETURN n
  FakeDbAccessor dba;
  auto *as_n = NEXPR("n", IDENT("n"));
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"))), RETURN(as_n)));
  // Similar to MatchMultiPatternSameStart, we expect only Expand from second
  // MATCH clause.
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectExpand(), ExpectProduce());
}

TEST_F(TestPlanner, MatchWithReturn) {
  // Test MATCH (old) WITH old AS new RETURN new
  FakeDbAccessor dba;
  auto *as_new = NEXPR("new", IDENT("new"));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("old"))), WITH("old", AS("new")), RETURN(as_new)));
  // No accumulation since we only do reads.
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectProduce(), ExpectProduce());
}

TEST_F(TestPlanner, MatchWithWhereReturn) {
  // Test MATCH (old) WITH old AS new WHERE new.prop < 42 RETURN new
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto *as_new = NEXPR("new", IDENT("new"));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("old"))),
                                   WITH("old", AS("new")),
                                   WHERE(LESS(PROPERTY_LOOKUP(dba, "new", prop), LITERAL(42))),
                                   RETURN(as_new)));
  // No accumulation since we only do reads.
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectProduce(), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, CreateMultiExpand) {
  // Test CREATE (n) -[r :r]-> (m), (n) - [p :p]-> (l)
  auto r = "r";
  auto p = "p";
  auto *query = QUERY(SINGLE_QUERY(CREATE(PATTERN(NODE("n"), EDGE("r", Direction::OUT, {r}), NODE("m")),
                                          PATTERN(NODE("n"), EDGE("p", Direction::OUT, {p}), NODE("l")))));
  CheckPlan<Planner>(
      query, storage, ExpectCreateNode(), ExpectCreateExpand(), ExpectCreateExpand(), ExpectEmptyResult());
}

TEST_F(TestPlanner, MatchWithSumWhereReturn) {
  // Test MATCH (n) WITH SUM(n.prop) + 42 AS sum WHERE sum < 42
  //      RETURN sum AS result
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto sum = SUM(PROPERTY_LOOKUP(dba, "n", prop), false);
  auto literal = LITERAL(42);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WITH(ADD(sum, literal), AS("sum")),
                                   WHERE(LESS(IDENT("sum"), LITERAL(42))),
                                   RETURN("sum", AS("result"))));
  auto aggr = ExpectAggregate({sum}, {literal});
  CheckPlan<Planner>(query, storage, ExpectScanAll(), aggr, ExpectProduce(), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, MatchReturnSum) {
  // Test MATCH (n) RETURN SUM(n.prop1) AS sum, n.prop2 AS group
  FakeDbAccessor dba;
  auto prop1 = dba.Property("prop1");
  auto prop2 = dba.Property("prop2");
  auto sum = SUM(PROPERTY_LOOKUP(dba, "n", prop1), false);
  auto n_prop2 = PROPERTY_LOOKUP(dba, "n", prop2);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(sum, AS("sum"), n_prop2, AS("group"))));
  auto aggr = ExpectAggregate({sum}, {n_prop2});
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), aggr, ExpectProduce());
}

TEST_F(TestPlanner, CreateWithSum) {
  // Test CREATE (n) WITH SUM(n.prop) AS sum
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto ident_n = IDENT("n");
  auto n_prop = PROPERTY_LOOKUP(dba, ident_n, prop);
  auto sum = SUM(n_prop, false);
  auto query = QUERY(SINGLE_QUERY(CREATE(PATTERN(NODE("n"))), WITH(sum, AS("sum"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto acc = ExpectAccumulate({symbol_table.at(*ident_n)});
  auto aggr = ExpectAggregate({sum}, {});
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  // We expect both the accumulation and aggregation because the part before
  // WITH updates the database.
  CheckPlan(planner.plan(), symbol_table, ExpectCreateNode(), acc, aggr, ExpectProduce());
}

TEST_F(TestPlanner, MatchWithSumWithDistinctWhereReturn) {
  // Test MATCH (n) WITH SUM(DISTINCT n.prop) + 42 AS sum WHERE sum < 42
  //      RETURN sum AS result
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto sum = SUM(PROPERTY_LOOKUP(dba, "n", prop), true);
  auto literal = LITERAL(42);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WITH(ADD(sum, literal), AS("sum")),
                                   WHERE(LESS(IDENT("sum"), LITERAL(42))),
                                   RETURN("sum", AS("result"))));
  auto aggr = ExpectAggregate({sum}, {literal});
  CheckPlan<Planner>(query, storage, ExpectScanAll(), aggr, ExpectProduce(), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, MatchReturnSumWithDistinct) {
  // Test MATCH (n) RETURN SUM(DISTINCT n.prop1) AS sum, n.prop2 AS group
  FakeDbAccessor dba;
  auto prop1 = dba.Property("prop1");
  auto prop2 = dba.Property("prop2");
  auto sum = SUM(PROPERTY_LOOKUP(dba, "n", prop1), true);
  auto n_prop2 = PROPERTY_LOOKUP(dba, "n", prop2);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(sum, AS("sum"), n_prop2, AS("group"))));
  auto aggr = ExpectAggregate({sum}, {n_prop2});
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), aggr, ExpectProduce());
}

TEST_F(TestPlanner, CreateWithSumWithDistinct) {
  // Test CREATE (n) WITH SUM(DISTINCT n.prop) AS sum
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto ident_n = IDENT("n");
  auto n_prop = PROPERTY_LOOKUP(dba, ident_n, prop);
  auto sum = SUM(n_prop, true);
  auto query = QUERY(SINGLE_QUERY(CREATE(PATTERN(NODE("n"))), WITH(sum, AS("sum"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto acc = ExpectAccumulate({symbol_table.at(*ident_n)});
  auto aggr = ExpectAggregate({sum}, {});
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  // We expect both the accumulation and aggregation because the part before
  // WITH updates the database.
  CheckPlan(planner.plan(), symbol_table, ExpectCreateNode(), acc, aggr, ExpectProduce());
}

// An aggregation inside a CASE plans like one inside any other expression: the Aggregate writes it into its own
// symbol and the Produce evaluates the CASE against the post-aggregate frame.
TEST_F(TestPlanner, MatchReturnCaseWithAggregationAndImplicitGroupingKey) {
  // Test MATCH (n) RETURN CASE WHEN n.prop THEN COUNT(n) ELSE 0 END AS c
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto count = COUNT(IDENT("n"), false);
  auto n_prop = PROPERTY_LOOKUP(dba, "n", prop);
  auto *case_expr = storage.template Create<memgraph::query::IfOperator>(n_prop, count, LITERAL(0));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(case_expr, AS("c"))));
  // The condition does not aggregate and names `n`, so it is evaluated once per group and becomes the key.
  auto aggr = ExpectAggregate({count}, {n_prop});
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), aggr, ExpectProduce());
}

// Every arm of a simple CASE compares against the same test node, so the return body reaches an aggregation in the
// test once per arm. A query the parse cache clones arrives as a tree; one that is not cacheable keeps the shared
// node. Either way the Aggregate holds one element for the one aggregation written.
TEST_F(TestPlanner, MatchReturnSimpleCaseOnAggregationSharingOneTest) {
  // Test MATCH (n) RETURN CASE COUNT(n) WHEN 1 THEN 'a' WHEN 2 THEN 'b' ELSE 'c' END AS c
  FakeDbAccessor dba;
  auto count = COUNT(IDENT("n"), false);
  auto *first_arm =
      storage.template Create<memgraph::query::IfOperator>(EQ(count, LITERAL(1)), LITERAL("a"), LITERAL("c"));
  auto *case_expr =
      storage.template Create<memgraph::query::IfOperator>(EQ(count, LITERAL(2)), LITERAL("b"), first_arm);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(case_expr, AS("c"))));
  // Every arm holds a literal, so nothing is row-dependent and the aggregation groups over the whole input.
  auto aggr = ExpectAggregate({count}, {});
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), aggr, ExpectProduce());
}

TEST_F(TestPlanner, MatchWithCreate) {
  // Test MATCH (n) WITH n AS a CREATE (a) -[r :r]-> (b)
  auto r_type = "r";
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WITH("n", AS("a")),
                                   CREATE(PATTERN(NODE("a"), EDGE("r", Direction::OUT, {r_type}), NODE("b")))));
  CheckPlan<Planner>(query, storage, ExpectScanAll(), ExpectProduce(), ExpectCreateExpand(), ExpectEmptyResult());
}

TEST_F(TestPlanner, MatchReturnSkipLimit) {
  // Test MATCH (n) RETURN n SKIP 2 LIMIT 1
  FakeDbAccessor dba;
  auto *as_n = NEXPR("n", IDENT("n"));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(as_n, SKIP(LITERAL(2)), LIMIT(LITERAL(1)))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectProduce(), ExpectSkip(), ExpectLimit());
}

TEST_F(TestPlanner, CreateWithSkipReturnLimit) {
  // Test CREATE (n) WITH n AS m SKIP 2 RETURN m LIMIT 1
  FakeDbAccessor dba;
  auto ident_n = IDENT("n");
  auto query = QUERY(SINGLE_QUERY(
      CREATE(PATTERN(NODE("n"))), WITH(ident_n, AS("m"), SKIP(LITERAL(2))), RETURN("m", LIMIT(LITERAL(1)))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto acc = ExpectAccumulate({symbol_table.at(*ident_n)});
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  // Since we have a write query, we need to have Accumulate. This is a bit
  // different than Neo4j 3.0, which optimizes WITH followed by RETURN as a
  // single RETURN clause and then moves Skip and Limit before Accumulate.
  // This causes different behaviour. A newer version of Neo4j does the same
  // thing as us here (but who knows if they change it again).
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectCreateNode(),
            acc,
            ExpectProduce(),
            ExpectSkip(),
            ExpectProduce(),
            ExpectLimit());
}

TEST_F(TestPlanner, CreateReturnSumSkipLimit) {
  // Test CREATE (n) RETURN SUM(n.prop) AS s SKIP 2 LIMIT 1
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto ident_n = IDENT("n");
  auto n_prop = PROPERTY_LOOKUP(dba, ident_n, prop);
  auto sum = SUM(n_prop, false);
  auto query =
      QUERY(SINGLE_QUERY(CREATE(PATTERN(NODE("n"))), RETURN(sum, AS("s"), SKIP(LITERAL(2)), LIMIT(LITERAL(1)))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto acc = ExpectAccumulate({symbol_table.at(*ident_n)});
  auto aggr = ExpectAggregate({sum}, {});
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectCreateNode(), acc, aggr, ExpectProduce(), ExpectSkip(), ExpectLimit());
}

TEST_F(TestPlanner, CreateReturnSumWithDistinctSkipLimit) {
  // Test CREATE (n) RETURN SUM(n.prop) AS s SKIP 2 LIMIT 1
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto ident_n = IDENT("n");
  auto n_prop = PROPERTY_LOOKUP(dba, ident_n, prop);
  auto sum = SUM(n_prop, true);
  auto query =
      QUERY(SINGLE_QUERY(CREATE(PATTERN(NODE("n"))), RETURN(sum, AS("s"), SKIP(LITERAL(2)), LIMIT(LITERAL(1)))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto acc = ExpectAccumulate({symbol_table.at(*ident_n)});
  auto aggr = ExpectAggregate({sum}, {});
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectCreateNode(), acc, aggr, ExpectProduce(), ExpectSkip(), ExpectLimit());
}

TEST_F(TestPlanner, MatchReturnOrderBy) {
  // Test MATCH (n) RETURN n AS m ORDER BY n.prop
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto *as_m = NEXPR("m", IDENT("n"));
  auto *node_n = NODE("n");
  auto ret = RETURN(as_m, ORDER_BY(PROPERTY_LOOKUP(dba, "n", prop)));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(node_n)), ret));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectProduce(), ExpectOrderBy());
}

TEST_F(TestPlanner, OrderByLimitSinkBelowProduce) {
  // Test MATCH (n) RETURN n.a AS a ORDER BY n.b LIMIT 10
  FakeDbAccessor dba;
  auto a = dba.Property("a");
  auto b = dba.Property("b");
  auto *node_n = NODE("n");
  auto ret = RETURN(PROPERTY_LOOKUP(dba, "n", a), AS("a"), ORDER_BY(PROPERTY_LOOKUP(dba, "n", b)), LIMIT(LITERAL(10)));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(node_n)), ret));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectOrderBy(), ExpectLimit(), ExpectProduce());
}

TEST_F(TestPlanner, OrderByOnProjectedAliasStaysAboveProduce) {
  // Test MATCH (n) RETURN n.a AS a ORDER BY a LIMIT 10
  // The sort key is the projected alias, which only exists once Produce has run.
  FakeDbAccessor dba;
  auto a = dba.Property("a");
  auto *node_n = NODE("n");
  auto *as_a = NEXPR("a", PROPERTY_LOOKUP(dba, "n", a));
  auto *ident_a = IDENT("a");
  auto ret = RETURN(as_a, ORDER_BY(ident_a), LIMIT(LITERAL(10)));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(node_n)), ret));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectProduce(), ExpectOrderBy(), ExpectLimit());
}

TEST_F(TestPlanner, OrderByWithoutLimitStaysAboveProduce) {
  // Test MATCH (n) RETURN n.a AS a ORDER BY n.b
  FakeDbAccessor dba;
  auto a = dba.Property("a");
  auto b = dba.Property("b");
  auto *node_n = NODE("n");
  auto ret = RETURN(PROPERTY_LOOKUP(dba, "n", a), AS("a"), ORDER_BY(PROPERTY_LOOKUP(dba, "n", b)));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(node_n)), ret));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectProduce(), ExpectOrderBy());
}

TEST_F(TestPlanner, OrderByLimitWithDistinctStaysAboveProduce) {
  // Test MATCH (n) RETURN DISTINCT n.a AS a ORDER BY n.b LIMIT 10
  FakeDbAccessor dba;
  auto a = dba.Property("a");
  auto b = dba.Property("b");
  auto *node_n = NODE("n");
  auto ret = RETURN_DISTINCT(
      PROPERTY_LOOKUP(dba, "n", a), AS("a"), ORDER_BY(PROPERTY_LOOKUP(dba, "n", b)), LIMIT(LITERAL(10)));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(node_n)), ret));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(
      planner.plan(), symbol_table, ExpectScanAll(), ExpectProduce(), ExpectDistinct(), ExpectOrderBy(), ExpectLimit());
}

TEST_F(TestPlanner, SunkOrderByRestoresEverythingTheProjectionReads) {
  // Test MATCH (n) RETURN n.a AS a, n.b AS b ORDER BY n.c LIMIT 10
  // Asserts the coverage rather than the operator order: an omission reads as Null and the row
  // comes back wrong rather than the query failing.
  FakeDbAccessor dba;
  auto a = dba.Property("a");
  auto b = dba.Property("b");
  auto c = dba.Property("c");
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   RETURN(PROPERTY_LOOKUP(dba, "n", a),
                                          AS("a"),
                                          PROPERTY_LOOKUP(dba, "n", b),
                                          AS("b"),
                                          ORDER_BY(PROPERTY_LOOKUP(dba, "n", c)),
                                          LIMIT(LITERAL(10)))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  auto &plan = planner.plan();

  auto *order_by = FindOpOfType<OrderBy>(&plan);
  ASSERT_NE(order_by, nullptr) << "expected an OrderBy";
  auto *produce = dynamic_cast<Produce *>(&plan);
  ASSERT_NE(produce, nullptr) << "expected the projection to have sunk above the Limit";

  // What has to survive the restore is what runs above the OrderBy and reads a symbol it did not
  // make itself. The projection is one such reader. The pass is another: it sits between
  // the two, so the slots it fills need no restoring, but the record it reads them from does.
  // An omission does not fail the query, it reads as Null and the row comes back wrong.
  auto required = std::vector<memgraph::query::Symbol>{};
  auto made_in_between = std::vector<memgraph::query::Symbol>{};
  for (auto const *op = produce->input().get(); op != nullptr && op != order_by;) {
    if (auto const *pass = dynamic_cast<PrefetchProperties const *>(op)) {
      for (auto const &of_one_record : pass->per_record_) {
        required.push_back(of_one_record.input_symbol());
        for (auto const &prefetched : of_one_record.properties()) made_in_between.push_back(prefetched.output_symbol);
      }
    }
    op = op->HasSingleInput() ? op->input().get() : nullptr;
  }

  memgraph::query::plan::UsedSymbolsCollector collector(symbol_table);
  for (auto *named_expression : produce->named_expressions_) named_expression->Accept(collector);
  for (auto const &read : collector.symbols_) {
    if (std::ranges::contains(made_in_between, read)) continue;
    required.push_back(read);
  }

  ASSERT_FALSE(required.empty()) << "nothing above the OrderBy reads anything, so this asserts nothing";
  for (auto const &read : required) {
    EXPECT_TRUE(std::ranges::contains(order_by->output_symbols_, read))
        << "the plan above the OrderBy reads " << read.name() << ", which the OrderBy does not restore";
  }
}

TEST_F(TestPlanner, OrderByLimitReturningAVariableStaysAboveProduce) {
  // Test MATCH (n) RETURN n ORDER BY n.b LIMIT 10
  // `RETURN n` means `RETURN n AS n`, and the alias has its own frame slot, so the sort key reads a
  // slot nothing fills until the projection runs. Sinking the sort would be correct here, but only
  // once the sort key points at the source symbol rather than the alias.
  FakeDbAccessor dba;
  auto b = dba.Property("b");
  auto *as_n = NEXPR("n", IDENT("n"));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   RETURN(as_n, ORDER_BY(PROPERTY_LOOKUP(dba, "n", b)), LIMIT(LITERAL(10)))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectProduce(), ExpectOrderBy(), ExpectLimit());
}

TEST_F(TestPlanner, OrderByLimitOnShadowedVariableStaysAboveProduce) {
  // Test MATCH (n) RETURN n.prop AS n ORDER BY n LIMIT 10
  // openCypher 9, ORDER BY scope: "When the projection clause shadows already existing variables,
  // only the new variables are available." The sort key is the projected property, not the node it
  // was read from, so the sort cannot run before the projection that computes it.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto *as_n = NEXPR("n", PROPERTY_LOOKUP(dba, "n", prop));
  auto *ident_n = IDENT("n");
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(as_n, ORDER_BY(ident_n), LIMIT(LITERAL(10)))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectProduce(), ExpectOrderBy(), ExpectLimit());
}

TEST_F(TestPlanner, OrderByLimitWithAggregationStaysAboveProduce) {
  // Test MATCH (n) RETURN n.prop1 AS a, sum(n.prop2) AS s ORDER BY 1 LIMIT 10
  // A constant sort key names no symbol, so only the aggregate itself can refuse here.
  FakeDbAccessor dba;
  auto prop1 = dba.Property("prop1");
  auto prop2 = dba.Property("prop2");
  auto sum = SUM(PROPERTY_LOOKUP(dba, "n", prop2), false);
  auto *group = PROPERTY_LOOKUP(dba, "n", prop1);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   RETURN(group, AS("a"), sum, AS("s"), ORDER_BY(LITERAL(1)), LIMIT(LITERAL(10)))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  auto &plan = planner.plan();

  EXPECT_EQ(dynamic_cast<Produce *>(&plan), nullptr)
      << "the projection sank above the Limit, leaving the aggregate that feeds it below the sort";
}

TEST_F(TestPlanner, OrderByLimitWithAnyProjectedBranchStaysAboveProduce) {
  // Test MATCH (n) RETURN EXISTS { MATCH (n)-[r]->(m) } AS e ORDER BY n.prop LIMIT 10
  // A projection reading a planned branch stays above it, whatever the sort keys allow.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto *exists_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")))));
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n"))),
      RETURN(
          EXISTS_SUBQUERY(exists_subquery), AS("e"), ORDER_BY(PROPERTY_LOOKUP(dba, "n", prop)), LIMIT(LITERAL(10)))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  auto &plan = planner.plan();

  EXPECT_EQ(dynamic_cast<Produce *>(&plan), nullptr)
      << "the projection sank above the Limit, leaving the branch that feeds it below the sort";
}

TEST_F(TestPlanner, OrderByLimitWithProjectedPatternComprehensionStaysAboveProduce) {
  // Test MATCH (n) RETURN [(n)-[]-(m) | 1] AS c ORDER BY n.prop LIMIT 10
  // The same rule where the branch is a pattern comprehension and the sort key would otherwise
  // allow the sink: the sort keys read only `n`.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("n"), EDGE("anon1", EdgeAtom::Direction::BOTH), NODE("m")), nullptr, LITERAL(1));
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                         RETURN(pattern_comp, AS("c"), ORDER_BY(PROPERTY_LOOKUP(dba, "n", prop)), LIMIT(LITERAL(10)))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  auto &plan = planner.plan();

  auto *order_by = FindOpOfType<OrderBy>(&plan);
  ASSERT_NE(order_by, nullptr) << "expected an OrderBy";
  EXPECT_NE(dynamic_cast<Produce *>(order_by->input_.get()), nullptr)
      << "OrderBy sank below the Produce that reads the pattern comprehension";
}

TEST_F(TestPlanner, CreateWithOrderByWhere) {
  // Test CREATE (n) -[r :r]-> (m)
  //      WITH n AS new ORDER BY new.prop, r.prop WHERE m.prop < 42
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto r_type = "r";
  auto ident_n = IDENT("n");
  auto ident_r = IDENT("r");
  auto ident_m = IDENT("m");
  auto new_prop = PROPERTY_LOOKUP(dba, "new", prop);
  auto r_prop = PROPERTY_LOOKUP(dba, ident_r, prop);
  auto m_prop = PROPERTY_LOOKUP(dba, ident_m, prop);
  auto query = QUERY(SINGLE_QUERY(CREATE(PATTERN(NODE("n"), EDGE("r", Direction::OUT, {r_type}), NODE("m"))),
                                  WITH(ident_n, AS("new"), ORDER_BY(new_prop, r_prop)),
                                  WHERE(LESS(m_prop, LITERAL(42)))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  // Since this is a write query, we expect to accumulate to old used symbols.
  auto acc = ExpectAccumulate({
      symbol_table.at(*ident_n),  // `n` in WITH
      symbol_table.at(*ident_r),  // `r` in ORDER BY
      symbol_table.at(*ident_m),  // `m` in WHERE
  });
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectCreateNode(),
            ExpectCreateExpand(),
            acc,
            ExpectProduce(),
            ExpectOrderBy(),
            ExpectFilter(),
            ExpectEmptyResult());
}

TEST_F(TestPlanner, ReturnAddSumCountOrderBy) {
  // Test RETURN SUM(1) + COUNT(2) AS result ORDER BY result
  auto sum = SUM(LITERAL(1), false);
  auto count = COUNT(LITERAL(2), false);
  auto *query = QUERY(SINGLE_QUERY(RETURN(ADD(sum, count), AS("result"), ORDER_BY(IDENT("result")))));
  auto aggr = ExpectAggregate({sum, count}, {});
  CheckPlan<Planner>(query, storage, aggr, ExpectProduce(), ExpectOrderBy());
}

TEST_F(TestPlanner, ReturnAddSumCountWithDistinctOrderBy) {
  // Test RETURN SUM(1) + COUNT(2) AS result ORDER BY result
  auto sum = SUM(LITERAL(1), true);
  auto count = COUNT(LITERAL(2), true);
  auto *query = QUERY(SINGLE_QUERY(RETURN(ADD(sum, count), AS("result"), ORDER_BY(IDENT("result")))));
  auto aggr = ExpectAggregate({sum, count}, {});
  CheckPlan<Planner>(query, storage, aggr, ExpectProduce(), ExpectOrderBy());
}

TEST_F(TestPlanner, MatchMerge) {
  // Test MATCH (n) MERGE (n) -[r :r]- (m)
  //      ON MATCH SET n.prop = 42 ON CREATE SET m = n
  //      RETURN n AS n
  FakeDbAccessor dba;
  auto r_type = "r";
  auto prop = dba.Property("prop");
  auto ident_n = IDENT("n");
  auto query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                  MERGE(PATTERN(NODE("n"), EDGE("r", Direction::BOTH, {r_type}), NODE("m")),
                                        ON_MATCH(SET(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(42))),
                                        ON_CREATE(SET("m", IDENT("n")))),
                                  RETURN(ident_n, AS("n"))));
  std::list<BaseOpChecker *> on_match{new ExpectExpand(), new ExpectSetProperty()};
  std::list<BaseOpChecker *> on_create{new ExpectCreateExpand(), new ExpectSetProperties()};
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  // We expect Accumulate after Merge, because it is considered as a write.
  auto acc = ExpectAccumulate({symbol_table.at(*ident_n)});
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectMerge(on_match, on_create), acc, ExpectProduce());
  DeleteListContent(&on_match);
  DeleteListContent(&on_create);
}

TEST_F(TestPlanner, MatchOptionalMatchWhereReturn) {
  // Test MATCH (n) OPTIONAL MATCH (n) -[r]- (m) WHERE m.prop < 42 RETURN r
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   OPTIONAL_MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"))),
                                   WHERE(LESS(PROPERTY_LOOKUP(dba, "m", prop), LITERAL(42))),
                                   RETURN("r")));
  std::list<BaseOpChecker *> optional{new ExpectScanAll(), new ExpectExpand(), new ExpectFilter()};
  CheckPlan<Planner>(query, storage, ExpectScanAll(), ExpectOptional(optional), ExpectProduce());
  DeleteListContent(&optional);
}

TEST_F(TestPlanner, OptionalMatchThenMatch) {
  // OPTIONAL MATCH (n) MATCH (n)-[r]->(m) RETURN m: the MATCH expands on the optional's rows, above the Optional.
  auto *query = QUERY(SINGLE_QUERY(OPTIONAL_MATCH(PATTERN(NODE("n"))),
                                   MATCH(PATTERN(NODE("n"), EDGE("r", Direction::OUT), NODE("m"))),
                                   RETURN("m")));
  std::list<BaseOpChecker *> optional{new ExpectScanAll()};
  CheckPlan<Planner>(query, storage, ExpectOptional(optional), ExpectExpand(), ExpectProduce());
  DeleteListContent(&optional);
}

TEST_F(TestPlanner, MatchOptionalMatchNodePropertyWithIndex) {
  // Test MATCH (n:Label) OPTIONAL MATCH (m:Label) WHERE n.prop = m.prop RETURN n
  FakeDbAccessor dba;
  const auto label_name = "label";
  const auto label = dba.Label(label_name);
  const auto property = PROPERTY_PAIR(dba, "prop");
  dba.SetIndexCount(label, property.second, 0);

  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n", label_name))),
                   OPTIONAL_MATCH(PATTERN(NODE("m", label_name))),
                   WHERE(EQ(PROPERTY_LOOKUP(dba, "n", property.second), PROPERTY_LOOKUP(dba, "m", property.second))),
                   RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto m_prop = PROPERTY_LOOKUP(dba, "m", property);
  std::list<BaseOpChecker *> optional{new ExpectScanAllByLabelProperties(
      label, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(m_prop)})};

  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectOptional(optional), ExpectProduce());
  DeleteListContent(&optional);
}

TEST_F(TestPlanner, MatchUnwindReturn) {
  // Test MATCH (n) UNWIND [1,2,3] AS x RETURN n, x
  FakeDbAccessor dba;
  auto *as_n = NEXPR("n", IDENT("n"));
  auto *as_x = NEXPR("x", IDENT("x"));
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n"))), UNWIND(LIST(LITERAL(1), LITERAL(2), LITERAL(3)), AS("x")), RETURN(as_n, as_x)));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectUnwind(), ExpectProduce());
}

TEST_F(TestPlanner, PatternComprehensionInUnwind) {
  // Test UNWIND [()--() | 1] AS x RETURN x
  // This tests that pattern comprehensions in UNWIND expressions are handled correctly.
  // The pattern comprehension should be planned with RollUpApply before Unwind.
  //
  // Expected plan structure:
  //   Produce {x}
  //   Unwind
  //   RollUpApply
  //   |\
  //   | Produce {anon1}
  //   | Expand (anon1)-[anon2]-(anon3)
  //   | ScanAll (anon1)
  //   | Once
  //   Once

  auto *pattern_comp =
      PATTERN_COMPREHENSION(nullptr, PATTERN(NODE("anon1"), EDGE("anon2"), NODE("anon3")), nullptr, LITERAL(1));
  auto *query = QUERY(SINGLE_QUERY(UNWIND(pattern_comp, AS("x")), RETURN("x")));

  // Build the expected RollUpApply structure
  Checkers list_branch{ExpectOnce{}, ExpectScanAll{}, ExpectExpand{}, ExpectProduce{}};
  Checkers input{ExpectOnce{}};

  CheckPlan<Planner>(
      query, storage, ExpectRollUpApply{std::move(input), std::move(list_branch)}, ExpectUnwind{}, ExpectProduce{});
}

TEST_F(TestPlanner, PatternComprehensionInForeach) {
  // Test FOREACH (x IN [()--() | 1] | CREATE ())
  // This tests that pattern comprehensions in FOREACH list expressions are handled correctly.
  // The pattern comprehension should be planned with RollUpApply before Foreach.
  //
  // Expected plan structure:
  //   Foreach
  //   |\
  //   | CreateNode
  //   | Once
  //   RollUpApply
  //   |\
  //   | Produce {anon1}
  //   | Expand (anon1)-[anon2]-(anon3)
  //   | ScanAll (anon1)
  //   | Once
  //   Once

  FakeDbAccessor dba;
  auto *pattern_comp =
      PATTERN_COMPREHENSION(nullptr, PATTERN(NODE("anon1"), EDGE("anon2"), NODE("anon3")), nullptr, LITERAL(1));

  auto *foreach_clause = FOREACH(NEXPR("x", pattern_comp), {CREATE(PATTERN(NODE("m")))});

  auto *query = QUERY(SINGLE_QUERY(foreach_clause));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  // Verify the plan has the right structure by walking it
  // The plan should be: Once -> RollUpApply -> Foreach -> EmptyResult
  auto &plan = planner.plan();
  auto *empty_result = dynamic_cast<EmptyResult *>(&plan);
  ASSERT_NE(empty_result, nullptr) << "Root should be EmptyResult, got: " << typeid(plan).name();
  auto *foreach_op = dynamic_cast<Foreach *>(empty_result->input_.get());
  ASSERT_NE(foreach_op, nullptr);
  auto *rollup = dynamic_cast<RollUpApply *>(foreach_op->input_.get());
  ASSERT_NE(rollup, nullptr) << "RollUpApply should be before Foreach for pattern comprehension";
  auto *once = dynamic_cast<Once *>(rollup->input_.get());
  ASSERT_NE(once, nullptr);
}

TEST_F(TestPlanner, ReturnDistinctOrderBySkipLimit) {
  // Test RETURN DISTINCT 1 ORDER BY 1 SKIP 1 LIMIT 1
  auto *query = QUERY(
      SINGLE_QUERY(RETURN_DISTINCT(LITERAL(1), AS("1"), ORDER_BY(LITERAL(1)), SKIP(LITERAL(1)), LIMIT(LITERAL(1)))));
  CheckPlan<Planner>(query, storage, ExpectProduce(), ExpectDistinct(), ExpectOrderBy(), ExpectSkip(), ExpectLimit());
}

TEST_F(TestPlanner, CreateWithDistinctSumWhereReturn) {
  // Test CREATE (n) WITH DISTINCT SUM(n.prop) AS s WHERE s < 42 RETURN s
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto node_n = NODE("n");
  auto sum = SUM(PROPERTY_LOOKUP(dba, "n", prop), false);
  auto query = QUERY(SINGLE_QUERY(
      CREATE(PATTERN(node_n)), WITH_DISTINCT(sum, AS("s")), WHERE(LESS(IDENT("s"), LITERAL(42))), RETURN("s")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto acc = ExpectAccumulate({symbol_table.at(*node_n->identifier_)});
  auto aggr = ExpectAggregate({sum}, {});
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectCreateNode(),
            acc,
            aggr,
            ExpectProduce(),
            ExpectDistinct(),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, MatchCrossReferenceVariable) {
  // Test MATCH (n {prop: m.prop}), (m {prop: n.prop}) RETURN n
  FakeDbAccessor dba;
  auto prop = PROPERTY_PAIR(dba, "prop");
  auto node_n = NODE("n");
  auto m_prop = PROPERTY_LOOKUP(dba, "m", prop.second);
  std::get<0>(node_n->properties_)[storage.GetPropertyIx(prop.first)] = m_prop;
  auto node_m = NODE("m");
  auto n_prop = PROPERTY_LOOKUP(dba, "n", prop.second);
  std::get<0>(node_m->properties_)[storage.GetPropertyIx(prop.first)] = n_prop;
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(node_n), PATTERN(node_m)), RETURN("n")));

  // We expect both ScanAll to come before filters (2 are joined into one),
  // because they need to populate the symbol values.
  // They are combined in a Cartesian (rewritten to HashJoin) to generate values from both symbols respectively and
  // independently
  std::list<BaseOpChecker *> left_hash_join_ops{new ExpectScanAll()};
  std::list<BaseOpChecker *> right_hash_join_ops{new ExpectScanAll()};

  CheckPlan<Planner>(
      query, storage, ExpectHashJoin(left_hash_join_ops, right_hash_join_ops), ExpectFilter(), ExpectProduce());

  DeleteListContent(&left_hash_join_ops);
  DeleteListContent(&right_hash_join_ops);
}

TEST_F(TestPlanner, MatchWhereBeforeExpand) {
  // Test MATCH (n) -[r]- (m) WHERE n.prop < 42 RETURN n
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto *as_n = NEXPR("n", IDENT("n"));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"))),
                                   WHERE(LESS(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(42))),
                                   RETURN(as_n)));
  // We expect Filter to come immediately after ScanAll, since it only uses `n`.
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectExpand(), ExpectProduce());
}

TEST_F(TestPlanner, MatchEdgeTypeIndex) {
  FakeDbAccessor dba;
  auto indexed_edge_type = dba.EdgeType("indexed_edgetype");
  dba.SetIndexCount(indexed_edge_type, 1);
  {
    // Test MATCH ()-[r:indexed_edgetype]->() RETURN r;
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(PATTERN(
            NODE("anon1"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {"indexed_edgetype"}), NODE("anon2"))),
        RETURN("r")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAllByEdgeType(), ExpectProduce());
  }
  {
    // Test MATCH (a)-[r:indexed_edgetype]->() RETURN r;
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(PATTERN(
            NODE("a"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {"indexed_edgetype"}), NODE("anon2"))),
        RETURN("r")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAllByEdgeType(), ExpectProduce());
  }
  {
    // Test MATCH ()-[r:indexed_edgetype]->(b) RETURN r;
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(PATTERN(
            NODE("anon1"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {"indexed_edgetype"}), NODE("b"))),
        RETURN("r")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAllByEdgeType(), ExpectProduce());
  }
  {
    // Test MATCH (a)-[r:indexed_edgetype]->(b) RETURN r;
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(
            PATTERN(NODE("a"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {"indexed_edgetype"}), NODE("b"))),
        RETURN("r")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAllByEdgeType(), ExpectProduce());
  }
  {
    // Test MATCH ()-[r:not_indexed_edgetype]->() RETURN r;
    auto *query =
        QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("anon1"),
                                         EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {"not_indexed_edgetype"}),
                                         NODE("anon2"))),
                           RETURN("r")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectExpand(), ExpectProduce());
  }
  {
    // Test MATCH p=()-[r:indexed_edgetype]->() RETURN p;
    auto *as_p = NEXPR("p", IDENT("p"));
    auto *query = QUERY(
        SINGLE_QUERY(MATCH(NAMED_PATTERN("p",
                                         NODE("anon1"),
                                         EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {"indexed_edgetype"}),
                                         NODE("anon2"))),
                     RETURN(as_p)));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAllByEdgeType(), ExpectConstructNamedPath(), ExpectProduce());
  }
}

TEST_F(TestPlanner, MatchEdgeTypeIndexKeepsBoundEndpoint) {
  // MATCH (m) WITH m MATCH (s)-[r:indexed_edgetype]->(m) RETURN s: the Expand into the WITH-bound m keeps
  // existing_node, so it cannot become an edge scan, which would overwrite m.
  FakeDbAccessor dba;
  dba.SetIndexCount(dba.EdgeType("indexed_edgetype"), 1);
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m"))),
                         WITH("m"),
                         MATCH(PATTERN(NODE("s"), EDGE("r", Direction::OUT, {"indexed_edgetype"}), NODE("m"))),
                         RETURN("s")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(
      planner.plan(), symbol_table, ExpectScanAll(), ExpectProduce(), ExpectScanAll(), ExpectExpand(), ExpectProduce());
}

TEST_F(TestPlanner, VariableStartDoesNotScanAnEdgeIntoABoundEndpoint) {
  // MATCH (m) WITH m MATCH (s)-[r]->(m) RETURN s: an edge scan writes both endpoints, so the plan that starts at
  // the edge must keep an Expand into the WITH-bound m.
  FakeDbAccessor dba;
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m"))),
                                   WITH("m"),
                                   MATCH(PATTERN(NODE("s"), EDGE("r", Direction::OUT), NODE("m"))),
                                   RETURN("s")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planning_context = MakePlanningContext(&storage, &symbol_table, query, &dba);
  auto query_parts = CollectQueryParts(symbol_table, storage, query, false);
  size_t plan_count = 0;
  for (auto &&plan : MakeLogicalPlanForSingleQuery<VariableStartPlanner>(query_parts, &planning_context)) {
    ASSERT_TRUE(plan);
    ++plan_count;
    EXPECT_EQ(FindOpOfType<memgraph::query::plan::ScanAllByEdge>(plan.get()), nullptr);
  }
  ASSERT_GT(plan_count, 1U) << "the edge must be offered as a start";
}

TEST_F(TestPlanner, MatchEdgeTypeIndexKeepsAnExpandOverAnotherScan) {
  // MATCH (a) WITH a MATCH (x), (a)-[e:indexed_edgetype]->(b) RETURN x: without cartesian products the Expand from
  // the bound a sits on ScanAll (x); an edge scan would drop x and overwrite a.
  const auto settings_dir =
      std::filesystem::temp_directory_path() / ("MG_tests_unit_query_plan_cartesian_" + std::to_string(getpid()));
  memgraph::utils::OnScopeExit remove_dir{[&] { std::filesystem::remove_all(settings_dir); }};
  memgraph::utils::Settings settings(settings_dir);
  memgraph::flags::run_time::Initialize(settings);
  settings.SetValue("cartesian-product-enabled", "false");
  memgraph::utils::OnScopeExit restore{[&] { settings.SetValue("cartesian-product-enabled", "true"); }};

  FakeDbAccessor dba;
  dba.SetIndexCount(dba.EdgeType("indexed_edgetype"), 1);
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("a"))),
      WITH("a"),
      MATCH(PATTERN(NODE("x")), PATTERN(NODE("a"), EDGE("e", Direction::OUT, {"indexed_edgetype"}), NODE("b"))),
      RETURN("x")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(
      planner.plan(), symbol_table, ExpectScanAll(), ExpectProduce(), ExpectScanAll(), ExpectExpand(), ExpectProduce());
}

TEST_F(TestPlanner, MatchEdgeTypePropertyIndexExistence) {
  FakeDbAccessor dba;
  auto edge_type = dba.EdgeType("indexed_edgetype");
  auto prop = dba.Property("indexed_property");
  auto prop_pair = PROPERTY_PAIR(dba, "indexed_property");

  dba.SetIndexCount(edge_type, prop, 1);
  {
    // Test MATCH ()-[r:indexed_edgetype]->() WHERE r.prop IS NOT NULL RETURN r;
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(PATTERN(
            NODE("anon1"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {"indexed_edgetype"}), NODE("anon2"))),
        WHERE(NOT(IS_NULL(PROPERTY_LOOKUP(dba, "r", prop)))),
        RETURN("r")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAllByEdgeTypeProperty(edge_type, prop_pair, ExpressionRange::IsNotNull()),
              ExpectProduce());
  }
  {
    // Test MATCH (a)-[r:indexed_edgetype]->() WHERE r.prop IS NOT NULL RETURN r;
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(PATTERN(
            NODE("a"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {"indexed_edgetype"}), NODE("anon2"))),
        WHERE(NOT(IS_NULL(PROPERTY_LOOKUP(dba, "r", prop)))),
        RETURN("r")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAllByEdgeTypeProperty(edge_type, prop_pair, ExpressionRange::IsNotNull()),
              ExpectProduce());
  }
  {
    // Test MATCH ()-[r:indexed_edgetype]->(b) WHERE r.prop IS NOT NULL RETURN r;
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(PATTERN(
            NODE("anon1"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {"indexed_edgetype"}), NODE("b"))),
        WHERE(NOT(IS_NULL(PROPERTY_LOOKUP(dba, "r", prop)))),
        RETURN("r")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAllByEdgeTypeProperty(edge_type, prop_pair, ExpressionRange::IsNotNull()),
              ExpectProduce());
  }
  {
    // Test MATCH (a)-[r:indexed_edgetype]->(b) WHERE r.prop IS NOT NULL RETURN r;
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(
            PATTERN(NODE("a"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {"indexed_edgetype"}), NODE("b"))),
        WHERE(NOT(IS_NULL(PROPERTY_LOOKUP(dba, "r", prop)))),
        RETURN("r")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAllByEdgeTypeProperty(edge_type, prop_pair, ExpressionRange::IsNotNull()),
              ExpectProduce());
  }
  {
    // Test MATCH ()-[r:not_indexed_edgetype]->() WHERE r.prop IS NOT NULL RETURN r;
    auto *query =
        QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("anon1"),
                                         EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {"not_indexed_edgetype"}),
                                         NODE("anon2"))),
                           WHERE(NOT(IS_NULL(PROPERTY_LOOKUP(dba, "r", prop)))),
                           RETURN("r")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectExpand(), ExpectFilter(), ExpectProduce());
  }
}

TEST_F(TestPlanner, MatchEdgeTypePropertyIndexPointLookup) {
  FakeDbAccessor dba;
  auto edge_type = dba.EdgeType("indexed_edgetype");
  auto prop = dba.Property("indexed_property");
  const auto property_pair = PROPERTY_PAIR(dba, "indexed_property");
  dba.SetIndexCount(edge_type, prop, 1);
  auto lit_1 = LITERAL(1);
  {
    // Test MATCH ()-[r:indexed_edgetype]->() WHERE r.prop=1 RETURN r;
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(PATTERN(
            NODE("anon1"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {"indexed_edgetype"}), NODE("anon2"))),
        WHERE(EQ(PROPERTY_LOOKUP(dba, "r", prop), LITERAL(1))),
        RETURN("r")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAllByEdgeTypeProperty(edge_type, property_pair, ExpressionRange::Equal(lit_1)),
              ExpectProduce());
  }
  {
    // Test MATCH (a)-[r:indexed_edgetype]->() WHERE r.prop=1 RETURN r;
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(PATTERN(
            NODE("a"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {"indexed_edgetype"}), NODE("anon2"))),
        WHERE(EQ(PROPERTY_LOOKUP(dba, "r", prop), LITERAL(1))),
        RETURN("r")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAllByEdgeTypeProperty(edge_type, property_pair, ExpressionRange::Equal(lit_1)),
              ExpectProduce());
  }
  {
    // Test MATCH ()-[r:indexed_edgetype]->(b) WHERE r.prop=1 RETURN r;
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(PATTERN(
            NODE("anon1"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {"indexed_edgetype"}), NODE("b"))),
        WHERE(EQ(PROPERTY_LOOKUP(dba, "r", prop), LITERAL(1))),
        RETURN("r")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAllByEdgeTypeProperty(edge_type, property_pair, ExpressionRange::Equal(lit_1)),
              ExpectProduce());
  }
  {
    // Test MATCH (a)-[r:indexed_edgetype]->(b) WHERE r.prop=1 RETURN r;
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(
            PATTERN(NODE("a"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {"indexed_edgetype"}), NODE("b"))),
        WHERE(EQ(PROPERTY_LOOKUP(dba, "r", prop), LITERAL(1))),
        RETURN("r")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAllByEdgeTypeProperty(edge_type, property_pair, ExpressionRange::Equal(lit_1)),
              ExpectProduce());
  }
  {
    // Test MATCH ()-[r:not_indexed_edgetype]->() WHERE r.prop=1 RETURN r;
    auto *query =
        QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("anon1"),
                                         EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {"not_indexed_edgetype"}),
                                         NODE("anon2"))),
                           WHERE(EQ(PROPERTY_LOOKUP(dba, "r", prop), LITERAL(1))),
                           RETURN("r")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectExpand(), ExpectFilter(), ExpectProduce());
  }
  {
    // Test MATCH p=()-[r:indexed_edgetype]->() WHERE r.prop=1 RETURN p;
    auto *as_p = NEXPR("p", IDENT("p"));
    auto *query = QUERY(
        SINGLE_QUERY(MATCH(NAMED_PATTERN("p",
                                         NODE("anon1"),
                                         EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {"indexed_edgetype"}),
                                         NODE("anon2"))),
                     WHERE(EQ(PROPERTY_LOOKUP(dba, "r", prop), LITERAL(1))),
                     RETURN(as_p)));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAllByEdgeTypeProperty(edge_type, property_pair, ExpressionRange::Equal(lit_1)),
              ExpectConstructNamedPath(),
              ExpectProduce());
  }
}

TEST_F(TestPlanner, EdgeRangeFilterNoIndex1) {
  // Test MATCH (n)-[r:TYPE]->(m) WHERE 1 < r.prop < 10 RETURN n
  FakeDbAccessor dba;
  const auto edge_type_name = "TYPE";
  const auto property = PROPERTY_PAIR(dba, "prop");

  auto *query = QUERY(SINGLE_QUERY(
      MATCH(
          PATTERN(NODE("n"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {edge_type_name}, false), NODE("m"))),
      WHERE(AND(LESS(LITERAL(1), PROPERTY_LOOKUP(dba, "r", property.second)),
                LESS(PROPERTY_LOOKUP(dba, "r", property.second), PARAMETER_LOOKUP(2)))),
      RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectExpand(),
            ExpectPrefetchProperties("r", 1),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, EdgeRangeFilterWIndex1) {
  // Test MATCH (n)-[r:TYPE]->(m) WHERE 1 < r.prop < 10 RETURN n
  FakeDbAccessor dba;
  const auto edge_type_name = "TYPE";
  const auto edge_type = dba.EdgeType(edge_type_name);
  const auto property = PROPERTY_PAIR(dba, "prop");
  dba.SetIndexCount(edge_type, property.second, 1);

  auto *query = QUERY(SINGLE_QUERY(
      MATCH(
          PATTERN(NODE("n"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {edge_type_name}, false), NODE("m"))),
      WHERE(AND(LESS(LITERAL(1), PROPERTY_LOOKUP(dba, "r", property.second)),
                LESS(PROPERTY_LOOKUP(dba, "r", property.second), PARAMETER_LOOKUP(2)))),
      RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByEdgeTypeProperty(
                edge_type,
                property,
                ExpressionRange::Range(Bound{LITERAL(1), memgraph::utils::BoundType::EXCLUSIVE},
                                       Bound{PARAMETER_LOOKUP(2), memgraph::utils::BoundType::EXCLUSIVE})),
            ExpectProduce());
}

TEST_F(TestPlanner, EdgeRangeFilterNoIndex2) {
  // Test MATCH (n)-[r:TYPE]->(m) WHERE 10 >= r.prop > 1 RETURN n
  FakeDbAccessor dba;
  const auto edge_type_name = "TYPE";
  const auto property = PROPERTY_PAIR(dba, "prop");

  auto *query = QUERY(SINGLE_QUERY(
      MATCH(
          PATTERN(NODE("n"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {edge_type_name}, false), NODE("m"))),
      WHERE(AND(GREATER_EQ(LITERAL(10), PROPERTY_LOOKUP(dba, "r", property.second)),
                GREATER(PROPERTY_LOOKUP(dba, "r", property.second), PARAMETER_LOOKUP(2)))),
      RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectExpand(),
            ExpectPrefetchProperties("r", 1),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, EdgeRangeFilterWIndex2) {
  // Test MATCH (n)-[r:TYPE]->(m) WHERE 10 >= r.prop > 1 RETURN n
  FakeDbAccessor dba;
  const auto edge_type_name = "TYPE";
  const auto edge_type = dba.EdgeType(edge_type_name);
  const auto property = PROPERTY_PAIR(dba, "prop");
  dba.SetIndexCount(edge_type, property.second, 1);

  auto *query = QUERY(SINGLE_QUERY(
      MATCH(
          PATTERN(NODE("n"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {edge_type_name}, false), NODE("m"))),
      WHERE(AND(GREATER_EQ(LITERAL(10), PROPERTY_LOOKUP(dba, "r", property.second)),
                GREATER(PROPERTY_LOOKUP(dba, "r", property.second), PARAMETER_LOOKUP(2)))),
      RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByEdgeTypeProperty(
                edge_type,
                property,
                ExpressionRange::Range(Bound{PARAMETER_LOOKUP(2), memgraph::utils::BoundType::EXCLUSIVE},
                                       Bound{LITERAL(10), memgraph::utils::BoundType::INCLUSIVE})),
            ExpectProduce());
}

TEST_F(TestPlanner, EdgeRangeFilterNoIndex3) {
  // Test MATCH (n)-[r:TYPE]->(m) WHERE 10 >= r.prop > 1 AND r.prop < 5 RETURN n
  FakeDbAccessor dba;
  const auto edge_type_name = "TYPE";
  const auto property = PROPERTY_PAIR(dba, "prop");

  auto *query = QUERY(SINGLE_QUERY(
      MATCH(
          PATTERN(NODE("n"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {edge_type_name}, false), NODE("m"))),
      WHERE(AND(GREATER_EQ(LITERAL(10), PROPERTY_LOOKUP(dba, "r", property.second)),
                AND(GREATER(PROPERTY_LOOKUP(dba, "r", property.second), PARAMETER_LOOKUP(2)),
                    LESS(PROPERTY_LOOKUP(dba, "r", property.second), PARAMETER_LOOKUP(3))))),
      RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectExpand(),
            ExpectPrefetchProperties("r", 1),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, EdgeRangeFilterWIndex3) {
  // Test MATCH (n)-[r:TYPE]->(m) WHERE 10 >= r.prop > 1 AND r.prop < 5 RETURN n
  FakeDbAccessor dba;
  const auto edge_type_name = "TYPE";
  const auto edge_type = dba.EdgeType(edge_type_name);
  const auto property = PROPERTY_PAIR(dba, "prop");
  dba.SetIndexCount(edge_type, property.second, 1);

  auto *query = QUERY(SINGLE_QUERY(
      MATCH(
          PATTERN(NODE("n"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {edge_type_name}, false), NODE("m"))),
      WHERE(AND(GREATER_EQ(LITERAL(10), PROPERTY_LOOKUP(dba, "r", property.second)),
                AND(GREATER(PROPERTY_LOOKUP(dba, "r", property.second), PARAMETER_LOOKUP(2)),
                    LESS(PROPERTY_LOOKUP(dba, "r", property.second), PARAMETER_LOOKUP(3))))),
      RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByEdgeTypeProperty(
                edge_type,
                property,
                ExpressionRange::Range(Bound{PARAMETER_LOOKUP(2), memgraph::utils::BoundType::EXCLUSIVE},
                                       Bound{LITERAL(10), memgraph::utils::BoundType::INCLUSIVE})),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, EdgeRangeFilterNoIndex4) {
  // Test MATCH (n)-[r:TYPE]->(m) WHERE 10 >= r.prop < 7 AND r.prop < 5 RETURN n
  FakeDbAccessor dba;
  const auto edge_type_name = "TYPE";
  const auto property = PROPERTY_PAIR(dba, "prop");

  auto *query = QUERY(SINGLE_QUERY(
      MATCH(
          PATTERN(NODE("n"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {edge_type_name}, false), NODE("m"))),
      WHERE(AND(GREATER_EQ(LITERAL(10), PROPERTY_LOOKUP(dba, "r", property.second)),
                AND(LESS(PROPERTY_LOOKUP(dba, "r", property.second), PARAMETER_LOOKUP(2)),
                    LESS(PROPERTY_LOOKUP(dba, "r", property.second), PARAMETER_LOOKUP(3))))),
      RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectExpand(),
            ExpectPrefetchProperties("r", 1),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, EdgeRangeFilterWIndex4) {
  // Test MATCH (n)-[r:TYPE]->(m) WHERE 10 >= r.prop < 7 AND r.prop < 5 RETURN n
  FakeDbAccessor dba;
  const auto edge_type_name = "TYPE";
  const auto edge_type = dba.EdgeType(edge_type_name);
  const auto property = PROPERTY_PAIR(dba, "prop");
  dba.SetIndexCount(edge_type, property.second, 1);

  auto *query = QUERY(SINGLE_QUERY(
      MATCH(
          PATTERN(NODE("n"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {edge_type_name}, false), NODE("m"))),
      WHERE(AND(GREATER_EQ(LITERAL(10), PROPERTY_LOOKUP(dba, "r", property.second)),
                AND(LESS(PROPERTY_LOOKUP(dba, "r", property.second), PARAMETER_LOOKUP(2)),
                    LESS(PROPERTY_LOOKUP(dba, "r", property.second), PARAMETER_LOOKUP(3))))),
      RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByEdgeTypeProperty(
                edge_type,
                property,
                ExpressionRange::Range(std::nullopt, Bound{LITERAL(10), memgraph::utils::BoundType::INCLUSIVE})),
            ExpectPrefetchProperties("r", 1),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, EdgeRangeFilterNoIndex5) {
  // Test MATCH (n)-[r:TYPE]->(m) WHERE 10 > r.prop < 7 AND r.prop >= 5 RETURN n
  FakeDbAccessor dba;
  const auto edge_type_name = "TYPE";
  const auto property = PROPERTY_PAIR(dba, "prop");

  auto *query = QUERY(SINGLE_QUERY(
      MATCH(
          PATTERN(NODE("n"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {edge_type_name}, false), NODE("m"))),
      WHERE(AND(GREATER(LITERAL(10), PROPERTY_LOOKUP(dba, "r", property.second)),
                AND(LESS(PROPERTY_LOOKUP(dba, "r", property.second), PARAMETER_LOOKUP(2)),
                    GREATER_EQ(PROPERTY_LOOKUP(dba, "r", property.second), PARAMETER_LOOKUP(3))))),
      RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectExpand(),
            ExpectPrefetchProperties("r", 1),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, EdgeRangeFilterWIndex5) {
  // Test MATCH (n)-[r:TYPE]->(m) WHERE 10 > r.prop < 7 AND r.prop >= 5 RETURN n
  FakeDbAccessor dba;
  const auto edge_type_name = "TYPE";
  const auto edge_type = dba.EdgeType(edge_type_name);
  const auto property = PROPERTY_PAIR(dba, "prop");
  dba.SetIndexCount(edge_type, property.second, 1);

  auto *query = QUERY(SINGLE_QUERY(
      MATCH(
          PATTERN(NODE("n"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT, {edge_type_name}, false), NODE("m"))),
      WHERE(AND(GREATER(LITERAL(10), PROPERTY_LOOKUP(dba, "r", property.second)),
                AND(LESS(PROPERTY_LOOKUP(dba, "r", property.second), PARAMETER_LOOKUP(2)),
                    GREATER_EQ(PROPERTY_LOOKUP(dba, "r", property.second), PARAMETER_LOOKUP(3))))),
      RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByEdgeTypeProperty(
                edge_type,
                property,
                ExpressionRange::Range(Bound{PARAMETER_LOOKUP(3), memgraph::utils::BoundType::INCLUSIVE},
                                       Bound{LITERAL(10), memgraph::utils::BoundType::EXCLUSIVE})),
            ExpectFilter(),
            ExpectProduce());
}

// Two indexes can answer one query, and the one holding fewer entries need not be the one the scan
// reads fewer of. A bound admitting a single entry of a large index beats one admitting half of a
// small index, so the choice follows what the bounds admit rather than what the index holds.
TEST_F(TestPlanner, ChoosesTheIndexWhoseBoundsAdmitLeast) {
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto selective = PROPERTY_PAIR(dba, "selective");
  auto broad = PROPERTY_PAIR(dba, "broad");
  dba.SetIndexCount(label, 100000);
  // The selective index is the larger of the two, and this query's bound admits one of its entries.
  dba.SetIndexCount(label, ms::PropertyPath{selective.second}, 100000);
  dba.SetAdmittedCount(label, std::vector{ms::PropertyPath{selective.second}}, 1);
  // The broad index is half the size, and its bound admits half of what it holds.
  dba.SetIndexCount(label, ms::PropertyPath{broad.second}, 50000);
  dba.SetAdmittedCount(label, std::vector{ms::PropertyPath{broad.second}}, 25000);

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"))),
                                   WHERE(AND(EQ(PROPERTY_LOOKUP(dba, "n", selective), LITERAL(5)),
                                             EQ(PROPERTY_LOOKUP(dba, "n", broad), LITERAL(0)))),
                                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(
      planner.plan(),
      symbol_table,
      ExpectScanAllByLabelProperties(
          label, std::vector{ms::PropertyPath{selective.second}}, std::vector{ExpressionRange::Equal(LITERAL(5))}),
      ExpectFilter(),
      ExpectProduce());
}

// An average group size says how many rows one equality yields, which is no answer for a range. Where the
// bounds can be counted, that count is what the scan will read, and it decides even against statistics
// saying the other index groups more tightly.
TEST_F(TestPlanner, CountedBoundsDecideOverStatisticsThatDescribeEqualities) {
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto tight = PROPERTY_PAIR(dba, "tight");
  auto loose = PROPERTY_PAIR(dba, "loose");
  dba.SetIndexCount(label, 100000);
  // One vertex per value, so an equality on it would yield one row and ANALYZE GRAPH prefers it outright.
  dba.SetIndexCount(label, ms::PropertyPath{tight.second}, 100000);
  dba.SetIndexStats(label, std::vector{ms::PropertyPath{tight.second}}, {.statistic = 0, .avg_group_size = 1});
  dba.SetAdmittedCount(label, std::vector{ms::PropertyPath{tight.second}}, 100000);
  // Ten per value, but this query's range admits well under half of what the other one does. The gap is
  // inside the order of magnitude at which a count overrides the statistics outright, so the statistics
  // are what decide unless a counted bound is preferred to them.
  dba.SetIndexCount(label, ms::PropertyPath{loose.second}, 50000);
  dba.SetIndexStats(label, std::vector{ms::PropertyPath{loose.second}}, {.statistic = 0, .avg_group_size = 10});
  dba.SetAdmittedCount(label, std::vector{ms::PropertyPath{loose.second}}, 40000);

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"))),
                                   WHERE(AND(GREATER(PROPERTY_LOOKUP(dba, "n", tight), LITERAL(0)),
                                             GREATER(PROPERTY_LOOKUP(dba, "n", loose), LITERAL(0)))),
                                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  memgraph::query::plan::UsedIndexChecker checker;
  planner.plan().Accept(checker);
  EXPECT_THAT(checker.required_indices_.label_properties_,
              ::testing::ElementsAre(std::pair{label, std::vector{ms::PropertyPath{loose.second}}}));
}

// A list is left uncounted, so neither candidate has a count and the statistics are all the planner has.
// They are the right thing to ask: a list is a set of equalities, which is what an average group size
// describes.
TEST_F(TestPlanner, StatisticsRankAListNoCountCanReach) {
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto tight = PROPERTY_PAIR(dba, "tight");
  auto loose = PROPERTY_PAIR(dba, "loose");
  dba.SetIndexCount(label, 100000);
  // The larger index, so ranking by size alone would pass it over, and the tighter groups, so the
  // statistics prefer it. Three elements against one vertex each beats three against ten.
  dba.SetIndexCount(label, ms::PropertyPath{tight.second}, 100000);
  dba.SetIndexStats(label, std::vector{ms::PropertyPath{tight.second}}, {.statistic = 0, .avg_group_size = 1});
  dba.SetIndexCount(label, ms::PropertyPath{loose.second}, 50000);
  dba.SetIndexStats(label, std::vector{ms::PropertyPath{loose.second}}, {.statistic = 0, .avg_group_size = 10});

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"))),
                                   WHERE(AND(IN_LIST(PROPERTY_LOOKUP(dba, "n", tight), LIST(LITERAL(1), LITERAL(2))),
                                             IN_LIST(PROPERTY_LOOKUP(dba, "n", loose), LIST(LITERAL(1), LITERAL(2))))),
                                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  memgraph::query::plan::UsedIndexChecker checker;
  planner.plan().Accept(checker);
  EXPECT_THAT(checker.required_indices_.label_properties_,
              ::testing::ElementsAre(std::pair{label, std::vector{ms::PropertyPath{tight.second}}}));
}

// The same choice where the labels are disjoined. Each label is served by its own scan, and each picks the
// index its bounds read least of rather than the one holding fewest entries.
TEST_F(TestPlanner, ChoosesTheIndexWhoseBoundsAdmitLeastUnderDisjoinedLabels) {
  FakeDbAccessor dba;
  auto selective = PROPERTY_PAIR(dba, "selective");
  auto broad = PROPERTY_PAIR(dba, "broad");
  std::vector<memgraph::storage::LabelId> labels;
  for (auto const *name : {"Label1", "Label2"}) {
    auto label = dba.Label(name);
    labels.push_back(label);
    dba.SetIndexCount(label, 100000);
    // As in the single-label case: the selective index is the larger of the two, and holding fewer entries
    // is what the broad one has going for it.
    dba.SetIndexCount(label, ms::PropertyPath{selective.second}, 100000);
    dba.SetAdmittedCount(label, std::vector{ms::PropertyPath{selective.second}}, 1);
    dba.SetIndexCount(label, ms::PropertyPath{broad.second}, 50000);
    dba.SetAdmittedCount(label, std::vector{ms::PropertyPath{broad.second}}, 25000);
  }

  auto *node = NODE_WITH_TERM("n", LABEL_TERM_OR(LABEL_TERM_LEAF("Label1"), LABEL_TERM_LEAF("Label2")));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(node)),
                                   WHERE(AND(EQ(PROPERTY_LOOKUP(dba, "n", selective), LITERAL(5)),
                                             EQ(PROPERTY_LOOKUP(dba, "n", broad), LITERAL(0)))),
                                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  memgraph::query::plan::UsedIndexChecker checker;
  planner.plan().Accept(checker);
  EXPECT_THAT(checker.required_indices_.label_properties_,
              ::testing::UnorderedElementsAre(std::pair{labels[0], std::vector{ms::PropertyPath{selective.second}}},
                                              std::pair{labels[1], std::vector{ms::PropertyPath{selective.second}}}));
}

TEST_F(TestPlanner, MatchFilterPropIsNotNull) {
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto prop = PROPERTY_PAIR(dba, "prop");
  dba.SetIndexCount(label, 1);
  dba.SetIndexCount(label, prop.second, 1);
  {
    // Test MATCH (n :label) -[r]- (m) WHERE n.prop IS NOT NULL RETURN n
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"), EDGE("r"), NODE("m"))),
                                     WHERE(NOT(IS_NULL(PROPERTY_LOOKUP(dba, "n", prop)))),
                                     RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    // We expect ExpectScanAllByLabelProperties to come instead of ScanAll > Filter.
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAllByLabelProperties(
                  label, std::vector{ms::PropertyPath{prop.second}}, std::vector{ExpressionRange::IsNotNull()}),
              ExpectExpand(),
              ExpectProduce());
  }

  {
    // Test MATCH (n :label) -[r]- (m) WHERE n.prop IS NOT NULL OR true RETURN n
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"), EDGE("r"), NODE("m"))),
                                     WHERE(OR(NOT(IS_NULL(PROPERTY_LOOKUP(dba, "n", prop))), LITERAL(true))),
                                     RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    // We expect ScanAllBy > Filter because of the "or true" condition.
    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectExpand(), ExpectProduce());
  }

  {
    // Test MATCH (n :label) -[r]- (m)
    //      WHERE n.prop IS NOT NULL AND n.x = 2 RETURN n
    auto prop_x = PROPERTY_PAIR(dba, "x");
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(PATTERN(NODE("n", "label"), EDGE("r"), NODE("m"))),
        WHERE(AND(NOT(IS_NULL(PROPERTY_LOOKUP(dba, "n", prop))), EQ(PROPERTY_LOOKUP(dba, "n", prop_x), LITERAL(2)))),
        RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    // We expect ScanAllByLabelProperties > Filter
    // to come instead of ScanAll > Filter.
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAllByLabelProperties(
                  label, std::vector{ms::PropertyPath{prop.second}}, std::vector{ExpressionRange::IsNotNull()}),
              ExpectFilter(),
              ExpectExpand(),
              ExpectProduce());
  }
}

TEST_F(TestPlanner, MatchFilterDoubleNegatedPropertyUsesIndex) {
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto prop = PROPERTY_PAIR(dba, "prop");
  dba.SetIndexCount(label, 1);
  dba.SetIndexCount(label, prop.second, 1);
  {
    // Test MATCH (n :label) -[r]- (m) WHERE NOT NOT n.prop = 42 RETURN n
    // Negating a predicate twice leaves it unchanged, so the equality is still
    // a property comparison the index can answer.
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"), EDGE("r"), NODE("m"))),
                                     WHERE(NOT(NOT(EQ(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(42))))),
                                     RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAllByLabelProperties(
                  label, std::vector{ms::PropertyPath{prop.second}}, std::vector{ExpressionRange::Equal(LITERAL(42))}),
              ExpectExpand(),
              ExpectProduce());
  }

  {
    // A single negation is not an equality, so it stays a scan and a filter.
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"), EDGE("r"), NODE("m"))),
                                     WHERE(NOT(EQ(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(42)))),
                                     RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAllByLabel(), ExpectFilter(), ExpectExpand(), ExpectProduce());
  }

  {
    // Pairs cancel however many are wrapped around the comparison, so four
    // negations leave the equality an index can answer.
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"), EDGE("r"), NODE("m"))),
                                     WHERE(NOT(NOT(NOT(NOT(EQ(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(42))))))),
                                     RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAllByLabelProperties(
                  label, std::vector{ms::PropertyPath{prop.second}}, std::vector{ExpressionRange::Equal(LITERAL(42))}),
              ExpectExpand(),
              ExpectProduce());
  }

  {
    // An odd count reduces to one negation, which is no comparison an index can
    // answer, so it must not be mistaken for the bare equality.
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"), EDGE("r"), NODE("m"))),
                                     WHERE(NOT(NOT(NOT(EQ(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(42)))))),
                                     RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAllByLabel(), ExpectFilter(), ExpectExpand(), ExpectProduce());
  }
}

TEST_F(TestPlanner, MatchFilterWhere) {
  // Test MATCH (n)-[r]-(m) WHERE exists((n)-[]-()) and n!=n and 7!=8 RETURN n
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"))),
                         WHERE(AND(EXISTS(PATTERN(NODE("n"),
                                                  EDGE("edge2", memgraph::query::EdgeAtom::Direction::BOTH, {}, false),
                                                  NODE("node3", std::nullopt, false))),
                                   AND(NEQ(IDENT("n"), IDENT("n")), NEQ(LITERAL(7), LITERAL(8))))),
                         RETURN("n")));

  std::list<BaseOpChecker *> pattern_filter{new ExpectScanAll(), new ExpectExpand(), new ExpectEvaluatePatternFilter()};
  CheckPlan<Planner>(query,
                     storage,
                     ExpectFilter(),  // 7!=8
                     ExpectScanAll(),
                     ExpectFilter(std::vector<std::list<BaseOpChecker *>>{pattern_filter}),  // filter pulls from expand
                     ExpectExpand(),
                     ExpectProduce());
  DeleteListContent(&pattern_filter);
}

TEST_F(TestPlanner, MultiMatchWhere) {
  // Test MATCH (n) -[r]- (m) MATCH (l) WHERE n.prop < 42 RETURN n
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"))),
                                   MATCH(PATTERN(NODE("l"))),
                                   WHERE(LESS(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(42))),
                                   RETURN("n")));

  // The 2 match expansions need to be separated with a cartesian so they can be generated independently
  std::list<BaseOpChecker *> left_cartesian_ops{new ExpectScanAll(), new ExpectFilter(), new ExpectExpand()};
  std::list<BaseOpChecker *> right_cartesian_ops{new ExpectScanAll()};

  CheckPlan<Planner>(query, storage, ExpectCartesian(left_cartesian_ops, right_cartesian_ops), ExpectProduce());

  DeleteListContent(&left_cartesian_ops);
  DeleteListContent(&right_cartesian_ops);
}

TEST_F(TestPlanner, MatchOptionalMatchWhere) {
  // Test MATCH (n) -[r]- (m) OPTIONAL MATCH (l) WHERE n.prop < 42 RETURN n
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"))),
                                   OPTIONAL_MATCH(PATTERN(NODE("l"))),
                                   WHERE(LESS(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(42))),
                                   RETURN("n")));
  // Even though WHERE is in the second MATCH clause, and it uses the value from
  // first ScanAll, it must remain part of the Optional. It should come before
  // optional ScanAll.
  std::list<BaseOpChecker *> optional{new ExpectFilter(), new ExpectScanAll()};
  CheckPlan<Planner>(query, storage, ExpectScanAll(), ExpectExpand(), ExpectOptional(optional), ExpectProduce());
  DeleteListContent(&optional);
}

TEST_F(TestPlanner, MatchReturnAsterisk) {
  // Test MATCH (n) -[e]- (m) RETURN *, m.prop
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto ret = RETURN(PROPERTY_LOOKUP(dba, "m", prop), AS("m.prop"));
  ret->body_.all_identifiers = true;
  auto query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("e"), NODE("m"))), ret));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectExpand(), ExpectProduce());
  std::vector<std::string> output_names;
  for (const auto &output_symbol : planner.plan().OutputSymbols(symbol_table)) {
    output_names.emplace_back(output_symbol.name());
  }
  std::vector<std::string> expected_names{"e", "m", "n", "m.prop"};
  EXPECT_EQ(output_names, expected_names);
}

TEST_F(TestPlanner, MatchReturnAsteriskSum) {
  // Test MATCH (n) RETURN *, SUM(n.prop) AS s
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto sum = SUM(PROPERTY_LOOKUP(dba, "n", prop), false);
  auto ret = RETURN(sum, AS("s"));
  ret->body_.all_identifiers = true;
  auto query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), ret));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  auto *produce = dynamic_cast<Produce *>(&planner.plan());
  ASSERT_TRUE(produce);
  const auto &named_expressions = produce->named_expressions_;
  ASSERT_EQ(named_expressions.size(), 2);
  auto *expanded_ident = dynamic_cast<memgraph::query::Identifier *>(named_expressions[0]->expression_);
  ASSERT_TRUE(expanded_ident);
  auto aggr = ExpectAggregate({sum}, {expanded_ident});
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), aggr, ExpectProduce());
  std::vector<std::string> output_names;
  for (const auto &output_symbol : planner.plan().OutputSymbols(symbol_table)) {
    output_names.emplace_back(output_symbol.name());
  }
  std::vector<std::string> expected_names{"n", "s"};
  EXPECT_EQ(output_names, expected_names);
}

TEST_F(TestPlanner, UnwindMergeNodeProperty) {
  // Test UNWIND [1] AS i MERGE (n {prop: i})
  auto node_n = NODE("n");
  std::get<0>(node_n->properties_)[storage.GetPropertyIx("prop")] = IDENT("i");
  auto *query = QUERY(SINGLE_QUERY(UNWIND(LIST(LITERAL(1)), AS("i")), MERGE(PATTERN(node_n))));
  std::list<BaseOpChecker *> on_match{new ExpectScanAll(), new ExpectFilter()};
  std::list<BaseOpChecker *> on_create{new ExpectCreateNode()};
  CheckPlan<Planner>(query, storage, ExpectUnwind(), ExpectMerge(on_match, on_create), ExpectEmptyResult());
  DeleteListContent(&on_match);
  DeleteListContent(&on_create);
}

TEST_F(TestPlanner, UnwindMergeNodePropertyWithIndex) {
  // Test UNWIND [1] AS i MERGE (n :label {prop: i}) with label-property index
  FakeDbAccessor dba;
  const auto label_name = "label";
  const auto label = dba.Label(label_name);
  const auto property = PROPERTY_PAIR(dba, "prop");
  dba.SetIndexCount(label, property.second, 1);
  auto node_n = NODE("n", label_name);
  std::get<0>(node_n->properties_)[storage.GetPropertyIx(property.first)] = IDENT("i");
  auto *query = QUERY(SINGLE_QUERY(UNWIND(LIST(LITERAL(1)), AS("i")), MERGE(PATTERN(node_n))));
  std::list<BaseOpChecker *> on_match{new ExpectScanAllByLabelProperties(
      label, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(IDENT("i"))})};
  std::list<BaseOpChecker *> on_create{new ExpectCreateNode()};
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectUnwind(), ExpectMerge(on_match, on_create), ExpectEmptyResult());
  DeleteListContent(&on_match);
  DeleteListContent(&on_create);
}

TEST_F(TestPlanner, MultipleOptionalMatchReturn) {
  // Test OPTIONAL MATCH (n) OPTIONAL MATCH (m) RETURN n
  auto *query =
      QUERY(SINGLE_QUERY(OPTIONAL_MATCH(PATTERN(NODE("n"))), OPTIONAL_MATCH(PATTERN(NODE("m"))), RETURN("n")));
  std::list<BaseOpChecker *> optional{new ExpectScanAll()};
  CheckPlan<Planner>(query, storage, ExpectOptional(optional), ExpectOptional(optional), ExpectProduce());
  DeleteListContent(&optional);
}

TEST_F(TestPlanner, FunctionAggregationReturn) {
  // Test WITH 42 AS group_by RETURN sqrt(SUM(2)) AS result, group_by AS group_by
  auto sum = SUM(LITERAL(2), false);
  const std::string group_by_ident = "group_by";
  auto group_by = IDENT(group_by_ident);
  auto with_group_by = WITH(LITERAL(42), AS(group_by_ident));
  auto *query = QUERY(SINGLE_QUERY(with_group_by, RETURN(FN("sqrt", sum), AS("result"), group_by, AS(group_by_ident))));
  auto aggr = ExpectAggregate({sum}, {group_by});
  CheckPlan<Planner>(query, storage, ExpectProduce(), aggr, ExpectProduce());
}

TEST_F(TestPlanner, FunctionWithoutArguments) {
  // Test RETURN pi() AS pi
  auto *query = QUERY(SINGLE_QUERY(RETURN(FN("pi"), AS("pi"))));
  CheckPlan<Planner>(query, storage, ExpectProduce());
}

TEST_F(TestPlanner, ListLiteralAggregationReturn) {
  // Test WITH 42 AS group_by RETURN [SUM(2)] AS result, group_by AS group_by
  auto sum = SUM(LITERAL(2), false);
  const std::string group_by_ident = "group_by";
  auto group_by = IDENT(group_by_ident);
  auto with_group_by = WITH(LITERAL(42), AS(group_by_ident));
  auto *query = QUERY(SINGLE_QUERY(with_group_by, RETURN(LIST(sum), AS("result"), group_by, AS(group_by_ident))));
  auto aggr = ExpectAggregate({sum}, {group_by});
  CheckPlan<Planner>(query, storage, ExpectProduce(), aggr, ExpectProduce());
}

TEST_F(TestPlanner, MapLiteralAggregationReturn) {
  // Test WITH 42 AS group_by RETURN {sum: SUM(2)} AS result, group_by AS group_by
  auto sum = SUM(LITERAL(2), false);
  const std::string group_by_ident = "group_by";
  auto group_by = IDENT(group_by_ident);
  auto with_group_by = WITH(LITERAL(42), AS(group_by_ident));
  auto *query = QUERY(SINGLE_QUERY(
      with_group_by, RETURN(MAP({storage.GetPropertyIx("sum"), sum}), AS("result"), group_by, AS(group_by_ident))));
  auto aggr = ExpectAggregate({sum}, {group_by});
  CheckPlan<Planner>(query, storage, ExpectProduce(), aggr, ExpectProduce());
}

TEST_F(TestPlanner, MapProjectionLiteralAggregationReturn) {
  // Test WITH 42 AS group_by, {} as map RETURN map {sum: SUM(2)} AS result, group_by AS group_by
  AstStorage storage;
  FakeDbAccessor dba;
  auto sum = SUM(LITERAL(2), false);
  const std::string group_by_ident = "group_by";
  auto group_by = IDENT(group_by_ident);
  auto with_clause = WITH(LITERAL(42), AS(group_by_ident), MAP(), AS("map"));
  auto elements = std::unordered_map<memgraph::query::PropertyIx, memgraph::query::Expression *>{
      {storage.GetPropertyIx("sum"), sum}};
  auto *query = QUERY(SINGLE_QUERY(
      with_clause, RETURN(MAP_PROJECTION(IDENT("map"), elements), AS("result"), group_by, AS(group_by_ident))));
  auto aggr = ExpectAggregate({sum}, {group_by});
  CheckPlan<Planner>(query, storage, ExpectProduce(), aggr, ExpectProduce());
}

TEST_F(TestPlanner, EmptyListIndexAggregation) {
  // Test WITH 42 AS group_by RETURN [][SUM(2)] AS result, group_by AS group_by
  auto sum = SUM(LITERAL(2), false);
  auto empty_list = LIST();
  const std::string group_by_ident = "group_by";
  auto group_by = IDENT(group_by_ident);
  auto with_group_by = WITH(LITERAL(42), AS(group_by_ident));
  auto *query = QUERY(SINGLE_QUERY(with_group_by,
                                   RETURN(storage.template Create<memgraph::query::SubscriptOperator>(empty_list, sum),
                                          AS("result"),
                                          group_by,
                                          AS(group_by_ident))));
  // We expect to group by `group_by` and the empty list, because it is a
  // sub-expression of a binary operator which contains an aggregation. This is
  // similar to grouping by '1' in `RETURN 1 + SUM(2)`.
  auto aggr = ExpectAggregate({sum}, {empty_list, group_by});
  CheckPlan<Planner>(query, storage, ExpectProduce(), aggr, ExpectProduce());
}

TEST_F(TestPlanner, ListSliceAggregationReturn) {
  // Test WITH 42 AS group_by RETURN [1, 2][0..SUM(2)] AS result, group_by AS group_by
  auto sum = SUM(LITERAL(2), false);
  auto list = LIST(LITERAL(1), LITERAL(2));
  const std::string group_by_ident = "group_by";
  auto group_by = IDENT(group_by_ident);
  auto with_group_by = WITH(LITERAL(42), AS(group_by_ident));
  auto *query = QUERY(
      SINGLE_QUERY(with_group_by, RETURN(SLICE(list, LITERAL(0), sum), AS("result"), group_by, AS(group_by_ident))));
  // Similarly to EmptyListIndexAggregation test, we expect grouping by list and
  // `group_by`, because slicing is an operator.
  auto aggr = ExpectAggregate({sum}, {list, group_by});
  CheckPlan<Planner>(query, storage, ExpectProduce(), aggr, ExpectProduce());
}

TEST_F(TestPlanner, ListWithAggregationAndGroupBy) {
  // Test WITH 42 AS s RETURN [sum(2), s]
  auto sum = SUM(LITERAL(2), false);
  const std::string group_by_ident = "s";
  auto group_by = IDENT(group_by_ident);
  auto with_group_by = WITH(LITERAL(42), AS(group_by_ident));
  auto *query = QUERY(SINGLE_QUERY(with_group_by, RETURN(LIST(sum, group_by), AS("result"))));
  auto aggr = ExpectAggregate({sum}, {group_by});
  CheckPlan<Planner>(query, storage, ExpectProduce(), aggr, ExpectProduce());
}

TEST_F(TestPlanner, AggregationWithListWithAggregationAndGroupBy) {
  // Test WITH 42 AS s RETURN sum(2), [sum(3), s]
  auto sum2 = SUM(LITERAL(2), false);
  auto sum3 = SUM(LITERAL(3), false);
  const std::string group_by_ident = "s";
  auto group_by = IDENT(group_by_ident);
  auto with_group_by = WITH(LITERAL(42), AS(group_by_ident));
  auto *query = QUERY(SINGLE_QUERY(with_group_by, RETURN(sum2, AS("sum2"), LIST(sum3, group_by), AS("list"))));
  auto aggr = ExpectAggregate({sum2, sum3}, {group_by});
  CheckPlan<Planner>(query, storage, ExpectProduce(), aggr, ExpectProduce());
}

TEST_F(TestPlanner, MapWithAggregationAndGroupBy) {
  // Test WITH 42 as s RETURN {lit: s, sum: sum(2)}
  auto sum = SUM(LITERAL(2), false);
  const std::string group_by_ident = "s";
  auto group_by = IDENT(group_by_ident);
  auto with_group_by = WITH(LITERAL(42), AS(group_by_ident));
  auto *query = QUERY(SINGLE_QUERY(
      with_group_by,
      RETURN(MAP({storage.GetPropertyIx("sum"), sum}, {storage.GetPropertyIx("lit"), group_by}), AS("result"))));
  auto aggr = ExpectAggregate({sum}, {group_by});
  CheckPlan<Planner>(query, storage, ExpectProduce(), aggr, ExpectProduce());
}

TEST_F(TestPlanner, MapProjectionWithAggregationAndGroupBy) {
  // Test WITH 42 as s, {} as map RETURN map {lit: s, sum: SUM(2)} AS result
  AstStorage storage;
  FakeDbAccessor dba;
  auto sum = SUM(LITERAL(2), false);
  const std::string group_by_ident = "s";
  auto group_by = IDENT(group_by_ident);
  auto with_clause = WITH(LITERAL(42), AS(group_by_ident), MAP(), AS("map"));
  auto projection = std::unordered_map<memgraph::query::PropertyIx, memgraph::query::Expression *>{
      {storage.GetPropertyIx("lit"), group_by}, {storage.GetPropertyIx("sum"), sum}};
  auto *query = QUERY(SINGLE_QUERY(with_clause, RETURN(MAP_PROJECTION(IDENT("map"), projection), AS("result"))));
  auto aggr = ExpectAggregate({sum}, {group_by});
  CheckPlan<Planner>(query, storage, ExpectProduce(), aggr, ExpectProduce());
}

TEST_F(TestPlanner, AtomIndexedLabelProperty) {
  // Test MATCH (n :label {property: 42, not_indexed: 0}) RETURN n
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto property = PROPERTY_PAIR(dba, "property");
  auto not_indexed = PROPERTY_PAIR(dba, "not_indexed");
  dba.SetIndexCount(label, 1);
  dba.SetIndexCount(label, property.second, 1);
  auto node = NODE("n", "label");
  auto lit_42 = LITERAL(42);
  std::get<0>(node->properties_)[storage.GetPropertyIx(property.first)] = lit_42;
  std::get<0>(node->properties_)[storage.GetPropertyIx(not_indexed.first)] = LITERAL(0);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(node)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByLabelProperties(
                label, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(lit_42)}),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, AtomPropertyWhereLabelIndexing) {
  // Test MATCH (n {property: 42}) WHERE n.not_indexed AND n:label RETURN n
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto property = PROPERTY_PAIR(dba, "property");
  auto not_indexed = PROPERTY_PAIR(dba, "not_indexed");
  dba.SetIndexCount(label, property.second, 0);
  auto node = NODE("n");
  auto lit_42 = LITERAL(42);
  std::get<0>(node->properties_)[storage.GetPropertyIx(property.first)] = lit_42;
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(node)),
                   WHERE(AND(PROPERTY_LOOKUP(dba, "n", not_indexed),
                             storage.template Create<memgraph::query::LabelsTest>(
                                 IDENT("n"), std::vector<memgraph::query::LabelIx>{storage.GetLabelIx("label")}))),
                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByLabelProperties(
                label, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(lit_42)}),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, WhereIndexedLabelProperty) {
  // Test MATCH (n :label) WHERE n.property = 42 RETURN n
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto property = PROPERTY_PAIR(dba, "property");
  dba.SetIndexCount(label, property.second, 0);
  auto lit_42 = LITERAL(42);
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n", "label"))), WHERE(EQ(PROPERTY_LOOKUP(dba, "n", property), lit_42)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByLabelProperties(
                label, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(lit_42)}),
            ExpectProduce());
}

TEST_F(TestPlanner, BestPropertyIndexed) {
  // Test MATCH (n :label) WHERE n.property = 1 AND n.better = 42 RETURN n
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto property = dba.Property("property");
  // Add a vertex with :label+property combination, so that the best
  // :label+better remains empty and thus better choice.
  dba.SetIndexCount(label, property, 1);
  auto better = PROPERTY_PAIR(dba, "better");
  dba.SetIndexCount(label, better.second, 0);
  auto lit_42 = LITERAL(42);
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n", "label"))),
      WHERE(AND(EQ(PROPERTY_LOOKUP(dba, "n", property), LITERAL(1)), EQ(PROPERTY_LOOKUP(dba, "n", better), lit_42))),
      RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByLabelProperties(
                label, std::vector{ms::PropertyPath{better.second}}, std::vector{ExpressionRange::Equal(lit_42)}),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, MultiPropertyIndexScan) {
  // Test MATCH (n :label1), (m :label2) WHERE n.prop1 = 1 AND m.prop2 = 2
  //      RETURN n, m
  FakeDbAccessor dba;
  auto label1 = dba.Label("label1");
  auto label2 = dba.Label("label2");
  auto prop1 = PROPERTY_PAIR(dba, "prop1");
  auto prop2 = PROPERTY_PAIR(dba, "prop2");
  dba.SetIndexCount(label1, prop1.second, 0);
  dba.SetIndexCount(label2, prop2.second, 0);
  auto lit_1 = LITERAL(1);
  auto lit_2 = LITERAL(2);
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label1")), PATTERN(NODE("m", "label2"))),
                   WHERE(AND(EQ(PROPERTY_LOOKUP(dba, "n", prop1), lit_1), EQ(PROPERTY_LOOKUP(dba, "m", prop2), lit_2))),
                   RETURN("n", "m")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> left_cartesian_ops{new ExpectScanAllByLabelProperties(
      label1, std::vector{ms::PropertyPath{prop1.second}}, std::vector{ExpressionRange::Equal(lit_1)})};
  std::list<BaseOpChecker *> right_cartesian_ops{new ExpectScanAllByLabelProperties(
      label2, std::vector{ms::PropertyPath{prop2.second}}, std::vector{ExpressionRange::Equal(lit_2)})};

  CheckPlan(planner.plan(), symbol_table, ExpectCartesian(left_cartesian_ops, right_cartesian_ops), ExpectProduce());

  DeleteListContent(&left_cartesian_ops);
  DeleteListContent(&right_cartesian_ops);
}

TEST_F(TestPlanner, WhereIndexedLabelPropertyRange) {
  // Test MATCH (n :label) WHERE n.property REL_OP 42 RETURN n
  // REL_OP is one of: `<`, `<=`, `>`, `>=`
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto property = dba.Property("property");
  dba.SetIndexCount(label, property, 0);
  auto lit_42 = LITERAL(42);
  auto n_prop = PROPERTY_LOOKUP(dba, "n", property);
  auto check_planned_range = [&, this](const auto &rel_expr, auto lower_bound, auto upper_bound) {
    // Shadow the first storage, so that the query is created in this one.
    storage.GetLabelIx("label");
    storage.GetPropertyIx("property");
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"))), WHERE(rel_expr), RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAllByLabelProperties(label,
                                             std::vector{ms::PropertyPath{property}},
                                             std::vector{ExpressionRange::Range(lower_bound, upper_bound)}),
              ExpectProduce());
  };
  {
    // Test relation operators which form an upper bound for range.
    std::vector<std::pair<memgraph::query::Expression *, Bound::Type>> upper_bound_rel_op{
        std::make_pair(LESS(n_prop, lit_42), Bound::Type::EXCLUSIVE),
        std::make_pair(LESS_EQ(n_prop, lit_42), Bound::Type::INCLUSIVE),
        std::make_pair(GREATER(lit_42, n_prop), Bound::Type::EXCLUSIVE),
        std::make_pair(GREATER_EQ(lit_42, n_prop), Bound::Type::INCLUSIVE)};
    for (const auto &rel_op : upper_bound_rel_op) {
      check_planned_range(rel_op.first, std::nullopt, Bound(lit_42, rel_op.second));
    }
  }
  {
    // Test relation operators which form a lower bound for range.
    std::vector<std::pair<memgraph::query::Expression *, Bound::Type>> lower_bound_rel_op{
        std::make_pair(LESS(lit_42, n_prop), Bound::Type::EXCLUSIVE),
        std::make_pair(LESS_EQ(lit_42, n_prop), Bound::Type::INCLUSIVE),
        std::make_pair(GREATER(n_prop, lit_42), Bound::Type::EXCLUSIVE),
        std::make_pair(GREATER_EQ(n_prop, lit_42), Bound::Type::INCLUSIVE)};
    for (const auto &rel_op : lower_bound_rel_op) {
      check_planned_range(rel_op.first, Bound(lit_42, rel_op.second), std::nullopt);
    }
  }
}

TEST_F(TestPlanner, WherePreferEqualityIndexOverRange) {
  // Test MATCH (n :label) WHERE n.property = 42 AND n.property > 0 RETURN n
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto property = PROPERTY_PAIR(dba, "property");
  dba.SetIndexCount(label, property.second, 0);
  auto lit_42 = LITERAL(42);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"))),
                                   WHERE(AND(EQ(PROPERTY_LOOKUP(dba, "n", property), lit_42),
                                             GREATER(PROPERTY_LOOKUP(dba, "n", property), LITERAL(0)))),
                                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByLabelProperties(
                label, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(lit_42)}),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, UnableToUsePropertyIndex) {
  // Test MATCH (n: label) WHERE n.property = n.property RETURN n
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto property = dba.Property("property");
  dba.SetIndexCount(label, 0);
  dba.SetIndexCount(label, property, 0);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"))),
                                   WHERE(EQ(PROPERTY_LOOKUP(dba, "n", property), PROPERTY_LOOKUP(dba, "n", property))),
                                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  // We can only get ScanAllByLabelIndex, because we are comparing properties
  // with those on the same node.
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByLabel(),
            ExpectPrefetchProperties("n", 1),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, SecondPropertyIndex) {
  // Test MATCH (n :label), (m :label) WHERE m.property = n.property RETURN n
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto property = PROPERTY_PAIR(dba, "property");
  dba.SetIndexCount(label, 0);
  dba.SetIndexCount(label, dba.Property("property"), 0);
  auto n_prop = PROPERTY_LOOKUP(dba, "n", property);
  auto m_prop = PROPERTY_LOOKUP(dba, "m", property);
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n", "label")), PATTERN(NODE("m", "label"))), WHERE(EQ(m_prop, n_prop)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  // Note: We are scanning for m, therefore property should equal n_prop.
  std::list<BaseOpChecker *> left_index_join_ops{new ExpectScanAllByLabel()};
  std::list<BaseOpChecker *> right_index_join_ops{new ExpectScanAllByLabelProperties(
      label, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(n_prop)})};

  CheckPlan(
      planner.plan(), symbol_table, ExpectIndexedJoin(left_index_join_ops, right_index_join_ops), ExpectProduce());

  DeleteListContent(&left_index_join_ops);
  DeleteListContent(&right_index_join_ops);
}

TEST_F(TestPlanner, UnableToUseSecondPropertyIndex) {
  // Test MATCH (n :label), (m :label) WHERE m.property = n.property RETURN n
  FakeDbAccessor dba;
  auto property = PROPERTY_PAIR(dba, "property");
  auto n_prop = PROPERTY_LOOKUP(dba, "n", property);
  auto m_prop = PROPERTY_LOOKUP(dba, "m", property);
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n", "label")), PATTERN(NODE("m", "label"))), WHERE(EQ(m_prop, n_prop)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> left_index_join_ops{new ExpectScanAll(), new ExpectFilter()};
  std::list<BaseOpChecker *> right_index_join_ops{new ExpectScanAll(), new ExpectFilter()};

  CheckPlan(planner.plan(), symbol_table, ExpectHashJoin(left_index_join_ops, right_index_join_ops), ExpectProduce());

  DeleteListContent(&left_index_join_ops);
  DeleteListContent(&right_index_join_ops);
}

TEST_F(TestPlanner, ReturnSumGroupByAll) {
  // Test RETURN sum([1,2,3]), all(x in [1] where x = 1)
  auto sum = SUM(LIST(LITERAL(1), LITERAL(2), LITERAL(3)), false);
  auto *all = ALL("x", LIST(LITERAL(1)), WHERE(EQ(IDENT("x"), LITERAL(1))));
  auto *query = QUERY(SINGLE_QUERY(RETURN(sum, AS("sum"), all, AS("all"))));
  auto aggr = ExpectAggregate({sum}, {all});
  CheckPlan<Planner>(query, storage, aggr, ExpectProduce());
}

TEST_F(TestPlanner, MatchExpandVariable) {
  // Test MATCH (n) -[r *..3]-> (m) RETURN r
  auto edge = EDGE_VARIABLE("r");
  edge->upper_bound_ = LITERAL(3);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), edge, NODE("m"))), RETURN("r")));
  CheckPlan<Planner>(query, storage, ExpectScanAll(), ExpectExpandVariable(), ExpectProduce());
}

TEST_F(TestPlanner, MatchExpandVariableNoBounds) {
  // Test MATCH (n) -[r *]-> (m) RETURN r
  auto edge = EDGE_VARIABLE("r");
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), edge, NODE("m"))), RETURN("r")));
  CheckPlan<Planner>(query, storage, ExpectScanAll(), ExpectExpandVariable(), ExpectProduce());
}

TEST_F(TestPlanner, MatchExpandVariableInlinedFilter) {
  // Test MATCH (n) -[r :type * {prop: 42}]-> (m) RETURN r
  FakeDbAccessor dba;
  auto type = "type";
  auto prop = PROPERTY_PAIR(dba, "prop");
  auto edge = EDGE_VARIABLE("r", Type::DEPTH_FIRST, Direction::BOTH, {type});
  std::get<0>(edge->properties_)[storage.GetPropertyIx(prop.first)] = LITERAL(42);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), edge, NODE("m"))), RETURN("r")));
  CheckPlan<Planner>(query,
                     storage,
                     ExpectScanAll(),
                     ExpectExpandVariable(),  // Filter is both inlined and post-expand
                     ExpectFilter(),
                     ExpectProduce());
}

TEST_F(TestPlanner, MatchExpandVariableNotInlinedFilter) {
  // Test MATCH (n) -[r :type * {prop: m.prop}]-> (m) RETURN r
  FakeDbAccessor dba;
  auto type = "type";
  auto prop = PROPERTY_PAIR(dba, "prop");
  auto edge = EDGE_VARIABLE("r", Type::DEPTH_FIRST, Direction::BOTH, {type});
  std::get<0>(edge->properties_)[storage.GetPropertyIx(prop.first)] = EQ(PROPERTY_LOOKUP(dba, "m", prop), LITERAL(42));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), edge, NODE("m"))), RETURN("r")));
  CheckPlan<Planner>(query, storage, ExpectScanAll(), ExpectExpandVariable(), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, MatchExpandVariableTotalWeightSymbol) {
  // Test MATCH p = (a {id: 0})-[r* wShortest (e, v | 1) total_weight]->(b)
  // RETURN *
  FakeDbAccessor dba;
  auto edge = EDGE_VARIABLE("r",
                            Type::WEIGHTED_SHORTEST_PATH,
                            Direction::BOTH,
                            {},
                            nullptr,
                            nullptr,
                            nullptr,
                            nullptr,
                            nullptr,
                            IDENT("total_weight"));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), edge, NODE("m"))), RETURN("*")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  auto *root = dynamic_cast<Produce *>(&planner.plan());

  ASSERT_TRUE(root);

  const auto &nes = root->named_expressions_;
  EXPECT_TRUE(nes.size() == 4);

  std::vector<std::string> names(nes.size());
  std::transform(nes.begin(), nes.end(), names.begin(), [](const auto *ne) { return ne->name_; });

  EXPECT_TRUE(root->named_expressions_.size() == 4);
  EXPECT_TRUE(std::ranges::contains(names, "m"));
  EXPECT_TRUE(std::ranges::contains(names, "n"));
  EXPECT_TRUE(std::ranges::contains(names, "r"));
  EXPECT_TRUE(std::ranges::contains(names, "total_weight"));
}

TEST_F(TestPlanner, UnwindMatchVariable) {
  // Test UNWIND [1,2,3] AS depth MATCH (n) -[r*d]-> (m) RETURN r
  auto edge = EDGE_VARIABLE("r", Type::DEPTH_FIRST, Direction::OUT);
  edge->lower_bound_ = IDENT("d");
  edge->upper_bound_ = IDENT("d");
  auto *query = QUERY(SINGLE_QUERY(UNWIND(LIST(LITERAL(1), LITERAL(2), LITERAL(3)), AS("d")),
                                   MATCH(PATTERN(NODE("n"), edge, NODE("m"))),
                                   RETURN("r")));
  CheckPlan<Planner>(query, storage, ExpectUnwind(), ExpectScanAll(), ExpectExpandVariable(), ExpectProduce());
}

TEST_F(TestPlanner, MatchBfs) {
  // Test MATCH (n) -[r:type *..10 (r, n|n)]-> (m) RETURN r
  FakeDbAccessor dba;
  auto edge_type = storage.GetEdgeTypeIx("type");
  auto *bfs =
      storage.template Create<memgraph::query::EdgeAtom>(IDENT("r"),
                                                         memgraph::query::EdgeAtom::Type::BREADTH_FIRST,
                                                         Direction::OUT,
                                                         std::vector<memgraph::query::QueryEdgeType>{edge_type});
  bfs->filter_lambda_.inner_edge = IDENT("r");
  bfs->filter_lambda_.inner_node = IDENT("n");
  bfs->filter_lambda_.expression = IDENT("n");
  bfs->upper_bound_ = LITERAL(10);
  auto *as_r = NEXPR("r", IDENT("r"));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), bfs, NODE("m"))), RETURN(as_r)));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectExpandBfs(), ExpectProduce());
}

TEST_F(TestPlanner, MatchScanToExpand) {
  // Test MATCH (n) -[r]- (m :label {property: 1}) RETURN r
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto property = dba.Property("property");
  // Fill vertices to the max + 1.
  dba.SetIndexCount(label, property, FLAGS_query_vertex_count_to_expand_existing + 1);
  dba.SetIndexCount(label, FLAGS_query_vertex_count_to_expand_existing + 1);
  auto node_m = NODE("m", "label");
  std::get<0>(node_m->properties_)[storage.GetPropertyIx("property")] = LITERAL(1);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), node_m)), RETURN("r")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  // We expect 1x ScanAll and then Expand, since we are guessing that
  // is faster (due to high label index vertex count).
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectExpand(), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, MatchWhereAndSplit) {
  // Test MATCH (n) -[r]- (m) WHERE n.prop AND r.prop RETURN m
  FakeDbAccessor dba;
  auto prop = PROPERTY_PAIR(dba, "prop");
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"))),
                                   WHERE(AND(PROPERTY_LOOKUP(dba, "n", prop), PROPERTY_LOOKUP(dba, "r", prop))),
                                   RETURN("m")));
  // We expect `n.prop` filter right after scanning `n`.
  CheckPlan<Planner>(query, storage, ExpectScanAll(), ExpectFilter(), ExpectExpand(), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, ReturnAsteriskOmitsLambdaSymbols) {
  // Test MATCH (n) -[r* (ie, in | true)]- (m) RETURN *
  FakeDbAccessor dba;
  auto edge = EDGE_VARIABLE("r", Type::DEPTH_FIRST, Direction::BOTH);
  edge->filter_lambda_.inner_edge = IDENT("ie");
  edge->filter_lambda_.inner_node = IDENT("in");
  edge->filter_lambda_.expression = LITERAL(true);
  auto ret = storage.template Create<memgraph::query::Return>();
  ret->body_.all_identifiers = true;
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), edge, NODE("m"))), ret));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  auto *produce = dynamic_cast<Produce *>(&planner.plan());
  ASSERT_TRUE(produce);
  std::vector<std::string> outputs;
  for (const auto &output_symbol : produce->OutputSymbols(symbol_table)) {
    outputs.emplace_back(output_symbol.name());
  }
  // We expect `*` expanded to `n`, `r` and `m`.
  EXPECT_EQ(outputs.size(), 3);
  for (const auto &name : {"n", "r", "m"}) {
    EXPECT_TRUE(std::ranges::contains(outputs, name));
  }
}

TEST_F(TestPlanner, FilterRegexMatchIndex) {
  // Test MATCH (n :label) WHERE n.prop =~ "regex" RETURN n
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto label = dba.Label("label");
  dba.SetIndexCount(label, 0);
  dba.SetIndexCount(label, prop, 0);
  auto *regex_match =
      storage.template Create<memgraph::query::RegexMatch>(PROPERTY_LOOKUP(dba, "n", prop), LITERAL("regex"));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"))), WHERE(regex_match), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByLabelProperties(
                label, std::vector{ms::PropertyPath{prop}}, std::vector{ExpressionRange::RegexMatch(LITERAL("regex"))}),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, FilterRegexMatchPreferEqualityIndex) {
  // Test MATCH (n :label) WHERE n.prop =~ "regex" AND n.prop = 42 RETURN n
  FakeDbAccessor dba;
  auto prop = PROPERTY_PAIR(dba, "prop");
  auto label = dba.Label("label");
  dba.SetIndexCount(label, 0);
  dba.SetIndexCount(label, prop.second, 0);
  auto *regex_match =
      storage.template Create<memgraph::query::RegexMatch>(PROPERTY_LOOKUP(dba, "n", prop), LITERAL("regex"));
  auto *lit_42 = LITERAL(42);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"))),
                                   WHERE(AND(regex_match, EQ(PROPERTY_LOOKUP(dba, "n", prop), lit_42))),
                                   RETURN("n")));
  // We expect that we use index by property value equal to 42, because that's
  // much better than property range for regex matching.
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByLabelProperties(
                label, std::vector{ms::PropertyPath{prop.second}}, std::vector{ExpressionRange::Equal(lit_42)}),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, FilterRegexMatchPreferEqualityIndex2) {
  // Test MATCH (n :label)
  // WHERE n.prop =~ "regex" AND n.prop = 42 AND n.prop > 0 RETURN n
  FakeDbAccessor dba;
  auto prop = PROPERTY_PAIR(dba, "prop");
  auto label = dba.Label("label");
  dba.SetIndexCount(label, 0);
  dba.SetIndexCount(label, prop.second, 0);
  auto *regex_match =
      storage.template Create<memgraph::query::RegexMatch>(PROPERTY_LOOKUP(dba, "n", prop), LITERAL("regex"));
  auto *lit_42 = LITERAL(42);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"))),
                                   WHERE(AND(AND(regex_match, EQ(PROPERTY_LOOKUP(dba, "n", prop), lit_42)),
                                             GREATER(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(0)))),
                                   RETURN("n")));
  // We expect that we use index by property value equal to 42, because that's
  // much better than property range.
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByLabelProperties(
                label, std::vector{ms::PropertyPath{prop.second}}, std::vector{ExpressionRange::Equal(lit_42)}),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, FilterRegexMatchPreferRangeIndex) {
  // Test MATCH (n :label) WHERE n.prop =~ "regex" AND n.prop > 42 RETURN n
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto label = dba.Label("label");
  dba.SetIndexCount(label, 0);
  dba.SetIndexCount(label, prop, 0);
  auto *regex_match =
      storage.template Create<memgraph::query::RegexMatch>(PROPERTY_LOOKUP(dba, "n", prop), LITERAL("regex"));
  auto *lit_42 = LITERAL(42);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"))),
                                   WHERE(AND(regex_match, GREATER(PROPERTY_LOOKUP(dba, "n", prop), lit_42))),
                                   RETURN("n")));
  // We expect that we use index by property range on a concrete value (42), as
  // it is much better than using a range from empty string for regex matching.
  Bound lower_bound(lit_42, Bound::Type::EXCLUSIVE);
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(
      planner.plan(),
      symbol_table,
      ExpectScanAllByLabelProperties(
          label, std::vector{ms::PropertyPath{prop}}, std::vector{ExpressionRange::Range(lower_bound, std::nullopt)}),
      ExpectFilter(),
      ExpectProduce());
}

TEST_F(TestPlanner, CallProcedureStandalone) {
  // Test CALL proc(1,2,3) YIELD field AS result
  FakeDbAccessor dba;
  auto *ast_call = storage.template Create<memgraph::query::CallProcedure>();
  ast_call->procedure_name_ = "proc";
  ast_call->arguments_ = {LITERAL(1), LITERAL(2), LITERAL(3)};
  ast_call->result_fields_ = {"field"};
  ast_call->result_identifiers_ = {IDENT("result")};
  auto *query = QUERY(SINGLE_QUERY(ast_call));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  std::vector<Symbol> result_syms;
  result_syms.reserve(ast_call->result_identifiers_.size());
  for (const auto *ident : ast_call->result_identifiers_) {
    result_syms.push_back(symbol_table.at(*ident));
  }
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(
      planner.plan(),
      symbol_table,
      ExpectCallProcedure(ast_call->procedure_name_, ast_call->arguments_, ast_call->result_fields_, result_syms));
}

TEST_F(TestPlanner, CallProcedureWithYieldWhere) {
  // Test CALL proc() YIELD field WHERE field > 0 RETURN field
  FakeDbAccessor dba;
  auto *ast_call = storage.template Create<memgraph::query::CallProcedure>();
  ast_call->procedure_name_ = "proc";
  ast_call->result_fields_ = {"field"};
  ast_call->result_identifiers_ = {IDENT("field")};
  ast_call->where_ = WHERE(GREATER(IDENT("field"), LITERAL(0)));
  auto *query = QUERY(SINGLE_QUERY(ast_call, RETURN("field")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  std::vector<Symbol> result_syms;
  result_syms.reserve(ast_call->result_identifiers_.size());
  for (const auto *ident : ast_call->result_identifiers_) {
    result_syms.push_back(symbol_table.at(*ident));
  }
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectCallProcedure(ast_call->procedure_name_, ast_call->arguments_, ast_call->result_fields_, result_syms),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, CallProcedureAfterScanAll) {
  // Test MATCH (n) CALL proc(n) YIELD field AS result RETURN result
  FakeDbAccessor dba;
  auto *ast_call = storage.template Create<memgraph::query::CallProcedure>();
  ast_call->procedure_name_ = "proc";
  ast_call->arguments_ = {IDENT("n")};
  ast_call->result_fields_ = {"field"};
  ast_call->result_identifiers_ = {IDENT("result")};
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), ast_call, RETURN("result")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  std::vector<Symbol> result_syms;
  result_syms.reserve(ast_call->result_identifiers_.size());
  for (const auto *ident : ast_call->result_identifiers_) {
    result_syms.push_back(symbol_table.at(*ident));
  }
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectCallProcedure(ast_call->procedure_name_, ast_call->arguments_, ast_call->result_fields_, result_syms),
            ExpectProduce());
}

TEST_F(TestPlanner, CallProcedureBeforeScanAll) {
  // Test CALL proc() YIELD field MATCH (n) WHERE n.prop = field RETURN n
  FakeDbAccessor dba;
  auto *ast_call = storage.template Create<memgraph::query::CallProcedure>();
  ast_call->procedure_name_ = "proc";
  ast_call->result_fields_ = {"field"};
  ast_call->result_identifiers_ = {IDENT("field")};
  auto property = dba.Property("prop");
  auto *query = QUERY(SINGLE_QUERY(ast_call,
                                   MATCH(PATTERN(NODE("n"))),
                                   WHERE(EQ(PROPERTY_LOOKUP(dba, "n", property), IDENT("field"))),
                                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  std::vector<Symbol> result_syms;
  result_syms.reserve(ast_call->result_identifiers_.size());
  for (const auto *ident : ast_call->result_identifiers_) {
    result_syms.push_back(symbol_table.at(*ident));
  }
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectCallProcedure(ast_call->procedure_name_, ast_call->arguments_, ast_call->result_fields_, result_syms),
            ExpectScanAll(),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, ScanAllById) {
  // Test MATCH (n) WHERE id(n) = 42 RETURN n
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(EQ(FN("id", IDENT("n")), LITERAL(42))), RETURN("n")));
  CheckPlan<Planner>(query, storage, ExpectScanAllById(), ExpectProduce());
}

TEST_F(TestPlanner, ScanAllByIdInListParameter) {
  // MATCH (n) WHERE id(n) IN $ids RETURN n lowers the IN-list to an
  // Unwind feeding a per-element ScanAllById.
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(IN_LIST(FN("id", IDENT("n")), PARAMETER_LOOKUP(0))), RETURN("n")));
  CheckPlan<Planner>(query, storage, ExpectUnwind(), ExpectScanAllById(), ExpectProduce());
}

TEST_F(TestPlanner, ScanAllByIdInListWithLabelResidual) {
  // The id scan is selected and the label survives as a residual Filter.
  FakeDbAccessor dba;
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n", "L"))), WHERE(IN_LIST(FN("id", IDENT("n")), PARAMETER_LOOKUP(0))), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectUnwind(), ExpectScanAllById(), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, ScanAllByIdInListSelfReferentialNotOptimized) {
  // The RHS list references the scanned node, so it cannot be evaluated before
  // n is bound; the id scan must not fire and a full ScanAll + Filter remains.
  FakeDbAccessor dba;
  auto lst = PROPERTY_PAIR(dba, "lst");
  auto *prop_rhs = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n"))), WHERE(IN_LIST(FN("id", IDENT("n")), PROPERTY_LOOKUP(dba, "n", lst))), RETURN("n")));
  {
    auto symbol_table = memgraph::query::MakeSymbolTable(prop_rhs);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, prop_rhs);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectProduce());
  }
  auto *list_rhs = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                      WHERE(IN_LIST(FN("id", IDENT("n")), LIST(PROPERTY_LOOKUP(dba, "n", lst)))),
                                      RETURN("n")));
  {
    auto symbol_table = memgraph::query::MakeSymbolTable(list_rhs);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, list_rhs);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectProduce());
  }
}

TEST_F(TestPlanner, ScanAllByEdgeId) {
  // Test MATCH ()-[r]->() WHERE id(r) = 42 RETURN r
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("anon1"), EDGE("r"), NODE("anon2"))),
                                   WHERE(EQ(FN("id", IDENT("r")), LITERAL(42))),
                                   RETURN("r")));
  CheckPlan<Planner>(query, storage, ExpectScanAllByEdgeId(), ExpectProduce());
}

TEST_F(TestPlanner, ScanAllByEdgeIdInList) {
  // MATCH ()-[r]->() WHERE id(r) IN $ids RETURN r lowers the IN-list to an
  // Unwind feeding a per-element ScanAllByEdgeId, mirroring the vertex id scan.
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("anon1"), EDGE("r"), NODE("anon2"))),
                                   WHERE(IN_LIST(FN("id", IDENT("r")), PARAMETER_LOOKUP(0))),
                                   RETURN("r")));
  CheckPlan<Planner>(query, storage, ExpectUnwind(), ExpectScanAllByEdgeId(), ExpectProduce());
}

TEST_F(TestPlanner, ScanAllByElementId) {
  // Test MATCH (n) WHERE elementId(n) = "42" RETURN n
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(EQ(FN("elementId", IDENT("n")), LITERAL("42"))), RETURN("n")));
  CheckPlan<Planner>(query, storage, ExpectScanAllById(/* expects_string_id */ true), ExpectProduce());
}

TEST_F(TestPlanner, ScanAllByEdgeElementId) {
  // Test MATCH ()-[r]->() WHERE elementId(r) = "42" RETURN r
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("anon1"), EDGE("r"), NODE("anon2"))),
                                   WHERE(EQ(FN("elementId", IDENT("r")), LITERAL("42"))),
                                   RETURN("r")));
  CheckPlan<Planner>(query, storage, ExpectScanAllByEdgeId(/* expects_string_id */ true), ExpectProduce());
}

TEST_F(TestPlanner, BfsToExisting) {
  // Test MATCH (n)-[r *bfs]-(m) WHERE id(m) = 42 RETURN r
  // Since the graph is empty its cheaper to use ScanAll
  auto *bfs = storage.template Create<memgraph::query::EdgeAtom>(
      IDENT("r"), memgraph::query::EdgeAtom::Type::BREADTH_FIRST, Direction::BOTH);
  bfs->filter_lambda_.inner_edge = IDENT("ie");
  bfs->filter_lambda_.inner_node = IDENT("in");
  bfs->filter_lambda_.expression = LITERAL(true);
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n"), bfs, NODE("m"))), WHERE(EQ(FN("id", IDENT("m")), LITERAL(42))), RETURN("r")));
  CheckPlan<Planner>(query, storage, ExpectScanAll(), ExpectExpandBfs(), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, LabelPropertyInListValidOptimization) {
  // Test MATCH (n:label) WHERE n.property IN ['a'] RETURN n
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto property = PROPERTY_PAIR(dba, "property");
  auto *lit_list_a = LIST(LITERAL('a'));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"))),
                                   WHERE(IN_LIST(PROPERTY_LOOKUP(dba, "n", property), lit_list_a)),
                                   RETURN("n")));
  {
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectProduce());
  }
  {
    dba.SetIndexCount(label, 1);
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAllByLabel(), ExpectFilter(), ExpectProduce());
  }
  {
    dba.SetIndexCount(label, property.second, 1);
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    // Unwind produces a sybmol, then scan would be based on that identifier
    // CheckPlan ATM is only checking stucture and types, values are not checked
    // Hence a fake Identifier is enough for this test
    auto fake_identifier = IDENT("fake");
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectUnwind(),
              ExpectScanAllByLabelProperties(label,
                                             std::vector{ms::PropertyPath{property.second}},
                                             std::vector{ExpressionRange::In(fake_identifier, lit_list_a)}),
              ExpectProduce());
  }
}

TEST_F(TestPlanner, LabelPropertyInListParameter) {
  // A parameter on the right of a property IN lowers to the Unwind +
  // label+property scan, the same shape as a literal list.
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto property = PROPERTY_PAIR(dba, "property");
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"))),
                                   WHERE(IN_LIST(PROPERTY_LOOKUP(dba, "n", property), PARAMETER_LOOKUP(0))),
                                   RETURN("n")));
  dba.SetIndexCount(label, property.second, 1);
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  auto fake_identifier = IDENT("fake");
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectUnwind(),
            ExpectScanAllByLabelProperties(label,
                                           std::vector{ms::PropertyPath{property.second}},
                                           std::vector{ExpressionRange::In(fake_identifier, nullptr)}),
            ExpectProduce());
}

TEST_F(TestPlanner, LabelPropertyInListWhereLabelPropertyOnLeftNotListOnRight) {
  // Test MATCH (n:label) WHERE n.property IN 'a' RETURN n
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto property = PROPERTY_PAIR(dba, "property");
  auto *lit_a = LITERAL('a');
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n", "label"))), WHERE(IN_LIST(PROPERTY_LOOKUP(dba, "n", property), lit_a)), RETURN("n")));
  {
    dba.SetIndexCount(label, property.second, 1);
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectProduce());
  }
}

TEST_F(TestPlanner, LabelPropertyInListWhereLabelPropertyOnRight) {
  // Test MATCH (n:label) WHERE ['a'] IN n.property RETURN n
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto property = PROPERTY_PAIR(dba, "property");
  auto *lit_list_a = LIST(LITERAL('a'));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"))),
                                   WHERE(IN_LIST(lit_list_a, PROPERTY_LOOKUP(dba, "n", property))),
                                   RETURN("n")));
  {
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectProduce());
  }
  {
    dba.SetIndexCount(label, 1);
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAllByLabel(), ExpectFilter(), ExpectProduce());
  }
  {
    dba.SetIndexCount(label, property.second, 1);
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAllByLabel(), ExpectFilter(), ExpectProduce());
  }
}

TEST_F(TestPlanner, Foreach) {
  FakeDbAccessor dba;
  {
    auto *i = NEXPR("i", IDENT("i"));
    auto *query = QUERY(SINGLE_QUERY(FOREACH(i, {CREATE(PATTERN(NODE("n")))})));
    auto create = ExpectCreateNode();
    std::list<BaseOpChecker *> updates{&create};
    std::list<BaseOpChecker *> input;
    CheckPlan<Planner>(query, storage, ExpectForeach(input, updates), ExpectEmptyResult());
  }
  {
    auto *i = NEXPR("i", IDENT("i"));
    auto *query = QUERY(SINGLE_QUERY(FOREACH(i, {DELETE(IDENT("i"))})));
    auto del = ExpectDelete();
    std::list<BaseOpChecker *> updates{&del};
    std::list<BaseOpChecker *> input;
    CheckPlan<Planner>(query, storage, ExpectForeach({input}, updates), ExpectEmptyResult());
  }
  {
    auto prop = dba.Property("prop");
    auto *i = NEXPR("i", IDENT("i"));
    auto *query = QUERY(SINGLE_QUERY(FOREACH(i, {SET(PROPERTY_LOOKUP(dba, "i", prop), LITERAL(10))})));
    auto set_prop = ExpectSetProperty();
    std::list<BaseOpChecker *> updates{&set_prop};
    std::list<BaseOpChecker *> input;
    CheckPlan<Planner>(query, storage, ExpectForeach({input}, updates), ExpectEmptyResult());
  }
  {
    auto *i = NEXPR("i", IDENT("i"));
    auto *j = NEXPR("j", IDENT("j"));
    auto *query = QUERY(SINGLE_QUERY(FOREACH(i, {FOREACH(j, {CREATE(PATTERN(NODE("n"))), DELETE(IDENT("i"))})})));
    auto create = ExpectCreateNode();
    auto del = ExpectDelete();
    std::list<BaseOpChecker *> input;
    std::list<BaseOpChecker *> nested_updates{{&create, &del}};
    auto nested_foreach = ExpectForeach(input, nested_updates);
    std::list<BaseOpChecker *> updates{&nested_foreach};
    CheckPlan<Planner>(query, storage, ExpectForeach(input, updates), ExpectEmptyResult());
  }
  {
    auto *i = NEXPR("i", IDENT("i"));
    auto *j = NEXPR("j", IDENT("j"));
    auto create = ExpectCreateNode();
    std::list<BaseOpChecker *> empty;
    std::list<BaseOpChecker *> updates{&create};
    auto input_op = ExpectForeach(empty, updates);
    std::list<BaseOpChecker *> input{&input_op};
    auto *query =
        QUERY(SINGLE_QUERY(FOREACH(i, {CREATE(PATTERN(NODE("n")))}), FOREACH(j, {CREATE(PATTERN(NODE("n")))})));
    CheckPlan<Planner>(query, storage, ExpectForeach(input, updates), ExpectEmptyResult());
  }

  {
    // FOREACH with index
    // FOREACH (n in [...] | MERGE (v:Label));
    const auto label_name = "label";
    const auto label = dba.Label(label_name);
    dba.SetIndexCount(label, 0);

    auto *n = NEXPR("n", IDENT("n"));
    auto *query = QUERY(SINGLE_QUERY(FOREACH(n, {MERGE(PATTERN(NODE("v", label_name)))})));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

    std::list<BaseOpChecker *> on_match{new ExpectScanAllByLabel()};
    std::list<BaseOpChecker *> on_create{new ExpectCreateNode()};

    auto create = ExpectMerge(on_match, on_create);
    std::list<BaseOpChecker *> updates{&create};
    std::list<BaseOpChecker *> input;
    CheckPlan(planner.plan(), symbol_table, ExpectForeach(input, updates), ExpectEmptyResult());

    DeleteListContent(&on_match);
    DeleteListContent(&on_create);
  }
}

TEST_F(TestPlanner, SubqueryExpression) {
  // MATCH (n) WHERE exists((n)-[]-())
  FakeDbAccessor dba;
  {
    auto *query =
        QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                           WHERE(EXISTS(PATTERN(NODE("n"),
                                                EDGE("edge", memgraph::query::EdgeAtom::Direction::BOTH, {}, false),
                                                NODE("node", std::nullopt, false)))),
                           RETURN("n")));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    std::list<BaseOpChecker *> pattern_filter{new ExpectExpand(), new ExpectEvaluatePatternFilter()};

    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAll(),
              ExpectFilter(std::vector<std::list<BaseOpChecker *>>{pattern_filter}),
              ExpectProduce());

    DeleteListContent(&pattern_filter);
  }

  // MATCH (n) WHERE exists((n)-[:TYPE]-(:Two))
  {
    auto *query = QUERY(
        SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                     WHERE(EXISTS(PATTERN(NODE("n"),
                                          EDGE("edge", memgraph::query::EdgeAtom::Direction::BOTH, {"TYPE"}, false),
                                          NODE("node", "Two", false)))),
                     RETURN("n")));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    std::list<BaseOpChecker *> pattern_filter{
        new ExpectExpand(), new ExpectFilter(), new ExpectEvaluatePatternFilter()};

    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAll(),
              ExpectFilter(std::vector<std::list<BaseOpChecker *>>{pattern_filter}),
              ExpectProduce());

    DeleteListContent(&pattern_filter);
  }

  // MATCH (n) WHERE exists((n)-[:TYPE]-(:Two)) AND exists((n)-[]-())
  {
    auto *query = QUERY(
        SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                     WHERE(AND(EXISTS(PATTERN(NODE("n"),
                                              EDGE("edge", memgraph::query::EdgeAtom::Direction::BOTH, {"TYPE"}, false),
                                              NODE("node", "Two", false))),
                               EXISTS(PATTERN(NODE("n"),
                                              EDGE("edge2", memgraph::query::EdgeAtom::Direction::BOTH, {}, false),
                                              NODE("node2", std::nullopt, false))))),
                     RETURN("n")));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    std::list<BaseOpChecker *> pattern_filter_with_types{
        new ExpectExpand(), new ExpectFilter(), new ExpectEvaluatePatternFilter()};
    std::list<BaseOpChecker *> pattern_filter_without_types{new ExpectExpand(), new ExpectEvaluatePatternFilter()};

    CheckPlan(
        planner.plan(),
        symbol_table,
        ExpectScanAll(),
        ExpectFilter(std::vector<std::list<BaseOpChecker *>>{pattern_filter_without_types, pattern_filter_with_types}),
        ExpectProduce());

    DeleteListContent(&pattern_filter_with_types);
    DeleteListContent(&pattern_filter_without_types);
  }

  // MATCH (n) WHERE n.prop = 1 AND exists((n)-[:TYPE]-(:Two))
  {
    auto property = dba.Property("prop");
    auto *query = QUERY(
        SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                     WHERE(AND(EXISTS(PATTERN(NODE("n"),
                                              EDGE("edge", memgraph::query::EdgeAtom::Direction::BOTH, {"TYPE"}, false),
                                              NODE("node", "Two", false))),
                               PROPERTY_LOOKUP(dba, "n", property))),
                     RETURN("n")));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    std::list<BaseOpChecker *> pattern_filter{
        new ExpectExpand(), new ExpectFilter(), new ExpectEvaluatePatternFilter()};

    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAll(),
              ExpectFilter(std::vector<std::list<BaseOpChecker *>>{pattern_filter}),
              ExpectProduce());

    DeleteListContent(&pattern_filter);
  }

  // MATCH (n) WHERE exists((n)-[:TYPE]-(:Two)) OR exists((n)-[]-())
  {
    auto *query = QUERY(
        SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                     WHERE(OR(EXISTS(PATTERN(NODE("n"),
                                             EDGE("edge", memgraph::query::EdgeAtom::Direction::BOTH, {"TYPE"}, false),
                                             NODE("node", "Two", false))),
                              EXISTS(PATTERN(NODE("n"),
                                             EDGE("edge2", memgraph::query::EdgeAtom::Direction::BOTH, {}, false),
                                             NODE("node2", std::nullopt, false))))),
                     RETURN("n")));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    std::list<BaseOpChecker *> pattern_filter_with_types{
        new ExpectExpand(), new ExpectFilter(), new ExpectEvaluatePatternFilter()};
    std::list<BaseOpChecker *> pattern_filter_without_types{new ExpectExpand(), new ExpectEvaluatePatternFilter()};

    CheckPlan(
        planner.plan(),
        symbol_table,
        ExpectScanAll(),
        ExpectFilter(std::vector<std::list<BaseOpChecker *>>{pattern_filter_with_types, pattern_filter_without_types}),
        ExpectProduce());

    DeleteListContent(&pattern_filter_with_types);
    DeleteListContent(&pattern_filter_without_types);
  }
}

TEST_F(TestPlanner, Subqueries) {
  // MATCH (n) CALL { MATCH (m) RETURN (m) } RETURN n, m
  FakeDbAccessor dba;
  {
    auto *subquery = SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN("n"));
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m"))), CALL_SUBQUERY(subquery), RETURN("m", "n")));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    std::list<BaseOpChecker *> subquery_plan{new ExpectScanAll(), new ExpectProduce()};

    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectApply(subquery_plan), ExpectProduce());

    DeleteListContent(&subquery_plan);
  }

  // MATCH (n) CALL { MATCH (m)-[r]->(n) RETURN (m) } RETURN n, m
  {
    auto *subquery = SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r", Direction::OUT), NODE("m"))), RETURN("n"));
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m"))), CALL_SUBQUERY(subquery), RETURN("m", "n")));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    std::list<BaseOpChecker *> subquery_plan{new ExpectScanAll(), new ExpectExpand(), new ExpectProduce()};

    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectApply(subquery_plan), ExpectProduce());

    DeleteListContent(&subquery_plan);
  }

  // MATCH (n) CALL { MATCH (p)-[r]->(s) WHERE s.prop = 2 RETURN (p) } RETURN n, p
  {
    auto property = dba.Property("prop");
    auto *subquery = SINGLE_QUERY(MATCH(PATTERN(NODE("p"), EDGE("r", Direction::OUT), NODE("s"))),
                                  WHERE(EQ(PROPERTY_LOOKUP(dba, "s", property), LITERAL(2))),
                                  RETURN("p"));
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), CALL_SUBQUERY(subquery), RETURN("n", "p")));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    std::list<BaseOpChecker *> subquery_plan{
        new ExpectScanAll(), new ExpectExpand(), new ExpectFilter(), new ExpectProduce()};

    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectApply(subquery_plan), ExpectProduce());

    DeleteListContent(&subquery_plan);
  }

  // MATCH (m) CALL { MATCH (n) CALL { MATCH (o) RETURN o } RETURN n, o } RETURN m, n, o
  {
    auto *subquery_inside_subquery = SINGLE_QUERY(MATCH(PATTERN(NODE("o"))), RETURN("o"));
    auto *subquery = SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), CALL_SUBQUERY(subquery_inside_subquery), RETURN("n", "o"));
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m"))), CALL_SUBQUERY(subquery), RETURN("m", "n", "o")));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    std::list<BaseOpChecker *> subquery_inside_subquery_plan{new ExpectScanAll(), new ExpectProduce()};
    std::list<BaseOpChecker *> subquery_plan{
        new ExpectScanAll(), new ExpectApply(subquery_inside_subquery_plan), new ExpectProduce()};

    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectApply(subquery_plan), ExpectProduce());

    DeleteListContent(&subquery_plan);
    DeleteListContent(&subquery_inside_subquery_plan);
  }

  // MATCH (m) CALL { MATCH (n) RETURN n UNION MATCH (n) RETURN n } RETURN m, n
  {
    auto *subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN("n")),
                           UNION_ALL(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN("n"))));
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m"))), CALL_SUBQUERY(subquery), RETURN("m", "n")));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

    std::list<BaseOpChecker *> left_subquery_part{new ExpectScanAll(), new ExpectProduce()};
    std::list<BaseOpChecker *> right_subquery_part{new ExpectScanAll(), new ExpectProduce()};
    std::list<BaseOpChecker *> subquery_plan{new ExpectUnion(left_subquery_part, right_subquery_part)};

    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectApply(subquery_plan), ExpectProduce());

    DeleteListContent(&subquery_plan);
    DeleteListContent(&left_subquery_part);
    DeleteListContent(&right_subquery_part);
  }
}

namespace {
std::vector<std::string> SymbolNames(const std::vector<Symbol> &symbols) {
  auto names = symbols | std::views::transform(&Symbol::name) | std::ranges::to<std::vector<std::string>>();
  std::ranges::sort(names);
  return names;
}

/// The conditional a `CALL (...) { WHEN ... }` plans: the subquery root of the first Apply.
Conditional *CallConditional(LogicalOperator &plan) {
  auto *call = FindOpOfType<Apply>(&plan);
  return call ? dynamic_cast<Conditional *>(call->subquery_.get()) : nullptr;
}
}  // namespace

// A conditional body is a Conditional with one branch per WHEN. A branch runs only on the rows that take it, so an
// untaken aggregating branch yields no row rather than an aggregate over nothing.
TEST_F(TestPlanner, ConditionalSubquery) {
  FakeDbAccessor dba;

  // UNWIND [1] AS i CALL (i) { WHEN i = 1 THEN MATCH (n) RETURN count(n) AS c ELSE RETURN 0 AS c } RETURN i, c
  {
    auto *count = COUNT(IDENT("n"), false);
    auto *branches =
        WHEN_BRANCHES({EQ(IDENT("i"), LITERAL(1)), SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(count, AS("c")))},
                      {nullptr, SINGLE_QUERY(RETURN(LITERAL(0), AS("c")))});
    auto *query = QUERY(SINGLE_QUERY(UNWIND(LIST(LITERAL(1)), AS("i")),
                                     CALL_SUBQUERY_SCOPED(branches, std::vector<std::string>{"i"}),
                                     RETURN("i", "c")));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    auto *call = FindOpOfType<Apply>(&planner.plan());
    ASSERT_NE(call, nullptr);
    EXPECT_EQ(call->on_empty_branch_, OnEmptyBranch::kDropRow);
    EXPECT_STREQ(call->subquery_->GetTypeInfo().name, "Conditional");

    auto aggregate = ExpectAggregate({count}, {});
    std::list<BaseOpChecker *> counting_branch{new ExpectScanAll(), &aggregate, new ExpectProduce()};
    std::list<BaseOpChecker *> else_branch{new ExpectProduce()};
    std::list<BaseOpChecker *> body{new ExpectConditional({counting_branch, else_branch})};
    CheckPlan(planner.plan(), symbol_table, ExpectUnwind(), ExpectApply(body), ExpectProduce());
    counting_branch.remove(&aggregate);
    for (auto *list : {&counting_branch, &else_branch, &body}) DeleteListContent(list);

    auto *root = CallConditional(planner.plan());
    ASSERT_NE(root, nullptr);
    // No branch returns the import, so it is no column; the caller keeps its value.
    EXPECT_EQ(SymbolNames(root->output_symbols_), (std::vector<std::string>{"c"}));
    ASSERT_EQ(root->branches_.size(), 2);
    for (const auto &branch : root->branches_) {
      ASSERT_EQ(branch.columns.size(), 1);
      EXPECT_EQ(branch.columns[0].to.name(), "c");
    }
    EXPECT_EQ(root->branches_[1].predicate, nullptr);
  }

  // UNWIND [1] AS i CALL (i) { WHEN i = 1 THEN CREATE (n) RETURN 1 AS x } IN TRANSACTIONS OF 1 ROWS RETURN x
  // A branch inherits the CALL's commit frequency, as a plain body does: its RETURN commits periodically.
  {
    auto *branches = WHEN_BRANCHES(
        {EQ(IDENT("i"), LITERAL(1)), SINGLE_QUERY(CREATE(PATTERN(NODE("n"))), RETURN(LITERAL(1), AS("x")))});
    auto *call = CALL_PERIODIC_SUBQUERY(branches, COMMIT_FREQUENCY(LITERAL(1)));
    call->has_variable_scope_ = true;
    call->scoped_variables_.push_back(storage.template Create<memgraph::query::NamedExpression>("i", IDENT("i")));
    auto *query = QUERY(SINGLE_QUERY(UNWIND(LIST(LITERAL(1)), AS("i")), call, RETURN("x")));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    auto *periodic = FindOpOfType<PeriodicSubquery>(&planner.plan());
    ASSERT_NE(periodic, nullptr);
    auto *root = dynamic_cast<Conditional *>(periodic->subquery_.get());
    ASSERT_NE(root, nullptr);
    ASSERT_EQ(root->branches_.size(), 1);
    auto *branch = dynamic_cast<Produce *>(root->branches_[0].plan.get());
    ASSERT_NE(branch, nullptr);
    EXPECT_TRUE(dynamic_cast<PeriodicCommit *>(branch->input().get()));
  }

  // UNWIND [1] AS i CALL (i) { WHEN i = 1 THEN CREATE (n) } RETURN i - a RETURN-less body keeps every outer row.
  {
    auto *branches = WHEN_BRANCHES({EQ(IDENT("i"), LITERAL(1)), SINGLE_QUERY(CREATE(PATTERN(NODE("n"))))});
    auto *query = QUERY(SINGLE_QUERY(
        UNWIND(LIST(LITERAL(1)), AS("i")), CALL_SUBQUERY_SCOPED(branches, std::vector<std::string>{"i"}), RETURN("i")));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    auto *call = FindOpOfType<Apply>(&planner.plan());
    ASSERT_NE(call, nullptr);
    EXPECT_EQ(call->on_empty_branch_, OnEmptyBranch::kPassRow);
    EXPECT_TRUE(dynamic_cast<EmptyResult *>(call->subquery_.get()));
  }
}

// A subquery predicate is a deferred fold in its own predicate's list, so the operator pulls it only when an earlier
// predicate was not true.
TEST_F(TestPlanner, ConditionalPredicateSubqueryIsDeferred) {
  FakeDbAccessor dba;
  // MATCH (a) CALL (a) { WHEN a.k = 1 THEN RETURN 1 AS x WHEN EXISTS { (a)-->() } THEN RETURN 2 AS x } RETURN x
  auto k = dba.Property("k");
  auto *exists = EXISTS(PATTERN(NODE("a"), EDGE("r", Direction::OUT, {}, false), NODE("m", std::nullopt, false)));
  auto *branches =
      WHEN_BRANCHES({EQ(PROPERTY_LOOKUP(dba, "a", k), LITERAL(1)), SINGLE_QUERY(RETURN(LITERAL(1), AS("x")))},
                    {exists, SINGLE_QUERY(RETURN(LITERAL(2), AS("x")))});
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("a"))), CALL_SUBQUERY_SCOPED(branches, std::vector<std::string>{"a"}), RETURN("x")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *root = CallConditional(planner.plan());
  ASSERT_NE(root, nullptr);
  ASSERT_EQ(root->branches_.size(), 2);
  EXPECT_TRUE(root->branches_[0].pattern_filters.empty());
  ASSERT_EQ(root->branches_[1].pattern_filters.size(), 1);
  auto *fold = dynamic_cast<EvaluatePatternFilter *>(root->branches_[1].pattern_filters[0].get());
  ASSERT_NE(fold, nullptr);
  EXPECT_EQ(fold->output_symbol_, symbol_table.at(*exists));
  EXPECT_EQ(fold->fold_, Fold::kBool);
}

// A predicate filter whose symbols the conditional does not bind would plan to no fold, and the predicate would then
// read an unwritten slot at runtime; the planner refuses it instead.
TEST_F(TestPlanner, ConditionalUnboundPredicateThrows) {
  FakeDbAccessor dba;
  // MATCH (a) CALL (a) { WHEN EXISTS { (a)-->() } THEN RETURN 1 AS x } RETURN x, its filter naming one more symbol
  auto *branches =
      WHEN_BRANCHES({EXISTS(PATTERN(NODE("a"), EDGE("r", Direction::OUT, {}, false), NODE("m", std::nullopt, false))),
                     SINGLE_QUERY(RETURN(LITERAL(1), AS("x")))});
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("a"))), CALL_SUBQUERY_SCOPED(branches, std::vector<std::string>{"a"}), RETURN("x")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planning_context = MakePlanningContext(&storage, &symbol_table, query, &dba);
  auto query_parts = CollectQueryParts(symbol_table, storage, query, false);
  auto &body = query_parts.query_parts[0].single_query_parts[0].subqueries[0]->query_parts[0];
  ASSERT_NE(body.conditional, nullptr);
  auto &filters = body.conditional->branches[0].predicate_filters;
  ASSERT_NE(filters.begin(), filters.end());
  filters.begin()->used_symbols.insert(symbol_table.CreateSymbol("ghost", false));
  try {
    MakeLogicalPlanForSingleQuery<RuleBasedPlanner>(query_parts, &planning_context);
    FAIL() << "expected a planner bug";
  } catch (const memgraph::query::QueryException &e) {
    EXPECT_THAT(e.what(), ::testing::HasSubstr("A WHEN predicate reads a symbol the conditional does not bind."));
  }
}

// Each rewriter reaches a conditional's branches and its predicates' folds, with the imports bound.
TEST_F(TestPlanner, ConditionalRewritersReachBranchesAndFolds) {
  FakeDbAccessor dba;
  auto label = dba.Label("L");
  auto p = dba.Property("p");
  auto edge_type = dba.EdgeType("T");
  dba.SetIndexCount(label, 1);
  dba.SetIndexCount(label, p, 1);
  dba.SetIndexCount(edge_type, 1);
  dba.SetIndexCount(edge_type, p, 1);
  auto names_of = [&](memgraph::query::CypherQuery *query) {
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    return OpNames(&planner.plan());
  };
  using testing::Contains;

  // UNWIND [1] AS i CALL (i) { WHEN i = 1 THEN MATCH (n:L) RETURN n ELSE RETURN null AS n } RETURN n
  {
    auto *branches =
        WHEN_BRANCHES({EQ(IDENT("i"), LITERAL(1)), SINGLE_QUERY(MATCH(PATTERN(NODE("n", "L"))), RETURN("n"))},
                      {nullptr, SINGLE_QUERY(RETURN(LITERAL(memgraph::query::TypedValue()), AS("n")))});
    auto *query = QUERY(SINGLE_QUERY(
        UNWIND(LIST(LITERAL(1)), AS("i")), CALL_SUBQUERY_SCOPED(branches, std::vector<std::string>{"i"}), RETURN("n")));
    EXPECT_THAT(names_of(query), Contains("ScanAllByLabel"));
  }
  // UNWIND [1] AS i CALL (i) { WHEN EXISTS { MATCH (m:L) } THEN RETURN 1 AS x } RETURN x
  {
    auto *exists_body = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m", "L")))));
    auto *branches = WHEN_BRANCHES({EXISTS_SUBQUERY(exists_body), SINGLE_QUERY(RETURN(LITERAL(1), AS("x")))});
    auto *query = QUERY(SINGLE_QUERY(
        UNWIND(LIST(LITERAL(1)), AS("i")), CALL_SUBQUERY_SCOPED(branches, std::vector<std::string>{"i"}), RETURN("x")));
    EXPECT_THAT(names_of(query), Contains("ScanAllByLabel"));
  }
  // MATCH (a) CALL (a) { WHEN true THEN MATCH (m:L) WHERE m.p = a.p RETURN m } RETURN m
  {
    auto *branches = WHEN_BRANCHES({LITERAL(true),
                                    SINGLE_QUERY(MATCH(PATTERN(NODE("m", "L"))),
                                                 WHERE(EQ(PROPERTY_LOOKUP(dba, "m", p), PROPERTY_LOOKUP(dba, "a", p))),
                                                 RETURN("m"))});
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(PATTERN(NODE("a"))), CALL_SUBQUERY_SCOPED(branches, std::vector<std::string>{"a"}), RETURN("m")));
    EXPECT_THAT(names_of(query), Contains("ScanAllByLabelProperties"));
  }
  // MATCH (a) CALL (a) { WHEN EXISTS { MATCH (m:L) WHERE m.p = a.p } THEN RETURN 1 AS x } RETURN x
  {
    auto *exists_body = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m", "L"))),
                                           WHERE(EQ(PROPERTY_LOOKUP(dba, "m", p), PROPERTY_LOOKUP(dba, "a", p)))));
    auto *branches = WHEN_BRANCHES({EXISTS_SUBQUERY(exists_body), SINGLE_QUERY(RETURN(LITERAL(1), AS("x")))});
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(PATTERN(NODE("a"))), CALL_SUBQUERY_SCOPED(branches, std::vector<std::string>{"a"}), RETURN("x")));
    EXPECT_THAT(names_of(query), Contains("ScanAllByLabelProperties"));
  }
  // UNWIND [1] AS i CALL (i) { WHEN true THEN MATCH ()-[r:T]->() RETURN r } RETURN r
  {
    auto *branches = WHEN_BRANCHES(
        {LITERAL(true),
         SINGLE_QUERY(MATCH(PATTERN(NODE("anon1"), EDGE("r", Direction::OUT, {"T"}), NODE("anon2"))), RETURN("r"))});
    auto *query = QUERY(SINGLE_QUERY(
        UNWIND(LIST(LITERAL(1)), AS("i")), CALL_SUBQUERY_SCOPED(branches, std::vector<std::string>{"i"}), RETURN("r")));
    EXPECT_THAT(names_of(query), Contains("ScanAllByEdgeType"));
  }
  // UNWIND [1] AS i CALL (i) { WHEN true THEN MATCH (x)-[r1]->(y), (z)-[r2]->(w) WHERE z.p = x.p RETURN x } RETURN x
  {
    auto *branches = WHEN_BRANCHES(
        {LITERAL(true),
         SINGLE_QUERY(MATCH(PATTERN(NODE("x"), EDGE("r1"), NODE("y")), PATTERN(NODE("z"), EDGE("r2"), NODE("w"))),
                      WHERE(EQ(PROPERTY_LOOKUP(dba, "z", p), PROPERTY_LOOKUP(dba, "x", p))),
                      RETURN("x"))});
    auto *query = QUERY(SINGLE_QUERY(
        UNWIND(LIST(LITERAL(1)), AS("i")), CALL_SUBQUERY_SCOPED(branches, std::vector<std::string>{"i"}), RETURN("x")));
    EXPECT_THAT(names_of(query), Contains("HashJoin"));
  }
  // UNWIND [1] AS i CALL (i) { WHEN EXISTS { MATCH ()-[r:T]->() } THEN RETURN 1 AS x } RETURN x
  {
    auto *exists_body =
        QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("anon1"), EDGE("r", Direction::OUT, {"T"}), NODE("anon2")))));
    auto *branches = WHEN_BRANCHES({EXISTS_SUBQUERY(exists_body), SINGLE_QUERY(RETURN(LITERAL(1), AS("x")))});
    auto *query = QUERY(SINGLE_QUERY(
        UNWIND(LIST(LITERAL(1)), AS("i")), CALL_SUBQUERY_SCOPED(branches, std::vector<std::string>{"i"}), RETURN("x")));
    EXPECT_THAT(names_of(query), Contains("ScanAllByEdgeType"));
  }
  // MATCH (a) CALL (a) { WHEN true THEN MATCH ()-[r:T]->() WHERE r.p = a.p RETURN r } RETURN r
  {
    auto *branches =
        WHEN_BRANCHES({LITERAL(true),
                       SINGLE_QUERY(MATCH(PATTERN(NODE("anon1"), EDGE("r", Direction::OUT, {"T"}), NODE("anon2"))),
                                    WHERE(EQ(PROPERTY_LOOKUP(dba, "r", p), PROPERTY_LOOKUP(dba, "a", p))),
                                    RETURN("r"))});
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(PATTERN(NODE("a"))), CALL_SUBQUERY_SCOPED(branches, std::vector<std::string>{"a"}), RETURN("r")));
    EXPECT_THAT(names_of(query), Contains("ScanAllByEdgeTypeProperty"));
  }
  // UNWIND [1] AS i CALL (i) { WHEN EXISTS { MATCH (x)-[r1]->(y), (z)-[r2]->(w) WHERE z.p = x.p } THEN RETURN 1 AS o }
  // RETURN o
  {
    auto *exists_body =
        QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("x"), EDGE("r1"), NODE("y")), PATTERN(NODE("z"), EDGE("r2"), NODE("w"))),
                           WHERE(EQ(PROPERTY_LOOKUP(dba, "z", p), PROPERTY_LOOKUP(dba, "x", p)))));
    auto *branches = WHEN_BRANCHES({EXISTS_SUBQUERY(exists_body), SINGLE_QUERY(RETURN(LITERAL(1), AS("o")))});
    auto *query = QUERY(SINGLE_QUERY(
        UNWIND(LIST(LITERAL(1)), AS("i")), CALL_SUBQUERY_SCOPED(branches, std::vector<std::string>{"i"}), RETURN("o")));
    EXPECT_THAT(names_of(query), Contains("HashJoin"));
  }
}

// `OPTIONAL CALL` differs from `CALL` only in what the Apply does with an input row the branch returned nothing
// for, so the plan shape is identical and the mode plus the null-fill list carry the whole feature.
TEST_F(TestPlanner, OptionalSubquery) {
  FakeDbAccessor dba;

  // MATCH (n) OPTIONAL CALL (n) { MATCH (n)-[r]->(m) RETURN m } RETURN n, m
  {
    auto *subquery = SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r", Direction::OUT), NODE("m"))), RETURN("m"));
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                     OPTIONAL_CALL(CALL_SUBQUERY_SCOPED(subquery, std::vector<std::string>{"n"})),
                                     RETURN("n", "m")));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    std::list<BaseOpChecker *> branch{new ExpectScanAll(), new ExpectExpand(), new ExpectProduce()};
    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectApply(branch), ExpectProduce());
    DeleteListContent(&branch);

    auto *apply = FindOpOfType<Apply>(&planner.plan());
    ASSERT_NE(apply, nullptr);
    EXPECT_EQ(apply->on_empty_branch_, OnEmptyBranch::kPassRowWithNulls);
    EXPECT_EQ(SymbolNames(apply->null_symbols_), (std::vector<std::string>{"m"}));

    // The index rewriter clones the whole plan whenever it eliminates the root operator, so both new fields have to
    // survive Clone. A dropped `on_empty_branch_` would default back to dropping the row.
    auto const cloned = planner.plan().Clone(&storage);
    auto *cloned_apply = FindOpOfType<Apply>(cloned.get());
    ASSERT_NE(cloned_apply, nullptr);
    EXPECT_EQ(cloned_apply->on_empty_branch_, OnEmptyBranch::kPassRowWithNulls);
    EXPECT_EQ(SymbolNames(cloned_apply->null_symbols_), (std::vector<std::string>{"m"}));
  }

  // The same query without OPTIONAL keeps dropping the row, and has nothing to null.
  {
    auto *subquery = SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r", Direction::OUT), NODE("m"))), RETURN("m"));
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(PATTERN(NODE("n"))), CALL_SUBQUERY_SCOPED(subquery, std::vector<std::string>{"n"}), RETURN("n", "m")));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    auto *apply = FindOpOfType<Apply>(&planner.plan());
    ASSERT_NE(apply, nullptr);
    EXPECT_EQ(apply->on_empty_branch_, OnEmptyBranch::kDropRow);
    EXPECT_TRUE(apply->null_symbols_.empty());
  }

  // A unit body projects nothing, so OPTIONAL has nothing to null and the row passes either way.
  {
    auto *subquery = SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r", Direction::OUT), NODE("m"))),
                                  SET(PROPERTY_LOOKUP(dba, "m", dba.Property("prop")), LITERAL(1)));
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                     OPTIONAL_CALL(CALL_SUBQUERY_SCOPED(subquery, std::vector<std::string>{"n"})),
                                     RETURN("n")));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    auto *apply = FindOpOfType<Apply>(&planner.plan());
    ASSERT_NE(apply, nullptr);
    EXPECT_EQ(apply->on_empty_branch_, OnEmptyBranch::kPassRow);
    EXPECT_TRUE(apply->null_symbols_.empty());
  }

  // `RETURN *` projects the imported variable straight back out; nulling it would wipe the caller's row.
  {
    auto *subquery = SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r", Direction::OUT), NODE("m"))), RETURN("*"));
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                     OPTIONAL_CALL(CALL_SUBQUERY_SCOPED(subquery, std::vector<std::string>{"n"})),
                                     RETURN("n", "m")));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    auto *apply = FindOpOfType<Apply>(&planner.plan());
    ASSERT_NE(apply, nullptr);
    EXPECT_EQ(apply->on_empty_branch_, OnEmptyBranch::kPassRowWithNulls);
    auto const names = SymbolNames(apply->null_symbols_);
    EXPECT_THAT(names, testing::Contains("m"));
    EXPECT_THAT(names, testing::Not(testing::Contains("n")));
  }

  // A UNION body's projection is the union's symbols, not either arm's.
  {
    auto *subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("a"))), RETURN(IDENT("a"), AS("x"))),
                           UNION_ALL(SINGLE_QUERY(MATCH(PATTERN(NODE("b"))), RETURN(IDENT("b"), AS("x")))));
    auto *query =
        QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), OPTIONAL_CALL(CALL_SUBQUERY(subquery)), RETURN("n", "x")));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    auto *apply = FindOpOfType<Apply>(&planner.plan());
    ASSERT_NE(apply, nullptr);
    EXPECT_EQ(apply->on_empty_branch_, OnEmptyBranch::kPassRowWithNulls);
    EXPECT_EQ(SymbolNames(apply->null_symbols_), (std::vector<std::string>{"x"}));
  }

  // `IN TRANSACTIONS` plans a PeriodicSubquery instead, which carries the same two fields.
  {
    auto *subquery = SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r", Direction::OUT), NODE("m"))), RETURN("m"));
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                     OPTIONAL_CALL(CALL_PERIODIC_SUBQUERY(subquery, COMMIT_FREQUENCY(LITERAL(2)))),
                                     RETURN("n", "m")));

    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    auto *periodic = FindOpOfType<PeriodicSubquery>(&planner.plan());
    ASSERT_NE(periodic, nullptr);
    EXPECT_EQ(periodic->on_empty_branch_, OnEmptyBranch::kPassRowWithNulls);
    EXPECT_EQ(SymbolNames(periodic->null_symbols_), (std::vector<std::string>{"m"}));
  }
}

TEST_F(TestPlanner, SubqueryReturnAllIncludesSubquerySymbols) {
  FakeDbAccessor dba;
  // WITH 1 AS outer CALL { WITH 2 AS tmp RETURN tmp AS inner } RETURN *
  auto *subquery = SINGLE_QUERY(WITH(LITERAL(2), AS("tmp")), RETURN(IDENT("tmp"), AS("inner")));
  auto *query = QUERY(SINGLE_QUERY(WITH(LITERAL(1), AS("outer")), CALL_SUBQUERY(subquery), RETURN("*")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  // Check that the plan structure is correct: Produce -> Apply{Produce -> Produce} -> Once
  std::list<BaseOpChecker *> subquery_plan{new ExpectProduce(), new ExpectProduce()};
  CheckPlan(planner.plan(), symbol_table, ExpectProduce(), ExpectApply(subquery_plan), ExpectProduce());
  DeleteListContent(&subquery_plan);

  // Verify the outer Produce has BOTH symbols (outer and inner)
  // The fix ensures subquery output symbols are added to bound_symbols for RETURN *
  auto &plan = planner.plan();
  auto *outer_produce = dynamic_cast<Produce *>(&plan);
  ASSERT_NE(outer_produce, nullptr);

  // Extract the names from the named expressions
  std::set<std::string> output_names;
  for (const auto *named_expr : outer_produce->named_expressions_) {
    output_names.insert(named_expr->name_);
  }

  // RETURN * should expand to both 'inner' (from subquery) and 'outer' (from WITH)
  EXPECT_EQ(output_names.size(), 2);
  EXPECT_TRUE(output_names.count("inner")) << "RETURN * should include 'inner' from subquery";
  EXPECT_TRUE(output_names.count("outer")) << "RETURN * should include 'outer' from outer scope";
}

// A predicate on a variable imported into a scoped CALL must drive an index. The branch is rewritten
// by its own rewriter, so the imported symbol reaches it only via inherited_bound_symbols_.
TEST_F(TestPlanner, SubqueryScopedImportDrivesLabelPropertyIndex) {
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto property = PROPERTY_PAIR(dba, "property");

  // WITH ['a'] AS ids CALL (ids) { MATCH (n:label) WHERE n.property IN ids RETURN n } RETURN n
  auto *subquery = SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"))),
                                WHERE(IN_LIST(PROPERTY_LOOKUP(dba, "n", property), IDENT("ids"))),
                                RETURN("n"));
  auto *query = QUERY(SINGLE_QUERY(WITH(LIST(LITERAL("a")), AS("ids")),
                                   CALL_SUBQUERY_SCOPED(subquery, std::vector<std::string>{"ids"}),
                                   RETURN("n")));
  {
    // Without the index the same shape must stay ScanAll + Filter: nothing fabricates index usage.
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    std::list<BaseOpChecker *> branch{new ExpectScanAll(), new ExpectFilter(), new ExpectProduce()};
    CheckPlan(planner.plan(), symbol_table, ExpectProduce(), ExpectApply(branch), ExpectProduce());
    DeleteListContent(&branch);
  }
  {
    dba.SetIndexCount(label, property.second, 1);
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    // No Filter in the branch: the predicate is fully consumed by the scan.
    auto *fake_identifier = IDENT("fake");
    std::list<BaseOpChecker *> branch{
        new ExpectUnwind(),
        new ExpectScanAllByLabelProperties(label,
                                           std::vector{ms::PropertyPath{property.second}},
                                           std::vector{ExpressionRange::In(fake_identifier, nullptr)}),
        new ExpectProduce()};
    CheckPlan(planner.plan(), symbol_table, ExpectProduce(), ExpectApply(branch), ExpectProduce());
    DeleteListContent(&branch);

    // The checker compares bound expressions by type hash only, so pin the seek key separately: it
    // must be the Unwind's element symbol, not `ids` (the list itself).
    auto *apply = FindOpOfType<Apply>(&planner.plan());
    ASSERT_NE(apply, nullptr);
    auto *unwind = FindOpOfType<Unwind>(apply->subquery_.get());
    auto *scan = FindOpOfType<ScanAllByLabelProperties>(apply->subquery_.get());
    ASSERT_NE(unwind, nullptr);
    ASSERT_NE(scan, nullptr);
    ASSERT_EQ(scan->expression_ranges_.size(), 1U);
    ASSERT_TRUE(scan->expression_ranges_[0].lower_.has_value());
    auto *seek = memgraph::utils::Downcast<memgraph::query::Identifier>(scan->expression_ranges_[0].lower_->value());
    ASSERT_NE(seek, nullptr) << "seek key is not an Identifier";
    EXPECT_EQ(symbol_table.at(*seek), unwind->output_symbol_);
  }
}

// Plain equality, which reaches the scan directly rather than through the IN-list lowering.
TEST_F(TestPlanner, SubqueryScopedImportEqualityDrivesLabelPropertyIndex) {
  // WITH 'a' AS v CALL (v) { MATCH (n:label) WHERE n.property = v RETURN n } RETURN n
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto property = PROPERTY_PAIR(dba, "property");
  dba.SetIndexCount(label, property.second, 1);

  auto *subquery = SINGLE_QUERY(
      MATCH(PATTERN(NODE("n", "label"))), WHERE(EQ(PROPERTY_LOOKUP(dba, "n", property), IDENT("v"))), RETURN("n"));
  auto *query = QUERY(SINGLE_QUERY(
      WITH(LITERAL("a"), AS("v")), CALL_SUBQUERY_SCOPED(subquery, std::vector<std::string>{"v"}), RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *fake_identifier = IDENT("fake");
  std::list<BaseOpChecker *> branch{
      new ExpectScanAllByLabelProperties(
          label, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(fake_identifier)}),
      new ExpectProduce()};
  CheckPlan(planner.plan(), symbol_table, ExpectProduce(), ExpectApply(branch), ExpectProduce());
  DeleteListContent(&branch);
}

// id() lookups gate on bound symbols, so an imported symbol drives them too. The edge-type property
// path does not, because its candidate selection never consults the bound set.
TEST_F(TestPlanner, SubqueryScopedImportDrivesIdIndex) {
  FakeDbAccessor dba;
  {
    // WITH 0 AS v CALL (v) { MATCH (n) WHERE id(n) = v RETURN n } RETURN n
    auto *subquery = SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(EQ(FN("id", IDENT("n")), IDENT("v"))), RETURN("n"));
    auto *query = QUERY(SINGLE_QUERY(
        WITH(LITERAL(0), AS("v")), CALL_SUBQUERY_SCOPED(subquery, std::vector<std::string>{"v"}), RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    std::list<BaseOpChecker *> branch{new ExpectScanAllById(), new ExpectProduce()};
    CheckPlan(planner.plan(), symbol_table, ExpectProduce(), ExpectApply(branch), ExpectProduce());
    DeleteListContent(&branch);
  }
  {
    // WITH 0 AS v CALL (v) { MATCH ()-[e]->() WHERE id(e) = v RETURN e } RETURN e
    auto *subquery =
        SINGLE_QUERY(MATCH(PATTERN(NODE("anon1"), EDGE("e", memgraph::query::EdgeAtom::Direction::OUT), NODE("anon2"))),
                     WHERE(EQ(FN("id", IDENT("e")), IDENT("v"))),
                     RETURN("e"));
    auto *query = QUERY(SINGLE_QUERY(
        WITH(LITERAL(0), AS("v")), CALL_SUBQUERY_SCOPED(subquery, std::vector<std::string>{"v"}), RETURN("e")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    std::list<BaseOpChecker *> branch{new ExpectScanAllByEdgeId(), new ExpectProduce()};
    CheckPlan(planner.plan(), symbol_table, ExpectProduce(), ExpectApply(branch), ExpectProduce());
    DeleteListContent(&branch);
  }
}

// ScanAllByEdgeId carries no edge type and no node identity, so patterns constraining either must
// keep their Expand. The untyped form above still gets the id scan.
TEST_F(TestPlanner, SubqueryScopedImportEdgeIdKeepsPatternConstraints) {
  FakeDbAccessor dba;
  auto expect_no_edge_id_scan = [&](memgraph::query::CypherQuery *query) {
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    std::list<BaseOpChecker *> branch{new ExpectScanAll(), new ExpectExpand(), new ExpectFilter(), new ExpectProduce()};
    CheckPlan(planner.plan(), symbol_table, ExpectProduce(), ExpectApply(branch), ExpectProduce());
    DeleteListContent(&branch);
  };
  {
    // WITH 0 AS v CALL (v) { MATCH (x)-[e:type]->(y) WHERE id(e) = v RETURN e } RETURN e
    auto *subquery = SINGLE_QUERY(
        MATCH(PATTERN(NODE("x"), EDGE("e", memgraph::query::EdgeAtom::Direction::OUT, {"type"}), NODE("y"))),
        WHERE(EQ(FN("id", IDENT("e")), IDENT("v"))),
        RETURN("e"));
    expect_no_edge_id_scan(QUERY(SINGLE_QUERY(
        WITH(LITERAL(0), AS("v")), CALL_SUBQUERY_SCOPED(subquery, std::vector<std::string>{"v"}), RETURN("e"))));
  }
  {
    // Repeated node symbol: WITH 0 AS v CALL (v) { MATCH (x)-[e]->(x) WHERE id(e) = v RETURN e } RETURN e
    auto *subquery =
        SINGLE_QUERY(MATCH(PATTERN(NODE("x"), EDGE("e", memgraph::query::EdgeAtom::Direction::OUT), NODE("x"))),
                     WHERE(EQ(FN("id", IDENT("e")), IDENT("v"))),
                     RETURN("e"));
    expect_no_edge_id_scan(QUERY(SINGLE_QUERY(
        WITH(LITERAL(0), AS("v")), CALL_SUBQUERY_SCOPED(subquery, std::vector<std::string>{"v"}), RETURN("e"))));
  }
}

// The scanned symbol is in the filter's value, so is_symbol_in_value_ must still block the index.
TEST_F(TestPlanner, SubqueryScopedImportSelfReferentialFilterNoIndex) {
  // WITH 1 AS x CALL (x) { MATCH (n:label) WHERE n.property = x + n.other RETURN n } RETURN n
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto property = PROPERTY_PAIR(dba, "property");
  auto other = PROPERTY_PAIR(dba, "other");
  dba.SetIndexCount(label, 1);
  dba.SetIndexCount(label, property.second, 1);

  auto *subquery =
      SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"))),
                   WHERE(EQ(PROPERTY_LOOKUP(dba, "n", property), ADD(IDENT("x"), PROPERTY_LOOKUP(dba, "n", other)))),
                   RETURN("n"));
  auto *query = QUERY(SINGLE_QUERY(
      WITH(LITERAL(1), AS("x")), CALL_SUBQUERY_SCOPED(subquery, std::vector<std::string>{"x"}), RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> branch{new ExpectScanAllByLabel(), new ExpectFilter(), new ExpectProduce()};
  CheckPlan(planner.plan(), symbol_table, ExpectProduce(), ExpectApply(branch), ExpectProduce());
  DeleteListContent(&branch);
}

// An import outlives a WITH that drops its name, so the next pattern expands from it, never re-scans.
TEST_F(TestPlanner, SubqueryScopedImportSurvivesIntermediateWith) {
  // MATCH (m) CALL (m) { MATCH (m)-[r]-(a) WITH a MATCH (m)-[r2]-(b) RETURN a, b } RETURN a, b
  FakeDbAccessor dba;
  auto *subquery = SINGLE_QUERY(MATCH(PATTERN(NODE("m"), EDGE("r"), NODE("a"))),
                                WITH("a"),
                                MATCH(PATTERN(NODE("m"), EDGE("r2"), NODE("b"))),
                                RETURN("a", "b"));
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("m"))), CALL_SUBQUERY_SCOPED(subquery, std::vector<std::string>{"m"}), RETURN("a", "b")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  // No ExpectScanAll before the second ExpectExpand: `m` is still bound.
  std::list<BaseOpChecker *> branch{new ExpectExpand(), new ExpectProduce(), new ExpectExpand(), new ExpectProduce()};
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectApply(branch), ExpectProduce());
  DeleteListContent(&branch);
}

// `CALL (*) { ... }` imports the same way, through all_variables_scoped_.
TEST_F(TestPlanner, SubqueryScopedAllImportSurvivesIntermediateWith) {
  // MATCH (m) CALL (*) { MATCH (m)-[r]-(a) WITH a MATCH (m)-[r2]-(b) RETURN a, b } RETURN a, b
  FakeDbAccessor dba;
  auto *subquery = SINGLE_QUERY(MATCH(PATTERN(NODE("m"), EDGE("r"), NODE("a"))),
                                WITH("a"),
                                MATCH(PATTERN(NODE("m"), EDGE("r2"), NODE("b"))),
                                RETURN("a", "b"));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m"))), CALL_SUBQUERY_SCOPED_ALL(subquery), RETURN("a", "b")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> branch{new ExpectExpand(), new ExpectProduce(), new ExpectExpand(), new ExpectProduce()};
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectApply(branch), ExpectProduce());
  DeleteListContent(&branch);
}

// The legacy leading-WITH form imports nothing, so the name after the WITH is fresh and gets scanned.
// Plans identically before and after the fix: this guards the intended divergence, not the defect.
TEST_F(TestPlanner, SubqueryLegacyImportDoesNotSurviveIntermediateWith) {
  // MATCH (m) CALL { WITH m MATCH (m)-[r]-(a) WITH a MATCH (m)-[r2]-(b) RETURN a, b } RETURN a, b
  FakeDbAccessor dba;
  auto *subquery = SINGLE_QUERY(WITH("m"),
                                MATCH(PATTERN(NODE("m"), EDGE("r"), NODE("a"))),
                                WITH("a"),
                                MATCH(PATTERN(NODE("m"), EDGE("r2"), NODE("b"))),
                                RETURN("a", "b"));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m"))), CALL_SUBQUERY(subquery), RETURN("a", "b")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> branch{new ExpectProduce(),
                                    new ExpectExpand(),
                                    new ExpectProduce(),
                                    new ExpectScanAll(),
                                    new ExpectExpand(),
                                    new ExpectProduce()};
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectApply(branch), ExpectProduce());
  DeleteListContent(&branch);
}

// A nested `CALL (*) { ... }` builds its imports from the bound set, so the preserved one must reach it.
TEST_F(TestPlanner, SubqueryScopedImportReachesNestedScopedAllAfterWith) {
  // MATCH (m) CALL (m) { MATCH (m)-[r]-(a) WITH a CALL (*) { MATCH (m)-[r2]-(b) RETURN b }
  //                      RETURN a, b } RETURN a, b
  FakeDbAccessor dba;
  auto *nested = SINGLE_QUERY(MATCH(PATTERN(NODE("m"), EDGE("r2"), NODE("b"))), RETURN("b"));
  auto *subquery = SINGLE_QUERY(
      MATCH(PATTERN(NODE("m"), EDGE("r"), NODE("a"))), WITH("a"), CALL_SUBQUERY_SCOPED_ALL(nested), RETURN("a", "b"));
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("m"))), CALL_SUBQUERY_SCOPED(subquery, std::vector<std::string>{"m"}), RETURN("a", "b")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> nested_branch{new ExpectExpand(), new ExpectProduce()};
  std::list<BaseOpChecker *> branch{
      new ExpectExpand(), new ExpectProduce(), new ExpectApply(nested_branch), new ExpectProduce()};
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectApply(branch), ExpectProduce());
  DeleteListContent(&branch);
  DeleteListContent(&nested_branch);
}

// The import keeps its outer symbol, so listing it in `optional_symbols_` would null the outer slot on a
// miss - `Apply` shares the frame. Hence the assertion that only the edge and far node are listed.
TEST_F(TestPlanner, SubqueryScopedImportNotNulledByOptionalMatchAfterWith) {
  // MATCH (m) CALL (m) { MATCH (m)-[r]-(a) WITH a OPTIONAL MATCH (m)-[r2]-(b) RETURN a, b } RETURN a, b
  FakeDbAccessor dba;
  auto *opt_edge = EDGE("r2");
  auto *opt_node = NODE("b");
  auto *subquery = SINGLE_QUERY(MATCH(PATTERN(NODE("m"), EDGE("r"), NODE("a"))),
                                WITH("a"),
                                OPTIONAL_MATCH(PATTERN(NODE("m"), opt_edge, opt_node)),
                                RETURN("a", "b"));
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("m"))), CALL_SUBQUERY_SCOPED(subquery, std::vector<std::string>{"m"}), RETURN("a", "b")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  // Only the edge and the far node are new; `m` stays bound, so it is never null-filled.
  std::vector<Symbol> optional_symbols{symbol_table.at(*opt_edge->identifier_),
                                       symbol_table.at(*opt_node->identifier_)};
  std::list<BaseOpChecker *> optional_branch{new ExpectExpand()};
  std::list<BaseOpChecker *> branch{new ExpectExpand(),
                                    new ExpectProduce(),
                                    new ExpectOptional(optional_symbols, optional_branch),
                                    new ExpectProduce()};
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectApply(branch), ExpectProduce());
  DeleteListContent(&branch);
  DeleteListContent(&optional_branch);
}

// A nested legacy `CALL { WITH ... }` clears the import set; without the restore the next WITH drops it.
TEST_F(TestPlanner, SubqueryScopedImportRestoredAfterNestedLegacySubquery) {
  // MATCH (m) CALL (m) { MATCH (m)-[r]-(a) CALL { WITH a MATCH (a)-[r3]-(c) RETURN c }
  //                      WITH a MATCH (m)-[r2]-(b) RETURN a, b } RETURN a, b
  FakeDbAccessor dba;
  auto *nested = SINGLE_QUERY(WITH("a"), MATCH(PATTERN(NODE("a"), EDGE("r3"), NODE("c"))), RETURN("c"));
  auto *subquery = SINGLE_QUERY(MATCH(PATTERN(NODE("m"), EDGE("r"), NODE("a"))),
                                CALL_SUBQUERY(nested),
                                WITH("a"),
                                MATCH(PATTERN(NODE("m"), EDGE("r2"), NODE("b"))),
                                RETURN("a", "b"));
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("m"))), CALL_SUBQUERY_SCOPED(subquery, std::vector<std::string>{"m"}), RETURN("a", "b")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  // No ExpectScanAll before the last ExpectExpand: `m` is bound again once the nested body is planned.
  std::list<BaseOpChecker *> nested_branch{new ExpectProduce(), new ExpectExpand(), new ExpectProduce()};
  std::list<BaseOpChecker *> branch{
      new ExpectExpand(), new ExpectApply(nested_branch), new ExpectProduce(), new ExpectExpand(), new ExpectProduce()};
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectApply(branch), ExpectProduce());
  DeleteListContent(&branch);
  DeleteListContent(&nested_branch);
}

// A named expression may redeclare an import's name; the import must stay suppressed, not coexist with
// the shadow. Plans identically before and after the fix - it guards `GenWith`'s shadow check, without
// which `WITH *` projects `m` twice.
TEST_F(TestPlanner, SubqueryScopedImportShadowedByNamedExpressionIsNotProjectedTwice) {
  // MATCH (m) CALL (m) { MATCH (m)-[r]-(a) WITH a, a AS m WITH * RETURN a } RETURN a
  FakeDbAccessor dba;
  auto *subquery = SINGLE_QUERY(MATCH(PATTERN(NODE("m"), EDGE("r"), NODE("a"))),
                                WITH(NEXPR("a", IDENT("a")), NEXPR("m", IDENT("a"))),
                                WITH("*"),
                                RETURN("a"));
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("m"))), CALL_SUBQUERY_SCOPED(subquery, std::vector<std::string>{"m"}), RETURN("a")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> branch{
      new ExpectExpand(), new ExpectProduce(), new ExpectProduceColumns({"a", "m"}), new ExpectProduce()};
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectApply(branch), ExpectProduce());
  DeleteListContent(&branch);
}

// An unshadowed import is still in scope at a trailing `RETURN *`, so `*` projects it as a column.
TEST_F(TestPlanner, SubqueryScopedImportProjectedByReturnStarAfterWith) {
  // MATCH (m) CALL (m) { MATCH (m)-[r]-(a) WITH a RETURN * } RETURN a
  FakeDbAccessor dba;
  auto *subquery = SINGLE_QUERY(MATCH(PATTERN(NODE("m"), EDGE("r"), NODE("a"))), WITH("a"), RETURN("*"));
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("m"))), CALL_SUBQUERY_SCOPED(subquery, std::vector<std::string>{"m"}), RETURN("a")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> branch{new ExpectExpand(), new ExpectProduce(), new ExpectProduceColumns({"a", "m"})};
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectApply(branch), ExpectProduce());
  DeleteListContent(&branch);
}

// The import set is not reset per query part, so every UNION branch keeps it, as SymbolGenerator does.
TEST_F(TestPlanner, SubqueryScopedImportSurvivesIntermediateWithInEveryUnionBranch) {
  // MATCH (m) CALL (m) { MATCH (m)-[r]-(a) WITH a MATCH (m)-[r2]-(b) RETURN b
  //                      UNION ALL
  //                      MATCH (m)-[r3]-(c) WITH c MATCH (m)-[r4]-(d) RETURN d AS b } RETURN b
  FakeDbAccessor dba;
  auto *subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m"), EDGE("r"), NODE("a"))),
                                      WITH("a"),
                                      MATCH(PATTERN(NODE("m"), EDGE("r2"), NODE("b"))),
                                      RETURN("b")),
                         UNION_ALL(SINGLE_QUERY(MATCH(PATTERN(NODE("m"), EDGE("r3"), NODE("c"))),
                                                WITH("c"),
                                                MATCH(PATTERN(NODE("m"), EDGE("r4"), NODE("d"))),
                                                RETURN(NEXPR("b", IDENT("d"))))));
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("m"))), CALL_SUBQUERY_SCOPED(subquery, std::vector<std::string>{"m"}), RETURN("b")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  // Neither branch re-scans `m`.
  std::list<BaseOpChecker *> left_branch{
      new ExpectExpand(), new ExpectProduce(), new ExpectExpand(), new ExpectProduce()};
  std::list<BaseOpChecker *> right_branch{
      new ExpectExpand(), new ExpectProduce(), new ExpectExpand(), new ExpectProduce()};
  std::list<BaseOpChecker *> branch{new ExpectUnion(left_branch, right_branch)};
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectApply(branch), ExpectProduce());
  DeleteListContent(&branch);
  DeleteListContent(&left_branch);
  DeleteListContent(&right_branch);
}

TEST_F(TestPlanner, PatternComprehensionInReturn) {
  FakeDbAccessor dba;
  const auto prop = PROPERTY_PAIR(dba, "prop");
  // MATCH (n) RETURN [(n)-[edge]->(m) | m.prop]
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n"))),
      RETURN(NEXPR(
          "alias",
          PATTERN_COMPREHENSION(
              nullptr,
              PATTERN(NODE("n"), EDGE("edge", EdgeAtom::Direction::BOTH, {}, false), NODE("m", std::nullopt, false)),
              nullptr,
              PROPERTY_LOOKUP(dba, "m", prop))))));

  std::list<std::unique_ptr<BaseOpChecker>> input_ops;
  input_ops.push_back(std::make_unique<ExpectScanAll>());
  std::list<std::unique_ptr<BaseOpChecker>> list_collection_branch_ops;
  list_collection_branch_ops.push_back(std::make_unique<ExpectExpand>());
  list_collection_branch_ops.push_back(std::make_unique<ExpectProduce>());

  CheckPlan<Planner>(query, storage, ExpectRollUpApply(input_ops, list_collection_branch_ops), ExpectProduce());
}

// A comprehension in a projection starts from a bare Once, so only the rewriter's inherited set can let its
// predicate key a seek on the outer row. In a WHERE the branch's Once carries those symbols already.
TEST_F(TestPlanner, CorrelatedPatternComprehensionInReturnDrivesLabelPropertyIndex) {
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto property = PROPERTY_PAIR(dba, "property");
  auto outer = PROPERTY_PAIR(dba, "outer");

  // MATCH (m) RETURN [(n:label)-[edge]-(q) WHERE n.property = m.outer | q] AS alias
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("m"))),
      RETURN(
          NEXPR("alias",
                PATTERN_COMPREHENSION(nullptr,
                                      PATTERN(NODE("n", "label"),
                                              EDGE("edge", EdgeAtom::Direction::BOTH, {}, false),
                                              NODE("q", std::nullopt, false)),
                                      WHERE(EQ(PROPERTY_LOOKUP(dba, "n", property), PROPERTY_LOOKUP(dba, "m", outer))),
                                      IDENT("q"))))));
  {
    // Without the index the same shape must stay ScanAll + Filter: nothing fabricates index usage.
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    std::list<BaseOpChecker *> input{new ExpectScanAll()};
    std::list<BaseOpChecker *> branch{new ExpectScanAll(), new ExpectFilter(), new ExpectExpand(), new ExpectProduce()};
    CheckPlan(planner.plan(), symbol_table, ExpectRollUpApply(input, branch), ExpectProduce());
    DeleteListContent(&input);
    DeleteListContent(&branch);
  }
  {
    dba.SetIndexCount(label, property.second, 1);
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    // No Filter in the branch: the scan consumes the predicate whole.
    auto *fake_lookup = PROPERTY_LOOKUP(dba, "fake", outer);
    std::list<BaseOpChecker *> input{new ExpectScanAll()};
    std::list<BaseOpChecker *> branch{
        new ExpectScanAllByLabelProperties(
            label, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(fake_lookup)}),
        new ExpectExpand(),
        new ExpectProduce()};
    CheckPlan(planner.plan(), symbol_table, ExpectRollUpApply(input, branch), ExpectProduce());
    DeleteListContent(&input);
    DeleteListContent(&branch);

    // The checker compares expressions by type hash, so pin the seek key: it must read the outer row.
    auto *rollup = FindOpOfType<RollUpApply>(&planner.plan());
    ASSERT_NE(rollup, nullptr);
    auto *scan = FindOpOfType<ScanAllByLabelProperties>(rollup->list_collection_branch_.get());
    ASSERT_NE(scan, nullptr);
    ASSERT_EQ(scan->expression_ranges_.size(), 1U);
    ASSERT_TRUE(scan->expression_ranges_[0].lower_.has_value());
    auto *seek =
        memgraph::utils::Downcast<memgraph::query::PropertyLookup>(scan->expression_ranges_[0].lower_->value());
    ASSERT_NE(seek, nullptr) << "seek key is not a PropertyLookup";
    auto *seek_on = memgraph::utils::Downcast<memgraph::query::Identifier>(seek->expression_);
    ASSERT_NE(seek_on, nullptr);
    auto *outer_scan = memgraph::utils::Downcast<ScanAll>(rollup->input().get());
    ASSERT_NE(outer_scan, nullptr);
    EXPECT_EQ(symbol_table.at(*seek_on), outer_scan->output_symbol_);
  }
}

// The edge rewriter needs the same inherited row, or the branch seeks a node property and still scans
// every edge of the type.
TEST_F(TestPlanner, CorrelatedPatternComprehensionInReturnDrivesEdgeTypePropertyIndex) {
  FakeDbAccessor dba;
  auto edge_type = dba.EdgeType("indexed_edgetype");
  auto property = PROPERTY_PAIR(dba, "indexed_property");
  auto outer = PROPERTY_PAIR(dba, "outer");

  // MATCH (m) RETURN [(a)-[r:indexed_edgetype]->(b) WHERE r.indexed_property = m.outer | r] AS alias
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("m"))),
      RETURN(NEXPR(
          "alias",
          PATTERN_COMPREHENSION(nullptr,
                                PATTERN(NODE("a", std::nullopt, false),
                                        EDGE("r", EdgeAtom::Direction::OUT, {"indexed_edgetype"}, false),
                                        NODE("b", std::nullopt, false)),
                                WHERE(EQ(PROPERTY_LOOKUP(dba, "r", property.second), PROPERTY_LOOKUP(dba, "m", outer))),
                                IDENT("r"))))));
  {
    // Without the index the branch must stay a type scan plus a filter.
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    std::list<BaseOpChecker *> input{new ExpectScanAll()};
    std::list<BaseOpChecker *> branch{new ExpectScanAll(),
                                      new ExpectExpand(),
                                      new ExpectPrefetchProperties("r", 1),
                                      new ExpectFilter(),
                                      new ExpectProduce()};
    CheckPlan(planner.plan(), symbol_table, ExpectRollUpApply(input, branch), ExpectProduce());
    DeleteListContent(&input);
    DeleteListContent(&branch);
  }
  {
    dba.SetIndexCount(edge_type, property.second, 1);
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    auto *fake_lookup = PROPERTY_LOOKUP(dba, "fake", outer);
    std::list<BaseOpChecker *> input{new ExpectScanAll()};
    std::list<BaseOpChecker *> branch{
        new ExpectScanAllByEdgeTypeProperty(edge_type, property, ExpressionRange::Equal(fake_lookup)),
        new ExpectProduce()};
    CheckPlan(planner.plan(), symbol_table, ExpectRollUpApply(input, branch), ExpectProduce());
    DeleteListContent(&input);
    DeleteListContent(&branch);

    // The checker compares expressions by type hash, so pin the seek key: it must read the outer row.
    auto *rollup = FindOpOfType<RollUpApply>(&planner.plan());
    ASSERT_NE(rollup, nullptr);
    auto *scan = FindOpOfType<ScanAllByEdgeTypeProperty>(rollup->list_collection_branch_.get());
    ASSERT_NE(scan, nullptr);
    ASSERT_TRUE(scan->expression_range_.lower_.has_value());
    auto *seek = memgraph::utils::Downcast<memgraph::query::PropertyLookup>(scan->expression_range_.lower_->value());
    ASSERT_NE(seek, nullptr) << "seek key is not a PropertyLookup";
    auto *seek_on = memgraph::utils::Downcast<memgraph::query::Identifier>(seek->expression_);
    ASSERT_NE(seek_on, nullptr);
    auto *outer_scan = memgraph::utils::Downcast<ScanAll>(rollup->input().get());
    ASSERT_NE(outer_scan, nullptr);
    EXPECT_EQ(symbol_table.at(*seek_on), outer_scan->output_symbol_);
  }
}

TEST_F(TestPlanner, PatternComprehensionInWith) {
  FakeDbAccessor dba;
  const auto prop = PROPERTY_PAIR(dba, "prop");
  // MATCH (n) WITH [(n)-[edge]->(m) | m.prop] AS alias RETURN alias
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n"))),
      WITH(NEXPR(
          "alias",
          PATTERN_COMPREHENSION(
              nullptr,
              PATTERN(NODE("n"), EDGE("edge", EdgeAtom::Direction::BOTH, {}, false), NODE("m", std::nullopt, false)),
              nullptr,
              PROPERTY_LOOKUP(dba, "m", prop)))),
      RETURN("alias")));

  std::list<std::unique_ptr<BaseOpChecker>> input_ops;
  input_ops.push_back(std::make_unique<ExpectScanAll>());
  std::list<std::unique_ptr<BaseOpChecker>> list_collection_branch_ops;
  list_collection_branch_ops.push_back(std::make_unique<ExpectExpand>());
  list_collection_branch_ops.push_back(std::make_unique<ExpectProduce>());

  CheckPlan<Planner>(
      query, storage, ExpectRollUpApply(input_ops, list_collection_branch_ops), ExpectProduce(), ExpectProduce());
}

TEST_F(TestPlanner, PatternComprehensionStandalonePattern) {
  // Test RETURN [(n)-[r]->(m) | 1]
  auto *query = QUERY(SINGLE_QUERY(RETURN(
      NEXPR("alias", PATTERN_COMPREHENSION(nullptr, PATTERN(NODE("n"), EDGE("r"), NODE("m")), nullptr, LITERAL(1))))));

  // Specify operations in natural top-down order (how you think about execution)
  auto input_ops = PlanFromTopDown<ExpectOnce>();
  auto list_collection_branch_ops = PlanFromTopDown<ExpectProduce, ExpectExpand, ExpectScanAll, ExpectOnce>();

  CheckPlan<Planner>(query, storage, ExpectRollUpApply(input_ops, list_collection_branch_ops), ExpectProduce());
}

TEST_F(TestPlanner, PatternComprehensionInWithWhere) {
  // Test WITH 1 AS a WHERE [()--() | 1] = [] RETURN a
  // This tests that pattern comprehensions in WHERE clauses of WITH statements are handled correctly
  auto *pattern_comp =
      PATTERN_COMPREHENSION(nullptr, PATTERN(NODE("anon1"), EDGE("anon2"), NODE("anon3")), nullptr, LITERAL(1));
  auto *where_expr = EQ(pattern_comp, LIST());

  auto *query = QUERY(SINGLE_QUERY(WITH(NEXPR("a", LITERAL(1))), WHERE(where_expr), RETURN("a")));

  // Plan structure: Once -> Produce (WITH) -> RollUpApply -> Filter (WHERE) -> Produce (RETURN)
  // The comprehension is in WHERE, which is evaluated after the WITH's Produce, so the RollUpApply follows it.
  std::list<std::unique_ptr<BaseOpChecker>> input_ops;
  input_ops.push_back(std::make_unique<ExpectOnce>());
  input_ops.push_back(std::make_unique<ExpectProduce>());

  // Pattern comprehension branch operations (bottom-up: Once -> ScanAll -> Expand -> Produce)
  std::list<std::unique_ptr<BaseOpChecker>> pattern_comp_branch_ops;
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectOnce>());
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectScanAll>());
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectExpand>());
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectProduce>());

  CheckPlan<Planner>(
      query, storage, ExpectRollUpApply(input_ops, pattern_comp_branch_ops), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, CorrelatedPatternComprehensionInWithWhere) {
  // Test MATCH (n) WITH n WHERE [(n)--(m) | 1] = [] RETURN n
  // The comprehension expands from `n`, which WITH re-declares. Its branch must expand from the bound `n` rather
  // than re-scanning it, which is only possible if the RollUpApply is planned after the WITH's Produce.
  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("n"), EDGE("anon1", EdgeAtom::Direction::BOTH), NODE("m")), nullptr, LITERAL(1));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WITH("n"), WHERE(EQ(pattern_comp, LIST())), RETURN("n")));

  std::list<std::unique_ptr<BaseOpChecker>> input_ops;
  input_ops.push_back(std::make_unique<ExpectOnce>());
  input_ops.push_back(std::make_unique<ExpectScanAll>());
  input_ops.push_back(std::make_unique<ExpectProduce>());

  // No ScanAll in the branch: `n` is bound, so the expansion starts from it.
  std::list<std::unique_ptr<BaseOpChecker>> pattern_comp_branch_ops;
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectOnce>());
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectExpand>());
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectProduce>());

  CheckPlan<Planner>(
      query, storage, ExpectRollUpApply(input_ops, pattern_comp_branch_ops), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, CorrelatedPatternComprehensionInWithWhereAfterWriteClause) {
  // Test MATCH (n) SET n.prop = 1 WITH n WHERE [(n)--(m) | 1] = [] RETURN n
  // A write clause drains the pending comprehensions before it is planned, and `n` is bound there - but the
  // comprehension resolves to the symbol the later WITH re-binds, not to the MATCH's `n`. Only because
  // `symbols_bound_by_query_part` is seeded with the output symbols of every WITH/RETURN still ahead does the drain
  // wait; otherwise the SET takes it, plans it uncorrelated, and the WHERE machinery never sees it at all.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("n"), EDGE("anon1", EdgeAtom::Direction::BOTH), NODE("m")), nullptr, LITERAL(1));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   SET(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(1)),
                                   WITH("n"),
                                   WHERE(EQ(pattern_comp, LIST())),
                                   RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  auto &plan = planner.plan();

  // Produce (RETURN) -> Filter (WHERE) -> RollUpApply -> Produce (WITH) -> Accumulate -> SetProperty -> ScanAll
  auto *produce = dynamic_cast<Produce *>(&plan);
  ASSERT_NE(produce, nullptr) << "Root should be Produce";
  auto *filter = dynamic_cast<Filter *>(produce->input_.get());
  ASSERT_NE(filter, nullptr) << "Filter should be directly under Produce";
  auto *rollup = dynamic_cast<RollUpApply *>(filter->input_.get());
  ASSERT_NE(rollup, nullptr) << "RollUpApply belongs below the Filter; if the SET drained it early it sits under the "
                                "SetProperty instead and the WHERE reads an unwritten slot";
  auto *with_produce = dynamic_cast<Produce *>(rollup->input_.get());
  ASSERT_NE(with_produce, nullptr) << "RollUpApply must come after the WITH's Produce";
  auto *accumulate = dynamic_cast<Accumulate *>(with_produce->input_.get());
  ASSERT_NE(accumulate, nullptr) << "a WITH after a write accumulates";
  EXPECT_NE(dynamic_cast<SetProperty *>(accumulate->input_.get()), nullptr) << "SetProperty belongs below the WITH";

  // The discriminator: a ScanAll below the Expand means the branch was planned before `n` was bound, so it counts the
  // whole graph instead of this row's node.
  auto *branch_produce = dynamic_cast<Produce *>(rollup->list_collection_branch_.get());
  ASSERT_NE(branch_produce, nullptr) << "Branch root should be Produce";
  auto *branch_expand = dynamic_cast<Expand *>(branch_produce->input_.get());
  ASSERT_NE(branch_expand, nullptr) << "Branch should expand from the correlated `n`";
  EXPECT_NE(dynamic_cast<Once *>(branch_expand->input_.get()), nullptr)
      << "Correlated branch must start at Once, not ScanAll";
}

TEST_F(TestPlanner, CorrelatedPatternComprehensionInWithWhereAfterForeach) {
  // Test MATCH (n) FOREACH (i IN [1] | SET n.prop = 1) WITH n WHERE [(n)--(m) | 1] = [] RETURN n
  // FOREACH drains onto its own body chain, and it must apply the same dependency check as the main clause loop. Its
  // own copy tested only `external_symbols`, which is empty here - the comprehension's sole free reference is its
  // pattern's start node - so it drained on entry to the FOREACH and was planned uncorrelated inside the body.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("n"), EDGE("anon1", EdgeAtom::Direction::BOTH), NODE("m")), nullptr, LITERAL(1));
  auto *foreach_clause = FOREACH(NEXPR("i", LIST(LITERAL(1))), {SET(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(1))});
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), foreach_clause, WITH("n"), WHERE(EQ(pattern_comp, LIST())), RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  auto &plan = planner.plan();

  // Produce (RETURN) -> Filter (WHERE) -> RollUpApply -> Produce (WITH) -> Accumulate -> Foreach -> ScanAll
  auto *produce = dynamic_cast<Produce *>(&plan);
  ASSERT_NE(produce, nullptr) << "Root should be Produce";
  auto *filter = dynamic_cast<Filter *>(produce->input_.get());
  ASSERT_NE(filter, nullptr) << "Filter should be directly under Produce";
  auto *rollup = dynamic_cast<RollUpApply *>(filter->input_.get());
  ASSERT_NE(rollup, nullptr) << "RollUpApply belongs below the Filter; if the FOREACH drained it early it sits on the "
                                "body's chain instead, where the WHERE cannot read it";
  auto *with_produce = dynamic_cast<Produce *>(rollup->input_.get());
  ASSERT_NE(with_produce, nullptr) << "RollUpApply must come after the WITH's Produce";
  auto *accumulate = dynamic_cast<Accumulate *>(with_produce->input_.get());
  ASSERT_NE(accumulate, nullptr) << "a WITH after a write accumulates";
  auto *foreach_op = dynamic_cast<Foreach *>(accumulate->input_.get());
  ASSERT_NE(foreach_op, nullptr) << "Foreach belongs below the WITH";
  auto *body_set = dynamic_cast<SetProperty *>(foreach_op->update_clauses_.get());
  ASSERT_NE(body_set, nullptr) << "the FOREACH body should be just the SetProperty";
  EXPECT_NE(dynamic_cast<Once *>(body_set->input_.get()), nullptr)
      << "the FOREACH body must not have taken the WITH's comprehension";

  // Same discriminator as above: Once, not ScanAll, below the Expand.
  auto *branch_produce = dynamic_cast<Produce *>(rollup->list_collection_branch_.get());
  ASSERT_NE(branch_produce, nullptr) << "Branch root should be Produce";
  auto *branch_expand = dynamic_cast<Expand *>(branch_produce->input_.get());
  ASSERT_NE(branch_expand, nullptr) << "Branch should expand from the correlated `n`";
  EXPECT_NE(dynamic_cast<Once *>(branch_expand->input_.get()), nullptr)
      << "Correlated branch must start at Once, not ScanAll";
}

TEST_F(TestPlanner, CorrelatedPatternComprehensionInWithOrderBy) {
  // Test MATCH (n) WITH n ORDER BY length([(n)--(m) | 1]) RETURN n
  // As above, but for ORDER BY: the sort key must be computed per row from the bound `n`.
  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("n"), EDGE("anon1", EdgeAtom::Direction::BOTH), NODE("m")), nullptr, LITERAL(1));
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WITH("n", ORDER_BY(FN("length", pattern_comp))), RETURN("n")));

  std::list<std::unique_ptr<BaseOpChecker>> input_ops;
  input_ops.push_back(std::make_unique<ExpectOnce>());
  input_ops.push_back(std::make_unique<ExpectScanAll>());
  input_ops.push_back(std::make_unique<ExpectProduce>());

  std::list<std::unique_ptr<BaseOpChecker>> pattern_comp_branch_ops;
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectOnce>());
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectExpand>());
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectProduce>());

  CheckPlan<Planner>(
      query, storage, ExpectRollUpApply(input_ops, pattern_comp_branch_ops), ExpectOrderBy(), ExpectProduce());
}

TEST_F(TestPlanner, CorrelatedPatternComprehensionInWithWhereWithAggregation) {
  // Test MATCH (n) WITH n, count(*) AS c WHERE [(n)--(m) | 1] = [] RETURN n
  // With an aggregation present, ORDER BY / WHERE are not visited for group-by collection. The comprehension there
  // must still be planned, and after the Produce - otherwise it is never planned at all and its frame slot is null.
  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("n"), EDGE("anon1", EdgeAtom::Direction::BOTH), NODE("m")), nullptr, LITERAL(1));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WITH(IDENT("n"), AS("n"), COUNT(nullptr, false), AS("c")),
                                   WHERE(EQ(pattern_comp, LIST())),
                                   RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  FakeDbAccessor dba;
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  auto &plan = planner.plan();

  // Produce (RETURN) -> Filter (WHERE) -> RollUpApply -> Produce (WITH) -> Aggregate
  auto *produce = dynamic_cast<Produce *>(&plan);
  ASSERT_NE(produce, nullptr) << "Root should be Produce";
  auto *filter = dynamic_cast<Filter *>(produce->input_.get());
  ASSERT_NE(filter, nullptr) << "Filter should be directly under Produce";
  auto *rollup = dynamic_cast<RollUpApply *>(filter->input_.get());
  ASSERT_NE(rollup, nullptr) << "RollUpApply should be planned for the comprehension in WHERE";
  EXPECT_NE(dynamic_cast<Produce *>(rollup->input_.get()), nullptr) << "RollUpApply must come after the WITH's Produce";

  // The branch must expand from the bound `n` rather than re-scanning it. Without this the test would still pass if
  // the aggregating path stopped passing the return body's output symbols as extra bound symbols.
  auto *branch_produce = dynamic_cast<Produce *>(rollup->list_collection_branch_.get());
  ASSERT_NE(branch_produce, nullptr) << "Branch root should be Produce";
  auto *branch_expand = dynamic_cast<Expand *>(branch_produce->input_.get());
  ASSERT_NE(branch_expand, nullptr) << "Branch should expand from the correlated `n`";
  EXPECT_NE(dynamic_cast<Once *>(branch_expand->input_.get()), nullptr)
      << "Correlated branch must start at Once, not ScanAll";
}

TEST_F(TestPlanner, PatternComprehensionInWithWhereWithOrderBy) {
  // Test MATCH (n) WITH n ORDER BY n.prop WHERE [(n)--(m) | 1] = [] RETURN n
  // OrderBy restores only its own output symbols, so a comprehension feeding the WHERE must be planned ABOVE it -
  // below it, the Filter would read one frozen value for every row OrderBy replays.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("n"), EDGE("anon1", EdgeAtom::Direction::BOTH), NODE("m")), nullptr, LITERAL(1));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WITH("n", ORDER_BY(PROPERTY_LOOKUP(dba, "n", prop))),
                                   WHERE(EQ(pattern_comp, LIST())),
                                   RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  auto &plan = planner.plan();

  // Produce (RETURN) -> Filter (WHERE) -> RollUpApply -> OrderBy -> Produce (WITH)
  auto *produce = dynamic_cast<Produce *>(&plan);
  ASSERT_NE(produce, nullptr) << "Root should be Produce";
  auto *filter = dynamic_cast<Filter *>(produce->input_.get());
  ASSERT_NE(filter, nullptr) << "Filter should be directly under Produce";
  auto *rollup = dynamic_cast<RollUpApply *>(filter->input_.get());
  ASSERT_NE(rollup, nullptr) << "RollUpApply should be planned for the comprehension in WHERE";
  EXPECT_NE(dynamic_cast<OrderBy *>(rollup->input_.get()), nullptr)
      << "RollUpApply for a WHERE comprehension must sit above OrderBy";
}

TEST_F(TestPlanner, OrderByRemembersSymbolsUsedByWhere) {
  // Test MATCH (n) WITH n.prop AS x ORDER BY x WHERE n.prop2 = 1 RETURN x
  // Filter(where) is planned above OrderBy, so every symbol the WHERE reads must be in OrderBy's remember set -
  // otherwise `n` is frozen at the last row pulled during the collection sweep.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto prop2 = dba.Property("prop2");
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WITH(PROPERTY_LOOKUP(dba, "n", prop), AS("x"), ORDER_BY(IDENT("x"))),
                                   WHERE(EQ(PROPERTY_LOOKUP(dba, "n", prop2), LITERAL(1))),
                                   RETURN("x")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  auto &plan = planner.plan();

  auto *produce = dynamic_cast<Produce *>(&plan);
  ASSERT_NE(produce, nullptr) << "Root should be Produce";
  auto *filter = dynamic_cast<Filter *>(produce->input_.get());
  ASSERT_NE(filter, nullptr) << "Filter should be directly under Produce";
  auto *order_by = dynamic_cast<OrderBy *>(filter->input_.get());
  ASSERT_NE(order_by, nullptr) << "OrderBy should be under the Filter";
  EXPECT_TRUE(std::ranges::any_of(order_by->output_symbols_, [](const auto &sym) { return sym.name() == "n"; }))
      << "OrderBy must remember `n`, which the WHERE above it reads";
}

TEST_F(TestPlanner, OrderByRemembersSymbolsReadOnlyInsideComprehension) {
  // MATCH (n), (q) WITH n.prop AS x ORDER BY x WHERE size([(n)-->(m) WHERE q.prop2 = 1 | m]) > 0 RETURN x
  // `q` is read only from the comprehension's own filter, which the WHERE-bucket RollUpApply evaluates above
  // OrderBy. It must therefore be remembered too, or `q` is frozen at the last row of the collection sweep.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto prop2 = dba.Property("prop2");
  auto *comprehension = PATTERN_COMPREHENSION(nullptr,
                                              PATTERN(NODE("n"), EDGE("anon1"), NODE("m")),
                                              WHERE(EQ(PROPERTY_LOOKUP(dba, "q", prop2), LITERAL(1))),
                                              IDENT("m"));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n")), PATTERN(NODE("q"))),
                                   WITH(PROPERTY_LOOKUP(dba, "n", prop), AS("x"), ORDER_BY(IDENT("x"))),
                                   WHERE(GREATER(FN("size", comprehension), LITERAL(0))),
                                   RETURN("x")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  auto &plan = planner.plan();

  auto *produce = dynamic_cast<Produce *>(&plan);
  ASSERT_NE(produce, nullptr) << "Root should be Produce";
  auto *filter = dynamic_cast<Filter *>(produce->input_.get());
  ASSERT_NE(filter, nullptr) << "Filter should be directly under Produce";
  auto *rollup = dynamic_cast<RollUpApply *>(filter->input_.get());
  ASSERT_NE(rollup, nullptr) << "The WHERE's comprehension branch should sit directly below the Filter";
  auto *order_by = dynamic_cast<OrderBy *>(rollup->input_.get());
  ASSERT_NE(order_by, nullptr) << "OrderBy should be below the comprehension branch";
  EXPECT_TRUE(std::ranges::any_of(order_by->output_symbols_, [](const auto &sym) { return sym.name() == "q"; }))
      << "OrderBy must remember `q`, which the comprehension's filter reads above it";
}

TEST_F(TestPlanner, MultiplePatternComprehensionsInWithWhere) {
  // Test WITH 1 AS a WHERE [()--() | 1] = [()--() | 1] RETURN *
  // This tests that multiple pattern comprehensions in WHERE clauses are handled correctly
  auto *pattern_comp1 =
      PATTERN_COMPREHENSION(nullptr, PATTERN(NODE("anon1"), EDGE("anon2"), NODE("anon3")), nullptr, LITERAL(1));

  auto *pattern_comp2 =
      PATTERN_COMPREHENSION(nullptr, PATTERN(NODE("anon4"), EDGE("anon5"), NODE("anon6")), nullptr, LITERAL(1));

  auto *where_expr = EQ(pattern_comp1, pattern_comp2);

  auto *query = QUERY(SINGLE_QUERY(WITH(NEXPR("a", LITERAL(1))), WHERE(where_expr), RETURN("a")));

  // Plan structure: Once -> Produce (WITH) -> RollUpApply (first PC) -> RollUpApply (second PC) -> Filter (WHERE) ->
  // Produce (RETURN). Both comprehensions are in WHERE, so both follow the WITH's Produce.
  // First RollUpApply
  std::list<std::unique_ptr<BaseOpChecker>> input_ops1;
  input_ops1.push_back(std::make_unique<ExpectOnce>());
  input_ops1.push_back(std::make_unique<ExpectProduce>());

  std::list<std::unique_ptr<BaseOpChecker>> pattern_comp_branch_ops1;
  pattern_comp_branch_ops1.push_back(std::make_unique<ExpectOnce>());
  pattern_comp_branch_ops1.push_back(std::make_unique<ExpectScanAll>());
  pattern_comp_branch_ops1.push_back(std::make_unique<ExpectExpand>());
  pattern_comp_branch_ops1.push_back(std::make_unique<ExpectProduce>());

  // Second RollUpApply (input is the first RollUpApply)
  std::list<std::unique_ptr<BaseOpChecker>> input_ops2;
  input_ops2.push_back(std::make_unique<ExpectRollUpApply>(input_ops1, pattern_comp_branch_ops1));

  std::list<std::unique_ptr<BaseOpChecker>> pattern_comp_branch_ops2;
  pattern_comp_branch_ops2.push_back(std::make_unique<ExpectOnce>());
  pattern_comp_branch_ops2.push_back(std::make_unique<ExpectScanAll>());
  pattern_comp_branch_ops2.push_back(std::make_unique<ExpectExpand>());
  pattern_comp_branch_ops2.push_back(std::make_unique<ExpectProduce>());

  CheckPlan<Planner>(
      query, storage, ExpectRollUpApply(input_ops2, pattern_comp_branch_ops2), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, NestedPatternComprehensionInMatchWhere) {
  // Test MATCH (n) WHERE [(n)--() | [(n)--() | 1]] = [] RETURN n
  // This tests that nested pattern comprehensions in WHERE clauses are handled correctly.
  // The inner pattern comprehension should be planned with its own RollUpApply.
  //
  // Expected plan structure (from EXPLAIN):
  //   Produce {n}
  //   Filter Generic {n}
  //   |\
  //   | RollUpApply (outer)
  //   | |\
  //   | | Produce {anon1}
  //   | | RollUpApply (inner - for nested pattern comprehension)
  //   | | |\
  //   | | | Produce {anon4}
  //   | | | Expand (n)-[anon4]-(anon5)
  //   | | | Once
  //   | | Expand (n)-[anon1]-(anon2)
  //   | | Once
  //   | Once
  //   ScanAll (n)
  //   Once

  // Inner pattern comprehension: [(n)--() | 1]
  // Note: First arg is the path variable (nullptr = no named path). The IDENT("n") in the pattern
  // refers to the outer node n, not a path variable.
  auto *inner_pattern_comp =
      PATTERN_COMPREHENSION(nullptr, PATTERN(NODE("n"), EDGE("anon4"), NODE("anon5")), nullptr, LITERAL(1));

  // Outer pattern comprehension: [(n)--() | <inner>]
  auto *outer_pattern_comp =
      PATTERN_COMPREHENSION(nullptr, PATTERN(NODE("n"), EDGE("anon1"), NODE("anon2")), nullptr, inner_pattern_comp);

  auto *where_expr = EQ(outer_pattern_comp, LIST());

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(where_expr), RETURN("n")));

  // Build the expected pattern filter structure using value semantics (Checkers)
  // Inner RollUpApply's list collection branch: Once -> Expand -> Produce
  Checkers inner_list_branch{ExpectOnce{}, ExpectExpand{}, ExpectProduce{}};

  // Inner RollUpApply's input: Once -> Expand (continues from outer's expansion)
  Checkers inner_input{ExpectOnce{}, ExpectExpand{}};

  // Outer RollUpApply's list collection branch: (inner_input) -> inner RollUpApply -> Produce
  Checkers outer_list_branch{ExpectRollUpApply{std::move(inner_input), std::move(inner_list_branch)}, ExpectProduce{}};

  // Outer RollUpApply's input: Once
  Checkers outer_input{ExpectOnce{}};

  // The pattern filter is the outer RollUpApply, wrapped in vector for ExpectFilter
  std::vector<Checkers> pattern_filters{
      Checkers{ExpectRollUpApply{std::move(outer_input), std::move(outer_list_branch)}}};

  CheckPlan<Planner>(query, storage, ExpectScanAll(), ExpectFilter{std::move(pattern_filters)}, ExpectProduce());
}

TEST_F(TestPlanner, SinglePatternComprehensionInWithNamedExpression) {
  // Test WITH [()--() | 1] AS a RETURN a
  // This tests that a single pattern comprehension in a WITH named expression is handled correctly
  auto *pattern_comp =
      PATTERN_COMPREHENSION(nullptr, PATTERN(NODE("anon1"), EDGE("anon2"), NODE("anon3")), nullptr, LITERAL(1));

  auto *query = QUERY(SINGLE_QUERY(WITH(NEXPR("a", pattern_comp)), RETURN("a")));

  // Plan structure: Once -> RollUpApply -> Produce (WITH) -> Produce (RETURN)
  std::list<std::unique_ptr<BaseOpChecker>> input_ops;
  input_ops.push_back(std::make_unique<ExpectOnce>());

  std::list<std::unique_ptr<BaseOpChecker>> pattern_comp_branch_ops;
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectOnce>());
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectScanAll>());
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectExpand>());
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectProduce>());

  CheckPlan<Planner>(
      query, storage, ExpectRollUpApply(input_ops, pattern_comp_branch_ops), ExpectProduce(), ExpectProduce());
}

TEST_F(TestPlanner, MultiplePatternComprehensionsInWithNamedExpression) {
  // Test WITH [()--() | 1] + [()--() | 1] AS a RETURN a
  // This tests that multiple pattern comprehensions in a single named expression are handled correctly
  auto *pattern_comp1 =
      PATTERN_COMPREHENSION(nullptr, PATTERN(NODE("anon1"), EDGE("anon2"), NODE("anon3")), nullptr, LITERAL(1));
  auto *pattern_comp2 =
      PATTERN_COMPREHENSION(nullptr, PATTERN(NODE("anon4"), EDGE("anon5"), NODE("anon6")), nullptr, LITERAL(1));
  auto *add_expr = ADD(pattern_comp1, pattern_comp2);

  auto *query = QUERY(SINGLE_QUERY(WITH(NEXPR("a", add_expr)), RETURN("a")));

  // Plan structure: Once -> RollUpApply (first PC) -> RollUpApply (second PC) -> Produce (WITH) -> Produce (RETURN)
  // First RollUpApply
  std::list<std::unique_ptr<BaseOpChecker>> input_ops1;
  input_ops1.push_back(std::make_unique<ExpectOnce>());

  std::list<std::unique_ptr<BaseOpChecker>> pattern_comp_branch_ops1;
  pattern_comp_branch_ops1.push_back(std::make_unique<ExpectOnce>());
  pattern_comp_branch_ops1.push_back(std::make_unique<ExpectScanAll>());
  pattern_comp_branch_ops1.push_back(std::make_unique<ExpectExpand>());
  pattern_comp_branch_ops1.push_back(std::make_unique<ExpectProduce>());

  // Second RollUpApply (input is the first RollUpApply)
  std::list<std::unique_ptr<BaseOpChecker>> input_ops2;
  input_ops2.push_back(std::make_unique<ExpectRollUpApply>(input_ops1, pattern_comp_branch_ops1));

  std::list<std::unique_ptr<BaseOpChecker>> pattern_comp_branch_ops2;
  pattern_comp_branch_ops2.push_back(std::make_unique<ExpectOnce>());
  pattern_comp_branch_ops2.push_back(std::make_unique<ExpectScanAll>());
  pattern_comp_branch_ops2.push_back(std::make_unique<ExpectExpand>());
  pattern_comp_branch_ops2.push_back(std::make_unique<ExpectProduce>());

  CheckPlan<Planner>(
      query, storage, ExpectRollUpApply(input_ops2, pattern_comp_branch_ops2), ExpectProduce(), ExpectProduce());
}

TEST_F(TestPlanner, SinglePatternComprehensionInOrderBy) {
  // Test RETURN 1 AS x ORDER BY length([()--() | 1])
  // This tests that pattern comprehensions in ORDER BY clauses are handled correctly
  auto *pattern_comp =
      PATTERN_COMPREHENSION(nullptr, PATTERN(NODE("anon1"), EDGE("anon2"), NODE("anon3")), nullptr, LITERAL(1));
  auto *length_call = FN("length", pattern_comp);

  auto *query = QUERY(SINGLE_QUERY(RETURN(NEXPR("x", LITERAL(1)), ORDER_BY(length_call))));

  // Plan structure: Once -> Produce -> RollUpApply -> OrderBy
  // ORDER BY is evaluated after the Produce, so the RollUpApply follows it.
  std::list<std::unique_ptr<BaseOpChecker>> input_ops;
  input_ops.push_back(std::make_unique<ExpectOnce>());
  input_ops.push_back(std::make_unique<ExpectProduce>());

  // Pattern comprehension branch operations (bottom-up: Once -> ScanAll -> Expand -> Produce)
  std::list<std::unique_ptr<BaseOpChecker>> pattern_comp_branch_ops;
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectOnce>());
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectScanAll>());
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectExpand>());
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectProduce>());

  CheckPlan<Planner>(query, storage, ExpectRollUpApply(input_ops, pattern_comp_branch_ops), ExpectOrderBy());
}

TEST_F(TestPlanner, MultiplePatternComprehensionsInOrderBy) {
  // Test RETURN 1 AS x ORDER BY length([()--() | 1] + [()--() | 1])
  // This tests that multiple pattern comprehensions in ORDER BY clauses are handled correctly
  auto *pattern_comp1 =
      PATTERN_COMPREHENSION(nullptr, PATTERN(NODE("anon1"), EDGE("anon2"), NODE("anon3")), nullptr, LITERAL(1));
  auto *pattern_comp2 =
      PATTERN_COMPREHENSION(nullptr, PATTERN(NODE("anon4"), EDGE("anon5"), NODE("anon6")), nullptr, LITERAL(1));
  auto *add_expr = ADD(pattern_comp1, pattern_comp2);
  auto *length_call = FN("length", add_expr);

  auto *query = QUERY(SINGLE_QUERY(RETURN(NEXPR("x", LITERAL(1)), ORDER_BY(length_call))));

  // Plan structure: Once -> Produce -> RollUpApply (first PC) -> RollUpApply (second PC) -> OrderBy
  // First RollUpApply
  std::list<std::unique_ptr<BaseOpChecker>> input_ops1;
  input_ops1.push_back(std::make_unique<ExpectOnce>());
  input_ops1.push_back(std::make_unique<ExpectProduce>());

  std::list<std::unique_ptr<BaseOpChecker>> pattern_comp_branch_ops1;
  pattern_comp_branch_ops1.push_back(std::make_unique<ExpectOnce>());
  pattern_comp_branch_ops1.push_back(std::make_unique<ExpectScanAll>());
  pattern_comp_branch_ops1.push_back(std::make_unique<ExpectExpand>());
  pattern_comp_branch_ops1.push_back(std::make_unique<ExpectProduce>());

  // Second RollUpApply (input is the first RollUpApply)
  std::list<std::unique_ptr<BaseOpChecker>> input_ops2;
  input_ops2.push_back(std::make_unique<ExpectRollUpApply>(input_ops1, pattern_comp_branch_ops1));

  std::list<std::unique_ptr<BaseOpChecker>> pattern_comp_branch_ops2;
  pattern_comp_branch_ops2.push_back(std::make_unique<ExpectOnce>());
  pattern_comp_branch_ops2.push_back(std::make_unique<ExpectScanAll>());
  pattern_comp_branch_ops2.push_back(std::make_unique<ExpectExpand>());
  pattern_comp_branch_ops2.push_back(std::make_unique<ExpectProduce>());

  CheckPlan<Planner>(query, storage, ExpectRollUpApply(input_ops2, pattern_comp_branch_ops2), ExpectOrderBy());
}

// Note: Nested pattern comprehensions (e.g., RETURN [()--() | [()--() | 1]] AS x) are supported.
// The functionality is tested via E2E tests. The plan structure for nested pattern comprehensions
// involves nested RollUpApply operators which are complex to verify in unit tests.

TEST_F(TestPlanner, SinglePatternComprehensionInSkip) {
  // Test RETURN 1 AS x SKIP size([()--() | 1])
  // This tests that pattern comprehensions in SKIP clauses are handled correctly
  auto *pattern_comp =
      PATTERN_COMPREHENSION(nullptr, PATTERN(NODE("anon1"), EDGE("anon2"), NODE("anon3")), nullptr, LITERAL(1));
  auto *size_call = FN("size", pattern_comp);

  auto *query = QUERY(SINGLE_QUERY(RETURN(NEXPR("x", LITERAL(1)), SKIP(size_call))));

  // Plan structure: Once -> RollUpApply -> Produce -> Skip
  // The RollUpApply evaluates the pattern comprehension in the SKIP clause
  std::list<std::unique_ptr<BaseOpChecker>> input_ops;
  input_ops.push_back(std::make_unique<ExpectOnce>());

  // Pattern comprehension branch operations (bottom-up: Once -> ScanAll -> Expand -> Produce)
  std::list<std::unique_ptr<BaseOpChecker>> pattern_comp_branch_ops;
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectOnce>());
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectScanAll>());
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectExpand>());
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectProduce>());

  CheckPlan<Planner>(
      query, storage, ExpectRollUpApply(input_ops, pattern_comp_branch_ops), ExpectProduce(), ExpectSkip());
}

TEST_F(TestPlanner, SinglePatternComprehensionInLimit) {
  // Test RETURN 1 AS x LIMIT size([()--() | 1])
  // This tests that pattern comprehensions in LIMIT clauses are handled correctly
  auto *pattern_comp =
      PATTERN_COMPREHENSION(nullptr, PATTERN(NODE("anon1"), EDGE("anon2"), NODE("anon3")), nullptr, LITERAL(1));
  auto *size_call = FN("size", pattern_comp);

  auto *query = QUERY(SINGLE_QUERY(RETURN(NEXPR("x", LITERAL(1)), LIMIT(size_call))));

  // Plan structure: Once -> RollUpApply -> Produce -> Limit
  // The RollUpApply evaluates the pattern comprehension in the LIMIT clause
  std::list<std::unique_ptr<BaseOpChecker>> input_ops;
  input_ops.push_back(std::make_unique<ExpectOnce>());

  // Pattern comprehension branch operations (bottom-up: Once -> ScanAll -> Expand -> Produce)
  std::list<std::unique_ptr<BaseOpChecker>> pattern_comp_branch_ops;
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectOnce>());
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectScanAll>());
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectExpand>());
  pattern_comp_branch_ops.push_back(std::make_unique<ExpectProduce>());

  CheckPlan<Planner>(
      query, storage, ExpectRollUpApply(input_ops, pattern_comp_branch_ops), ExpectProduce(), ExpectLimit());
}

TEST_F(TestPlanner, MultiplePatternComprehensionsInSkip) {
  // Test RETURN 1 AS x SKIP size([()--() | 1]) + size([()--() | 2])
  // This tests that multiple pattern comprehensions in SKIP clause are handled correctly
  auto *pattern_comp1 =
      PATTERN_COMPREHENSION(nullptr, PATTERN(NODE("anon1"), EDGE("anon2"), NODE("anon3")), nullptr, LITERAL(1));
  auto *pattern_comp2 =
      PATTERN_COMPREHENSION(nullptr, PATTERN(NODE("anon4"), EDGE("anon5"), NODE("anon6")), nullptr, LITERAL(2));
  auto *add_expr = ADD(FN("size", pattern_comp1), FN("size", pattern_comp2));

  auto *query = QUERY(SINGLE_QUERY(RETURN(NEXPR("x", LITERAL(1)), SKIP(add_expr))));

  // Plan structure: Once -> RollUpApply (first PC) -> RollUpApply (second PC) -> Produce -> Skip
  // First RollUpApply
  std::list<std::unique_ptr<BaseOpChecker>> input_ops1;
  input_ops1.push_back(std::make_unique<ExpectOnce>());

  std::list<std::unique_ptr<BaseOpChecker>> pattern_comp_branch_ops1;
  pattern_comp_branch_ops1.push_back(std::make_unique<ExpectOnce>());
  pattern_comp_branch_ops1.push_back(std::make_unique<ExpectScanAll>());
  pattern_comp_branch_ops1.push_back(std::make_unique<ExpectExpand>());
  pattern_comp_branch_ops1.push_back(std::make_unique<ExpectProduce>());

  // Second RollUpApply (input is the first RollUpApply)
  std::list<std::unique_ptr<BaseOpChecker>> input_ops2;
  input_ops2.push_back(std::make_unique<ExpectRollUpApply>(input_ops1, pattern_comp_branch_ops1));

  std::list<std::unique_ptr<BaseOpChecker>> pattern_comp_branch_ops2;
  pattern_comp_branch_ops2.push_back(std::make_unique<ExpectOnce>());
  pattern_comp_branch_ops2.push_back(std::make_unique<ExpectScanAll>());
  pattern_comp_branch_ops2.push_back(std::make_unique<ExpectExpand>());
  pattern_comp_branch_ops2.push_back(std::make_unique<ExpectProduce>());

  CheckPlan<Planner>(
      query, storage, ExpectRollUpApply(input_ops2, pattern_comp_branch_ops2), ExpectProduce(), ExpectSkip());
}

TEST_F(TestPlanner, RangeFilterNoIndex1) {
  // Test MATCH (n:Label) WHERE 1 < n.prop < 10 RETURN n
  FakeDbAccessor dba;
  const auto label_name = "label";
  const auto property = PROPERTY_PAIR(dba, "prop");

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", label_name))),
                                   WHERE(AND(LESS(LITERAL(1), PROPERTY_LOOKUP(dba, "n", property.second)),
                                             LESS(PROPERTY_LOOKUP(dba, "n", property.second), PARAMETER_LOOKUP(2)))),
                                   RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, RangeFilterWIndex1) {
  // Test MATCH (n:Label) WHERE 1 < n.prop < 10 RETURN n
  FakeDbAccessor dba;
  const auto label_name = "label";
  const auto label = dba.Label(label_name);
  const auto property = PROPERTY_PAIR(dba, "prop");
  dba.SetIndexCount(label, property.second, 1);

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", label_name))),
                                   WHERE(AND(LESS(LITERAL(1), PROPERTY_LOOKUP(dba, "n", property.second)),
                                             LESS(PROPERTY_LOOKUP(dba, "n", property.second), PARAMETER_LOOKUP(2)))),
                                   RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByLabelProperties(
                label,
                std::vector{ms::PropertyPath{property.second}},
                std::vector{ExpressionRange::Range(Bound{LITERAL(1), memgraph::utils::BoundType::EXCLUSIVE},
                                                   Bound{PARAMETER_LOOKUP(2), memgraph::utils::BoundType::EXCLUSIVE})}),
            ExpectProduce());
}

TEST_F(TestPlanner, RangeFilterNoIndex2) {
  // Test MATCH (n:Label) WHERE 10 >= n.prop > 1 RETURN n
  FakeDbAccessor dba;
  const auto label_name = "label";
  const auto property = PROPERTY_PAIR(dba, "prop");

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", label_name))),
                                   WHERE(AND(GREATER_EQ(LITERAL(10), PROPERTY_LOOKUP(dba, "n", property.second)),
                                             GREATER(PROPERTY_LOOKUP(dba, "n", property.second), PARAMETER_LOOKUP(2)))),
                                   RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, RangeFilterWIndex2) {
  // Test MATCH (n:Label) WHERE 10 >= n.prop > 1 RETURN n
  FakeDbAccessor dba;
  const auto label_name = "label";
  const auto label = dba.Label(label_name);
  const auto property = PROPERTY_PAIR(dba, "prop");
  dba.SetIndexCount(label, property.second, 1);

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", label_name))),
                                   WHERE(AND(GREATER_EQ(LITERAL(10), PROPERTY_LOOKUP(dba, "n", property.second)),
                                             GREATER(PROPERTY_LOOKUP(dba, "n", property.second), PARAMETER_LOOKUP(2)))),
                                   RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByLabelProperties(
                label,
                std::vector{ms::PropertyPath{property.second}},
                std::vector{ExpressionRange::Range(Bound{PARAMETER_LOOKUP(2), memgraph::utils::BoundType::EXCLUSIVE},
                                                   Bound{LITERAL(10), memgraph::utils::BoundType::INCLUSIVE})}),
            ExpectProduce());
}

TEST_F(TestPlanner, RangeFilterNoIndex3) {
  // Test MATCH (n:Label) WHERE 10 >= n.prop > 1 AND n.prop < 5 RETURN n
  FakeDbAccessor dba;
  const auto label_name = "label";
  const auto property = PROPERTY_PAIR(dba, "prop");

  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", label_name))),
                         WHERE(AND(GREATER_EQ(LITERAL(10), PROPERTY_LOOKUP(dba, "n", property.second)),
                                   AND(GREATER(PROPERTY_LOOKUP(dba, "n", property.second), PARAMETER_LOOKUP(2)),
                                       LESS(PROPERTY_LOOKUP(dba, "n", property.second), PARAMETER_LOOKUP(3))))),
                         RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, RangeFilterWIndex3) {
  // Test MATCH (n:Label) WHERE 10 >= n.prop > 1 AND n.prop < 5 RETURN n
  FakeDbAccessor dba;
  const auto label_name = "label";
  const auto label = dba.Label(label_name);
  const auto property = PROPERTY_PAIR(dba, "prop");
  dba.SetIndexCount(label, property.second, 1);

  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", label_name))),
                         WHERE(AND(GREATER_EQ(LITERAL(10), PROPERTY_LOOKUP(dba, "n", property.second)),
                                   AND(GREATER(PROPERTY_LOOKUP(dba, "n", property.second), PARAMETER_LOOKUP(2)),
                                       LESS(PROPERTY_LOOKUP(dba, "n", property.second), PARAMETER_LOOKUP(3))))),
                         RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByLabelProperties(
                label,
                std::vector{ms::PropertyPath{property.second}},
                std::vector{ExpressionRange::Range(Bound{PARAMETER_LOOKUP(2), memgraph::utils::BoundType::EXCLUSIVE},
                                                   Bound{LITERAL(10), memgraph::utils::BoundType::INCLUSIVE})}),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, RangeFilterNoIndex4) {
  // Test MATCH (n:Label) WHERE 10 >= n.prop < 7 AND n.prop < 5 RETURN n
  FakeDbAccessor dba;
  const auto label_name = "label";
  const auto property = PROPERTY_PAIR(dba, "prop");

  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", label_name))),
                         WHERE(AND(GREATER_EQ(LITERAL(10), PROPERTY_LOOKUP(dba, "n", property.second)),
                                   AND(LESS(PROPERTY_LOOKUP(dba, "n", property.second), PARAMETER_LOOKUP(2)),
                                       LESS(PROPERTY_LOOKUP(dba, "n", property.second), PARAMETER_LOOKUP(3))))),
                         RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, RangeFilterWIndex4) {
  // Test MATCH (n:Label) WHERE 10 >= n.prop < 7 AND n.prop < 5 RETURN n
  FakeDbAccessor dba;
  const auto label_name = "label";
  const auto label = dba.Label(label_name);
  const auto property = PROPERTY_PAIR(dba, "prop");
  dba.SetIndexCount(label, property.second, 1);

  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", label_name))),
                         WHERE(AND(GREATER_EQ(LITERAL(10), PROPERTY_LOOKUP(dba, "n", property.second)),
                                   AND(LESS(PROPERTY_LOOKUP(dba, "n", property.second), PARAMETER_LOOKUP(2)),
                                       LESS(PROPERTY_LOOKUP(dba, "n", property.second), PARAMETER_LOOKUP(3))))),
                         RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(
      planner.plan(),
      symbol_table,
      ExpectScanAllByLabelProperties(
          label,
          std::vector{ms::PropertyPath{property.second}},
          std::vector{ExpressionRange::Range(std::nullopt, Bound{LITERAL(10), memgraph::utils::BoundType::INCLUSIVE})}),
      ExpectPrefetchProperties("n", 1),
      ExpectFilter(),
      ExpectProduce());
}

TEST_F(TestPlanner, RangeFilterNoIndex5) {
  // Test MATCH (n:Label) WHERE 10 > n.prop < 7 AND n.prop >= 5 RETURN n
  FakeDbAccessor dba;
  const auto label_name = "label";
  const auto property = PROPERTY_PAIR(dba, "prop");

  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", label_name))),
                         WHERE(AND(GREATER(LITERAL(10), PROPERTY_LOOKUP(dba, "n", property.second)),
                                   AND(LESS(PROPERTY_LOOKUP(dba, "n", property.second), PARAMETER_LOOKUP(2)),
                                       GREATER_EQ(PROPERTY_LOOKUP(dba, "n", property.second), PARAMETER_LOOKUP(3))))),
                         RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, RangeFilterWIndex5) {
  // Test MATCH (n:Label) WHERE 10 > n.prop < 7 AND n.prop >= 5 RETURN n
  FakeDbAccessor dba;
  const auto label_name = "label";
  const auto label = dba.Label(label_name);
  const auto property = PROPERTY_PAIR(dba, "prop");
  dba.SetIndexCount(label, property.second, 1);

  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", label_name))),
                         WHERE(AND(GREATER(LITERAL(10), PROPERTY_LOOKUP(dba, "n", property.second)),
                                   AND(LESS(PROPERTY_LOOKUP(dba, "n", property.second), PARAMETER_LOOKUP(2)),
                                       GREATER_EQ(PROPERTY_LOOKUP(dba, "n", property.second), PARAMETER_LOOKUP(3))))),
                         RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByLabelProperties(
                label,
                std::vector{ms::PropertyPath{property.second}},
                std::vector{ExpressionRange::Range(Bound{PARAMETER_LOOKUP(3), memgraph::utils::BoundType::INCLUSIVE},
                                                   Bound{LITERAL(10), memgraph::utils::BoundType::EXCLUSIVE})}),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, PeriodicCommitCreateQuery) {
  // Test USING PERIODIC COMMIT 1 UNWIND range(1, 3) as x CREATE (n);
  FakeDbAccessor dba;

  auto *query = PERIODIC_QUERY(
      SINGLE_QUERY(UNWIND(LIST(LITERAL(1), LITERAL(2), LITERAL(3)), AS("x")), CREATE(PATTERN(NODE("n")))),
      COMMIT_FREQUENCY(LITERAL(1)));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(
      planner.plan(), symbol_table, ExpectUnwind(), ExpectCreateNode(), ExpectPeriodicCommit(), ExpectEmptyResult());
}

TEST_F(TestPlanner, PeriodicCommitCreateQueryReturn) {
  // Test USING PERIODIC COMMIT 1 UNWIND range(1, 3) as x CREATE (n) RETURN n;
  // this one without periodic commit returns accumulate and we don't want to accumulate
  // because that will create all the deltas in advance and we won't be able to periodically commit
  FakeDbAccessor dba;

  auto *query = PERIODIC_QUERY(
      SINGLE_QUERY(UNWIND(LIST(LITERAL(1), LITERAL(2), LITERAL(3)), AS("x")), CREATE(PATTERN(NODE("n"))), RETURN("n")),
      COMMIT_FREQUENCY(LITERAL(1)));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(), symbol_table, ExpectUnwind(), ExpectCreateNode(), ExpectPeriodicCommit(), ExpectProduce());
}

TEST_F(TestPlanner, PeriodicCommitCreateQueryNested) {
  // Test UNWIND range(1, 3) as x CALL { CREATE (n) } IN TRANSACTIONS OF 1 ROWS;
  FakeDbAccessor dba;

  auto nexpr_x = NEXPR("x", IDENT("x"));
  auto *subquery = SINGLE_QUERY(CREATE(PATTERN(NODE("n"))));
  auto *query = QUERY(SINGLE_QUERY(UNWIND(LIST(LITERAL(1), LITERAL(2), LITERAL(3)), nexpr_x),
                                   CALL_PERIODIC_SUBQUERY(subquery, COMMIT_FREQUENCY(LITERAL(1)))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> subquery_plan{new ExpectCreateNode(), new ExpectEmptyResult()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectUnwind(),
            ExpectPeriodicSubquery(subquery_plan),
            ExpectAccumulate({symbol_table.at(*nexpr_x)}),
            ExpectEmptyResult());

  DeleteListContent(&subquery_plan);
}

TEST_F(TestPlanner, PeriodicCommitCreateQueryNestedWith) {
  // Test UNWIND range(1, 3) as x CALL { WITH (n) CREATE (m) } IN TRANSACTIONS OF 1 ROWS;
  FakeDbAccessor dba;

  auto nexpr_x = NEXPR("x", IDENT("x"));
  auto *subquery = SINGLE_QUERY(WITH("x", AS("a")), CREATE(PATTERN(NODE("m"))));
  auto *query = QUERY(SINGLE_QUERY(UNWIND(LIST(LITERAL(1), LITERAL(2), LITERAL(3)), nexpr_x),
                                   CALL_PERIODIC_SUBQUERY(subquery, COMMIT_FREQUENCY(LITERAL(1)))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> subquery_plan{new ExpectProduce(), new ExpectCreateNode(), new ExpectEmptyResult()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectUnwind(),
            ExpectPeriodicSubquery(subquery_plan),
            ExpectAccumulate({symbol_table.at(*nexpr_x)}),
            ExpectEmptyResult());

  DeleteListContent(&subquery_plan);
}

TEST_F(TestPlanner, PeriodicCommitCreateQueryNestedWholeQuery) {
  // Test CALL { UNWIND range(1, 3) as x CREATE (n) } IN TRANSACTIONS OF 1 ROWS;
  FakeDbAccessor dba;

  auto *query = QUERY(SINGLE_QUERY(CALL_PERIODIC_SUBQUERY(
      SINGLE_QUERY(UNWIND(LIST(LITERAL(1), LITERAL(2), LITERAL(3)), AS("x")), CREATE(PATTERN(NODE("n")))),
      COMMIT_FREQUENCY(LITERAL(1)))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> subquery_plan{new ExpectUnwind(), new ExpectCreateNode(), new ExpectEmptyResult()};

  CheckPlan(
      planner.plan(), symbol_table, ExpectPeriodicSubquery(subquery_plan), ExpectAccumulate({}), ExpectEmptyResult());

  DeleteListContent(&subquery_plan);
}

TEST_F(TestPlanner, PeriodicCommitLoadParquet) {
  // Test USING PERIODIC COMMIT 1 LOAD PARQUET FROM "x" AS row CREATE (n) ;
  FakeDbAccessor dba;

  auto *query = PERIODIC_QUERY(SINGLE_QUERY(LOAD_PARQUET(LITERAL("temp"), "row"), CREATE(PATTERN(NODE("n")))),
                               COMMIT_FREQUENCY(LITERAL(1)));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectLoadParquet(),
            ExpectCreateNode(),
            ExpectPeriodicCommit(),
            ExpectEmptyResult());
}

TEST_F(TestPlanner, PeriodicCommitLoadParquetWithCallAtEnd) {
  // Test USING PERIODIC COMMIT 1 LOAD PARQUET FROM "x" AS row CALL { CREATE (n) };
  FakeDbAccessor dba;

  auto *query = PERIODIC_QUERY(
      SINGLE_QUERY(LOAD_PARQUET(LITERAL("temp"), "row"), CALL_SUBQUERY(SINGLE_QUERY(CREATE(PATTERN(NODE("n")))))),
      COMMIT_FREQUENCY(LITERAL(1)));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> subquery_plan{new ExpectCreateNode(), new ExpectEmptyResult()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectLoadParquet(),
            ExpectApply(subquery_plan),
            ExpectPeriodicCommit(),
            ExpectEmptyResult());

  DeleteListContent(&subquery_plan);
}

TEST_F(TestPlanner, PeriodicCommitLoadParquetNested) {
  // Test LOAD PARQUET FROM "x" AS row CALL { CREATE (n) } IN TRANSACTIONS OF 1 ROWS;
  FakeDbAccessor dba;

  auto ident_row = IDENT("row");
  auto *subquery = SINGLE_QUERY(CREATE(PATTERN(NODE("n"))));
  auto *query = QUERY(SINGLE_QUERY(LOAD_PARQUET(LITERAL("temp"), ident_row),
                                   CALL_PERIODIC_SUBQUERY(subquery, COMMIT_FREQUENCY(LITERAL(1)))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> subquery_plan{new ExpectCreateNode(), new ExpectEmptyResult()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectLoadParquet(),
            ExpectPeriodicSubquery(subquery_plan),
            ExpectAccumulate({symbol_table.at(*ident_row)}),
            ExpectEmptyResult());

  DeleteListContent(&subquery_plan);
}

TEST_F(TestPlanner, PeriodicCommitLoadParquetNestedWholeQuery) {
  // Test CALL { LOAD PARQUET FROM "x" AS row CREATE (n) } IN TRANSACTIONS OF 1 ROWS;
  FakeDbAccessor dba;

  auto *query = QUERY(SINGLE_QUERY(CALL_PERIODIC_SUBQUERY(
      SINGLE_QUERY(LOAD_PARQUET(LITERAL("temp"), "row"), CREATE(PATTERN(NODE("n")))), COMMIT_FREQUENCY(LITERAL(1)))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> subquery_plan{new ExpectLoadParquet(), new ExpectCreateNode(), new ExpectEmptyResult()};

  CheckPlan(
      planner.plan(), symbol_table, ExpectPeriodicSubquery(subquery_plan), ExpectAccumulate({}), ExpectEmptyResult());

  DeleteListContent(&subquery_plan);
}

TEST_F(TestPlanner, PeriodicCommitLoadCsv) {
  // Test USING PERIODIC COMMIT 1 LOAD CSV FROM "x" WITH HEADER AS row CREATE (n);
  FakeDbAccessor dba;

  auto *query = PERIODIC_QUERY(SINGLE_QUERY(LOAD_CSV(LITERAL("temp"), "row"), CREATE(PATTERN(NODE("n")))),
                               COMMIT_FREQUENCY(LITERAL(1)));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(
      planner.plan(), symbol_table, ExpectLoadCsv(), ExpectCreateNode(), ExpectPeriodicCommit(), ExpectEmptyResult());
}

TEST_F(TestPlanner, PeriodicCommitLoadCsvWithCallAtEnd) {
  // Test USING PERIODIC COMMIT 1 LOAD CSV FROM "x" WITH HEADER AS row CALL { CREATE (n) };
  FakeDbAccessor dba;

  auto *query = PERIODIC_QUERY(
      SINGLE_QUERY(LOAD_CSV(LITERAL("temp"), "row"), CALL_SUBQUERY(SINGLE_QUERY(CREATE(PATTERN(NODE("n")))))),
      COMMIT_FREQUENCY(LITERAL(1)));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> subquery_plan{new ExpectCreateNode(), new ExpectEmptyResult()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectLoadCsv(),
            ExpectApply(subquery_plan),
            ExpectPeriodicCommit(),
            ExpectEmptyResult());

  DeleteListContent(&subquery_plan);
}

TEST_F(TestPlanner, PeriodicCommitLoadCsvNested) {
  // Test LOAD CSV FROM "x" WITH HEADER AS row CALL { CREATE (n) } IN TRANSACTIONS OF 1 ROWS;
  FakeDbAccessor dba;

  auto ident_row = IDENT("row");
  auto *subquery = SINGLE_QUERY(CREATE(PATTERN(NODE("n"))));
  auto *query = QUERY(SINGLE_QUERY(LOAD_CSV(LITERAL("temp"), ident_row),
                                   CALL_PERIODIC_SUBQUERY(subquery, COMMIT_FREQUENCY(LITERAL(1)))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> subquery_plan{new ExpectCreateNode(), new ExpectEmptyResult()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectLoadCsv(),
            ExpectPeriodicSubquery(subquery_plan),
            ExpectAccumulate({symbol_table.at(*ident_row)}),
            ExpectEmptyResult());

  DeleteListContent(&subquery_plan);
}

TEST_F(TestPlanner, PeriodicCommitLoadCsvNestedWholeQuery) {
  // Test CALL { LOAD CSV FROM "x" WITH HEADER AS row CREATE (n) } IN TRANSACTIONS OF 1 ROWS;
  FakeDbAccessor dba;

  auto *query = QUERY(SINGLE_QUERY(CALL_PERIODIC_SUBQUERY(
      SINGLE_QUERY(LOAD_CSV(LITERAL("temp"), "row"), CREATE(PATTERN(NODE("n")))), COMMIT_FREQUENCY(LITERAL(1)))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> subquery_plan{new ExpectLoadCsv(), new ExpectCreateNode(), new ExpectEmptyResult()};

  CheckPlan(
      planner.plan(), symbol_table, ExpectPeriodicSubquery(subquery_plan), ExpectAccumulate({}), ExpectEmptyResult());

  DeleteListContent(&subquery_plan);
}

TEST_F(TestPlanner, PeriodicCommitCreateCallProcedure) {
  // Test USING PERIODIC COMMIT 1 CALL migrate.migrate() YIELD result CREATE (n);
  FakeDbAccessor dba;

  auto *ast_call = storage.template Create<memgraph::query::CallProcedure>();
  auto *query = PERIODIC_QUERY(SINGLE_QUERY(ast_call, CREATE(PATTERN(NODE("n")))), COMMIT_FREQUENCY(LITERAL(1)));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectBasicCallProcedure(),
            ExpectCreateNode(),
            ExpectPeriodicCommit(),
            ExpectEmptyResult());
}

TEST_F(TestPlanner, PeriodicCommitCreateCallProcedureNested) {
  // Test CALL migrate.migrate() YIELD result CALL { CREATE (n) } IN TRANSACTIONS OF 1 ROWS;
  FakeDbAccessor dba;

  auto *ast_call = storage.template Create<memgraph::query::CallProcedure>();
  auto *subquery = SINGLE_QUERY(CREATE(PATTERN(NODE("n"))));
  auto *query = QUERY(SINGLE_QUERY(ast_call, CALL_PERIODIC_SUBQUERY(subquery, COMMIT_FREQUENCY(LITERAL(1)))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> subquery_plan{new ExpectCreateNode(), new ExpectEmptyResult()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectBasicCallProcedure(),
            ExpectPeriodicSubquery(subquery_plan),
            ExpectAccumulate({}),
            ExpectEmptyResult());

  DeleteListContent(&subquery_plan);
}

TEST_F(TestPlanner, PeriodicCommitCreateCallProcedureNestedWholeQuery) {
  // Test CALL { CALL migrate.migrate() YIELD result CREATE (n) } IN TRANSACTIONS OF 1 ROWS;
  FakeDbAccessor dba;

  auto *ast_call = storage.template Create<memgraph::query::CallProcedure>();
  auto *query = QUERY(SINGLE_QUERY(
      CALL_PERIODIC_SUBQUERY(SINGLE_QUERY(ast_call, CREATE(PATTERN(NODE("n")))), COMMIT_FREQUENCY(LITERAL(1)))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> subquery_plan{
      new ExpectBasicCallProcedure(), new ExpectCreateNode(), new ExpectEmptyResult()};

  CheckPlan(
      planner.plan(), symbol_table, ExpectPeriodicSubquery(subquery_plan), ExpectAccumulate({}), ExpectEmptyResult());

  DeleteListContent(&subquery_plan);
}

TEST_F(TestPlanner, PeriodicSubqueryWithDeleteCantCombine) {
  // Test MATCH (n) CALL { WITH n DETACH DELETE n } IN TRANSACTIONS OF 1 ROWS;
  FakeDbAccessor dba;

  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                   CALL_PERIODIC_SUBQUERY(SINGLE_QUERY(WITH("n"), DELETE(IDENT("n"))), COMMIT_FREQUENCY(LITERAL(1)))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  ASSERT_THROW(MakePlanner<Planner>(&dba, storage, symbol_table, query), memgraph::utils::NotYetImplemented);
}

TEST_F(TestPlanner, PeriodicCommitWithDelete) {
  // Test USING PERIODIC COMMIT 1 MATCH (n) DETACH DELETE n;
  FakeDbAccessor dba;

  auto *query =
      PERIODIC_QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), DELETE(IDENT("n"))), COMMIT_FREQUENCY(LITERAL(1)));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectDelete(), ExpectPeriodicCommit(), ExpectEmptyResult());
}

TEST_F(TestPlanner, ORLabelExpressionWithoutBothIndices) {
  // Test MATCH (n:Label1|Label2) RETURN n
  FakeDbAccessor dba;
  auto label1 = dba.Label("Label1");
  [[maybe_unused]] auto label2 = dba.Label("Label2");

  // Create only one index
  dba.SetIndexCount(label1, 1);

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE_WITH_LABELS("n", {"Label1", "Label2"}))), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, ORLabelExpressionWithIndex) {
  // Test MATCH (n:Label1|Label2) RETURN n
  FakeDbAccessor dba;
  auto label1 = dba.Label("Label1");
  auto label2 = dba.Label("Label2");
  auto property = PROPERTY_PAIR(dba, "prop");

  dba.SetIndexCount(label1, 1);
  dba.SetIndexCount(label2, 1);
  dba.SetIndexCount(label1, property.second, 1);  // this index shouldn't be used in this query
  dba.SetIndexCount(label2, property.second, 1);  // this index shouldn't be used in this query

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE_WITH_LABELS("n", {"Label1", "Label2"}))), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> left_subquery_part{new ExpectScanAllByLabel()};
  std::list<BaseOpChecker *> right_subquery_part{new ExpectScanAllByLabel()};
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectUnion(left_subquery_part, right_subquery_part),
            ExpectDistinct(),
            ExpectProduce());

  DeleteListContent(&left_subquery_part);
  DeleteListContent(&right_subquery_part);
}

TEST_F(TestPlanner, ORLabelExpressionWithMultipleLabels) {
  // Test MATCH (n:Label1|Label2|Label3) RETURN n
  FakeDbAccessor dba;
  auto label1 = dba.Label("Label1");
  auto label2 = dba.Label("Label2");
  auto label3 = dba.Label("Label3");

  dba.SetIndexCount(label1, 3);
  dba.SetIndexCount(label2, 2);
  dba.SetIndexCount(label3, 1);

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE_WITH_LABELS("n", {"Label1", "Label2", "Label3"}))), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  // expect union of union and scan all by label
  std::list<BaseOpChecker *> left_subquery_part{new ExpectScanAllByLabel()};
  std::list<BaseOpChecker *> right_subquery_part{new ExpectScanAllByLabel()};
  // Single deduplicating Distinct sits at the top of the whole Union tree; the
  // intermediate Union has no Distinct of its own.
  std::list<BaseOpChecker *> first_subquery_plan{new ExpectUnion(left_subquery_part, right_subquery_part)};
  std::list<BaseOpChecker *> second_subquery_plan{new ExpectScanAllByLabel()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectUnion(first_subquery_plan, second_subquery_plan),
            ExpectDistinct(),
            ExpectProduce());

  DeleteListContent(&left_subquery_part);
  DeleteListContent(&right_subquery_part);
  DeleteListContent(&first_subquery_plan);
  DeleteListContent(&second_subquery_plan);
}

TEST_F(TestPlanner, ORLabelExpressionWhereClause) {
  // Test MATCH (n) WHERE n:Label1 OR n:Label2 RETURN n
  FakeDbAccessor dba;
  auto label1_ix = std::vector<memgraph::query::LabelIx>{storage.GetLabelIx("Label1")};
  auto label2_ix = std::vector<memgraph::query::LabelIx>{storage.GetLabelIx("Label2")};
  auto label1_id = dba.Label("Label1");
  auto label2_id = dba.Label("Label2");

  dba.SetIndexCount(label1_id, 1);
  dba.SetIndexCount(label2_id, 1);

  auto node_identifier = IDENT("n");
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                         WHERE(OR(LABELS_TEST(node_identifier, label1_ix), LABELS_TEST(node_identifier, label2_ix))),
                         RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> left_subquery_part{new ExpectScanAllByLabel()};
  std::list<BaseOpChecker *> right_subquery_part{new ExpectScanAllByLabel()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectUnion(left_subquery_part, right_subquery_part),
            ExpectDistinct(),
            ExpectProduce());

  DeleteListContent(&left_subquery_part);
  DeleteListContent(&right_subquery_part);
}

TEST_F(TestPlanner, ORLabelExpressionWhereClauseMultipleLabels) {
  // Test MATCH (n) WHERE n:Label1 OR n:Label2 OR n:Label3 RETURN n
  FakeDbAccessor dba;
  auto label1_ix = std::vector<memgraph::query::LabelIx>{storage.GetLabelIx("Label1")};
  auto label2_ix = std::vector<memgraph::query::LabelIx>{storage.GetLabelIx("Label2")};
  auto label3_ix = std::vector<memgraph::query::LabelIx>{storage.GetLabelIx("Label3")};
  auto label1_id = dba.Label("Label1");
  auto label2_id = dba.Label("Label2");
  auto label3_id = dba.Label("Label3");

  dba.SetIndexCount(label1_id, 3);
  dba.SetIndexCount(label2_id, 2);
  dba.SetIndexCount(label3_id, 1);

  auto node_identifier = IDENT("n");
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                   WHERE(OR(LABELS_TEST(node_identifier, label1_ix),
                            OR(LABELS_TEST(node_identifier, label2_ix), LABELS_TEST(node_identifier, label3_ix)))),
                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> left_subquery_part{new ExpectScanAllByLabel()};
  std::list<BaseOpChecker *> right_subquery_part{new ExpectScanAllByLabel()};
  // Single deduplicating Distinct sits at the top of the whole Union tree; the
  // intermediate Union has no Distinct of its own.
  std::list<BaseOpChecker *> first_subquery_plan{new ExpectUnion(left_subquery_part, right_subquery_part)};
  std::list<BaseOpChecker *> second_subquery_plan{new ExpectScanAllByLabel()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectUnion(first_subquery_plan, second_subquery_plan),
            ExpectDistinct(),
            ExpectProduce());

  DeleteListContent(&first_subquery_plan);
  DeleteListContent(&second_subquery_plan);
  DeleteListContent(&left_subquery_part);
  DeleteListContent(&right_subquery_part);
}

// Collects the shape of an index-disjunction plan: how many Distinct operators
// it contains and the maximum nesting depth of Union operators along any path.
struct UnionPlanShape : public memgraph::query::plan::HierarchicalLogicalOperatorVisitor {
  using HierarchicalLogicalOperatorVisitor::PostVisit;
  using HierarchicalLogicalOperatorVisitor::PreVisit;
  using HierarchicalLogicalOperatorVisitor::Visit;

  int distinct_count = 0;
  int union_count = 0;
  int once_count = 0;
  int cur_union_depth = 0;
  int max_union_depth = 0;

  bool PreVisit(memgraph::query::plan::Distinct & /*unused*/) override {
    ++distinct_count;
    return true;
  }

  bool PreVisit(memgraph::query::plan::Union & /*unused*/) override {
    ++union_count;
    ++cur_union_depth;
    max_union_depth = std::max(max_union_depth, cur_union_depth);
    return true;
  }

  bool PostVisit(memgraph::query::plan::Union & /*unused*/) override {
    --cur_union_depth;
    return true;
  }

  bool Visit(memgraph::query::plan::Once & /*unused*/) override {
    ++once_count;
    return true;
  }
};

TEST_F(TestPlanner, ORLabelExpressionBalancedUnionTree) {
  // MATCH (n) WHERE n:L0 OR n:L1 OR ... OR n:L7 RETURN n, all labels indexed.
  // The disjunction compiles to a single Distinct over a balanced Union tree,
  // so its depth is O(log N) (ceil(log2(8)) == 3), not the N-1 == 7 of a
  // left-deep chain. Deep left-deep trees overflow the executor stack.
  FakeDbAccessor dba;
  constexpr int kLabels = 8;
  auto node_identifier = IDENT("n");
  memgraph::query::Expression *or_expr = nullptr;
  for (int i = 0; i < kLabels; ++i) {
    const auto name = "L" + std::to_string(i);
    dba.SetIndexCount(dba.Label(name), 1);
    auto label_ix = std::vector<memgraph::query::LabelIx>{storage.GetLabelIx(name)};
    memgraph::query::Expression *test = LABELS_TEST(node_identifier, label_ix);
    or_expr = or_expr ? static_cast<memgraph::query::Expression *>(OR(or_expr, test)) : test;
  }
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(or_expr), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  UnionPlanShape shape;
  planner.plan().Accept(shape);
  EXPECT_EQ(shape.distinct_count, 1);
  EXPECT_EQ(shape.max_union_depth, 3);
}

// Direct unit test of the disjunction-lowering fold, independent of the planner:
// feed it N synthetic leaf scans and assert the shape of the tree it builds.
TEST(BalancedDisjunctionUnion, ShapeByScanCount) {
  using memgraph::query::plan::BalancedDisjunctionUnion;
  using memgraph::query::plan::LogicalOperator;
  using memgraph::query::plan::Once;
  const memgraph::query::Symbol node_symbol{"n", 0, /*user_declared=*/false};

  auto make_scans = [](int n) {
    std::vector<std::unique_ptr<LogicalOperator>> scans;
    scans.reserve(n);
    for (int i = 0; i < n; ++i) scans.push_back(std::make_unique<Once>());
    return scans;
  };

  // A single scan is returned unchanged: no Union, no Distinct.
  {
    auto root = BalancedDisjunctionUnion(make_scans(1), node_symbol);
    UnionPlanShape shape;
    root->Accept(shape);
    EXPECT_EQ(shape.distinct_count, 0);
    EXPECT_EQ(shape.union_count, 0);
    EXPECT_EQ(shape.max_union_depth, 0);
    EXPECT_EQ(shape.once_count, 1);
  }

  // For N > 1: exactly one top Distinct, N-1 Unions, N leaves preserved, and the
  // tree is balanced so its Union-nesting depth is ceil(log2(N)) rather than the
  // N-1 of a left-deep chain (the property that keeps the executor stack safe).
  for (int n : {2, 3, 4, 5, 8, 13, 36}) {
    auto root = BalancedDisjunctionUnion(make_scans(n), node_symbol);
    UnionPlanShape shape;
    root->Accept(shape);
    EXPECT_EQ(shape.distinct_count, 1) << "n=" << n;
    EXPECT_EQ(shape.union_count, n - 1) << "n=" << n;
    EXPECT_EQ(shape.once_count, n) << "n=" << n;
    const int expected_depth = static_cast<int>(std::ceil(std::log2(n)));
    EXPECT_EQ(shape.max_union_depth, expected_depth) << "n=" << n;
  }
}

// UsedIndexChecker validates a cached plan by collecting the indices it relies
// on, then checking they are all still ready. For composite operators it relies
// on Accept to descend into every branch (it must not traverse manually). This
// asserts that contract holds across a balanced Union tree: every label scan, on
// both sides at every level, must be collected. A skipped branch would drop a
// label, letting a stale plan that references a since-dropped index survive
// validation -- the crash this guards against.
TEST(UsedIndexChecker, CollectsEveryBranchOfDisjunctionUnion) {
  using memgraph::query::plan::BalancedDisjunctionUnion;
  using memgraph::query::plan::LogicalOperator;
  using memgraph::query::plan::Once;
  using memgraph::query::plan::ScanAllByLabel;
  using memgraph::query::plan::UsedIndexChecker;

  FakeDbAccessor dba;
  const memgraph::query::Symbol node_symbol{"n", 0, /*user_declared=*/false};
  const std::shared_ptr<LogicalOperator> input = std::make_shared<Once>();

  // Four labels => a depth-2 balanced Union tree, so both branches at both
  // levels must be traversed for all labels to be collected.
  std::vector<memgraph::storage::LabelId> labels;
  std::vector<std::unique_ptr<LogicalOperator>> scans;
  for (const auto *name : {"L0", "L1", "L2", "L3"}) {
    auto label = dba.Label(name);
    labels.push_back(label);
    scans.push_back(std::make_unique<ScanAllByLabel>(input, node_symbol, label));
  }

  auto root = BalancedDisjunctionUnion(std::move(scans), node_symbol);

  UsedIndexChecker checker;
  root->Accept(checker);

  EXPECT_THAT(checker.required_indices_.label_, ::testing::UnorderedElementsAreArray(labels));
}

// Whether a plan can run with no storage transaction. An operator's classification comes from the
// read-write type it already declares, so an operator added later is covered by that declaration.
TEST(PlanRequiresStorageAccess, StorageFreePlans) {
  const std::shared_ptr<LogicalOperator> once = std::make_shared<Once>();

  EXPECT_FALSE(PlanRequiresStorageAccess(*once));

  auto produce = std::make_shared<Produce>(once, std::vector<memgraph::query::NamedExpression *>{});
  EXPECT_FALSE(PlanRequiresStorageAccess(*produce));

  // Everything the graph-access analysis can admit ahead of a projection: an unwind, an aggregate, an
  // ordering, and a call to a procedure that reaches no graph.
  memgraph::query::AstStorage storage;
  const memgraph::query::Symbol x_symbol{"x", 0, /*user_declared=*/true};
  auto unwind = std::make_shared<Unwind>(once, storage.Create<memgraph::query::PrimitiveLiteral>(1), x_symbol);
  EXPECT_FALSE(PlanRequiresStorageAccess(*unwind));

  auto skip = std::make_shared<Skip>(unwind, storage.Create<memgraph::query::PrimitiveLiteral>(1));
  EXPECT_FALSE(PlanRequiresStorageAccess(*skip));

  auto distinct = std::make_shared<Distinct>(skip, std::vector<memgraph::query::Symbol>{x_symbol});
  EXPECT_FALSE(PlanRequiresStorageAccess(*distinct));

  auto call = std::make_shared<CallProcedure>();
  call->input_ = distinct;
  call->procedure_name_ = "mg.procedures";
  call->result_fields_ = {"name"};
  call->graph_access_ = memgraph::query::GraphAccess::None;
  call->result_symbols_ = {memgraph::query::Symbol{"name", 1, /*user_declared=*/true}};
  EXPECT_FALSE(PlanRequiresStorageAccess(*call));
}

TEST(PlanRequiresStorageAccess, PlansThatReachStorage) {
  FakeDbAccessor dba;
  const std::shared_ptr<LogicalOperator> once = std::make_shared<Once>();
  const memgraph::query::Symbol node_symbol{"n", 0, /*user_declared=*/false};

  auto scan = std::make_shared<ScanAllByLabel>(once, node_symbol, dba.Label("L"));
  EXPECT_TRUE(PlanRequiresStorageAccess(*scan));

  // A scan anywhere under an otherwise storage-free plan still counts.
  auto produce_over_scan = std::make_shared<Produce>(scan, std::vector<memgraph::query::NamedExpression *>{});
  EXPECT_TRUE(PlanRequiresStorageAccess(*produce_over_scan));

  // A procedure that made no declaration is assumed to reach the graph.
  auto undeclared_call = std::make_shared<CallProcedure>();
  undeclared_call->input_ = once;
  undeclared_call->procedure_name_ = "example.proc";
  undeclared_call->result_fields_ = {"name"};
  undeclared_call->graph_access_ = memgraph::query::GraphAccess::Read;
  undeclared_call->result_symbols_ = {memgraph::query::Symbol{"name", 1, /*user_declared=*/true}};
  EXPECT_TRUE(PlanRequiresStorageAccess(*undeclared_call));

  // A write procedure reaches storage. It cannot also be graph-free: a procedure writes through the
  // graph it is handed, and registration rejects a declaration claiming both.
  auto writing_call = std::make_shared<CallProcedure>();
  writing_call->input_ = once;
  writing_call->procedure_name_ = "example.writer";
  writing_call->result_fields_ = {"name"};
  writing_call->graph_access_ = memgraph::query::GraphAccess::Write;
  writing_call->result_symbols_ = {memgraph::query::Symbol{"name", 1, /*user_declared=*/true}};
  EXPECT_TRUE(PlanRequiresStorageAccess(*writing_call));
}

TEST_F(TestPlanner, ORLabelExpressionMatchWhereCombination) {
  // Test Match (n:Label1|Label2) WHERE n:Label3 OR n:Label4 RETURN n
  FakeDbAccessor dba;
  auto label1_id = dba.Label("Label1");
  auto label2_id = dba.Label("Label2");
  auto label3_ix = std::vector<memgraph::query::LabelIx>{storage.GetLabelIx("Label3")};
  auto label4_ix = std::vector<memgraph::query::LabelIx>{storage.GetLabelIx("Label4")};
  auto label3_id = dba.Label("Label3");
  auto label4_id = dba.Label("Label4");

  dba.SetIndexCount(label1_id, 1);
  dba.SetIndexCount(label2_id, 1);
  dba.SetIndexCount(label3_id, 2);
  dba.SetIndexCount(label4_id, 2);

  auto node_identifier = IDENT("n");
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE_WITH_LABELS("n", {"Label1", "Label2"}))),
                         WHERE(OR(LABELS_TEST(node_identifier, label3_ix), LABELS_TEST(node_identifier, label4_ix))),
                         RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> left_subquery_part{new ExpectScanAllByLabel(label1_id)};
  std::list<BaseOpChecker *> right_subquery_part{new ExpectScanAllByLabel(label2_id)};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectUnion(left_subquery_part, right_subquery_part),
            ExpectDistinct(),
            ExpectFilter(),
            ExpectProduce());

  DeleteListContent(&left_subquery_part);
  DeleteListContent(&right_subquery_part);
}

TEST_F(TestPlanner, LabelExpressionCombination) {
  // Test MATCH (n) WHERE n:Label1 OR n:Label2 AND n:Label3 RETURN n -> fallback to scan all and generic filter
  FakeDbAccessor dba;
  auto label1_ix = std::vector<memgraph::query::LabelIx>{storage.GetLabelIx("Label1")};
  auto label2_ix = std::vector<memgraph::query::LabelIx>{storage.GetLabelIx("Label2")};
  auto label3_ix = std::vector<memgraph::query::LabelIx>{storage.GetLabelIx("Label3")};
  auto label1_id = dba.Label("Label1");
  auto label2_id = dba.Label("Label2");
  auto label3_id = dba.Label("Label3");

  dba.SetIndexCount(label1_id, 3);
  dba.SetIndexCount(label2_id, 2);
  dba.SetIndexCount(label3_id, 1);

  auto node_identifier = IDENT("n");
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                   WHERE(OR(LABELS_TEST(node_identifier, label1_ix),
                            AND(LABELS_TEST(node_identifier, label2_ix), LABELS_TEST(node_identifier, label3_ix)))),
                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectProduce());
}

// A negation and a wildcard name no label to scan by, so both scan everything and filter.
TEST_F(TestPlanner, LabelNegationAndWildcardScanAll) {
  // MATCH (n:!Label1) RETURN n  /  MATCH (n:%) RETURN n
  FakeDbAccessor dba;
  dba.SetIndexCount(dba.Label("Label1"), 1);

  for (auto *term_node : {NODE_WITH_TERM("n", LABEL_TERM_NOT(LABEL_TERM_LEAF("Label1"))),
                          NODE_WITH_TERM("n", LABEL_TERM_WILDCARD()),
                          NODE_WITH_TERM("n", LABEL_TERM_NOT(LABEL_TERM_WILDCARD()))}) {
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(term_node)), RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

    CheckPlan(planner.plan(), symbol_table, ExpectScanAllAndNoIndex(), ExpectFilter(), ExpectProduce());
  }
}

// An edge-type index scan implies the type, not `%`, so `r:%` keeps its filter: without the index the test
// raises on an edge, and with it the same has to happen.
TEST_F(TestPlanner, WildcardSurvivesEdgeTypeIndexScan) {
  // MATCH ()-[r]->() WHERE r:Type1 AND r:% RETURN r
  FakeDbAccessor dba;
  dba.SetIndexCount(dba.EdgeType("Type1"), 1);

  auto *wildcard = LabelsTest::Make(storage, IDENT("r"), LABEL_TERM_WILDCARD());
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("anon1"), EDGE("r", memgraph::query::EdgeAtom::Direction::OUT), NODE("anon2"))),
                   WHERE(AND(LABELS_TEST(IDENT("r"), std::vector{storage.GetLabelIx("Type1")}), wildcard)),
                   RETURN("r")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(), symbol_table, ExpectScanAllByEdgeType(), ExpectFilter(), ExpectProduce());
}

// A label a disjunction repeats is one choice, so it earns one index scan.
TEST_F(TestPlanner, RepeatedDisjunctionLabelIsScannedOnce) {
  FakeDbAccessor dba;
  auto label1_id = dba.Label("Label1");
  auto label2_id = dba.Label("Label2");
  dba.SetIndexCount(label1_id, 1);
  dba.SetIndexCount(label2_id, 1);

  {
    // MATCH (n:Label1|Label1) RETURN n
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE_WITH_LABELS("n", {"Label1", "Label1"}))), RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAllByLabel(label1_id), ExpectProduce());
  }
  {
    // MATCH (n:Label1|Label2|Label1) RETURN n
    auto *query =
        QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE_WITH_LABELS("n", {"Label1", "Label2", "Label1"}))), RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    std::list<BaseOpChecker *> left_subquery_part{new ExpectScanAllByLabel(label1_id)};
    std::list<BaseOpChecker *> right_subquery_part{new ExpectScanAllByLabel(label2_id)};
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectUnion(left_subquery_part, right_subquery_part),
              ExpectDistinct(),
              ExpectProduce());
    DeleteListContent(&left_subquery_part);
    DeleteListContent(&right_subquery_part);
  }
}

// A choice that names one label demands that label outright, so it merges into the node's labels, not a group.
TEST_F(TestPlanner, OneLabelChoiceIsAPlainLabel) {
  FakeDbAccessor dba;
  // MATCH (n:(Label1|Label1)&Label2) RETURN n
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE_WITH_TERM("n",
                                   LABEL_TERM_AND(LABEL_TERM_OR(LABEL_TERM_LEAF("Label1"), LABEL_TERM_LEAF("Label1")),
                                                  LABEL_TERM_LEAF("Label2"))))),
      RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilterLabels({"Label1", "Label2"}), ExpectProduce());
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilterOrLabels({}), ExpectProduce());
}

// A mixed term still hands index selection the disjunction it can use, and keeps the rest as a filter. The same
// expression in pattern position and in WHERE has to reach the planner the same way.
TEST_F(TestPlanner, MixedTermExtractsTheDisjunction) {
  FakeDbAccessor dba;
  dba.SetIndexCount(dba.Label("Label1"), 1);
  dba.SetIndexCount(dba.Label("Label2"), 1);

  auto term = [&] {
    return LABEL_TERM_AND(LABEL_TERM_OR(LABEL_TERM_LEAF("Label1"), LABEL_TERM_LEAF("Label2")),
                          LABEL_TERM_NOT(LABEL_TERM_LEAF("Label3")));
  };
  std::vector<memgraph::query::CypherQuery *> cases{
      // MATCH (n:(Label1|Label2)&!Label3) RETURN n
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE_WITH_TERM("n", term()))), RETURN("n"))),
      // MATCH (n) WHERE n:(Label1|Label2)&!Label3 RETURN n
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(LabelsTest::Make(storage, IDENT("n"), term())), RETURN("n"))),
  };
  for (auto *query : cases) {
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

    // The index scans consume the disjunction, so the filter left above them tests only the negation.
    std::list<BaseOpChecker *> left_subquery_part{new ExpectScanAllByLabel()};
    std::list<BaseOpChecker *> right_subquery_part{new ExpectScanAllByLabel()};
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectUnion(left_subquery_part, right_subquery_part),
              ExpectDistinct(),
              ExpectFilterOrLabels({}),
              ExpectProduce());

    DeleteListContent(&left_subquery_part);
    DeleteListContent(&right_subquery_part);
  }
}

// A node already bound by an earlier clause is not scanned again, and a term over it still filters.
TEST_F(TestPlanner, BoundNodeWithTermOnlyGetsAFilter) {
  // MATCH (n) WITH n MATCH (n:!Label1) RETURN n
  FakeDbAccessor dba;
  dba.SetIndexCount(dba.Label("Label1"), 1);

  auto *node = NODE_WITH_TERM("n", LABEL_TERM_NOT(LABEL_TERM_LEAF("Label1")));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WITH("n"), MATCH(PATTERN(node)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectProduce(), ExpectFilter(), ExpectProduce());
}

// A term demands no label outright, so no label merges into it: a scan by the label would then take the whole
// filter, `!Label1` with it.
TEST_F(TestPlanner, TermTestIsNeverALabelFilter) {
  // MATCH (n:!Label1) WHERE n:Label1 RETURN n
  FakeDbAccessor dba;
  auto label1_id = dba.Label("Label1");
  dba.SetIndexCount(label1_id, 1);

  auto *node = NODE_WITH_TERM("n", LABEL_TERM_NOT(LABEL_TERM_LEAF("Label1")));
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(node)), WHERE(LABELS_TEST(IDENT("n"), std::vector{storage.GetLabelIx("Label1")})), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(), symbol_table, ExpectScanAllByLabel(label1_id), ExpectFilter(), ExpectProduce());
}

// `!!` cancels out before the term splits, so a label under it still earns its index scan.
TEST_F(TestPlanner, DoubleNegationKeepsTheIndexScan) {
  FakeDbAccessor dba;
  auto label1_id = dba.Label("Label1");
  dba.SetIndexCount(label1_id, 1);
  using Groups = std::vector<std::set<std::string>>;

  {
    // MATCH (n:!!Label1) RETURN n
    auto *node = NODE_WITH_TERM("n", LABEL_TERM_NOT(LABEL_TERM_NOT(LABEL_TERM_LEAF("Label1"))));
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(node)), RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAllByLabel(label1_id), ExpectProduce());
  }
  {
    // MATCH (n:!!(Label1&(Label2|Label3))) RETURN n
    auto *node = NODE_WITH_TERM(
        "n",
        LABEL_TERM_NOT(LABEL_TERM_NOT(LABEL_TERM_AND(
            LABEL_TERM_LEAF("Label1"), LABEL_TERM_OR(LABEL_TERM_LEAF("Label2"), LABEL_TERM_LEAF("Label3"))))));
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(node)), RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAllByLabel(label1_id),
              ExpectFilterOrLabels(Groups{{"Label2", "Label3"}}),
              ExpectProduce());
  }
  {
    // MATCH (n:!Label2&!!(Label1&!Label3)) RETURN n -- the `&` under `!!` flattens into the outer one.
    auto *node =
        NODE_WITH_TERM("n",
                       LABEL_TERM_AND(LABEL_TERM_NOT(LABEL_TERM_LEAF("Label2")),
                                      LABEL_TERM_NOT(LABEL_TERM_NOT(LABEL_TERM_AND(
                                          LABEL_TERM_LEAF("Label1"), LABEL_TERM_NOT(LABEL_TERM_LEAF("Label3")))))));
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(node)), RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAllByLabel(label1_id), ExpectFilter(), ExpectProduce());
  }
}

// The pieces a term splits into merge with what WHERE says of the node, as separately written tests do.
TEST_F(TestPlanner, SplitTermMergesWithWhereGroup) {
  // MATCH (n:(Label1|Label2)&!Label3) WHERE n:Label3|Label1 RETURN n
  FakeDbAccessor dba;
  dba.SetIndexCount(dba.Label("Label1"), 1);
  dba.SetIndexCount(dba.Label("Label2"), 1);
  dba.SetIndexCount(dba.Label("Label3"), 1);
  using Groups = std::vector<std::set<std::string>>;

  auto *node = NODE_WITH_TERM("n",
                              LABEL_TERM_AND(LABEL_TERM_OR(LABEL_TERM_LEAF("Label1"), LABEL_TERM_LEAF("Label2")),
                                             LABEL_TERM_NOT(LABEL_TERM_LEAF("Label3"))));
  auto *where = LABELS_TEST(IDENT("n"),
                            std::vector{storage.GetLabelIx("Label3"), storage.GetLabelIx("Label1")},
                            /*or_group=*/true);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(node)), WHERE(where), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> left_subquery_part{new ExpectScanAllByLabel()};
  std::list<BaseOpChecker *> right_subquery_part{new ExpectScanAllByLabel()};
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectUnion(left_subquery_part, right_subquery_part),
            ExpectDistinct(),
            ExpectFilterOrLabels(Groups{{"Label1", "Label2"}, {"Label3", "Label1"}}),
            ExpectProduce());
  DeleteListContent(&left_subquery_part);
  DeleteListContent(&right_subquery_part);
}

/// Checks how many filters one Filter operator holds.
class ExpectFilterCount : public OpChecker<Filter> {
 public:
  explicit ExpectFilterCount(size_t count) : count_(count) {}

  void ExpectOp(Filter &filter, const SymbolTable &) override {
    EXPECT_EQ(std::ranges::distance(filter.all_filters_.begin(), filter.all_filters_.end()), count_);
  }

 private:
  size_t count_;
};

// A term with no conjunct index selection can use stays one test, so the node's labels are read once for it.
TEST_F(TestPlanner, TermWithoutIndexableConjunctIsOneFilter) {
  // MATCH (n:!Label1&!Label2) RETURN n
  FakeDbAccessor dba;
  dba.SetIndexCount(dba.Label("Label1"), 1);

  auto *node = NODE_WITH_TERM(
      "n", LABEL_TERM_AND(LABEL_TERM_NOT(LABEL_TERM_LEAF("Label1")), LABEL_TERM_NOT(LABEL_TERM_LEAF("Label2"))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(node)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(), symbol_table, ExpectScanAllAndNoIndex(), ExpectFilterCount(1), ExpectProduce());
}

// The conjuncts index selection cannot use stay one test beside the label it scans by.
TEST_F(TestPlanner, TermRestBesideAnIndexedLabelIsOneFilter) {
  // MATCH (n:Label1&!Label2&!Label3) RETURN n
  FakeDbAccessor dba;
  auto label1_id = dba.Label("Label1");
  dba.SetIndexCount(label1_id, 1);

  auto *node = NODE_WITH_TERM("n",
                              LABEL_TERM_AND(LABEL_TERM_LEAF("Label1"),
                                             LABEL_TERM_NOT(LABEL_TERM_LEAF("Label2")),
                                             LABEL_TERM_NOT(LABEL_TERM_LEAF("Label3"))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(node)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(), symbol_table, ExpectScanAllByLabel(label1_id), ExpectFilterCount(1), ExpectProduce());
}

// A subject that is no identifier is not split, as each piece would evaluate it again; nor can its label reach
// an index.
TEST_F(TestPlanner, TermOverAnExpressionIsNotSplit) {
  // MATCH (n) WHERE head([n]):Label1&!Label2 RETURN n
  FakeDbAccessor dba;
  dba.SetIndexCount(dba.Label("Label1"), 1);

  auto *subject = FN("head", LIST(IDENT("n")));
  auto *where = LabelsTest::Make(
      storage, subject, LABEL_TERM_AND(LABEL_TERM_LEAF("Label1"), LABEL_TERM_NOT(LABEL_TERM_LEAF("Label2"))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(where), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(), symbol_table, ExpectScanAllAndNoIndex(), ExpectFilterCount(1), ExpectProduce());
}

// WITH ... WHERE builds its Filter from the expression, so the expression is split as filter collection splits it,
// and the index scan below takes its label out of the filter.
TEST_F(TestPlanner, WithWhereLabelExpressionUsesTheIndex) {
  // MATCH (n) WITH * WHERE n:Label1&!Label2 RETURN n
  FakeDbAccessor dba;
  auto label1_id = dba.Label("Label1");
  dba.SetIndexCount(label1_id, 1);

  auto *where = LabelsTest::Make(
      storage, IDENT("n"), LABEL_TERM_AND(LABEL_TERM_LEAF("Label1"), LABEL_TERM_NOT(LABEL_TERM_LEAF("Label2"))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WITH("*"), WHERE(where), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByLabel(label1_id),
            ExpectProduce(),
            ExpectFilterLabels(std::set<std::string>{}),
            ExpectProduce());
}

// A label expression in CALL ... YIELD ... WHERE splits as one in MATCH ... WHERE does, so the index scan below
// takes its label out of the filter.
TEST_F(TestPlanner, CallYieldWhereLabelExpressionUsesTheIndex) {
  // MATCH (n) CALL proc() YIELD field WHERE n:Label1&!Label2 RETURN n
  FakeDbAccessor dba;
  auto label1_id = dba.Label("Label1");
  dba.SetIndexCount(label1_id, 1);

  auto term = [&] {
    return LabelsTest::Make(
        storage, IDENT("n"), LABEL_TERM_AND(LABEL_TERM_LEAF("Label1"), LABEL_TERM_NOT(LABEL_TERM_LEAF("Label2"))));
  };
  auto negation = [&](memgraph::query::Expression *operand) {
    return storage.template Create<memgraph::query::NotOperator>(operand);
  };
  auto plan_with = [&](memgraph::query::Expression *where) {
    auto *ast_call = storage.template Create<memgraph::query::CallProcedure>();
    ast_call->procedure_name_ = "proc";
    ast_call->result_fields_ = {"field"};
    ast_call->result_identifiers_ = {IDENT("field")};
    ast_call->where_ = WHERE(where);
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), ast_call, RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    std::vector<Symbol> result_syms;
    for (const auto *ident : ast_call->result_identifiers_) {
      result_syms.push_back(symbol_table.at(*ident));
    }
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    auto call =
        ExpectCallProcedure(ast_call->procedure_name_, ast_call->arguments_, ast_call->result_fields_, result_syms);
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAllByLabel(label1_id),
              call,
              ExpectFilterLabels(std::set<std::string>{}),
              ExpectProduce());
  };

  // WHERE n:Label1&!Label2
  plan_with(term());
  // WHERE n:Label1&!Label2 AND field = 1
  plan_with(AND(term(), EQ(IDENT("field"), LITERAL(1))));
  // WHERE NOT NOT (n:Label1&!Label2)
  plan_with(negation(negation(term())));
}

// An OR fold takes only disjuncts of plain labels. A whole term among them leaves the OR one generic filter, so
// no index scan or union of scans stands in for it.
TEST_F(TestPlanner, TermDisjunctIsNotFoldedIntoAGroup) {
  // MATCH (n) WHERE n:!Label1 OR n:Label2 RETURN n
  FakeDbAccessor dba;
  dba.SetIndexCount(dba.Label("Label1"), 1);
  dba.SetIndexCount(dba.Label("Label2"), 1);

  auto *where = OR(LabelsTest::Make(storage, IDENT("n"), LABEL_TERM_NOT(LABEL_TERM_LEAF("Label1"))),
                   LABELS_TEST(IDENT("n"), std::vector{storage.GetLabelIx("Label2")}));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(where), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(), symbol_table, ExpectScanAllAndNoIndex(), ExpectFilterCount(1), ExpectProduce());
}

TEST_F(TestPlanner, ORLabelExpressionUsingIndexCombination) {
  // Test MATCH (n:Label1|Label2) WHERE n.prop = 1 RETURN n
  FakeDbAccessor dba;
  auto label1_id = dba.Label("Label1");
  auto label2_id = dba.Label("Label2");
  auto property = PROPERTY_PAIR(dba, "prop");

  dba.SetIndexCount(label1_id, 1);
  dba.SetIndexCount(label2_id, 1);
  dba.SetIndexCount(label1_id, property.second, 1);

  auto lit_1 = LITERAL(1);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE_WITH_LABELS("n", {"Label1", "Label2"}))),
                                   WHERE(EQ(PROPERTY_LOOKUP(dba, "n", property.second), lit_1)),
                                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> right_subquery_part{new ExpectScanAllByLabel()};
  std::list<BaseOpChecker *> left_subquery_part{new ExpectScanAllByLabelProperties(
      label1_id, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(lit_1)})};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectUnion(left_subquery_part, right_subquery_part),
            ExpectDistinct(),
            ExpectFilter(),
            ExpectProduce());

  DeleteListContent(&left_subquery_part);
  DeleteListContent(&right_subquery_part);
}

TEST_F(TestPlanner, ORLabelExpressionUsingOnlyPropertyIndex) {
  // Test MATCH (n:Label1|Label2) WHERE n.prop = 1 RETURN n
  FakeDbAccessor dba;
  auto label1_id = dba.Label("Label1");
  auto label2_id = dba.Label("Label2");
  auto property = PROPERTY_PAIR(dba, "prop");

  dba.SetIndexCount(label1_id, 1);
  dba.SetIndexCount(label2_id, property.second, 1);
  dba.SetIndexCount(label1_id, property.second, 1);

  auto lit_1 = LITERAL(1);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE_WITH_LABELS("n", {"Label1", "Label2"}))),
                                   WHERE(EQ(PROPERTY_LOOKUP(dba, "n", property.second), lit_1)),
                                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> right_subquery_part{new ExpectScanAllByLabelProperties(
      label2_id, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(lit_1)})};
  std::list<BaseOpChecker *> left_subquery_part{new ExpectScanAllByLabelProperties(
      label1_id, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(lit_1)})};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectUnion(left_subquery_part, right_subquery_part),
            ExpectDistinct(),
            ExpectProduce());

  DeleteListContent(&left_subquery_part);
  DeleteListContent(&right_subquery_part);
}

TEST_F(TestPlanner, ORLabelGroupKeepsConjunctiveLabelPropertyIndex) {
  // Test MATCH (n:Label3) WHERE (n:Label1 OR n:Label2) AND n.prop = 1 RETURN n
  FakeDbAccessor dba;
  auto label1_id = dba.Label("Label1");
  auto label2_id = dba.Label("Label2");
  auto label3_id = dba.Label("Label3");
  auto property = PROPERTY_PAIR(dba, "prop");

  dba.SetIndexCount(label1_id, 1);
  dba.SetIndexCount(label2_id, 1);
  dba.SetIndexCount(label3_id, 100);
  // An index on one disjunct alone would drop Label2 rows; only the Label3 index may serve the seek, though the
  // Label1 index is smaller.
  dba.SetIndexCount(label1_id, property.second, 1);
  dba.SetIndexCount(label3_id, property.second, 2);

  auto lit_1 = LITERAL(1);
  auto *query = this->OrGroupBesideSeekQuery(dba, property.second, lit_1);
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByLabelProperties(
                label3_id, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(lit_1)}),
            ExpectFilter(),
            ExpectProduce());
}

TEST_F(TestPlanner, ORLabelGroupBesideAWriteKeepsTheLabelScan) {
  // Test MATCH (n:Label3) WHERE (n:Label1 OR n:Label2) AND n.prop = 1 SET n.prop = 2
  FakeDbAccessor dba;
  auto label1_id = dba.Label("Label1");
  auto label2_id = dba.Label("Label2");
  auto label3_id = dba.Label("Label3");
  auto property = PROPERTY_PAIR(dba, "prop");

  dba.SetIndexCount(label1_id, 1);
  dba.SetIndexCount(label2_id, 1);
  dba.SetIndexCount(label3_id, 100);
  dba.SetIndexCount(label3_id, property.second, 1);

  // A write can move a vertex in the property index while the seek is open; the label index does not move.
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label3"))),
                                   WHERE(this->OrGroupBesideSeek(dba, "n", property.second, LITERAL(1))),
                                   SET(PROPERTY_LOOKUP(dba, "n", property.second), LITERAL(2))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(
      planner.plan(), symbol_table, ExpectScanAllByLabel(), ExpectFilter(), ExpectSetProperty(), ExpectEmptyResult());
}

TEST_F(TestPlanner, ORLabelGroupOutsideSnapshotIsolationKeepsTheLabelScan) {
  // Test MATCH (n:Label3) WHERE (n:Label1 OR n:Label2) AND n.prop = 1 RETURN n, in a transaction that sees commits
  FakeDbAccessor dba;
  dba.SetSnapshotStable(false);
  auto label1_id = dba.Label("Label1");
  auto label2_id = dba.Label("Label2");
  auto label3_id = dba.Label("Label3");
  auto property = PROPERTY_PAIR(dba, "prop");

  dba.SetIndexCount(label1_id, 1);
  dba.SetIndexCount(label2_id, 1);
  dba.SetIndexCount(label3_id, 100);
  dba.SetIndexCount(label3_id, property.second, 1);

  auto *query = this->OrGroupBesideSeekQuery(dba, property.second, LITERAL(1));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(), symbol_table, ExpectScanAllByLabel(), ExpectFilter(), ExpectProduce());
}

// Red if the seek beside a disjunction is taken without costing the union.
TEST_F(TestPlanner, ORLabelGroupCheaperThanTheSeekTakesTheUnion) {
  FakeDbAccessor dba;
  auto label1_id = dba.Label("Label1");
  auto label2_id = dba.Label("Label2");
  auto label3_id = dba.Label("Label3");
  auto property = PROPERTY_PAIR(dba, "prop");
  // Label3 has no label index, so the scan without the seek is the union of label scans, 5 + 1 against 1000.
  dba.SetIndexCount(label3_id, property.second, 1000);
  dba.SetIndexCount(label1_id, 5);
  dba.SetIndexCount(label2_id, 1);

  auto *query = this->OrGroupBesideSeekQuery(dba, property.second, LITERAL(1));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> left{new ExpectScanAllByLabel(label1_id)};
  std::list<BaseOpChecker *> right{new ExpectScanAllByLabel(label2_id)};
  CheckPlan(planner.plan(), symbol_table, ExpectUnion(right, left), ExpectDistinct(), ExpectFilter(), ExpectProduce());
  DeleteListContent(&left);
  DeleteListContent(&right);
}

// The seek ties the label scan (1000) and beats the union of label scans (5000 + 100). Red if a tie drops a seek
// that narrows.
TEST_F(TestPlanner, ORLabelGroupDearerThanTheSeekKeepsTheSeek) {
  for (bool const label3_index : {true, false}) {
    SCOPED_TRACE(label3_index ? "with a Label3 label index" : "without a Label3 label index");
    FakeDbAccessor dba;
    auto label1_id = dba.Label("Label1");
    auto label2_id = dba.Label("Label2");
    auto label3_id = dba.Label("Label3");
    auto property = PROPERTY_PAIR(dba, "prop");
    if (label3_index) dba.SetIndexCount(label3_id, 1000);
    dba.SetIndexCount(label1_id, 5000);
    dba.SetIndexCount(label2_id, 100);
    dba.SetIndexCount(label3_id, property.second, 1000);

    auto lit_1 = LITERAL(1);
    auto *query = this->OrGroupBesideSeekQuery(dba, property.second, lit_1);
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

    CheckPlan(
        planner.plan(),
        symbol_table,
        ExpectScanAllByLabelProperties(
            label3_id, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(lit_1)}),
        ExpectFilter(),
        ExpectProduce());
  }
}

// An IN seek looks the index up once per list element, at about 12 scanned vertices each: 2 elements beat the
// 100-vertex label scan, 10 do not. Red if the seek ignores the list length.
TYPED_TEST(TestPlanner, ORLabelGroupBesideALongInListKeepsTheLabelScan) {
  for (int const length : {2, 10}) {
    SCOPED_TRACE(length);
    FakeDbAccessor dba;
    auto label3_id = dba.Label("Label3");
    auto property = PROPERTY_PAIR(dba, "prop");
    dba.SetIndexCount(dba.Label("Label1"), 50);
    dba.SetIndexCount(dba.Label("Label2"), 50);
    dba.SetIndexCount(label3_id, 100);
    dba.SetIndexCount(label3_id, property.second, 5);

    std::vector<memgraph::query::Expression *> elements;
    for (int i = 0; i < length; ++i) elements.push_back(LITERAL(i));
    auto *list = this->storage.template Create<memgraph::query::ListLiteral>(elements);
    auto *query = QUERY(
        SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label3"))),
                     WHERE(AND(this->OrLabelGroup("n"), IN_LIST(PROPERTY_LOOKUP(dba, "n", property.second), list))),
                     RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<TypeParam>(&dba, this->storage, symbol_table, query);

    if (length == 2) {
      CheckPlan(planner.plan(),
                symbol_table,
                ExpectUnwind(),
                ExpectScanAllByLabelProperties(label3_id,
                                               std::vector{ms::PropertyPath{property.second}},
                                               std::vector{ExpressionRange::In(IDENT("fake"), list)}),
                ExpectFilter(),
                ExpectProduce());
    } else {
      CheckPlan(planner.plan(), symbol_table, ExpectScanAllByLabel(), ExpectFilter(), ExpectProduce());
    }
  }
}

// Without a label index the seek competes with ScanAll over all 100 vertices. Red if the seek ignores the list
// length when no index scan is left.
TYPED_TEST(TestPlanner, ORLabelGroupWithoutALabelIndexCountsEveryVertex) {
  for (int const length : {2, 10}) {
    SCOPED_TRACE(length);
    FakeDbAccessor dba;
    dba.SetVerticesCount(100);
    auto label3_id = dba.Label("Label3");
    auto property = PROPERTY_PAIR(dba, "prop");
    dba.SetIndexCount(label3_id, property.second, 5);

    std::vector<memgraph::query::Expression *> elements;
    for (int i = 0; i < length; ++i) elements.push_back(LITERAL(i));
    auto *list = this->storage.template Create<memgraph::query::ListLiteral>(elements);
    auto *query = QUERY(
        SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label3"))),
                     WHERE(AND(this->OrLabelGroup("n"), IN_LIST(PROPERTY_LOOKUP(dba, "n", property.second), list))),
                     RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<TypeParam>(&dba, this->storage, symbol_table, query);

    if (length == 2) {
      CheckPlan(planner.plan(),
                symbol_table,
                ExpectUnwind(),
                ExpectScanAllByLabelProperties(label3_id,
                                               std::vector{ms::PropertyPath{property.second}},
                                               std::vector{ExpressionRange::In(IDENT("fake"), list)}),
                ExpectFilter(),
                ExpectProduce());
    } else {
      CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectProduce());
    }
  }
}

// A hint on an OR-group label outranks the cheaper seek; a hint on the seek's own index outranks the cheaper union.
// Red if hints are not ranked first.
TEST_F(TestPlanner, ORLabelGroupIndexHints) {
  for (auto const *hinted : {"Label1", "Label3"}) {
    SCOPED_TRACE(hinted);
    FakeDbAccessor dba;
    auto label1_id = dba.Label("Label1");
    auto label2_id = dba.Label("Label2");
    auto label3_id = dba.Label("Label3");
    auto property = PROPERTY_PAIR(dba, "prop");
    bool const hint_on_group = std::string_view{hinted} == "Label1";
    // Without a hint the cheaper side wins: the seek for the Label1 hint, the union for the Label3 hint.
    dba.SetIndexCount(label3_id, property.second, hint_on_group ? 1 : 1000);
    dba.SetIndexCount(label1_id, property.second, hint_on_group ? 100 : 5);
    dba.SetIndexCount(label2_id, hint_on_group ? 100 : 1);

    auto index_hint = memgraph::query::IndexHint{
        .index_type_ = memgraph::query::IndexHint::IndexType::LABEL_PROPERTIES,
        .label_ix_ = storage.GetLabelIx(hinted),
        .property_ixs_ = {memgraph::query::PropertyIxPath{storage.GetPropertyIx("prop")}}};
    auto lit_1 = LITERAL(1);
    auto *query = this->OrGroupBesideSeekQuery(dba, property.second, lit_1);
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query, {index_hint});

    if (hint_on_group) {
      std::list<BaseOpChecker *> left{new ExpectScanAllByLabelProperties(
          label1_id, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(lit_1)})};
      std::list<BaseOpChecker *> right{new ExpectScanAllByLabel(label2_id)};
      CheckPlan(
          planner.plan(), symbol_table, ExpectUnion(right, left), ExpectDistinct(), ExpectFilter(), ExpectProduce());
      DeleteListContent(&left);
      DeleteListContent(&right);
    } else {
      CheckPlan(
          planner.plan(),
          symbol_table,
          ExpectScanAllByLabelProperties(
              label3_id, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(lit_1)}),
          ExpectFilter(),
          ExpectProduce());
    }
  }
}

// Beside a label disjunction the AND-label scan competes with the seek: a smaller label, or a hinted one, wins.
// Red if the seek is compared with the union only, or if the label hint is not ranked.
TEST_F(TestPlanner, ORLabelGroupBesideACheaperOrHintedLabelScanTakesTheLabelScan) {
  for (bool const hint : {false, true}) {
    SCOPED_TRACE(hint ? "hinted Label3 label index" : "smaller Label4 label index");
    FakeDbAccessor dba;
    auto label1_id = dba.Label("Label1");
    auto label2_id = dba.Label("Label2");
    auto label3_id = dba.Label("Label3");
    auto label4_id = dba.Label("Label4");
    auto property = PROPERTY_PAIR(dba, "prop");
    dba.SetIndexCount(label1_id, 1);
    dba.SetIndexCount(label2_id, 1);
    dba.SetIndexCount(label3_id, 1000);
    dba.SetIndexCount(label3_id, property.second, hint ? 10 : 1000);
    if (!hint) dba.SetIndexCount(label4_id, 5);

    std::vector<memgraph::query::IndexHint> hints;
    if (hint) {
      hints.push_back(memgraph::query::IndexHint{.index_type_ = memgraph::query::IndexHint::IndexType::LABEL,
                                                 .label_ix_ = storage.GetLabelIx("Label3")});
    }
    // MATCH (n:Label3) WHERE (n:Label1 OR n:Label2) AND n:Label4 AND n.prop = 1 RETURN n
    auto node_identifier = IDENT("n");
    auto *query =
        QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label3"))),
                           WHERE(AND(AND(this->OrLabelGroup("n"),
                                         LABELS_TEST(node_identifier, std::vector{storage.GetLabelIx("Label4")})),
                                     EQ(PROPERTY_LOOKUP(dba, "n", property.second), LITERAL(1)))),
                           RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query, hints);

    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAllByLabel(hint ? label3_id : label4_id),
              ExpectFilter(),
              ExpectProduce());
  }
}

// The union is cheaper than the seek, but the scan built without the seek is the dearer Label3 label scan.
// Red if the seek must beat every alternative rather than the scan built without it.
TEST_F(TestPlanner, ORLabelGroupSeekCheaperThanTheLabelScanKeepsTheSeekBesideACheaperUnion) {
  FakeDbAccessor dba;
  auto label1_id = dba.Label("Label1");
  auto label2_id = dba.Label("Label2");
  auto label3_id = dba.Label("Label3");
  auto property = PROPERTY_PAIR(dba, "prop");
  dba.SetIndexCount(label3_id, 201020);
  dba.SetIndexCount(label3_id, property.second, 1020);
  dba.SetIndexCount(label1_id, 10);
  dba.SetIndexCount(label2_id, 10);

  auto lit_1 = LITERAL(1);
  auto *query = this->OrGroupBesideSeekQuery(dba, property.second, lit_1);
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByLabelProperties(
                label3_id, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(lit_1)}),
            ExpectFilter(),
            ExpectProduce());
}

// With no label index the scan without the seek reads every vertex, or the cheaper vertex-property scan.
// Red if a seek never beats a scan of every vertex, or always beats the vertex-property scan.
TYPED_TEST(TestPlanner, ORLabelGroupWithoutLabelIndexesSeeks) {
  for (bool const vertex_property : {false, true}) {
    SCOPED_TRACE(vertex_property ? "beside a cheaper vertex-property scan" : "beside a scan of every vertex");
    FakeDbAccessor dba;
    auto label3_id = dba.Label("Label3");
    auto property = PROPERTY_PAIR(dba, "prop");
    auto q = dba.Property("q");
    auto const q_pair = PROPERTY_PAIR(dba, "q");
    dba.SetIndexCount(label3_id, property.second, 1000);
    // ScanAll reads 2000 vertices; an equality on the global index is estimated at a quarter of it, 25.
    dba.SetVerticesCount(2000);
    if (vertex_property) dba.SetVertexPropertyIndexCount(q, 100);

    auto lit_1 = LITERAL(1);
    auto *filter = this->OrGroupBesideSeek(dba, "n", property.second, lit_1);
    auto *query =
        QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label3"))),
                           WHERE(vertex_property ? AND(filter, EQ(PROPERTY_LOOKUP(dba, "n", q), LITERAL(1))) : filter),
                           RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<TypeParam>(&dba, this->storage, symbol_table, query);

    if (vertex_property) {
      CheckPlan(
          planner.plan(), symbol_table, ExpectScanAllByVertexPropertyValue(q_pair), ExpectFilter(), ExpectProduce());
    } else {
      CheckPlan(
          planner.plan(),
          symbol_table,
          ExpectScanAllByLabelProperties(
              label3_id, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(lit_1)}),
          ExpectFilter(),
          ExpectProduce());
    }
  }
}

// Red if the vertex-property scan that replaces the label scan is not costed against the seek.
TEST_F(TestPlanner, ORLabelGroupCheaperVertexPropertyIndexBeatsConjunctiveSeek) {
  // Test MATCH (n:Label3) WHERE (n:Label1 OR n:Label2) AND n.prop = 1 AND n.q = 1 RETURN n
  FakeDbAccessor dba;
  auto label1_id = dba.Label("Label1");
  auto label2_id = dba.Label("Label2");
  auto label3_id = dba.Label("Label3");
  auto property = PROPERTY_PAIR(dba, "prop");
  auto q = dba.Property("q");
  auto const q_pair = PROPERTY_PAIR(dba, "q");

  dba.SetIndexCount(label1_id, 1000);
  dba.SetIndexCount(label2_id, 1000);
  dba.SetIndexCount(label3_id, 100);
  dba.SetIndexCount(label3_id, property.second, 100);
  // An equality on the global index is estimated at a quarter of it, below the Label3 label scan the seek ties.
  dba.SetVertexPropertyIndexCount(q, 100);

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label3"))),
                                   WHERE(AND(this->OrGroupBesideSeek(dba, "n", property.second, LITERAL(1)),
                                             EQ(PROPERTY_LOOKUP(dba, "n", q), LITERAL(1)))),
                                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(), symbol_table, ExpectScanAllByVertexPropertyValue(q_pair), ExpectFilter(), ExpectProduce());
}

// With both sides hinted the counts decide: the seek's real 1 against the union's 5 + 1.
// Red if the hinted seek's INT64_MAX vertex_count is compared instead of its real count.
TYPED_TEST(TestPlanner, ORLabelGroupBothHintedComparesTheSeekRealCount) {
  FakeDbAccessor dba;
  auto label1_id = dba.Label("Label1");
  auto label2_id = dba.Label("Label2");
  auto label3_id = dba.Label("Label3");
  auto property = PROPERTY_PAIR(dba, "prop");
  dba.SetIndexCount(label3_id, property.second, 1);
  dba.SetIndexCount(label1_id, 5);
  dba.SetIndexCount(label2_id, 1);

  // A label hint on Label1 keeps the union a scan of whole indexes, which the seek may replace.
  std::vector<memgraph::query::IndexHint> hints{
      memgraph::query::IndexHint{.index_type_ = memgraph::query::IndexHint::IndexType::LABEL,
                                 .label_ix_ = this->storage.GetLabelIx("Label1")},
      memgraph::query::IndexHint{
          .index_type_ = memgraph::query::IndexHint::IndexType::LABEL_PROPERTIES,
          .label_ix_ = this->storage.GetLabelIx("Label3"),
          .property_ixs_ = {memgraph::query::PropertyIxPath{this->storage.GetPropertyIx("prop")}}}};
  auto lit_1 = LITERAL(1);
  auto *query = this->OrGroupBesideSeekQuery(dba, property.second, lit_1);
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<TypeParam>(&dba, this->storage, symbol_table, query, hints);

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByLabelProperties(
                label3_id, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(lit_1)}),
            ExpectFilter(),
            ExpectProduce());
}

// IS NOT NULL reads the whole index: a tie with the label scan keeps the label scan, a smaller index seeks.
// Red if a tie seeks without narrowing the index, or if IS NOT NULL never seeks.
TYPED_TEST(TestPlanner, ORLabelGroupIsNotNullSeekMustBeSmallerThanTheLabelScan) {
  for (int64_t const seek_count : {1000, 900}) {
    SCOPED_TRACE(seek_count);
    FakeDbAccessor dba;
    auto label3_id = dba.Label("Label3");
    auto property = PROPERTY_PAIR(dba, "prop");
    dba.SetIndexCount(dba.Label("Label1"), 5000);
    dba.SetIndexCount(dba.Label("Label2"), 100);
    dba.SetIndexCount(label3_id, 1000);
    dba.SetIndexCount(label3_id, property.second, seek_count);

    auto *query = QUERY(
        SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label3"))),
                     WHERE(AND(this->OrLabelGroup("n"), NOT(IS_NULL(PROPERTY_LOOKUP(dba, "n", property.second))))),
                     RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<TypeParam>(&dba, this->storage, symbol_table, query);

    if (seek_count == 1000) {
      CheckPlan(planner.plan(), symbol_table, ExpectScanAllByLabel(label3_id), ExpectFilter(), ExpectProduce());
    } else {
      CheckPlan(
          planner.plan(),
          symbol_table,
          ExpectScanAllByLabelProperties(
              label3_id, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::IsNotNull()}),
          ExpectFilter(),
          ExpectProduce());
    }
  }
}

// An IN seek makes one index lookup per list element: a list whose lookups outweigh the Label3 scan (1000) takes
// the label scan, also when the index holds fewer entries. Red if the seek ignores the list's length.
TYPED_TEST(TestPlanner, ORLabelGroupLongInListTakesTheLabelScan) {
  for (int64_t const seek_count : {1000, 100}) {
    for (int64_t const length : {2, 200}) {
      SCOPED_TRACE("seek count " + std::to_string(seek_count) + ", list length " + std::to_string(length));
      FakeDbAccessor dba;
      auto label3_id = dba.Label("Label3");
      auto property = PROPERTY_PAIR(dba, "prop");
      dba.SetIndexCount(dba.Label("Label1"), 5000);
      dba.SetIndexCount(dba.Label("Label2"), 100);
      dba.SetIndexCount(label3_id, 1000);
      dba.SetIndexCount(label3_id, property.second, seek_count);

      std::vector<memgraph::query::Expression *> elements;
      for (int64_t i = 0; i < length; ++i) elements.push_back(LITERAL(i));
      auto *list = this->storage.template Create<memgraph::query::ListLiteral>(std::move(elements));
      auto *query = QUERY(
          SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label3"))),
                       WHERE(AND(this->OrLabelGroup("n"), IN_LIST(PROPERTY_LOOKUP(dba, "n", property.second), list))),
                       RETURN("n")));
      auto symbol_table = memgraph::query::MakeSymbolTable(query);
      auto planner = MakePlanner<TypeParam>(&dba, this->storage, symbol_table, query);

      bool const seeks = FindOpOfType<ScanAllByLabelProperties>(&planner.plan()) != nullptr;
      EXPECT_EQ(seeks, length == 2);
      EXPECT_EQ(FindOpOfType<ScanAllByLabel>(&planner.plan()) != nullptr, length != 2);
    }
  }
}

// Two IN lists on a composite index unwind into every combination: 20 x 20 lookups outweigh the Label3 scan (1000)
// though each list alone does not. Red if the lookups are counted per list rather than per combination.
TYPED_TEST(TestPlanner, ORLabelGroupInListsOnACompositeIndexCountEveryCombination) {
  FakeDbAccessor dba;
  auto label3_id = dba.Label("Label3");
  auto prop = dba.Property("prop");
  auto q = dba.Property("q");
  dba.SetIndexCount(dba.Label("Label1"), 5000);
  dba.SetIndexCount(dba.Label("Label2"), 100);
  dba.SetIndexCount(label3_id, 1000);
  std::vector<ms::PropertyPath> const composite{ms::PropertyPath{prop}, ms::PropertyPath{q}};
  dba.SetIndexCount(label3_id, composite, 1000);

  auto const make_list = [&] {
    std::vector<memgraph::query::Expression *> elements;
    for (int64_t i = 0; i < 20; ++i) elements.push_back(LITERAL(i));
    return this->storage.template Create<memgraph::query::ListLiteral>(std::move(elements));
  };
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label3"))),
                         WHERE(AND(AND(this->OrLabelGroup("n"), IN_LIST(PROPERTY_LOOKUP(dba, "n", prop), make_list())),
                                   IN_LIST(PROPERTY_LOOKUP(dba, "n", q), make_list()))),
                         RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<TypeParam>(&dba, this->storage, symbol_table, query);

  EXPECT_EQ(FindOpOfType<ScanAllByLabelProperties>(&planner.plan()), nullptr);
  EXPECT_NE(FindOpOfType<ScanAllByLabel>(&planner.plan()), nullptr);
}

// A union that seeks the same list per label is no full scan, so it stays; a list whose length is unknown at plan
// time (an unset parameter) keeps the seek. Red if the seek replaces the union, or loses to an unknown length.
TYPED_TEST(TestPlanner, ORLabelGroupInListTakesAUnionOfInSeeksAndKeepsTheSeekForAnUnknownLength) {
  for (bool const unknown_length : {false, true}) {
    SCOPED_TRACE(unknown_length ? "unknown length" : "union of IN seeks");
    FakeDbAccessor dba;
    auto label3_id = dba.Label("Label3");
    auto property = PROPERTY_PAIR(dba, "prop");
    if (unknown_length) {
      dba.SetIndexCount(dba.Label("Label1"), 5000);
      dba.SetIndexCount(dba.Label("Label2"), 100);
      dba.SetIndexCount(label3_id, 10);
    } else {
      // No Label3 label index: the scan the seek competes with is the union of Label1(prop) and Label2(prop).
      dba.SetIndexCount(dba.Label("Label1"), property.second, 600);
      dba.SetIndexCount(dba.Label("Label2"), property.second, 600);
    }
    dba.SetIndexCount(label3_id, property.second, 10);

    memgraph::query::Expression *list = PARAMETER_LOOKUP(0);
    if (!unknown_length) {
      std::vector<memgraph::query::Expression *> elements;
      for (int64_t i = 0; i < 200; ++i) elements.push_back(LITERAL(i));
      list = this->storage.template Create<memgraph::query::ListLiteral>(std::move(elements));
    }
    auto *query = QUERY(
        SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label3"))),
                     WHERE(AND(this->OrLabelGroup("n"), IN_LIST(PROPERTY_LOOKUP(dba, "n", property.second), list))),
                     RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<TypeParam>(&dba, this->storage, symbol_table, query);

    auto const *seek = FindOpOfType<ScanAllByLabelProperties>(&planner.plan());
    if (unknown_length) {
      ASSERT_NE(seek, nullptr);
      EXPECT_EQ(seek->label_, label3_id);
    } else {
      EXPECT_EQ(seek, nullptr);
      EXPECT_NE(FindOpOfType<Union>(&planner.plan()), nullptr);
    }
  }
}

// The seek replaces only a union of label scans: a union of property-index scans of q, by a list, a value or IS NOT
// NULL, takes its own plan whatever the seek's filter. Red if a property-index union is weighed by its counts.
TYPED_TEST(TestPlanner, ORLabelGroupSeekNeverReplacesAUnionOfPropertyIndexScans) {
  for (int const seek_kind : {0, 1, 2}) {
    for (int const member_kind : {0, 1, 2}) {
      SCOPED_TRACE("seek " + std::to_string(seek_kind) + ", member " + std::to_string(member_kind));
      FakeDbAccessor dba;
      auto label3_id = dba.Label("Label3");
      auto prop = dba.Property("prop");
      auto q = dba.Property("q");
      // No Label3 label index: the scan the seek competes with is the union of Label1(q) and Label2(q).
      dba.SetIndexCount(dba.Label("Label1"), q, 600);
      dba.SetIndexCount(dba.Label("Label2"), q, 600);
      dba.SetIndexCount(label3_id, prop, 10);

      auto const two = [&] { return LIST(LITERAL(0), LITERAL(1)); };
      auto *const seek_filter = [&]() -> memgraph::query::Expression * {
        auto *const lookup = PROPERTY_LOOKUP(dba, "n", prop);
        if (seek_kind == 0) return IN_LIST(lookup, two());
        if (seek_kind == 1) return EQ(lookup, LITERAL(1));
        return GREATER(lookup, LITERAL(0));
      }();
      auto *const member_filter = [&]() -> memgraph::query::Expression * {
        auto *const lookup = PROPERTY_LOOKUP(dba, "n", q);
        if (member_kind == 0) return IN_LIST(lookup, two());
        if (member_kind == 1) return EQ(lookup, LITERAL(1));
        return NOT(IS_NULL(lookup));
      }();
      auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label3"))),
                                       WHERE(AND(AND(this->OrLabelGroup("n"), seek_filter), member_filter)),
                                       RETURN("n")));
      auto symbol_table = memgraph::query::MakeSymbolTable(query);
      auto planner = MakePlanner<TypeParam>(&dba, this->storage, symbol_table, query);

      EXPECT_EQ(FindOpOfType<ScanAllByLabelProperties>(&planner.plan()), nullptr);
      EXPECT_NE(FindOpOfType<Union>(&planner.plan()), nullptr);
    }
  }
}

// A composite index counts every vertex holding any of its properties, so an IS NOT NULL member reads fewer entries
// than its count; and one narrowing member makes the union seek. Red if either union counts as whole indexes.
TYPED_TEST(TestPlanner, ORLabelGroupSeekNeverReplacesACompositeOrAMixedUnion) {
  for (int const kind : {0, 1, 2}) {
    SCOPED_TRACE(kind == 0 ? "composite, q IS NOT NULL" : kind == 1 ? "composite, q and r IS NOT NULL" : "mixed");
    FakeDbAccessor dba;
    auto label1_id = dba.Label("Label1");
    auto label2_id = dba.Label("Label2");
    auto label3_id = dba.Label("Label3");
    auto prop = dba.Property("prop");
    auto q = dba.Property("q");
    auto r = dba.Property("r");
    std::vector<ms::PropertyPath> const composite{ms::PropertyPath{q}, ms::PropertyPath{r}};
    if (kind == 2) {
      // Label1(q) seeks q = 1; Label2 has only a label index, which reads it whole.
      dba.SetIndexCount(label1_id, q, 600);
      dba.SetIndexCount(label2_id, 600);
    } else {
      dba.SetIndexCount(label1_id, composite, 600);
      dba.SetIndexCount(label2_id, composite, 600);
    }
    dba.SetIndexCount(label3_id, prop, 10);

    memgraph::query::Expression *q_filter = NOT(IS_NULL(PROPERTY_LOOKUP(dba, "n", q)));
    if (kind == 2) q_filter = EQ(PROPERTY_LOOKUP(dba, "n", q), LITERAL(1));
    auto *filter = AND(AND(this->OrLabelGroup("n"), EQ(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(1))), q_filter);
    if (kind == 1) filter = AND(filter, NOT(IS_NULL(PROPERTY_LOOKUP(dba, "n", r))));
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label3"))), WHERE(filter), RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<TypeParam>(&dba, this->storage, symbol_table, query);

    EXPECT_EQ(FindOpOfType<ScanAllByLabelProperties>(&planner.plan()), nullptr);
    EXPECT_NE(FindOpOfType<Union>(&planner.plan()), nullptr);
  }
}

// A dearer or equal IS NOT NULL vertex-property scan beside a label scan or a union keeps the seek, as the plan
// without it keeps the label scan on a tie. Red if any vertex-property scan refuses the seek, or a tie does.
TYPED_TEST(TestPlanner, ORLabelGroupDearerVertexPropertyScanKeepsTheSeek) {
  for (int const kind : {0, 1, 2}) {
    SCOPED_TRACE(kind == 0 ? "label scan" : kind == 1 ? "union of label scans" : "tie");
    FakeDbAccessor dba;
    auto label3_id = dba.Label("Label3");
    auto prop = dba.Property("prop");
    auto r = dba.Property("r");
    if (kind == 1) {
      dba.SetIndexCount(dba.Label("Label1"), 600);
      dba.SetIndexCount(dba.Label("Label2"), 600);
    } else {
      dba.SetIndexCount(label3_id, 1000);
    }
    dba.SetIndexCount(label3_id, prop, 10);
    dba.SetVertexPropertyIndexCount(r, kind == 2 ? 1000 : 5000);

    auto *filter = AND(this->OrGroupBesideSeek(dba, "n", prop, LITERAL(1)), NOT(IS_NULL(PROPERTY_LOOKUP(dba, "n", r))));
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label3"))), WHERE(filter), RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<TypeParam>(&dba, this->storage, symbol_table, query);

    EXPECT_NE(FindOpOfType<ScanAllByLabelProperties>(&planner.plan()), nullptr);
  }
}

// With no label index the plan takes any vertex-property scan, so the seek never replaces it: not when stale entries
// or every vertex make its estimate reach the vertex count, nor on an empty graph. Red if the seek counts it.
TYPED_TEST(TestPlanner, ORLabelGroupWithoutALabelIndexNeverReplacesAVertexPropertyScan) {
  for (int const kind : {0, 1, 2}) {
    SCOPED_TRACE(kind == 0 ? "stale" : kind == 1 ? "every vertex" : "empty graph");
    FakeDbAccessor dba;
    auto label3_id = dba.Label("Label3");
    auto prop = dba.Property("prop");
    auto q = dba.Property("q");
    // Estimates: a quarter of 1000 for q = 1, 100 for IS NOT NULL, 0 on an empty graph.
    dba.SetVerticesCount(kind == 2 ? 0 : 100);
    dba.SetIndexCount(label3_id, prop, kind == 2 ? 0 : 10);
    dba.SetVertexPropertyIndexCount(q, kind == 0 ? 1000 : kind == 1 ? 100 : 0);

    memgraph::query::Expression *q_filter = EQ(PROPERTY_LOOKUP(dba, "n", q), LITERAL(1));
    if (kind == 1) q_filter = NOT(IS_NULL(PROPERTY_LOOKUP(dba, "n", q)));
    auto *filter = AND(this->OrGroupBesideSeek(dba, "n", prop, LITERAL(1)), q_filter);
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label3"))), WHERE(filter), RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<TypeParam>(&dba, this->storage, symbol_table, query);

    EXPECT_EQ(FindOpOfType<ScanAllByLabelProperties>(&planner.plan()), nullptr);
    EXPECT_NE(FindOpOfType<ScanAllByVertexProperty>(&planner.plan()), nullptr);
  }
}

// A tie at 0 says nothing about the rows after a load: it keeps the Label4 scan, which the seek is not inside, and
// goes to the seek inside the Label3 scan or ScanAll. Red if the tie at 0 ignores where the seek reads.
TYPED_TEST(TestPlanner, ORLabelGroupTieAtZeroGoesOnlyToASeekInsideTheScan) {
  for (int const kind : {0, 1, 2}) {
    SCOPED_TRACE(kind == 0 ? "Label4 label scan" : kind == 1 ? "Label3 label scan" : "ScanAll");
    FakeDbAccessor dba;
    auto label3_id = dba.Label("Label3");
    auto label4_id = dba.Label("Label4");
    auto property = PROPERTY_PAIR(dba, "prop");
    dba.SetVerticesCount(0);
    if (kind == 0) dba.SetIndexCount(label4_id, 0);
    if (kind == 1) dba.SetIndexCount(label3_id, 0);
    dba.SetIndexCount(label3_id, property.second, 0);
    // MATCH (n:Label3) WHERE (n:Label1 OR n:Label2) AND n:Label4 AND n.prop = 1 RETURN n
    auto *query =
        QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label3"))),
                           WHERE(AND(AND(this->OrLabelGroup("n"),
                                         LABELS_TEST(IDENT("n"), std::vector{this->storage.GetLabelIx("Label4")})),
                                     EQ(PROPERTY_LOOKUP(dba, "n", property.second), LITERAL(1)))),
                           RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<TypeParam>(&dba, this->storage, symbol_table, query);

    EXPECT_EQ(FindOpOfType<ScanAllByLabelProperties>(&planner.plan()) != nullptr, kind != 0);
    if (kind == 0) EXPECT_NE(FindOpOfType<ScanAllByLabel>(&planner.plan()), nullptr);
  }
}

// A hinted seek outranks a cheaper vertex-property scan, as it outranks a label scan, with and without a Label3
// label index. Red if the vertex-property refusal comes before the hint compare.
TYPED_TEST(TestPlanner, ORLabelGroupHintedSeekBeatsACheaperVertexPropertyScan) {
  for (bool const label_index : {true, false}) {
    SCOPED_TRACE(label_index ? "beside a label scan" : "without a label index");
    FakeDbAccessor dba;
    auto label3_id = dba.Label("Label3");
    auto prop = dba.Property("prop");
    auto q = dba.Property("q");
    dba.SetVerticesCount(1000);
    if (label_index) dba.SetIndexCount(label3_id, 1000);
    dba.SetIndexCount(label3_id, prop, 500);
    // q = 1 is estimated at a quarter of 400, below the label scan and the vertex count.
    dba.SetVertexPropertyIndexCount(q, 400);
    auto index_hint = memgraph::query::IndexHint{
        .index_type_ = memgraph::query::IndexHint::IndexType::LABEL_PROPERTIES,
        .label_ix_ = this->storage.GetLabelIx("Label3"),
        .property_ixs_ = {memgraph::query::PropertyIxPath{this->storage.GetPropertyIx("prop")}}};
    auto *filter =
        AND(this->OrGroupBesideSeek(dba, "n", prop, LITERAL(1)), EQ(PROPERTY_LOOKUP(dba, "n", q), LITERAL(1)));
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label3"))), WHERE(filter), RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<TypeParam>(&dba, this->storage, symbol_table, query, {index_hint});

    EXPECT_NE(FindOpOfType<ScanAllByLabelProperties>(&planner.plan()), nullptr);
  }
}

// A vertex-property scan cheaper than the label scan takes its own plan, by a value, a range, a list or IS NOT NULL.
// Red if a cheaper vertex-property scan is weighed by its estimate (FB1c).
TYPED_TEST(TestPlanner, ORLabelGroupSeekNeverReplacesACheaperVertexPropertyScan) {
  for (int const kind : {0, 1, 2, 3}) {
    SCOPED_TRACE(kind);
    FakeDbAccessor dba;
    auto label3_id = dba.Label("Label3");
    auto prop = dba.Property("prop");
    auto q = dba.Property("q");
    dba.SetIndexCount(dba.Label("Label1"), 5000);
    dba.SetIndexCount(dba.Label("Label2"), 100);
    dba.SetIndexCount(label3_id, 1000);
    dba.SetIndexCount(label3_id, prop, 10);
    // Below the Label3 scan (1000): 400 for IS NOT NULL, a quarter of it for every other filter.
    dba.SetVertexPropertyIndexCount(q, 400);

    auto *const q_filter = [&]() -> memgraph::query::Expression * {
      auto *const lookup = PROPERTY_LOOKUP(dba, "n", q);
      if (kind == 0) return EQ(lookup, LITERAL(1));
      if (kind == 1) return GREATER(lookup, LITERAL(0));
      if (kind == 2) return IN_LIST(lookup, LIST(LITERAL(0), LITERAL(1)));
      return NOT(IS_NULL(lookup));
    }();
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(PATTERN(NODE("n", "Label3"))),
        WHERE(AND(AND(this->OrLabelGroup("n"), IN_LIST(PROPERTY_LOOKUP(dba, "n", prop), LIST(LITERAL(0), LITERAL(1)))),
                  q_filter)),
        RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<TypeParam>(&dba, this->storage, symbol_table, query);

    EXPECT_EQ(FindOpOfType<ScanAllByLabelProperties>(&planner.plan()), nullptr);
    EXPECT_NE(FindOpOfType<ScanAllByVertexProperty>(&planner.plan()), nullptr);
  }
}

// A composite seek's Unwinds run in index order and stop at an empty list: 200 x [] unwinds 200 rows against the
// Label3 scan (1000), [] x 200 none. Red if an empty list makes every order free, or every order dear (FB2).
TYPED_TEST(TestPlanner, ORLabelGroupEmptyInListOnACompositeIndexCountsTheListsBeforeIt) {
  for (bool const empty_first : {false, true}) {
    SCOPED_TRACE(empty_first ? "empty first" : "empty second");
    FakeDbAccessor dba;
    auto label3_id = dba.Label("Label3");
    auto prop = dba.Property("prop");
    auto q = dba.Property("q");
    dba.SetIndexCount(dba.Label("Label1"), 5000);
    dba.SetIndexCount(dba.Label("Label2"), 100);
    dba.SetIndexCount(label3_id, 1000);
    std::vector<ms::PropertyPath> const composite{ms::PropertyPath{prop}, ms::PropertyPath{q}};
    dba.SetIndexCount(label3_id, composite, 1000);

    auto const make_list = [&](int64_t size) {
      std::vector<memgraph::query::Expression *> elements;
      for (int64_t i = 0; i < size; ++i) elements.push_back(LITERAL(i));
      return this->storage.template Create<memgraph::query::ListLiteral>(std::move(elements));
    };
    auto *query =
        QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label3"))),
                           WHERE(AND(AND(this->OrLabelGroup("n"),
                                         IN_LIST(PROPERTY_LOOKUP(dba, "n", prop), make_list(empty_first ? 0 : 200))),
                                     IN_LIST(PROPERTY_LOOKUP(dba, "n", q), make_list(empty_first ? 200 : 0)))),
                           RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<TypeParam>(&dba, this->storage, symbol_table, query);

    EXPECT_EQ(FindOpOfType<ScanAllByLabelProperties>(&planner.plan()) != nullptr, empty_first);
    EXPECT_EQ(FindOpOfType<ScanAllByLabel>(&planner.plan()) != nullptr, !empty_first);
  }
}

// MATCH (m:Label3)<-[r]-(x) or <-[r*]-(x): a start the cost planner may have picked for the seek's low count.
// Red if `ExpansionMeetsNode` misses the Expand or the ExpandVariable branch, or is not called.
TYPED_TEST(TestPlanner, ORLabelSeekAtAnExpansionStartTakesTheLabelScan) {
  for (bool const variable : {false, true}) {
    SCOPED_TRACE(variable ? "variable length" : "fixed length");
    FakeDbAccessor dba;
    auto label3_id = dba.Label("Label3");
    auto property = PROPERTY_PAIR(dba, "prop");
    SetOrGroupExpansionCounts(dba, property.second);
    auto *edge = variable ? EDGE_VARIABLE("r", Type::DEPTH_FIRST, Direction::IN) : EDGE("r", Direction::IN);
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m", "Label3"), edge, NODE("x"))),
                                     WHERE(this->OrGroupBesideSeek(dba, "m", property.second, LITERAL(1))),
                                     RETURN("m")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<TypeParam>(&dba, this->storage, symbol_table, query);

    if (variable) {
      CheckPlan(planner.plan(),
                symbol_table,
                ExpectScanAllByLabel(label3_id),
                ExpectFilter(),
                ExpectExpandVariable(),
                ExpectProduce());
    } else {
      CheckPlan(planner.plan(),
                symbol_table,
                ExpectScanAllByLabel(label3_id),
                ExpectFilter(),
                ExpectExpand(),
                ExpectProduce());
    }
  }
}

// MATCH (s)-[*]->(m:Label3): a destination seek turns the expansion into one expansion per seek row.
// Red if the ExpandVariable destination rewrite does not count as an expansion end.
TYPED_TEST(TestPlanner, ORLabelSeekNeverRewritesAnExpandToExistingDestination) {
  FakeDbAccessor dba;
  auto property = PROPERTY_PAIR(dba, "prop");
  SetOrGroupExpansionCounts(dba, property.second);
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("s"), EDGE_VARIABLE("r", Type::DEPTH_FIRST, Direction::OUT), NODE("m", "Label3"))),
      WHERE(this->OrGroupBesideSeek(dba, "m", property.second, LITERAL(1))),
      RETURN("m")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<TypeParam>(&dba, this->storage, symbol_table, query);

  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectExpandVariable(), ExpectFilter(), ExpectProduce());
}

// MATCH (m:Label3) ... WITH m MATCH (m)<-[]-(x:Label4): a later query part cannot move this part's start.
// Red if the ancestor walk does not stop at the WITH's Produce.
TYPED_TEST(TestPlanner, ORLabelSeekIgnoresExpansionsOfALaterQueryPart) {
  FakeDbAccessor dba;
  auto label3_id = dba.Label("Label3");
  auto property = PROPERTY_PAIR(dba, "prop");
  SetOrGroupExpansionCounts(dba, property.second);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m", "Label3"))),
                                   WHERE(this->OrGroupBesideSeek(dba, "m", property.second, LITERAL(1))),
                                   WITH("m"),
                                   MATCH(PATTERN(NODE("m"), EDGE("r", Direction::IN), NODE("x", "Label4"))),
                                   RETURN("x")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<TypeParam>(&dba, this->storage, symbol_table, query);

  CheckPlan(
      planner.plan(),
      symbol_table,
      ExpectScanAllByLabelProperties(
          label3_id, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(LITERAL(1))}),
      ExpectFilter(),
      ExpectProduce(),
      ExpectExpand(),
      ExpectFilter(),
      ExpectProduce());
}

// MATCH (m:Label3) ... WITH * MATCH (m)<-[]-(x:Label4): `WITH *` carries m's symbol over, so the later part's
// Expand starts at the scanned symbol. Red if the ancestor walk does not stop at the WITH's Produce.
TEST_F(TestPlanner, ORLabelSeekIgnoresAnExpansionAfterWithStar) {
  FakeDbAccessor dba;
  auto label3_id = dba.Label("Label3");
  auto property = PROPERTY_PAIR(dba, "prop");
  SetOrGroupExpansionCounts(dba, property.second);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m", "Label3"))),
                                   WHERE(this->OrGroupBesideSeek(dba, "m", property.second, LITERAL(1))),
                                   WITH("*"),
                                   MATCH(PATTERN(NODE("m"), EDGE("r", Direction::IN), NODE("x", "Label4"))),
                                   RETURN("x")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(
      planner.plan(),
      symbol_table,
      ExpectScanAllByLabelProperties(
          label3_id, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(LITERAL(1))}),
      ExpectFilter(),
      ExpectProduce(),
      ExpectExpand(),
      ExpectFilter(),
      ExpectProduce());
}

// MATCH (m:Label3), (x)-[r]->(m): the planner scans m, then x, and expands from x to the bound m.
// Red if `ExpansionMeetsNode` ignores a fixed Expand that ends at the node.
TEST_F(TestPlanner, ORLabelSeekAtAnExpansionEndTakesTheLabelScan) {
  FakeDbAccessor dba;
  auto label3_id = dba.Label("Label3");
  auto property = PROPERTY_PAIR(dba, "prop");
  SetOrGroupExpansionCounts(dba, property.second);
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m", "Label3")), PATTERN(NODE("x"), EDGE("r", Direction::OUT), NODE("m"))),
                         WHERE(this->OrGroupBesideSeek(dba, "m", property.second, LITERAL(1))),
                         RETURN("m")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByLabel(label3_id),
            ExpectFilter(),
            ExpectScanAll(),
            ExpectExpand(),
            ExpectProduce());
}

TEST_F(TestPlanner, ORLabelExpressionUsingPropertyIndexNoLabelIndex) {
  // Test MATCH (n:Label1|Label2) RETURN n
  FakeDbAccessor dba;
  auto label1_id = dba.Label("Label1");
  auto label2_id = dba.Label("Label2");
  auto property = PROPERTY_PAIR(dba, "prop");

  // Here no label index is present (but label property index is) hence we should fallback to scan all and filtering
  dba.SetIndexCount(label1_id, property.second, 1);
  dba.SetIndexCount(label2_id, property.second, 1);

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE_WITH_LABELS("n", {"Label1", "Label2"}))), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, ORLabelExpressionMultipleMatchStatementsPropertyIndex) {
  // Test MATCH (n:Label1|Label2) MATCH (n:Label3|Label4) WHERE n.prop = 1 RETURN n
  FakeDbAccessor dba;
  auto label1_id = dba.Label("Label1");
  auto label2_id = dba.Label("Label2");
  auto label3_id = dba.Label("Label3");
  auto label4_id = dba.Label("Label4");
  auto property = PROPERTY_PAIR(dba, "prop");

  dba.SetIndexCount(label1_id, 2);
  dba.SetIndexCount(label2_id, 2);
  dba.SetIndexCount(label3_id, property.second, 1);
  dba.SetIndexCount(label4_id, property.second, 1);
  // Plan should use label property index on Label3 and Label4 because of smaller count

  auto lit_1 = LITERAL(1);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE_WITH_LABELS("n", {"Label1", "Label2"}))),
                                   MATCH(PATTERN(NODE_WITH_LABELS("n", {"Label3", "Label4"}))),
                                   WHERE(EQ(PROPERTY_LOOKUP(dba, "n", property.second), lit_1)),
                                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> left_subquery_part{new ExpectScanAllByLabelProperties(
      label3_id, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(lit_1)})};
  std::list<BaseOpChecker *> right_subquery_part{new ExpectScanAllByLabelProperties(
      label4_id, std::vector{ms::PropertyPath{property.second}}, std::vector{ExpressionRange::Equal(lit_1)})};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectUnion(left_subquery_part, right_subquery_part),
            ExpectDistinct(),
            ExpectFilter(),
            ExpectProduce());

  DeleteListContent(&left_subquery_part);
  DeleteListContent(&right_subquery_part);
}

TEST_F(TestPlanner, ORLabelsExpressionIndexHints) {
  // Test MATCH (n:Label1|Label2) MATCH (n:Label3|Label4) WHERE n.prop < 2 RETURN n
  FakeDbAccessor dba;
  auto label1_id = dba.Label("Label1");
  auto label2_id = dba.Label("Label2");
  auto label3_id = dba.Label("Label3");
  auto label4_id = dba.Label("Label4");
  auto property = PROPERTY_PAIR(dba, "prop");

  dba.SetIndexCount(label1_id, 5);
  dba.SetIndexCount(label2_id, property.second, 1);
  dba.SetIndexCount(label3_id, property.second, 1);
  dba.SetIndexCount(label4_id, property.second, 1);
  // Plan should use label index on Label1 and do a union with the Label2 property index because of the index hint

  auto index_hint = memgraph::query::IndexHint{.index_type_ = memgraph::query::IndexHint::IndexType::LABEL,
                                               .label_ix_ = storage.GetLabelIx("Label1")};
  auto lit_2 = LITERAL(2);
  Bound upper_bound(lit_2, Bound::Type::EXCLUSIVE);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE_WITH_LABELS("n", {"Label1", "Label2"}))),
                                   MATCH(PATTERN(NODE_WITH_LABELS("n", {"Label3", "Label4"}))),
                                   WHERE(LESS(PROPERTY_LOOKUP(dba, "n", property.second), lit_2)),
                                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query, {index_hint});

  std::list<BaseOpChecker *> left_subquery_part{new ExpectScanAllByLabel(label1_id)};
  std::list<BaseOpChecker *> right_subquery_part{new ExpectScanAllByLabelProperties(
      label2_id,
      std::vector{ms::PropertyPath{property.second}},
      std::vector{ExpressionRange::Range(std::nullopt, Bound{lit_2, memgraph::utils::BoundType::EXCLUSIVE})})};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectUnion(left_subquery_part, right_subquery_part),
            ExpectDistinct(),
            ExpectFilter(),
            ExpectProduce());

  DeleteListContent(&left_subquery_part);
  DeleteListContent(&right_subquery_part);
}

// Each label disjunction over one node is a conjunct of its own, so a group is kept whole: a label two groups
// share is tested by both. A group implied by an AND label or by a group it contains adds nothing and is dropped.
TEST_F(TestPlanner, LabelDisjunctionGroupsOverOneNode) {
  FakeDbAccessor dba;
  auto node_identifier = IDENT("n");
  auto match = [&](std::vector<std::string> labels) { return MATCH(PATTERN(NODE_WITH_LABELS("n", labels))); };
  auto where = [&](const char *lhs, const char *rhs) {
    return WHERE(OR(LABELS_TEST(node_identifier, std::vector{storage.GetLabelIx(lhs)}),
                    LABELS_TEST(node_identifier, std::vector{storage.GetLabelIx(rhs)})));
  };

  using Groups = std::vector<std::set<std::string>>;
  std::vector<std::pair<memgraph::query::CypherQuery *, Groups>> cases{
      // MATCH (n:Label1|Label2) MATCH (n:Label2|Label3)
      {QUERY(SINGLE_QUERY(match({"Label1", "Label2"}), match({"Label2", "Label3"}), RETURN("n"))),
       Groups{{"Label1", "Label2"}, {"Label2", "Label3"}}},
      // MATCH (n:(Label1|Label2)&(Label2|Label3))
      {QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE_WITH_TERM(
                              "n",
                              LABEL_TERM_AND(LABEL_TERM_OR(LABEL_TERM_LEAF("Label1"), LABEL_TERM_LEAF("Label2")),
                                             LABEL_TERM_OR(LABEL_TERM_LEAF("Label2"), LABEL_TERM_LEAF("Label3")))))),
                          RETURN("n"))),
       Groups{{"Label1", "Label2"}, {"Label2", "Label3"}}},
      // MATCH (n:Label1|Label2|Label3) MATCH (n:Label1|Label2)
      {QUERY(SINGLE_QUERY(match({"Label1", "Label2", "Label3"}), match({"Label1", "Label2"}), RETURN("n"))),
       Groups{{"Label1", "Label2"}}},
      // MATCH (n:Label1|Label2) MATCH (n:Label1|Label2|Label3)
      {QUERY(SINGLE_QUERY(match({"Label1", "Label2"}), match({"Label1", "Label2", "Label3"}), RETURN("n"))),
       Groups{{"Label1", "Label2"}}},
      // A group is implied by one group it contains, not by the union of several.
      // MATCH (n:Label1|Label2) MATCH (n:Label3|Label4) MATCH (n:Label1|Label2|Label3)
      {QUERY(SINGLE_QUERY(match({"Label1", "Label2"}),
                          match({"Label3", "Label4"}),
                          match({"Label1", "Label2", "Label3"}),
                          RETURN("n"))),
       Groups{{"Label1", "Label2"}, {"Label3", "Label4"}}},
      // MATCH (n:Label1) MATCH (n:Label1|Label2)
      {QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label1"))), match({"Label1", "Label2"}), RETURN("n"))), Groups{}},
      // MATCH (n:Label1) WHERE n:Label1 OR n:Label2
      {QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label1"))), where("Label1", "Label2"), RETURN("n"))), Groups{}},
      // MATCH (n:Label1|Label2|Label3) WHERE n:Label1 OR n:Label2
      {QUERY(SINGLE_QUERY(match({"Label1", "Label2", "Label3"}), where("Label1", "Label2"), RETURN("n"))),
       Groups{{"Label1", "Label2"}}},
      // MATCH (n:Label1|Label2) WHERE n:Label2 OR n:Label3
      {QUERY(SINGLE_QUERY(match({"Label1", "Label2"}), where("Label2", "Label3"), RETURN("n"))),
       Groups{{"Label1", "Label2"}, {"Label2", "Label3"}}},
      // A repeat of the first or of the last of two groups is dropped, so every earlier group is compared.
      // MATCH (n:Label1|Label2) MATCH (n:Label2|Label3) MATCH (n:Label2|Label1)
      {QUERY(SINGLE_QUERY(
           match({"Label1", "Label2"}), match({"Label2", "Label3"}), match({"Label2", "Label1"}), RETURN("n"))),
       Groups{{"Label1", "Label2"}, {"Label2", "Label3"}}},
      // MATCH (n:Label1|Label2) MATCH (n:Label2|Label3) MATCH (n:Label3|Label2)
      {QUERY(SINGLE_QUERY(
           match({"Label1", "Label2"}), match({"Label2", "Label3"}), match({"Label3", "Label2"}), RETURN("n"))),
       Groups{{"Label1", "Label2"}, {"Label2", "Label3"}}},
      // MATCH (n:Label1|Label2) MATCH (n:Label2|Label3) WHERE n:Label2 OR n:Label1
      {QUERY(SINGLE_QUERY(
           match({"Label1", "Label2"}), match({"Label2", "Label3"}), where("Label2", "Label1"), RETURN("n"))),
       Groups{{"Label1", "Label2"}, {"Label2", "Label3"}}},
  };

  for (auto &[query, groups] : cases) {
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    // With no index there is nothing to scan by, so all groups land in one Filter as separate conjuncts.
    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilterOrLabels(groups), ExpectProduce());
  }
}

// An AND label implies every group that names it, in whichever order the two reach the node's filter. A group
// that arrives first is removed when the label arrives, so no residual filter tests it per row.
TEST_F(TestPlanner, AndLabelRemovesTheGroupsItImplies) {
  FakeDbAccessor dba;
  auto match = [&](std::vector<std::string> labels) { return MATCH(PATTERN(NODE_WITH_LABELS("n", labels))); };
  using Groups = std::vector<std::set<std::string>>;
  std::vector<std::pair<memgraph::query::CypherQuery *, Groups>> cases{
      // MATCH (n:Label1|Label2) MATCH (n:Label1)
      {QUERY(SINGLE_QUERY(match({"Label1", "Label2"}), MATCH(PATTERN(NODE("n", "Label1"))), RETURN("n"))), Groups{}},
      // MATCH (n:Label1|Label2) WHERE n:Label1
      {QUERY(SINGLE_QUERY(match({"Label1", "Label2"}),
                          WHERE(LABELS_TEST(IDENT("n"), std::vector{storage.GetLabelIx("Label1")})),
                          RETURN("n"))),
       Groups{}},
      // MATCH (n:Label1&(Label1|Label2))
      {QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE_WITH_TERM(
                              "n",
                              LABEL_TERM_AND(LABEL_TERM_LEAF("Label1"),
                                             LABEL_TERM_OR(LABEL_TERM_LEAF("Label1"), LABEL_TERM_LEAF("Label2")))))),
                          RETURN("n"))),
       Groups{}},
      // MATCH (n:Label1|Label2) MATCH (n:Label3): a label the group does not name leaves it.
      {QUERY(SINGLE_QUERY(match({"Label1", "Label2"}), MATCH(PATTERN(NODE("n", "Label3"))), RETURN("n"))),
       Groups{{"Label1", "Label2"}}},
  };
  for (auto &[query, groups] : cases) {
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilterOrLabels(groups), ExpectProduce());
  }
}

// A disjunction stated twice is one conjunct, so an index scan over its labels leaves no filter behind.
TEST_F(TestPlanner, RepeatedDisjunctionIsTestedOnce) {
  FakeDbAccessor dba;
  dba.SetIndexCount(dba.Label("Label1"), 1);
  dba.SetIndexCount(dba.Label("Label2"), 1);
  auto node_identifier = IDENT("n");
  auto match = [&](std::vector<std::string> labels) { return MATCH(PATTERN(NODE_WITH_LABELS("n", labels))); };
  auto disjunction = [&] {
    return OR(LABELS_TEST(node_identifier, std::vector{storage.GetLabelIx("Label1")}),
              LABELS_TEST(node_identifier, std::vector{storage.GetLabelIx("Label2")}));
  };

  std::vector<memgraph::query::CypherQuery *> cases{
      // MATCH (n:Label2|Label1) WHERE n:Label1 OR n:Label2
      QUERY(SINGLE_QUERY(match({"Label2", "Label1"}), WHERE(disjunction()), RETURN("n"))),
      // MATCH (n) WHERE (n:Label1 OR n:Label2) AND (n:Label1 OR n:Label2)
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(AND(disjunction(), disjunction())), RETURN("n"))),
      // MATCH (n:Label2|Label1) WHERE n:Label1 OR n:Label2 OR n:Label1: a label stated twice is named once.
      QUERY(SINGLE_QUERY(
          match({"Label2", "Label1"}),
          WHERE(OR(disjunction(), LABELS_TEST(node_identifier, std::vector{storage.GetLabelIx("Label1")}))),
          RETURN("n"))),
  };

  for (auto *query : cases) {
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

    std::list<BaseOpChecker *> left_subquery_part{new ExpectScanAllByLabel()};
    std::list<BaseOpChecker *> right_subquery_part{new ExpectScanAllByLabel()};
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectUnion(left_subquery_part, right_subquery_part),
              ExpectDistinct(),
              ExpectProduce());

    DeleteListContent(&left_subquery_part);
    DeleteListContent(&right_subquery_part);
  }
}

// Only an OR of label tests on one variable is an OR group of that variable. `n:Label1 OR m:Label2` holds when
// either test holds, and `head([n])` is not a variable, so each OR stays one generic filter over the whole OR.
TEST_F(TestPlanner, LabelDisjunctionNotOnOneVariableStaysGeneric) {
  FakeDbAccessor dba;
  auto label1 = storage.GetLabelIx("Label1");
  auto label2 = storage.GetLabelIx("Label2");
  using NoGroups = std::vector<std::set<std::string>>;
  {
    // MATCH (n)-[r]->(m) WHERE n:Label1 OR m:Label2 RETURN n
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"))),
        WHERE(OR(LABELS_TEST(IDENT("n"), std::vector{label1}), LABELS_TEST(IDENT("m"), std::vector{label2}))),
        RETURN("n")));
    CheckPlan<Planner>(
        query, storage, ExpectScanAll(), ExpectExpand(), ExpectFilterOrLabels(NoGroups{}), ExpectProduce());
  }
  {
    // MATCH (n) WHERE head([n]):Label1 OR head([n]):Label2 RETURN n
    auto head = [&] { return FN("head", LIST(IDENT("n"))); };
    auto *query = QUERY(
        SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                     WHERE(OR(LABELS_TEST(head(), std::vector{label1}), LABELS_TEST(head(), std::vector{label2}))),
                     RETURN("n")));
    CheckPlan<Planner>(query, storage, ExpectScanAll(), ExpectFilterOrLabels(NoGroups{}), ExpectProduce());
  }
}

// Whether two label tests are of one variable is decided by comparing the positions of the symbols their
// identifiers were resolved to, and an unresolved identifier has no position. Such an identifier cannot reach
// collection: every path asks the symbol table for its symbol first, and the table has no entry to return. Were
// one to get through, two unresolved identifiers would compare equal and one variable's labels would be demanded
// of another's.
TEST_F(TestPlanner, AnUnresolvedIdentifierCannotReachFilterCollection) {
  auto *unresolved = IDENT("n");
  auto *labels_test = LABELS_TEST(unresolved, std::vector{storage.GetLabelIx("Label1")});
  ASSERT_EQ(unresolved->symbol_pos_, -1) << "an identifier not mapped to a symbol";
  memgraph::query::SymbolTable empty_symbol_table;

  EXPECT_THROW(memgraph::query::plan::Filters::FromExpression(labels_test, empty_symbol_table, storage),
               std::out_of_range);
  memgraph::query::plan::Filters filters;
  EXPECT_THROW(filters.AddOperatorFilters(labels_test, empty_symbol_table, storage), std::out_of_range);

  // The disjunction the comparison is for: two unresolved identifiers of different variables.
  auto *over_two_variables = OR(LABELS_TEST(IDENT("n"), std::vector{storage.GetLabelIx("Label1")}),
                                LABELS_TEST(IDENT("m"), std::vector{storage.GetLabelIx("Label2")}));
  EXPECT_THROW(memgraph::query::plan::Filters::FromExpression(over_two_variables, empty_symbol_table, storage),
               std::out_of_range);
}

// A query's AST outlives the plan made from it, so planning it again must give the same plan. A label
// disjunction is the case that tells: it is the only filter whose collection rewrote the tests the parser built.
TEST_F(TestPlanner, PlanningOneAstTwiceGivesTheSamePlan) {
  FakeDbAccessor dba;
  dba.SetIndexCount(dba.Label("Label1"), 1);
  dba.SetIndexCount(dba.Label("Label2"), 1);
  auto *node_identifier = IDENT("n");
  // MATCH (n) WHERE n:Label1 OR n:Label2 RETURN n
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WHERE(OR(LABELS_TEST(node_identifier, std::vector{storage.GetLabelIx("Label1")}),
                                            LABELS_TEST(node_identifier, std::vector{storage.GetLabelIx("Label2")}))),
                                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);

  for (int planning = 1; planning <= 2; ++planning) {
    SCOPED_TRACE("planning number " + std::to_string(planning));
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    std::list<BaseOpChecker *> left{new ExpectScanAllByLabel()};
    std::list<BaseOpChecker *> right{new ExpectScanAllByLabel()};
    CheckPlan(planner.plan(), symbol_table, ExpectUnion(left, right), ExpectDistinct(), ExpectProduce());
    DeleteListContent(&left);
    DeleteListContent(&right);
  }

  // The same two conjuncts the other way round in the query. Which of them the collection reaches first decides
  // which test it writes into, so both orders have to give the same plan twice over.
  auto *reversed_identifier = IDENT("n");
  // MATCH (n) WHERE n:Label3 AND (n:Label1 OR n:Label2) RETURN n
  auto *reversed =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                         WHERE(AND(LABELS_TEST(reversed_identifier, std::vector{storage.GetLabelIx("Label3")}),
                                   OR(LABELS_TEST(reversed_identifier, std::vector{storage.GetLabelIx("Label1")}),
                                      LABELS_TEST(reversed_identifier, std::vector{storage.GetLabelIx("Label2")})))),
                         RETURN("n")));
  auto reversed_symbol_table = memgraph::query::MakeSymbolTable(reversed);
  for (int planning = 1; planning <= 2; ++planning) {
    SCOPED_TRACE("reversed-conjunct planning number " + std::to_string(planning));
    auto planner = MakePlanner<Planner>(&dba, storage, reversed_symbol_table, reversed);
    std::list<BaseOpChecker *> left{new ExpectScanAllByLabel()};
    std::list<BaseOpChecker *> right{new ExpectScanAllByLabel()};
    CheckPlan(planner.plan(),
              reversed_symbol_table,
              ExpectUnion(left, right),
              ExpectDistinct(),
              ExpectFilter(),
              ExpectProduce());
    DeleteListContent(&left);
    DeleteListContent(&right);
  }

  // A disjunction beside another conjunct over the same variable. Both reach the same filter, so a collection
  // that wrote its findings into the query's own tests would leave the second collection reading neither.
  auto *conjunct_identifier = IDENT("n");
  // MATCH (n) WHERE (n:Label1 OR n:Label2) AND n:Label3 RETURN n
  auto *beside_conjunct =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                         WHERE(AND(OR(LABELS_TEST(conjunct_identifier, std::vector{storage.GetLabelIx("Label1")}),
                                      LABELS_TEST(conjunct_identifier, std::vector{storage.GetLabelIx("Label2")})),
                                   LABELS_TEST(conjunct_identifier, std::vector{storage.GetLabelIx("Label3")}))),
                         RETURN("n")));
  auto conjunct_symbol_table = memgraph::query::MakeSymbolTable(beside_conjunct);
  for (int planning = 1; planning <= 2; ++planning) {
    SCOPED_TRACE("beside-conjunct planning number " + std::to_string(planning));
    auto planner = MakePlanner<Planner>(&dba, storage, conjunct_symbol_table, beside_conjunct);
    std::list<BaseOpChecker *> left{new ExpectScanAllByLabel()};
    std::list<BaseOpChecker *> right{new ExpectScanAllByLabel()};
    CheckPlan(planner.plan(),
              conjunct_symbol_table,
              ExpectUnion(left, right),
              ExpectDistinct(),
              ExpectFilter(),
              ExpectProduce());
    DeleteListContent(&left);
    DeleteListContent(&right);
  }

  // The same disjunction where the node's pattern already states a label: the group is merged into the test
  // that pattern built, which is a new test for each planning, so this plan never depended on the fold.
  auto *pattern_identifier = IDENT("n");
  // MATCH (n:Label3) WHERE n:Label1 OR n:Label2 RETURN n
  auto *with_pattern_label =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label3"))),
                         WHERE(OR(LABELS_TEST(pattern_identifier, std::vector{storage.GetLabelIx("Label1")}),
                                  LABELS_TEST(pattern_identifier, std::vector{storage.GetLabelIx("Label2")}))),
                         RETURN("n")));
  auto pattern_symbol_table = memgraph::query::MakeSymbolTable(with_pattern_label);
  for (int planning = 1; planning <= 2; ++planning) {
    SCOPED_TRACE("pattern-label planning number " + std::to_string(planning));
    auto planner = MakePlanner<Planner>(&dba, storage, pattern_symbol_table, with_pattern_label);
    std::list<BaseOpChecker *> left{new ExpectScanAllByLabel()};
    std::list<BaseOpChecker *> right{new ExpectScanAllByLabel()};
    CheckPlan(planner.plan(),
              pattern_symbol_table,
              ExpectUnion(left, right),
              ExpectDistinct(),
              ExpectFilter(),
              ExpectProduce());
    DeleteListContent(&left);
    DeleteListContent(&right);
  }
}

// What index selection may use of a label filter is what its label test demands, on every path that collects
// one. The two part company only where a scan absorbs a label, which is not collection.
TEST_F(TestPlanner, ALabelFilterAgreesWithItsTest) {
  auto label_test_on = [&](const char *name, const char *label) {
    return LABELS_TEST(IDENT(name), std::vector{storage.GetLabelIx(label)});
  };
  auto disjunction = [&](std::vector<std::string> labels) { return NODE_WITH_LABELS("n", std::move(labels)); };
  std::vector<memgraph::query::CypherQuery *> cases{
      // MATCH (n:Label1:Label2)
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE_WITH_LABELS("n", std::vector<std::string>{"Label1", "Label2"}, false))),
                         RETURN("n"))),
      // MATCH (n:Label1|Label2)
      QUERY(SINGLE_QUERY(MATCH(PATTERN(disjunction({"Label1", "Label2"}))), RETURN("n"))),
      // MATCH (n:Label1|Label2) MATCH (n:Label2|Label3)
      QUERY(SINGLE_QUERY(MATCH(PATTERN(disjunction({"Label1", "Label2"}))),
                         MATCH(PATTERN(disjunction({"Label2", "Label3"}))),
                         RETURN("n"))),
      // MATCH (n:Label1|Label2) MATCH (n:Label3)
      QUERY(SINGLE_QUERY(
          MATCH(PATTERN(disjunction({"Label1", "Label2"}))), MATCH(PATTERN(NODE("n", "Label3"))), RETURN("n"))),
      // MATCH (n:Label1|Label2) MATCH (n:Label1)
      QUERY(SINGLE_QUERY(
          MATCH(PATTERN(disjunction({"Label1", "Label2"}))), MATCH(PATTERN(NODE("n", "Label1"))), RETURN("n"))),
      // MATCH (n:Label1) WHERE n:Label2
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label1"))), WHERE(label_test_on("n", "Label2")), RETURN("n"))),
      // MATCH (n) WHERE n:Label1 OR n:Label2
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                         WHERE(OR(label_test_on("n", "Label1"), label_test_on("n", "Label2"))),
                         RETURN("n"))),
      // MATCH (n:Label1|Label2) WHERE n:Label2 OR n:Label3
      QUERY(SINGLE_QUERY(MATCH(PATTERN(disjunction({"Label1", "Label2"}))),
                         WHERE(OR(label_test_on("n", "Label2"), label_test_on("n", "Label3"))),
                         RETURN("n"))),
      // MATCH (n:Label1|Label2) WHERE n:Label1
      QUERY(SINGLE_QUERY(
          MATCH(PATTERN(disjunction({"Label1", "Label2"}))), WHERE(label_test_on("n", "Label1")), RETURN("n"))),
      // MATCH (n:Label1), (m:Label2|Label3)
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label1")),
                               PATTERN(NODE_WITH_LABELS("m", std::vector<std::string>{"Label2", "Label3"}))),
                         RETURN("n"))),
  };

  for (auto *query : cases) {
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto query_parts = CollectQueryParts(symbol_table, storage, query, false);
    for (const auto &query_part : query_parts.query_parts) {
      for (const auto &single : query_part.single_query_parts) {
        for (const auto &filter : single.matching.filters) {
          if (filter.type != memgraph::query::plan::FilterInfo::Type::Label) continue;
          auto *test = dynamic_cast<memgraph::query::LabelsTest *>(filter.expression);
          ASSERT_NE(test, nullptr);
          EXPECT_EQ(std::set(filter.labels.begin(), filter.labels.end()),
                    std::set(test->Cnf()->labels.begin(), test->Cnf()->labels.end()))
              << "AND labels disagree with the test";
          EXPECT_EQ(filter.or_labels, test->Cnf()->or_labels) << "OR groups disagree with the test";
        }
      }
    }
  }
}

// What one operator's expression requires is added to a collection that may already hold another operator's,
// so each label test stays a filter of its own and neither test is rewritten. Both are still offered to index
// selection, which reads the labels of every filter of a symbol.
TEST_F(TestPlanner, FiltersOfTwoOperatorsAreKeptApart) {
  auto label1 = storage.GetLabelIx("Label1");
  auto label2 = storage.GetLabelIx("Label2");
  auto *first = LABELS_TEST(IDENT("n"), std::vector{label1});
  auto *second = LABELS_TEST(IDENT("n"), std::vector{label2});
  // Two operators over `n`, each testing one label.
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(AND(first, second)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);

  memgraph::query::plan::Filters filters;
  filters.AddOperatorFilters(first, symbol_table, storage);
  filters.AddOperatorFilters(second, symbol_table, storage);

  const auto &symbol = symbol_table.at(*dynamic_cast<memgraph::query::Identifier *>(first->expression_));
  std::set<std::string> offered;
  for (const auto &label : filters.FilteredLabels(symbol)) offered.insert(label.name);
  EXPECT_EQ(offered, (std::set<std::string>{"Label1", "Label2"}));
  // Neither test was rewritten to stand for both.
  ASSERT_EQ(first->Cnf()->labels.size(), 1U);
  ASSERT_EQ(second->Cnf()->labels.size(), 1U);
  EXPECT_EQ(first->Cnf()->labels.front().name, "Label1");
  EXPECT_EQ(second->Cnf()->labels.front().name, "Label2");
}

// One expression's label tests over one symbol apply to the same rows, so they are collected as one filter.
TEST_F(TestPlanner, FiltersOfOneExpressionAreCollectedTogether) {
  auto label1 = storage.GetLabelIx("Label1");
  auto label2 = storage.GetLabelIx("Label2");
  auto *conjunction = AND(LABELS_TEST(IDENT("n"), std::vector{label1}), LABELS_TEST(IDENT("n"), std::vector{label2}));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(conjunction), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);

  auto filters = memgraph::query::plan::Filters::FromExpression(conjunction, symbol_table, storage);

  auto count = std::count_if(filters.begin(), filters.end(), [](const auto &filter) {
    return filter.type == memgraph::query::plan::FilterInfo::Type::Label;
  });
  EXPECT_EQ(count, 1);
}

// A node written with a label disjunction must carry one of its labels, so the collected filter names them as a
// group and demands no label of its own. Naming them as AND labels would make a reader of the matching demand
// every one of them.
TEST_F(TestPlanner, ADisjunctionInAPatternIsCollectedAsAGroup) {
  auto *node = NODE_WITH_LABELS("n", std::vector<std::string>{"Label1", "Label2"});
  // MATCH (n:Label1|Label2) RETURN n
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(node)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto query_parts = CollectQueryParts(symbol_table, storage, query, false);
  ASSERT_EQ(query_parts.query_parts.size(), 1U);
  ASSERT_EQ(query_parts.query_parts.front().single_query_parts.size(), 1U);
  const auto &filters = query_parts.query_parts.front().single_query_parts.front().matching.filters;
  const auto &symbol = symbol_table.at(*node->identifier_);

  EXPECT_TRUE(filters.FilteredLabels(symbol).empty());
  auto groups = filters.FilteredOrLabels(symbol);
  ASSERT_EQ(groups.size(), 1U);
  std::set<std::string> names;
  for (const auto &label : groups.front()) names.insert(label.name);
  EXPECT_EQ(names, (std::set<std::string>{"Label1", "Label2"}));
}

// Each Filter tests the labels its own clause stated. A pattern filter over the same variable is a test of its
// own, so it may neither narrow nor widen what the Filter it hangs off tests.
TEST_F(TestPlanner, LabelDisjunctionInAPatternFilterStaysThere) {
  FakeDbAccessor dba;
  using Groups = std::vector<std::set<std::string>>;
  // MATCH (n:Label1|Label2) WHERE exists((n:Label2|Label3)-[]-()) RETURN n
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE_WITH_LABELS("n", std::vector<std::string>{"Label1", "Label2"}))),
                         WHERE(EXISTS(PATTERN(NODE_WITH_LABELS("n", std::vector<std::string>{"Label2", "Label3"}),
                                              EDGE("edge", memgraph::query::EdgeAtom::Direction::BOTH, {}, false),
                                              NODE("node", std::nullopt, false)))),
                         RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectFilterOrLabels(Groups{{"Label1", "Label2"}}),
            ExpectProduce());
}

// A label a pattern filter states is a test of that pattern, not of the row the Filter it hangs off passes on.
// Under a negation the row need not carry it at all.
TEST_F(TestPlanner, LabelInAPatternFilterStaysThere) {
  FakeDbAccessor dba;
  auto exists_label2 = [&] {
    return EXISTS(PATTERN(NODE("n", "Label2"),
                          EDGE("edge", memgraph::query::EdgeAtom::Direction::BOTH, {}, false),
                          NODE("node", std::nullopt, false)));
  };
  // MATCH (n:Label1) WHERE exists((n:Label2)-[]-()) RETURN n
  {
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label1"))), WHERE(exists_label2()), RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAll(),
              ExpectFilterLabels(std::set<std::string>{"Label1"}),
              ExpectProduce());
  }
  // MATCH (n:Label1) WHERE NOT exists((n:Label2)-[]-()) RETURN n
  {
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label1"))), WHERE(NOT(exists_label2())), RETURN("n")));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(),
              symbol_table,
              ExpectScanAll(),
              ExpectFilterLabels(std::set<std::string>{"Label1"}),
              ExpectProduce());
  }
}

// Planning one AST twice gives the same plan for the label expression shapes too. The fold of a group with a
// label builds a test of its own, so the query's group keeps the labels it was parsed with.
TEST_F(TestPlanner, PlanningALabelExpressionTwiceGivesTheSamePlan) {
  FakeDbAccessor dba;
  auto label = [&](const char *name) { return storage.GetLabelIx(name); };
  using Groups = std::vector<std::set<std::string>>;
  auto plan_twice = [&](memgraph::query::CypherQuery *query, const Groups &groups) {
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    for (int planning = 1; planning <= 2; ++planning) {
      SCOPED_TRACE("planning number " + std::to_string(planning));
      auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
      CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilterOrLabels(groups), ExpectProduce());
    }
  };
  {
    // MATCH (n) WHERE n:Label1|Label2 OR n:Label3 RETURN n
    auto *group = LABELS_TEST(IDENT("n"), std::vector{label("Label1"), label("Label2")}, /*or_group=*/true);
    auto *single = LABELS_TEST(IDENT("n"), std::vector{label("Label3")});
    plan_twice(QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(OR(group, single)), RETURN("n"))),
               Groups{{"Label1", "Label2", "Label3"}});
    EXPECT_TRUE(group->Cnf()->labels.empty());
    EXPECT_THAT(group->Cnf()->or_labels, testing::ElementsAre(testing::ElementsAre(label("Label1"), label("Label2"))));
    EXPECT_THAT(single->Cnf()->labels, testing::ElementsAre(label("Label3")));
    EXPECT_TRUE(single->Cnf()->or_labels.empty());
  }
  {
    // MATCH (n) WHERE n:Label1|Label2 OR n:Label2|Label3 RETURN n
    auto *first = LABELS_TEST(IDENT("n"), std::vector{label("Label1"), label("Label2")}, /*or_group=*/true);
    auto *second = LABELS_TEST(IDENT("n"), std::vector{label("Label2"), label("Label3")}, /*or_group=*/true);
    plan_twice(QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(OR(first, second)), RETURN("n"))),
               Groups{{"Label1", "Label2", "Label3"}});
  }
  {
    // MATCH (n:(Label1|Label2)&Label3) RETURN n
    auto *node = NODE_WITH_TERM(
        "n",
        LABEL_TERM_AND(LABEL_TERM_OR(LABEL_TERM_LEAF("Label1"), LABEL_TERM_LEAF("Label2")), LABEL_TERM_LEAF("Label3")));
    plan_twice(QUERY(SINGLE_QUERY(MATCH(PATTERN(node)), RETURN("n"))), Groups{{"Label1", "Label2"}});
  }
}

TEST_F(TestPlanner, BasicExistsSubquery) {
  FakeDbAccessor dba;

  auto *exists_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(EXISTS_SUBQUERY(exists_subquery)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> filter_tree{new ExpectExpand(), new ExpectEvaluatePatternFilter()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectFilter(std::vector<std::list<BaseOpChecker *>>{filter_tree}),
            ExpectProduce());

  DeleteListContent(&filter_tree);
}

TEST_F(TestPlanner, ExistsSubqueryMatchWhere) {
  FakeDbAccessor dba;

  auto name = dba.Property("name");
  auto *exists_subquery =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"))),
                         WHERE(EQ(PROPERTY_LOOKUP(dba, "n", name), PROPERTY_LOOKUP(dba, "m", name)))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(EXISTS_SUBQUERY(exists_subquery)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> filter_tree{new ExpectExpand(),
                                         new ExpectPrefetchProperties({{"n", 1}, {"m", 1}}),
                                         new ExpectFilter(),
                                         new ExpectEvaluatePatternFilter()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectFilter(std::vector<std::list<BaseOpChecker *>>{filter_tree}),
            ExpectProduce());

  DeleteListContent(&filter_tree);
}

TEST_F(TestPlanner, ExistsSubqueryMatchWherePlansReturn) {
  // The body's RETURN is planned, not discarded, so the branch gains its Produce.
  FakeDbAccessor dba;

  auto name = dba.Property("name");
  auto *exists_subquery =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"))),
                         WHERE(EQ(PROPERTY_LOOKUP(dba, "n", name), PROPERTY_LOOKUP(dba, "m", name))),
                         RETURN("n")));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(EXISTS_SUBQUERY(exists_subquery)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> filter_tree{new ExpectExpand(),
                                         new ExpectPrefetchProperties({{"n", 1}, {"m", 1}}),
                                         new ExpectFilter(),
                                         new ExpectProduce(),
                                         new ExpectEvaluatePatternFilter()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectFilter(std::vector<std::list<BaseOpChecker *>>{filter_tree}),
            ExpectProduce());

  DeleteListContent(&filter_tree);
}

TEST_F(TestPlanner, ExistsSubqueryWithMatchWhere) {
  FakeDbAccessor dba;

  auto name = dba.Property("name");
  auto *exists_subquery = QUERY(SINGLE_QUERY(WITH(LITERAL("Ozzy"), AS("ozzyName")),
                                             MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"))),
                                             WHERE(EQ(PROPERTY_LOOKUP(dba, "n", name), IDENT("ozzyName")))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(EXISTS_SUBQUERY(exists_subquery)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> filter_tree{
      new ExpectProduce(), new ExpectFilter(), new ExpectExpand(), new ExpectEvaluatePatternFilter()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectFilter(std::vector<std::list<BaseOpChecker *>>{filter_tree}),
            ExpectProduce());

  DeleteListContent(&filter_tree);
}

TEST_F(TestPlanner, ExistsSubqueryWithMatchWhereOnVertexPropety) {
  FakeDbAccessor dba;

  auto name = dba.Property("name");
  auto *exists_subquery = QUERY(SINGLE_QUERY(WITH(LITERAL("Ozzy"), AS("ozzyName")),
                                             MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"))),
                                             WHERE(EQ(PROPERTY_LOOKUP(dba, "m", name), IDENT("ozzyName")))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(EXISTS_SUBQUERY(exists_subquery)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> filter_tree{
      new ExpectProduce(), new ExpectExpand(), new ExpectFilter(), new ExpectEvaluatePatternFilter()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectFilter(std::vector<std::list<BaseOpChecker *>>{filter_tree}),
            ExpectProduce());

  DeleteListContent(&filter_tree);
}

TEST_F(TestPlanner, ExistsSubqueryNested) {
  FakeDbAccessor dba;

  auto *nested_subquery_body = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m"), EDGE("r2"), NODE("o")))));
  auto *exists_subquery = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"))), WHERE(EXISTS_SUBQUERY(nested_subquery_body))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(EXISTS_SUBQUERY(exists_subquery)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> nested_filter_tree{new ExpectExpand(), new ExpectEvaluatePatternFilter()};
  std::list<BaseOpChecker *> filter_tree{new ExpectExpand(),
                                         new ExpectFilter(std::vector<std::list<BaseOpChecker *>>{nested_filter_tree}),
                                         new ExpectEvaluatePatternFilter()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectFilter(std::vector<std::list<BaseOpChecker *>>{filter_tree}),
            ExpectProduce());

  DeleteListContent(&nested_filter_tree);
  DeleteListContent(&filter_tree);
}

TEST_F(TestPlanner, ExistsSubqueryWithUnion) {
  FakeDbAccessor dba;

  auto *exists_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r1"), NODE("m1")))),
                                UNION(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r2"), NODE("m2"))))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(EXISTS_SUBQUERY(exists_subquery)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> left_exists_part{new ExpectExpand()};
  std::list<BaseOpChecker *> right_exists_part{new ExpectExpand()};
  std::list<BaseOpChecker *> exists_union_plan{
      new ExpectUnion(left_exists_part, right_exists_part), new ExpectDistinct(), new ExpectEvaluatePatternFilter()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectFilter(std::vector<std::list<BaseOpChecker *>>{exists_union_plan}),
            ExpectProduce());

  DeleteListContent(&left_exists_part);
  DeleteListContent(&right_exists_part);
  DeleteListContent(&exists_union_plan);
}

// A RETURN-only branch plans to a Produce over the Once its constructor substitutes, so each side of the UNION has
// the real output symbols GenUnion dereferences both operands to read.

TEST_F(TestPlanner, ExistsSubqueryWithUnionOfReturnOnlyBodies) {
  // MATCH (n) WHERE EXISTS { RETURN 1 AS c UNION RETURN 2 AS c } RETURN n
  FakeDbAccessor dba;

  auto *exists_subquery =
      QUERY(SINGLE_QUERY(RETURN(LITERAL(1), AS("c"))), UNION(SINGLE_QUERY(RETURN(LITERAL(2), AS("c")))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(EXISTS_SUBQUERY(exists_subquery)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> left_exists_part{new ExpectOnce(), new ExpectProduce()};
  std::list<BaseOpChecker *> right_exists_part{new ExpectOnce(), new ExpectProduce()};
  std::list<BaseOpChecker *> exists_union_plan{
      new ExpectUnion(left_exists_part, right_exists_part), new ExpectDistinct(), new ExpectEvaluatePatternFilter()};

  // The branch correlates to nothing, so the filter is satisfied before the scan and sits below it.
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectFilter(std::vector<std::list<BaseOpChecker *>>{exists_union_plan}),
            ExpectScanAll(),
            ExpectProduce());

  DeleteListContent(&left_exists_part);
  DeleteListContent(&right_exists_part);
  DeleteListContent(&exists_union_plan);
}

TEST_F(TestPlanner, ExistsSubqueryWithUnionAllOfReturnOnlyBodies) {
  // MATCH (n) WHERE EXISTS { RETURN 1 AS c UNION ALL RETURN 2 AS c } RETURN n - UNION ALL drops the Distinct.
  FakeDbAccessor dba;

  auto *exists_subquery =
      QUERY(SINGLE_QUERY(RETURN(LITERAL(1), AS("c"))), UNION_ALL(SINGLE_QUERY(RETURN(LITERAL(2), AS("c")))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(EXISTS_SUBQUERY(exists_subquery)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> left_exists_part{new ExpectOnce(), new ExpectProduce()};
  std::list<BaseOpChecker *> right_exists_part{new ExpectOnce(), new ExpectProduce()};
  std::list<BaseOpChecker *> exists_union_plan{new ExpectUnion(left_exists_part, right_exists_part),
                                               new ExpectEvaluatePatternFilter()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectFilter(std::vector<std::list<BaseOpChecker *>>{exists_union_plan}),
            ExpectScanAll(),
            ExpectProduce());

  DeleteListContent(&left_exists_part);
  DeleteListContent(&right_exists_part);
  DeleteListContent(&exists_union_plan);
}

TEST_F(TestPlanner, ExistsSubqueryWithUnionOfReturnOnlyBodiesInReturnProjection) {
  // MATCH (n) RETURN EXISTS { RETURN 1 AS c UNION RETURN 2 AS c } AS h - the projection reaches the same branch
  // through the forced fold, which has no Limit/EvaluatePatternFilter tail to hide a null root.
  auto *exists_subquery =
      QUERY(SINGLE_QUERY(RETURN(LITERAL(1), AS("c"))), UNION(SINGLE_QUERY(RETURN(LITERAL(2), AS("c")))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(EXISTS_SUBQUERY(exists_subquery), AS("h"))));

  std::list<BaseOpChecker *> left_exists_part{new ExpectOnce(), new ExpectProduce()};
  std::list<BaseOpChecker *> right_exists_part{new ExpectOnce(), new ExpectProduce()};

  Checkers input{ExpectOnce{}, ExpectScanAll{}};
  Checkers branch{ExpectUnion{left_exists_part, right_exists_part}, ExpectDistinct{}};

  CheckPlan<Planner>(query, storage, ExpectExistsRollUpApply{std::move(input), std::move(branch)}, ExpectProduce());

  DeleteListContent(&left_exists_part);
  DeleteListContent(&right_exists_part);
}

// The forced bool fold: an EXISTS in a WITH/RETURN body is spliced onto the main chain as a RollUpApply, because
// EvaluatePatternFilter is only usable as a Filter side branch.

TEST_F(TestPlanner, ExistsSubqueryInReturnProjection) {
  // MATCH (n) RETURN EXISTS { MATCH (n)-[r]->(m) } AS h
  auto *exists_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(EXISTS_SUBQUERY(exists_subquery), AS("h"))));

  Checkers input{ExpectOnce{}, ExpectScanAll{}};
  // Once, not ScanAll, below the Expand: the branch expands from the bound `n` instead of re-scanning it.
  Checkers branch{ExpectOnce{}, ExpectExpand{}};

  CheckPlan<Planner>(query, storage, ExpectExistsRollUpApply{std::move(input), std::move(branch)}, ExpectProduce());
}

TEST_F(TestPlanner, ExistsSubqueryBodyIsBoundNode) {
  // MATCH (n) RETURN EXISTS { MATCH (n) } AS h
  auto *exists_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n")))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(EXISTS_SUBQUERY(exists_subquery), AS("h"))));

  Checkers input{ExpectOnce{}, ExpectScanAll{}};
  // The bare node brings no filter of its own, so the branch is what checks that `n` is bound to a node at all.
  Checkers branch{ExpectOnce{}, ExpectFilter{}};

  CheckPlan<Planner>(query, storage, ExpectExistsRollUpApply{std::move(input), std::move(branch)}, ExpectProduce());
}

TEST_F(TestPlanner, CountSubqueryBodyIsNamedPathOverBoundNode) {
  // MATCH (n) RETURN COUNT { MATCH p = (n) } AS c
  auto *count_subquery = QUERY(SINGLE_QUERY(MATCH(NAMED_PATTERN("p", NODE("n")))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(COUNT_SUBQUERY(count_subquery), AS("c"))));

  Checkers input{ExpectOnce{}, ExpectScanAll{}};
  // The path is built over the bound `n`, so the branch needs a Once for it to read a row from.
  Checkers branch{ExpectOnce{}, ExpectConstructNamedPath{}, ExpectFilter{}};

  CheckPlan<Planner>(query, storage, ExpectCountRollUpApply{std::move(input), std::move(branch)}, ExpectProduce());
}

// COUNT reaches the same branch and splice points as EXISTS, so the fold - not the operator - is the discriminator.

TEST_F(TestPlanner, CountSubqueryInReturnProjection) {
  // MATCH (n) RETURN COUNT { MATCH (n)-[r]->(m) } AS c
  auto *count_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(COUNT_SUBQUERY(count_subquery), AS("c"))));

  Checkers input{ExpectOnce{}, ExpectScanAll{}};
  // Once, not ScanAll, below the Expand: the branch expands from the bound `n` instead of re-scanning it.
  Checkers branch{ExpectOnce{}, ExpectExpand{}};

  CheckPlan<Planner>(query, storage, ExpectCountRollUpApply{std::move(input), std::move(branch)}, ExpectProduce());
}

TEST_F(TestPlanner, CountSubqueryInMatchWhereUsesTheDeferredFold) {
  // MATCH (n) WHERE COUNT { MATCH (n)-[r]->(m) } > 1 RETURN n
  // Deferred, as for EXISTS: an untaken disjunct skips the branch, which for a count is a whole drain.
  FakeDbAccessor dba;

  auto *count_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")))));
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(GREATER(COUNT_SUBQUERY(count_subquery), LITERAL(1))), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> filter_tree{new ExpectExpand(), new ExpectCountEvaluatePatternFilter()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectFilter(std::vector<std::list<BaseOpChecker *>>{filter_tree}),
            ExpectProduce());

  DeleteListContent(&filter_tree);
}

TEST_F(TestPlanner, CountSubqueryInsideAggregateArgument) {
  // MATCH (n) RETURN sum(COUNT { MATCH (n)-[r]->(m) }) AS c
  // The pre-Aggregate loop is a separate splice site; a fold collapsed there would sum rows, not counts.
  FakeDbAccessor dba;
  auto *count_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")))));
  auto *count = COUNT_SUBQUERY(count_subquery);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(SUM(count, false), AS("c"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  Checkers input{ExpectOnce{}, ExpectScanAll{}};
  Checkers branch{ExpectOnce{}, ExpectExpand{}};
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectCountRollUpApply{std::move(input), std::move(branch)},
            OpChecker<Aggregate>(),
            ExpectProduce());

  auto *produce = dynamic_cast<Produce *>(&planner.plan());
  ASSERT_NE(produce, nullptr);
  auto *aggregate = dynamic_cast<Aggregate *>(produce->input_.get());
  ASSERT_NE(aggregate, nullptr);
  EXPECT_FALSE(std::ranges::contains(aggregate->remember_, symbol_table.at(*count)))
      << "a COUNT inside an aggregate argument must not be remembered across the Aggregate";
}

// COLLECT { ... } is the same node again, folded to a list. Unlike the other two it needs a column, so what these
// pin is that the column the branch collects is the one its RETURN names.

TEST_F(TestPlanner, CollectSubqueryCollectsTheColumnItsBodyReturns) {
  // MATCH (n) RETURN COLLECT { MATCH (n)-[r]->(m) RETURN m AS out } AS c
  // The list fold is the only one that reads a column, so the symbol it collects is the discriminator - and Once
  // below the Expand says the branch correlates instead of re-scanning.
  FakeDbAccessor dba;
  auto *collect_subquery =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"))), RETURN(IDENT("m"), AS("out"))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(COLLECT_SUBQUERY(collect_subquery), AS("c"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  Checkers input{ExpectOnce{}, ExpectScanAll{}};
  Checkers branch{ExpectOnce{}, ExpectExpand{}, ExpectProduce{}};
  CheckPlan(
      planner.plan(), symbol_table, ExpectCollectRollUpApply{std::move(input), std::move(branch)}, ExpectProduce());

  auto *roll_up = FindOpOfType<RollUpApply>(&planner.plan());
  ASSERT_NE(roll_up, nullptr);
  EXPECT_EQ(roll_up->list_collection_symbol_.name(), "out");
}

TEST_F(TestPlanner, CollectSubqueryCollectsThroughAnIntermediateWith) {
  // MATCH (n) RETURN COLLECT { MATCH (n)-[r]->(m) WITH n, m RETURN m AS out } AS c
  // An intermediate WITH puts a second Produce in the branch, so the column is read off the branch root rather than
  // off the body's first projection.
  FakeDbAccessor dba;
  auto *collect_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"))),
                                              WITH(NEXPR("n", IDENT("n")), NEXPR("m", IDENT("m"))),
                                              RETURN(IDENT("m"), AS("out"))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(COLLECT_SUBQUERY(collect_subquery), AS("c"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *roll_up = FindOpOfType<RollUpApply>(&planner.plan());
  ASSERT_NE(roll_up, nullptr);
  EXPECT_EQ(roll_up->fold_, RollUpApply::Fold::kList);
  EXPECT_EQ(roll_up->list_collection_symbol_.name(), "out");
}

TEST_F(TestPlanner, CollectSubqueryInsideAggregateArgument) {
  // MATCH (n) RETURN collect(COLLECT { MATCH (n)-[r]->(m) RETURN m AS out }) AS c
  // The pre-Aggregate loop is the other fold_onto call site, and the one where the list fold is otherwise
  // unexercised. The branch runs per input row, so its result symbol must not be remembered across the Aggregate.
  FakeDbAccessor dba;
  auto *collect_subquery =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"))), RETURN(IDENT("m"), AS("out"))));
  auto *collect = COLLECT_SUBQUERY(collect_subquery);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(COLLECT_LIST(collect, false), AS("c"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  Checkers input{ExpectOnce{}, ExpectScanAll{}};
  Checkers branch{ExpectOnce{}, ExpectExpand{}, ExpectProduce{}};
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectCollectRollUpApply{std::move(input), std::move(branch)},
            OpChecker<Aggregate>(),
            ExpectProduce());

  auto *produce = dynamic_cast<Produce *>(&planner.plan());
  ASSERT_NE(produce, nullptr);
  auto *aggregate = dynamic_cast<Aggregate *>(produce->input_.get());
  ASSERT_NE(aggregate, nullptr);
  EXPECT_FALSE(std::ranges::contains(aggregate->remember_, symbol_table.at(*collect)))
      << "a COLLECT inside an aggregate argument must not be remembered across the Aggregate";
}

TEST_F(TestPlanner, CollectSubqueryInMatchWhereUsesTheDeferredFold) {
  // MATCH (n) WHERE size(COLLECT { MATCH (n)-[r]->(m) RETURN m }) > 1 RETURN n
  //
  // A MATCH's WHERE is the deferred position for every fold, so the list is built by the closure the
  // EvaluatePatternFilter installs - which therefore needs the collected column too.
  FakeDbAccessor dba;

  auto *collect_subquery =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"))), RETURN(IDENT("m"), AS("out"))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WHERE(GREATER(FN("size", COLLECT_SUBQUERY(collect_subquery)), LITERAL(1))),
                                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> filter_tree{
      new ExpectExpand(), new ExpectProduce(), new ExpectCollectEvaluatePatternFilter()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectFilter(std::vector<std::list<BaseOpChecker *>>{filter_tree}),
            ExpectProduce());

  auto *filter = FindOpOfType<memgraph::query::plan::Filter>(&planner.plan());
  ASSERT_NE(filter, nullptr);
  ASSERT_EQ(filter->pattern_filters_.size(), 1U);
  auto *deferred = dynamic_cast<EvaluatePatternFilter *>(filter->pattern_filters_[0].get());
  ASSERT_NE(deferred, nullptr);
  EXPECT_EQ(deferred->list_collection_symbol_.name(), "out");

  DeleteListContent(&filter_tree);
}

TEST_F(TestPlanner, SubqueryConjunctIsJoinedLast) {
  // BoolJoin is left-associative, so the conjunct sorted last is the outermost AND's right operand. The COUNT is
  // written second on purpose: collection order reverses, so that is the spelling which fails without the fix.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");

  auto *count_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")))));
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n"))),
      WHERE(AND(EQ(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(1)), GREATER(COUNT_SUBQUERY(count_subquery), LITERAL(1)))),
      RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *filter = FindOpOfType<memgraph::query::plan::Filter>(&planner.plan());
  ASSERT_NE(filter, nullptr);
  auto *outer_and = memgraph::utils::Downcast<memgraph::query::AndOperator>(filter->expression_);
  ASSERT_NE(outer_and, nullptr) << "expected the two conjuncts joined by an AND";

  auto *count_conjunct = memgraph::utils::Downcast<memgraph::query::GreaterOperator>(outer_and->expression2_);
  ASSERT_NE(count_conjunct, nullptr) << "the COUNT conjunct was not joined last";
  EXPECT_NE(memgraph::utils::Downcast<memgraph::query::SubqueryExpression>(count_conjunct->expression1_), nullptr);
  EXPECT_NE(memgraph::utils::Downcast<memgraph::query::EqualOperator>(outer_and->expression1_), nullptr)
      << "the cheap conjunct should be the one evaluated first";
}

// `VaryMatchingStart` takes its `Matching` by value, so the fold survives only because `SetCurrentQueryPart` restores
// it by hand. The only test reaching that code: the suite plans with `RuleBasedPlanner` alone.
TEST_F(TestPlanner, CountSubqueryKeepsItsFoldThroughPlanVariation) {
  FakeDbAccessor dba;

  auto *count_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")))));
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(GREATER(COUNT_SUBQUERY(count_subquery), LITERAL(1))), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planning_context = MakePlanningContext(&storage, &symbol_table, query, &dba);
  auto query_parts = CollectQueryParts(symbol_table, storage, query, false);

  auto plans = MakeLogicalPlanForSingleQuery<VariableStartPlanner>(query_parts, &planning_context);
  auto plan_it = plans.begin();
  ASSERT_NE(plan_it, plans.end());
  auto plan = std::move(*plan_it);
  ASSERT_TRUE(plan);

  auto *filter = FindOpOfType<memgraph::query::plan::Filter>(plan.get());
  ASSERT_NE(filter, nullptr);
  ASSERT_EQ(filter->pattern_filters_.size(), 1U);
  auto *deferred = dynamic_cast<EvaluatePatternFilter *>(filter->pattern_filters_[0].get());
  ASSERT_NE(deferred, nullptr);
  EXPECT_EQ(deferred->fold_, RollUpApply::Fold::kCount) << "the variable-start planner downgraded the count fold";
  EXPECT_EQ(FindOpOfType<Limit>(deferred->input_.get()), nullptr) << "a Limit would truncate the count's drain";
}

// The variable-start planner plans the same WHERE once per start node it tries. Splitting a label test builds
// AST nodes, so a split repeated per plan grows the storage with the number of plans rather than the query.
TEST_F(TestPlanner, SplittingAWhereLabelTermCostsTheSameForEveryPlan) {
  FakeDbAccessor dba;

  // `a:A&!B` is held whole -- no CNF expresses the negation -- and splits into the label test an index scan can
  // consume plus the remaining conjunct.
  auto *where_test =
      LabelsTest::Make(storage, IDENT("a"), LABEL_TERM_AND(LABEL_TERM_LEAF("A"), LABEL_TERM_NOT(LABEL_TERM_LEAF("B"))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("a"), EDGE("e1"), NODE("b"), EDGE("e2"), NODE("c"))),
                                   WITH("a"),
                                   WHERE(where_test),
                                   RETURN("a")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planning_context = MakePlanningContext(&storage, &symbol_table, query, &dba);
  auto query_parts = CollectQueryParts(symbol_table, storage, query, false);

  const auto before = storage.storage_.size();
  size_t plan_count = 0;
  for (auto &&plan : MakeLogicalPlanForSingleQuery<VariableStartPlanner>(query_parts, &planning_context)) {
    ASSERT_TRUE(plan);
    ++plan_count;
  }
  const auto grew_by = storage.storage_.size() - before;

  ASSERT_GT(plan_count, 1U) << "a single plan cannot show a per-plan cost";
  // The two pieces, a cloned subject for each, and the AND joining them: built once however many plans read them.
  EXPECT_LE(grew_by, 5U) << "planning " << plan_count << " plans added " << grew_by << " AST nodes";
}

TEST_F(TestPlanner, SubqueryConjunctsKeepAuthoringOrderAmongThemselves) {
  // Sorting them last says nothing about their order among themselves, and collection order reverses. The cheap one
  // is written first: the failing spelling.
  FakeDbAccessor dba;

  auto *cheap = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r1"), NODE("m1")))));
  auto *expensive = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r2"), NODE("m2")))));
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n"))),
      WHERE(AND(GREATER(COUNT_SUBQUERY(cheap), LITERAL(1)), GREATER(COUNT_SUBQUERY(expensive), LITERAL(2)))),
      RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *filter = FindOpOfType<memgraph::query::plan::Filter>(&planner.plan());
  ASSERT_NE(filter, nullptr);
  auto *outer_and = memgraph::utils::Downcast<memgraph::query::AndOperator>(filter->expression_);
  ASSERT_NE(outer_and, nullptr) << "expected the two conjuncts joined by an AND";

  auto *first = memgraph::utils::Downcast<memgraph::query::GreaterOperator>(outer_and->expression1_);
  auto *second = memgraph::utils::Downcast<memgraph::query::GreaterOperator>(outer_and->expression2_);
  ASSERT_NE(first, nullptr);
  ASSERT_NE(second, nullptr);
  auto *first_bound = memgraph::utils::Downcast<memgraph::query::PrimitiveLiteral>(first->expression2_);
  auto *second_bound = memgraph::utils::Downcast<memgraph::query::PrimitiveLiteral>(second->expression2_);
  ASSERT_NE(first_bound, nullptr);
  ASSERT_NE(second_bound, nullptr);
  EXPECT_EQ(first_bound->value_.ValueInt(), 1) << "the conjunct written first should still be evaluated first";
  EXPECT_EQ(second_bound->value_.ValueInt(), 2);
}

TEST_F(TestPlanner, ExistsPatternInReturnProjection) {
  // MATCH (n) RETURN EXISTS((n)-[r]->(m)) AS h - the pattern form takes the same splice point.
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n"))),
      RETURN(EXISTS(PATTERN(NODE("n"), EDGE("r", EdgeAtom::Direction::OUT, {}, false), NODE("m", std::nullopt, false))),
             AS("h"))));

  Checkers input{ExpectOnce{}, ExpectScanAll{}};
  Checkers branch{ExpectOnce{}, ExpectExpand{}};

  CheckPlan<Planner>(query, storage, ExpectExistsRollUpApply{std::move(input), std::move(branch)}, ExpectProduce());
}

TEST_F(TestPlanner, ExistsSubqueryInWithProjection) {
  // MATCH (n) WITH n, EXISTS { MATCH (n)-[r]->(m) } AS h RETURN h
  auto *exists_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WITH(NEXPR("n", IDENT("n")), NEXPR("h", EXISTS_SUBQUERY(exists_subquery))),
                                   RETURN("h")));

  Checkers input{ExpectOnce{}, ExpectScanAll{}};
  Checkers branch{ExpectOnce{}, ExpectExpand{}};

  CheckPlan<Planner>(
      query, storage, ExpectExistsRollUpApply{std::move(input), std::move(branch)}, ExpectProduce(), ExpectProduce());
}

TEST_F(TestPlanner, ExistsSubqueryInWithWhere) {
  // MATCH (n) WITH n WHERE EXISTS { MATCH (n)-[r]->(m) } RETURN n
  // The WHERE resolves `n` to the symbol the WITH re-declares, so the branch belongs above the WITH's Produce - and
  // above any OrderBy, which restores only its own output symbols.
  auto *exists_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")))));
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WITH("n"), WHERE(EXISTS_SUBQUERY(exists_subquery)), RETURN("n")));

  Checkers input{ExpectOnce{}, ExpectScanAll{}, ExpectProduce{}};
  Checkers branch{ExpectOnce{}, ExpectExpand{}};

  CheckPlan<Planner>(
      query, storage, ExpectExistsRollUpApply{std::move(input), std::move(branch)}, ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, ExistsSubqueryInWithWhereAboveOrderBy) {
  // MATCH (n) WITH n ORDER BY n WHERE EXISTS { MATCH (n)-[r]->(m) } RETURN n
  // The half ExistsSubqueryInWithWhere cannot see: with no OrderBy in the chain, "above the OrderBy" and "below it"
  // are the same plan. An OrderBy restores only its own output symbols, so a branch spliced below it would hand the
  // Filter one frozen value per replayed row.
  auto *exists_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WITH("n", ORDER_BY(IDENT("n"))),
                                   WHERE(EXISTS_SUBQUERY(exists_subquery)),
                                   RETURN("n")));

  Checkers input{ExpectOnce{}, ExpectScanAll{}, ExpectProduce{}, ExpectOrderBy{}};
  Checkers branch{ExpectOnce{}, ExpectExpand{}};

  CheckPlan<Planner>(
      query, storage, ExpectExistsRollUpApply{std::move(input), std::move(branch)}, ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, ExistsSubqueryInWithOrderBy) {
  // MATCH (n) WITH n ORDER BY EXISTS { MATCH (n)-[r]->(m) } RETURN n
  // The sort key is read by the OrderBy's collection sweep, so this branch goes below it, not above.
  auto *exists_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")))));
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WITH("n", ORDER_BY(EXISTS_SUBQUERY(exists_subquery))), RETURN("n")));

  Checkers input{ExpectOnce{}, ExpectScanAll{}, ExpectProduce{}};
  Checkers branch{ExpectOnce{}, ExpectExpand{}};

  CheckPlan<Planner>(
      query, storage, ExpectExistsRollUpApply{std::move(input), std::move(branch)}, ExpectOrderBy(), ExpectProduce());
}

TEST_F(TestPlanner, ExistsSubqueryInReturnOrderBy) {
  // MATCH (n) RETURN n AS n ORDER BY EXISTS { MATCH (n)-[r]->(m) }
  // A RETURN's own ORDER BY takes the same bucket as a WITH's - the branch below the OrderBy that reads it.
  auto *exists_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN("n", ORDER_BY(EXISTS_SUBQUERY(exists_subquery)))));

  Checkers input{ExpectOnce{}, ExpectScanAll{}, ExpectProduce{}};
  Checkers branch{ExpectOnce{}, ExpectExpand{}};

  CheckPlan<Planner>(query, storage, ExpectExistsRollUpApply{std::move(input), std::move(branch)}, ExpectOrderBy());
}

TEST_F(TestPlanner, ExistsSubqueryOnAnOptionalMatchVariable) {
  // MATCH (n) OPTIONAL MATCH (n)-[e]->(q) RETURN EXISTS { MATCH (q)-[r]->(m) } AS h
  // The branch correlates to a variable the Optional may leave null, so it must sit above that Optional - below it the
  // frame slot is unwritten on the first row and stale from the previous one on every later row.
  FakeDbAccessor dba;
  auto *exists_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("q"), EDGE("r"), NODE("m")))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   OPTIONAL_MATCH(PATTERN(NODE("n"), EDGE("e"), NODE("q"))),
                                   RETURN(EXISTS_SUBQUERY(exists_subquery), AS("h"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *produce = dynamic_cast<Produce *>(&planner.plan());
  ASSERT_NE(produce, nullptr);
  auto *rollup = dynamic_cast<RollUpApply *>(produce->input_.get());
  ASSERT_NE(rollup, nullptr) << "the projected EXISTS must be a RollUpApply below the Produce";
  EXPECT_EQ(rollup->fold_, RollUpApply::Fold::kBool);
  EXPECT_NE(dynamic_cast<Optional *>(rollup->input_.get()), nullptr)
      << "the branch must sit above the Optional that binds what it correlates to";
}

TEST_F(TestPlanner, TwoExistsInOneProjectionSpliceInVisitOrder) {
  // MATCH (n) RETURN EXISTS { MATCH (n)-[r]->(m) } AS a, EXISTS { MATCH (x:l) } AS b
  // Two branches at one splice point are spliced in the order they were visited, so the first named expression's sits
  // lowest. Their bucket is a vector for exactly this reason - as a map it ordered them by symbol hash, which makes
  // the plan shape depend on where the anonymous symbols happened to land.
  FakeDbAccessor dba;
  auto *expand_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")))));
  auto *scan_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("x", "l")))));
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                         RETURN(EXISTS_SUBQUERY(expand_subquery), AS("a"), EXISTS_SUBQUERY(scan_subquery), AS("b"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *produce = dynamic_cast<Produce *>(&planner.plan());
  ASSERT_NE(produce, nullptr);
  auto *upper = dynamic_cast<RollUpApply *>(produce->input_.get());
  ASSERT_NE(upper, nullptr);
  auto *lower = dynamic_cast<RollUpApply *>(upper->input_.get());
  ASSERT_NE(lower, nullptr) << "each EXISTS gets its own RollUpApply";
  EXPECT_EQ(upper->fold_, RollUpApply::Fold::kBool);
  EXPECT_EQ(lower->fold_, RollUpApply::Fold::kBool);

  // `a` was visited first, so its branch - the expansion - is the one lower in the chain.
  EXPECT_NE(dynamic_cast<Expand *>(lower->list_collection_branch_.get()), nullptr)
      << "the first named expression's branch must be spliced first, i.e. lowest";
  EXPECT_EQ(dynamic_cast<Expand *>(upper->list_collection_branch_.get()), nullptr);
}

TEST_F(TestPlanner, ExistsInsideAPatternComprehensionWhere) {
  // MATCH (n) RETURN [(n)-[r]->(m) WHERE EXISTS { MATCH (m)-[r2]->(k) } | m] AS l
  // A comprehension's WHERE is a WHERE outside a return body, so the EXISTS in it stays a deferred fold on the
  // comprehension's own Filter - the only allowed position that reaches MakeSubqueryFilter from inside another branch.
  FakeDbAccessor dba;
  auto *exists_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m"), EDGE("r2"), NODE("k")))));
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n"))),
      RETURN(
          PATTERN_COMPREHENSION(
              nullptr, PATTERN(NODE("n"), EDGE("r"), NODE("m")), WHERE(EXISTS_SUBQUERY(exists_subquery)), IDENT("m")),
          AS("l"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *produce = dynamic_cast<Produce *>(&planner.plan());
  ASSERT_NE(produce, nullptr);
  auto *rollup = dynamic_cast<RollUpApply *>(produce->input_.get());
  ASSERT_NE(rollup, nullptr);
  EXPECT_EQ(rollup->fold_, RollUpApply::Fold::kList) << "the comprehension itself still collects a list";

  auto *branch_produce = dynamic_cast<Produce *>(rollup->list_collection_branch_.get());
  ASSERT_NE(branch_produce, nullptr);
  auto *filter = dynamic_cast<Filter *>(branch_produce->input_.get());
  ASSERT_NE(filter, nullptr) << "the comprehension's WHERE is a Filter inside its own branch";
  ASSERT_EQ(filter->pattern_filters_.size(), 1U);
  EXPECT_NE(dynamic_cast<EvaluatePatternFilter *>(filter->pattern_filters_[0].get()), nullptr)
      << "the EXISTS there is a deferred fold, not a RollUpApply on the main chain";
}

TEST_F(TestPlanner, ExistsSubqueryInWithWhereWithAggregation) {
  // MATCH (n) WITH n, count(*) AS c WHERE EXISTS { MATCH (n)-[r]->(m) } RETURN n
  // With an aggregation present the WHERE is not visited for group-by collection; the EXISTS there must still be
  // planned, or its frame slot stays unwritten and the expression throws.
  auto *exists_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WITH(NEXPR("n", IDENT("n")), NEXPR("c", COUNT(LITERAL(1), false))),
                                   WHERE(EXISTS_SUBQUERY(exists_subquery)),
                                   RETURN("n")));

  Checkers input{ExpectOnce{}, ExpectScanAll{}, OpChecker<Aggregate>{}, ExpectProduce{}};
  Checkers branch{ExpectOnce{}, ExpectExpand{}};

  CheckPlan<Planner>(
      query, storage, ExpectExistsRollUpApply{std::move(input), std::move(branch)}, ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, ExistsSubqueryInWithOrderByWithAggregation) {
  // MATCH (n) WITH n, count(*) AS c ORDER BY EXISTS { MATCH (n)-[r]->(m) } RETURN n
  // The aggregating twin of ExistsSubqueryInWithWhereWithAggregation: with an aggregation present ORDER BY is not
  // visited for group-by collection, so the EXISTS there needs the same dedicated planning pass or its frame slot
  // stays unwritten and the sort key throws.
  auto *exists_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")))));
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n"))),
      WITH(NEXPR("n", IDENT("n")), NEXPR("c", COUNT(LITERAL(1), false)), ORDER_BY(EXISTS_SUBQUERY(exists_subquery))),
      RETURN("n")));

  Checkers input{ExpectOnce{}, ExpectScanAll{}, OpChecker<Aggregate>{}, ExpectProduce{}};
  Checkers branch{ExpectOnce{}, ExpectExpand{}};

  CheckPlan<Planner>(
      query, storage, ExpectExistsRollUpApply{std::move(input), std::move(branch)}, ExpectOrderBy(), ExpectProduce());
}

TEST_F(TestPlanner, ExistsSubqueryInsideAggregateArgument) {
  // MATCH (n) RETURN collect(EXISTS { MATCH (n)-[r]->(m) }) AS c
  // The branch is correlated to the input row, so it must run before the Aggregate collapses rows into groups. Its
  // result symbol is consumed by the aggregation itself, so it does not join the Aggregate's remember set.
  FakeDbAccessor dba;
  auto *exists_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")))));
  auto *exists = EXISTS_SUBQUERY(exists_subquery);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(COLLECT_LIST(exists, false), AS("c"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  Checkers input{ExpectOnce{}, ExpectScanAll{}};
  Checkers branch{ExpectOnce{}, ExpectExpand{}};
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectExistsRollUpApply{std::move(input), std::move(branch)},
            OpChecker<Aggregate>(),
            ExpectProduce());

  auto *produce = dynamic_cast<Produce *>(&planner.plan());
  ASSERT_NE(produce, nullptr);
  auto *aggregate = dynamic_cast<Aggregate *>(produce->input_.get());
  ASSERT_NE(aggregate, nullptr);
  EXPECT_FALSE(std::ranges::contains(aggregate->remember_, symbol_table.at(*exists)))
      << "an EXISTS inside an aggregate argument must not be remembered across the Aggregate";
}

TEST_F(TestPlanner, ExistsSubqueryAlongsideAggregation) {
  // MATCH (n) RETURN n, count(*) AS c, EXISTS { MATCH (n)-[r]->(m) } AS h
  // The EXISTS is not inside the aggregate, so its value has to survive the Aggregate that sits above the branch.
  FakeDbAccessor dba;
  auto *exists_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")))));
  auto *exists = EXISTS_SUBQUERY(exists_subquery);
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                         RETURN(NEXPR("n", IDENT("n")), NEXPR("c", COUNT(LITERAL(1), false)), NEXPR("h", exists))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  Checkers input{ExpectOnce{}, ExpectScanAll{}};
  Checkers branch{ExpectOnce{}, ExpectExpand{}};
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectExistsRollUpApply{std::move(input), std::move(branch)},
            OpChecker<Aggregate>(),
            ExpectProduce());

  auto *produce = dynamic_cast<Produce *>(&planner.plan());
  ASSERT_NE(produce, nullptr);
  auto *aggregate = dynamic_cast<Aggregate *>(produce->input_.get());
  ASSERT_NE(aggregate, nullptr);
  EXPECT_TRUE(std::ranges::contains(aggregate->remember_, symbol_table.at(*exists)))
      << "the EXISTS result must be in the Aggregate's remember set, or every group reads the last row's value";
}

/// The symbol of the first MATCH's first node atom - what a correlated branch has to reach.
inline memgraph::query::Symbol FirstMatchNodeSymbol(memgraph::query::CypherQuery *query,
                                                    const memgraph::query::SymbolTable &symbol_table) {
  auto *match = dynamic_cast<memgraph::query::Match *>(query->single_query_->clauses_[0]);
  EXPECT_NE(match, nullptr);
  auto *atom = dynamic_cast<memgraph::query::NodeAtom *>(match->patterns_[0]->atoms_[0]);
  EXPECT_NE(atom, nullptr);
  return symbol_table.at(*atom->identifier_);
}

TEST_F(TestPlanner, ExistsSubqueryInWithProjectionAfterWrite) {
  // MATCH (n) SET n.prop = 1 WITH n, EXISTS { MATCH (n)-[r]->(m) } AS e RETURN n
  // Accumulate restores only its remember set, so it must hold `n` for the branch above it to correlate - while the
  // anonymous EXISTS symbol must stay out of it, out of the Produce's outputs, and out of the result row.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto *exists_subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m")))));
  auto *exists = EXISTS_SUBQUERY(exists_subquery);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   SET(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(1)),
                                   WITH(NEXPR("n", IDENT("n")), NEXPR("e", exists)),
                                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  const auto exists_symbol = symbol_table.at(*exists);
  const auto n_symbol = FirstMatchNodeSymbol(query, symbol_table);

  auto *produce = dynamic_cast<Produce *>(&planner.plan());
  ASSERT_NE(produce, nullptr);
  auto *with_produce = dynamic_cast<Produce *>(produce->input_.get());
  ASSERT_NE(with_produce, nullptr);
  auto *rollup = dynamic_cast<RollUpApply *>(with_produce->input_.get());
  ASSERT_NE(rollup, nullptr) << "the projected EXISTS must be a RollUpApply above the Accumulate";
  EXPECT_EQ(rollup->fold_, RollUpApply::Fold::kBool);
  auto *accumulate = dynamic_cast<Accumulate *>(rollup->input_.get());
  ASSERT_NE(accumulate, nullptr) << "the write clause's Accumulate must sit below the branch";
  EXPECT_TRUE(std::ranges::contains(accumulate->symbols_, n_symbol))
      << "Accumulate must remember `n`, or the branch above it correlates to a frozen row";
  EXPECT_FALSE(std::ranges::contains(accumulate->symbols_, exists_symbol))
      << "the anonymous EXISTS symbol must not escape into Accumulate's remember set";

  // Same discriminator as the other branch tests: Once, not ScanAll.
  auto *branch_expand = dynamic_cast<Expand *>(rollup->list_collection_branch_.get());
  ASSERT_NE(branch_expand, nullptr);
  EXPECT_NE(dynamic_cast<Once *>(branch_expand->input_.get()), nullptr)
      << "Correlated branch must start at Once, not ScanAll";

  for (const auto &symbol : with_produce->OutputSymbols(symbol_table)) {
    EXPECT_NE(symbol, exists_symbol) << "the EXISTS symbol must not become a result column";
  }
}

TEST_F(TestPlanner, ExistsSubqueryCorrelatesToANonProjectedSymbolAfterWrite) {
  // MATCH (n) SET n.prop = 1 WITH EXISTS { MATCH (x) WHERE x.prop = n.prop } AS e RETURN e
  // `n` is not projected, so nothing else puts it in Accumulate's remember set - only walking the EXISTS body does.
  // And the correlation lives in the body's WHERE, which a pattern-only walk of the body would miss.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  auto *exists_subquery = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("x"))), WHERE(EQ(PROPERTY_LOOKUP(dba, "x", prop), PROPERTY_LOOKUP(dba, "n", prop)))));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   SET(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(1)),
                                   WITH(NEXPR("e", EXISTS_SUBQUERY(exists_subquery))),
                                   RETURN("e")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  const auto n_symbol = FirstMatchNodeSymbol(query, symbol_table);

  auto *produce = dynamic_cast<Produce *>(&planner.plan());
  ASSERT_NE(produce, nullptr);
  auto *with_produce = dynamic_cast<Produce *>(produce->input_.get());
  ASSERT_NE(with_produce, nullptr);
  auto *rollup = dynamic_cast<RollUpApply *>(with_produce->input_.get());
  ASSERT_NE(rollup, nullptr);
  auto *accumulate = dynamic_cast<Accumulate *>(rollup->input_.get());
  ASSERT_NE(accumulate, nullptr);
  EXPECT_TRUE(std::ranges::contains(accumulate->symbols_, n_symbol))
      << "Accumulate must remember the outer name the EXISTS body's WHERE reads";
}

TEST_F(TestPlanner, MatchKShortest) {
  // Test MATCH (n), (m) WITH n, m MATCH (n) -[r:type *kshortest..10]-> (m) RETURN r
  FakeDbAccessor dba;
  auto edge_type = storage.GetEdgeTypeIx("type");
  auto *kshortest =
      storage.template Create<memgraph::query::EdgeAtom>(IDENT("r"),
                                                         memgraph::query::EdgeAtom::Type::KSHORTEST,
                                                         Direction::OUT,
                                                         std::vector<memgraph::query::QueryEdgeType>{edge_type});
  kshortest->upper_bound_ = LITERAL(10);
  kshortest->filter_lambda_.inner_edge = storage.template Create<memgraph::query::Identifier>("anon_inner_e", false);
  kshortest->filter_lambda_.inner_node = storage.template Create<memgraph::query::Identifier>("anon_inner_n", false);
  auto *as_r = NEXPR("r", IDENT("r"));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n")), PATTERN(NODE("m"))),
                                   WITH("n", "m"),
                                   MATCH(PATTERN(NODE("n"), kshortest, NODE("m"))),
                                   RETURN(as_r)));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  std::list<BaseOpChecker *> left_cartesian_ops{new ExpectScanAll()};
  std::list<BaseOpChecker *> right_cartesian_ops{new ExpectScanAll()};

  CheckPlan(planner.plan(),
            symbol_table,
            ExpectCartesian(left_cartesian_ops, right_cartesian_ops),
            ExpectProduce(),
            ExpectExpandKShortest(),
            ExpectProduce());

  DeleteListContent(&left_cartesian_ops);
  DeleteListContent(&right_cartesian_ops);
}

TEST_F(TestPlanner, MatchNodeSetNestedReplace) {
  // Test MATCH (n) SET n.prop.age = 21
  FakeDbAccessor dba;
  std::vector<memgraph::storage::PropertyId> props = {dba.Property("prop"), dba.Property("age")};
  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n"))),
      SET(PROPERTY_LOOKUP(dba, IDENT("n"), props, memgraph::query::PropertyLookup::LookupMode::APPEND), LITERAL(21))));
  CheckPlan<Planner>(query, storage, ExpectScanAll(), ExpectSetNestedProperty(), ExpectEmptyResult());
}

TEST_F(TestPlanner, MatchNodeSetNestedAppend) {
  // Test MATCH (n) SET n.prop.details += {age: 21};
  FakeDbAccessor dba;
  std::vector<memgraph::storage::PropertyId> props = {dba.Property("prop"), dba.Property("age")};
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                   SET(PROPERTY_LOOKUP(dba, IDENT("n"), props, memgraph::query::PropertyLookup::LookupMode::APPEND),
                       MAP({storage.GetPropertyIx("age"), LITERAL(21)}))));
  CheckPlan<Planner>(query, storage, ExpectScanAll(), ExpectSetNestedProperty(), ExpectEmptyResult());
}

TEST_F(TestPlanner, MatchRemoveNested) {
  // Test MATCH (n) REMOVE n.prop.details;
  FakeDbAccessor dba;
  std::vector<memgraph::storage::PropertyId> props = {dba.Property("prop"), dba.Property("details")};
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), REMOVE(PROPERTY_LOOKUP(dba, IDENT("n"), props))));
  CheckPlan<Planner>(query, storage, ExpectScanAll(), ExpectRemoveNestedProperty(), ExpectEmptyResult());
}

TEST_F(TestPlanner, MatchGlobalEdgePropertyIndexWithEdgeTypeFilter) {
  // Test MATCH ()-[e:A {p:1}]->() RETURN e with global edge property index
  // Should produce: Filter [e :A] -> ScanAllByEdgeProperty -> Produce
  FakeDbAccessor dba;
  auto prop = dba.Property("p");
  const auto property_pair = PROPERTY_PAIR(dba, "p");
  dba.SetIndexCount(prop, 1);  // Set global edge property index count

  const auto lit_1 = LITERAL(1);
  const auto prop_map = MAP({storage.GetPropertyIx("p"), LITERAL(1)});

  // Helper to build and check query plan
  auto check_query_plan = [&](auto *query, bool expect_edge_type_filter) {
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

    if (expect_edge_type_filter) {
      CheckPlan(planner.plan(),
                symbol_table,
                ExpectScanAllByEdgeProperty(property_pair, ExpressionRange::Equal(lit_1)),
                ExpectFilter(std::vector<std::string>{"A"}),
                ExpectProduce());
    } else {
      CheckPlan(planner.plan(),
                symbol_table,
                ExpectScanAllByEdgeProperty(property_pair, ExpressionRange::Equal(lit_1)),
                ExpectProduce());
    }
  };

  // Test MATCH ()-[e:A]->() WHERE e.p = 1 RETURN e (edge type in pattern, property in WHERE)
  {
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("anon1"), EDGE("e", Direction::OUT, {"A"}), NODE("anon2"))),
                                     WHERE(EQ(PROPERTY_LOOKUP(dba, "e", prop), LITERAL(1))),
                                     RETURN("e")));
    check_query_plan(query, true);
  }

  // Test MATCH ()-[e:A {p:1}]->() RETURN e (edge type and property in pattern)
  {
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(PATTERN(NODE("anon1"), EDGE("e", Direction::OUT, {"A"}, false, prop_map), NODE("anon2"))), RETURN("e")));
    check_query_plan(query, true);
  }

  // Test MATCH ()-[e {p:1}]->() RETURN e (no edge type - should not have Filter)
  {
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(PATTERN(NODE("anon1"), EDGE("e", Direction::OUT, {}, false, prop_map), NODE("anon2"))), RETURN("e")));
    check_query_plan(query, false);
  }
}

TEST_F(TestPlanner, MatchVertexPropertyIndexIsNotNull) {
  // Test MATCH (n) WHERE n.prop IS NOT NULL RETURN n
  // with global vertex property index on prop
  // Should produce: ScanAllByVertexProperty -> Produce
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  const auto property_pair = PROPERTY_PAIR(dba, "prop");
  dba.SetVertexPropertyIndexCount(prop, 100);

  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(NOT(IS_NULL(PROPERTY_LOOKUP(dba, "n", prop)))), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAllByVertexProperty(property_pair), ExpectProduce());
}

TEST_F(TestPlanner, MatchVertexPropertyIndexEquality) {
  // Test MATCH (n) WHERE n.prop = 1 RETURN n
  // with global vertex property index on prop
  // Should produce: ScanAllByVertexPropertyValue -> Produce
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  const auto property_pair = PROPERTY_PAIR(dba, "prop");
  dba.SetVertexPropertyIndexCount(prop, 100);

  const auto lit_1 = LITERAL(1);
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), WHERE(EQ(PROPERTY_LOOKUP(dba, "n", prop), lit_1)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAllByVertexPropertyValue(property_pair), ExpectProduce());
}

TEST_F(TestPlanner, MatchVertexPropertyIndexRange) {
  // Test MATCH (n) WHERE n.prop > 1 AND n.prop < 10 RETURN n
  // with global vertex property index on prop
  // Should produce: ScanAllByVertexPropertyRange -> Produce
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");
  const auto property_pair = PROPERTY_PAIR(dba, "prop");
  dba.SetVertexPropertyIndexCount(prop, 100);

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WHERE(AND(GREATER(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(1)),
                                             LESS(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(10)))),
                                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAllByVertexPropertyRange(property_pair), ExpectProduce());
}

TEST_F(TestPlanner, MatchVertexPropertyIndexFallbackBeatsLabel) {
  // MATCH (n:Label) WHERE n.prop = 1 RETURN n
  // vertex-property index on prop (count=100), label index on :Label (count=1000), no label+property index
  // vertex-property should win → ScanAllByVertexPropertyValue + Filter (for label)
  FakeDbAccessor dba;
  auto label = dba.Label("Label");
  auto prop = dba.Property("prop");
  const auto property_pair = PROPERTY_PAIR(dba, "prop");
  dba.SetIndexCount(label, 1000);
  dba.SetVertexPropertyIndexCount(prop, 100);

  const auto lit_1 = LITERAL(1);
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n", "Label"))), WHERE(EQ(PROPERTY_LOOKUP(dba, "n", prop), lit_1)), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(
      planner.plan(), symbol_table, ExpectScanAllByVertexPropertyValue(property_pair), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, MatchVertexPropertyIndexFallbackLosesToLabel) {
  // MATCH (n:Label) WHERE n.prop = 1 RETURN n
  // vertex-property index on prop (count=1000), label index on :Label (count=100), no label+property index
  // label should win → ScanAllByLabel + Filter (for property)
  FakeDbAccessor dba;
  auto label = dba.Label("Label");
  auto prop = dba.Property("prop");
  dba.SetIndexCount(label, 100);
  dba.SetVertexPropertyIndexCount(prop, 1000);

  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("n", "Label"))), WHERE(EQ(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(1))), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAllByLabel(), ExpectFilter(), ExpectProduce());
}

TEST_F(TestPlanner, PatternComprehensionWithNamedPath) {
  // Test MATCH (n) RETURN [path = (n)-->() | length(path)] AS lengths
  // This tests that named path variables in pattern comprehensions generate ConstructNamedPath in the plan.
  //
  // Expected plan structure:
  //   Produce {lengths}
  //   RollUpApply
  //   |\
  //   | Produce {anon_result}
  //   | ConstructNamedPath
  //   | Expand (n)-[anon_edge]->(anon_node)
  //   | Once
  //   ScanAll (n)
  //   Once

  FakeDbAccessor dba;

  // Create the pattern comprehension with a named path variable
  auto *path_var = IDENT("path");
  auto *pattern_comp =
      PATTERN_COMPREHENSION(path_var,
                            PATTERN(NODE("n"), EDGE("anon_edge", EdgeAtom::Direction::OUT), NODE("anon_node")),
                            nullptr,
                            FN("length", IDENT("path")));

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(NEXPR("lengths", pattern_comp))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  // Verify the plan structure
  // Input branch: ScanAll
  std::list<std::unique_ptr<BaseOpChecker>> input_ops;
  input_ops.push_back(std::make_unique<ExpectScanAll>());

  // List collection branch: Once -> Expand -> ConstructNamedPath -> Produce
  std::list<std::unique_ptr<BaseOpChecker>> list_collection_branch_ops;
  list_collection_branch_ops.push_back(std::make_unique<ExpectOnce>());
  list_collection_branch_ops.push_back(std::make_unique<ExpectExpand>());
  list_collection_branch_ops.push_back(std::make_unique<ExpectConstructNamedPath>());
  list_collection_branch_ops.push_back(std::make_unique<ExpectProduce>());

  CheckPlan<Planner>(query, storage, ExpectRollUpApply(input_ops, list_collection_branch_ops), ExpectProduce());
}

TEST_F(TestPlanner, PatternComprehensionInForeachBodyWithExternalReference) {
  // Test FOREACH (x IN [1, 2] | CREATE (n {prop: [(a)-->() WHERE a.id = x | 1]}))
  // This tests that pattern comprehensions in FOREACH body can reference the loop variable.
  // The RollUpApply should be INSIDE the Foreach since the pattern comprehension references x.
  //
  // Expected plan structure:
  //   EmptyResult
  //   Foreach
  //   |\
  //   | CreateNode
  //   | RollUpApply
  //   | |\
  //   | | Produce {anon_result}
  //   | | Expand (a)-[anon_edge]->(anon_node)
  //   | | Filter {a.id = x}
  //   | | ScanAll (a)
  //   | | Once
  //   | Once
  //   Once

  FakeDbAccessor dba;
  auto prop_id = dba.Property("id");

  // Create the pattern comprehension with WHERE clause referencing x
  auto *where_expr = EQ(PROPERTY_LOOKUP(dba, "a", prop_id), IDENT("x"));
  auto *pattern_comp =
      PATTERN_COMPREHENSION(nullptr,
                            PATTERN(NODE("a"), EDGE("anon_edge", EdgeAtom::Direction::OUT), NODE("anon_node")),
                            WHERE(where_expr),
                            LITERAL(1));

  // Create node with property containing pattern comprehension
  auto *node_n = NODE("n");
  std::get<0>(node_n->properties_)[storage.GetPropertyIx("prop")] = pattern_comp;

  auto *foreach_clause = FOREACH(NEXPR("x", LIST(LITERAL(1), LITERAL(2))), {CREATE(PATTERN(node_n))});

  auto *query = QUERY(SINGLE_QUERY(foreach_clause));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  // Verify the plan structure - RollUpApply should be inside Foreach
  auto &plan = planner.plan();
  auto *empty_result = dynamic_cast<EmptyResult *>(&plan);
  ASSERT_NE(empty_result, nullptr) << "Root should be EmptyResult";

  auto *foreach_op = dynamic_cast<Foreach *>(empty_result->input_.get());
  ASSERT_NE(foreach_op, nullptr) << "Should have Foreach operator";

  // The update branch of Foreach should contain RollUpApply -> CreateNode
  auto *create_node = dynamic_cast<CreateNode *>(foreach_op->update_clauses_.get());
  ASSERT_NE(create_node, nullptr) << "Foreach update branch should have CreateNode";

  auto *rollup = dynamic_cast<RollUpApply *>(create_node->input_.get());
  ASSERT_NE(rollup, nullptr) << "RollUpApply should be inside Foreach (before CreateNode) when pattern comprehension "
                                "references the loop variable";

  // The input to Foreach should be Once (the list is evaluated once)
  auto *once = dynamic_cast<Once *>(foreach_op->input_.get());
  ASSERT_NE(once, nullptr) << "Foreach input should be Once";
}

TEST_F(TestPlanner, PatternComprehensionOverSymbolBoundInsideForeachBody) {
  // Test FOREACH (i IN [1] | CREATE (q) SET q.prop = [(q)-->() | 1])
  // `q` is bound by a CREATE inside the body, so the comprehension can only be planned once that CREATE has run.
  // The body is drained after every clause, so the RollUpApply lands between CreateNode and SetProperty. Draining
  // only on entry - as before - left the comprehension pending forever and its frame slot unwritten.
  //
  // Expected plan structure:
  //   EmptyResult
  //   Foreach
  //   |\
  //   | SetProperty
  //   | RollUpApply
  //   | |\
  //   | | Produce {anon_result}
  //   | | Expand (q)-[anon_edge]->(anon_node)
  //   | | Once
  //   | CreateNode (q)
  //   | Once
  //   Once

  FakeDbAccessor dba;
  auto prop = dba.Property("prop");

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("q"), EDGE("anon_edge", EdgeAtom::Direction::OUT), NODE("anon_node")), nullptr, LITERAL(1));

  auto *foreach_clause = FOREACH(NEXPR("i", LIST(LITERAL(1))),
                                 {CREATE(PATTERN(NODE("q"))), SET(PROPERTY_LOOKUP(dba, "q", prop), pattern_comp)});

  auto *query = QUERY(SINGLE_QUERY(foreach_clause));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto &plan = planner.plan();
  auto *empty_result = dynamic_cast<EmptyResult *>(&plan);
  ASSERT_NE(empty_result, nullptr) << "Root should be EmptyResult";

  auto *foreach_op = dynamic_cast<Foreach *>(empty_result->input_.get());
  ASSERT_NE(foreach_op, nullptr) << "Should have Foreach operator";

  auto *set_property = dynamic_cast<SetProperty *>(foreach_op->update_clauses_.get());
  ASSERT_NE(set_property, nullptr) << "Foreach update branch should end with SetProperty";

  auto *rollup = dynamic_cast<RollUpApply *>(set_property->input_.get());
  ASSERT_NE(rollup, nullptr) << "RollUpApply must sit between CreateNode and SetProperty; without the per-clause "
                                "drain the comprehension is never planned at all";

  // The comprehension must expand from the just-created `q`, not re-scan, and must read View::NEW - `q` does not
  // exist under View::OLD, which surfaces as "Trying to get relationships from a node that doesn't exist".
  auto *branch_produce = dynamic_cast<Produce *>(rollup->list_collection_branch_.get());
  ASSERT_NE(branch_produce, nullptr) << "Comprehension branch should end with Produce";
  auto *expand = dynamic_cast<Expand *>(branch_produce->input_.get());
  ASSERT_NE(expand, nullptr) << "Comprehension branch should expand from the bound `q`, not ScanAll";
  EXPECT_NE(dynamic_cast<Once *>(expand->input_.get()), nullptr)
      << "the expansion must start from the `q` on the frame, not re-scan the graph";
  EXPECT_EQ(expand->common_.existing_node, false);
  EXPECT_EQ(expand->view_, memgraph::storage::View::NEW)
      << "A comprehension planned after a write it depends on must read View::NEW";

  auto *create_node = dynamic_cast<CreateNode *>(rollup->input_.get());
  ASSERT_NE(create_node, nullptr) << "CreateNode should be below the RollUpApply";
}

namespace {

/// Asserts @p rollup's comprehension branch expands from a bound symbol rather than re-scanning: `Once` below the
/// expansion, never merely the presence of one, since an uncorrelated plan has an expansion too.
template <class TExpand>
TExpand *ExpectCorrelatedBranch(RollUpApply *rollup) {
  auto *branch_produce = dynamic_cast<Produce *>(rollup->list_collection_branch_.get());
  EXPECT_NE(branch_produce, nullptr) << "comprehension branch should end with Produce";
  if (!branch_produce) return nullptr;
  auto *expand = dynamic_cast<TExpand *>(branch_produce->input_.get());
  EXPECT_NE(expand, nullptr) << "comprehension branch should expand, not re-scan";
  if (!expand) return nullptr;
  EXPECT_NE(dynamic_cast<Once *>(expand->input_.get()), nullptr)
      << "the expansion must start from the bound symbol on the frame, not a ScanAll";
  return expand;
}

/// Asserts @p rollup's comprehension branch is uncorrelated - it legitimately scans - and that both the scan and the
/// expansion read @p view. `FindOpOfType` rather than a direct cast, so a branch carrying a Filter also matches.
inline void ExpectUncorrelatedBranchReadsView(RollUpApply *rollup, memgraph::storage::View view) {
  auto *expand = FindOpOfType<Expand>(rollup->list_collection_branch_.get());
  ASSERT_NE(expand, nullptr) << "comprehension branch should expand";
  auto *scan_all = dynamic_cast<ScanAll *>(expand->input_.get());
  ASSERT_NE(scan_all, nullptr) << "the comprehension is uncorrelated, so its branch legitimately scans";
  EXPECT_EQ(scan_all->view_, view);
  EXPECT_EQ(expand->view_, view);
}

/// Asserts the plan is `CallProcedure -> RollUpApply -> Filter -> Produce`: a comprehension that reads a YIELD symbol
/// must be spliced above the operator that writes it, and below the WHERE that reads its result. @p why names the
/// position the correlation was read from, since that is what differs between the callers.
inline void ExpectComprehensionAboveCall(memgraph::query::plan::LogicalOperator &plan, std::string_view why) {
  auto *produce = dynamic_cast<Produce *>(&plan);
  ASSERT_NE(produce, nullptr) << "expected Produce at the root";
  auto *filter = dynamic_cast<Filter *>(produce->input_.get());
  ASSERT_NE(filter, nullptr) << "expected the YIELD ... WHERE Filter";
  auto *rollup = dynamic_cast<RollUpApply *>(filter->input_.get());
  ASSERT_NE(rollup, nullptr) << why;
  EXPECT_NE(dynamic_cast<memgraph::query::plan::CallProcedure *>(rollup->input_.get()), nullptr)
      << "the CallProcedure that binds the yielded symbol belongs below the RollUpApply";
}

}  // namespace

TEST_F(TestPlanner, VariableLengthComprehensionAfterWriteFallsBackToViewOld) {
  // Test MATCH (n) SET n.prop = 1 WITH n WHERE [(n)-[*1..2]->(m) | 1] = [] RETURN n
  // The query part has written, so it has reached View::NEW - but `ExpandVariable` can only read View::OLD. `n` comes
  // from the MATCH, so View::OLD does see it and a correct plan exists. Handing the query part's View::NEW straight
  // through rejected the query instead, which is worse than what master answered.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr,
      PATTERN(NODE("n"), EDGE_VARIABLE("anon1", EdgeAtom::Type::DEPTH_FIRST, EdgeAtom::Direction::OUT), NODE("m")),
      nullptr,
      LITERAL(1));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   SET(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(1)),
                                   WITH("n"),
                                   WHERE(EQ(pattern_comp, LIST())),
                                   RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  auto &plan = planner.plan();

  auto *filter = FindOpOfType<Filter>(&plan);
  ASSERT_NE(filter, nullptr) << "the WHERE should still be planned as a Filter";
  auto *rollup = dynamic_cast<RollUpApply *>(filter->input_.get());
  ASSERT_NE(rollup, nullptr) << "RollUpApply belongs directly below the Filter that reads it";

  auto *branch_produce = dynamic_cast<Produce *>(rollup->list_collection_branch_.get());
  ASSERT_NE(branch_produce, nullptr);
  // The discriminator is Once-not-ScanAll below the expansion: an uncorrelated plan also has an ExpandVariable.
  auto *expand = dynamic_cast<ExpandVariable *>(branch_produce->input_.get());
  ASSERT_NE(expand, nullptr) << "the branch should expand the variable-length pattern";
  EXPECT_NE(dynamic_cast<Once *>(expand->input_.get()), nullptr)
      << "the expansion must start from the `n` the WITH projected, not re-scan the graph";
}

TEST_F(TestPlanner, NestedVariableLengthComprehensionReadsViewOldUnderAViewNewParent) {
  // Test MATCH (p) FOREACH (i IN [1] | CREATE (q) SET q.prop = [(q)-->(x) | [(x)-[*1..2]->(y) | 1]])
  // The outer comprehension expands from the just-created `q`, so it needs View::NEW. The nested one holds the
  // variable-length edge and must read View::OLD - its own root `x` is bound by the outer expansion, not by the write.
  // Forwarding the parent's view verbatim handed `ExpandVariable` a View::NEW it cannot service.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");

  auto *nested_comp = PATTERN_COMPREHENSION(
      nullptr,
      PATTERN(NODE("x"), EDGE_VARIABLE("anon2", EdgeAtom::Type::DEPTH_FIRST, EdgeAtom::Direction::OUT), NODE("y")),
      nullptr,
      LITERAL(1));
  auto *outer_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("q"), EDGE("anon1", EdgeAtom::Direction::OUT), NODE("x")), nullptr, nested_comp);
  auto *foreach_clause = FOREACH(NEXPR("i", LIST(LITERAL(1))),
                                 {CREATE(PATTERN(NODE("q"))), SET(PROPERTY_LOOKUP(dba, "q", prop), outer_comp)});
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("p"))), foreach_clause));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *foreach_op = FindOpOfType<Foreach>(&planner.plan());
  ASSERT_NE(foreach_op, nullptr) << "expected a Foreach operator";
  auto *set_property = dynamic_cast<SetProperty *>(foreach_op->update_clauses_.get());
  ASSERT_NE(set_property, nullptr) << "the body should end with SetProperty";
  auto *outer_rollup = dynamic_cast<RollUpApply *>(set_property->input_.get());
  ASSERT_NE(outer_rollup, nullptr) << "the outer comprehension belongs below the SetProperty that reads it";

  auto *outer_branch = dynamic_cast<Produce *>(outer_rollup->list_collection_branch_.get());
  ASSERT_NE(outer_branch, nullptr);
  auto *nested_rollup = dynamic_cast<RollUpApply *>(outer_branch->input_.get());
  ASSERT_NE(nested_rollup, nullptr) << "the nested comprehension is rolled up inside its parent's branch";

  auto *outer_expand = dynamic_cast<Expand *>(nested_rollup->input_.get());
  ASSERT_NE(outer_expand, nullptr) << "the outer expansion sits below the nested RollUpApply";
  EXPECT_EQ(outer_expand->view_, memgraph::storage::View::NEW)
      << "`q` was created in this command, so the parent must read View::NEW";

  auto *nested_branch = dynamic_cast<Produce *>(nested_rollup->list_collection_branch_.get());
  ASSERT_NE(nested_branch, nullptr);
  auto *nested_expand = dynamic_cast<ExpandVariable *>(nested_branch->input_.get());
  ASSERT_NE(nested_expand, nullptr) << "the nested branch should hold the variable-length expansion";
  EXPECT_NE(dynamic_cast<Once *>(nested_expand->input_.get()), nullptr)
      << "the nested expansion must start from the `x` its parent bound";
}

TEST_F(TestPlanner, VariableLengthComprehensionOverANodeAWriteBindsIsRejected) {
  // Test CREATE (a) RETURN [(a)-[*1..2]->(x) | 1]
  // `a` does not exist under View::OLD and `ExpandVariable` cannot read View::NEW, so no plan can serve this. Reject at
  // planning time with a message naming the variable, rather than emit a plan that fails at runtime with
  // "Trying to get relationships from a node that doesn't exist" - or, before that, abort the process.
  FakeDbAccessor dba;

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr,
      PATTERN(NODE("a"), EDGE_VARIABLE("anon1", EdgeAtom::Type::DEPTH_FIRST, EdgeAtom::Direction::OUT), NODE("x")),
      nullptr,
      LITERAL(1));
  auto *query = QUERY(SINGLE_QUERY(CREATE(PATTERN(NODE("a"))), RETURN(pattern_comp, AS("l"))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  try {
    MakePlanner<Planner>(&dba, storage, symbol_table, query);
    FAIL() << "expected the query to be rejected";
  } catch (const memgraph::query::QueryException &e) {
    // Naming the variable is what distinguishes this rejection from the `ExpandVariable` backstop, which cannot say
    // which symbol is at fault. If this ever catches the backstop instead, the routing has regressed.
    EXPECT_THAT(e.what(), ::testing::HasSubstr("'a'")) << "the rejection should name the variable, got: " << e.what();
  }
}

TEST_F(TestPlanner, VariableLengthComprehensionOverAMatchedNodeAWriteReusesIsAccepted) {
  // Test MATCH (a) CREATE (a)-[:R]->(b) RETURN [(a)-[*1..2]->(x) | 1]
  // The positive control for the rejection above, and it has to use `a` *inside* the CREATE pattern: a write clause
  // re-uses the names it does not declare, so collecting its pattern atoms wholesale marks the MATCH's `a` write-bound
  // and rejects a query View::OLD serves perfectly. `CREATE (b)` as a separate pattern would not discriminate.
  FakeDbAccessor dba;

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr,
      PATTERN(NODE("a"), EDGE_VARIABLE("anon1", EdgeAtom::Type::DEPTH_FIRST, EdgeAtom::Direction::OUT), NODE("x")),
      nullptr,
      LITERAL(1));
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("a"))),
                         CREATE(PATTERN(NODE("a"), EDGE("anon2", EdgeAtom::Direction::OUT, {"R"}), NODE("b"))),
                         RETURN(pattern_comp, AS("l"))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *rollup = FindOpOfType<RollUpApply>(&planner.plan());
  ASSERT_NE(rollup, nullptr) << "the comprehension should still be planned";
  auto *branch_produce = dynamic_cast<Produce *>(rollup->list_collection_branch_.get());
  ASSERT_NE(branch_produce, nullptr);
  auto *expand = dynamic_cast<ExpandVariable *>(branch_produce->input_.get());
  ASSERT_NE(expand, nullptr) << "the branch should expand the variable-length pattern";
  EXPECT_NE(dynamic_cast<Once *>(expand->input_.get()), nullptr) << "and stay correlated to the matched `a`";
}

TEST_F(TestPlanner, CorrelatedPatternComprehensionInAggregatingWithOrderBy) {
  // Test MATCH (n) WITH n, count(*) AS c ORDER BY [(n)--(m) | 1] RETURN n
  // The aggregating path discovers ORDER BY comprehensions separately, so the ORDER BY bucket needs its own coverage
  // here: the behave scenario for this shape can only discriminate through Aggregate's unordered group emission.
  FakeDbAccessor dba;

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("n"), EDGE("anon1", EdgeAtom::Direction::BOTH), NODE("m")), nullptr, LITERAL(1));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WITH(IDENT("n"), AS("n"), COUNT(nullptr, false), AS("c"), ORDER_BY(pattern_comp)),
                                   RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  auto &plan = planner.plan();

  auto *order_by = FindOpOfType<OrderBy>(&plan);
  ASSERT_NE(order_by, nullptr) << "expected an OrderBy";
  auto *rollup = dynamic_cast<RollUpApply *>(order_by->input_.get());
  ASSERT_NE(rollup, nullptr) << "the ORDER BY bucket belongs directly below the OrderBy that reads it";
  EXPECT_NE(dynamic_cast<Produce *>(rollup->input_.get()), nullptr) << "and above the WITH's Produce";
  ExpectCorrelatedBranch<Expand>(rollup);
}

TEST_F(TestPlanner, QueryPartSymbolsSurviveASubquery) {
  // Test CREATE (a) CALL { MATCH (z) RETURN count(z) AS c } RETURN [(a)-[*1..2]->(m) | 1]
  // A CALL subquery is not a query-part boundary, so the write and the comprehension are in the same part - but
  // planning the subquery re-enters PlanQueryPart on this same planner. Without the save/restore around
  // `query_part_symbols_`, the subquery's sets replace the caller's, `a` stops looking write-bound, and the rejection
  // silently degrades into a plan that fails at runtime with "Trying to get relationships from a node that doesn't
  // exist".
  FakeDbAccessor dba;

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr,
      PATTERN(NODE("a"), EDGE_VARIABLE("anon1", EdgeAtom::Type::DEPTH_FIRST, EdgeAtom::Direction::OUT), NODE("m")),
      nullptr,
      LITERAL(1));
  auto *subquery = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("z"))), RETURN(COUNT(IDENT("z"), false), AS("c"))));
  auto *query = QUERY(SINGLE_QUERY(
      CREATE(PATTERN(NODE("a"))), CALL_SUBQUERY(subquery), RETURN(pattern_comp, AS("l"), IDENT("c"), AS("c"))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  try {
    MakePlanner<Planner>(&dba, storage, symbol_table, query);
    FAIL() << "expected the query to be rejected";
  } catch (const memgraph::query::QueryException &e) {
    EXPECT_THAT(e.what(), ::testing::HasSubstr("'a'")) << "the caller's write-bound symbols must survive the subquery";
  }
}

TEST_F(TestPlanner, MergeOnMatchPlansAVariableLengthComprehensionWithViewOld) {
  // Test MERGE (a) ON MATCH SET a.prop = [(a)-[*1..2]->(x) | 1]
  // ON MATCH runs only when the pattern was found, so View::OLD does see `a` and the comprehension is plannable.
  // Treating every MERGE symbol as write-bound rejected this outright.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr,
      PATTERN(NODE("a"), EDGE_VARIABLE("anon1", EdgeAtom::Type::DEPTH_FIRST, EdgeAtom::Direction::OUT), NODE("x")),
      nullptr,
      LITERAL(1));
  auto *query =
      QUERY(SINGLE_QUERY(MERGE(PATTERN(NODE("a")), ON_MATCH(SET(PROPERTY_LOOKUP(dba, "a", prop), pattern_comp)))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *merge = FindOpOfType<Merge>(&planner.plan());
  ASSERT_NE(merge, nullptr);
  auto *set_property = dynamic_cast<SetProperty *>(merge->merge_match_.get());
  ASSERT_NE(set_property, nullptr) << "the match branch should end with SetProperty";
  auto *rollup = dynamic_cast<RollUpApply *>(set_property->input_.get());
  ASSERT_NE(rollup, nullptr) << "the comprehension belongs inside the ON MATCH branch";
  ExpectCorrelatedBranch<ExpandVariable>(rollup);
}

TEST_F(TestPlanner, MergeOnMatchAfterAWriteStillRejectsAVariableLengthComprehension) {
  // Test CREATE (x) MERGE (b) ON MATCH SET b.prop = [(b)-[*1..2]->(m) | 1]
  // MERGE's match branch reads View::NEW, so with a write earlier in the query part it can match a node that write
  // created - which View::OLD cannot see. Narrowing unconditionally turned the rejection into a runtime failure.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr,
      PATTERN(NODE("b"), EDGE_VARIABLE("anon1", EdgeAtom::Type::DEPTH_FIRST, EdgeAtom::Direction::OUT), NODE("m")),
      nullptr,
      LITERAL(1));
  auto *query =
      QUERY(SINGLE_QUERY(CREATE(PATTERN(NODE("x"))),
                         MERGE(PATTERN(NODE("b")), ON_MATCH(SET(PROPERTY_LOOKUP(dba, "b", prop), pattern_comp)))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  try {
    MakePlanner<Planner>(&dba, storage, symbol_table, query);
    FAIL() << "expected the query to be rejected";
  } catch (const memgraph::query::QueryException &e) {
    EXPECT_THAT(e.what(), ::testing::HasSubstr("'b'"));
  }
}

TEST_F(TestPlanner, MergeRestoresTheWriteBoundSymbolsItNarrowed) {
  // Test MERGE (b) ON MATCH SET b.prop = 1 RETURN [(b)-[*1..2]->(m) | 1]
  // The ON MATCH narrowing is scoped to that branch. If it leaked, `b` would no longer look write-bound and the
  // RETURN's comprehension would be planned instead of rejected.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr,
      PATTERN(NODE("b"), EDGE_VARIABLE("anon1", EdgeAtom::Type::DEPTH_FIRST, EdgeAtom::Direction::OUT), NODE("m")),
      nullptr,
      LITERAL(1));
  auto *query =
      QUERY(SINGLE_QUERY(MERGE(PATTERN(NODE("b")), ON_MATCH(SET(PROPERTY_LOOKUP(dba, "b", prop), LITERAL(1)))),
                         RETURN(pattern_comp, AS("l"))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  try {
    MakePlanner<Planner>(&dba, storage, symbol_table, query);
    FAIL() << "expected the query to be rejected";
  } catch (const memgraph::query::QueryException &e) {
    EXPECT_THAT(e.what(), ::testing::HasSubstr("'b'"));
  }
}

TEST_F(TestPlanner, PatternComprehensionInMergeOnCreateIsPlannedInsideBranch) {
  // Test MERGE (q) ON CREATE SET q.prop = [(q)-->() | 1]
  // `q` is bound by the MERGE pattern, and the SET runs inside the Merge's create branch, so the comprehension must
  // be spliced into that branch - between CreateNode and SetProperty. Splicing it onto the chain the MERGE sits on
  // would leave the frame slot unwritten when the SET reads it.
  //
  // Expected create branch (bottom-up): Once -> CreateNode (q) -> RollUpApply -> SetProperty
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("q"), EDGE("anon_edge", EdgeAtom::Direction::OUT), NODE("anon_node")), nullptr, LITERAL(1));

  auto *query =
      QUERY(SINGLE_QUERY(MERGE(PATTERN(NODE("q")), ON_CREATE(SET(PROPERTY_LOOKUP(dba, "q", prop), pattern_comp)))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *merge = FindOpOfType<Merge>(&planner.plan());
  ASSERT_NE(merge, nullptr) << "expected a Merge operator";

  auto *set_property = dynamic_cast<SetProperty *>(merge->merge_create_.get());
  ASSERT_NE(set_property, nullptr) << "the create branch should end with SetProperty";

  auto *rollup = dynamic_cast<RollUpApply *>(set_property->input_.get());
  ASSERT_NE(rollup, nullptr) << "RollUpApply must sit inside the create branch, below the SetProperty that reads it";

  auto *branch_produce = dynamic_cast<Produce *>(rollup->list_collection_branch_.get());
  ASSERT_NE(branch_produce, nullptr);
  auto *expand = dynamic_cast<Expand *>(branch_produce->input_.get());
  ASSERT_NE(expand, nullptr) << "the comprehension must expand from the merged `q`, not re-scan";
  EXPECT_NE(dynamic_cast<Once *>(expand->input_.get()), nullptr)
      << "the expansion must start from the just-created `q` on the frame, not a ScanAll";
  EXPECT_EQ(expand->view_, memgraph::storage::View::NEW)
      << "`q` was created in this command, so it is invisible under View::OLD";

  EXPECT_NE(dynamic_cast<CreateNode *>(rollup->input_.get()), nullptr) << "CreateNode belongs below the RollUpApply";
}

TEST_F(TestPlanner, PatternComprehensionInMergeOnMatchCorrelatesToMatchedNode) {
  // Test MERGE (q) ON MATCH SET q.prop = [(q)-->() | 1]
  // ON MATCH binds the pattern into a *copy* of the bound symbol set that the planning context does not share, so the
  // branch's symbols have to be handed to the comprehension planner explicitly. Without that the branch is planned
  // uncorrelated - a ScanAll - and the query silently returns a whole-graph count instead of `q`'s own.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("q"), EDGE("anon_edge", EdgeAtom::Direction::OUT), NODE("anon_node")), nullptr, LITERAL(1));

  auto *query =
      QUERY(SINGLE_QUERY(MERGE(PATTERN(NODE("q")), ON_MATCH(SET(PROPERTY_LOOKUP(dba, "q", prop), pattern_comp)))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *merge = FindOpOfType<Merge>(&planner.plan());
  ASSERT_NE(merge, nullptr) << "expected a Merge operator";

  auto *set_property = dynamic_cast<SetProperty *>(merge->merge_match_.get());
  ASSERT_NE(set_property, nullptr) << "the match branch should end with SetProperty";

  auto *rollup = dynamic_cast<RollUpApply *>(set_property->input_.get());
  ASSERT_NE(rollup, nullptr) << "RollUpApply must sit inside the match branch, below the SetProperty that reads it";

  auto *branch_produce = dynamic_cast<Produce *>(rollup->list_collection_branch_.get());
  ASSERT_NE(branch_produce, nullptr);
  auto *expand = dynamic_cast<Expand *>(branch_produce->input_.get());
  ASSERT_NE(expand, nullptr) << "the comprehension must expand from the matched `q`, not re-scan the whole graph";
  EXPECT_NE(dynamic_cast<Once *>(expand->input_.get()), nullptr)
      << "the expansion must start from the `q` the branch already has on the frame";
}

TEST_F(TestPlanner, PatternComprehensionAfterWriteStaysAboveAccumulate) {
  // Test MATCH (p) SET p.prop = 1 WITH [(p)-[e]->(m) | m] AS lst RETURN lst
  // The comprehension belongs to the WITH, so the drain at the SET must not take it: Accumulate's remember set never
  // holds a comprehension *result* symbol, so a RollUpApply spliced below it hands every replayed row the last input
  // row's list. Origin-clause gating keeps it pending until the WITH plans it, above the Accumulate.
  //
  // Expected chain (bottom-up): Once -> ScanAll (p) -> SetProperty -> Accumulate -> RollUpApply -> Produce -> Produce
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("p"), EDGE("e", EdgeAtom::Direction::OUT), NODE("m")), nullptr, IDENT("m"));

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("p"))),
                                   SET(PROPERTY_LOOKUP(dba, "p", prop), LITERAL(1)),
                                   WITH(NEXPR("lst", pattern_comp)),
                                   RETURN("lst")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *rollup = FindOpOfType<RollUpApply>(&planner.plan());
  ASSERT_NE(rollup, nullptr) << "expected a RollUpApply for the comprehension";
  ASSERT_NE(dynamic_cast<Accumulate *>(rollup->input_.get()), nullptr)
      << "the RollUpApply must sit above the Accumulate; below it the result symbol is frozen at the last input row, "
         "because Accumulate's remember set never holds a comprehension result symbol";
}

TEST_F(TestPlanner, PatternComprehensionInReturnStaysAboveSameClauseCreate) {
  // Test CREATE (x)-[r:R]->(y) RETURN [(a)-[e]->(b) | b] AS lst   (issue #4134)
  // The comprehension belongs to the RETURN, so it must be evaluated after the CREATE it follows - the drain at the
  // CREATE clause used to take it merely because its dependencies happened to be satisfiable, stacking the write
  // above the RollUpApply and counting the graph as it was before the CREATE.
  //
  // Expected chain (bottom-up): Once -> CreateNode -> CreateExpand -> Accumulate -> RollUpApply -> Produce
  FakeDbAccessor dba;

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("a"), EDGE("e", EdgeAtom::Direction::OUT), NODE("b")), nullptr, IDENT("b"));

  auto *query = QUERY(SINGLE_QUERY(CREATE(PATTERN(NODE("x"), EDGE("r", EdgeAtom::Direction::OUT, {"R"}), NODE("y"))),
                                   RETURN(NEXPR("lst", pattern_comp))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *produce = dynamic_cast<Produce *>(&planner.plan());
  ASSERT_NE(produce, nullptr) << "expected Produce at the root";
  auto *rollup = dynamic_cast<RollUpApply *>(produce->input_.get());
  ASSERT_NE(rollup, nullptr) << "the RollUpApply must sit above the CREATE, not below it - the RETURN owns the "
                                "comprehension, so it may not be drained at the CREATE clause";
  auto *accumulate = dynamic_cast<Accumulate *>(rollup->input_.get());
  ASSERT_NE(accumulate, nullptr);
  EXPECT_NE(FindOpOfType<CreateExpand>(accumulate->input_.get()), nullptr) << "the CREATE belongs below";

  // Reading View::OLD above the write would put the operator in the right place and still miss the new rows.
  ExpectUncorrelatedBranchReadsView(rollup, memgraph::storage::View::NEW);
}

TEST_F(TestPlanner, MergeBranchComprehensionOverOuterSymbolStaysInBranch) {
  // Test MATCH (p) MERGE (q) ON CREATE SET q.prop = [(p)-[e]->(m) | m]
  // `p` is already bound, so the pre-GenMerge drain found the comprehension satisfiable and took it onto the main
  // chain - as the Merge's *input*, so the slot was written, but computed before the MERGE created anything, and
  // computed even on rows whose branch never reads it. The branch set is subtracted from the main chain's drain so it
  // reaches the branch instead, after the create. The view is View::NEW either way, so plan shape is what this pins.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("p"), EDGE("e", EdgeAtom::Direction::OUT), NODE("m")), nullptr, IDENT("m"));

  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("p"))),
                         MERGE(PATTERN(NODE("q")), ON_CREATE(SET(PROPERTY_LOOKUP(dba, "q", prop), pattern_comp)))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *merge = FindOpOfType<Merge>(&planner.plan());
  ASSERT_NE(merge, nullptr) << "expected a Merge operator";
  EXPECT_EQ(FindOpOfType<RollUpApply>(merge->input_.get()), nullptr)
      << "the comprehension only the ON CREATE branch reads must not be spliced onto the chain the MERGE sits on";

  auto *set_property = dynamic_cast<SetProperty *>(merge->merge_create_.get());
  ASSERT_NE(set_property, nullptr) << "the create branch should end with SetProperty";
  auto *rollup = dynamic_cast<RollUpApply *>(set_property->input_.get());
  ASSERT_NE(rollup, nullptr) << "RollUpApply belongs inside the create branch, below the SetProperty that reads it";

  // The outer `p`, not the merged `q`: an uncorrelated plan would re-scan the whole graph.
  ExpectCorrelatedBranch<Expand>(rollup);
}

TEST_F(TestPlanner, UncorrelatedPatternComprehensionAfterWriteReadsViewNew) {
  // Test CREATE (x)-[r:R]->(y) SET x.prop = [(a)-[e]->(b) | b]
  // The SET's own comprehension drains at that clause, and must see the CREATE's edge even though it correlates to
  // nothing - the view rule keys off the write history, not off whether the branch reads an outer symbol.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("a"), EDGE("e", EdgeAtom::Direction::OUT), NODE("b")), nullptr, IDENT("b"));

  auto *query = QUERY(SINGLE_QUERY(CREATE(PATTERN(NODE("x"), EDGE("r", EdgeAtom::Direction::OUT, {"R"}), NODE("y"))),
                                   SET(PROPERTY_LOOKUP(dba, "x", prop), pattern_comp)));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *rollup = FindOpOfType<RollUpApply>(&planner.plan());
  ASSERT_NE(rollup, nullptr) << "expected a RollUpApply for the comprehension";
  // The preceding CREATE's rows are only visible under View::NEW.
  ExpectUncorrelatedBranchReadsView(rollup, memgraph::storage::View::NEW);
}

TEST_F(TestPlanner, PatternComprehensionOverYieldedSymbolStaysAboveCallProcedure) {
  // Test CALL proc() YIELD field WHERE size([(a)-[e]->(b) WHERE b.prop = field | b]) > 0 RETURN field
  // The comprehension reads `field`, which the CallProcedure itself binds, so it cannot be spliced below that
  // operator: there the frame slot is unwritten when the branch runs, so the branch filter silently matches nothing. It
  // belongs above the CallProcedure, below the Filter. (With a preceding clause supplying more than one input row the
  // slot is stale from the previous row rather than unwritten - same defect, order-dependent instead of empty.)
  //
  // This correlation is in the comprehension's WHERE. The two tests below cover the other two positions an outer symbol
  // can be read from, which are the ones that were missed.
  //
  // Expected chain (bottom-up): Once -> CallProcedure -> RollUpApply -> Filter -> Produce
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");

  auto *ast_call = storage.template Create<memgraph::query::CallProcedure>();
  ast_call->procedure_name_ = "proc";
  ast_call->result_fields_ = {"field"};
  ast_call->result_identifiers_ = {IDENT("field")};
  auto *pattern_comp = PATTERN_COMPREHENSION(nullptr,
                                             PATTERN(NODE("a"), EDGE("e", EdgeAtom::Direction::OUT), NODE("b")),
                                             WHERE(EQ(PROPERTY_LOOKUP(dba, "b", prop), IDENT("field"))),
                                             IDENT("b"));
  ast_call->where_ = WHERE(GREATER(FN("size", pattern_comp), LITERAL(0)));

  auto *query = QUERY(SINGLE_QUERY(ast_call, RETURN("field")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  ExpectComprehensionAboveCall(planner.plan(),
                               "the RollUpApply must sit between the CallProcedure and the Filter - it reads `field`, "
                               "which the CallProcedure writes, and the Filter reads its result");
}

TEST_F(TestPlanner, PatternComprehensionOverYieldedSymbolInPatternPropertyStaysAboveCallProcedure) {
  // Test CALL proc() YIELD field WHERE size([(a {prop: field})-[e]->(b) | b]) > 0 RETURN field
  // Same defect as the test above, reached from the comprehension's own pattern instead of its WHERE. The two symbol
  // sets the splice decision reads are built from the comprehension's filter and result expression, so a correlation
  // living in a node property map, an edge property map or a variable-length bound was invisible: the RollUpApply went
  // below the CallProcedure and read an unwritten `field`, silently matching nothing. `external_symbols` now takes the
  // pattern's filters in as well.
  FakeDbAccessor dba;

  auto *inner_node = NODE("a");
  std::get<0>(inner_node->properties_)[storage.GetPropertyIx("prop")] = IDENT("field");
  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(inner_node, EDGE("e", EdgeAtom::Direction::OUT), NODE("b")), nullptr, IDENT("b"));

  auto *ast_call = storage.template Create<memgraph::query::CallProcedure>();
  ast_call->procedure_name_ = "proc";
  ast_call->result_fields_ = {"field"};
  ast_call->result_identifiers_ = {IDENT("field")};
  ast_call->where_ = WHERE(GREATER(FN("size", pattern_comp), LITERAL(0)));

  auto *query = QUERY(SINGLE_QUERY(ast_call, RETURN("field")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  ExpectComprehensionAboveCall(planner.plan(),
                               "a correlation in the comprehension's pattern properties must place the RollUpApply "
                               "above the CallProcedure, exactly as one in its WHERE does");
}

TEST_F(TestPlanner, PatternComprehensionOverYieldedSymbolInNestedComprehensionStaysAboveCallProcedure) {
  // Test CALL proc() YIELD field WHERE size([(a)-[e]->(b) | size([(c)-[e2]->(d) WHERE d.prop = field | d])]) > 0 ...
  // The third position: the correlation is in a *nested* comprehension's WHERE. The symbol collector stops at a nested
  // comprehension's pattern and never walks its filter or result expression, so `field` never surfaced on the outer
  // matching and the whole outer+nested pair was spliced below the CallProcedure. The outer matching now unions in each
  // nested matching's own `external_symbols`, which that same computation has already made complete.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");

  auto *nested_comp = PATTERN_COMPREHENSION(nullptr,
                                            PATTERN(NODE("c"), EDGE("e2", EdgeAtom::Direction::OUT), NODE("d")),
                                            WHERE(EQ(PROPERTY_LOOKUP(dba, "d", prop), IDENT("field"))),
                                            IDENT("d"));
  auto *outer_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("a"), EDGE("e", EdgeAtom::Direction::OUT), NODE("b")), nullptr, FN("size", nested_comp));

  auto *ast_call = storage.template Create<memgraph::query::CallProcedure>();
  ast_call->procedure_name_ = "proc";
  ast_call->result_fields_ = {"field"};
  ast_call->result_identifiers_ = {IDENT("field")};
  ast_call->where_ = WHERE(GREATER(FN("size", outer_comp), LITERAL(0)));

  auto *query = QUERY(SINGLE_QUERY(ast_call, RETURN("field")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  ExpectComprehensionAboveCall(planner.plan(),
                               "a correlation reachable only through a nested comprehension must still place the "
                               "outer RollUpApply above the CallProcedure");
}

TEST_F(TestPlanner, PatternComprehensionInCallProcedureArgumentStaysBelow) {
  // Test MATCH (n) CALL proc([(n)-[e]->(m) | m]) YIELD field RETURN field
  // The mirror of the test above: an argument comprehension reads only what is already on the frame, and the procedure
  // evaluates its arguments once per *input* row, so this one must stay below the CallProcedure.
  //
  // Expected chain (bottom-up): Once -> ScanAll (n) -> RollUpApply -> CallProcedure -> Produce
  FakeDbAccessor dba;

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("n"), EDGE("e", EdgeAtom::Direction::OUT), NODE("m")), nullptr, IDENT("m"));
  auto *ast_call = storage.template Create<memgraph::query::CallProcedure>();
  ast_call->procedure_name_ = "proc";
  ast_call->arguments_ = {pattern_comp};
  ast_call->result_fields_ = {"field"};
  ast_call->result_identifiers_ = {IDENT("field")};

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), ast_call, RETURN("field")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *produce = dynamic_cast<Produce *>(&planner.plan());
  ASSERT_NE(produce, nullptr) << "expected Produce at the root";
  auto *call_proc = dynamic_cast<memgraph::query::plan::CallProcedure *>(produce->input_.get());
  ASSERT_NE(call_proc, nullptr) << "expected the CallProcedure below the Produce";
  auto *rollup = dynamic_cast<RollUpApply *>(call_proc->input_.get());
  ASSERT_NE(rollup, nullptr) << "an argument comprehension must be spliced below the CallProcedure that reads it";
  EXPECT_NE(FindOpOfType<ScanAll>(rollup->input_.get()), nullptr) << "the MATCH belongs below";
}

TEST_F(TestPlanner, PatternComprehensionInForeachBodyAfterWriteReadsViewNew) {
  // Test MATCH (p) CREATE (:A)-[r:R]->(:B) FOREACH (i IN [1] | SET p.prop = size([(x)-[e]->(y) WHERE y.prop <> i | y]))
  // The comprehension correlates to the FOREACH variable, so the main-chain drain must refuse it and the body chain
  // takes it. The body must still read View::NEW: a FOREACH is a write clause, and the CREATE before it wrote. Before
  // the body inherited the caller's write history, adding a semantically inert `WHERE y.prop <> i` flipped the view
  // from NEW to OLD.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");

  auto *pattern_comp = PATTERN_COMPREHENSION(nullptr,
                                             PATTERN(NODE("x"), EDGE("e", EdgeAtom::Direction::OUT), NODE("y")),
                                             WHERE(NEQ(PROPERTY_LOOKUP(dba, "y", prop), IDENT("i"))),
                                             IDENT("y"));

  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("p"))),
                         CREATE(PATTERN(NODE("anon_a"), EDGE("r", EdgeAtom::Direction::OUT, {"R"}), NODE("anon_b"))),
                         FOREACH(NEXPR("i", LIST(LITERAL(1))), {SET(PROPERTY_LOOKUP(dba, "p", prop), pattern_comp)})));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *foreach_op = FindOpOfType<memgraph::query::plan::Foreach>(&planner.plan());
  ASSERT_NE(foreach_op, nullptr) << "expected a Foreach operator";
  EXPECT_EQ(FindOpOfType<RollUpApply>(foreach_op->input_.get()), nullptr)
      << "the comprehension correlates to the FOREACH variable, so it must not be drained onto the main chain";

  auto *rollup = FindOpOfType<RollUpApply>(foreach_op->update_clauses_.get());
  ASSERT_NE(rollup, nullptr) << "expected the RollUpApply on the FOREACH body chain";
  // A FOREACH is a write clause and the CREATE before it wrote, so the body reads View::NEW - the correlation in the
  // comprehension's WHERE must not change that. Its branch carries a Filter, which the helper walks past.
  ExpectUncorrelatedBranchReadsView(rollup, memgraph::storage::View::NEW);
}

TEST_F(TestPlanner, PatternComprehensionInMergePatternReadsViewNew) {
  // Test MERGE (n:A {prop: size([()-[]->() | 1])})
  // A MERGE is a write clause, so the comprehension in its own pattern reads View::NEW - on a later row the MERGE's
  // own earlier writes have to be visible, exactly as they are for CREATE. The MERGE used to mark itself a write only
  // *after* its own drain, so this one read View::OLD while the CREATE twin read View::NEW.
  //
  // The pattern atoms are anonymous on purpose: `UsedSymbolsCollector` collects only *user-declared* identifiers from
  // inside a comprehension, so a user-declared one would land in the property filter's used_symbols, never become
  // bound, and the query would fail in filter generation before reaching the drain.
  FakeDbAccessor dba;

  auto *pattern_comp = PATTERN_COMPREHENSION(nullptr,
                                             PATTERN(NODE("anon_a", std::nullopt, false),
                                                     EDGE("anon_e", EdgeAtom::Direction::OUT, {}, false),
                                                     NODE("anon_b", std::nullopt, false)),
                                             nullptr,
                                             LITERAL(1));

  auto *node_n = NODE("n", "A");
  std::get<0>(node_n->properties_)[storage.GetPropertyIx("prop")] = pattern_comp;

  auto *query = QUERY(SINGLE_QUERY(MERGE(PATTERN(node_n))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *rollup = FindOpOfType<RollUpApply>(&planner.plan());
  ASSERT_NE(rollup, nullptr) << "expected a RollUpApply for the comprehension in the MERGE pattern";
  // The MERGE is a write clause, so a comprehension in its own pattern reads View::NEW.
  ExpectUncorrelatedBranchReadsView(rollup, memgraph::storage::View::NEW);
}

TEST_F(TestPlanner, MergeBranchComprehensionInForeachBodyStaysInBranch) {
  // Test MATCH (p) FOREACH (i IN [1] | MERGE (q) ON CREATE SET q.prop = [(p)-[e]->(m) | m])
  // The nested MERGE's branch set is subtracted from the FOREACH's own drain too, so the comprehension reaches the
  // create branch that reads it instead of being hoisted out of the loop. Only a top-level MERGE used to subtract.
  FakeDbAccessor dba;
  auto prop = dba.Property("prop");

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("p"), EDGE("e", EdgeAtom::Direction::OUT), NODE("m")), nullptr, IDENT("m"));

  auto *query = QUERY(SINGLE_QUERY(
      MATCH(PATTERN(NODE("p"))),
      FOREACH(NEXPR("i", LIST(LITERAL(1))),
              {MERGE(PATTERN(NODE("q")), ON_CREATE(SET(PROPERTY_LOOKUP(dba, "q", prop), pattern_comp)))})));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *foreach_op = FindOpOfType<memgraph::query::plan::Foreach>(&planner.plan());
  ASSERT_NE(foreach_op, nullptr) << "expected a Foreach operator";
  EXPECT_EQ(FindOpOfType<RollUpApply>(foreach_op->input_.get()), nullptr)
      << "the comprehension only the nested ON CREATE reads must not be hoisted onto the main chain";

  auto *merge = FindOpOfType<Merge>(foreach_op->update_clauses_.get());
  ASSERT_NE(merge, nullptr) << "expected the nested Merge on the FOREACH body chain";
  EXPECT_EQ(FindOpOfType<RollUpApply>(merge->input_.get()), nullptr)
      << "nor onto the body chain the nested Merge sits on";
  auto *set_property = dynamic_cast<SetProperty *>(merge->merge_create_.get());
  ASSERT_NE(set_property, nullptr) << "the create branch should end with SetProperty";
  EXPECT_NE(dynamic_cast<RollUpApply *>(set_property->input_.get()), nullptr)
      << "RollUpApply belongs inside the create branch, below the SetProperty that reads it";
}

TEST_F(TestPlanner, PatternComprehensionInsideCountAggregate) {
  // Test MATCH (n) RETURN count([(n)-[e]->(m) | m]) AS c
  // The pattern comprehension is inside count(), so RollUpApply must come BEFORE Aggregate.
  //
  // Expected plan structure (bottom-up):
  //   Produce {c}
  //   Aggregate {COUNT-1} {}  -- no group-by
  //   RollUpApply
  //   |\
  //   | Produce {anon_result}
  //   | Expand (n)-[e]->(m)
  //   | Once
  //   ScanAll (n)
  //   Once

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("n"), EDGE("e", EdgeAtom::Direction::OUT), NODE("m")), nullptr, IDENT("m"));

  auto *count_expr = COUNT(pattern_comp, false);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(count_expr, AS("c"))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  FakeDbAccessor dba;
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  // Verify plan structure: Produce -> Aggregate -> RollUpApply -> ScanAll
  auto &plan = planner.plan();
  auto *produce = dynamic_cast<Produce *>(&plan);
  ASSERT_NE(produce, nullptr) << "Root should be Produce";

  auto *aggregate = dynamic_cast<Aggregate *>(produce->input_.get());
  ASSERT_NE(aggregate, nullptr) << "Should have Aggregate operator";

  auto *rollup = dynamic_cast<RollUpApply *>(aggregate->input_.get());
  ASSERT_NE(rollup, nullptr) << "RollUpApply should come BEFORE Aggregate when PC is inside aggregate expression";

  auto *scan = dynamic_cast<ScanAll *>(rollup->input_.get());
  ASSERT_NE(scan, nullptr) << "Input to RollUpApply should be ScanAll";
}

TEST_F(TestPlanner, PatternComprehensionInsideSumSizeAggregate) {
  // Test MATCH (n) RETURN sum(size([(n)-[e]->(m) | 1])) AS total
  // The pattern comprehension is inside sum(size(...)), so RollUpApply must come BEFORE Aggregate.

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("n"), EDGE("e", EdgeAtom::Direction::OUT), NODE("m")), nullptr, LITERAL(1));

  auto *size_expr = FN("size", pattern_comp);
  auto *sum_expr = SUM(size_expr, false);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(sum_expr, AS("total"))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  FakeDbAccessor dba;
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  // Verify plan structure: Produce -> Aggregate -> RollUpApply -> ScanAll
  auto &plan = planner.plan();
  auto *produce = dynamic_cast<Produce *>(&plan);
  ASSERT_NE(produce, nullptr) << "Root should be Produce";

  auto *aggregate = dynamic_cast<Aggregate *>(produce->input_.get());
  ASSERT_NE(aggregate, nullptr) << "Should have Aggregate operator";

  auto *rollup = dynamic_cast<RollUpApply *>(aggregate->input_.get());
  ASSERT_NE(rollup, nullptr) << "RollUpApply should come BEFORE Aggregate when PC is inside aggregate expression";
}

TEST_F(TestPlanner, PatternComprehensionNotInsideAggregate) {
  // Test MATCH (n) RETURN [(n)-[e]->(m) | m] AS items, count(*) AS c
  // The pattern comprehension is NOT inside an aggregate, but there is an aggregation.
  // RollUpApply should still come BEFORE Aggregate because PC references 'n' which
  // won't exist after aggregation.

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("n"), EDGE("e", EdgeAtom::Direction::OUT), NODE("m")), nullptr, IDENT("m"));

  auto *count_star = COUNT(nullptr, false);  // COUNT(*)
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(pattern_comp, AS("items"), count_star, AS("c"))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  FakeDbAccessor dba;
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  // Verify plan structure: Produce -> Aggregate -> RollUpApply -> ScanAll
  auto &plan = planner.plan();
  auto *produce = dynamic_cast<Produce *>(&plan);
  ASSERT_NE(produce, nullptr) << "Root should be Produce";

  auto *aggregate = dynamic_cast<Aggregate *>(produce->input_.get());
  ASSERT_NE(aggregate, nullptr) << "Should have Aggregate operator";

  auto *rollup = dynamic_cast<RollUpApply *>(aggregate->input_.get());
  ASSERT_NE(rollup, nullptr)
      << "RollUpApply should come BEFORE Aggregate when PC references symbols consumed by aggregation";
}

TEST_F(TestPlanner, PatternComprehensionNoExternalRefsStillGoesBeforeAggregate) {
  // Test MATCH (n) RETURN count(*) AS c, [()--() | 1] AS edges
  // Even though the pattern comprehension has no external references,
  // it still goes BEFORE Aggregate for correctness (all PCs go before aggregate).

  auto *pattern_comp = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("anon1"), EDGE("anon2", EdgeAtom::Direction::BOTH), NODE("anon3")), nullptr, LITERAL(1));

  auto *count_star = COUNT(nullptr, false);  // COUNT(*)
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(count_star, AS("c"), pattern_comp, AS("edges"))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  FakeDbAccessor dba;
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  // Verify plan structure: Produce -> Aggregate -> RollUpApply -> ScanAll
  // RollUpApply comes BEFORE Aggregate (all PCs go before aggregate when aggregations exist)
  auto &plan = planner.plan();
  auto *produce = dynamic_cast<Produce *>(&plan);
  ASSERT_NE(produce, nullptr) << "Root should be Produce";

  auto *aggregate = dynamic_cast<Aggregate *>(produce->input_.get());
  ASSERT_NE(aggregate, nullptr) << "Aggregate should be directly under Produce";

  auto *rollup = dynamic_cast<RollUpApply *>(aggregate->input_.get());
  ASSERT_NE(rollup, nullptr) << "RollUpApply should come BEFORE Aggregate";
}

// Test that composite index is preferred over single-property indices when filtering on multiple properties
// This tests the fix for issue where "less composite" was incorrectly preferred over higher filter coverage
TEST_F(TestPlanner, PreferCompositeIndexOverSinglePropertyIndex) {
  // Test MATCH (n :label) WHERE n.prop1 = 1 AND n.prop2 = 2 RETURN n
  // With indices on: (prop1), (prop2), and (prop1, prop2)
  // The composite index (prop1, prop2) should be preferred as it covers both filters
  FakeDbAccessor dba;
  auto label = dba.Label("label");
  auto prop1 = PROPERTY_PAIR(dba, "prop1");
  auto prop2 = PROPERTY_PAIR(dba, "prop2");

  // Create single-property indices on prop1 and prop2
  dba.SetIndexCount(label, prop1.second, 100);
  dba.SetIndexCount(label, prop2.second, 100);

  // Create composite index on (prop1, prop2) with same vertex count
  std::vector<ms::PropertyPath> composite_props{ms::PropertyPath{prop1.second}, ms::PropertyPath{prop2.second}};
  dba.SetIndexCount(label, composite_props, 100);

  auto lit_1 = LITERAL(1);
  auto lit_2 = LITERAL(2);
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n", "label"))),
                   WHERE(AND(EQ(PROPERTY_LOOKUP(dba, "n", prop1), lit_1), EQ(PROPERTY_LOOKUP(dba, "n", prop2), lit_2))),
                   RETURN("n")));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  // Composite index should be chosen because it satisfies MORE filters (2 vs 1)
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAllByLabelProperties(
                label, composite_props, std::vector{ExpressionRange::Equal(lit_1), ExpressionRange::Equal(lit_2)}),
            ExpectProduce());
}

/// What a symbol's lookups have to show before a pass of its own pays is arithmetic over counts,
/// so it is answered here rather than through a planned query.
namespace {

using Rewriter = memgraph::query::plan::impl::PropertyLookupRewriter;

/// One property, by how many lookups name it and how many of those every row reaches.
struct Reads {
  size_t lookups;
  size_t on_every_row;
};

auto GatheredWith(std::vector<Reads> const &per_property) -> Rewriter::Gathered {
  auto gathered = Rewriter::Gathered{.symbol = memgraph::query::Symbol{"n", 0, true}, .properties = {}};
  for (auto property = size_t{0}; property < per_property.size(); ++property) {
    auto const index = Rewriter::AstPropertyIndex{
        memgraph::query::PropertyIx{.name = "p" + std::to_string(property), .ix = static_cast<int64_t>(property)}};
    auto const &reads = per_property[property];
    for (auto lookup = size_t{0}; lookup < reads.lookups; ++lookup) gathered.Note(index, lookup < reads.on_every_row);
  }
  return gathered;
}

}  // namespace

TEST(PrefetchPropertiesDecision, ARepeatedPropertyPaysWhateverTheOperatorKeeps) {
  // One property two lookups name, both of which every row reaches: a pass reads it once and
  // removes the second read.
  EXPECT_TRUE(GatheredWith({{2, 2}}).PropertiesWorthOnePass(Rewriter::ValueUse::kDiscarded).has_value());
  EXPECT_TRUE(GatheredWith({{2, 2}}).PropertiesWorthOnePass(Rewriter::ValueUse::kKept).has_value());
}

TEST(PrefetchPropertiesDecision, OneLookupPaysNeither) {
  EXPECT_FALSE(GatheredWith({{1, 1}}).PropertiesWorthOnePass(Rewriter::ValueUse::kDiscarded).has_value());
  EXPECT_FALSE(GatheredWith({{1, 1}}).PropertiesWorthOnePass(Rewriter::ValueUse::kKept).has_value());
}

TEST(PrefetchPropertiesDecision, TwoPropertiesReadOnceEachPayOnlyAKeptValue) {
  // Two reads either way, so the only thing a pass offers is reading them together, which is worth
  // a slot to an operator that was going to hold the value and not to one that discards it.
  EXPECT_FALSE(GatheredWith({{1, 1}, {1, 1}}).PropertiesWorthOnePass(Rewriter::ValueUse::kDiscarded).has_value());
  EXPECT_TRUE(GatheredWith({{1, 1}, {1, 1}}).PropertiesWorthOnePass(Rewriter::ValueUse::kKept).has_value());

  // A property no row is certain to read is not one a pass may read, so the second property here
  // leaves the first on its own and there is nothing to batch it with.
  EXPECT_FALSE(GatheredWith({{1, 1}, {1, 0}}).PropertiesWorthOnePass(Rewriter::ValueUse::kKept).has_value());
}

TEST(PrefetchPropertiesDecision, NothingGatheredPaysNeither) {
  EXPECT_FALSE(GatheredWith({}).PropertiesWorthOnePass(Rewriter::ValueUse::kDiscarded).has_value());
  EXPECT_FALSE(GatheredWith({}).PropertiesWorthOnePass(Rewriter::ValueUse::kKept).has_value());
}

// Every shape of up to three properties, each read up to three times with every number of those
// reads a row is certain to make, against what a pass would actually save: only a property some
// lookup reads on every row may be read ahead, a record is read once per lookup without a pass and
// once per such property with one, and a slot an operator does not keep the value in has to be
// paid for by a read removed.
TEST(PrefetchPropertiesDecision, PaysWhenAReadIsRemovedOrAKeptValueSharesAPass) {
  auto variants = std::vector<Reads>{};
  for (auto lookups = size_t{1}; lookups <= 3; ++lookups) {
    for (auto on_every_row = size_t{0}; on_every_row <= lookups; ++on_every_row) {
      variants.push_back(Reads{.lookups = lookups, .on_every_row = on_every_row});
    }
  }

  auto shapes = std::vector<std::vector<Reads>>{{}};
  for (auto properties = size_t{1}; properties <= 3; ++properties) {
    auto grown = std::vector<std::vector<Reads>>{};
    for (auto const &shape : shapes) {
      if (shape.size() != properties - 1) continue;
      for (auto const &variant : variants) {
        auto next = shape;
        next.push_back(variant);
        grown.push_back(next);
      }
    }
    shapes.insert(shapes.end(), grown.begin(), grown.end());
  }
  ASSERT_EQ(shapes.size(), 1U + 9U + 81U + 729U);

  for (auto const &shape : shapes) {
    auto readable = std::vector<size_t>{};
    auto removed = size_t{0};
    for (auto property = size_t{0}; property < shape.size(); ++property) {
      if (shape[property].on_every_row == 0) continue;
      readable.push_back(property);
      removed += shape[property].lookups - 1;
    }

    auto const gathered = GatheredWith(shape);
    auto const discarded = gathered.PropertiesWorthOnePass(Rewriter::ValueUse::kDiscarded);
    auto const kept = gathered.PropertiesWorthOnePass(Rewriter::ValueUse::kKept);

    EXPECT_EQ(discarded.has_value(), removed >= 1) << "a discarded value pays for its slot only with a read removed";
    EXPECT_EQ(kept.has_value(), removed >= 1 || readable.size() >= 2) << "a kept value was going to a slot anyway";

    // What a pass is given to read is what a row is certain to ask for, and nothing else.
    for (auto const &pass : {discarded, kept}) {
      if (!pass) continue;
      auto read_ahead = std::vector<size_t>{};
      for (auto const &property : pass->properties) read_ahead.push_back(property.Position());
      EXPECT_EQ(read_ahead, readable);
    }
  }
}

TEST_F(TestPlanner, PrefetchPropertiesDisabledByFlag) {
  PrefetchPropertiesFlagGuard guard{false};
  FakeDbAccessor dba;
  auto prop_a = PROPERTY_PAIR(dba, "a");
  auto prop_b = PROPERTY_PAIR(dba, "b");
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                   RETURN(PROPERTY_LOOKUP(dba, "n", prop_a), AS("a"), PROPERTY_LOOKUP(dba, "n", prop_b), AS("b"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectProduce());
}

TEST_F(TestPlanner, PrefetchPropertiesTwoLookupsOnOneSymbol) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto prop_a = PROPERTY_PAIR(dba, "a");
  auto prop_b = PROPERTY_PAIR(dba, "b");
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                   RETURN(PROPERTY_LOOKUP(dba, "n", prop_a), AS("a"), PROPERTY_LOOKUP(dba, "n", prop_b), AS("b"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectPrefetchProperties("n", 2), ExpectProduce());
}

// A clause projecting the node carries forward what it was known to hold, so the projection above
// still reads properties of one record and earns a pass. The pass below cannot serve it: the clause
// binds a new symbol, and a slot is held under the symbol whose record filled it.
TEST_F(TestPlanner, PrefetchPropertiesAProjectionAboveAProjectedNode) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto first = PROPERTY_PAIR(dba, "a");
  auto second = PROPERTY_PAIR(dba, "b");
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                   WITH("n"),
                   RETURN(PROPERTY_LOOKUP(dba, "n", first), AS("x"), PROPERTY_LOOKUP(dba, "n", second), AS("y"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectProduce(),
            ExpectPrefetchProperties("n", 2),
            ExpectProduce());
}

TEST_F(TestPlanner, PrefetchPropertiesSingleLookupDoesNotFire) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto prop_a = PROPERTY_PAIR(dba, "a");
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(PROPERTY_LOOKUP(dba, "n", prop_a), AS("a"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectProduce());
}

// The group holds one property however many lookups asked for it.
TEST_F(TestPlanner, PrefetchPropertiesAProjectionReadingOnePropertyTwice) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto prop_a = PROPERTY_PAIR(dba, "a");
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                   RETURN(PROPERTY_LOOKUP(dba, "n", prop_a), AS("x"), PROPERTY_LOOKUP(dba, "n", prop_a), AS("y"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectPrefetchProperties("n", 1), ExpectProduce());
}

// As above where a repeat sits beside a distinct property: the pass reads two properties, not the
// three lookups that asked for them.
TEST_F(TestPlanner, PrefetchPropertiesReadsEachDistinctPropertyOnce) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto prop_a = PROPERTY_PAIR(dba, "a");
  auto prop_b = PROPERTY_PAIR(dba, "b");
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   RETURN(PROPERTY_LOOKUP(dba, "n", prop_a),
                                          AS("x"),
                                          PROPERTY_LOOKUP(dba, "n", prop_a),
                                          AS("y"),
                                          PROPERTY_LOOKUP(dba, "n", prop_b),
                                          AS("z"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectPrefetchProperties("n", 2), ExpectProduce());
}

// A rewritten expression needs a copy of its own, because the candidate plans for one query share
// the expressions they were planned from. One the rewrite leaves alone needs none, and copying it
// would duplicate everything it holds, down to a whole subquery.
TEST_F(TestPlanner, PrefetchPropertiesCopiesOnlyWhatItRewrites) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto prop_a = PROPERTY_PAIR(dba, "a");
  auto prop_b = PROPERTY_PAIR(dba, "b");
  auto *as_x = NEXPR("x", PROPERTY_LOOKUP(dba, "n", prop_a));
  auto *as_y = NEXPR("y", PROPERTY_LOOKUP(dba, "n", prop_b));
  auto *as_z = NEXPR("z", LITERAL(1));
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(as_x, as_y, as_z)));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  auto *produce = FindOpOfType<memgraph::query::plan::Produce>(&planner.plan());
  ASSERT_NE(produce, nullptr);
  auto const &projected = produce->named_expressions_;
  auto holds = [&](auto *expression) { return std::ranges::find(projected, expression) != projected.end(); };
  EXPECT_TRUE(holds(as_z)) << "an expression with no rewritten lookup was copied anyway";
  EXPECT_FALSE(holds(as_x)) << "a rewritten expression must not be the one the other plans share";
}

// Every candidate plan the variable-start planner considers is rewritten, and they all share the
// one symbol table that sizes a frame. The slots a pass writes belong to whichever plan is chosen,
// so weighing more candidates must not widen the frame.
// Candidate plans for one query are weighed and all but one thrown away, and the expressions they
// were planned from are shared. Two that rewrite one expression the same way hold one rewrite of
// it, so weighing more candidates does not copy the expression again.
// Candidates for one query reach a symbol's properties differently: where an expansion stands
// between a predicate's pass and the projection, the projection reads the record and takes a pass
// of its own, and where it does not, the projection reads the slot that pass filled. The two
// rewrite one expression into different slots, so a rewrite one candidate made is the wrong answer
// for the other, and a plan would read a slot nothing in it fills.
TEST_F(TestPlanner, PrefetchPropertiesACandidateReadsOnlyTheSlotsItFills) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto prop_a = PROPERTY_PAIR(dba, "a");
  auto prop_b = PROPERTY_PAIR(dba, "b");
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"))),
                                   WHERE(AND(GREATER(PROPERTY_LOOKUP(dba, "n", prop_a), LITERAL(0)),
                                             LESS(PROPERTY_LOOKUP(dba, "n", prop_a), LITERAL(9)))),
                                   RETURN(ADD(PROPERTY_LOOKUP(dba, "n", prop_a), PROPERTY_LOOKUP(dba, "n", prop_a)),
                                          AS("x"),
                                          PROPERTY_LOOKUP(dba, "m", prop_b),
                                          AS("y"))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto context = MakePlanningContext(&storage, &symbol_table, query, &dba);
  auto query_parts = CollectQueryParts(symbol_table, storage, query, false);
  memgraph::query::Parameters parameters;
  PostProcessor post_processor{parameters, std::vector<memgraph::query::IndexHint>{}, &dba};

  auto candidates = 0;
  for (auto plan : MakeLogicalPlanForSingleQuery<VariableStartPlanner>(query_parts, &context)) {
    if (!plan) continue;
    auto rewritten = post_processor.Rewrite(std::move(plan), &context);
    ++candidates;

    auto *produce = dynamic_cast<Produce *>(rewritten.get());
    if (produce == nullptr) continue;

    auto const written = produce->input()->ModifiedSymbols(symbol_table);
    memgraph::query::plan::UsedSymbolsCollector collector(symbol_table);
    for (auto *named_expression : produce->named_expressions_) named_expression->Accept(collector);

    for (auto const &read : collector.symbols_) {
      EXPECT_TRUE(std::ranges::find(written, read) != written.end())
          << "the projection reads " << read.name() << ", which nothing below it writes";
    }
  }

  ASSERT_GT(candidates, 1) << "the pattern must offer the planner a choice for this to prove anything";
}

TEST_F(TestPlanner, PrefetchPropertiesRewritesAnExpressionOncePerQuery) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto prop = PROPERTY_PAIR(dba, "a");
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"), EDGE("s"), NODE("o"))),
                         RETURN(ADD(PROPERTY_LOOKUP(dba, "n", prop), PROPERTY_LOOKUP(dba, "n", prop)), AS("x"))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto context = MakePlanningContext(&storage, &symbol_table, query, &dba);
  auto query_parts = CollectQueryParts(symbol_table, storage, query, false);
  memgraph::query::Parameters parameters;
  PostProcessor post_processor{parameters, std::vector<memgraph::query::IndexHint>{}, &dba};

  auto rewritten = std::vector<std::unique_ptr<memgraph::query::plan::LogicalOperator>>{};
  for (auto plan : MakeLogicalPlanForSingleQuery<VariableStartPlanner>(query_parts, &context)) {
    if (!plan) continue;
    rewritten.push_back(post_processor.Rewrite(std::move(plan), &context));
  }

  ASSERT_GT(rewritten.size(), 1U) << "the pattern must offer the planner a choice for this to prove anything";

  auto projected = std::vector<memgraph::query::NamedExpression *>{};
  for (auto const &plan : rewritten) {
    auto *produce = dynamic_cast<Produce *>(plan.get());
    ASSERT_NE(produce, nullptr) << "expected the projection at the root of every candidate";
    ASSERT_EQ(produce->named_expressions_.size(), 1U);
    projected.push_back(produce->named_expressions_[0]);
  }

  for (auto *named_expression : projected) {
    EXPECT_EQ(named_expression, projected.front()) << "a candidate rewrote the expression again";
  }

  // Sharing one expression proves nothing on its own: were no pass planned, nothing would be
  // copied and every candidate would hold the expression it was planned from. So the expression
  // every candidate shares has to be the rewritten one, reading slots rather than the record.
  auto *shared = dynamic_cast<memgraph::query::AdditionOperator *>(projected.front()->expression_);
  ASSERT_NE(shared, nullptr) << "expected the projection to still be an addition";
  EXPECT_STREQ(shared->expression1_->GetTypeInfo().name, memgraph::query::Identifier::kType.name)
      << "the left operand still reads the record";
  EXPECT_STREQ(shared->expression2_->GetTypeInfo().name, memgraph::query::Identifier::kType.name)
      << "the right operand still reads the record";
}

TEST_F(TestPlanner, PrefetchPropertiesSlotsAreNotPaidForPerCandidatePlan) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto prop_a = PROPERTY_PAIR(dba, "a");
  auto prop_b = PROPERTY_PAIR(dba, "b");
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"), EDGE("s"), NODE("o"))),
                   RETURN(PROPERTY_LOOKUP(dba, "n", prop_a), AS("x"), PROPERTY_LOOKUP(dba, "n", prop_b), AS("y"))));

  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto context = MakePlanningContext(&storage, &symbol_table, query, &dba);
  auto query_parts = CollectQueryParts(symbol_table, storage, query, false);
  memgraph::query::Parameters parameters;
  PostProcessor post_processor{parameters, std::vector<memgraph::query::IndexHint>{}, &dba};

  auto candidates = 0;
  auto width_after_first = int32_t{};
  for (auto plan : MakeLogicalPlanForSingleQuery<VariableStartPlanner>(query_parts, &context)) {
    if (!plan) continue;
    post_processor.Rewrite(std::move(plan), &context);
    if (++candidates == 1) width_after_first = symbol_table.max_position();
  }

  ASSERT_GT(candidates, 1) << "the pattern must offer the planner a choice for this to prove anything";
  EXPECT_EQ(symbol_table.max_position(), width_after_first);
}

TEST_F(TestPlanner, PrefetchPropertiesTwoSymbolsDoNotFire) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto prop_a = PROPERTY_PAIR(dba, "a");
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r"), NODE("m"))),
                   RETURN(PROPERTY_LOOKUP(dba, "n", prop_a), AS("a"), PROPERTY_LOOKUP(dba, "m", prop_a), AS("b"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectExpand(), ExpectProduce());
}

TEST_F(TestPlanner, PrefetchPropertiesAnAggregationReadingOnePropertySeveralTimes) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto prop = dba.Property("value");
  auto sum = SUM(PROPERTY_LOOKUP(dba, "n", prop), false);
  auto avg = AVG(PROPERTY_LOOKUP(dba, "n", prop), false);
  auto min = AGG_MIN(PROPERTY_LOOKUP(dba, "n", prop), false);
  auto max = AGG_MAX(PROPERTY_LOOKUP(dba, "n", prop), false);
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(sum, AS("s"), avg, AS("a"), min, AS("lo"), max, AS("hi"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto aggr = ExpectAggregate({sum, avg, min, max}, {});
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectPrefetchProperties("n", 1), aggr, ExpectProduce());

  // What each aggregation reads is checked here rather than through the plan checker, which
  // compares the declared type of the argument and so holds for any expression at all.
  auto const *aggregate = dynamic_cast<Aggregate const *>(planner.plan().input().get());
  ASSERT_NE(aggregate, nullptr) << "expected the aggregation below the projection";
  ASSERT_EQ(aggregate->aggregations_.size(), 4U);
  for (auto const &aggregation : aggregate->aggregations_) {
    EXPECT_STREQ(aggregation.arg1->GetTypeInfo().name, memgraph::query::Identifier::kType.name)
        << "an aggregation still reads the record";
  }
}

TEST_F(TestPlanner, PrefetchPropertiesAnAggregationsDistinctPropertiesEarnNoPass) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto prop_a = dba.Property("a");
  auto prop_b = dba.Property("b");
  auto sum = SUM(PROPERTY_LOOKUP(dba, "n", prop_a), false);
  auto count = COUNT(PROPERTY_LOOKUP(dba, "n", prop_b), false);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(sum, AS("s"), count, AS("c"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto aggr = ExpectAggregate({sum, count}, {});
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), aggr, ExpectProduce());
}

// The property sits in the branches rather than in the condition, which is the part a CASE
// evaluates for every row.
TEST_F(TestPlanner, PrefetchPropertiesAnAggregationsConditionalLookupsEarnNoPass) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto prop = dba.Property("value");
  auto conditional = [&] {
    return storage.template Create<memgraph::query::IfOperator>(
        LESS(LITERAL(1), LITERAL(2)), PROPERTY_LOOKUP(dba, "n", prop), PROPERTY_LOOKUP(dba, "n", prop));
  };
  auto first = SUM(conditional(), false);
  auto second = SUM(conditional(), false);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(first, AS("a"), second, AS("b"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto aggr = ExpectAggregate({first, second}, {});
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), aggr, ExpectProduce());
}

TEST_F(TestPlanner, PrefetchPropertiesAFilterReadingOnePropertyTwice) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto prop = PROPERTY_PAIR(dba, "a");
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WHERE(AND(GREATER(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(0)),
                                             LESS(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(10)))),
                                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(
      planner.plan(), symbol_table, ExpectScanAll(), ExpectPrefetchProperties("n", 1), ExpectFilter(), ExpectProduce());
}

// A pass reads the properties every row asks for and leaves out the one only some rows reach, so
// the lookup behind the short circuit keeps reading the record while the other two read slots.
//
// Both properties the pass reads are named inside the disjunction, one in each operand. A pass that
// declined to look inside one would therefore find a single lookup and be worth nothing, which is
// what makes the pass here evidence that the operand a row always reaches was told apart from the
// one it may not.
TEST_F(TestPlanner, PrefetchPropertiesLeavesOutAPropertyBehindAShortCircuit) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto reached = PROPERTY_PAIR(dba, "a");
  auto also_reached = PROPERTY_PAIR(dba, "b");
  auto behind = PROPERTY_PAIR(dba, "c");
  auto *query = QUERY(
      SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                   RETURN(PROPERTY_LOOKUP(dba, "n", also_reached),
                          AS("y"),
                          OR(LESS(PROPERTY_LOOKUP(dba, "n", reached), LITERAL(0)), PROPERTY_LOOKUP(dba, "n", behind)),
                          AS("z"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectPrefetchProperties("n", {reached.second, also_reached.second}),
            ExpectProduce());
}

// The filter's pass leaves the property in a slot that every row reaching the projection has
// filled, so the projection reads that slot rather than the record a second time.
TEST_F(TestPlanner, PrefetchPropertiesAProjectionReadsASlotAFilterAlreadyFilled) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto prop = PROPERTY_PAIR(dba, "a");
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                         WHERE(AND(GREATER(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(0)),
                                   LESS(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(10)))),
                         RETURN(ADD(PROPERTY_LOOKUP(dba, "n", prop), PROPERTY_LOOKUP(dba, "n", prop)), AS("x"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(
      planner.plan(), symbol_table, ExpectScanAll(), ExpectPrefetchProperties("n", 1), ExpectFilter(), ExpectProduce());
}

// A property a slot below holds counts towards nothing, so what the projection's own pass reads is
// the other property alone, and the lookup that found a slot still answers from it.
TEST_F(TestPlanner, PrefetchPropertiesAProjectionPassesOverWhatASlotAlreadyHolds) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto filtered = PROPERTY_PAIR(dba, "a");
  auto projected = PROPERTY_PAIR(dba, "b");
  auto *query =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                         WHERE(AND(GREATER(PROPERTY_LOOKUP(dba, "n", filtered), LITERAL(0)),
                                   LESS(PROPERTY_LOOKUP(dba, "n", filtered), LITERAL(10)))),
                         RETURN(PROPERTY_LOOKUP(dba, "n", filtered),
                                AS("x"),
                                ADD(PROPERTY_LOOKUP(dba, "n", projected), PROPERTY_LOOKUP(dba, "n", projected)),
                                AS("y"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectPrefetchProperties("n", 1),
            ExpectFilter(),
            ExpectPrefetchProperties("n", 1),
            ExpectProduce());

  auto *produce = dynamic_cast<Produce *>(&planner.plan());
  ASSERT_NE(produce, nullptr) << "expected the projection at the root";
  ASSERT_EQ(produce->named_expressions_.size(), 2U);
  EXPECT_STREQ(produce->named_expressions_[0]->expression_->GetTypeInfo().name, memgraph::query::Identifier::kType.name)
      << "the lookup a slot below holds still reads the record";
}

// A write names one property, so a slot holding another still holds what a read above the write
// would have found, whichever view each reads at. Nothing in the plan's shape shows it, so what the
// projection reads is the assertion.
TEST_F(TestPlanner, PrefetchPropertiesAProjectionTakesASlotWhenAWriteNamesAnotherProperty) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto filtered = PROPERTY_PAIR(dba, "a");
  auto written = PROPERTY_PAIR(dba, "q");
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WHERE(AND(GREATER(PROPERTY_LOOKUP(dba, "n", filtered), LITERAL(0)),
                                             LESS(PROPERTY_LOOKUP(dba, "n", filtered), LITERAL(10)))),
                                   WITH("n", AS("n"), PROPERTY_LOOKUP(dba, "n", filtered), AS("x")),
                                   SET(PROPERTY_LOOKUP(dba, "n", written), LITERAL(1)),
                                   RETURN("x")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);

  // The projection that reads the property is the one the write stands above.
  auto *write = FindOpOfType<SetProperty>(&planner.plan());
  ASSERT_NE(write, nullptr) << "expected the write";
  auto *projection = dynamic_cast<Produce *>(write->input_.get());
  ASSERT_NE(projection, nullptr) << "expected the projection below the write";

  auto const projected =
      std::ranges::find_if(projection->named_expressions_, [](auto const *named) { return named->name_ == "x"; });
  ASSERT_NE(projected, projection->named_expressions_.end());
  EXPECT_STREQ((*projected)->expression_->GetTypeInfo().name, memgraph::query::Identifier::kType.name)
      << "the projection read the record again for a property the write does not name";
}

TEST_F(TestPlanner, PrefetchPropertiesAnAggregationReadsASlotAFilterAlreadyFilled) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto prop = PROPERTY_PAIR(dba, "a");
  auto sum = SUM(PROPERTY_LOOKUP(dba, "n", prop), false);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WHERE(AND(GREATER(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(0)),
                                             LESS(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(10)))),
                                   RETURN(sum, AS("s"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto aggr = ExpectAggregate({sum}, {});
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(),
            symbol_table,
            ExpectScanAll(),
            ExpectPrefetchProperties("n", 1),
            ExpectFilter(),
            aggr,
            ExpectProduce());

  // The plan holds its own copy of what it rewrites, so the aggregation to ask is the planned one.
  auto *aggregate = FindOpOfType<Aggregate>(&planner.plan());
  ASSERT_NE(aggregate, nullptr) << "expected an Aggregate";
  ASSERT_EQ(aggregate->aggregations_.size(), 1U);
  EXPECT_STREQ(aggregate->aggregations_[0].arg1->GetTypeInfo().name, memgraph::query::Identifier::kType.name)
      << "the aggregation still reads the record";
}

// Nothing in the plan's shape shows this saving, so what the projection reads is the assertion.
TEST_F(TestPlanner, PrefetchPropertiesAProjectionReturnsASlotWithoutAPassOfItsOwn) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto prop = PROPERTY_PAIR(dba, "a");
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WHERE(AND(GREATER(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(0)),
                                             LESS(PROPERTY_LOOKUP(dba, "n", prop), LITERAL(10)))),
                                   RETURN(PROPERTY_LOOKUP(dba, "n", prop), AS("x"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(
      planner.plan(), symbol_table, ExpectScanAll(), ExpectPrefetchProperties("n", 1), ExpectFilter(), ExpectProduce());

  auto *produce = dynamic_cast<Produce *>(&planner.plan());
  ASSERT_NE(produce, nullptr) << "expected the projection at the root";
  ASSERT_EQ(produce->named_expressions_.size(), 1U);
  EXPECT_STREQ(produce->named_expressions_[0]->expression_->GetTypeInfo().name, memgraph::query::Identifier::kType.name)
      << "the projection still reads the record";
}

// Two properties earn a projection a pass, counting only the ones every row reads. The second
// here sits behind a short circuit, leaving one for the pass to read and no read for it to remove.
TEST_F(TestPlanner, PrefetchPropertiesAProjectionNeedsTwoPropertiesEveryRowReads) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto reached = PROPERTY_PAIR(dba, "a");
  auto behind = PROPERTY_PAIR(dba, "b");
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   RETURN(PROPERTY_LOOKUP(dba, "n", reached),
                                          AS("x"),
                                          OR(LESS(LITERAL(1), LITERAL(2)), PROPERTY_LOOKUP(dba, "n", behind)),
                                          AS("y"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectProduce());
}

// Two reads either way, so a pass would add a slot and remove nothing.
TEST_F(TestPlanner, PrefetchPropertiesAFiltersDistinctPropertiesEarnNoPass) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto first = PROPERTY_PAIR(dba, "a");
  auto second = PROPERTY_PAIR(dba, "b");
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WHERE(AND(GREATER(PROPERTY_LOOKUP(dba, "n", first), LITERAL(0)),
                                             LESS(PROPERTY_LOOKUP(dba, "n", second), LITERAL(10)))),
                                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectProduce());
}

// Both lookups sit in the second operand of the disjunction, which a row reaches only when the
// first answers false, so neither is a read every row makes.
TEST_F(TestPlanner, PrefetchPropertiesARepeatAFilterMayNotReachEarnsNoPass) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto reached = PROPERTY_PAIR(dba, "a");
  auto repeated = PROPERTY_PAIR(dba, "b");
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WHERE(OR(GREATER(PROPERTY_LOOKUP(dba, "n", reached), LITERAL(0)),
                                            AND(GREATER(PROPERTY_LOOKUP(dba, "n", repeated), LITERAL(1)),
                                                LESS(PROPERTY_LOOKUP(dba, "n", repeated), LITERAL(2))))),
                                   RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectFilter(), ExpectProduce());
}

// A body run once per element runs no times for an empty list, so no lookup inside one is a read
// every row makes.
TEST_F(TestPlanner, PrefetchPropertiesALookupOnlyInsideADeferredBodyEarnsNoPass) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto prop = dba.Property("value");
  // Two lookups of one property, which is what a projection takes a pass for when it can reach them.
  auto repeated = [&] { return ADD(PROPERTY_LOOKUP(dba, "n", prop), PROPERTY_LOOKUP(dba, "n", prop)); };
  auto variable = [&](char const *name) { return storage.template Create<memgraph::query::Identifier>(name); };
  auto one_element = [&] { return LIST(LITERAL(1)); };

  auto deferred = std::vector<memgraph::query::Expression *>{
      REDUCE("acc", LITERAL(0), "x", one_element(), repeated()),
      EXTRACT("x", one_element(), repeated()),
      ALL("x", one_element(), WHERE(EQ(repeated(), LITERAL(1)))),
      SINGLE("x", one_element(), WHERE(EQ(repeated(), LITERAL(1)))),
      storage.template Create<memgraph::query::Any>(variable("x"), one_element(), WHERE(EQ(repeated(), LITERAL(1)))),
      storage.template Create<memgraph::query::None>(variable("x"), one_element(), WHERE(EQ(repeated(), LITERAL(1)))),
      storage.template Create<memgraph::query::ListComprehension>(variable("x"), one_element(), nullptr, repeated()),
      COALESCE(LITERAL(1), repeated()),
      AND(LITERAL(true), EQ(repeated(), LITERAL(1))),
  };

  // Standing on its own the same pair of lookups does earn a pass, so each form below suppresses
  // one rather than being declined for want of anything to save.
  {
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(repeated(), AS("r"))));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectPrefetchProperties("n", 1), ExpectProduce());
  }

  for (auto *expression : deferred) {
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(expression, AS("r"))));
    auto symbol_table = memgraph::query::MakeSymbolTable(query);
    auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
    CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectProduce());
  }
}

// A map collection reaches its key only once the row's value is accepted.
TEST_F(TestPlanner, PrefetchPropertiesAnAggregationsSecondArgumentEarnsNoPass) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto prop = dba.Property("a");
  auto collect_map =
      storage.template Create<memgraph::query::Aggregation>(PROPERTY_LOOKUP(dba, "n", prop),
                                                            PROPERTY_LOOKUP(dba, "n", prop),
                                                            memgraph::query::Aggregation::Op::COLLECT_MAP,
                                                            false);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(collect_map, AS("m"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto aggr = ExpectAggregate({collect_map}, {});
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), aggr, ExpectProduce());
}

// A grouping key is evaluated per input row, as what is aggregated is.
TEST_F(TestPlanner, PrefetchPropertiesAnAggregationReadingItsGroupingKeyAgain) {
  PrefetchPropertiesFlagGuard guard{true};
  FakeDbAccessor dba;
  auto prop = dba.Property("b");
  auto count = COUNT(PROPERTY_LOOKUP(dba, "n", prop), false);
  auto group_by = PROPERTY_LOOKUP(dba, "n", prop);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), RETURN(group_by, AS("k"), count, AS("c"))));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  // This compares the kind of expression rather than which one, so it says only that the key reads
  // a slot. That the answer is unchanged is pinned by the execution tests.
  auto reads_the_pass = IDENT("read_by_the_pass");
  auto aggr = ExpectAggregate({count}, {reads_the_pass});
  auto planner = MakePlanner<Planner>(&dba, storage, symbol_table, query);
  CheckPlan(planner.plan(), symbol_table, ExpectScanAll(), ExpectPrefetchProperties("n", 1), aggr, ExpectProduce());
}

}  // namespace
