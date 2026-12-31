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
#include <variant>

#include "dbms/constants.hpp"
#include "gtest/gtest.h"

// Has to be before the rest of includes because of TRUE redefinition. Antlr
// and krb5 in conflict on CentOS7.
#include "query_plan_common.hpp"
// Do NOT remove this comment because clang-format will reorder includes.
#include "query/exceptions.hpp"
#include "query/frontend/semantic/symbol_generator.hpp"
#include "query/frontend/semantic/symbol_table.hpp"
#include "query/plan/planner.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "typed_value.hpp"
#include "utils/algorithm.hpp"

#include "formatters.hpp"

using namespace memgraph::query::plan;
using memgraph::query::AstStorage;
using Type = memgraph::query::EdgeAtom::Type;
using Direction = memgraph::query::EdgeAtom::Direction;

// Functions for printing resulting rows from a query.
template <class TAccessor>
std::string ToString(const std::vector<TypedValue> &row, const TAccessor &acc) {
  std::ostringstream os;
  memgraph::utils::PrintIterable(os, row, ", ", [&](auto &stream, const auto &item) { stream << ToString(item, acc); });
  return os.str();
}

template <class TAccessor>
std::string ToString(const std::vector<std::vector<TypedValue>> &rows, const TAccessor &acc) {
  std::ostringstream os;
  memgraph::utils::PrintIterable(
      os, rows, "\n", [&](auto &stream, const auto &item) { stream << ToString(item, acc); });
  return os.str();
}

namespace {

template <class TAccessor>
void AssertRows(const std::vector<std::vector<TypedValue>> &datum, std::vector<std::vector<TypedValue>> expected,
                const TAccessor &acc) {
  auto row_equal = [](const auto &row1, const auto &row2) {
    if (row1.size() != row2.size()) {
      return false;
    }
    TypedValue::BoolEqual value_eq;
    auto row1_it = row1.begin();
    for (auto row2_it = row2.begin(); row2_it != row2.end(); ++row1_it, ++row2_it) {
      if (!value_eq(*row1_it, *row2_it)) {
        return false;
      }
    }
    return true;
  };
  ASSERT_TRUE(std::is_permutation(datum.begin(), datum.end(), expected.begin(), expected.end(), row_equal))
      << "Actual rows:" << std::endl
      << ToString(datum, acc) << std::endl
      << "Expected rows:" << std::endl
      << ToString(expected, acc);
};

void CheckPlansProduce(size_t expected_plan_count, memgraph::query::CypherQuery *query, AstStorage &storage,
                       memgraph::query::DbAccessor *dba,
                       std::function<void(const std::vector<std::vector<TypedValue>> &)> check) {
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planning_context = MakePlanningContext(&storage, &symbol_table, query, dba);
  auto query_parts = CollectQueryParts(symbol_table, storage, query, false);
  EXPECT_TRUE(query_parts.query_parts.size() > 0);
  auto plans = MakeLogicalPlanForSingleQuery<VariableStartPlanner>(query_parts, &planning_context);
  EXPECT_EQ(std::distance(plans.begin(), plans.end()), expected_plan_count);
  for (const auto &plan : plans) {
    if (memgraph::query::plan::ValidatePlan(*plan, symbol_table) == memgraph::query::plan::PlanValidity::INVALID) {
      continue;
    }
    auto *produce = dynamic_cast<Produce *>(plan.get());
    ASSERT_TRUE(produce);
    auto context = MakeContext(storage, symbol_table, dba);
    auto results = CollectProduce(*produce, &context);
    check(results);
  }
}

class TestVariableStartPlanner : public testing::Test {
 public:
  memgraph::storage::Config config = memgraph::storage::Config{.salient = {.name = memgraph::dbms::kDefaultDB}};
  std::unique_ptr<memgraph::storage::Storage> db{new memgraph::storage::InMemoryStorage(config)};
  AstStorage storage;

  void TearDown() override {}
};

TEST_F(TestVariableStartPlanner, MatchReturn) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  // Make a graph (v1) -[:r]-> (v2)
  auto v1 = dba.InsertVertex();
  auto v2 = dba.InsertVertex();
  ASSERT_TRUE(dba.InsertEdge(&v1, &v2, dba.NameToEdgeType("r")).has_value());
  dba.AdvanceCommand();
  // Test MATCH (n) -[r]-> (m) RETURN n
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r", Direction::OUT), NODE("m"))), RETURN("n")));
  // We have 3 entities:  `n`, `r` and `m` from which we could start, so expect 3 plans.
  CheckPlansProduce(3, query, storage, &dba, [&](const auto &results) {
    // We expect to produce only a single (v1) node.
    AssertRows(results, {{TypedValue(memgraph::query::VertexAccessor(v1))}}, dba);
  });
}

TEST_F(TestVariableStartPlanner, MatchTripletPatternReturn) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  // Make a graph (v1) -[:r]-> (v2) -[:r]-> (v3)
  auto v1 = dba.InsertVertex();
  auto v2 = dba.InsertVertex();
  auto v3 = dba.InsertVertex();
  ASSERT_TRUE(dba.InsertEdge(&v1, &v2, dba.NameToEdgeType("r")).has_value());
  ASSERT_TRUE(dba.InsertEdge(&v2, &v3, dba.NameToEdgeType("r")).has_value());
  dba.AdvanceCommand();
  {
    // Test `MATCH (n) -[r]-> (m) -[e]-> (l) RETURN n`
    auto *query = QUERY(SINGLE_QUERY(
        MATCH(PATTERN(NODE("n"), EDGE("r", Direction::OUT), NODE("m"), EDGE("e", Direction::OUT), NODE("l"))),
        RETURN("n")));
    // We have 5 entities: `n`, `r`, `m`, `e`, `l` from which we could start.
    CheckPlansProduce(5, query, storage, &dba, [&](const auto &results) {
      // We expect to produce only a single (v1) node.
      AssertRows(results, {{TypedValue(memgraph::query::VertexAccessor(v1))}}, dba);
    });
  }
  {
    // Equivalent to `MATCH (n) -[r]-> (m), (m) -[e]-> (l) RETURN n`.
    auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r", Direction::OUT), NODE("m")),
                                           PATTERN(NODE("m"), EDGE("e", Direction::OUT), NODE("l"))),
                                     RETURN("n")));
    CheckPlansProduce(5, query, storage, &dba, [&](const auto &results) {
      AssertRows(results, {{TypedValue(memgraph::query::VertexAccessor(v1))}}, dba);
    });
  }
}

TEST_F(TestVariableStartPlanner, MatchOptionalMatchReturn) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  // Make a graph (v1) -[:r]-> (v2) -[:r]-> (v3)
  auto v1 = dba.InsertVertex();
  auto v2 = dba.InsertVertex();
  auto v3 = dba.InsertVertex();
  ASSERT_TRUE(dba.InsertEdge(&v1, &v2, dba.NameToEdgeType("r")).has_value());
  ASSERT_TRUE(dba.InsertEdge(&v2, &v3, dba.NameToEdgeType("r")).has_value());
  dba.AdvanceCommand();
  // Test MATCH (n) -[r]-> (m) OPTIONAL MATCH (m) -[e]-> (l) RETURN n, l
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r", Direction::OUT), NODE("m"))),
                                   OPTIONAL_MATCH(PATTERN(NODE("m"), EDGE("e", Direction::OUT), NODE("l"))),
                                   RETURN("n", "l")));
  // We have 3 entities, `n`, `r` and `m` from which we could start the MATCH, and 3
  // entities for OPTIONAL MATCH. This should produce 3 * 3 plans.
  CheckPlansProduce(9, query, storage, &dba, [&](const auto &results) {
    // We expect to produce 2 rows:
    //   * (v1), (v3)
    //   * (v2), null
    AssertRows(results,
               {{TypedValue(memgraph::query::VertexAccessor(v1)), TypedValue(memgraph::query::VertexAccessor(v3))},
                {TypedValue(memgraph::query::VertexAccessor(v2)), TypedValue()}},
               dba);
  });
}

TEST_F(TestVariableStartPlanner, OptionalMatchThenMatchReturn) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  // Graph (v1) -[:r]-> (v2) -[:r]-> (v3)
  auto v1 = dba.InsertVertex();
  auto v2 = dba.InsertVertex();
  auto v3 = dba.InsertVertex();
  ASSERT_TRUE(dba.InsertEdge(&v1, &v2, dba.NameToEdgeType("r")).has_value());
  ASSERT_TRUE(dba.InsertEdge(&v2, &v3, dba.NameToEdgeType("r")).has_value());
  dba.AdvanceCommand();
  // OPTIONAL MATCH (n) -[e]-> (x) MATCH (x) -[r]-> (y) RETURN n, x, y
  auto *query = QUERY(SINGLE_QUERY(OPTIONAL_MATCH(PATTERN(NODE("n"), EDGE("e", Direction::OUT), NODE("x"))),
                                   MATCH(PATTERN(NODE("x"), EDGE("r", Direction::OUT), NODE("y"))),
                                   RETURN("n", "x", "y")));
  // 3 start entities for the OPTIONAL MATCH times 3 for the MATCH. Only (v1)->(v2) has an x that expands on.
  CheckPlansProduce(9, query, storage, &dba, [&](const auto &results) {
    AssertRows(results,
               {{TypedValue(memgraph::query::VertexAccessor(v1)),
                 TypedValue(memgraph::query::VertexAccessor(v2)),
                 TypedValue(memgraph::query::VertexAccessor(v3))}},
               dba);
  });
}

TEST_F(TestVariableStartPlanner, MatchOptionalMatchMergeReturn) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  // Graph (v1) -[:r]-> (v2)
  memgraph::query::VertexAccessor v1(dba.InsertVertex());
  memgraph::query::VertexAccessor v2(dba.InsertVertex());
  auto r_type_name = "r";
  auto r_type = dba.NameToEdgeType(r_type_name);
  ASSERT_TRUE(dba.InsertEdge(&v1, &v2, r_type).has_value());
  dba.AdvanceCommand();
  // Test MATCH (n) -[r]-> (m) OPTIONAL MATCH (m) -[e]-> (l)
  //      MERGE (u) -[q:r]-> (v) RETURN n, m, l, u, v
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r", Direction::OUT), NODE("m"))),
                                   OPTIONAL_MATCH(PATTERN(NODE("m"), EDGE("e", Direction::OUT), NODE("l"))),
                                   MERGE(PATTERN(NODE("u"), EDGE("q", Direction::OUT, {r_type_name}), NODE("v"))),
                                   RETURN("n", "m", "l", "u", "v")));
  // Since MATCH, OPTIONAL MATCH and MERGE each have 3 entities from which we can
  // start, we generate 3 * 3 * 3 plans.
  CheckPlansProduce(27, query, storage, &dba, [&](const auto &results) {
    // We expect to produce a single row: (v1), (v2), null, (v1), (v2)
    AssertRows(results, {{TypedValue(v1), TypedValue(v2), TypedValue(), TypedValue(v1), TypedValue(v2)}}, dba);
  });
}

TEST_F(TestVariableStartPlanner, MatchWithMatchReturn) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  // Graph (v1) -[:r]-> (v2)
  memgraph::query::VertexAccessor v1(dba.InsertVertex());
  memgraph::query::VertexAccessor v2(dba.InsertVertex());
  ASSERT_TRUE(dba.InsertEdge(&v1, &v2, dba.NameToEdgeType("r")).has_value());
  dba.AdvanceCommand();
  // Test MATCH (n) -[r]-> (m) WITH n MATCH (m) -[r]-> (l) RETURN n, m, l
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r", Direction::OUT), NODE("m"))),
                                   WITH("n"),
                                   MATCH(PATTERN(NODE("m"), EDGE("r", Direction::OUT), NODE("l"))),
                                   RETURN("n", "m", "l")));
  // We can start from 3 entities in each match. Since WITH separates query parts,
  // we expect to get 3 plans for each, which totals 3 * 3.
  CheckPlansProduce(9, query, storage, &dba, [&](const auto &results) {
    // We expect to produce a single row: (v1), (v1), (v2)
    AssertRows(results, {{TypedValue(v1), TypedValue(v1), TypedValue(v2)}}, dba);
  });
}

TEST_F(TestVariableStartPlanner, MatchVariableExpand) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  // Graph (v1) -[:r1]-> (v2) -[:r2]-> (v3)
  auto v1 = dba.InsertVertex();
  auto v2 = dba.InsertVertex();
  auto v3 = dba.InsertVertex();
  auto r1 = *dba.InsertEdge(&v1, &v2, dba.NameToEdgeType("r1"));
  auto r2 = *dba.InsertEdge(&v2, &v3, dba.NameToEdgeType("r2"));
  dba.AdvanceCommand();
  // Test MATCH (n) -[r*]-> (m) RETURN r
  auto edge = EDGE_VARIABLE("r", Type::DEPTH_FIRST, Direction::OUT);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), edge, NODE("m"))), RETURN("r")));
  // We expect to get a single column with the following rows:
  TypedValue r1_list(std::vector<TypedValue>{TypedValue(r1)});  // [r1]
  TypedValue r2_list(std::vector<TypedValue>{TypedValue(r2)});  // [r2]
  // [r1, r2]
  TypedValue r1_r2_list(std::vector<TypedValue>{TypedValue(r1), TypedValue(r2)});
  CheckPlansProduce(3, query, storage, &dba, [&](const auto &results) {
    AssertRows(results, {{r1_list}, {r2_list}, {r1_r2_list}}, dba);
  });
}

TEST_F(TestVariableStartPlanner, MatchVariableExpandReferenceNode) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  auto id = dba.NameToProperty("id");
  // Graph (v1 {id:1}) -[:r1]-> (v2 {id: 2}) -[:r2]-> (v3 {id: 3})
  auto v1 = dba.InsertVertex();
  ASSERT_TRUE(v1.SetProperty(id, memgraph::storage::PropertyValue(1)).has_value());
  auto v2 = dba.InsertVertex();
  ASSERT_TRUE(v2.SetProperty(id, memgraph::storage::PropertyValue(2)).has_value());
  auto v3 = dba.InsertVertex();
  ASSERT_TRUE(v3.SetProperty(id, memgraph::storage::PropertyValue(3)).has_value());
  auto r1 = *dba.InsertEdge(&v1, &v2, dba.NameToEdgeType("r1"));
  auto r2 = *dba.InsertEdge(&v2, &v3, dba.NameToEdgeType("r2"));
  dba.AdvanceCommand();
  // Test MATCH (n) -[r*..n.id]-> (m) RETURN r
  auto edge = EDGE_VARIABLE("r", Type::DEPTH_FIRST, Direction::OUT);
  edge->upper_bound_ = PROPERTY_LOOKUP(dba, "n", id);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), edge, NODE("m"))), RETURN("r")));
  // We expect to get a single column with the following rows:
  // [r1] (v1 -[*..1]-> v2)
  TypedValue r1_list(std::vector<TypedValue>{TypedValue(r1)});
  // [r2] (v2 -[*..2]-> v3)
  TypedValue r2_list(std::vector<TypedValue>{TypedValue(r2)});
  CheckPlansProduce(
      3, query, storage, &dba, [&](const auto &results) { AssertRows(results, {{r1_list}, {r2_list}}, dba); });
}

TEST_F(TestVariableStartPlanner, MatchVariableExpandBoth) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  auto id = dba.NameToProperty("id");
  // Graph (v1 {id:1}) -[:r1]-> (v2) -[:r2]-> (v3)
  auto v1 = dba.InsertVertex();
  ASSERT_TRUE(v1.SetProperty(id, memgraph::storage::PropertyValue(1)).has_value());
  auto v2 = dba.InsertVertex();
  auto v3 = dba.InsertVertex();
  auto r1 = *dba.InsertEdge(&v1, &v2, dba.NameToEdgeType("r1"));
  auto r2 = *dba.InsertEdge(&v2, &v3, dba.NameToEdgeType("r2"));
  dba.AdvanceCommand();
  // Test MATCH (n {id:1}) -[r*]- (m) RETURN r
  auto edge = EDGE_VARIABLE("r", Type::DEPTH_FIRST, Direction::BOTH);
  auto node_n = NODE("n");
  std::get<0>(node_n->properties_)[storage.GetPropertyIx("id")] = LITERAL(1);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(node_n, edge, NODE("m"))), RETURN("r")));
  // We expect to get a single column with the following rows:
  TypedValue r1_list(std::vector<TypedValue>{TypedValue(r1)});  // [r1]
  // [r1, r2]
  TypedValue r1_r2_list(std::vector<TypedValue>{TypedValue(r1), TypedValue(r2)});
  CheckPlansProduce(
      3, query, storage, &dba, [&](const auto &results) { AssertRows(results, {{r1_list}, {r1_r2_list}}, dba); });
}

TEST_F(TestVariableStartPlanner, MatchBfs) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  auto id = dba.NameToProperty("id");
  // Graph (v1 {id:1}) -[:r1]-> (v2 {id: 2}) -[:r2]-> (v3 {id: 3})
  auto v1 = dba.InsertVertex();
  ASSERT_TRUE(v1.SetProperty(id, memgraph::storage::PropertyValue(1)).has_value());
  auto v2 = dba.InsertVertex();
  ASSERT_TRUE(v2.SetProperty(id, memgraph::storage::PropertyValue(2)).has_value());
  auto v3 = dba.InsertVertex();
  ASSERT_TRUE(v3.SetProperty(id, memgraph::storage::PropertyValue(3)).has_value());
  auto r1 = *dba.InsertEdge(&v1, &v2, dba.NameToEdgeType("r1"));
  ASSERT_TRUE(dba.InsertEdge(&v2, &v3, dba.NameToEdgeType("r2")).has_value());
  dba.AdvanceCommand();
  // Test MATCH (n) -[r *bfs..10](r, n | n.id <> 3)]-> (m) RETURN r
  auto *bfs = storage.template Create<memgraph::query::EdgeAtom>(
      IDENT("r"), EdgeAtom::Type::BREADTH_FIRST, Direction::OUT, std::vector<memgraph::query::QueryEdgeType>{});
  bfs->filter_lambda_.inner_edge = IDENT("r");
  bfs->filter_lambda_.inner_node = IDENT("n");
  bfs->filter_lambda_.expression = NEQ(PROPERTY_LOOKUP(dba, "n", id), LITERAL(3));
  bfs->upper_bound_ = LITERAL(10);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), bfs, NODE("m"))), RETURN("r")));
  // We expect to get a single column with the following rows:
  TypedValue r1_list(std::vector<TypedValue>{TypedValue(r1)});  // [r1]
  CheckPlansProduce(3, query, storage, &dba, [&](const auto &results) { AssertRows(results, {{r1_list}}, dba); });
}

TEST_F(TestVariableStartPlanner, MatchKShortest) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  auto id = dba.NameToProperty("id");
  // Graph
  // (v1 {id:1}) -[:r1]-> (v2 {id: 2}) -[:r2]-> (v3 {id: 3})
  //             ------------[:r3]------------>
  auto v1 = dba.InsertVertex();
  ASSERT_TRUE(v1.SetProperty(id, memgraph::storage::PropertyValue(1)).has_value());
  auto v2 = dba.InsertVertex();
  ASSERT_TRUE(v2.SetProperty(id, memgraph::storage::PropertyValue(2)).has_value());
  auto v3 = dba.InsertVertex();
  ASSERT_TRUE(v3.SetProperty(id, memgraph::storage::PropertyValue(3)).has_value());
  auto r1 = *dba.InsertEdge(&v1, &v2, dba.NameToEdgeType("r1"));
  auto r2 = *dba.InsertEdge(&v2, &v3, dba.NameToEdgeType("r2"));
  auto r3 = *dba.InsertEdge(&v1, &v3, dba.NameToEdgeType("r3"));
  dba.AdvanceCommand();
  // Test MATCH (n{id:1}), (m{id:3}) WITH n, m MATCH (n) -[r *kshortest..10]-> (m) RETURN r
  auto *kshortest = storage.template Create<memgraph::query::EdgeAtom>(
      IDENT("r"), EdgeAtom::Type::KSHORTEST, Direction::OUT, std::vector<memgraph::query::QueryEdgeType>{});
  kshortest->upper_bound_ = LITERAL(10);
  kshortest->filter_lambda_.inner_edge = storage.template Create<memgraph::query::Identifier>("anon_inner_e", false);
  kshortest->filter_lambda_.inner_node = storage.template Create<memgraph::query::Identifier>("anon_inner_n", false);

  auto node_n = NODE("n");
  std::get<0>(node_n->properties_)[storage.GetPropertyIx("id")] = LITERAL(1);
  auto node_m = NODE("m");
  std::get<0>(node_m->properties_)[storage.GetPropertyIx("id")] = LITERAL(3);
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(node_n), PATTERN(node_m)),
                                   WITH("n", "m"),
                                   MATCH(PATTERN(NODE("n"), kshortest, NODE("m"))),
                                   RETURN("r")));
  // We expect to get a single column with the following rows:
  const auto result = std::vector<TypedValue>{TypedValue{std::vector<TypedValue>{TypedValue(r3)}},
                                              TypedValue{std::vector<TypedValue>{TypedValue(r1), TypedValue(r2)}}};
  CheckPlansProduce(6, query, storage, &dba, [&](const auto &results) {
    ASSERT_EQ(results.size(), 2);
    ASSERT_EQ(results[0].size(), 1);
    ASSERT_EQ(results[0][0].ValueList().size(), 1);
    ASSERT_TRUE(TypedValue::BoolEqual()(results[0][0].ValueList()[0], result[0].ValueList()[0]));
    ASSERT_EQ(results[1].size(), 1);
    ASSERT_EQ(results[1][0].ValueList().size(), 2);
    auto result_list = results[1][0].ValueList();
    auto expected_result_list = result[1].ValueList();
    ASSERT_TRUE(std::is_permutation(result_list.begin(),
                                    result_list.end(),
                                    expected_result_list.begin(),
                                    expected_result_list.end(),
                                    TypedValue::BoolEqual()));
  });
}

TEST_F(TestVariableStartPlanner, TestBasicSubquery) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());

  auto v1 = dba.InsertVertex();
  auto v2 = dba.InsertVertex();
  dba.AdvanceCommand();

  auto *subquery = SINGLE_QUERY(MATCH(PATTERN(NODE("m"))), RETURN("m"));

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))), CALL_SUBQUERY(subquery), RETURN("n", "m")));

  CheckPlansProduce(1, query, storage, &dba, [&](const auto &results) {
    AssertRows(results,
               {{TypedValue(v1), TypedValue(v1)},
                {TypedValue(v1), TypedValue(v2)},
                {TypedValue(v2), TypedValue(v1)},
                {TypedValue(v2), TypedValue(v2)}},
               dba);
  });
}

TEST_F(TestVariableStartPlanner, TestBasicSubqueryWithMatching) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());

  auto v1 = dba.InsertVertex();
  auto v2 = dba.InsertVertex();
  ASSERT_TRUE(dba.InsertEdge(&v1, &v2, dba.NameToEdgeType("r1")).has_value());

  dba.AdvanceCommand();

  auto *subquery =
      SINGLE_QUERY(MATCH(PATTERN(NODE("m2"), EDGE("r2", EdgeAtom::Direction::OUT), NODE("n2"))), RETURN("m2"));

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m1"), EDGE("r1", EdgeAtom::Direction::OUT), NODE("n1"))),
                                   CALL_SUBQUERY(subquery),
                                   RETURN("m1", "m2")));

  CheckPlansProduce(9, query, storage, &dba, [&](const auto &results) {
    AssertRows(results, {{TypedValue(v1), TypedValue(v1)}}, dba);
  });
}

TEST_F(TestVariableStartPlanner, TestSubqueryWithUnion) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  auto id = dba.NameToProperty("id");

  auto v1 = dba.InsertVertex();
  ASSERT_TRUE(v1.SetProperty(id, memgraph::storage::PropertyValue(1)).has_value());

  auto v2 = dba.InsertVertex();
  ASSERT_TRUE(v2.SetProperty(id, memgraph::storage::PropertyValue(2)).has_value());

  ASSERT_TRUE(dba.InsertEdge(&v1, &v2, dba.NameToEdgeType("r1")).has_value());

  dba.AdvanceCommand();

  auto *subquery =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m2"), EDGE("r2", EdgeAtom::Direction::OUT), NODE("n2"))), RETURN("n2")),
            UNION_ALL(SINGLE_QUERY(MATCH(PATTERN(NODE("m2"), EDGE("r2", EdgeAtom::Direction::OUT), NODE("n2"))),
                                   RETURN("n2"))));

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m1"), EDGE("r1", EdgeAtom::Direction::OUT), NODE("n1"))),
                                   CALL_SUBQUERY(subquery),
                                   RETURN("m1", "n2")));

  CheckPlansProduce(27, query, storage, &dba, [&](const auto &results) {
    AssertRows(results, {{TypedValue(v1), TypedValue(v2)}, {TypedValue(v1), TypedValue(v2)}}, dba);
  });
}

TEST_F(TestVariableStartPlanner, TestSubqueryWithTripleUnion) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  auto id = dba.NameToProperty("id");

  auto v1 = dba.InsertVertex();
  ASSERT_TRUE(v1.SetProperty(id, memgraph::storage::PropertyValue(1)).has_value());

  auto v2 = dba.InsertVertex();
  ASSERT_TRUE(v2.SetProperty(id, memgraph::storage::PropertyValue(2)).has_value());

  ASSERT_TRUE(dba.InsertEdge(&v1, &v2, dba.NameToEdgeType("r1")).has_value());

  dba.AdvanceCommand();

  auto *subquery =
      QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m2"), EDGE("r2", EdgeAtom::Direction::OUT), NODE("n2"))), RETURN("n2")),
            UNION_ALL(SINGLE_QUERY(MATCH(PATTERN(NODE("m2"), EDGE("r2", EdgeAtom::Direction::OUT), NODE("n2"))),
                                   RETURN("n2"))),
            UNION_ALL(SINGLE_QUERY(MATCH(PATTERN(NODE("m2"), EDGE("r2", EdgeAtom::Direction::OUT), NODE("n2"))),
                                   RETURN("n2"))));

  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m1"), EDGE("r1", EdgeAtom::Direction::OUT), NODE("n1"))),
                                   CALL_SUBQUERY(subquery),
                                   RETURN("m1", "n2")));

  CheckPlansProduce(81, query, storage, &dba, [&](const auto &results) {
    AssertRows(results,
               {{TypedValue(v1), TypedValue(v2)}, {TypedValue(v1), TypedValue(v2)}, {TypedValue(v1), TypedValue(v2)}},
               dba);
  });
}

// MATCH (m1)-[r1]->(n1) CALL (m1) { WHEN true THEN MATCH (a)-[r2]->(b) WITH a MATCH (a)-[r3]->(c) RETURN c
//                                   ELSE RETURN 0 AS c } RETURN m1, c
// A branch of two parts: every variation must put each part back where it came from.
TEST_F(TestVariableStartPlanner, TestConditionalSubqueryBranchWithTwoMatchParts) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());

  auto v1 = dba.InsertVertex();
  auto v2 = dba.InsertVertex();
  ASSERT_TRUE(dba.InsertEdge(&v1, &v2, dba.NameToEdgeType("r1")).has_value());

  dba.AdvanceCommand();

  auto *branches =
      WHEN_BRANCHES({LITERAL(true),
                     SINGLE_QUERY(MATCH(PATTERN(NODE("a"), EDGE("r2", EdgeAtom::Direction::OUT), NODE("b"))),
                                  WITH("a"),
                                  MATCH(PATTERN(NODE("a"), EDGE("r3", EdgeAtom::Direction::OUT), NODE("c"))),
                                  RETURN("c"))},
                    {nullptr, SINGLE_QUERY(RETURN(LITERAL(0), AS("c")))});
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("m1"), EDGE("r1", EdgeAtom::Direction::OUT), NODE("n1"))),
                                   CALL_SUBQUERY_SCOPED(branches, {"m1"}),
                                   RETURN("m1", "c")));

  CheckPlansProduce(27, query, storage, &dba, [&](const auto &results) {
    AssertRows(results, {{TypedValue(v1), TypedValue(v2)}}, dba);
  });
}

// Test nested pattern comprehensions where inner PC starts from outer's expansion node
// Query: MATCH (n) WHERE n.id = 1 RETURN [(n)-[]->(m) | [(m)-[]->(x) | x.id]] AS result
// Graph: (a {id:1})-[:R]->(b {id:2})-[:R]->(c {id:3})
// Expected: [[3]] (one row with outer list containing inner list [3])
TEST_F(TestVariableStartPlanner, NestedPatternComprehensionChainedExpansion) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  auto id = dba.NameToProperty("id");

  // Create graph: (a {id:1})-[:R]->(b {id:2})-[:R]->(c {id:3})
  auto a = dba.InsertVertex();
  ASSERT_TRUE(a.SetProperty(id, memgraph::storage::PropertyValue(1)).has_value());

  auto b = dba.InsertVertex();
  ASSERT_TRUE(b.SetProperty(id, memgraph::storage::PropertyValue(2)).has_value());

  auto c = dba.InsertVertex();
  ASSERT_TRUE(c.SetProperty(id, memgraph::storage::PropertyValue(3)).has_value());

  ASSERT_TRUE(dba.InsertEdge(&a, &b, dba.NameToEdgeType("R")).has_value());
  ASSERT_TRUE(dba.InsertEdge(&b, &c, dba.NameToEdgeType("R")).has_value());

  dba.AdvanceCommand();

  // Inner pattern comprehension: [(m)-[]->(x) | x.id]
  // This starts from 'm' which is discovered by the outer pattern comprehension
  auto *inner_pc =
      PATTERN_COMPREHENSION(nullptr,
                            PATTERN(NODE("m"), EDGE("anon_inner_edge", EdgeAtom::Direction::OUT), NODE("x")),
                            nullptr,
                            PROPERTY_LOOKUP(dba, "x", id));

  // Outer pattern comprehension: [(n)-[]->(m) | <inner_pc>]
  auto *outer_pc = PATTERN_COMPREHENSION(
      nullptr, PATTERN(NODE("n"), EDGE("anon_outer_edge", EdgeAtom::Direction::OUT), NODE("m")), nullptr, inner_pc);

  // Query: MATCH (n) WHERE n.id = 1 RETURN <outer_pc> AS result
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"))),
                                   WHERE(EQ(PROPERTY_LOOKUP(dba, "n", id), LITERAL(1))),
                                   RETURN(NEXPR("result", outer_pc))));

  CheckPlansProduce(1, query, storage, &dba, [&](const auto &results) {
    ASSERT_EQ(results.size(), 1) << "Should have exactly one result row";
    ASSERT_EQ(results[0].size(), 1) << "Should have exactly one column";

    const auto &outer_list = results[0][0];
    ASSERT_TRUE(outer_list.IsList()) << "Result should be a list";
    ASSERT_EQ(outer_list.ValueList().size(), 1) << "Outer list should have one element (for node b)";

    const auto &inner_list = outer_list.ValueList()[0];
    ASSERT_TRUE(inner_list.IsList()) << "Inner element should be a list";
    ASSERT_EQ(inner_list.ValueList().size(), 1) << "Inner list should have one element (for node c)";

    const auto &inner_value = inner_list.ValueList()[0];
    ASSERT_TRUE(inner_value.IsInt()) << "Inner value should be an integer (c.id)";
    EXPECT_EQ(inner_value.ValueInt(), 3) << "Inner value should be 3 (c's id)";
  });
}

// Test that pattern comprehension with variable-length path after CREATE can see newly created data.
// This tests View::OLD vs View::NEW handling when VLE is combined with writes.
// Query: CREATE (a)-[:R]->(b)-[:R]->(c) WITH a RETURN [(a)-[*1..2]->(x) | x.id] AS reachable
// Expected: [[2, 3]] (sees both b and c through the VLE)
TEST_F(TestVariableStartPlanner, PatternComprehensionVLEAfterCreate) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  auto id = dba.NameToProperty("id");

  // Build: CREATE (a {id:1})-[:R]->(b {id:2})-[:R]->(c {id:3})
  auto *node_a = NODE("a");
  std::get<0>(node_a->properties_)[storage.GetPropertyIx("id")] = LITERAL(1);
  auto *node_b = NODE("b");
  std::get<0>(node_b->properties_)[storage.GetPropertyIx("id")] = LITERAL(2);
  auto *node_c = NODE("c");
  std::get<0>(node_c->properties_)[storage.GetPropertyIx("id")] = LITERAL(3);

  // Single pattern chain: (a)-[:R]->(b)-[:R]->(c)
  auto *create_clause = CREATE(PATTERN(node_a,
                                       EDGE("r1", EdgeAtom::Direction::OUT, {"R"}),
                                       node_b,
                                       EDGE("r2", EdgeAtom::Direction::OUT, {"R"}),
                                       node_c));

  // Build: WITH a
  auto *with_clause = WITH(NEXPR("a", IDENT("a")));

  // Build variable-length edge for pattern comprehension: (a)-[*1..2]->(x)
  auto *vle_edge = EDGE_VARIABLE("anon_edge", EdgeAtom::Type::DEPTH_FIRST, EdgeAtom::Direction::OUT);
  vle_edge->lower_bound_ = LITERAL(1);
  vle_edge->upper_bound_ = LITERAL(2);

  // Build: [(a)-[*1..2]->(x) | x.id]
  auto *pc =
      PATTERN_COMPREHENSION(nullptr, PATTERN(NODE("a"), vle_edge, NODE("x")), nullptr, PROPERTY_LOOKUP(dba, "x", id));

  // Build: RETURN <pc> AS reachable
  auto *query = QUERY(SINGLE_QUERY(create_clause, with_clause, RETURN(NEXPR("reachable", pc))));

  CheckPlansProduce(1, query, storage, &dba, [&](const auto &results) {
    ASSERT_EQ(results.size(), 1) << "Should have exactly one result row";
    ASSERT_EQ(results[0].size(), 1) << "Should have exactly one column";

    const auto &list = results[0][0];
    ASSERT_TRUE(list.IsList()) << "Result should be a list";

    // Should see both b (id=2) and c (id=3) through the VLE [*1..2]
    // With View::OLD (bug), this would be empty because CREATE data isn't visible
    // With correct handling, this should have 2 elements
    ASSERT_EQ(list.ValueList().size(), 2) << "Should reach both b and c through VLE [*1..2]";

    // Check the values (order may vary based on traversal)
    std::set<int64_t> found_ids;
    for (const auto &val : list.ValueList()) {
      ASSERT_TRUE(val.IsInt()) << "Each element should be an integer (node id)";
      found_ids.insert(val.ValueInt());
    }
    EXPECT_TRUE(found_ids.contains(2)) << "Should find node b (id=2)";
    EXPECT_TRUE(found_ids.contains(3)) << "Should find node c (id=3)";
  });
}

TEST(PlanValidator, RanksEdgeScansInADependentOptional) {
  memgraph::query::SymbolTable symbol_table;
  const auto symbol = [&](const std::string &name) { return symbol_table.CreateSymbol(name, true); };
  const auto n = symbol("n");
  const auto e = symbol("e");
  const auto a = symbol("a");
  const auto b = symbol("b");
  const auto f = symbol("f");
  const auto c = symbol("c");
  const auto d = symbol("d");
  const auto edge_type = memgraph::storage::EdgeTypeId::FromUint(0);

  using OpPtr = std::shared_ptr<LogicalOperator>;
  const auto once = [](std::vector<memgraph::query::Symbol> symbols = {}) -> OpPtr {
    return std::make_shared<Once>(std::move(symbols));
  };
  const auto indexed_scan = [&](const OpPtr &input) -> OpPtr {
    return std::make_shared<ScanAllByEdgeType>(input, e, a, b, Direction::OUT, edge_type);
  };
  const auto generic_scan = [&](const OpPtr &input) -> OpPtr {
    return std::make_shared<ScanAllByEdge>(
        input, f, c, d, Direction::OUT, std::vector<memgraph::storage::EdgeTypeId>{});
  };
  const auto optional = [&](const OpPtr &input, const OpPtr &branch) -> OpPtr {
    return std::make_shared<Optional>(input, branch, std::vector<memgraph::query::Symbol>{e, a, b});
  };
  const auto rate = [&](const OpPtr &plan) { return ValidatePlan(*plan, symbol_table); };
  const OpPtr input = std::make_shared<ScanAll>(once(), n);

  EXPECT_EQ(rate(optional(input, indexed_scan(once()))), PlanValidity::VALID) << "(a) independent branch";
  EXPECT_EQ(rate(optional(input, indexed_scan(once({n})))), PlanValidity::LAST_RESORT) << "(b) dependent branch";
  EXPECT_EQ(rate(optional(input, indexed_scan(generic_scan(once({n}))))), PlanValidity::INVALID)
      << "(c) generic scan below the indexed scan";
  EXPECT_EQ(rate(optional(generic_scan(input), indexed_scan(once({n})))), PlanValidity::INVALID)
      << "(d) generic scan in the input";
  EXPECT_EQ(rate(optional(optional(input, indexed_scan(once({n}))), once({n}))), PlanValidity::LAST_RESORT)
      << "(e) the input of an outer Optional";
  const OpPtr property_scan = std::make_shared<ScanAllByEdgeTypeProperty>(once({n}),
                                                                          e,
                                                                          a,
                                                                          b,
                                                                          Direction::OUT,
                                                                          edge_type,
                                                                          memgraph::storage::PropertyId::FromUint(0),
                                                                          ExpressionRange::IsNotNull());
  EXPECT_EQ(rate(optional(input, property_scan)), PlanValidity::LAST_RESORT) << "(f) type and property index";
}

struct ScriptedCandidate {
  PlanValidity validity;
  double cost;
  bool use_index_hints{false};
};

// Rates the i-th rewritten plan as the i-th candidate says.
class ScriptedPostProcessor {
 public:
  using ProcessedPlan = std::unique_ptr<LogicalOperator>;

  explicit ScriptedPostProcessor(std::vector<ScriptedCandidate> candidates) : candidates_(std::move(candidates)) {}

  template <class TPlanningContext>
  ProcessedPlan Rewrite(std::unique_ptr<LogicalOperator> plan, TPlanningContext * /*context*/) {
    ++rewritten_;
    return plan;
  }

  PlanValidity GetPlanValidity(const ProcessedPlan & /*plan*/, const memgraph::query::SymbolTable & /*table*/) {
    return candidates_.at(rewritten_ - 1).validity;
  }

  template <class TVertexCounts>
  PlanCost EstimatePlanCost(const ProcessedPlan & /*plan*/, TVertexCounts * /*vertex_counts*/,
                            const memgraph::query::SymbolTable & /*table*/) {
    const auto &candidate = candidates_.at(rewritten_ - 1);
    return PlanCost{.cost = candidate.cost, .use_index_hints = candidate.use_index_hints};
  }

  size_t rewritten() const { return rewritten_; }

 private:
  std::vector<ScriptedCandidate> candidates_;
  size_t rewritten_{0};
};

TEST_F(TestVariableStartPlanner, ChoosesPlanByValidityThenHintThenCost) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  // 3 start entities, so 3 candidate plans.
  auto *query = QUERY(SINGLE_QUERY(MATCH(PATTERN(NODE("n"), EDGE("r", Direction::OUT), NODE("m"))), RETURN("n")));
  auto symbol_table = memgraph::query::MakeSymbolTable(query);
  auto planning_context = MakePlanningContext(&storage, &symbol_table, query, &dba);

  const auto chosen_cost = [&](std::vector<ScriptedCandidate> candidates) {
    ScriptedPostProcessor post_processor(std::move(candidates));
    const auto result = MakeLogicalPlan(&planning_context, &post_processor, true);
    EXPECT_EQ(post_processor.rewritten(), 3);
    return result.cost;
  };

  using enum PlanValidity;
  {
    SCOPED_TRACE("a worse kind never replaces a better one");
    EXPECT_EQ(chosen_cost({{VALID, 10}, {LAST_RESORT, 1}, {LAST_RESORT, 2}}), 10);
  }

  {
    SCOPED_TRACE("a better kind wins whatever its cost");
    EXPECT_EQ(chosen_cost({{LAST_RESORT, 1}, {VALID, 10}, {VALID, 20}}), 10);
  }
  {
    SCOPED_TRACE("cost decides between last resorts");
    EXPECT_EQ(chosen_cost({{LAST_RESORT, 5}, {LAST_RESORT, 3}, {INVALID, 1}}), 3);
  }
  {
    SCOPED_TRACE("a better kind wins whatever the index hint");
    EXPECT_EQ(chosen_cost({{LAST_RESORT, 1, true}, {VALID, 10}, {INVALID, 1}}), 10);
  }
  {
    SCOPED_TRACE("an index hint wins over cost inside one kind");
    EXPECT_EQ(chosen_cost({{VALID, 10, true}, {VALID, 1}, {VALID, 2}}), 10);
  }
  {
    SCOPED_TRACE("no usable plan");
    EXPECT_THROW(chosen_cost({{INVALID, 1}, {INVALID, 2}, {INVALID, 3}}), memgraph::query::QueryException);
  }
}

}  // namespace
