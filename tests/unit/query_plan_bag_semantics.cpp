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

//
// Copyright 2017 Memgraph
// Created by Florijan Stamenkovic on 14.03.17.
//

#include <algorithm>
#include <iterator>
#include <memory>
#include <vector>

#include "dbms/constants.hpp"
#include "gmock/gmock.h"
#include "gtest/gtest.h"

#include "query/context.hpp"
#include "query/exceptions.hpp"
#include "query/plan/operator.hpp"
#include "storage/v2/inmemory/storage.hpp"

#include "query_plan_common.hpp"

using namespace memgraph::query;
using namespace memgraph::query::plan;

class QueryPlanTest : public testing::Test {
 public:
  memgraph::storage::Config config = memgraph::storage::Config{.salient = {.name = memgraph::dbms::kDefaultDB}};
  std::unique_ptr<memgraph::storage::Storage> db = std::make_unique<memgraph::storage::InMemoryStorage>(config);
  AstStorage storage;

  void TearDown() override {}
};

TEST_F(QueryPlanTest, Skip) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  SymbolTable symbol_table;

  auto n = MakeScanAll(storage, symbol_table, "n1");
  auto skip = std::make_shared<plan::Skip>(n.op_, LITERAL(2));

  auto context = MakeContext(storage, symbol_table, &dba);
  EXPECT_EQ(0, PullAll(*skip, &context));

  dba.InsertVertex();
  dba.AdvanceCommand();
  EXPECT_EQ(0, PullAll(*skip, &context));

  dba.InsertVertex();
  dba.AdvanceCommand();
  EXPECT_EQ(0, PullAll(*skip, &context));

  dba.InsertVertex();
  dba.AdvanceCommand();
  EXPECT_EQ(1, PullAll(*skip, &context));

  for (int i = 0; i < 10; ++i) dba.InsertVertex();
  dba.AdvanceCommand();
  EXPECT_EQ(11, PullAll(*skip, &context));
}

TEST_F(QueryPlanTest, Limit) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  SymbolTable symbol_table;

  auto n = MakeScanAll(storage, symbol_table, "n1");
  auto skip = std::make_shared<plan::Limit>(n.op_, LITERAL(2));

  auto context = MakeContext(storage, symbol_table, &dba);
  EXPECT_EQ(0, PullAll(*skip, &context));

  dba.InsertVertex();
  dba.AdvanceCommand();
  EXPECT_EQ(1, PullAll(*skip, &context));

  dba.InsertVertex();
  dba.AdvanceCommand();
  EXPECT_EQ(2, PullAll(*skip, &context));

  dba.InsertVertex();
  dba.AdvanceCommand();
  EXPECT_EQ(2, PullAll(*skip, &context));

  for (int i = 0; i < 10; ++i) dba.InsertVertex();
  dba.AdvanceCommand();
  EXPECT_EQ(2, PullAll(*skip, &context));
}

TEST_F(QueryPlanTest, CreateLimit) {
  // CREATE (n), (m)
  // MATCH (n) CREATE (m) LIMIT 1
  // in the end we need to have 3 vertices in the db
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  dba.InsertVertex();
  dba.InsertVertex();
  dba.AdvanceCommand();

  SymbolTable symbol_table;

  auto n = MakeScanAll(storage, symbol_table, "n1");
  NodeCreationInfo m;
  m.symbol = symbol_table.CreateSymbol("m", true);
  auto c = std::make_shared<CreateNode>(n.op_, m);
  auto skip = std::make_shared<plan::Limit>(c, LITERAL(1));

  auto context = MakeContext(storage, symbol_table, &dba);
  EXPECT_EQ(1, PullAll(*skip, &context));
  dba.AdvanceCommand();
  EXPECT_EQ(3, CountIterable(dba.Vertices(memgraph::storage::View::OLD)));
}

TEST_F(QueryPlanTest, OrderBy) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  SymbolTable symbol_table;
  auto prop = dba.NameToProperty("prop");

  // contains a series of tests
  // each test defines the ordering a vector of values in the desired order
  auto Null = memgraph::storage::PropertyValue();
  std::vector<std::pair<Ordering, std::vector<memgraph::storage::PropertyValue>>> orderable{
      {Ordering::ASC,
       {memgraph::storage::PropertyValue(0),
        memgraph::storage::PropertyValue(0),
        memgraph::storage::PropertyValue(0.5),
        memgraph::storage::PropertyValue(1),
        memgraph::storage::PropertyValue(2),
        memgraph::storage::PropertyValue(12.6),
        memgraph::storage::PropertyValue(42),
        Null,
        Null}},
      {Ordering::ASC,
       {memgraph::storage::PropertyValue(false),
        memgraph::storage::PropertyValue(false),
        memgraph::storage::PropertyValue(true),
        memgraph::storage::PropertyValue(true),
        Null,
        Null}},
      {Ordering::ASC,
       {memgraph::storage::PropertyValue("A"),
        memgraph::storage::PropertyValue("B"),
        memgraph::storage::PropertyValue("a"),
        memgraph::storage::PropertyValue("a"),
        memgraph::storage::PropertyValue("aa"),
        memgraph::storage::PropertyValue("ab"),
        memgraph::storage::PropertyValue("aba"),
        Null,
        Null}},
      {Ordering::DESC,
       {Null,
        Null,
        memgraph::storage::PropertyValue(33),
        memgraph::storage::PropertyValue(33),
        memgraph::storage::PropertyValue(32.5),
        memgraph::storage::PropertyValue(32),
        memgraph::storage::PropertyValue(2.2),
        memgraph::storage::PropertyValue(2.1),
        memgraph::storage::PropertyValue(0)}},
      {Ordering::DESC, {Null, memgraph::storage::PropertyValue(true), memgraph::storage::PropertyValue(false)}},
      {Ordering::DESC, {Null, memgraph::storage::PropertyValue("zorro"), memgraph::storage::PropertyValue("borro")}}};

  for (const auto &order_value_pair : orderable) {
    std::vector<TypedValue> values;
    values.reserve(order_value_pair.second.size());
    for (const auto &v : order_value_pair.second) values.emplace_back(v, storage_dba->GetNameIdMapper());
    // empty database
    for (auto vertex : dba.Vertices(memgraph::storage::View::OLD))
      ASSERT_TRUE(dba.DetachRemoveVertex(&vertex).has_value());
    dba.AdvanceCommand();
    ASSERT_EQ(0, CountIterable(dba.Vertices(memgraph::storage::View::OLD)));

    // take some effort to shuffle the values
    // because we are testing that something not ordered gets ordered
    // and need to take care it does not happen by accident
    auto shuffled = values;
    auto order_equal = [&values, &shuffled]() {
      return std::equal(values.begin(), values.end(), shuffled.begin(), TypedValue::BoolEqual{});
    };

    std::random_device rd;
    std::mt19937 g(rd());
    for (int i = 0; i < 50 && order_equal(); ++i) {
      std::shuffle(shuffled.begin(), shuffled.end(), g);
    }
    ASSERT_FALSE(order_equal());

    // create the vertices
    for (const auto &value : shuffled)
      ASSERT_TRUE(
          dba.InsertVertex().SetProperty(prop, value.ToPropertyValue(storage_dba->GetNameIdMapper())).has_value());
    dba.AdvanceCommand();

    // order by and collect results
    auto n = MakeScanAll(storage, symbol_table, "n");
    auto n_p = PROPERTY_LOOKUP(dba, IDENT("n")->MapTo(n.sym_), prop);
    auto order_by = std::make_shared<plan::OrderBy>(
        n.op_, std::vector<SortItem>{{order_value_pair.first, n_p}}, std::vector<Symbol>{n.sym_});
    auto n_p_ne = NEXPR("n.p", n_p)->MapTo(symbol_table.CreateSymbol("n.p", true));
    auto produce = MakeProduce(order_by, n_p_ne);
    auto context = MakeContext(storage, symbol_table, &dba);
    auto results = CollectProduce(*produce, &context);
    ASSERT_EQ(values.size(), results.size());
    for (int j = 0; j < results.size(); ++j) EXPECT_TRUE(TypedValue::BoolEqual{}(results[j][0], values[j]));
  }
}

namespace {
struct SortQueryMemory final : memgraph::utils::MemoryResource {
  size_t bytes = 0;
  size_t peak = 0;

  void *do_allocate(size_t n, size_t alignment) override {
    auto *ptr = memgraph::utils::NewDeleteResource()->allocate(n, alignment);
    bytes += n;
    peak = std::max(peak, bytes);
    return ptr;
  }

  void do_deallocate(void *p, size_t n, size_t alignment) override {
    bytes -= n;
    memgraph::utils::NewDeleteResource()->deallocate(p, n, alignment);
  }

  bool do_is_equal(const memgraph::utils::MemoryResource &other) const noexcept override { return &other == this; }
};
}  // namespace

TEST_F(QueryPlanTest, OrderByMultiple) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  SymbolTable symbol_table;

  auto p1 = dba.NameToProperty("p1");
  auto p2 = dba.NameToProperty("p2");

  // create a bunch of vertices that in two properties
  // have all the variations (with repetition) of N values.
  // ensure that those vertices are not created in the
  // "right" sequence, but randomized
  const int N = 20;
  std::vector<std::pair<int, int>> prop_values;

  for (int i = 0; i < N * N; ++i) prop_values.emplace_back(i % N, i / N);

  std::random_device rd;
  std::mt19937 g(rd());
  std::shuffle(prop_values.begin(), prop_values.end(), g);
  for (const auto &pair : prop_values) {
    auto v = dba.InsertVertex();
    ASSERT_TRUE(v.SetProperty(p1, memgraph::storage::PropertyValue(pair.first)).has_value());
    ASSERT_TRUE(v.SetProperty(p2, memgraph::storage::PropertyValue(pair.second)).has_value());
  }
  dba.AdvanceCommand();

  // order by and collect results
  auto n = MakeScanAll(storage, symbol_table, "n");
  auto n_p1 = PROPERTY_LOOKUP(dba, IDENT("n")->MapTo(n.sym_), p1);
  auto n_p2 = PROPERTY_LOOKUP(dba, IDENT("n")->MapTo(n.sym_), p2);
  // order the results so we get
  // (p1: 0, p2: N-1)
  // (p1: 0, p2: N-2)
  // ...
  // (p1: N-1, p2:0)
  auto order_by = std::make_shared<plan::OrderBy>(n.op_,
                                                  std::vector<SortItem>{
                                                      {Ordering::ASC, n_p1},
                                                      {Ordering::DESC, n_p2},
                                                  },
                                                  std::vector<Symbol>{n.sym_});
  auto n_p1_ne = NEXPR("n.p1", n_p1)->MapTo(symbol_table.CreateSymbol("n.p1", true));
  auto n_p2_ne = NEXPR("n.p2", n_p2)->MapTo(symbol_table.CreateSymbol("n.p2", true));
  auto produce = MakeProduce(order_by, n_p1_ne, n_p2_ne);
  auto context = MakeContext(storage, symbol_table, &dba);
  auto results = CollectProduce(*produce, &context);
  ASSERT_EQ(N * N, results.size());
  for (int j = 0; j < N * N; ++j) {
    ASSERT_EQ(results[j][0].type(), TypedValue::Type::Int);
    EXPECT_EQ(results[j][0].ValueInt(), j / N);
    ASSERT_EQ(results[j][1].type(), TypedValue::Type::Int);
    EXPECT_EQ(results[j][1].ValueInt(), N - 1 - j % N);
  }

  // Cut through a group tied on p1. The secondary key is descending and
  // the vertex kept in each payload must move with its two sort keys.
  auto limited = std::make_shared<plan::Limit>(order_by, LITERAL(23));
  auto bounded = MakeProduce(limited, n_p1_ne, n_p2_ne);
  auto bounded_context = MakeContext(storage, symbol_table, &dba);
  auto prefix = CollectProduce(*bounded, &bounded_context);
  ASSERT_EQ(prefix.size(), 23);
  for (size_t j = 0; j < prefix.size(); ++j) {
    EXPECT_EQ(prefix[j][0].ValueInt(), results[j][0].ValueInt());
    EXPECT_EQ(prefix[j][1].ValueInt(), results[j][1].ValueInt());
  }

  // Rewind a partly consumed cursor. Both the quota and the bounded sort state must restart.
  auto reset_context = MakeContext(storage, symbol_table, &dba);
  Frame frame(reset_context.symbol_table.max_position());
  auto cursor = bounded->MakeCursor(memgraph::utils::NewDeleteResource(), TestMetricHandles());
  ASSERT_TRUE(cursor->Pull(frame, reset_context));
  cursor->Reset();
  for (const auto &row : prefix) {
    ASSERT_TRUE(cursor->Pull(frame, reset_context));
    EXPECT_EQ(frame[reset_context.symbol_table.at(*n_p1_ne)].ValueInt(), row[0].ValueInt());
    EXPECT_EQ(frame[reset_context.symbol_table.at(*n_p2_ne)].ValueInt(), row[1].ValueInt());
  }
  EXPECT_FALSE(cursor->Pull(frame, reset_context));
  cursor->Shutdown();

  // Pushing LIMIT past SKIP without increasing K would lose the tail.
  auto skip = std::make_shared<plan::Skip>(order_by, LITERAL(19));
  auto page = MakeProduce(std::make_shared<plan::Limit>(skip, LITERAL(23)), n_p1_ne, n_p2_ne);
  auto page_context = MakeContext(storage, symbol_table, &dba);
  auto rows = CollectProduce(*page, &page_context);
  ASSERT_EQ(rows.size(), 23);
  for (size_t j = 0; j < rows.size(); ++j) {
    EXPECT_EQ(rows[j][0].ValueInt(), results[19 + j][0].ValueInt());
    EXPECT_EQ(rows[j][1].ValueInt(), results[19 + j][1].ValueInt());
  }
  auto zero = std::make_shared<plan::Limit>(order_by, LITERAL(0));
  auto zero_context = MakeContext(storage, symbol_table, &dba);
  EXPECT_EQ(PullAll(*zero, &zero_context), 0);

  // Both limits produce the same prefix with a full sort. Detect a missing
  // bound by comparing query allocations on the same input and operator tree.
  const auto usage = [&](const auto &op) {
    SortQueryMemory memory;
    auto ctx = MakeContext(storage, symbol_table, &dba);
    Frame out(ctx.symbol_table.max_position());
    size_t retained = 0;
    size_t peak = 0;
    {
      auto cur = op->MakeCursor(&memory, TestMetricHandles());
      const auto before = memory.bytes;
      memory.peak = before;
      EXPECT_TRUE(cur->Pull(out, ctx));
      EXPECT_GT(memory.bytes, before);
      retained = memory.bytes - before;
      peak = memory.peak - before;
      cur->Shutdown();
    }
    EXPECT_EQ(memory.bytes, 0U);
    return std::pair{retained, peak};
  };
  auto full_limit = std::make_shared<plan::Limit>(order_by, LITERAL(N * N));
  auto full = MakeProduce(full_limit, n_p1_ne, n_p2_ne);
  const auto [full_retained, full_peak] = usage(full);
  const auto [bounded_retained, bounded_peak] = usage(bounded);
  EXPECT_LT(bounded_retained, full_retained);
  EXPECT_LT(bounded_peak, full_peak);
}

TEST_F(QueryPlanTest, OrderByLimitPreservesLateComparisonErrors) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  for (bool nested : {false, true}) {
    SymbolTable symbols;
    // DESC puts the maps behind both integers. A heap that ignored these
    // rows without a fallback would return 2 instead of raising an error.
    Expression *first = MAP({storage.GetPropertyIx("k"), LITERAL(1)});
    Expression *second = MAP({storage.GetPropertyIx("k"), LITERAL(2)});
    if (nested) {
      first = LIST(first);
      second = LIST(second);
    }
    auto rows = MakeUnwind(symbols, "v", nullptr, LIST(LITERAL(1), LITERAL(2), first, second));
    auto *key = IDENT("v")->MapTo(rows.sym_);
    auto sorted = std::make_shared<plan::OrderBy>(
        rows.op_, std::vector<SortItem>{{Ordering::DESC, key}}, std::vector<Symbol>{rows.sym_});
    auto full_ctx = MakeContext(storage, symbols, &dba);
    EXPECT_THROW(PullAll(*sorted, &full_ctx), QueryRuntimeException);
    auto limited = std::make_shared<plan::Limit>(sorted, LITERAL(1));
    auto limited_ctx = MakeContext(storage, symbols, &dba);
    EXPECT_THROW(PullAll(*limited, &limited_ctx), QueryRuntimeException);
  }
}

TEST_F(QueryPlanTest, OrderByExceptions) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  SymbolTable symbol_table;
  auto prop = dba.NameToProperty("prop");

  // A sort places a pair of unlike types by where the two types sit, so what is left to
  // refuse is a pair of one type carrying no order of its own. A map is the one such type a
  // property can hold, at the top level and inside a list.
  auto const key = dba.NameToProperty("key");
  auto const one = memgraph::storage::PropertyValue(
      memgraph::storage::PropertyValue::map_t{{key, memgraph::storage::PropertyValue(1)}});
  auto const two = memgraph::storage::PropertyValue(
      memgraph::storage::PropertyValue::map_t{{key, memgraph::storage::PropertyValue(2)}});

  std::vector<std::pair<memgraph::storage::PropertyValue, memgraph::storage::PropertyValue>> exception_pairs{
      {one, two},
      {memgraph::storage::PropertyValue(std::vector<memgraph::storage::PropertyValue>{one}),
       memgraph::storage::PropertyValue(std::vector<memgraph::storage::PropertyValue>{two})}};

  for (const auto &pair : exception_pairs) {
    // empty database
    for (auto vertex : dba.Vertices(memgraph::storage::View::OLD))
      ASSERT_TRUE(dba.DetachRemoveVertex(&vertex).has_value());
    dba.AdvanceCommand();
    ASSERT_EQ(0, CountIterable(dba.Vertices(memgraph::storage::View::OLD)));

    // make two vertices, and set values
    ASSERT_TRUE(dba.InsertVertex().SetProperty(prop, pair.first).has_value());
    ASSERT_TRUE(dba.InsertVertex().SetProperty(prop, pair.second).has_value());
    dba.AdvanceCommand();
    ASSERT_EQ(2, CountIterable(dba.Vertices(memgraph::storage::View::OLD)));
    for (const auto &va : dba.Vertices(memgraph::storage::View::OLD))
      ASSERT_NE(va.GetProperty(memgraph::storage::View::OLD, prop).value().type(),
                memgraph::storage::PropertyValue::Type::Null);

    // order by and expect an exception
    auto n = MakeScanAll(storage, symbol_table, "n");
    auto n_p = PROPERTY_LOOKUP(dba, IDENT("n")->MapTo(n.sym_), prop);
    auto order_by =
        std::make_shared<plan::OrderBy>(n.op_, std::vector<SortItem>{{Ordering::ASC, n_p}}, std::vector<Symbol>{});
    auto context = MakeContext(storage, symbol_table, &dba);
    EXPECT_THROW(PullAll(*order_by, &context), QueryRuntimeException);
    auto limited = std::make_shared<plan::Limit>(order_by, LITERAL(1));
    auto bounded_context = MakeContext(storage, symbol_table, &dba);
    EXPECT_THROW(PullAll(*limited, &bounded_context), QueryRuntimeException);
  }
}

TEST_F(QueryPlanTest, OrderBySortsAColumnHoldingUnlikeTypes) {
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  memgraph::query::DbAccessor dba(storage_dba.get());
  SymbolTable symbol_table;
  auto prop = dba.NameToProperty("prop");

  // Each pair holds two types, so every row of the sorted column is placed by where its type
  // sits rather than by a payload the two share. A list is walked, so a pair of lists differing
  // in the type of an element is the same question one element down.
  std::vector<std::pair<memgraph::storage::PropertyValue, memgraph::storage::PropertyValue>> unlike_pairs{
      {memgraph::storage::PropertyValue(42), memgraph::storage::PropertyValue(true)},
      {memgraph::storage::PropertyValue(42), memgraph::storage::PropertyValue("bla")},
      {memgraph::storage::PropertyValue(42),
       memgraph::storage::PropertyValue(
           std::vector<memgraph::storage::PropertyValue>{memgraph::storage::PropertyValue(42)})},
      {memgraph::storage::PropertyValue(true), memgraph::storage::PropertyValue("bla")},
      {memgraph::storage::PropertyValue(true),
       memgraph::storage::PropertyValue(
           std::vector<memgraph::storage::PropertyValue>{memgraph::storage::PropertyValue(true)})},
      {memgraph::storage::PropertyValue("bla"),
       memgraph::storage::PropertyValue(
           std::vector<memgraph::storage::PropertyValue>{memgraph::storage::PropertyValue("bla")})},
      {memgraph::storage::PropertyValue(
           std::vector<memgraph::storage::PropertyValue>{memgraph::storage::PropertyValue("bla")}),
       memgraph::storage::PropertyValue(
           std::vector<memgraph::storage::PropertyValue>{memgraph::storage::PropertyValue(42)})},
      {memgraph::storage::PropertyValue(std::vector<memgraph::storage::PropertyValue>{
           memgraph::storage::PropertyValue("bla"), memgraph::storage::PropertyValue("bla")}),
       memgraph::storage::PropertyValue(std::vector<memgraph::storage::PropertyValue>{
           memgraph::storage::PropertyValue("bla"), memgraph::storage::PropertyValue(42)})}};

  for (const auto &pair : unlike_pairs) {
    for (auto vertex : dba.Vertices(memgraph::storage::View::OLD))
      ASSERT_TRUE(dba.DetachRemoveVertex(&vertex).has_value());
    dba.AdvanceCommand();

    ASSERT_TRUE(dba.InsertVertex().SetProperty(prop, pair.first).has_value());
    ASSERT_TRUE(dba.InsertVertex().SetProperty(prop, pair.second).has_value());
    dba.AdvanceCommand();

    auto n = MakeScanAll(storage, symbol_table, "n");
    auto n_p = PROPERTY_LOOKUP(dba, IDENT("n")->MapTo(n.sym_), prop);
    auto order_by =
        std::make_shared<plan::OrderBy>(n.op_, std::vector<SortItem>{{Ordering::ASC, n_p}}, std::vector<Symbol>{});
    auto context = MakeContext(storage, symbol_table, &dba);
    EXPECT_EQ(2, PullAll(*order_by, &context));
  }
}
