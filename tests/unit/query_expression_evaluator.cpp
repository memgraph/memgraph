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

#include <chrono>
#include <cmath>
#include <iterator>
#include <limits>
#include <memory>
#include <stdexcept>
#include <unordered_map>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "query/context.hpp"
#include "query/db_accessor.hpp"
#include "query/frontend/ast/ast.hpp"
#include "query/frontend/opencypher/parser.hpp"
#include "query/frontend/semantic/symbol_generator.hpp"
#include "query/graph.hpp"
#include "query/interpret/awesome_memgraph_functions.hpp"
#include "query/interpret/eval.hpp"
#include "query/interpret/frame.hpp"
#include "query/path.hpp"
#include "query/string_helpers.hpp"
#include "query/typed_value.hpp"
#include "query/virtual_edge.hpp"
#include "query/virtual_graph.hpp"
#include "query/virtual_node.hpp"
#include "storage/v2/enum.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/storage.hpp"
#include "storage/v2/value_field.hpp"
#include "tests/unit/timezone_handler.hpp"
#include "utils/exceptions.hpp"
#include "utils/memory.hpp"
#include "utils/string.hpp"

#include "query_common.hpp"
#include "utils/temporal.hpp"

using namespace memgraph::query;
using memgraph::query::test_common::ToIntList;
using testing::ElementsAre;
using testing::UnorderedElementsAre;

namespace {

template <typename StorageType>
class ExpressionEvaluatorTest : public ::testing::Test {
 protected:
  memgraph::storage::Config config;
  std::unique_ptr<memgraph::storage::Storage> db;
  std::unique_ptr<memgraph::storage::Storage::Accessor> storage_dba;
  memgraph::query::DbAccessor dba;

  AstStorage storage;
  memgraph::utils::MonotonicBufferResource mem{1024};
  ExecutionContext execution_context;
  EvaluationContext &ctx = execution_context.evaluation_context;
  SymbolTable &symbol_table = execution_context.symbol_table;

  Frame frame{128};
  ExpressionEvaluator eval{&frame, execution_context, memgraph::storage::View::OLD};

  ExpressionEvaluatorTest()
      : db(new StorageType(config)),
        storage_dba(db->Access(memgraph::storage::WRITE)),
        dba(storage_dba.get()),
        execution_context{.db_accessor = &dba,
                          .evaluation_context = {.memory = &mem, .timestamp = memgraph::query::QueryTimestamp()}} {}

  Identifier *CreateIdentifierWithValue(std::string name, const TypedValue &value) {
    auto id = storage.template Create<Identifier>(name, true);
    auto symbol = symbol_table.CreateSymbol(name, true);
    id->MapTo(symbol);
    auto frame_writer = FrameWriter(frame, nullptr, ctx.memory);
    frame_writer.Write(symbol, value);
    return id;
  }

  SubqueryExpression *CreateSubqueryWithValue(std::string name, TypedValue &&value) {
    auto id = storage.template Create<SubqueryExpression>();
    auto symbol = symbol_table.CreateSymbol(name, true);
    id->MapTo(symbol);
    auto frame_writer = FrameWriter(frame, nullptr, ctx.memory);
    frame_writer.Write(symbol, std::move(value));
    return id;
  }

  template <class TExpression>
  auto Eval(TExpression *expr) {
    ctx.properties = NamesToProperties(storage.properties_, &dba);
    ctx.labels = NamesToLabels(storage.labels_, &dba);
    ctx.edgetypes = NamesToEdgeTypes(storage.edge_types_, &dba);
    auto value = expr->Accept(eval);
    EXPECT_EQ(value.get_allocator().resource(), &mem) << "ExpressionEvaluator must use the MemoryResource from "
                                                         "EvaluationContext for allocations!";
    return value;
  }
};

using StorageTypes = ::testing::Types<memgraph::storage::InMemoryStorage>;
TYPED_TEST_SUITE(ExpressionEvaluatorTest, StorageTypes);

TYPED_TEST(ExpressionEvaluatorTest, OrOperator) {
  auto *op = this->storage.template Create<OrOperator>(this->storage.template Create<PrimitiveLiteral>(true),
                                                       this->storage.template Create<PrimitiveLiteral>(false));
  auto val1 = this->Eval(op);
  ASSERT_EQ(val1.ValueBool(), true);
  op = this->storage.template Create<OrOperator>(this->storage.template Create<PrimitiveLiteral>(true),
                                                 this->storage.template Create<PrimitiveLiteral>(true));
  auto val2 = this->Eval(op);
  ASSERT_EQ(val2.ValueBool(), true);
}

TYPED_TEST(ExpressionEvaluatorTest, XorOperator) {
  auto *op = this->storage.template Create<XorOperator>(this->storage.template Create<PrimitiveLiteral>(true),
                                                        this->storage.template Create<PrimitiveLiteral>(false));
  auto val1 = this->Eval(op);
  ASSERT_EQ(val1.ValueBool(), true);
  op = this->storage.template Create<XorOperator>(this->storage.template Create<PrimitiveLiteral>(true),
                                                  this->storage.template Create<PrimitiveLiteral>(true));
  auto val2 = this->Eval(op);
  ASSERT_EQ(val2.ValueBool(), false);
}

TYPED_TEST(ExpressionEvaluatorTest, AndOperator) {
  auto *op = this->storage.template Create<AndOperator>(this->storage.template Create<PrimitiveLiteral>(true),
                                                        this->storage.template Create<PrimitiveLiteral>(true));
  auto val1 = this->Eval(op);
  ASSERT_EQ(val1.ValueBool(), true);
  op = this->storage.template Create<AndOperator>(this->storage.template Create<PrimitiveLiteral>(false),
                                                  this->storage.template Create<PrimitiveLiteral>(true));
  auto val2 = this->Eval(op);
  ASSERT_EQ(val2.ValueBool(), false);
}

TYPED_TEST(ExpressionEvaluatorTest, AndOperatorShortCircuit) {
  {
    auto *op = this->storage.template Create<AndOperator>(this->storage.template Create<PrimitiveLiteral>(false),
                                                          this->storage.template Create<PrimitiveLiteral>(5));
    auto value = this->Eval(op);
    EXPECT_EQ(value.ValueBool(), false);
  }
  {
    auto *op = this->storage.template Create<AndOperator>(this->storage.template Create<PrimitiveLiteral>(5),
                                                          this->storage.template Create<PrimitiveLiteral>(false));
    // We are evaluating left to right, so we don't short circuit here and
    // raise due to `5`. This differs from neo4j, where they evaluate both
    // sides and return `false` without checking for type of the first
    // expression.
    EXPECT_THROW(this->Eval(op), QueryRuntimeException);
  }
}

TYPED_TEST(ExpressionEvaluatorTest, AndExistsOperatorShortCircuit) {
  {
    std::function<void(TypedValue *)> my_func = [](TypedValue * /*return_value*/) {
      throw QueryRuntimeException("This should not be evaluated");
    };
    TypedValue func_should_not_evaluate{std::move(my_func)};

    auto *op = this->storage.template Create<AndOperator>(
        this->storage.template Create<PrimitiveLiteral>(false),
        this->CreateSubqueryWithValue("anon1", std::move(func_should_not_evaluate)));
    auto value = this->Eval(op);
    EXPECT_EQ(value.ValueBool(), false);
  }
  {
    std::function<void(TypedValue *)> my_func = [memory = this->ctx.memory](TypedValue *return_value) {
      *return_value = TypedValue(false, memory);
    };
    TypedValue should_evaluate{std::move(my_func)};

    auto *op =
        this->storage.template Create<AndOperator>(this->storage.template Create<PrimitiveLiteral>(true),
                                                   this->CreateSubqueryWithValue("anon1", std::move(should_evaluate)));
    auto value = this->Eval(op);
    EXPECT_EQ(value.ValueBool(), false);
  }
}

TYPED_TEST(ExpressionEvaluatorTest, ExistsReadsAForcedBoolFold) {
  // A deferred fold leaves a closure in the frame slot for the Filter to call; a forced one leaves the answer itself,
  // because the RollUpApply below already ran the branch. Both spellings have to evaluate.
  {
    auto *exists = this->CreateSubqueryWithValue("anon1", TypedValue(true, this->ctx.memory));
    EXPECT_EQ(this->Eval(exists).ValueBool(), true);
  }
  {
    auto *exists = this->CreateSubqueryWithValue("anon2", TypedValue(false, this->ctx.memory));
    EXPECT_EQ(this->Eval(exists).ValueBool(), false);
  }
}

TYPED_TEST(ExpressionEvaluatorTest, SubqueryReadsAForcedCountFold) {
  // The count fold writes an integer where the bool fold writes a bool, and both are read from the same slot by the
  // same visitor, so the integer arm needs its own case.
  auto *count = this->CreateSubqueryWithValue("anon1", TypedValue(int64_t{3}, this->ctx.memory));
  count->fold_ = memgraph::query::SubqueryExpression::Fold::kCount;
  EXPECT_EQ(this->Eval(count).ValueInt(), 3);
}

TYPED_TEST(ExpressionEvaluatorTest, SubqueryReadsAForcedListFold) {
  // COLLECT's forced fold writes a list into the same slot, so the visitor needs a list arm too - and the empty list
  // has to come back as an empty list, which is what a body with no rows leaves there.
  auto *collected = this->CreateSubqueryWithValue(
      "anon1", TypedValue(std::vector<TypedValue>{TypedValue(int64_t{1}), TypedValue(int64_t{2})}, this->ctx.memory));
  collected->fold_ = memgraph::query::SubqueryExpression::Fold::kList;
  auto value = this->Eval(collected);
  ASSERT_TRUE(value.IsList());
  ASSERT_EQ(value.ValueList().size(), 2U);
  EXPECT_EQ(value.ValueList()[0].ValueInt(), 1);
  EXPECT_EQ(value.ValueList()[1].ValueInt(), 2);

  auto *empty = this->CreateSubqueryWithValue("anon2", TypedValue(std::vector<TypedValue>{}, this->ctx.memory));
  empty->fold_ = memgraph::query::SubqueryExpression::Fold::kList;
  auto empty_value = this->Eval(empty);
  ASSERT_TRUE(empty_value.IsList());
  EXPECT_TRUE(empty_value.ValueList().empty());
}

TYPED_TEST(ExpressionEvaluatorTest, SubqueryRefusesAnUnexpectedFrameValueByConstruct) {
  // Neither a value nor a closure. Asserting the type alone would pass with either fold, so the construct name in the
  // message is the whole point of the test.
  auto expect_named = [this](memgraph::query::SubqueryExpression::Fold fold, std::string_view construct) {
    auto *subquery = this->CreateSubqueryWithValue("anon1", TypedValue("not a fold", this->ctx.memory));
    subquery->fold_ = fold;
    try {
      this->Eval(subquery);
      FAIL() << "expected a throw for " << construct;
    } catch (const QueryRuntimeException &e) {
      EXPECT_NE(std::string(e.what()).find(construct), std::string::npos)
          << "the message should name " << construct << ", got: " << e.what();
    }
  };

  expect_named(memgraph::query::SubqueryExpression::Fold::kCount, "COUNT");
  expect_named(memgraph::query::SubqueryExpression::Fold::kBool, "EXISTS");
  expect_named(memgraph::query::SubqueryExpression::Fold::kList, "COLLECT");
}

TYPED_TEST(ExpressionEvaluatorTest, AndOperatorNull) {
  {
    // Null doesn't short circuit
    auto *op = this->storage.template Create<AndOperator>(
        this->storage.template Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue()),
        this->storage.template Create<PrimitiveLiteral>(5));
    EXPECT_THROW(this->Eval(op), QueryRuntimeException);
  }
  {
    auto *op = this->storage.template Create<AndOperator>(
        this->storage.template Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue()),
        this->storage.template Create<PrimitiveLiteral>(true));
    auto value = this->Eval(op);
    EXPECT_TRUE(value.IsNull());
  }
  {
    auto *op = this->storage.template Create<AndOperator>(
        this->storage.template Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue()),
        this->storage.template Create<PrimitiveLiteral>(false));
    auto value = this->Eval(op);
    ASSERT_TRUE(value.IsBool());
    EXPECT_EQ(value.ValueBool(), false);
  }
}

TYPED_TEST(ExpressionEvaluatorTest, AdditionOperator) {
  auto *op = this->storage.template Create<AdditionOperator>(this->storage.template Create<PrimitiveLiteral>(2),
                                                             this->storage.template Create<PrimitiveLiteral>(3));
  auto value = this->Eval(op);
  ASSERT_EQ(value.ValueInt(), 5);
}

TYPED_TEST(ExpressionEvaluatorTest, SubtractionOperator) {
  auto *op = this->storage.template Create<SubtractionOperator>(this->storage.template Create<PrimitiveLiteral>(2),
                                                                this->storage.template Create<PrimitiveLiteral>(3));
  auto value = this->Eval(op);
  ASSERT_EQ(value.ValueInt(), -1);
}

TYPED_TEST(ExpressionEvaluatorTest, MultiplicationOperator) {
  auto *op = this->storage.template Create<MultiplicationOperator>(this->storage.template Create<PrimitiveLiteral>(2),
                                                                   this->storage.template Create<PrimitiveLiteral>(3));
  auto value = this->Eval(op);
  ASSERT_EQ(value.ValueInt(), 6);
}

TYPED_TEST(ExpressionEvaluatorTest, DivisionOperator) {
  auto *op = this->storage.template Create<DivisionOperator>(this->storage.template Create<PrimitiveLiteral>(50),
                                                             this->storage.template Create<PrimitiveLiteral>(10));
  auto value = this->Eval(op);
  ASSERT_EQ(value.ValueInt(), 5);
}

TYPED_TEST(ExpressionEvaluatorTest, ModOperator) {
  auto *op = this->storage.template Create<ModOperator>(this->storage.template Create<PrimitiveLiteral>(65),
                                                        this->storage.template Create<PrimitiveLiteral>(10));
  auto value = this->Eval(op);
  ASSERT_EQ(value.ValueInt(), 5);
}

TYPED_TEST(ExpressionEvaluatorTest, ExponentiationOperator) {
  auto *op = this->storage.template Create<ExponentiationOperator>(
      this->storage.template Create<PrimitiveLiteral>(2.0), this->storage.template Create<PrimitiveLiteral>(3.0));
  auto val1 = this->Eval(op);
  ASSERT_EQ(val1.ValueDouble(), 8.0);

  // `a ^ b` always yields a double, even if both `a` and `b` are integers.
  op = this->storage.template Create<ExponentiationOperator>(this->storage.template Create<PrimitiveLiteral>(3),
                                                             this->storage.template Create<PrimitiveLiteral>(4));
  auto val2 = this->Eval(op);
  ASSERT_EQ(val2.ValueDouble(), 81.0);
}

TYPED_TEST(ExpressionEvaluatorTest, EqualOperator) {
  auto *op = this->storage.template Create<EqualOperator>(this->storage.template Create<PrimitiveLiteral>(10),
                                                          this->storage.template Create<PrimitiveLiteral>(15));
  auto val1 = this->Eval(op);
  ASSERT_EQ(val1.ValueBool(), false);
  op = this->storage.template Create<EqualOperator>(this->storage.template Create<PrimitiveLiteral>(15),
                                                    this->storage.template Create<PrimitiveLiteral>(15));
  auto val2 = this->Eval(op);
  ASSERT_EQ(val2.ValueBool(), true);
  op = this->storage.template Create<EqualOperator>(this->storage.template Create<PrimitiveLiteral>(20),
                                                    this->storage.template Create<PrimitiveLiteral>(15));
  auto val3 = this->Eval(op);
  ASSERT_EQ(val3.ValueBool(), false);
}

TYPED_TEST(ExpressionEvaluatorTest, NotEqualOperator) {
  auto *op = this->storage.template Create<NotEqualOperator>(this->storage.template Create<PrimitiveLiteral>(10),
                                                             this->storage.template Create<PrimitiveLiteral>(15));
  auto val1 = this->Eval(op);
  ASSERT_EQ(val1.ValueBool(), true);
  op = this->storage.template Create<NotEqualOperator>(this->storage.template Create<PrimitiveLiteral>(15),
                                                       this->storage.template Create<PrimitiveLiteral>(15));
  auto val2 = this->Eval(op);
  ASSERT_EQ(val2.ValueBool(), false);
  op = this->storage.template Create<NotEqualOperator>(this->storage.template Create<PrimitiveLiteral>(20),
                                                       this->storage.template Create<PrimitiveLiteral>(15));
  auto val3 = this->Eval(op);
  ASSERT_EQ(val3.ValueBool(), true);
}

TYPED_TEST(ExpressionEvaluatorTest, LessOperator) {
  auto *op = this->storage.template Create<LessOperator>(this->storage.template Create<PrimitiveLiteral>(10),
                                                         this->storage.template Create<PrimitiveLiteral>(15));
  auto val1 = this->Eval(op);
  ASSERT_EQ(val1.ValueBool(), true);
  op = this->storage.template Create<LessOperator>(this->storage.template Create<PrimitiveLiteral>(15),
                                                   this->storage.template Create<PrimitiveLiteral>(15));
  auto val2 = this->Eval(op);
  ASSERT_EQ(val2.ValueBool(), false);
  op = this->storage.template Create<LessOperator>(this->storage.template Create<PrimitiveLiteral>(20),
                                                   this->storage.template Create<PrimitiveLiteral>(15));
  auto val3 = this->Eval(op);
  ASSERT_EQ(val3.ValueBool(), false);
}

TYPED_TEST(ExpressionEvaluatorTest, GreaterOperator) {
  auto *op = this->storage.template Create<GreaterOperator>(this->storage.template Create<PrimitiveLiteral>(10),
                                                            this->storage.template Create<PrimitiveLiteral>(15));
  auto val1 = this->Eval(op);
  ASSERT_EQ(val1.ValueBool(), false);
  op = this->storage.template Create<GreaterOperator>(this->storage.template Create<PrimitiveLiteral>(15),
                                                      this->storage.template Create<PrimitiveLiteral>(15));
  auto val2 = this->Eval(op);
  ASSERT_EQ(val2.ValueBool(), false);
  op = this->storage.template Create<GreaterOperator>(this->storage.template Create<PrimitiveLiteral>(20),
                                                      this->storage.template Create<PrimitiveLiteral>(15));
  auto val3 = this->Eval(op);
  ASSERT_EQ(val3.ValueBool(), true);
}

TYPED_TEST(ExpressionEvaluatorTest, LessEqualOperator) {
  auto *op = this->storage.template Create<LessEqualOperator>(this->storage.template Create<PrimitiveLiteral>(10),
                                                              this->storage.template Create<PrimitiveLiteral>(15));
  auto val1 = this->Eval(op);
  ASSERT_EQ(val1.ValueBool(), true);
  op = this->storage.template Create<LessEqualOperator>(this->storage.template Create<PrimitiveLiteral>(15),
                                                        this->storage.template Create<PrimitiveLiteral>(15));
  auto val2 = this->Eval(op);
  ASSERT_EQ(val2.ValueBool(), true);
  op = this->storage.template Create<LessEqualOperator>(this->storage.template Create<PrimitiveLiteral>(20),
                                                        this->storage.template Create<PrimitiveLiteral>(15));
  auto val3 = this->Eval(op);
  ASSERT_EQ(val3.ValueBool(), false);
}

TYPED_TEST(ExpressionEvaluatorTest, GreaterEqualOperator) {
  auto *op = this->storage.template Create<GreaterEqualOperator>(this->storage.template Create<PrimitiveLiteral>(10),
                                                                 this->storage.template Create<PrimitiveLiteral>(15));
  auto val1 = this->Eval(op);
  ASSERT_EQ(val1.ValueBool(), false);
  op = this->storage.template Create<GreaterEqualOperator>(this->storage.template Create<PrimitiveLiteral>(15),
                                                           this->storage.template Create<PrimitiveLiteral>(15));
  auto val2 = this->Eval(op);
  ASSERT_EQ(val2.ValueBool(), true);
  op = this->storage.template Create<GreaterEqualOperator>(this->storage.template Create<PrimitiveLiteral>(20),
                                                           this->storage.template Create<PrimitiveLiteral>(15));
  auto val3 = this->Eval(op);
  ASSERT_EQ(val3.ValueBool(), true);
}

TYPED_TEST(ExpressionEvaluatorTest, GreaterOperatorIncompatibleOperands) {
  {
    auto *op = this->storage.template Create<GreaterOperator>(this->storage.template Create<PrimitiveLiteral>("true"),
                                                              this->storage.template Create<PrimitiveLiteral>("three"));
    auto val1 = this->Eval(op);
    ASSERT_EQ(val1.ValueBool(), true);
    // Trying to compare values of incompatible types should yield null.
  }
  {
    auto *op = this->storage.template Create<GreaterOperator>(this->storage.template Create<PrimitiveLiteral>(true),
                                                              this->storage.template Create<PrimitiveLiteral>("three"));
    auto val2 = op->Accept(this->eval);
    EXPECT_TRUE(val2.IsNull());
  }
  {
    auto *op = this->storage.template Create<GreaterOperator>(this->storage.template Create<PrimitiveLiteral>("three"),
                                                              this->storage.template Create<PrimitiveLiteral>(true));
    auto val3 = op->Accept(this->eval);
    EXPECT_TRUE(val3.IsNull());
  }
  {
    auto *op = this->storage.template Create<GreaterOperator>(this->storage.template Create<PrimitiveLiteral>(3.01),
                                                              this->storage.template Create<PrimitiveLiteral>("three"));
    auto val4 = op->Accept(this->eval);
    EXPECT_TRUE(val4.IsNull());
  }
  {
    auto *op = this->storage.template Create<GreaterOperator>(this->storage.template Create<PrimitiveLiteral>("three"),
                                                              this->storage.template Create<PrimitiveLiteral>(3.01));
    auto val5 = op->Accept(this->eval);
    EXPECT_TRUE(val5.IsNull());
  }
  {
    auto *op = this->storage.template Create<GreaterOperator>(this->storage.template Create<PrimitiveLiteral>(false),
                                                              this->storage.template Create<PrimitiveLiteral>(3.01));
    auto val6 = op->Accept(this->eval);
    EXPECT_TRUE(val6.IsNull());
  }
  {
    auto *list_literal = this->storage.template Create<ListLiteral>(
        std::vector<Expression *>{this->storage.template Create<PrimitiveLiteral>(1),
                                  this->storage.template Create<PrimitiveLiteral>(2),
                                  this->storage.template Create<PrimitiveLiteral>("a")});

    auto *op = this->storage.template Create<GreaterOperator>(this->storage.template Create<PrimitiveLiteral>("three"),
                                                              list_literal);
    auto val7 = op->Accept(this->eval);
    EXPECT_TRUE(val7.IsNull());
  }
}

TYPED_TEST(ExpressionEvaluatorTest, InListOperatorAnswersEachSpecifiedPairing) {
  // The membership operator has a specified answer for every pairing of a sought value and a list
  // that involves a Null, and the rule behind them is that a value known to be present is present
  // whatever else the list holds, a value not present is undecided if the list holds a Null, and
  // the empty list holds nothing and so decides against everything.
  //
  // The operator reaches these two ways, filling the cached set on the first row and reading an
  // already-filled one on every row after, and the answers have to agree. Both are taken here,
  // which is why the pairings are listed in one place rather than left spread over the tests that
  // reach them incidentally.
  auto const literal = [this](int64_t value) { return this->storage.template Create<PrimitiveLiteral>(value); };
  auto const null_literal = [this] {
    return this->storage.template Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue());
  };
  auto const list_of = [this](std::vector<Expression *> elements) {
    return this->storage.template Create<ListLiteral>(std::move(elements));
  };
  auto const in = [this](Expression *probe, Expression *list) {
    return this->storage.template Create<InListOperator>(probe, list);
  };

  enum class Answer { kTrue, kFalse, kNull };

  auto const check = [this](InListOperator *op, Answer expected, std::string_view what) {
    auto const matches = [expected, what](TypedValue const &value) {
      switch (expected) {
        case Answer::kTrue:
          ASSERT_TRUE(value.IsBool()) << what;
          EXPECT_TRUE(value.ValueBool()) << what;
          break;
        case Answer::kFalse:
          ASSERT_TRUE(value.IsBool()) << what;
          EXPECT_FALSE(value.ValueBool()) << what;
          break;
        case Answer::kNull:
          EXPECT_TRUE(value.IsNull()) << what;
          break;
      }
    };
    // Without a tracked key the list is read element by element on every row.
    matches(this->Eval(op));

    // With one, the first row fills the set and the second reads it.
    FrameChangeCollector collector;
    collector.AddInListKey(memgraph::utils::GetFrameChangeId(*op));
    ExpressionEvaluator caching{&this->frame, this->execution_context, memgraph::storage::View::OLD, &collector};
    matches(op->Accept(caching));
    matches(op->Accept(caching));
  };

  check(in(literal(2), list_of({literal(1), literal(2), literal(3)})), Answer::kTrue, "2 IN [1, 2, 3]");
  check(in(literal(2), list_of({literal(1), null_literal(), literal(3)})), Answer::kNull, "2 IN [1, null, 3]");
  check(in(literal(2), list_of({literal(1), literal(2), null_literal()})), Answer::kTrue, "2 IN [1, 2, null]");
  // A value sitting past the Null is still found, so the Null does not end the part of the list
  // that has to be searched.
  check(in(literal(5), list_of({literal(1), literal(2), null_literal(), literal(5)})),
        Answer::kTrue,
        "5 IN [1, 2, null, 5]");
  check(in(literal(2), list_of({literal(1)})), Answer::kFalse, "2 IN [1]");
  check(in(literal(2), list_of({})), Answer::kFalse, "2 IN []");
  check(in(null_literal(), list_of({literal(1), literal(2), literal(3)})), Answer::kNull, "null IN [1, 2, 3]");
  check(in(null_literal(), list_of({literal(1), null_literal(), literal(3)})), Answer::kNull, "null IN [1, null, 3]");
  check(in(null_literal(), list_of({})), Answer::kFalse, "null IN []");
}

TYPED_TEST(ExpressionEvaluatorTest, InListOperatorOverContainersHoldingNull) {
  // A membership test asks equality of each element, so it inherits equality's
  // answer: undecided against anything holding a Null that it does not
  // otherwise differ from. The set the operator caches the list in answers by
  // equivalence, which cannot say that, so these read the list element by
  // element instead.
  auto const list_of = [this](std::vector<Expression *> elements) {
    return this->storage.template Create<ListLiteral>(std::move(elements));
  };
  auto const null_literal = [this] {
    return this->storage.template Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue());
  };
  auto const in = [this](Expression *probe, Expression *list) {
    return this->storage.template Create<InListOperator>(probe, list);
  };

  {
    // The probe and the only element are the same shape and hold a Null.
    auto value = this->Eval(in(list_of({null_literal()}), list_of({list_of({null_literal()})})));
    EXPECT_TRUE(value.IsNull());
  }
  auto *probe_without_a_null =
      in(list_of({this->storage.template Create<PrimitiveLiteral>(1)}),
         list_of({list_of({null_literal()}), list_of({this->storage.template Create<PrimitiveLiteral>(2)})}));
  {
    // The probe holds no Null, but an element it does not otherwise differ from
    // does.
    EXPECT_TRUE(this->Eval(probe_without_a_null).IsNull());
  }
  // The operator caches the list only when the query tracks the key, which the
  // evaluator above does not do. These read the same expressions through an
  // evaluator that does, so the answer cannot depend on whether the list was
  // cached.
  auto const eval_with_the_list_cached = [this](InListOperator *op) {
    FrameChangeCollector collector;
    collector.AddInListKey(memgraph::utils::GetFrameChangeId(*op));
    ExpressionEvaluator caching{&this->frame, this->execution_context, memgraph::storage::View::OLD, &collector};
    return op->Accept(caching);
  };

  {
    // The same, with the list cached. A lookup would report the probe absent,
    // because no element is equivalent to it.
    EXPECT_TRUE(eval_with_the_list_cached(probe_without_a_null).IsNull());
  }
  {
    // The list holds no Null, so it is cached, and the probe holds one. A
    // lookup reports the probe absent where equality cannot decide it.
    auto *op = in(list_of({null_literal()}),
                  list_of({list_of({this->storage.template Create<PrimitiveLiteral>(1)}),
                           list_of({this->storage.template Create<PrimitiveLiteral>(2)})}));
    EXPECT_TRUE(this->Eval(op).IsNull());
    EXPECT_TRUE(eval_with_the_list_cached(op).IsNull());
  }
  {
    // The same, but no element is even the same length, so the Null decides
    // nothing and the answer is settled.
    auto *op = in(list_of({null_literal()}),
                  list_of({list_of({this->storage.template Create<PrimitiveLiteral>(1),
                                    this->storage.template Create<PrimitiveLiteral>(2)})}));
    EXPECT_EQ(this->Eval(op).ValueBool(), false);
    EXPECT_EQ(eval_with_the_list_cached(op).ValueBool(), false);
  }
  {
    // An element holding a Null below its top level costs the set its exactness, so the list is
    // read element by element however the key is tracked.
    auto *op = in(list_of({null_literal()}), list_of({list_of({null_literal()})}));
    EXPECT_TRUE(this->Eval(op).IsNull());
    EXPECT_TRUE(eval_with_the_list_cached(op).IsNull());
  }
  {
    // Nothing holds a Null, so the answer is decided and the set may be read.
    auto value = this->Eval(in(list_of({this->storage.template Create<PrimitiveLiteral>(1)}),
                               list_of({list_of({this->storage.template Create<PrimitiveLiteral>(1)}),
                                        list_of({this->storage.template Create<PrimitiveLiteral>(2)})})));
    EXPECT_EQ(value.ValueBool(), true);
  }
  {
    auto value = this->Eval(in(list_of({this->storage.template Create<PrimitiveLiteral>(3)}),
                               list_of({list_of({this->storage.template Create<PrimitiveLiteral>(1)}),
                                        list_of({this->storage.template Create<PrimitiveLiteral>(2)})})));
    EXPECT_EQ(value.ValueBool(), false);
  }

  // Every row after the first reads a set that is already populated, which is a different path
  // through the operator than the row that fills it. These take both.
  auto const eval_twice_through_one_collector = [this](InListOperator *op) {
    FrameChangeCollector collector;
    collector.AddInListKey(memgraph::utils::GetFrameChangeId(*op));
    ExpressionEvaluator caching{&this->frame, this->execution_context, memgraph::storage::View::OLD, &collector};
    auto const filling_the_set = op->Accept(caching);
    auto const reading_it = op->Accept(caching);
    EXPECT_EQ(filling_the_set.type(), reading_it.type());
    return reading_it;
  };
  auto const literal = [this](int value) { return this->storage.template Create<PrimitiveLiteral>(value); };

  {
    // A top-level Null element keeps the set exact: whether the list holds one is answered from
    // what was recorded when it was cached, so the sought value the list does hold is still found
    // by the one lookup.
    auto *op = in(literal(1), list_of({literal(1), null_literal()}));
    EXPECT_EQ(this->Eval(op).ValueBool(), true);
    EXPECT_EQ(eval_twice_through_one_collector(op).ValueBool(), true);
  }
  {
    // And one the list does not hold is left undecided by that Null rather than answered absent.
    auto *op = in(literal(3), list_of({literal(1), null_literal()}));
    EXPECT_TRUE(this->Eval(op).IsNull());
    EXPECT_TRUE(eval_twice_through_one_collector(op).IsNull());
  }
  {
    // With no Null anywhere the set decides both answers on its own.
    auto *present = in(literal(2), list_of({literal(1), literal(2)}));
    EXPECT_EQ(eval_twice_through_one_collector(present).ValueBool(), true);
    auto *absent = in(literal(3), list_of({literal(1), literal(2)}));
    EXPECT_EQ(eval_twice_through_one_collector(absent).ValueBool(), false);
  }
}

TYPED_TEST(ExpressionEvaluatorTest, InListOperatorOverValuesHoldingANaN) {
  // A membership test asks equality of each element, and a NaN is equal to
  // nothing, itself included, so a list holding one holds nothing a NaN is a
  // member of. The set the operator caches the list in answers by equivalence,
  // which holds two NaNs alike so that a hash container can find an entry
  // again, so a lookup there reports a member the equality has none of.
  auto const nan = [this] {
    return this->storage.template Create<PrimitiveLiteral>(std::numeric_limits<double>::quiet_NaN());
  };
  auto const number = [this](double value) { return this->storage.template Create<PrimitiveLiteral>(value); };
  auto const list_of = [this](std::vector<Expression *> elements) {
    return this->storage.template Create<ListLiteral>(std::move(elements));
  };
  auto const in = [this](Expression *probe, Expression *list) {
    return this->storage.template Create<InListOperator>(probe, list);
  };
  // Filling the set and reading an already-filled one are different paths
  // through the operator, and every row after the first takes the second.
  auto const eval_twice_through_one_collector = [this](InListOperator *op) {
    FrameChangeCollector collector;
    collector.AddInListKey(memgraph::utils::GetFrameChangeId(*op));
    ExpressionEvaluator caching{&this->frame, this->execution_context, memgraph::storage::View::OLD, &collector};
    auto const filling_the_set = op->Accept(caching);
    auto const reading_it = op->Accept(caching);
    EXPECT_EQ(filling_the_set.type(), reading_it.type());
    return reading_it;
  };

  {
    // The sought value and the only element are both NaNs.
    auto *op = in(nan(), list_of({nan()}));
    EXPECT_EQ(this->Eval(op).ValueBool(), false);
    EXPECT_EQ(eval_twice_through_one_collector(op).ValueBool(), false);
  }
  {
    // A number beside the NaN still answers for itself, so the whole list is
    // not simply being refused.
    auto *sought_nan = in(nan(), list_of({number(1.0), nan()}));
    EXPECT_EQ(this->Eval(sought_nan).ValueBool(), false);
    EXPECT_EQ(eval_twice_through_one_collector(sought_nan).ValueBool(), false);

    auto *sought_number = in(number(1.0), list_of({number(1.0), nan()}));
    EXPECT_EQ(this->Eval(sought_number).ValueBool(), true);
    EXPECT_EQ(eval_twice_through_one_collector(sought_number).ValueBool(), true);

    auto *absent_number = in(number(2.0), list_of({number(1.0), nan()}));
    EXPECT_EQ(this->Eval(absent_number).ValueBool(), false);
    EXPECT_EQ(eval_twice_through_one_collector(absent_number).ValueBool(), false);
  }
  {
    // A list holding no NaN keeps the set exact, and a NaN sought in one is
    // absent rather than undecided, so the lookup answers it without the loop.
    auto *op = in(nan(), list_of({number(1.0), number(2.0)}));
    EXPECT_EQ(this->Eval(op).ValueBool(), false);
    EXPECT_EQ(eval_twice_through_one_collector(op).ValueBool(), false);
  }
  {
    // A NaN below the top level of an element is no more a member than one at
    // it, and the walk has to reach it.
    auto *op = in(list_of({nan()}), list_of({list_of({nan()})}));
    EXPECT_EQ(this->Eval(op).ValueBool(), false);
    EXPECT_EQ(eval_twice_through_one_collector(op).ValueBool(), false);
  }
  {
    // A point carries its coordinates as doubles, so one holding a NaN is a
    // member of nothing either.
    auto const nan_point = [this] {
      return this->storage.template Create<PrimitiveLiteral>(
          memgraph::storage::ExternalPropertyValue(memgraph::storage::Point2d{
              memgraph::storage::CoordinateReferenceSystem::WGS84_2d, std::numeric_limits<double>::quiet_NaN(), 1.0}));
    };
    auto *op = in(nan_point(), list_of({nan_point()}));
    EXPECT_EQ(this->Eval(op).ValueBool(), false);
    EXPECT_EQ(eval_twice_through_one_collector(op).ValueBool(), false);
  }
}

TYPED_TEST(ExpressionEvaluatorTest, InListOperatorWhereTheSoughtValueIsNullOnALaterRow) {
  // A filter reads one membership test over every row, so a row whose sought
  // value is Null arrives after rows that filled the set. That row takes the
  // path that reads the set rather than the one that fills it, and a lookup
  // there can only report present or absent. Membership of a Null in a list
  // holding anything is undecided, and `NOT` of it stays undecided, so a row no
  // filter can judge is kept by neither.
  auto *sought = this->storage.template Create<Identifier>("v", true);
  auto const sought_symbol = this->symbol_table.CreateSymbol("v", true);
  sought->MapTo(sought_symbol);
  auto const bind = [this, sought_symbol](TypedValue value) {
    auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
    frame_writer.Write(sought_symbol, value);
  };

  auto *op = this->storage.template Create<InListOperator>(
      sought,
      this->storage.template Create<ListLiteral>(
          std::vector<Expression *>{this->storage.template Create<PrimitiveLiteral>(10)}));
  auto *negated = this->storage.template Create<NotOperator>(op);

  FrameChangeCollector collector;
  collector.AddInListKey(memgraph::utils::GetFrameChangeId(*op));
  ExpressionEvaluator caching{&this->frame, this->execution_context, memgraph::storage::View::OLD, &collector};

  bind(TypedValue(10));
  EXPECT_EQ(op->Accept(caching).ValueBool(), true);
  EXPECT_EQ(negated->Accept(caching).ValueBool(), false);

  bind(TypedValue());
  EXPECT_TRUE(op->Accept(caching).IsNull());
  EXPECT_TRUE(negated->Accept(caching).IsNull());

  bind(TypedValue(11));
  EXPECT_EQ(op->Accept(caching).ValueBool(), false);
  EXPECT_EQ(negated->Accept(caching).ValueBool(), true);
}

TYPED_TEST(ExpressionEvaluatorTest, InListOperator) {
  auto *list_literal = this->storage.template Create<ListLiteral>(
      std::vector<Expression *>{this->storage.template Create<PrimitiveLiteral>(1),
                                this->storage.template Create<PrimitiveLiteral>(2),
                                this->storage.template Create<PrimitiveLiteral>("a")});
  {
    // Element exists in list.
    auto *op =
        this->storage.template Create<InListOperator>(this->storage.template Create<PrimitiveLiteral>(2), list_literal);
    auto value = this->Eval(op);
    EXPECT_EQ(value.ValueBool(), true);
  }
  {
    // Element doesn't exist in list.
    auto *op = this->storage.template Create<InListOperator>(this->storage.template Create<PrimitiveLiteral>("x"),
                                                             list_literal);
    auto value = this->Eval(op);
    EXPECT_EQ(value.ValueBool(), false);
  }
  {
    auto *list_literal = this->storage.template Create<ListLiteral>(std::vector<Expression *>{
        this->storage.template Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue()),
        this->storage.template Create<PrimitiveLiteral>(2),
        this->storage.template Create<PrimitiveLiteral>("a")});
    // Element doesn't exist in list with null element.
    auto *op = this->storage.template Create<InListOperator>(this->storage.template Create<PrimitiveLiteral>("x"),
                                                             list_literal);
    auto value = this->Eval(op);
    EXPECT_TRUE(value.IsNull());
  }
  {
    // Null list.
    auto *op = this->storage.template Create<InListOperator>(
        this->storage.template Create<PrimitiveLiteral>("x"),
        this->storage.template Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue()));
    auto value = this->Eval(op);
    EXPECT_TRUE(value.IsNull());
  }
  {
    // Null literal.
    auto *op = this->storage.template Create<InListOperator>(
        this->storage.template Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue()), list_literal);
    auto value = this->Eval(op);
    EXPECT_TRUE(value.IsNull());
  }
  {
    // Null literal, empty list.
    auto *op = this->storage.template Create<InListOperator>(
        this->storage.template Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue()),
        this->storage.template Create<ListLiteral>(std::vector<Expression *>()));
    auto value = this->Eval(op);
    EXPECT_FALSE(value.ValueBool());
  }
}

TYPED_TEST(ExpressionEvaluatorTest, ListIndexing) {
  auto *list_literal = this->storage.template Create<ListLiteral>(
      std::vector<Expression *>{this->storage.template Create<PrimitiveLiteral>(1),
                                this->storage.template Create<PrimitiveLiteral>(2),
                                this->storage.template Create<PrimitiveLiteral>(3),
                                this->storage.template Create<PrimitiveLiteral>(4)});
  {
    // Legal indexing.
    auto *op = this->storage.template Create<SubscriptOperator>(list_literal,
                                                                this->storage.template Create<PrimitiveLiteral>(2));
    auto value = this->Eval(op);
    EXPECT_EQ(value.ValueInt(), 3);
  }
  {
    // Out of bounds indexing.
    auto *op = this->storage.template Create<SubscriptOperator>(list_literal,
                                                                this->storage.template Create<PrimitiveLiteral>(4));
    auto value = this->Eval(op);
    EXPECT_TRUE(value.IsNull());
  }
  {
    // Out of bounds indexing with negative bound.
    auto *op = this->storage.template Create<SubscriptOperator>(list_literal,
                                                                this->storage.template Create<PrimitiveLiteral>(-100));
    auto value = this->Eval(op);
    EXPECT_TRUE(value.IsNull());
  }
  {
    // Legal indexing with negative index.
    auto *op = this->storage.template Create<SubscriptOperator>(list_literal,
                                                                this->storage.template Create<PrimitiveLiteral>(-2));
    auto value = this->Eval(op);
    EXPECT_EQ(value.ValueInt(), 3);
  }
  {
    // Indexing with one operator being null.
    auto *op = this->storage.template Create<SubscriptOperator>(
        this->storage.template Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue()),
        this->storage.template Create<PrimitiveLiteral>(-2));
    auto value = this->Eval(op);
    EXPECT_TRUE(value.IsNull());
  }
  {
    // Indexing with incompatible type.
    auto *op = this->storage.template Create<SubscriptOperator>(list_literal,
                                                                this->storage.template Create<PrimitiveLiteral>("bla"));
    EXPECT_THROW(this->Eval(op), QueryRuntimeException);
  }
}

TYPED_TEST(ExpressionEvaluatorTest, MapIndexing) {
  auto *map_literal = this->storage.template Create<MapLiteral>(std::unordered_map<PropertyIx, Expression *>{
      {this->storage.GetPropertyIx("a"), this->storage.template Create<PrimitiveLiteral>(1)},
      {this->storage.GetPropertyIx("b"), this->storage.template Create<PrimitiveLiteral>(2)},
      {this->storage.GetPropertyIx("c"), this->storage.template Create<PrimitiveLiteral>(3)}});
  {
    // Legal indexing.
    auto *op = this->storage.template Create<SubscriptOperator>(map_literal,
                                                                this->storage.template Create<PrimitiveLiteral>("b"));
    auto value = this->Eval(op);
    EXPECT_EQ(value.ValueInt(), 2);
  }
  {
    // Legal indexing, non-existing key.
    auto *op = this->storage.template Create<SubscriptOperator>(map_literal,
                                                                this->storage.template Create<PrimitiveLiteral>("z"));
    auto value = this->Eval(op);
    EXPECT_TRUE(value.IsNull());
  }
  {
    // Wrong key type.
    auto *op = this->storage.template Create<SubscriptOperator>(map_literal,
                                                                this->storage.template Create<PrimitiveLiteral>(42));
    EXPECT_THROW(this->Eval(op), QueryRuntimeException);
  }
  {
    // Indexing with Null.
    auto *op = this->storage.template Create<SubscriptOperator>(
        map_literal, this->storage.template Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue()));
    auto value = this->Eval(op);
    EXPECT_TRUE(value.IsNull());
  }
}

TYPED_TEST(ExpressionEvaluatorTest, MapProjectionIndexing) {
  auto *map_variable = this->storage.template Create<MapLiteral>(std::unordered_map<PropertyIx, Expression *>{
      {this->storage.GetPropertyIx("x"), this->storage.template Create<PrimitiveLiteral>(0)}});
  auto *map_projection_literal = this->storage.template Create<MapProjectionLiteral>(
      map_variable,
      std::unordered_map<PropertyIx, Expression *>{
          {this->storage.GetPropertyIx("a"), this->storage.template Create<PrimitiveLiteral>(1)},
          {this->storage.GetPropertyIx("y"),
           this->storage.template Create<PropertyLookup>(map_variable, this->storage.GetPropertyIx("y"))}});

  {
    // Legal indexing.
    auto *op = this->storage.template Create<SubscriptOperator>(map_projection_literal,
                                                                this->storage.template Create<PrimitiveLiteral>("a"));
    auto value = this->Eval(op);
    EXPECT_EQ(value.ValueInt(), 1);
  }
  {
    // Legal indexing; property created by PropertyLookup of a non-existent map variable key
    auto *op = this->storage.template Create<SubscriptOperator>(map_projection_literal,
                                                                this->storage.template Create<PrimitiveLiteral>("y"));
    auto value = this->Eval(op);
    EXPECT_TRUE(value.IsNull());
  }
  {
    // Legal indexing, non-existing property.
    auto *op = this->storage.template Create<SubscriptOperator>(map_projection_literal,
                                                                this->storage.template Create<PrimitiveLiteral>("z"));
    auto value = this->Eval(op);
    EXPECT_TRUE(value.IsNull());
  }
  {
    // Wrong key type.
    auto *op = this->storage.template Create<SubscriptOperator>(map_projection_literal,
                                                                this->storage.template Create<PrimitiveLiteral>(42));
    EXPECT_THROW(this->Eval(op), QueryRuntimeException);
  }
  {
    // Indexing with Null.
    auto *op = this->storage.template Create<SubscriptOperator>(
        map_projection_literal,
        this->storage.template Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue()));
    auto value = this->Eval(op);
    EXPECT_TRUE(value.IsNull());
  }
}

TYPED_TEST(ExpressionEvaluatorTest, MapProjectionAllPropertiesLookupBefore) {
  // AllPropertiesLookup (.*) may contain properties whose names also occur in MapProjectionLiteral
  // The ones in MapProjectionLiteral are explicitly given and thus take precedence over those in AllPropertiesLookup
  // Test case: AllPropertiesLookup comes before the identically-named properties

  auto *map_variable = this->storage.template Create<MapLiteral>(std::unordered_map<PropertyIx, Expression *>{
      {this->storage.GetPropertyIx("x"), this->storage.template Create<PrimitiveLiteral>(0)}});
  auto *map_projection_literal = this->storage.template Create<MapProjectionLiteral>(
      map_variable,
      std::unordered_map<PropertyIx, Expression *>{
          {this->storage.GetPropertyIx("*"), this->storage.template Create<AllPropertiesLookup>(map_variable)},
          {this->storage.GetPropertyIx("x"), this->storage.template Create<PrimitiveLiteral>(1)}});

  auto *op = this->storage.template Create<SubscriptOperator>(map_projection_literal,
                                                              this->storage.template Create<PrimitiveLiteral>("x"));
  auto value = this->Eval(op);
  EXPECT_EQ(value.ValueInt(), 1);
}

TYPED_TEST(ExpressionEvaluatorTest, MapProjectionAllPropertiesLookupAfter) {
  // AllPropertiesLookup (.*) may contain properties whose names also occur in MapProjectionLiteral
  // The ones in MapProjectionLiteral are explicitly given and thus take precedence over those in AllPropertiesLookup
  // Test case: AllPropertiesLookup comes after the identically-named properties

  auto *map_variable = this->storage.template Create<MapLiteral>(std::unordered_map<PropertyIx, Expression *>{
      {this->storage.GetPropertyIx("x"), this->storage.template Create<PrimitiveLiteral>(0)}});
  auto *map_projection_literal = this->storage.template Create<MapProjectionLiteral>(
      map_variable,
      std::unordered_map<PropertyIx, Expression *>{
          {this->storage.GetPropertyIx("x"), this->storage.template Create<PrimitiveLiteral>(1)},
          {this->storage.GetPropertyIx("*"), this->storage.template Create<AllPropertiesLookup>(map_variable)}});

  auto *op = this->storage.template Create<SubscriptOperator>(map_projection_literal,
                                                              this->storage.template Create<PrimitiveLiteral>("x"));
  auto value = this->Eval(op);
  EXPECT_EQ(value.ValueInt(), 1);
}

TYPED_TEST(ExpressionEvaluatorTest, VertexAndEdgeIndexing) {
  auto edge_type = this->dba.NameToEdgeType("edge_type");
  auto prop = this->dba.NameToProperty("prop");
  auto v1 = this->dba.InsertVertex();
  auto e11 = this->dba.InsertEdge(&v1, &v1, edge_type);
  ASSERT_TRUE(e11.has_value());
  ASSERT_TRUE(v1.SetProperty(prop, memgraph::storage::PropertyValue(42)).has_value());
  ASSERT_TRUE(e11->SetProperty(prop, memgraph::storage::PropertyValue(43)).has_value());
  this->dba.AdvanceCommand();

  auto *vertex_id = this->CreateIdentifierWithValue("v1", TypedValue(v1));
  auto *edge_id = this->CreateIdentifierWithValue("e11", TypedValue(*e11));
  {
    // Legal indexing.
    auto *op1 = this->storage.template Create<SubscriptOperator>(
        vertex_id, this->storage.template Create<PrimitiveLiteral>("prop"));
    auto value1 = this->Eval(op1);
    EXPECT_EQ(value1.ValueInt(), 42);

    auto *op2 = this->storage.template Create<SubscriptOperator>(
        edge_id, this->storage.template Create<PrimitiveLiteral>("prop"));
    auto value2 = this->Eval(op2);
    EXPECT_EQ(value2.ValueInt(), 43);
  }
  {
    // Legal indexing, non-existing key.
    auto *op1 = this->storage.template Create<SubscriptOperator>(
        vertex_id, this->storage.template Create<PrimitiveLiteral>("blah"));
    auto value1 = this->Eval(op1);
    EXPECT_TRUE(value1.IsNull());

    auto *op2 = this->storage.template Create<SubscriptOperator>(
        edge_id, this->storage.template Create<PrimitiveLiteral>("blah"));
    auto value2 = this->Eval(op2);
    EXPECT_TRUE(value2.IsNull());
  }
  {
    // Wrong key type.
    auto *op1 =
        this->storage.template Create<SubscriptOperator>(vertex_id, this->storage.template Create<PrimitiveLiteral>(1));
    EXPECT_THROW(this->Eval(op1), QueryRuntimeException);

    auto *op2 =
        this->storage.template Create<SubscriptOperator>(edge_id, this->storage.template Create<PrimitiveLiteral>(1));
    EXPECT_THROW(this->Eval(op2), QueryRuntimeException);
  }
  {
    // Indexing with Null.
    auto *op1 = this->storage.template Create<SubscriptOperator>(
        vertex_id, this->storage.template Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue()));
    auto value1 = this->Eval(op1);
    EXPECT_TRUE(value1.IsNull());

    auto *op2 = this->storage.template Create<SubscriptOperator>(
        edge_id, this->storage.template Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue()));
    auto value2 = this->Eval(op2);
    EXPECT_TRUE(value2.IsNull());
  }
}

TYPED_TEST(ExpressionEvaluatorTest, TypedValueListIndexing) {
  auto list_vector = memgraph::utils::pmr::vector<TypedValue>(this->ctx.memory);
  list_vector.emplace_back("string1");
  list_vector.emplace_back("string2");

  auto *identifier = this->storage.template Create<Identifier>("n");
  auto node_symbol = this->symbol_table.CreateSymbol("n", true);
  identifier->MapTo(node_symbol);
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
  frame_writer.Write(node_symbol, TypedValue(list_vector, this->ctx.memory));

  {
    // Legal indexing.
    auto *op = this->storage.template Create<SubscriptOperator>(identifier,
                                                                this->storage.template Create<PrimitiveLiteral>(0));
    auto value = this->Eval(op);
    EXPECT_EQ(value.ValueString(), "string1");
  }
  {
    // Out of bounds indexing
    auto *op = this->storage.template Create<SubscriptOperator>(identifier,
                                                                this->storage.template Create<PrimitiveLiteral>(3));
    auto value = this->Eval(op);
    EXPECT_TRUE(value.IsNull());
  }
  {
    // Out of bounds indexing with negative bound.
    auto *op = this->storage.template Create<SubscriptOperator>(identifier,
                                                                this->storage.template Create<PrimitiveLiteral>(-100));
    auto value = this->Eval(op);
    EXPECT_TRUE(value.IsNull());
  }
  {
    // Legal indexing with negative index.
    auto *op = this->storage.template Create<SubscriptOperator>(identifier,
                                                                this->storage.template Create<PrimitiveLiteral>(-2));
    auto value = this->Eval(op);
    EXPECT_EQ(value.ValueString(), "string1");
  }
  {
    // Indexing with incompatible type.
    auto *op = this->storage.template Create<SubscriptOperator>(identifier,
                                                                this->storage.template Create<PrimitiveLiteral>("bla"));
    EXPECT_THROW(this->Eval(op), QueryRuntimeException);
  }
}

TYPED_TEST(ExpressionEvaluatorTest, ListSlicingOperator) {
  auto *list_literal = this->storage.template Create<ListLiteral>(
      std::vector<Expression *>{this->storage.template Create<PrimitiveLiteral>(1),
                                this->storage.template Create<PrimitiveLiteral>(2),
                                this->storage.template Create<PrimitiveLiteral>(3),
                                this->storage.template Create<PrimitiveLiteral>(4)});

  auto extract_ints = [](TypedValue list) {
    std::vector<int64_t> int_list;
    for (auto x : list.ValueList()) {
      int_list.push_back(x.ValueInt());
    }
    return int_list;
  };
  {
    // Legal slicing with both bounds defined.
    auto *op = this->storage.template Create<ListSlicingOperator>(list_literal,
                                                                  this->storage.template Create<PrimitiveLiteral>(2),
                                                                  this->storage.template Create<PrimitiveLiteral>(4));
    auto value = this->Eval(op);
    EXPECT_THAT(extract_ints(value), ElementsAre(3, 4));
  }
  {
    // Legal slicing with negative bound.
    auto *op = this->storage.template Create<ListSlicingOperator>(list_literal,
                                                                  this->storage.template Create<PrimitiveLiteral>(2),
                                                                  this->storage.template Create<PrimitiveLiteral>(-1));
    auto value = this->Eval(op);
    EXPECT_THAT(extract_ints(value), ElementsAre(3));
  }
  {
    // Lower bound larger than upper bound.
    auto *op = this->storage.template Create<ListSlicingOperator>(list_literal,
                                                                  this->storage.template Create<PrimitiveLiteral>(2),
                                                                  this->storage.template Create<PrimitiveLiteral>(-4));
    auto value = this->Eval(op);
    EXPECT_THAT(extract_ints(value), ElementsAre());
  }
  {
    // Bounds ouf or range.
    auto *op = this->storage.template Create<ListSlicingOperator>(list_literal,
                                                                  this->storage.template Create<PrimitiveLiteral>(-100),
                                                                  this->storage.template Create<PrimitiveLiteral>(10));
    auto value = this->Eval(op);
    EXPECT_THAT(extract_ints(value), ElementsAre(1, 2, 3, 4));
  }
  {
    // Lower bound undefined.
    auto *op = this->storage.template Create<ListSlicingOperator>(
        list_literal, nullptr, this->storage.template Create<PrimitiveLiteral>(3));
    auto value = this->Eval(op);
    EXPECT_THAT(extract_ints(value), ElementsAre(1, 2, 3));
  }
  {
    // Upper bound undefined.
    auto *op = this->storage.template Create<ListSlicingOperator>(
        list_literal, this->storage.template Create<PrimitiveLiteral>(-2), nullptr);
    auto value = this->Eval(op);
    EXPECT_THAT(extract_ints(value), ElementsAre(3, 4));
  }
  {
    // Bound of illegal type and null value bound.
    auto *op = this->storage.template Create<ListSlicingOperator>(
        list_literal,
        this->storage.template Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue()),
        this->storage.template Create<PrimitiveLiteral>("mirko"));
    EXPECT_THROW(this->Eval(op), QueryRuntimeException);
  }
  {
    // List of illegal type.
    auto *op = this->storage.template Create<ListSlicingOperator>(this->storage.template Create<PrimitiveLiteral>("a"),
                                                                  this->storage.template Create<PrimitiveLiteral>(-2),
                                                                  nullptr);
    EXPECT_THROW(this->Eval(op), QueryRuntimeException);
  }
  {
    // Null value list with undefined upper bound.
    auto *op = this->storage.template Create<ListSlicingOperator>(
        this->storage.template Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue()),
        this->storage.template Create<PrimitiveLiteral>(-2),
        nullptr);
    auto value = this->Eval(op);
    EXPECT_TRUE(value.IsNull());
    ;
  }
  {
    // Null value index.
    auto *op = this->storage.template Create<ListSlicingOperator>(
        list_literal,
        this->storage.template Create<PrimitiveLiteral>(-2),
        this->storage.template Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue()));
    auto value = this->Eval(op);
    EXPECT_TRUE(value.IsNull());
    ;
  }
}

TYPED_TEST(ExpressionEvaluatorTest, IfOperator) {
  auto *then_expression = this->storage.template Create<PrimitiveLiteral>(10);
  auto *else_expression = this->storage.template Create<PrimitiveLiteral>(20);
  {
    auto *condition_true = this->storage.template Create<EqualOperator>(
        this->storage.template Create<PrimitiveLiteral>(2), this->storage.template Create<PrimitiveLiteral>(2));
    auto *op = this->storage.template Create<IfOperator>(condition_true, then_expression, else_expression);
    auto value = this->Eval(op);
    ASSERT_EQ(value.ValueInt(), 10);
  }
  {
    auto *condition_false = this->storage.template Create<EqualOperator>(
        this->storage.template Create<PrimitiveLiteral>(2), this->storage.template Create<PrimitiveLiteral>(3));
    auto *op = this->storage.template Create<IfOperator>(condition_false, then_expression, else_expression);
    auto value = this->Eval(op);
    ASSERT_EQ(value.ValueInt(), 20);
  }
  {
    auto *condition_exception = this->storage.template Create<AdditionOperator>(
        this->storage.template Create<PrimitiveLiteral>(2), this->storage.template Create<PrimitiveLiteral>(3));
    auto *op = this->storage.template Create<IfOperator>(condition_exception, then_expression, else_expression);
    ASSERT_THROW(this->Eval(op), QueryRuntimeException);
  }
}

TYPED_TEST(ExpressionEvaluatorTest, NotOperator) {
  auto *op = this->storage.template Create<NotOperator>(this->storage.template Create<PrimitiveLiteral>(false));
  auto value = this->Eval(op);
  ASSERT_EQ(value.ValueBool(), true);
}

TYPED_TEST(ExpressionEvaluatorTest, UnaryPlusOperator) {
  auto *op = this->storage.template Create<UnaryPlusOperator>(this->storage.template Create<PrimitiveLiteral>(5));
  auto value = this->Eval(op);
  ASSERT_EQ(value.ValueInt(), 5);
}

TYPED_TEST(ExpressionEvaluatorTest, UnaryMinusOperator) {
  auto *op = this->storage.template Create<UnaryMinusOperator>(this->storage.template Create<PrimitiveLiteral>(5));
  auto value = this->Eval(op);
  ASSERT_EQ(value.ValueInt(), -5);
}

TYPED_TEST(ExpressionEvaluatorTest, IsNullOperator) {
  auto *op = this->storage.template Create<IsNullOperator>(this->storage.template Create<PrimitiveLiteral>(1));
  auto val1 = this->Eval(op);
  ASSERT_EQ(val1.ValueBool(), false);
  op = this->storage.template Create<IsNullOperator>(
      this->storage.template Create<PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue()));
  auto val2 = this->Eval(op);
  ASSERT_EQ(val2.ValueBool(), true);
}

TYPED_TEST(ExpressionEvaluatorTest, LabelsTest) {
  auto v1 = this->dba.InsertVertex();
  ASSERT_TRUE(v1.AddLabel(this->dba.NameToLabel("ANIMAL")).has_value());
  ASSERT_TRUE(v1.AddLabel(this->dba.NameToLabel("DOG")).has_value());
  ASSERT_TRUE(v1.AddLabel(this->dba.NameToLabel("NICE_DOG")).has_value());
  this->dba.AdvanceCommand();
  auto *identifier = this->storage.template Create<Identifier>("n");
  auto node_symbol = this->symbol_table.CreateSymbol("n", true);
  identifier->MapTo(node_symbol);
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
  frame_writer.Write(node_symbol, TypedValue(v1));
  {
    auto *op = this->storage.template Create<LabelsTest>(
        identifier, std::vector<LabelIx>{this->storage.GetLabelIx("DOG"), this->storage.GetLabelIx("ANIMAL")});
    auto value = this->Eval(op);
    EXPECT_EQ(value.ValueBool(), true);
  }
  {
    auto *op = this->storage.template Create<LabelsTest>(
        identifier,
        std::vector<LabelIx>{
            this->storage.GetLabelIx("DOG"), this->storage.GetLabelIx("BAD_DOG"), this->storage.GetLabelIx("ANIMAL")});
    auto value = this->Eval(op);
    EXPECT_EQ(value.ValueBool(), false);
  }
  {
    auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
    frame_writer.Write(node_symbol, TypedValue());
    auto *op = this->storage.template Create<LabelsTest>(
        identifier,
        std::vector<LabelIx>{
            this->storage.GetLabelIx("DOG"), this->storage.GetLabelIx("BAD_DOG"), this->storage.GetLabelIx("ANIMAL")});
    auto value = this->Eval(op);
    EXPECT_TRUE(value.IsNull());
  }
}

// `%` asks whether the node carries any label at all, and says nothing about which.
TYPED_TEST(ExpressionEvaluatorTest, LabelsTestWildcard) {
  auto labelled = this->dba.InsertVertex();
  ASSERT_TRUE(labelled.AddLabel(this->dba.NameToLabel("ANIMAL")).has_value());
  auto bare = this->dba.InsertVertex();
  this->dba.AdvanceCommand();

  auto *identifier = this->storage.template Create<Identifier>("n");
  auto node_symbol = this->symbol_table.CreateSymbol("n", true);
  identifier->MapTo(node_symbol);

  auto eval_on = [&](const TypedValue &value) {
    auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
    frame_writer.Write(node_symbol, value);
    return this->Eval(LabelsTest::Make(this->storage, identifier, LabelTerm{LabelTerm::Wildcard{}}));
  };
  EXPECT_TRUE(eval_on(TypedValue(labelled)).ValueBool());
  EXPECT_FALSE(eval_on(TypedValue(bare)).ValueBool());

  // A vertex of this command does not exist under the OLD view the evaluator reads, so `%` reads it under NEW.
  auto fresh = this->dba.InsertVertex();
  ASSERT_TRUE(fresh.AddLabel(this->dba.NameToLabel("ANIMAL")).has_value());
  EXPECT_TRUE(eval_on(TypedValue(fresh)).ValueBool());
}

// A term held whole is evaluated against the one vertex its subject gives.
TYPED_TEST(ExpressionEvaluatorTest, LabelsTestWholeTerm) {
  auto animal_ix = this->storage.GetLabelIx("ANIMAL");
  auto plant_ix = this->storage.GetLabelIx("PLANT");
  auto animal = this->dba.InsertVertex();
  ASSERT_TRUE(animal.AddLabel(this->dba.NameToLabel("ANIMAL")).has_value());
  auto plant = this->dba.InsertVertex();
  ASSERT_TRUE(plant.AddLabel(this->dba.NameToLabel("PLANT")).has_value());
  auto both = this->dba.InsertVertex();
  ASSERT_TRUE(both.AddLabel(this->dba.NameToLabel("ANIMAL")).has_value());
  ASSERT_TRUE(both.AddLabel(this->dba.NameToLabel("PLANT")).has_value());
  auto bare = this->dba.InsertVertex();
  this->dba.AdvanceCommand();

  auto *identifier = this->storage.template Create<Identifier>("n");
  auto node_symbol = this->symbol_table.CreateSymbol("n", true);
  identifier->MapTo(node_symbol);

  auto leaf = [](LabelIx label) { return LabelTerm{LabelTerm::Label{label}}; };
  auto test_of = [&](LabelTerm term) { return LabelsTest::Make(this->storage, identifier, std::move(term)); };
  // (ANIMAL|PLANT)&!(ANIMAL&PLANT): each of `|`, `&` and `!` read as another operator changes a row below.
  auto term = LabelTerm{
      LabelTerm::And{{LabelTerm{LabelTerm::Or{{leaf(animal_ix), leaf(plant_ix)}}},
                      LabelTerm{LabelTerm::Not{LabelTerm{LabelTerm::And{{leaf(animal_ix), leaf(plant_ix)}}}}}}}};
  // An empty `$p` under an operator: an `And` of nothing.
  auto empty_conjunction = LabelTerm{LabelTerm::And{}};

  auto eval_on = [&](const TypedValue &value, LabelsTest *op) {
    auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
    frame_writer.Write(node_symbol, value);
    return this->Eval(op);
  };
  EXPECT_TRUE(eval_on(TypedValue(animal), test_of(term)).ValueBool());
  EXPECT_TRUE(eval_on(TypedValue(plant), test_of(term)).ValueBool());
  EXPECT_FALSE(eval_on(TypedValue(both), test_of(term)).ValueBool());
  EXPECT_FALSE(eval_on(TypedValue(bare), test_of(term)).ValueBool());
  EXPECT_TRUE(eval_on(TypedValue(bare), test_of(empty_conjunction)).ValueBool());
}

// Symbol generation refuses a dynamic leaf in every read position, so the evaluator never meets one from a
// query. It is reachable by construction, and says what the refusal says rather than naming an internal rule.
TYPED_TEST(ExpressionEvaluatorTest, LabelsTestDynamicLeafRefusesTheRead) {
  auto vertex = this->dba.InsertVertex();
  ASSERT_TRUE(vertex.AddLabel(this->dba.NameToLabel("ANIMAL")).has_value());
  this->dba.AdvanceCommand();

  auto *identifier = this->storage.template Create<Identifier>("n");
  auto node_symbol = this->symbol_table.CreateSymbol("n", true);
  identifier->MapTo(node_symbol);

  auto error_of = [&](LabelTerm term) -> std::string {
    auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
    frame_writer.Write(node_symbol, TypedValue(vertex));
    try {
      this->Eval(LabelsTest::Make(this->storage, identifier, std::move(term)));
    } catch (const QueryRuntimeException &e) {
      return e.what();
    }
    return "<no error>";
  };

  auto *name = this->storage.template Create<PrimitiveLiteral>("ANIMAL");
  EXPECT_EQ(error_of(LabelTerm::Dynamic::All(name)),
            "A dynamic label in MATCH, MERGE or an expression is not supported yet; it can be written by CREATE, "
            "SET and REMOVE.");
  EXPECT_EQ(error_of(LabelTerm::Dynamic::Any(name)),
            "A dynamic label in MATCH, MERGE or an expression is not supported yet; it can be written by CREATE, "
            "SET and REMOVE.");
  EXPECT_EQ(error_of(LabelTerm::Dynamic::PropertyLookup(name)),
            "A label named by a property lookup ('m.k') can only be written by CREATE, SET and REMOVE. For a label "
            "whose name contains a dot, put the name in backticks.");
}

TYPED_TEST(ExpressionEvaluatorTest, EdgeTypesTest) {
  // Setup: Create edge with TYPE_A
  auto from_vertex = this->dba.InsertVertex();
  auto to_vertex = this->dba.InsertVertex();
  auto edge_type_a = this->dba.NameToEdgeType("TYPE_A");
  auto edge = this->dba.InsertEdge(&from_vertex, &to_vertex, edge_type_a);
  ASSERT_TRUE(edge.has_value());
  this->dba.AdvanceCommand();

  // Setup: Create edge identifier and write edge to frame
  auto *edge_identifier = this->storage.template Create<Identifier>("e");
  auto edge_symbol = this->symbol_table.CreateSymbol("e", true);
  edge_identifier->MapTo(edge_symbol);
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);

  // Pre-compute edge type indices
  const auto type_a_ix = this->storage.GetEdgeTypeIx("TYPE_A");
  const auto type_b_ix = this->storage.GetEdgeTypeIx("TYPE_B");
  const auto type_c_ix = this->storage.GetEdgeTypeIx("TYPE_C");

  // Helper lambda to test edge type matching
  auto test_edge_types = [&](const std::vector<EdgeTypeIx> &types) {
    auto *op = this->storage.template Create<EdgeTypesTest>(edge_identifier, types);
    return this->Eval(op);
  };

  // Test 1: Single matching edge type - should return true
  {
    frame_writer.Write(edge_symbol, TypedValue(*edge));
    auto value = test_edge_types({type_a_ix});
    EXPECT_TRUE(value.ValueBool());
  }

  // Test 2: Edge type is in list of multiple types - should return true
  {
    frame_writer.Write(edge_symbol, TypedValue(*edge));
    auto value = test_edge_types({type_b_ix, type_a_ix, type_c_ix});
    EXPECT_TRUE(value.ValueBool());
  }

  // Test 3: Edge type not in list - should return false
  {
    frame_writer.Write(edge_symbol, TypedValue(*edge));
    auto value = test_edge_types({type_b_ix, type_c_ix});
    EXPECT_FALSE(value.ValueBool());
  }

  // Test 4: Null edge - should return null
  {
    frame_writer.Write(edge_symbol, TypedValue());
    auto value = test_edge_types({type_a_ix});
    EXPECT_TRUE(value.IsNull());
  }
}

TYPED_TEST(ExpressionEvaluatorTest, Aggregation) {
  auto aggr = this->storage.template Create<Aggregation>(
      this->storage.template Create<PrimitiveLiteral>(42), nullptr, Aggregation::Op::COUNT, false);
  auto aggr_sym = this->symbol_table.CreateSymbol("aggr", true);
  aggr->MapTo(aggr_sym);
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
  frame_writer.Write(aggr_sym, TypedValue(1));
  auto value = this->Eval(aggr);
  EXPECT_EQ(value.ValueInt(), 1);
}

TYPED_TEST(ExpressionEvaluatorTest, ListLiteral) {
  auto *list_literal = this->storage.template Create<ListLiteral>(
      std::vector<Expression *>{this->storage.template Create<PrimitiveLiteral>(1),
                                this->storage.template Create<PrimitiveLiteral>("bla"),
                                this->storage.template Create<PrimitiveLiteral>(true)});
  TypedValue result = this->Eval(list_literal);
  ASSERT_TRUE(result.IsList());
  auto &result_elems = result.ValueList();
  ASSERT_EQ(3, result_elems.size());
  EXPECT_TRUE(result_elems[0].IsInt());
  ;
  EXPECT_TRUE(result_elems[1].IsString());
  ;
  EXPECT_TRUE(result_elems[2].IsBool());
  ;
}

TYPED_TEST(ExpressionEvaluatorTest, ParameterLookup) {
  this->ctx.parameters.Add(0, memgraph::storage::ExternalPropertyValue(42));
  auto *param_lookup = this->storage.template Create<ParameterLookup>(0);
  auto value = this->Eval(param_lookup);
  ASSERT_TRUE(value.IsInt());
  EXPECT_EQ(value.ValueInt(), 42);
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionAll1) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *all = ALL("x", LIST(LITERAL(1), LITERAL(1)), WHERE(EQ(ident_x, LITERAL(1))));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  all->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(all);
  ASSERT_TRUE(value.IsBool());
  EXPECT_TRUE(value.ValueBool());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionAll2) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *all = ALL("x", LIST(LITERAL(1), LITERAL(2)), WHERE(EQ(ident_x, LITERAL(1))));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  all->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(all);
  ASSERT_TRUE(value.IsBool());
  EXPECT_FALSE(value.ValueBool());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionAllEmptyList) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *all = ALL("x", LIST(), WHERE(LITERAL(true)));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  all->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(all);
  ASSERT_TRUE(value.IsBool());
  EXPECT_TRUE(value.ValueBool());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionAllNullList) {
  AstStorage storage;
  auto *all = ALL("x", LITERAL(memgraph::storage::ExternalPropertyValue()), WHERE(LITERAL(true)));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  all->identifier_->MapTo(x_sym);
  auto value = this->Eval(all);
  EXPECT_TRUE(value.IsNull());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionAllNullElementInList1) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *all = ALL("x", LIST(LITERAL(true), LITERAL(memgraph::storage::ExternalPropertyValue())), WHERE(ident_x));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  all->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(all);
  EXPECT_TRUE(value.IsNull());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionAllNullElementInList2) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *all = ALL("x", LIST(LITERAL(false), LITERAL(memgraph::storage::ExternalPropertyValue())), WHERE(ident_x));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  all->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(all);
  ASSERT_TRUE(value.IsBool());
  EXPECT_FALSE(value.ValueBool());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionAllWhereWrongType) {
  AstStorage storage;
  auto *all = ALL("x", LIST(LITERAL(1)), WHERE(LITERAL(2)));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  all->identifier_->MapTo(x_sym);
  EXPECT_THROW(this->Eval(all), QueryRuntimeException);
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionSingle1) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *single = SINGLE("x", LIST(LITERAL(1), LITERAL(2)), WHERE(EQ(ident_x, LITERAL(1))));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  single->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(single);
  ASSERT_TRUE(value.IsBool());
  EXPECT_TRUE(value.ValueBool());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionSingle2) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *single = SINGLE("x", LIST(LITERAL(1), LITERAL(2)), WHERE(GREATER(ident_x, LITERAL(0))));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  single->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(single);
  ASSERT_TRUE(value.IsBool());
  EXPECT_FALSE(value.ValueBool());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionSingleEmptyList) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *single = SINGLE("x", LIST(), WHERE(LITERAL(true)));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  single->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(single);
  ASSERT_TRUE(value.IsBool());
  EXPECT_FALSE(value.ValueBool());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionSingleNullList) {
  AstStorage storage;
  auto *single = SINGLE("x", LITERAL(memgraph::storage::ExternalPropertyValue()), WHERE(LITERAL(true)));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  single->identifier_->MapTo(x_sym);
  auto value = this->Eval(single);
  EXPECT_TRUE(value.IsNull());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionSingleNullElementInList1) {
  // One definite match alongside a null: the match count is either one or two,
  // so the result is null rather than true.
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *single = SINGLE("x", LIST(LITERAL(true), LITERAL(memgraph::storage::ExternalPropertyValue())), WHERE(ident_x));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  single->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(single);
  EXPECT_TRUE(value.IsNull());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionSingleNullElementBeforeMatch) {
  // Same as above with the null first: element order must not change the result.
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *single = SINGLE("x", LIST(LITERAL(memgraph::storage::ExternalPropertyValue()), LITERAL(true)), WHERE(ident_x));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  single->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(single);
  EXPECT_TRUE(value.IsNull());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionSingleTwoMatchesWithNullIsFalse) {
  // Two definite matches settle the answer whatever the null turns out to be.
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *single = SINGLE(
      "x", LIST(LITERAL(memgraph::storage::ExternalPropertyValue()), LITERAL(true), LITERAL(true)), WHERE(ident_x));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  single->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(single);
  ASSERT_TRUE(value.IsBool());
  EXPECT_FALSE(value.ValueBool());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionSingleNullElementInList2) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *single = SINGLE("x", LIST(LITERAL(false), LITERAL(memgraph::storage::ExternalPropertyValue())), WHERE(ident_x));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  single->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(single);
  EXPECT_TRUE(value.IsNull());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionSingleNullElementInList3) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *single = SINGLE(
      "x", LIST(LITERAL(memgraph::storage::ExternalPropertyValue()), LITERAL(true), LITERAL(true)), WHERE(ident_x));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  single->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(single);
  ASSERT_TRUE(value.IsBool());
  EXPECT_FALSE(value.ValueBool());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionAny1) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *any = ANY("x", LIST(LITERAL(1), LITERAL(2)), WHERE(EQ(ident_x, LITERAL(1))));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  any->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(any);
  ASSERT_TRUE(value.IsBool());
  EXPECT_TRUE(value.ValueBool());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionAny2) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *any = ANY("x", LIST(LITERAL(1), LITERAL(2)), WHERE(EQ(ident_x, LITERAL(0))));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  any->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(any);
  ASSERT_TRUE(value.IsBool());
  EXPECT_FALSE(value.ValueBool());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionAnyEmptyList) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *any = ANY("x", LIST(), WHERE(LITERAL(true)));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  any->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(any);
  ASSERT_TRUE(value.IsBool());
  EXPECT_FALSE(value.ValueBool());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionAnyNullList) {
  AstStorage storage;
  auto *any = ANY("x", LITERAL(memgraph::storage::ExternalPropertyValue()), WHERE(LITERAL(true)));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  any->identifier_->MapTo(x_sym);
  auto value = this->Eval(any);
  EXPECT_TRUE(value.IsNull());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionAnyNullElementInList1) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *any = ANY("x", LIST(LITERAL(true), LITERAL(memgraph::storage::ExternalPropertyValue())), WHERE(ident_x));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  any->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(any);
  EXPECT_TRUE(value.ValueBool());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionAnyNullElementInList2) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *any = ANY("x", LIST(LITERAL(false), LITERAL(memgraph::storage::ExternalPropertyValue())), WHERE(ident_x));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  any->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(any);
  EXPECT_TRUE(value.IsNull());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionAnyWhereWrongType) {
  AstStorage storage;
  auto *any = ANY("x", LIST(LITERAL(1)), WHERE(LITERAL(2)));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  any->identifier_->MapTo(x_sym);
  EXPECT_THROW(this->Eval(any), QueryRuntimeException);
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionNone1) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *none = NONE("x", LIST(LITERAL(1), LITERAL(2)), WHERE(EQ(ident_x, LITERAL(0))));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  none->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(none);
  ASSERT_TRUE(value.IsBool());
  EXPECT_TRUE(value.ValueBool());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionNone2) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *none = NONE("x", LIST(LITERAL(1), LITERAL(2)), WHERE(EQ(ident_x, LITERAL(1))));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  none->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(none);
  ASSERT_TRUE(value.IsBool());
  EXPECT_FALSE(value.ValueBool());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionNoneEmptyList) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *none = NONE("x", LIST(), WHERE(LITERAL(true)));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  none->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(none);
  ASSERT_TRUE(value.IsBool());
  EXPECT_TRUE(value.ValueBool());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionNoneNullList) {
  AstStorage storage;
  auto *none = NONE("x", LITERAL(memgraph::storage::ExternalPropertyValue()), WHERE(LITERAL(true)));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  none->identifier_->MapTo(x_sym);
  auto value = this->Eval(none);
  EXPECT_TRUE(value.IsNull());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionNoneNullElementInList1) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *any = NONE("x", LIST(LITERAL(false), LITERAL(memgraph::storage::ExternalPropertyValue())), WHERE(ident_x));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  any->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(any);
  EXPECT_TRUE(value.IsNull());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionNoneNullElementInList2) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *none = NONE("x", LIST(LITERAL(true), LITERAL(memgraph::storage::ExternalPropertyValue())), WHERE(ident_x));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  none->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(none);
  EXPECT_FALSE(value.ValueBool());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionNoneWhereWrongType) {
  AstStorage storage;
  auto *none = NONE("x", LIST(LITERAL(1)), WHERE(LITERAL(2)));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  none->identifier_->MapTo(x_sym);
  EXPECT_THROW(this->Eval(none), QueryRuntimeException);
}

// A list comprehension filters, so an element whose predicate is NULL is left
// out and the rest of the list still comes back. This is what separates it from
// the quantifiers above, which fold a NULL into their answer.
TYPED_TEST(ExpressionEvaluatorTest, ListComprehensionKeepsElementsPastANullPredicate) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *list_comprehension =
      LIST_COMPREHENSION(ident_x,
                         LIST(LITERAL(1), LITERAL(memgraph::storage::ExternalPropertyValue()), LITERAL(3)),
                         WHERE(GREATER(ident_x, LITERAL(0))),
                         nullptr);
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  list_comprehension->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(list_comprehension);
  ASSERT_TRUE(value.IsList());
  ASSERT_EQ(value.ValueList().size(), 2);
  EXPECT_EQ(value.ValueList()[0].ValueInt(), 1);
  EXPECT_EQ(value.ValueList()[1].ValueInt(), 3);
}

TYPED_TEST(ExpressionEvaluatorTest, ListComprehensionDropsTheElementWhosePredicateIsNull) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *list_comprehension =
      LIST_COMPREHENSION(ident_x,
                         LIST(LITERAL(1), LITERAL(memgraph::storage::ExternalPropertyValue()), LITERAL(3)),
                         WHERE(GREATER(ident_x, LITERAL(2))),
                         nullptr);
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  list_comprehension->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(list_comprehension);
  ASSERT_TRUE(value.IsList());
  ASSERT_EQ(value.ValueList().size(), 1);
  EXPECT_EQ(value.ValueList()[0].ValueInt(), 3);
}

// A predicate that is null for every element leaves an empty list, the same as
// one that is false for every element.
TYPED_TEST(ExpressionEvaluatorTest, ListComprehensionOverAlwaysNullPredicateIsEmpty) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *list_comprehension = LIST_COMPREHENSION(
      ident_x, LIST(LITERAL(1), LITERAL(2)), WHERE(LITERAL(memgraph::storage::ExternalPropertyValue())), nullptr);
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  list_comprehension->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(list_comprehension);
  ASSERT_TRUE(value.IsList());
  EXPECT_TRUE(value.ValueList().empty());
}

TYPED_TEST(ExpressionEvaluatorTest, ListComprehensionAppliesItsExpressionPastANullPredicate) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *list_comprehension =
      LIST_COMPREHENSION(ident_x,
                         LIST(LITERAL(1), LITERAL(memgraph::storage::ExternalPropertyValue()), LITERAL(3)),
                         WHERE(GREATER(ident_x, LITERAL(0))),
                         ADD(ident_x, LITERAL(10)));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  list_comprehension->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(list_comprehension);
  ASSERT_TRUE(value.IsList());
  ASSERT_EQ(value.ValueList().size(), 2);
  EXPECT_EQ(value.ValueList()[0].ValueInt(), 11);
  EXPECT_EQ(value.ValueList()[1].ValueInt(), 13);
}

// NULL is the only non-boolean a predicate may hold; anything else is still a
// mistake in the query rather than an element to skip.
TYPED_TEST(ExpressionEvaluatorTest, ListComprehensionWhereWrongType) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *list_comprehension = LIST_COMPREHENSION(ident_x, LIST(LITERAL(1)), WHERE(LITERAL(2)), nullptr);
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  list_comprehension->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  EXPECT_THROW(this->Eval(list_comprehension), QueryRuntimeException);
}

TYPED_TEST(ExpressionEvaluatorTest, ListComprehensionOverNullList) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *list_comprehension =
      LIST_COMPREHENSION(ident_x, LITERAL(memgraph::storage::ExternalPropertyValue()), WHERE(LITERAL(true)), nullptr);
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  list_comprehension->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  EXPECT_TRUE(this->Eval(list_comprehension).IsNull());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionReduce) {
  AstStorage storage;
  auto *ident_sum = IDENT("sum");
  auto *ident_x = IDENT("x");
  auto *reduce = REDUCE("sum", LITERAL(0), "x", LIST(LITERAL(1), LITERAL(2)), ADD(ident_sum, ident_x));
  const auto sum_sym = this->symbol_table.CreateSymbol("sum", true);
  reduce->accumulator_->MapTo(sum_sym);
  ident_sum->MapTo(sum_sym);
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  reduce->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(reduce);
  ASSERT_TRUE(value.IsInt());
  EXPECT_EQ(value.ValueInt(), 3);
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionExtract) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *extract = EXTRACT(
      "x", LIST(LITERAL(1), LITERAL(2), LITERAL(memgraph::storage::ExternalPropertyValue())), ADD(ident_x, LITERAL(1)));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  extract->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(extract);
  EXPECT_TRUE(value.IsList());
  ;
  auto result = value.ValueList();
  EXPECT_EQ(result[0].ValueInt(), 2);
  EXPECT_EQ(result[1].ValueInt(), 3);
  EXPECT_TRUE(result[2].IsNull());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionExtractNull) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *extract = EXTRACT("x", LITERAL(memgraph::storage::ExternalPropertyValue()), ADD(ident_x, LITERAL(1)));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  extract->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  auto value = this->Eval(extract);
  EXPECT_TRUE(value.IsNull());
}

TYPED_TEST(ExpressionEvaluatorTest, FunctionExtractExceptions) {
  AstStorage storage;
  auto *ident_x = IDENT("x");
  auto *extract = EXTRACT("x", LITERAL("bla"), ADD(ident_x, LITERAL(1)));
  const auto x_sym = this->symbol_table.CreateSymbol("x", true);
  extract->identifier_->MapTo(x_sym);
  ident_x->MapTo(x_sym);
  EXPECT_THROW(this->Eval(extract), QueryRuntimeException);
}

TYPED_TEST(ExpressionEvaluatorTest, Coalesce) {
  // coalesce()
  EXPECT_THROW(this->Eval(COALESCE()), QueryRuntimeException);

  // coalesce(null, null)
  EXPECT_TRUE(this->Eval(COALESCE(LITERAL(TypedValue()), LITERAL(TypedValue()))).IsNull());

  // coalesce(null, 2, 3)
  EXPECT_EQ(this->Eval(COALESCE(LITERAL(TypedValue()), LITERAL(2), LITERAL(3))).ValueInt(), 2);

  // coalesce(null, 2, assert(false), 3)
  EXPECT_EQ(
      this->Eval(COALESCE(LITERAL(TypedValue()), LITERAL(2), FN("ASSERT", LITERAL(false)), LITERAL(3))).ValueInt(), 2);

  // (null, assert(false))
  EXPECT_THROW(this->Eval(COALESCE(LITERAL(TypedValue()), FN("ASSERT", LITERAL(false)))), QueryRuntimeException);

  // coalesce([null, null])
  EXPECT_FALSE(this->Eval(COALESCE(LITERAL(TypedValue(std::vector<TypedValue>{TypedValue(), TypedValue()})))).IsNull());
}

TYPED_TEST(ExpressionEvaluatorTest, RegexMatchInvalidArguments) {
  EXPECT_TRUE(this->Eval(this->storage.template Create<RegexMatch>(LITERAL(TypedValue()), LITERAL("regex"))).IsNull());
  EXPECT_TRUE(this->Eval(this->storage.template Create<RegexMatch>(LITERAL(3), LITERAL("regex"))).IsNull());
  EXPECT_TRUE(
      this->Eval(this->storage.template Create<RegexMatch>(LIST(LITERAL("string")), LITERAL("regex"))).IsNull());
  EXPECT_TRUE(this->Eval(this->storage.template Create<RegexMatch>(LITERAL("string"), LITERAL(TypedValue()))).IsNull());
  EXPECT_THROW(this->Eval(this->storage.template Create<RegexMatch>(LITERAL("string"), LITERAL(42))),
               QueryRuntimeException);
  EXPECT_THROW(this->Eval(this->storage.template Create<RegexMatch>(LITERAL("string"), LIST(LITERAL("regex")))),
               QueryRuntimeException);
}

TYPED_TEST(ExpressionEvaluatorTest, RegexMatchInvalidRegex) {
  EXPECT_THROW(this->Eval(this->storage.template Create<RegexMatch>(LITERAL("text"), LITERAL("*ext"))),
               QueryRuntimeException);
  EXPECT_THROW(this->Eval(this->storage.template Create<RegexMatch>(LITERAL("text"), LITERAL("[ext"))),
               QueryRuntimeException);
}

TYPED_TEST(ExpressionEvaluatorTest, RegexMatch) {
  EXPECT_FALSE(this->Eval(this->storage.template Create<RegexMatch>(LITERAL("text"), LITERAL(".*ex"))).ValueBool());
  EXPECT_TRUE(this->Eval(this->storage.template Create<RegexMatch>(LITERAL("text"), LITERAL(".*ext"))).ValueBool());
  EXPECT_FALSE(this->Eval(this->storage.template Create<RegexMatch>(LITERAL("text"), LITERAL("[ext]"))).ValueBool());
  EXPECT_TRUE(this->Eval(this->storage.template Create<RegexMatch>(LITERAL("text"), LITERAL(".+[ext]"))).ValueBool());
}

template <typename StorageType>
class ExpressionEvaluatorPropertyLookup : public ExpressionEvaluatorTest<StorageType> {
 protected:
  std::pair<std::string, memgraph::storage::PropertyId> prop_age =
      std::make_pair("age", this->dba.NameToProperty("age"));
  std::pair<std::string, memgraph::storage::PropertyId> prop_height =
      std::make_pair("height", this->dba.NameToProperty("height"));
  Identifier *identifier = this->storage.template Create<Identifier>("element");
  Symbol symbol = this->symbol_table.CreateSymbol("element", true);

  void SetUp() override { identifier->MapTo(symbol); }

  auto Value(std::pair<std::string, memgraph::storage::PropertyId> property) {
    auto *op = this->storage.template Create<PropertyLookup>(identifier, this->storage.GetPropertyIx(property.first));
    return this->Eval(op);
  }

  /// `{age: element.age, height: element.height}`: two lookups on one identifier, so the answers
  /// have to follow the identifier wherever it is rebound.
  auto MapOfAgeAndHeight() -> MapLiteral * {
    auto *map = this->storage.template Create<MapLiteral>(std::unordered_map<PropertyIx, Expression *>{
        {this->storage.GetPropertyIx(prop_age.first),
         this->storage.template Create<PropertyLookup>(identifier, this->storage.GetPropertyIx(prop_age.first))},
        {this->storage.GetPropertyIx(prop_height.first),
         this->storage.template Create<PropertyLookup>(identifier, this->storage.GetPropertyIx(prop_height.first))}});
    return map;
  }

  template <typename TRecord>
  void SetAgeAndHeight(TRecord &record, int64_t age, int64_t height) {
    ASSERT_TRUE(record.SetProperty(prop_age.second, memgraph::storage::PropertyValue(age)).has_value());
    ASSERT_TRUE(record.SetProperty(prop_height.second, memgraph::storage::PropertyValue(height)).has_value());
  }

  void ExpectAgeAndHeight(const TypedValue &map, int64_t age, int64_t height) {
    EXPECT_EQ(map.ValueMap().at("age").ValueInt(), age);
    EXPECT_EQ(map.ValueMap().at("height").ValueInt(), height);
  }
};

TYPED_TEST_SUITE(ExpressionEvaluatorPropertyLookup, StorageTypes);

TYPED_TEST(ExpressionEvaluatorPropertyLookup, Vertex) {
  auto v1 = this->dba.InsertVertex();
  ASSERT_TRUE(v1.SetProperty(this->prop_age.second, memgraph::storage::PropertyValue(10)).has_value());
  this->dba.AdvanceCommand();
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
  frame_writer.Write(this->symbol, TypedValue(v1));
  EXPECT_EQ(this->Value(this->prop_age).ValueInt(), 10);
  EXPECT_TRUE(this->Value(this->prop_height).IsNull());
}

TYPED_TEST(ExpressionEvaluatorPropertyLookup, MapLiteralOverVertexFollowsRebinding) {
  auto v1 = this->dba.InsertVertex();
  this->SetAgeAndHeight(v1, 10, 100);
  auto v2 = this->dba.InsertVertex();
  this->SetAgeAndHeight(v2, 20, 200);
  this->dba.AdvanceCommand();

  auto *map = this->MapOfAgeAndHeight();
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);

  frame_writer.Write(this->symbol, TypedValue(v1));
  this->ExpectAgeAndHeight(this->Eval(map), 10, 100);

  frame_writer.Write(this->symbol, TypedValue(v2));
  this->ExpectAgeAndHeight(this->Eval(map), 20, 200);
}

TYPED_TEST(ExpressionEvaluatorPropertyLookup, Duration) {
  const memgraph::utils::Duration dur({10, 1, 30, 2, 22, 45});
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
  frame_writer.Write(this->symbol, TypedValue(dur));

  const std::pair day = std::make_pair("day", this->dba.NameToProperty("day"));
  const auto total_days = this->Value(day);
  EXPECT_TRUE(total_days.IsInt());
  EXPECT_EQ(total_days.ValueInt(), 10);

  const std::pair hour = std::make_pair("hour", this->dba.NameToProperty("hour"));
  const auto total_hours = this->Value(hour);
  EXPECT_TRUE(total_hours.IsInt());
  EXPECT_EQ(total_hours.ValueInt(), 1);

  const std::pair minute = std::make_pair("minute", this->dba.NameToProperty("minute"));
  const auto total_mins = this->Value(minute);
  EXPECT_TRUE(total_mins.IsInt());

  EXPECT_EQ(total_mins.ValueInt(), 1 * 60 + 30);

  const std::pair sec = std::make_pair("second", this->dba.NameToProperty("second"));
  const auto total_secs = this->Value(sec);
  EXPECT_TRUE(total_secs.IsInt());
  const auto expected_secs = total_mins.ValueInt() * 60 + 2;
  EXPECT_EQ(total_secs.ValueInt(), expected_secs);

  const std::pair milli = std::make_pair("millisecond", this->dba.NameToProperty("millisecond"));
  const auto total_milli = this->Value(milli);
  EXPECT_TRUE(total_milli.IsInt());
  const auto expected_milli = total_secs.ValueInt() * 1000 + 22;
  EXPECT_EQ(total_milli.ValueInt(), expected_milli);

  const std::pair micro = std::make_pair("microsecond", this->dba.NameToProperty("microsecond"));
  const auto total_micros = this->Value(micro);
  EXPECT_TRUE(total_micros.IsInt());
  const auto expected_micros = expected_milli * 1000 + 45;
  EXPECT_EQ(total_micros.ValueInt(), expected_micros);

  const std::pair nano = std::make_pair("nanosecond", this->dba.NameToProperty("nanosecond"));
  const auto total_nano = this->Value(nano);
  EXPECT_TRUE(total_nano.IsInt());
  const auto expected_nano = expected_micros * 1000;
  EXPECT_EQ(total_nano.ValueInt(), expected_nano);
}

// A field is named two ways over one set of tables: by a reader that has the value in hand and
// walks only that kind's names, and by an index that names the field once from the whole set
// and keeps it. This holds the two to each other, for every value that carries fields against
// every name that denotes one, so an index and a lookup cannot come to disagree about what a
// path answers. A lookup raises exactly where naming the field finds nothing.
// Naming the coordinate to use instead of the geographic one asked for is only help if the
// point has that coordinate. A point in two dimensions has no third one, so it cannot be told
// to use it: following that advice would only earn another refusal.
TYPED_TEST(ExpressionEvaluatorPropertyLookup, APointIsOnlyToldToUseACoordinateItHas) {
  auto const message_for = [this](TypedValue const &point, std::string const &name) {
    auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
    frame_writer.Write(this->symbol, TypedValue(point));
    try {
      this->Value(std::make_pair(name, this->dba.NameToProperty(name)));
      return std::string{"no error at all"};
    } catch (const QueryRuntimeException &e) {
      return std::string{e.what()};
    }
  };

  using memgraph::storage::CoordinateReferenceSystem;
  auto const flat = TypedValue(memgraph::storage::Point2d{CoordinateReferenceSystem::Cartesian_2d, 1.5, 2.5});
  auto const solid = TypedValue(memgraph::storage::Point3d{CoordinateReferenceSystem::Cartesian_3d, 1.5, 2.5, 3.5});

  // Both carry an x and a y, so both can be sent to them.
  EXPECT_NE(message_for(flat, "longitude").find("Use x instead"), std::string::npos) << message_for(flat, "longitude");
  EXPECT_NE(message_for(flat, "latitude").find("Use y instead"), std::string::npos) << message_for(flat, "latitude");
  EXPECT_NE(message_for(solid, "height").find("Use z instead"), std::string::npos) << message_for(solid, "height");

  // The flat one carries no z, so it is told the name means nothing to it rather than being
  // sent to a coordinate it does not have.
  auto const flat_height = message_for(flat, "height");
  EXPECT_EQ(flat_height.find("Use z instead"), std::string::npos) << flat_height;
  EXPECT_NE(flat_height.find("height"), std::string::npos) << flat_height;
}

TYPED_TEST(ExpressionEvaluatorPropertyLookup, ReadingAFieldAgreesWithLookingItUp) {
  auto const values = std::vector<TypedValue>{
      TypedValue(memgraph::utils::Date({1996, 11, 22})),
      TypedValue(memgraph::utils::LocalTime({2, 3, 4, 55, 40})),
      TypedValue(memgraph::utils::LocalDateTime({1993, 8, 6}, {2, 3, 4, 55, 40})),
      TypedValue(memgraph::utils::Duration({10, 1, 30, 2, 22, 45})),
      TypedValue(
          memgraph::utils::ZonedDateTime({{2024, 3, 5}, {11, 12, 13, 0, 0}, memgraph::utils::Timezone("Etc/UTC")})),
      TypedValue(memgraph::storage::Point2d{memgraph::storage::CoordinateReferenceSystem::WGS84_2d, 1.5, 2.5}),
      TypedValue(memgraph::storage::Point2d{memgraph::storage::CoordinateReferenceSystem::Cartesian_2d, 1.5, 2.5}),
      TypedValue(memgraph::storage::Point3d{memgraph::storage::CoordinateReferenceSystem::WGS84_3d, 1.5, 2.5, 3.5}),
      TypedValue(memgraph::storage::Point3d{memgraph::storage::CoordinateReferenceSystem::Cartesian_3d, 1.5, 2.5, 3.5}),
  };
  auto const names = std::vector<std::string>{
      "year",        "month",      "day",       "hour",         "minute",      "second", "millisecond",
      "microsecond", "nanosecond", "timezone",  "epochSeconds", "epochMillis", "offset", "x",
      "y",           "z",          "longitude", "latitude",     "height",      "crs",    "srid",
  };

  auto *mapper = this->storage_dba->GetNameIdMapper();
  for (auto const &value : values) {
    auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
    frame_writer.Write(this->symbol, TypedValue(value));
    auto const stored = value.ToPropertyValue(mapper);

    for (auto const &name : names) {
      auto const field = memgraph::storage::FieldNamed(name);
      ASSERT_TRUE(field.has_value()) << "every name here denotes some field: " << name;
      auto const read = memgraph::storage::ReadField(stored, *field);

      auto looked_up = std::optional<TypedValue>{};
      try {
        looked_up = this->Value(std::make_pair(name, this->dba.NameToProperty(name)));
      } catch (memgraph::query::QueryRuntimeException const &) {
        // A lookup raises for a name the value carries no field of.
      }

      ASSERT_EQ(read.has_value(), looked_up.has_value()) << "value " << value.type() << " asked for " << name;
      if (read) {
        EXPECT_EQ(*read, looked_up->ToPropertyValue(mapper)) << "value " << value.type() << " field " << name;
      }
    }
  }
}

TYPED_TEST(ExpressionEvaluatorPropertyLookup, Date) {
  const memgraph::utils::Date date({1996, 11, 22});
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
  frame_writer.Write(this->symbol, TypedValue(date));

  const std::pair year = std::make_pair("year", this->dba.NameToProperty("year"));
  const auto y = this->Value(year);
  EXPECT_TRUE(y.IsInt());
  EXPECT_EQ(y.ValueInt(), 1996);

  const std::pair month = std::make_pair("month", this->dba.NameToProperty("month"));
  const auto m = this->Value(month);
  EXPECT_TRUE(m.IsInt());
  EXPECT_EQ(m.ValueInt(), 11);

  const std::pair day = std::make_pair("day", this->dba.NameToProperty("day"));
  const auto d = this->Value(day);
  EXPECT_TRUE(d.IsInt());
  EXPECT_EQ(d.ValueInt(), 22);
}

TYPED_TEST(ExpressionEvaluatorPropertyLookup, LocalTime) {
  const memgraph::utils::LocalTime lt({1, 2, 3, 11, 22});
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
  frame_writer.Write(this->symbol, TypedValue(lt));

  const std::pair hour = std::make_pair("hour", this->dba.NameToProperty("hour"));
  const auto h = this->Value(hour);
  EXPECT_TRUE(h.IsInt());
  EXPECT_EQ(h.ValueInt(), 1);

  const std::pair minute = std::make_pair("minute", this->dba.NameToProperty("minute"));
  const auto min = this->Value(minute);
  EXPECT_TRUE(min.IsInt());
  EXPECT_EQ(min.ValueInt(), 2);

  const std::pair second = std::make_pair("second", this->dba.NameToProperty("second"));
  const auto sec = this->Value(second);
  EXPECT_TRUE(sec.IsInt());
  EXPECT_EQ(sec.ValueInt(), 3);

  const std::pair millis = std::make_pair("millisecond", this->dba.NameToProperty("millisecond"));
  const auto mil = this->Value(millis);
  EXPECT_TRUE(mil.IsInt());
  EXPECT_EQ(mil.ValueInt(), 11);

  const std::pair micros = std::make_pair("microsecond", this->dba.NameToProperty("microsecond"));
  const auto mic = this->Value(micros);
  EXPECT_TRUE(mic.IsInt());
  EXPECT_EQ(mic.ValueInt(), 22);
}

TYPED_TEST(ExpressionEvaluatorPropertyLookup, LocalDateTime) {
  auto test = [&]() {
    const memgraph::utils::LocalDateTime ldt({1993, 8, 6}, {2, 3, 4, 55, 40});
    auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
    frame_writer.Write(this->symbol, TypedValue(ldt));

    const std::pair year = std::make_pair("year", this->dba.NameToProperty("year"));
    const auto y = this->Value(year);
    EXPECT_TRUE(y.IsInt());
    EXPECT_EQ(y.ValueInt(), 1993);

    const std::pair month = std::make_pair("month", this->dba.NameToProperty("month"));
    const auto m = this->Value(month);
    EXPECT_TRUE(m.IsInt());
    EXPECT_EQ(m.ValueInt(), 8);

    const std::pair day = std::make_pair("day", this->dba.NameToProperty("day"));
    const auto d = this->Value(day);
    EXPECT_TRUE(d.IsInt());
    EXPECT_EQ(d.ValueInt(), 6);

    const std::pair hour = std::make_pair("hour", this->dba.NameToProperty("hour"));
    const auto h = this->Value(hour);
    EXPECT_TRUE(h.IsInt());
    EXPECT_EQ(h.ValueInt(), 2);

    const std::pair minute = std::make_pair("minute", this->dba.NameToProperty("minute"));
    const auto min = this->Value(minute);
    EXPECT_TRUE(min.IsInt());
    EXPECT_EQ(min.ValueInt(), 3);

    const std::pair second = std::make_pair("second", this->dba.NameToProperty("second"));
    const auto sec = this->Value(second);
    EXPECT_TRUE(sec.IsInt());
    EXPECT_EQ(sec.ValueInt(), 4);

    const std::pair millis = std::make_pair("millisecond", this->dba.NameToProperty("millisecond"));
    const auto mil = this->Value(millis);
    EXPECT_TRUE(mil.IsInt());
    EXPECT_EQ(mil.ValueInt(), 55);

    const std::pair micros = std::make_pair("microsecond", this->dba.NameToProperty("microsecond"));
    const auto mic = this->Value(micros);
    EXPECT_TRUE(mic.IsInt());
    EXPECT_EQ(mic.ValueInt(), 40);
  };

  HandleTimezone htz;
  test();
  htz.Set("Europe/Rome");
  test();
  htz.Set("America/Los_Angeles");
  test();
}

TYPED_TEST(ExpressionEvaluatorPropertyLookup, ZonedDateTime) {
  const auto zdt = memgraph::utils::ZonedDateTime(
      {{2024, 3, 25}, {14, 18, 13, 206, 22}, memgraph::utils::Timezone("Europe/Zagreb")});
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
  frame_writer.Write(this->symbol, TypedValue(zdt));

  const std::pair year = std::make_pair("year", this->dba.NameToProperty("year"));
  const auto y = this->Value(year);
  EXPECT_TRUE(y.IsInt());
  EXPECT_EQ(y.ValueInt(), 2024);

  const std::pair month = std::make_pair("month", this->dba.NameToProperty("month"));
  const auto m = this->Value(month);
  EXPECT_TRUE(m.IsInt());
  EXPECT_EQ(m.ValueInt(), 3);

  const std::pair day = std::make_pair("day", this->dba.NameToProperty("day"));
  const auto d = this->Value(day);
  EXPECT_TRUE(d.IsInt());
  EXPECT_EQ(d.ValueInt(), 25);

  const std::pair hour = std::make_pair("hour", this->dba.NameToProperty("hour"));
  const auto h = this->Value(hour);
  EXPECT_TRUE(h.IsInt());
  EXPECT_EQ(h.ValueInt(), 14);

  const std::pair minute = std::make_pair("minute", this->dba.NameToProperty("minute"));
  const auto min = this->Value(minute);
  EXPECT_TRUE(min.IsInt());
  EXPECT_EQ(min.ValueInt(), 18);

  const std::pair second = std::make_pair("second", this->dba.NameToProperty("second"));
  const auto sec = this->Value(second);
  EXPECT_TRUE(sec.IsInt());
  EXPECT_EQ(sec.ValueInt(), 13);

  const std::pair millis = std::make_pair("millisecond", this->dba.NameToProperty("millisecond"));
  const auto mil = this->Value(millis);
  EXPECT_TRUE(mil.IsInt());
  EXPECT_EQ(mil.ValueInt(), 206);

  const std::pair micros = std::make_pair("microsecond", this->dba.NameToProperty("microsecond"));
  const auto mic = this->Value(micros);
  EXPECT_TRUE(mic.IsInt());
  EXPECT_EQ(mic.ValueInt(), 22);
}

TYPED_TEST(ExpressionEvaluatorPropertyLookup, Edge) {
  auto v1 = this->dba.InsertVertex();
  auto v2 = this->dba.InsertVertex();
  auto e12 = this->dba.InsertEdge(&v1, &v2, this->dba.NameToEdgeType("edge_type"));
  ASSERT_TRUE(e12.has_value());
  ASSERT_TRUE(e12->SetProperty(this->prop_age.second, memgraph::storage::PropertyValue(10)).has_value());
  this->dba.AdvanceCommand();
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
  frame_writer.Write(this->symbol, TypedValue(*e12));
  EXPECT_EQ(this->Value(this->prop_age).ValueInt(), 10);
  EXPECT_TRUE(this->Value(this->prop_height).IsNull());
}

TYPED_TEST(ExpressionEvaluatorPropertyLookup, MapLiteralOverEdgeFollowsRebinding) {
  auto v1 = this->dba.InsertVertex();
  auto v2 = this->dba.InsertVertex();
  auto edge_type = this->dba.NameToEdgeType("edge_type");

  auto e1 = this->dba.InsertEdge(&v1, &v2, edge_type);
  ASSERT_TRUE(e1.has_value());
  this->SetAgeAndHeight(*e1, 10, 100);

  auto e2 = this->dba.InsertEdge(&v2, &v1, edge_type);
  ASSERT_TRUE(e2.has_value());
  this->SetAgeAndHeight(*e2, 20, 200);
  this->dba.AdvanceCommand();

  auto *map = this->MapOfAgeAndHeight();
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);

  frame_writer.Write(this->symbol, TypedValue(*e1));
  this->ExpectAgeAndHeight(this->Eval(map), 10, 100);

  frame_writer.Write(this->symbol, TypedValue(*e2));
  this->ExpectAgeAndHeight(this->Eval(map), 20, 200);
}

TYPED_TEST(ExpressionEvaluatorPropertyLookup, MapLiteralInsideListComprehension) {
  auto v1 = this->dba.InsertVertex();
  this->SetAgeAndHeight(v1, 10, 100);
  auto v2 = this->dba.InsertVertex();
  this->SetAgeAndHeight(v2, 20, 200);
  this->dba.AdvanceCommand();

  // `[element IN [v1, v2] | {age: element.age, height: element.height}]`, where one evaluation binds
  // `element` to each vertex in turn.
  auto *list = this->storage.template Create<ListLiteral>(std::vector<Expression *>{
      this->CreateIdentifierWithValue("v1", TypedValue(v1)), this->CreateIdentifierWithValue("v2", TypedValue(v2))});
  auto *comprehension =
      this->storage.template Create<ListComprehension>(this->identifier, list, nullptr, this->MapOfAgeAndHeight());

  auto result = this->Eval(comprehension);
  ASSERT_EQ(result.ValueList().size(), 2);
  this->ExpectAgeAndHeight(result.ValueList()[0], 10, 100);
  this->ExpectAgeAndHeight(result.ValueList()[1], 20, 200);
}

TYPED_TEST(ExpressionEvaluatorPropertyLookup, MapLiteralDistinguishesVertexFromEdge) {
  // One symbol holds a vertex and then an edge, where `UNWIND [n, e] AS x` binds both to it.
  auto v1 = this->dba.InsertVertex();
  this->SetAgeAndHeight(v1, 10, 100);

  auto v2 = this->dba.InsertVertex();
  auto e1 = this->dba.InsertEdge(&v1, &v2, this->dba.NameToEdgeType("edge_type"));
  ASSERT_TRUE(e1.has_value());
  this->SetAgeAndHeight(*e1, 20, 200);
  this->dba.AdvanceCommand();
  ASSERT_TRUE(v1.Gid() == e1->Gid()) << "the test only says anything while the two ids collide";

  auto *map = this->MapOfAgeAndHeight();
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);

  frame_writer.Write(this->symbol, TypedValue(v1));
  this->ExpectAgeAndHeight(this->Eval(map), 10, 100);

  frame_writer.Write(this->symbol, TypedValue(*e1));
  this->ExpectAgeAndHeight(this->Eval(map), 20, 200);
}

TYPED_TEST(ExpressionEvaluatorPropertyLookup, Null) {
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
  frame_writer.Write(this->symbol, TypedValue());
  EXPECT_TRUE(this->Value(this->prop_age).IsNull());
}

TYPED_TEST(ExpressionEvaluatorPropertyLookup, Map) {
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
  frame_writer.Write(this->symbol,
                     TypedValue(std::map<std::string, TypedValue>{{this->prop_age.first, TypedValue(10)}}));
  EXPECT_EQ(this->Value(this->prop_age).ValueInt(), 10);
  EXPECT_TRUE(this->Value(this->prop_height).IsNull());
}

template <typename StorageType>
class ExpressionEvaluatorAllPropertiesLookup : public ExpressionEvaluatorTest<StorageType> {
 protected:
  std::pair<std::string, memgraph::storage::PropertyId> prop_age =
      std::make_pair("age", this->dba.NameToProperty("age"));
  std::pair<std::string, memgraph::storage::PropertyId> prop_height =
      std::make_pair("height", this->dba.NameToProperty("height"));
  Identifier *identifier = this->storage.template Create<Identifier>("element");
  Symbol symbol = this->symbol_table.CreateSymbol("element", true);

  void SetUp() override { identifier->MapTo(symbol); }

  auto Value() {
    auto *op = this->storage.template Create<AllPropertiesLookup>(identifier);
    return this->Eval(op);
  }
};

TYPED_TEST_SUITE(ExpressionEvaluatorAllPropertiesLookup, StorageTypes);

TYPED_TEST(ExpressionEvaluatorAllPropertiesLookup, Vertex) {
  auto v1 = this->dba.InsertVertex();
  ASSERT_TRUE(v1.SetProperty(this->prop_age.second, memgraph::storage::PropertyValue(10)).has_value());
  this->dba.AdvanceCommand();
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
  frame_writer.Write(this->symbol, TypedValue(v1));
  auto all_properties = this->Value();
  EXPECT_TRUE(all_properties.IsMap());
}

TYPED_TEST(ExpressionEvaluatorAllPropertiesLookup, Edge) {
  auto v1 = this->dba.InsertVertex();
  auto v2 = this->dba.InsertVertex();
  auto e12 = this->dba.InsertEdge(&v1, &v2, this->dba.NameToEdgeType("edge_type"));
  ASSERT_TRUE(e12.has_value());
  ASSERT_TRUE(e12->SetProperty(this->prop_age.second, memgraph::storage::PropertyValue(10)).has_value());
  this->dba.AdvanceCommand();
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
  frame_writer.Write(this->symbol, TypedValue(*e12));
  auto all_properties = this->Value();
  EXPECT_TRUE(all_properties.IsMap());
}

TYPED_TEST(ExpressionEvaluatorAllPropertiesLookup, Duration) {
  const memgraph::utils::Duration dur({10, 1, 30, 2, 22, 45});
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
  frame_writer.Write(this->symbol, TypedValue(dur));
  auto all_properties = this->Value();
  EXPECT_TRUE(all_properties.IsMap());
}

TYPED_TEST(ExpressionEvaluatorAllPropertiesLookup, Date) {
  const memgraph::utils::Date date({1996, 11, 22});
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
  frame_writer.Write(this->symbol, TypedValue(date));
  auto all_properties = this->Value();
  EXPECT_TRUE(all_properties.IsMap());
}

TYPED_TEST(ExpressionEvaluatorAllPropertiesLookup, LocalTime) {
  const memgraph::utils::LocalTime lt({1, 2, 3, 11, 22});
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
  frame_writer.Write(this->symbol, TypedValue(lt));
  auto all_properties = this->Value();
  ASSERT_TRUE(all_properties.IsMap());
  EXPECT_EQ(all_properties.ValueMap().at("nanosecond").ValueInt(), 11 * 1'000'000 + 22 * 1'000);
}

TYPED_TEST(ExpressionEvaluatorAllPropertiesLookup, LocalDateTime) {
  auto test = [&]() {
    const memgraph::utils::LocalDateTime ldt({1993, 8, 6}, {2, 3, 4, 55, 40});
    auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
    frame_writer.Write(this->symbol, TypedValue(ldt));
    auto all_properties = this->Value();
    ASSERT_TRUE(all_properties.IsMap());
    EXPECT_EQ(all_properties.ValueMap().at("nanosecond").ValueInt(), 55 * 1'000'000 + 40 * 1'000);
  };
  HandleTimezone htz;
  test();
  htz.Set("Europe/Rome");
  test();
  htz.Set("America/Los_Angeles");
  test();
}

TYPED_TEST(ExpressionEvaluatorAllPropertiesLookup, ZonedDateTime) {
  const auto zdt = memgraph::utils::ZonedDateTime(
      {{2024, 3, 25}, {14, 18, 13, 206, 22}, memgraph::utils::Timezone("Europe/Zagreb")});
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
  frame_writer.Write(this->symbol, TypedValue(zdt));
  ASSERT_THROW(this->Value(), QueryRuntimeException);
}

TYPED_TEST(ExpressionEvaluatorAllPropertiesLookup, Null) {
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
  frame_writer.Write(this->symbol, TypedValue());
  auto all_properties = this->Value();
  EXPECT_TRUE(all_properties.IsNull());
}

TYPED_TEST(ExpressionEvaluatorAllPropertiesLookup, Map) {
  auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
  frame_writer.Write(this->symbol,
                     TypedValue(std::map<std::string, TypedValue>{{this->prop_age.first, TypedValue(10)}}));
  auto all_properties = this->Value();
  EXPECT_TRUE(all_properties.IsMap());
}

template <typename StorageType>
class FunctionTest : public ExpressionEvaluatorTest<StorageType> {
 protected:
  std::vector<Expression *> ExpressionsFromTypedValues(const std::vector<TypedValue> &tvs) {
    std::vector<Expression *> expressions;
    expressions.reserve(tvs.size());

    for (size_t i = 0; i < tvs.size(); ++i) {
      auto *ident = this->storage.template Create<Identifier>("arg_" + std::to_string(i), true);
      auto sym = this->symbol_table.CreateSymbol("arg_" + std::to_string(i), true);
      ident->MapTo(sym);
      auto frame_writer = FrameWriter(this->frame, nullptr, this->ctx.memory);
      frame_writer.Write(sym, tvs[i]);
      expressions.push_back(ident);
    }

    return expressions;
  }

  TypedValue EvaluateFunctionWithExprs(const std::string &function_name, const std::vector<Expression *> &expressions) {
    auto *op = this->storage.template Create<Function>(function_name, expressions);
    return this->Eval(op);
  }

  template <class... TArgs>
  TypedValue EvaluateFunction(const std::string &function_name, std::tuple<TArgs...> args) {
    std::vector<TypedValue> tv_args;
    tv_args.reserve(args.size());
    for (auto &arg : args) tv_args.emplace_back(std::move(arg));
    return EvaluateFunctionWithExprs(function_name, ExpressionsFromTypedValues(tv_args));
  }

  template <class... TArgs>
  TypedValue EvaluateFunction(const std::string &function_name, TArgs &&...args) {
    return EvaluateFunctionWithExprs(function_name,
                                     ExpressionsFromTypedValues(std::vector<TypedValue>{TypedValue(args)...}));
  }
};

TYPED_TEST_SUITE(FunctionTest, StorageTypes);

// A slot outside the resolved table means the plan's AstStorage is not the one its Function
// nodes were indexed into. That is a broken invariant, and it is contained to the query.
TYPED_TEST(FunctionTest, OutOfRangeUserFunctionSlotThrows) {
  auto *op = this->storage.template Create<Function>("SIZE", std::vector<Expression *>{});
  op->is_user_defined_ = true;
  op->user_function_id_ = 0;
  // Non-null but empty, so slot 0 is out of range rather than falling back to resolution by name.
  this->ctx.resolved_user_functions = std::make_shared<memgraph::query::ResolvedUserFunctions>();

  EXPECT_THROW(this->Eval(op), QueryRuntimeException);
}

template <class... TArgs>
static TypedValue MakeTypedValueList(TArgs &&...args) {
  return TypedValue(std::vector<TypedValue>{TypedValue(args)...});
}

static void CompareList(const TypedValue &lhs, const TypedValue &rhs) {
  if (lhs.IsNull() || rhs.IsNull()) {
    ASSERT_EQ(lhs.IsNull(), rhs.IsNull());
    return;
  }
  ASSERT_TRUE(lhs.IsList());
  ASSERT_TRUE(rhs.IsList());
  const auto &list_lhs = lhs.ValueList();
  const auto &list_rhs = rhs.ValueList();
  ASSERT_EQ(list_lhs.size(), list_rhs.size());
  for (size_t i = 0; i < list_lhs.size(); i++) {
    const auto &l = list_lhs[i];
    const auto &r = list_rhs[i];
    ASSERT_EQ(l.type(), r.type());
    if (l.IsNull()) {
      ASSERT_EQ(l.IsNull(), r.IsNull());
    } else if (l.IsBool()) {
      ASSERT_EQ(l.ValueBool(), r.ValueBool());
    } else if (l.IsInt()) {
      ASSERT_EQ(l.ValueInt(), r.ValueInt());
    } else if (l.IsDouble()) {
      ASSERT_EQ(l.ValueDouble(), r.ValueDouble());
    } else if (l.IsString()) {
      ASSERT_EQ(l.ValueString(), r.ValueString());
    } else {
      ASSERT_TRUE(false);
    }
  }
}

TYPED_TEST(FunctionTest, EndNode) {
  ASSERT_THROW(this->EvaluateFunction("ENDNODE"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("ENDNODE", TypedValue()).IsNull());
  auto v1 = this->dba.InsertVertex();
  ASSERT_TRUE(v1.AddLabel(this->dba.NameToLabel("label1")).has_value());
  auto v2 = this->dba.InsertVertex();
  ASSERT_TRUE(v2.AddLabel(this->dba.NameToLabel("label2")).has_value());
  auto e = this->dba.InsertEdge(&v1, &v2, this->dba.NameToEdgeType("t"));
  ASSERT_TRUE(e.has_value());
  ASSERT_TRUE(*this->EvaluateFunction("ENDNODE", *e)
                   .ValueVertex()
                   .HasLabel(memgraph::storage::View::NEW, this->dba.NameToLabel("label2")));
  ASSERT_THROW(this->EvaluateFunction("ENDNODE", 2), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, Head) {
  ASSERT_THROW(this->EvaluateFunction("HEAD"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("HEAD", TypedValue()).IsNull());
  auto argument = MakeTypedValueList(3, 4, 5);
  ASSERT_EQ(this->EvaluateFunction("HEAD", argument).ValueInt(), 3);
  argument.ValueList().clear();
  ASSERT_TRUE(this->EvaluateFunction("HEAD", argument).IsNull());
  ASSERT_THROW(this->EvaluateFunction("HEAD", 2), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, Properties) {
  ASSERT_THROW(this->EvaluateFunction("PROPERTIES"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("PROPERTIES", TypedValue()).IsNull());
  auto v1 = this->dba.InsertVertex();
  ASSERT_TRUE(v1.SetProperty(this->dba.NameToProperty("height"), memgraph::storage::PropertyValue(5)).has_value());
  ASSERT_TRUE(v1.SetProperty(this->dba.NameToProperty("age"), memgraph::storage::PropertyValue(10)).has_value());
  auto v2 = this->dba.InsertVertex();
  auto e = this->dba.InsertEdge(&v1, &v2, this->dba.NameToEdgeType("type1"));
  ASSERT_TRUE(e.has_value());
  ASSERT_TRUE(e->SetProperty(this->dba.NameToProperty("height"), memgraph::storage::PropertyValue(3)).has_value());
  ASSERT_TRUE(e->SetProperty(this->dba.NameToProperty("age"), memgraph::storage::PropertyValue(15)).has_value());
  this->dba.AdvanceCommand();

  auto prop_values_to_int = [](TypedValue t) {
    std::unordered_map<std::string, int> properties;
    for (auto property : t.ValueMap()) {
      properties[std::string(property.first)] = property.second.ValueInt();
    }
    return properties;
  };

  ASSERT_THAT(prop_values_to_int(this->EvaluateFunction("PROPERTIES", v1)),
              UnorderedElementsAre(testing::Pair("height", 5), testing::Pair("age", 10)));
  ASSERT_THAT(prop_values_to_int(this->EvaluateFunction("PROPERTIES", *e)),
              UnorderedElementsAre(testing::Pair("height", 3), testing::Pair("age", 15)));
  ASSERT_THROW(this->EvaluateFunction("PROPERTIES", 2), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, Last) {
  ASSERT_THROW(this->EvaluateFunction("LAST"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("LAST", TypedValue()).IsNull());
  auto argument = MakeTypedValueList(3, 4, 5);
  ASSERT_EQ(this->EvaluateFunction("LAST", argument).ValueInt(), 5);
  argument.ValueList().clear();
  ASSERT_TRUE(this->EvaluateFunction("LAST", argument).IsNull());
  ASSERT_THROW(this->EvaluateFunction("LAST", 5), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, NullIf) {
  ASSERT_THROW(this->EvaluateFunction("NULLIF"), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("NULLIF", 1), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("NULLIF", 1, 2, 3), QueryRuntimeException);

  // Equal arguments are taken away, unequal ones leave the first standing.
  ASSERT_TRUE(this->EvaluateFunction("NULLIF", 1, 1).IsNull());
  ASSERT_EQ(this->EvaluateFunction("NULLIF", 1, 2).ValueInt(), 1);
  ASSERT_TRUE(this->EvaluateFunction("NULLIF", "abc", "abc").IsNull());
  ASSERT_EQ(this->EvaluateFunction("NULLIF", "abc", "def").ValueString(), "abc");
  ASSERT_TRUE(this->EvaluateFunction("NULLIF", true, true).IsNull());
  ASSERT_FALSE(this->EvaluateFunction("NULLIF", false, true).ValueBool());

  // An integer and a float of the same value are equal, so either order is taken away.
  ASSERT_TRUE(this->EvaluateFunction("NULLIF", 1, 1.0).IsNull());
  ASSERT_TRUE(this->EvaluateFunction("NULLIF", 1.0, 1).IsNull());

  // Two different types are unequal rather than an error.
  ASSERT_EQ(this->EvaluateFunction("NULLIF", 1, "1").ValueInt(), 1);
  ASSERT_TRUE(this->EvaluateFunction("NULLIF", true, 1).ValueBool());

  // A Null decides nothing, so the first argument stands whatever it is.
  ASSERT_EQ(this->EvaluateFunction("NULLIF", 1, TypedValue()).ValueInt(), 1);
  ASSERT_TRUE(this->EvaluateFunction("NULLIF", TypedValue(), 1).IsNull());
  ASSERT_TRUE(this->EvaluateFunction("NULLIF", TypedValue(), TypedValue()).IsNull());

  ASSERT_TRUE(this->EvaluateFunction("NULLIF", MakeTypedValueList(1, 2), MakeTypedValueList(1, 2)).IsNull());
  ASSERT_TRUE(this->EvaluateFunction("NULLIF", MakeTypedValueList(), MakeTypedValueList()).IsNull());
  CompareList(this->EvaluateFunction("NULLIF", MakeTypedValueList(1, 2), MakeTypedValueList(1, 3)),
              MakeTypedValueList(1, 2));
  // A list is not equal to the scalar it holds, so the scalar stands.
  ASSERT_EQ(this->EvaluateFunction("NULLIF", 2, MakeTypedValueList(2)).ValueInt(), 2);

  // nullIf reads equality, and not equivalence. The two relations answer differently for exactly one
  // shape -- a container holding a Null -- so it is the only thing that can pin which one is read.
  // Equivalence, the relation DISTINCT and grouping are keyed by, holds this pair the same value:
  auto null_element = MakeTypedValueList(TypedValue());
  ASSERT_TRUE(TypedValue::BoolEqual{}(null_element, MakeTypedValueList(TypedValue())));
  // Equality leaves it undecided instead, and that is the answer nullIf follows, so the list stands.
  // Reading equivalence here would answer Null. See TypedValue.EqualityOfAContainerHoldingNullIsUndecided.
  CompareList(this->EvaluateFunction("NULLIF", null_element, MakeTypedValueList(TypedValue())), null_element);
  auto trailing_null = MakeTypedValueList(1, TypedValue());
  CompareList(this->EvaluateFunction("NULLIF", trailing_null, MakeTypedValueList(1, TypedValue())), trailing_null);
  CompareList(this->EvaluateFunction("NULLIF", MakeTypedValueList(1), MakeTypedValueList(TypedValue())),
              MakeTypedValueList(1));
  // A pair decided unequal settles the comparison, and unequal leaves the list standing all the same.
  CompareList(
      this->EvaluateFunction("NULLIF", MakeTypedValueList(1, TypedValue()), MakeTypedValueList(2, TypedValue())),
      MakeTypedValueList(1, TypedValue()));

  // A map holding a Null is the same story.
  auto null_valued = TypedValue(std::map<std::string, TypedValue>{{"a", TypedValue()}});
  ASSERT_TRUE(this->EvaluateFunction("NULLIF", null_valued, null_valued).IsMap());
  auto one_valued = TypedValue(std::map<std::string, TypedValue>{{"a", TypedValue(1)}});
  ASSERT_TRUE(this->EvaluateFunction("NULLIF", one_valued, one_valued).IsNull());

  // A NaN is not equal to itself, so it is never taken away.
  auto const nan = std::numeric_limits<double>::quiet_NaN();
  ASSERT_TRUE(std::isnan(this->EvaluateFunction("NULLIF", nan, nan).ValueDouble()));

  // Durations follow the same equality the `=` operator reads.
  const memgraph::utils::Duration one_day({1, 0, 0, 0, 0, 0});
  const memgraph::utils::Duration one_hour({0, 1, 0, 0, 0, 0});
  ASSERT_TRUE(this->EvaluateFunction("NULLIF", TypedValue(one_day), TypedValue(one_day)).IsNull());
  ASSERT_EQ(this->EvaluateFunction("NULLIF", TypedValue(one_day), TypedValue(one_hour)).ValueDuration(), one_day);

  // Nodes compare by identity, so two nodes carrying the same property are still unequal.
  auto first = this->dba.InsertVertex();
  auto second = this->dba.InsertVertex();
  auto const prop = this->dba.NameToProperty("p");
  ASSERT_TRUE(first.SetProperty(prop, memgraph::storage::PropertyValue(1)).has_value());
  ASSERT_TRUE(second.SetProperty(prop, memgraph::storage::PropertyValue(1)).has_value());
  this->dba.AdvanceCommand();
  ASSERT_TRUE(this->EvaluateFunction("NULLIF", TypedValue(first), TypedValue(first)).IsNull());
  ASSERT_EQ(this->EvaluateFunction("NULLIF", TypedValue(first), TypedValue(second)).ValueVertex(), first);

  // A pair no equality is defined over is an error here exactly as it is for `=`, which means the
  // same class of error: a query error the client is told is its own, and not one the driver may
  // replay. A graph against some other type never reaches that comparison, since differing types
  // are unequal first.
  auto graph = TypedValue(memgraph::query::Graph(memgraph::utils::NewDeleteResource()));
  auto other_graph = TypedValue(memgraph::query::Graph(memgraph::utils::NewDeleteResource()));
  auto const graph_pair = this->ExpressionsFromTypedValues({graph, other_graph});
  ASSERT_THROW(this->Eval(this->storage.template Create<EqualOperator>(graph_pair[0], graph_pair[1])),
               QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("NULLIF", graph, other_graph), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("NULLIF", graph, 1).IsGraph());
}

TYPED_TEST(FunctionTest, Size) {
  ASSERT_THROW(this->EvaluateFunction("SIZE"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("SIZE", TypedValue()).IsNull());
  auto argument = MakeTypedValueList(3, 4, 5);
  ASSERT_EQ(this->EvaluateFunction("SIZE", argument).ValueInt(), 3);
  ASSERT_EQ(this->EvaluateFunction("SIZE", "john").ValueInt(), 4);
  ASSERT_EQ(this->EvaluateFunction("SIZE",
                                   std::map<std::string, TypedValue>{
                                       {"a", TypedValue(5)}, {"b", TypedValue(true)}, {"c", TypedValue("123")}})
                .ValueInt(),
            3);
  ASSERT_THROW(this->EvaluateFunction("SIZE", 5), QueryRuntimeException);

  auto v0 = this->dba.InsertVertex();
  memgraph::query::Path path(v0);
  EXPECT_EQ(this->EvaluateFunction("SIZE", path).ValueInt(), 0);
  auto v1 = this->dba.InsertVertex();
  auto edge = this->dba.InsertEdge(&v0, &v1, this->dba.NameToEdgeType("type"));
  ASSERT_TRUE(edge.has_value());
  path.Expand(*edge);
  path.Expand(v1);
  EXPECT_EQ(this->EvaluateFunction("SIZE", path).ValueInt(), 1);
}

TYPED_TEST(FunctionTest, SizeCountsCodePoints) {
  // size() of a string is its length in code points, not the size of its UTF-8
  // buffer. Escapes keep the normalisation of the input explicit.
  EXPECT_EQ(this->EvaluateFunction("SIZE", "\u00E9").ValueInt(), 1);
  EXPECT_EQ(this->EvaluateFunction("SIZE", "\u4E2D").ValueInt(), 1);
  EXPECT_EQ(this->EvaluateFunction("SIZE", "a\u00E9b").ValueInt(), 3);
  EXPECT_EQ(this->EvaluateFunction("SIZE", "\U0001F600").ValueInt(), 1);
  EXPECT_EQ(this->EvaluateFunction("SIZE", "").ValueInt(), 0);

  // A decomposed character is two code points, so it counts as two.
  EXPECT_EQ(this->EvaluateFunction("SIZE", "e\u0301").ValueInt(), 2);

  // ASCII is unaffected.
  EXPECT_EQ(this->EvaluateFunction("SIZE", "john").ValueInt(), 4);
}

TYPED_TEST(FunctionTest, StartNode) {
  ASSERT_THROW(this->EvaluateFunction("STARTNODE"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("STARTNODE", TypedValue()).IsNull());
  auto v1 = this->dba.InsertVertex();
  ASSERT_TRUE(v1.AddLabel(this->dba.NameToLabel("label1")).has_value());
  auto v2 = this->dba.InsertVertex();
  ASSERT_TRUE(v2.AddLabel(this->dba.NameToLabel("label2")).has_value());
  auto e = this->dba.InsertEdge(&v1, &v2, this->dba.NameToEdgeType("t"));
  ASSERT_TRUE(e.has_value());
  ASSERT_TRUE(*this->EvaluateFunction("STARTNODE", *e)
                   .ValueVertex()
                   .HasLabel(memgraph::storage::View::NEW, this->dba.NameToLabel("label1")));
  ASSERT_THROW(this->EvaluateFunction("STARTNODE", 2), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, IsEmpty) {
  ASSERT_THROW(this->EvaluateFunction("ISEMPTY"), QueryRuntimeException);

  auto null = TypedValue{};

  ASSERT_TRUE(this->EvaluateFunction("ISEMPTY", null).IsNull());

  auto empty_list = TypedValue(std::vector<TypedValue>{});
  auto empty_map = TypedValue(std::map<std::string, TypedValue>{});
  auto empty_string = TypedValue("");

  ASSERT_TRUE(this->EvaluateFunction("ISEMPTY", empty_list).ValueBool());
  ASSERT_TRUE(this->EvaluateFunction("ISEMPTY", empty_map).ValueBool());
  ASSERT_TRUE(this->EvaluateFunction("ISEMPTY", empty_string).ValueBool());

  auto non_empty_list = TypedValue(std::vector{null});
  auto non_empty_map = TypedValue(std::map{std::pair<std::string, TypedValue>{"key", null}});
  auto non_empty_string = TypedValue("nonempty");

  ASSERT_FALSE(this->EvaluateFunction("ISEMPTY", non_empty_list).ValueBool());
  ASSERT_FALSE(this->EvaluateFunction("ISEMPTY", non_empty_map).ValueBool());
  ASSERT_FALSE(this->EvaluateFunction("ISEMPTY", non_empty_string).ValueBool());
}

TYPED_TEST(FunctionTest, Degree) {
  ASSERT_THROW(this->EvaluateFunction("DEGREE"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("DEGREE", TypedValue()).IsNull());
  auto v1 = this->dba.InsertVertex();
  auto v2 = this->dba.InsertVertex();
  auto v3 = this->dba.InsertVertex();
  auto e12 = this->dba.InsertEdge(&v1, &v2, this->dba.NameToEdgeType("t"));
  ASSERT_TRUE(e12.has_value());
  ASSERT_TRUE(this->dba.InsertEdge(&v3, &v2, this->dba.NameToEdgeType("t")).has_value());
  this->dba.AdvanceCommand();
  ASSERT_EQ(this->EvaluateFunction("DEGREE", v1).ValueInt(), 1);
  ASSERT_EQ(this->EvaluateFunction("DEGREE", v2).ValueInt(), 2);
  ASSERT_EQ(this->EvaluateFunction("DEGREE", v3).ValueInt(), 1);
  ASSERT_THROW(this->EvaluateFunction("DEGREE", 2), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("DEGREE", *e12), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, InDegree) {
  ASSERT_THROW(this->EvaluateFunction("INDEGREE"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("INDEGREE", TypedValue()).IsNull());
  auto v1 = this->dba.InsertVertex();
  auto v2 = this->dba.InsertVertex();
  auto v3 = this->dba.InsertVertex();
  auto e12 = this->dba.InsertEdge(&v1, &v2, this->dba.NameToEdgeType("t"));
  ASSERT_TRUE(e12.has_value());
  ASSERT_TRUE(this->dba.InsertEdge(&v3, &v2, this->dba.NameToEdgeType("t")).has_value());
  this->dba.AdvanceCommand();
  ASSERT_EQ(this->EvaluateFunction("INDEGREE", v1).ValueInt(), 0);
  ASSERT_EQ(this->EvaluateFunction("INDEGREE", v2).ValueInt(), 2);
  ASSERT_EQ(this->EvaluateFunction("INDEGREE", v3).ValueInt(), 0);
  ASSERT_THROW(this->EvaluateFunction("INDEGREE", 2), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("INDEGREE", *e12), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, OutDegree) {
  ASSERT_THROW(this->EvaluateFunction("OUTDEGREE"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("OUTDEGREE", TypedValue()).IsNull());
  auto v1 = this->dba.InsertVertex();
  auto v2 = this->dba.InsertVertex();
  auto v3 = this->dba.InsertVertex();
  auto e12 = this->dba.InsertEdge(&v1, &v2, this->dba.NameToEdgeType("t"));
  ASSERT_TRUE(e12.has_value());
  ASSERT_TRUE(this->dba.InsertEdge(&v3, &v2, this->dba.NameToEdgeType("t")).has_value());
  this->dba.AdvanceCommand();
  ASSERT_EQ(this->EvaluateFunction("OUTDEGREE", v1).ValueInt(), 1);
  ASSERT_EQ(this->EvaluateFunction("OUTDEGREE", v2).ValueInt(), 0);
  ASSERT_EQ(this->EvaluateFunction("OUTDEGREE", v3).ValueInt(), 1);
  ASSERT_THROW(this->EvaluateFunction("OUTDEGREE", 2), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("OUTDEGREE", *e12), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, ToBoolean) {
  ASSERT_THROW(this->EvaluateFunction("TOBOOLEAN"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("TOBOOLEAN", TypedValue()).IsNull());
  ASSERT_EQ(this->EvaluateFunction("TOBOOLEAN", 123).ValueBool(), true);
  ASSERT_EQ(this->EvaluateFunction("TOBOOLEAN", -213).ValueBool(), true);
  ASSERT_EQ(this->EvaluateFunction("TOBOOLEAN", 0).ValueBool(), false);
  ASSERT_EQ(this->EvaluateFunction("TOBOOLEAN", " trUE \n\t").ValueBool(), true);
  ASSERT_EQ(this->EvaluateFunction("TOBOOLEAN", "\n\tFalsE").ValueBool(), false);
  ASSERT_TRUE(this->EvaluateFunction("TOBOOLEAN", "\n\tFALSEA ").IsNull());
  ASSERT_EQ(this->EvaluateFunction("TOBOOLEAN", true).ValueBool(), true);
  ASSERT_EQ(this->EvaluateFunction("TOBOOLEAN", false).ValueBool(), false);
  // Rejected types throw (this is the distinction from TOBOOLEANORNULL, which returns null).
  ASSERT_THROW(this->EvaluateFunction("TOBOOLEAN", 3.5), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("TOBOOLEAN", MakeTypedValueList(1, 2, 3)), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("TOBOOLEAN", TypedValue(std::map<std::string, TypedValue>{})),
               QueryRuntimeException);
}

TYPED_TEST(FunctionTest, ToFloat) {
  ASSERT_THROW(this->EvaluateFunction("TOFLOAT"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("TOFLOAT", TypedValue()).IsNull());
  ASSERT_EQ(this->EvaluateFunction("TOFLOAT", " -3.5 \n\t").ValueDouble(), -3.5);
  ASSERT_EQ(this->EvaluateFunction("TOFLOAT", "\n\t0.5e-1").ValueDouble(), 0.05);
  ASSERT_TRUE(this->EvaluateFunction("TOFLOAT", "\n\t3.4e-3X ").IsNull());
  ASSERT_EQ(this->EvaluateFunction("TOFLOAT", -3.5).ValueDouble(), -3.5);
  ASSERT_EQ(this->EvaluateFunction("TOFLOAT", -3).ValueDouble(), -3.0);
  ASSERT_EQ(this->EvaluateFunction("TOFLOAT", true).ValueDouble(), 1.0);
  ASSERT_EQ(this->EvaluateFunction("TOFLOAT", false).ValueDouble(), 0.0);
  // Rejected types throw (this is the distinction from TOFLOATORNULL, which returns null).
  ASSERT_THROW(this->EvaluateFunction("TOFLOAT", MakeTypedValueList(1, 2, 3)), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("TOFLOAT", TypedValue(std::map<std::string, TypedValue>{})),
               QueryRuntimeException);
}

TYPED_TEST(FunctionTest, ToInteger) {
  ASSERT_THROW(this->EvaluateFunction("TOINTEGER"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("TOINTEGER", TypedValue()).IsNull());
  ASSERT_EQ(this->EvaluateFunction("TOINTEGER", false).ValueInt(), 0);
  ASSERT_EQ(this->EvaluateFunction("TOINTEGER", true).ValueInt(), 1);
  ASSERT_EQ(this->EvaluateFunction("TOINTEGER", "\n\t3").ValueInt(), 3);
  ASSERT_EQ(this->EvaluateFunction("TOINTEGER", " -3.5 \n\t").ValueInt(), -3);
  ASSERT_TRUE(this->EvaluateFunction("TOINTEGER", "\n\t3X ").IsNull());
  ASSERT_EQ(this->EvaluateFunction("TOINTEGER", -3.5).ValueInt(), -3);
  ASSERT_EQ(this->EvaluateFunction("TOINTEGER", 3.5).ValueInt(), 3);
  // Rejected types throw (the distinction from TOINTEGERORNULL, which returns null).
  ASSERT_THROW(this->EvaluateFunction("TOINTEGER", MakeTypedValueList(1, 2, 3)), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("TOINTEGER", TypedValue(std::map<std::string, TypedValue>{})),
               QueryRuntimeException);
}

TYPED_TEST(FunctionTest, ToIntegerPreservesFullInt64Range) {
  // Every int64 survives the conversion, including values near the limits that
  // a double cannot represent, and adjacent inputs stay distinct.
  ASSERT_EQ(this->EvaluateFunction("TOINTEGER", "9223372036854775807").ValueInt(), std::numeric_limits<int64_t>::max());
  ASSERT_EQ(this->EvaluateFunction("TOINTEGER", "9223372036854775806").ValueInt(),
            std::numeric_limits<int64_t>::max() - 1);
  ASSERT_EQ(this->EvaluateFunction("TOINTEGER", "-9223372036854775808").ValueInt(),
            std::numeric_limits<int64_t>::min());
  ASSERT_NE(this->EvaluateFunction("TOINTEGER", "9223372036854775807").ValueInt(),
            this->EvaluateFunction("TOINTEGER", "9223372036854775806").ValueInt());

  // A string naming a value with no integer counterpart is an error: it named
  // a number exactly, and silently returning some other one would be worse
  // than saying so. This holds however the number is written.
  ASSERT_THROW(this->EvaluateFunction("TOINTEGER", "9223372036854775808"), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("TOINTEGER", "99999999999999999999"), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("TOINTEGER", "1e30"), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("TOINTEGER", "-99999999999999999999"), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("TOINTEGER", "9223372036854775808.5"), QueryRuntimeException);

  // Text naming no number at all is null rather than an error: nothing was
  // asked for that could not be given.
  ASSERT_TRUE(this->EvaluateFunction("TOINTEGER", "banana").IsNull());
  ASSERT_TRUE(this->EvaluateFunction("TOINTEGER", "").IsNull());
  ASSERT_TRUE(this->EvaluateFunction("TOINTEGER", "   ").IsNull());

  // A floating point argument saturates instead, and NaN converts to zero.
  ASSERT_EQ(this->EvaluateFunction("TOINTEGER", 1.0e30).ValueInt(), std::numeric_limits<int64_t>::max());
  ASSERT_EQ(this->EvaluateFunction("TOINTEGER", -1.0e30).ValueInt(), std::numeric_limits<int64_t>::min());
  ASSERT_EQ(this->EvaluateFunction("TOINTEGER", std::nan("")).ValueInt(), 0);

  // The bottom of the range is exactly representable as a double and belongs to
  // it, so it converts rather than saturating into place by luck. The top is
  // not representable, which is why the bound above it is the one tested.
  const auto lowest = static_cast<double>(std::numeric_limits<int64_t>::min());
  ASSERT_EQ(this->EvaluateFunction("TOINTEGER", lowest).ValueInt(), std::numeric_limits<int64_t>::min());
  ASSERT_EQ(this->EvaluateFunction("TOINTEGER", "-9223372036854775808.0").ValueInt(),
            std::numeric_limits<int64_t>::min());

  // Forms that only a floating-point parse accepts keep working.
  ASSERT_EQ(this->EvaluateFunction("TOINTEGER", " -3.5 \n\t").ValueInt(), -3);
  ASSERT_EQ(this->EvaluateFunction("TOINTEGER", "1e3").ValueInt(), 1000);
  ASSERT_TRUE(this->EvaluateFunction("TOINTEGER", "\n\t3X ").IsNull());
}

TYPED_TEST(FunctionTest, ToIntegerOrNullOnOutOfRange) {
  // The OrNull form reports every failure the same way, so a value out of
  // range is null here rather than the error the strict form raises.
  ASSERT_TRUE(this->EvaluateFunction("TOINTEGERORNULL", "99999999999999999999").IsNull());
  ASSERT_TRUE(this->EvaluateFunction("TOINTEGERORNULL", "9223372036854775808").IsNull());
  ASSERT_TRUE(this->EvaluateFunction("TOINTEGERORNULL", "1e30").IsNull());
  ASSERT_TRUE(this->EvaluateFunction("TOINTEGERORNULL", "not a number").IsNull());

  ASSERT_EQ(this->EvaluateFunction("TOINTEGERORNULL", "9223372036854775807").ValueInt(),
            std::numeric_limits<int64_t>::max());
  // A floating point argument still saturates rather than going null.
  ASSERT_EQ(this->EvaluateFunction("TOINTEGERORNULL", 1.0e30).ValueInt(), std::numeric_limits<int64_t>::max());
}

TYPED_TEST(FunctionTest, ToBooleanOrNull) {
  ASSERT_THROW(this->EvaluateFunction("TOBOOLEANORNULL"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("TOBOOLEANORNULL", TypedValue()).IsNull());
  ASSERT_EQ(this->EvaluateFunction("TOBOOLEANORNULL", 123).ValueBool(), true);
  ASSERT_EQ(this->EvaluateFunction("TOBOOLEANORNULL", 0).ValueBool(), false);
  ASSERT_EQ(this->EvaluateFunction("TOBOOLEANORNULL", " trUE \n\t").ValueBool(), true);
  ASSERT_TRUE(this->EvaluateFunction("TOBOOLEANORNULL", "not a bool").IsNull());
  ASSERT_EQ(this->EvaluateFunction("TOBOOLEANORNULL", true).ValueBool(), true);
  // unsupported types -> null (strict TOBOOLEAN throws)
  ASSERT_TRUE(this->EvaluateFunction("TOBOOLEANORNULL", 3.5).IsNull());
  ASSERT_TRUE(this->EvaluateFunction("TOBOOLEANORNULL", MakeTypedValueList(1, 2, 3)).IsNull());
  ASSERT_TRUE(this->EvaluateFunction("TOBOOLEANORNULL", TypedValue(std::map<std::string, TypedValue>{})).IsNull());
}

TYPED_TEST(FunctionTest, ToFloatOrNull) {
  ASSERT_THROW(this->EvaluateFunction("TOFLOATORNULL"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("TOFLOATORNULL", TypedValue()).IsNull());
  ASSERT_EQ(this->EvaluateFunction("TOFLOATORNULL", " -3.5 \n\t").ValueDouble(), -3.5);
  ASSERT_TRUE(this->EvaluateFunction("TOFLOATORNULL", "\n\t3.4e-3X ").IsNull());
  ASSERT_EQ(this->EvaluateFunction("TOFLOATORNULL", -3).ValueDouble(), -3.0);
  ASSERT_EQ(this->EvaluateFunction("TOFLOATORNULL", true).ValueDouble(), 1.0);
  // unsupported types -> null (strict TOFLOAT throws)
  ASSERT_TRUE(this->EvaluateFunction("TOFLOATORNULL", MakeTypedValueList(1, 2, 3)).IsNull());
  ASSERT_TRUE(this->EvaluateFunction("TOFLOATORNULL", TypedValue(std::map<std::string, TypedValue>{})).IsNull());
}

TYPED_TEST(FunctionTest, ToIntegerOrNull) {
  ASSERT_THROW(this->EvaluateFunction("TOINTEGERORNULL"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("TOINTEGERORNULL", TypedValue()).IsNull());
  ASSERT_EQ(this->EvaluateFunction("TOINTEGERORNULL", true).ValueInt(), 1);
  ASSERT_EQ(this->EvaluateFunction("TOINTEGERORNULL", "\n\t3").ValueInt(), 3);
  ASSERT_EQ(this->EvaluateFunction("TOINTEGERORNULL", " -3.5 \n\t").ValueInt(), -3);
  ASSERT_TRUE(this->EvaluateFunction("TOINTEGERORNULL", "\n\t3X ").IsNull());
  ASSERT_EQ(this->EvaluateFunction("TOINTEGERORNULL", 3.5).ValueInt(), 3);
  // unsupported types -> null (strict TOINTEGER throws)
  ASSERT_TRUE(this->EvaluateFunction("TOINTEGERORNULL", MakeTypedValueList(1, 2, 3)).IsNull());
  ASSERT_TRUE(this->EvaluateFunction("TOINTEGERORNULL", TypedValue(std::map<std::string, TypedValue>{})).IsNull());
}

TYPED_TEST(FunctionTest, ToBooleanList) {
  ASSERT_THROW(this->EvaluateFunction("TOBOOLEANLIST"), QueryRuntimeException);
  CompareList(this->EvaluateFunction("TOBOOLEANLIST", MakeTypedValueList(TypedValue())),
              MakeTypedValueList(TypedValue()));
  CompareList(this->EvaluateFunction("TOBOOLEANLIST", MakeTypedValueList(123)), MakeTypedValueList(true));
  CompareList(this->EvaluateFunction("TOBOOLEANLIST", MakeTypedValueList(-213)), MakeTypedValueList(true));
  CompareList(this->EvaluateFunction("TOBOOLEANLIST", MakeTypedValueList(0)), MakeTypedValueList(false));
  CompareList(this->EvaluateFunction("TOBOOLEANLIST", MakeTypedValueList(" trUE \n\t")), MakeTypedValueList(true));
  CompareList(this->EvaluateFunction("TOBOOLEANLIST", MakeTypedValueList("\n\tFalsE")), MakeTypedValueList(false));
  CompareList(this->EvaluateFunction("TOBOOLEANLIST", MakeTypedValueList("\n\tFALSEA ")),
              MakeTypedValueList(TypedValue()));
  CompareList(this->EvaluateFunction("TOBOOLEANLIST", MakeTypedValueList(true)), MakeTypedValueList(true));
  CompareList(this->EvaluateFunction("TOBOOLEANLIST", MakeTypedValueList(false)), MakeTypedValueList(false));
  CompareList(this->EvaluateFunction("TOBOOLEANLIST", MakeTypedValueList(false, true, false)),
              MakeTypedValueList(false, true, false));
  // non-convertible element type -> null, no throw
  CompareList(this->EvaluateFunction("TOBOOLEANLIST", MakeTypedValueList(true, MakeTypedValueList(2), 0)),
              MakeTypedValueList(true, TypedValue(), false));
  CompareList(this->EvaluateFunction("TOBOOLEANLIST", MakeTypedValueList(3.5, true, 0)),
              MakeTypedValueList(TypedValue(), true, false));
  // Test empty list
  auto empty_list = TypedValue(std::vector<TypedValue>{});
  CompareList(this->EvaluateFunction("TOBOOLEANLIST", empty_list), empty_list);
  // Test non-list types
  ASSERT_THROW(this->EvaluateFunction("TOBOOLEANLIST", TypedValue(std::map<std::string, TypedValue>{})),
               QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("TOBOOLEANLIST", TypedValue("string")), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("TOBOOLEANLIST", TypedValue(42)), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("TOBOOLEANLIST", TypedValue(true)), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, ToFloatList) {
  ASSERT_THROW(this->EvaluateFunction("TOFLOATLIST"), QueryRuntimeException);
  CompareList(this->EvaluateFunction("TOFLOATLIST", MakeTypedValueList(TypedValue())),
              MakeTypedValueList(TypedValue()));
  CompareList(this->EvaluateFunction("TOFLOATLIST", MakeTypedValueList(" -3.5 \n\t")), MakeTypedValueList(-3.5));
  CompareList(this->EvaluateFunction("TOFLOATLIST", MakeTypedValueList("\n\t0.5e-1")), MakeTypedValueList(0.05));
  CompareList(this->EvaluateFunction("TOFLOATLIST", MakeTypedValueList("\n\t3.4e-3X ")),
              MakeTypedValueList(TypedValue()));
  CompareList(this->EvaluateFunction("TOFLOATLIST", MakeTypedValueList(-3.5)), MakeTypedValueList(-3.5));
  CompareList(this->EvaluateFunction("TOFLOATLIST", MakeTypedValueList(-3)), MakeTypedValueList(-3.0));
  CompareList(this->EvaluateFunction("TOFLOATLIST", MakeTypedValueList(-3, 3.5, 5.6)),
              MakeTypedValueList(-3.0, 3.5, 5.6));
  CompareList(this->EvaluateFunction("TOFLOATLIST", MakeTypedValueList(true)), MakeTypedValueList(1.0));
  CompareList(this->EvaluateFunction("TOFLOATLIST", MakeTypedValueList(false)), MakeTypedValueList(0.0));
  // non-convertible element type -> null, no throw
  CompareList(this->EvaluateFunction("TOFLOATLIST", MakeTypedValueList(1.5, MakeTypedValueList(2))),
              MakeTypedValueList(1.5, TypedValue()));
  // Test empty list
  auto empty_list = TypedValue(std::vector<TypedValue>{});
  CompareList(this->EvaluateFunction("TOFLOATLIST", empty_list), empty_list);
  // Test non-list types
  ASSERT_THROW(this->EvaluateFunction("TOFLOATLIST", TypedValue(std::map<std::string, TypedValue>{})),
               QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("TOFLOATLIST", TypedValue("string")), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("TOFLOATLIST", TypedValue(42)), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("TOFLOATLIST", true), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, ToIntegerList) {
  ASSERT_THROW(this->EvaluateFunction("TOINTEGERLIST"), QueryRuntimeException);
  CompareList(this->EvaluateFunction("TOINTEGERLIST", MakeTypedValueList(TypedValue())),
              MakeTypedValueList(TypedValue()));
  CompareList(this->EvaluateFunction("TOINTEGERLIST", MakeTypedValueList(false)), MakeTypedValueList(0));
  CompareList(this->EvaluateFunction("TOINTEGERLIST", MakeTypedValueList(true)), MakeTypedValueList(1));
  CompareList(this->EvaluateFunction("TOINTEGERLIST", MakeTypedValueList("\n\t3")), MakeTypedValueList(3));
  CompareList(this->EvaluateFunction("TOINTEGERLIST", MakeTypedValueList(" -3.5 \n\t")), MakeTypedValueList(-3));
  CompareList(this->EvaluateFunction("TOINTEGERLIST", MakeTypedValueList("\n\t3X ")), MakeTypedValueList(TypedValue()));
  CompareList(this->EvaluateFunction("TOINTEGERLIST", MakeTypedValueList(-3.5)), MakeTypedValueList(-3));
  CompareList(this->EvaluateFunction("TOINTEGERLIST", MakeTypedValueList(3.5)), MakeTypedValueList(3));
  CompareList(this->EvaluateFunction("TOINTEGERLIST", MakeTypedValueList(-3, 3.5, 5.6)), MakeTypedValueList(-3, 3, 5));
  // non-convertible element type -> null, no throw
  CompareList(this->EvaluateFunction("TOINTEGERLIST", MakeTypedValueList(3, MakeTypedValueList(2))),
              MakeTypedValueList(3, TypedValue()));
  // Test empty list
  auto empty_list = TypedValue(std::vector<TypedValue>{});
  CompareList(this->EvaluateFunction("TOINTEGERLIST", empty_list), empty_list);
  // Test non-list types
  ASSERT_THROW(this->EvaluateFunction("TOINTEGERLIST", TypedValue(std::map<std::string, TypedValue>{})),
               QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("TOINTEGERLIST", TypedValue("string")), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("TOINTEGERLIST", TypedValue(42)), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("TOINTEGERLIST", TypedValue(true)), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, ToStringList) {
  ASSERT_THROW(this->EvaluateFunction("TOSTRINGLIST"), QueryRuntimeException);
  // whole-arg null -> null (not a list containing null)
  ASSERT_TRUE(this->EvaluateFunction("TOSTRINGLIST", TypedValue()).IsNull());
  CompareList(this->EvaluateFunction("TOSTRINGLIST", MakeTypedValueList(TypedValue())),
              MakeTypedValueList(TypedValue()));
  CompareList(this->EvaluateFunction("TOSTRINGLIST", MakeTypedValueList(1, true, "x")),
              MakeTypedValueList("1", "true", "x"));
  // non-convertible element -> null, no throw
  CompareList(this->EvaluateFunction("TOSTRINGLIST", MakeTypedValueList(MakeTypedValueList(2))),
              MakeTypedValueList(TypedValue()));
  // Test empty list
  auto empty_list = TypedValue(std::vector<TypedValue>{});
  CompareList(this->EvaluateFunction("TOSTRINGLIST", empty_list), empty_list);
  // Test non-list types
  ASSERT_THROW(this->EvaluateFunction("TOSTRINGLIST", TypedValue("string")), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("TOSTRINGLIST", TypedValue(42)), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, Type) {
  ASSERT_THROW(this->EvaluateFunction("TYPE"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("TYPE", TypedValue()).IsNull());
  auto v1 = this->dba.InsertVertex();
  ASSERT_TRUE(v1.AddLabel(this->dba.NameToLabel("label1")).has_value());
  auto v2 = this->dba.InsertVertex();
  ASSERT_TRUE(v2.AddLabel(this->dba.NameToLabel("label2")).has_value());
  auto e = this->dba.InsertEdge(&v1, &v2, this->dba.NameToEdgeType("type1"));
  ASSERT_TRUE(e.has_value());
  ASSERT_EQ(this->EvaluateFunction("TYPE", *e).ValueString(), "type1");
  ASSERT_THROW(this->EvaluateFunction("TYPE", 2), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, ValueType) {
  using memgraph::storage::Enum;
  using memgraph::storage::EnumTypeId;
  using memgraph::storage::EnumValueId;
  using memgraph::storage::Point2d;
  using memgraph::storage::Point3d;
  using enum memgraph::storage::CoordinateReferenceSystem;
  ASSERT_THROW(this->EvaluateFunction("VALUETYPE"), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("VALUETYPE", TypedValue(), TypedValue()), QueryRuntimeException);
  ASSERT_EQ(this->EvaluateFunction("VALUETYPE", TypedValue()).ValueString(), "NULL");
  ASSERT_EQ(this->EvaluateFunction("VALUETYPE", TypedValue(true)).ValueString(), "BOOLEAN");
  ASSERT_EQ(this->EvaluateFunction("VALUETYPE", TypedValue(1)).ValueString(), "INTEGER");
  ASSERT_EQ(this->EvaluateFunction("VALUETYPE", TypedValue(1.1)).ValueString(), "FLOAT");
  ASSERT_EQ(this->EvaluateFunction("VALUETYPE", TypedValue("test")).ValueString(), "STRING");
  ASSERT_EQ(this->EvaluateFunction("VALUETYPE", TypedValue(std::vector<TypedValue>{TypedValue(1), TypedValue(2)}))
                .ValueString(),
            "LIST");
  ASSERT_EQ(this->EvaluateFunction("VALUETYPE", TypedValue(std::map<std::string, TypedValue>{{"test", TypedValue(1)}}))
                .ValueString(),
            "MAP");
  auto v1 = this->dba.InsertVertex();
  auto v2 = this->dba.InsertVertex();
  ASSERT_EQ(this->EvaluateFunction("VALUETYPE", v1).ValueString(), "NODE");
  auto e = this->dba.InsertEdge(&v1, &v2, this->dba.NameToEdgeType("type1"));
  ASSERT_TRUE(e.has_value());
  ASSERT_EQ(this->EvaluateFunction("VALUETYPE", *e).ValueString(), "RELATIONSHIP");
  Path p(v1, *e, v2);
  ASSERT_EQ(this->EvaluateFunction("VALUETYPE", p).ValueString(), "PATH");
  ASSERT_EQ(this->EvaluateFunction("VALUETYPE", TypedValue(Enum{EnumTypeId{0}, EnumValueId{0}})).ValueString(), "ENUM");
  ASSERT_EQ(this->EvaluateFunction("VALUETYPE", TypedValue(Point2d(Cartesian_2d, 1, 2))).ValueString(), "POINT");
  ASSERT_EQ(this->EvaluateFunction("VALUETYPE", TypedValue(Point3d(Cartesian_3d, 1, 2, 3))).ValueString(), "POINT");
  auto vn1 = std::make_shared<const memgraph::query::VirtualNode>(memgraph::query::VirtualNode({"L1"}, {}));
  auto vn2 = std::make_shared<const memgraph::query::VirtualNode>(memgraph::query::VirtualNode({"L2"}, {}));
  ASSERT_EQ(this->EvaluateFunction("VALUETYPE", TypedValue(*vn1)).ValueString(), "VIRTUAL_NODE");
  ASSERT_EQ(this->EvaluateFunction("VALUETYPE", TypedValue(memgraph::query::VirtualEdge(vn1, vn2, "ET"))).ValueString(),
            "VIRTUAL_RELATIONSHIP");
  ASSERT_EQ(
      this->EvaluateFunction("VALUETYPE", TypedValue(VirtualGraph(memgraph::utils::NewDeleteResource()))).ValueString(),
      "VIRTUAL_GRAPH");
}

TYPED_TEST(FunctionTest, Labels) {
  ASSERT_THROW(this->EvaluateFunction("LABELS"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("LABELS", TypedValue()).IsNull());
  auto v = this->dba.InsertVertex();
  ASSERT_TRUE(v.AddLabel(this->dba.NameToLabel("label1")).has_value());
  ASSERT_TRUE(v.AddLabel(this->dba.NameToLabel("label2")).has_value());
  this->dba.AdvanceCommand();
  std::vector<std::string> labels;
  auto _labels = this->EvaluateFunction("LABELS", v).ValueList();
  labels.reserve(_labels.size());
  for (auto label : _labels) {
    labels.emplace_back(label.ValueString());
  }
  ASSERT_THAT(labels, UnorderedElementsAre("label1", "label2"));
  ASSERT_THROW(this->EvaluateFunction("LABELS", 2), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, NodesRelationships) {
  EXPECT_THROW(this->EvaluateFunction("NODES"), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("RELATIONSHIPS"), QueryRuntimeException);
  EXPECT_TRUE(this->EvaluateFunction("NODES", TypedValue()).IsNull());
  EXPECT_TRUE(this->EvaluateFunction("RELATIONSHIPS", TypedValue()).IsNull());

  {
    auto v1 = this->dba.InsertVertex();
    auto v2 = this->dba.InsertVertex();
    auto v3 = this->dba.InsertVertex();
    auto e1 = this->dba.InsertEdge(&v1, &v2, this->dba.NameToEdgeType("Type"));
    ASSERT_TRUE(e1.has_value());
    auto e2 = this->dba.InsertEdge(&v2, &v3, this->dba.NameToEdgeType("Type"));
    ASSERT_TRUE(e2.has_value());
    memgraph::query::Path path{v1, *e1, v2, *e2, v3};
    this->dba.AdvanceCommand();

    auto _nodes = this->EvaluateFunction("NODES", path).ValueList();
    std::vector<memgraph::query::VertexAccessor> nodes;
    for (const auto &node : _nodes) {
      nodes.push_back(node.ValueVertex());
    }
    EXPECT_THAT(nodes, ElementsAre(v1, v2, v3));

    auto _edges = this->EvaluateFunction("RELATIONSHIPS", path).ValueList();
    std::vector<memgraph::query::EdgeAccessor> edges;
    for (const auto &edge : _edges) {
      edges.push_back(edge.ValueEdge());
    }
    EXPECT_THAT(edges, ElementsAre(*e1, *e2));
  }

  EXPECT_THROW(this->EvaluateFunction("NODES", 2), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("RELATIONSHIPS", 2), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, Range) {
  EXPECT_THROW(this->EvaluateFunction("RANGE"), QueryRuntimeException);
  EXPECT_TRUE(this->EvaluateFunction("RANGE", 1, 2, TypedValue()).IsNull());
  EXPECT_THROW(this->EvaluateFunction("RANGE", 1, TypedValue(), 1.3), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("RANGE", 1, 2, 0), QueryRuntimeException);
  EXPECT_THAT(ToIntList(this->EvaluateFunction("RANGE", 1, 3)), ElementsAre(1, 2, 3));
  EXPECT_THAT(ToIntList(this->EvaluateFunction("RANGE", -1, 5, 2)), ElementsAre(-1, 1, 3, 5));
  EXPECT_THAT(ToIntList(this->EvaluateFunction("RANGE", 2, 10, 3)), ElementsAre(2, 5, 8));
  EXPECT_THAT(ToIntList(this->EvaluateFunction("RANGE", 2, 2, 2)), ElementsAre(2));
  EXPECT_THAT(ToIntList(this->EvaluateFunction("RANGE", 3, 0, 5)), ElementsAre());
  EXPECT_THAT(ToIntList(this->EvaluateFunction("RANGE", 5, 1, -2)), ElementsAre(5, 3, 1));
  EXPECT_THAT(ToIntList(this->EvaluateFunction("RANGE", 6, 1, -2)), ElementsAre(6, 4, 2));
  EXPECT_THAT(ToIntList(this->EvaluateFunction("RANGE", 2, 2, -3)), ElementsAre(2));
  EXPECT_THAT(ToIntList(this->EvaluateFunction("RANGE", -2, 4, -1)), ElementsAre());
}

TYPED_TEST(FunctionTest, Keys) {
  ASSERT_THROW(this->EvaluateFunction("KEYS"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("KEYS", TypedValue()).IsNull());
  auto v1 = this->dba.InsertVertex();
  ASSERT_TRUE(v1.SetProperty(this->dba.NameToProperty("height"), memgraph::storage::PropertyValue(5)).has_value());
  ASSERT_TRUE(v1.SetProperty(this->dba.NameToProperty("age"), memgraph::storage::PropertyValue(10)).has_value());
  auto v2 = this->dba.InsertVertex();
  auto e = this->dba.InsertEdge(&v1, &v2, this->dba.NameToEdgeType("type1"));
  ASSERT_TRUE(e.has_value());
  ASSERT_TRUE(e->SetProperty(this->dba.NameToProperty("width"), memgraph::storage::PropertyValue(3)).has_value());
  ASSERT_TRUE(e->SetProperty(this->dba.NameToProperty("age"), memgraph::storage::PropertyValue(15)).has_value());
  this->dba.AdvanceCommand();

  auto prop_keys_to_string = [](TypedValue t) {
    std::vector<std::string> keys;
    for (auto property : t.ValueList()) {
      keys.emplace_back(property.ValueString());
    }
    return keys;
  };
  ASSERT_THAT(prop_keys_to_string(this->EvaluateFunction("KEYS", v1)), UnorderedElementsAre("height", "age"));
  ASSERT_THAT(prop_keys_to_string(this->EvaluateFunction("KEYS", *e)), UnorderedElementsAre("width", "age"));
  ASSERT_THROW(this->EvaluateFunction("KEYS", 2), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, Tail) {
  ASSERT_THROW(this->EvaluateFunction("TAIL"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("TAIL", TypedValue()).IsNull());
  auto argument = MakeTypedValueList();
  ASSERT_EQ(this->EvaluateFunction("TAIL", argument).ValueList().size(), 0U);
  argument = MakeTypedValueList(3, 4, true, "john");
  auto list = this->EvaluateFunction("TAIL", argument).ValueList();
  ASSERT_EQ(list.size(), 3U);
  ASSERT_EQ(list[0].ValueInt(), 4);
  ASSERT_EQ(list[1].ValueBool(), true);
  ASSERT_EQ(list[2].ValueString(), "john");
  ASSERT_THROW(this->EvaluateFunction("TAIL", 2), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, UniformSample) {
  ASSERT_THROW(this->EvaluateFunction("UNIFORMSAMPLE"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("UNIFORMSAMPLE", TypedValue(), TypedValue()).IsNull());
  ASSERT_TRUE(this->EvaluateFunction("UNIFORMSAMPLE", TypedValue(), 1).IsNull());
  ASSERT_TRUE(this->EvaluateFunction("UNIFORMSAMPLE", MakeTypedValueList(), TypedValue()).IsNull());
  ASSERT_TRUE(this->EvaluateFunction("UNIFORMSAMPLE", MakeTypedValueList(), 1).IsNull());
  ASSERT_THROW(this->EvaluateFunction("UNIFORMSAMPLE", MakeTypedValueList(1, 2, 3), -1), QueryRuntimeException);
  ASSERT_EQ(this->EvaluateFunction("UNIFORMSAMPLE", MakeTypedValueList(1, 2, 3), 0).ValueList().size(), 0);
  ASSERT_EQ(this->EvaluateFunction("UNIFORMSAMPLE", MakeTypedValueList(1, 2, 3), 2).ValueList().size(), 2);
  ASSERT_EQ(this->EvaluateFunction("UNIFORMSAMPLE", MakeTypedValueList(1, 2, 3), 3).ValueList().size(), 3);
  ASSERT_EQ(this->EvaluateFunction("UNIFORMSAMPLE", MakeTypedValueList(1, 2, 3), 5).ValueList().size(), 5);
}

TYPED_TEST(FunctionTest, Abs) {
  ASSERT_THROW(this->EvaluateFunction("ABS"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("ABS", TypedValue()).IsNull());
  ASSERT_EQ(this->EvaluateFunction("ABS", -2).ValueInt(), 2);
  ASSERT_EQ(this->EvaluateFunction("ABS", -2.5).ValueDouble(), 2.5);
  ASSERT_THROW(this->EvaluateFunction("ABS", true), QueryRuntimeException);
}

// Test if log works. If it does then all functions wrapped with
// WRAP_CMATH_FLOAT_FUNCTION macro should work and are not gonna be tested for
// correctnes..
TYPED_TEST(FunctionTest, Log) {
  ASSERT_THROW(this->EvaluateFunction("LOG"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("LOG", TypedValue()).IsNull());
  ASSERT_DOUBLE_EQ(this->EvaluateFunction("LOG", 2).ValueDouble(), log(2));
  ASSERT_DOUBLE_EQ(this->EvaluateFunction("LOG", 1.5).ValueDouble(), log(1.5));
  // Not portable, but should work on most platforms.
  ASSERT_TRUE(std::isnan(this->EvaluateFunction("LOG", -1.5).ValueDouble()));
  ASSERT_THROW(this->EvaluateFunction("LOG", true), QueryRuntimeException);
}

// Function Round wraps round from cmath and will work if FunctionTest.Log test
// passes. This test is used to show behavior of round since it differs from
// neo4j's round.
TYPED_TEST(FunctionTest, Round) {
  ASSERT_THROW(this->EvaluateFunction("ROUND"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("ROUND", TypedValue()).IsNull());
  ASSERT_EQ(this->EvaluateFunction("ROUND", -2).ValueDouble(), -2);
  ASSERT_EQ(this->EvaluateFunction("ROUND", -2.4).ValueDouble(), -2);
  ASSERT_EQ(this->EvaluateFunction("ROUND", -2.5).ValueDouble(), -3);
  ASSERT_EQ(this->EvaluateFunction("ROUND", -2.6).ValueDouble(), -3);
  ASSERT_EQ(this->EvaluateFunction("ROUND", 2.4).ValueDouble(), 2);
  ASSERT_EQ(this->EvaluateFunction("ROUND", 2.5).ValueDouble(), 3);
  ASSERT_EQ(this->EvaluateFunction("ROUND", 2.6).ValueDouble(), 3);
  ASSERT_THROW(this->EvaluateFunction("ROUND", true), QueryRuntimeException);
}

// Check if wrapped functions are callable (check if everything was spelled
// correctly...). Wrapper correctnes is checked in FunctionTest.Log function
// test.
TYPED_TEST(FunctionTest, WrappedMathFunctions) {
  for (auto function_name :
       {"FLOOR", "CEIL", "ROUND", "EXP", "LOG", "LOG10", "SQRT", "ACOS", "ASIN", "ATAN", "COS", "SIN", "TAN"}) {
    this->EvaluateFunction(function_name, 0.5);
  }
}

TYPED_TEST(FunctionTest, Atan2) {
  ASSERT_THROW(this->EvaluateFunction("ATAN2"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("ATAN2", TypedValue(), 1).IsNull());
  ASSERT_TRUE(this->EvaluateFunction("ATAN2", 1, TypedValue()).IsNull());
  ASSERT_DOUBLE_EQ(this->EvaluateFunction("ATAN2", 2, -1.0).ValueDouble(), atan2(2, -1));
  ASSERT_THROW(this->EvaluateFunction("ATAN2", 3.0, true), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, Sign) {
  ASSERT_THROW(this->EvaluateFunction("SIGN"), QueryRuntimeException);
  ASSERT_TRUE(this->EvaluateFunction("SIGN", TypedValue()).IsNull());
  ASSERT_EQ(this->EvaluateFunction("SIGN", -2).ValueInt(), -1);
  ASSERT_EQ(this->EvaluateFunction("SIGN", -0.2).ValueInt(), -1);
  ASSERT_EQ(this->EvaluateFunction("SIGN", 0.0).ValueInt(), 0);
  ASSERT_EQ(this->EvaluateFunction("SIGN", 2.5).ValueInt(), 1);
  ASSERT_THROW(this->EvaluateFunction("SIGN", true), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, E) {
  ASSERT_THROW(this->EvaluateFunction("E", 1), QueryRuntimeException);
  ASSERT_DOUBLE_EQ(this->EvaluateFunction("E").ValueDouble(), M_E);
}

TYPED_TEST(FunctionTest, Pi) {
  ASSERT_THROW(this->EvaluateFunction("PI", 1), QueryRuntimeException);
  ASSERT_DOUBLE_EQ(this->EvaluateFunction("PI").ValueDouble(), M_PI);
}

TYPED_TEST(FunctionTest, Rand) {
  ASSERT_THROW(this->EvaluateFunction("RAND", 1), QueryRuntimeException);
  ASSERT_GE(this->EvaluateFunction("RAND").ValueDouble(), 0.0);
  ASSERT_LT(this->EvaluateFunction("RAND").ValueDouble(), 1.0);
}

TYPED_TEST(FunctionTest, StartsWith) {
  EXPECT_THROW(this->EvaluateFunction(kStartsWith), QueryRuntimeException);
  EXPECT_TRUE(this->EvaluateFunction(kStartsWith, "a", TypedValue()).IsNull());
  // A non-string on either side compares to Null, so the answer cannot depend on whether an index
  // narrowed the subject to strings before the comparison ran.
  EXPECT_TRUE(this->EvaluateFunction(kStartsWith, TypedValue(), 1.3).IsNull());
  EXPECT_TRUE(this->EvaluateFunction(kStartsWith, "abc", 1.3).IsNull());
  EXPECT_TRUE(this->EvaluateFunction(kStartsWith, 1.3, "abc").IsNull());
  EXPECT_TRUE(this->EvaluateFunction(kStartsWith, true, "abc").IsNull());
  EXPECT_TRUE(this->EvaluateFunction(kStartsWith, "abc", "abc").ValueBool());
  EXPECT_TRUE(this->EvaluateFunction(kStartsWith, "abcdef", "abc").ValueBool());
  EXPECT_FALSE(this->EvaluateFunction(kStartsWith, "abcdef", "aBc").ValueBool());
  EXPECT_FALSE(this->EvaluateFunction(kStartsWith, "abc", "abcd").ValueBool());
}

TYPED_TEST(FunctionTest, EndsWith) {
  EXPECT_THROW(this->EvaluateFunction(kEndsWith), QueryRuntimeException);
  EXPECT_TRUE(this->EvaluateFunction(kEndsWith, "a", TypedValue()).IsNull());
  EXPECT_TRUE(this->EvaluateFunction(kEndsWith, TypedValue(), 1.3).IsNull());
  EXPECT_TRUE(this->EvaluateFunction(kEndsWith, "abc", 1.3).IsNull());
  EXPECT_TRUE(this->EvaluateFunction(kEndsWith, 1.3, "abc").IsNull());
  EXPECT_TRUE(this->EvaluateFunction(kEndsWith, "abc", "abc").ValueBool());
  EXPECT_TRUE(this->EvaluateFunction(kEndsWith, "abcdef", "def").ValueBool());
  EXPECT_FALSE(this->EvaluateFunction(kEndsWith, "abcdef", "dEf").ValueBool());
  EXPECT_FALSE(this->EvaluateFunction(kEndsWith, "bcd", "abcd").ValueBool());
}

TYPED_TEST(FunctionTest, Contains) {
  EXPECT_THROW(this->EvaluateFunction(kContains), QueryRuntimeException);
  EXPECT_TRUE(this->EvaluateFunction(kContains, "a", TypedValue()).IsNull());
  EXPECT_TRUE(this->EvaluateFunction(kContains, TypedValue(), 1.3).IsNull());
  EXPECT_TRUE(this->EvaluateFunction(kContains, "abc", 1.3).IsNull());
  EXPECT_TRUE(this->EvaluateFunction(kContains, 1.3, "abc").IsNull());
  EXPECT_TRUE(this->EvaluateFunction(kContains, "abc", "abc").ValueBool());
  EXPECT_TRUE(this->EvaluateFunction(kContains, "abcde", "bcd").ValueBool());
  EXPECT_FALSE(this->EvaluateFunction(kContains, "cde", "abcdef").ValueBool());
  EXPECT_FALSE(this->EvaluateFunction(kContains, "abcdef", "dEf").ValueBool());
}

TYPED_TEST(FunctionTest, Assert) {
  // Invalid calls.
  ASSERT_THROW(this->EvaluateFunction("ASSERT"), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("ASSERT", false, false), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("ASSERT", "string", false), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("ASSERT", false, "reason", true), QueryRuntimeException);

  // Valid calls, assertion fails.
  ASSERT_THROW(this->EvaluateFunction("ASSERT", false), QueryRuntimeException);
  ASSERT_THROW(this->EvaluateFunction("ASSERT", false, "message"), QueryRuntimeException);
  try {
    this->EvaluateFunction("ASSERT", false, "bbgba");
  } catch (QueryRuntimeException &e) {
    ASSERT_TRUE(std::string(e.what()).find("bbgba") != std::string::npos);
  }

  // Valid calls, assertion passes.
  ASSERT_TRUE(this->EvaluateFunction("ASSERT", true).ValueBool());
  ASSERT_TRUE(this->EvaluateFunction("ASSERT", true, "message").ValueBool());
}

TYPED_TEST(FunctionTest, Counter) {
  EXPECT_THROW(this->EvaluateFunction("COUNTER"), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("COUNTER", "a"), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("COUNTER", "a", "b"), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("COUNTER", "a", "b", "c"), QueryRuntimeException);

  EXPECT_EQ(this->EvaluateFunction("COUNTER", "c1", 0).ValueInt(), 0);
  EXPECT_EQ(this->EvaluateFunction("COUNTER", "c1", 0).ValueInt(), 1);
  EXPECT_EQ(this->EvaluateFunction("COUNTER", "c2", 0).ValueInt(), 0);
  EXPECT_EQ(this->EvaluateFunction("COUNTER", "c1", 0).ValueInt(), 2);
  EXPECT_EQ(this->EvaluateFunction("COUNTER", "c2", 0).ValueInt(), 1);

  EXPECT_EQ(this->EvaluateFunction("COUNTER", "c3", -1).ValueInt(), -1);
  EXPECT_EQ(this->EvaluateFunction("COUNTER", "c3", -1).ValueInt(), 0);
  EXPECT_EQ(this->EvaluateFunction("COUNTER", "c3", -1).ValueInt(), 1);

  EXPECT_EQ(this->EvaluateFunction("COUNTER", "c4", 0, 5).ValueInt(), 0);
  EXPECT_EQ(this->EvaluateFunction("COUNTER", "c4", 0, 5).ValueInt(), 5);
  EXPECT_EQ(this->EvaluateFunction("COUNTER", "c4", 0, 5).ValueInt(), 10);

  EXPECT_EQ(this->EvaluateFunction("COUNTER", "c5", 0, -5).ValueInt(), 0);
  EXPECT_EQ(this->EvaluateFunction("COUNTER", "c5", 0, -5).ValueInt(), -5);
  EXPECT_EQ(this->EvaluateFunction("COUNTER", "c5", 0, -5).ValueInt(), -10);

  EXPECT_THROW(this->EvaluateFunction("COUNTER", "c6", 0, 0), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, Id) {
  auto va = this->dba.InsertVertex();
  auto ea = this->dba.InsertEdge(&va, &va, this->dba.NameToEdgeType("edge"));
  ASSERT_TRUE(ea.has_value());
  auto vb = this->dba.InsertVertex();
  this->dba.AdvanceCommand();
  EXPECT_TRUE(this->EvaluateFunction("ID", TypedValue()).IsNull());
  EXPECT_EQ(this->EvaluateFunction("ID", va).ValueInt(), 0);
  EXPECT_EQ(this->EvaluateFunction("ID", *ea).ValueInt(), 0);
  EXPECT_EQ(this->EvaluateFunction("ID", vb).ValueInt(), 1);
  EXPECT_THROW(this->EvaluateFunction("ID"), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("ID", 0), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("ID", va, *ea), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, ElementId) {
  auto va = this->dba.InsertVertex();
  auto ea = this->dba.InsertEdge(&va, &va, this->dba.NameToEdgeType("edge"));
  ASSERT_TRUE(ea.has_value());
  auto vb = this->dba.InsertVertex();
  this->dba.AdvanceCommand();
  EXPECT_TRUE(this->EvaluateFunction("ELEMENTID", TypedValue()).IsNull());
  EXPECT_EQ(this->EvaluateFunction("ELEMENTID", va).ValueString(), "0");
  EXPECT_EQ(this->EvaluateFunction("ELEMENTID", *ea).ValueString(), "0");
  EXPECT_EQ(this->EvaluateFunction("ELEMENTID", vb).ValueString(), "1");
  EXPECT_THROW(this->EvaluateFunction("ELEMENTID"), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("ELEMENTID", 0), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("ELEMENTID", va, *ea), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, ElementIdVirtual) {
  auto vn1 = std::make_shared<const memgraph::query::VirtualNode>(memgraph::query::VirtualNode({"L1"}, {}));
  auto vn2 = std::make_shared<const memgraph::query::VirtualNode>(memgraph::query::VirtualNode({"L2"}, {}));
  auto ve = memgraph::query::VirtualEdge(vn1, vn2, "ET");
  // Virtual elements return their own (synthetic) gids, consistent with id().
  EXPECT_EQ(this->EvaluateFunction("ELEMENTID", TypedValue(*vn1)).ValueString(),
            std::to_string(vn1->CypherId()).c_str());
  EXPECT_EQ(this->EvaluateFunction("ELEMENTID", TypedValue(*vn2)).ValueString(),
            std::to_string(vn2->CypherId()).c_str());
  EXPECT_EQ(this->EvaluateFunction("ELEMENTID", TypedValue(ve)).ValueString(),
            std::to_string(ve.Gid().AsInt()).c_str());
  EXPECT_EQ(this->EvaluateFunction("ID", TypedValue(*vn1)).ValueInt(), vn1->CypherId());
  EXPECT_EQ(this->EvaluateFunction("ID", TypedValue(ve)).ValueInt(), ve.Gid().AsInt());
}

TYPED_TEST(FunctionTest, ToStringNull) { EXPECT_TRUE(this->EvaluateFunction("TOSTRING", TypedValue()).IsNull()); }

TYPED_TEST(FunctionTest, ToStringString) {
  EXPECT_EQ(this->EvaluateFunction("TOSTRING", "").ValueString(), "");
  EXPECT_EQ(this->EvaluateFunction("TOSTRING", "this is a string").ValueString(), "this is a string");
}

TYPED_TEST(FunctionTest, ToStringInteger) {
  EXPECT_EQ(this->EvaluateFunction("TOSTRING", -23'321'312).ValueString(), "-23321312");
  EXPECT_EQ(this->EvaluateFunction("TOSTRING", 0).ValueString(), "0");
  EXPECT_EQ(this->EvaluateFunction("TOSTRING", 42).ValueString(), "42");
}

TYPED_TEST(FunctionTest, ToStringDouble) {
  EXPECT_EQ(this->EvaluateFunction("TOSTRING", -42.42).ValueString(), "-42.420000000000002");
  EXPECT_EQ(this->EvaluateFunction("TOSTRING", 0.0).ValueString(), "0");
  EXPECT_EQ(this->EvaluateFunction("TOSTRING", 238910.2313217).ValueString(), "238910.231321700004628");
  EXPECT_EQ(this->EvaluateFunction("TOSTRING", 238910.23132171234).ValueString(), "238910.231321712344652");
}

TYPED_TEST(FunctionTest, ToStringBool) {
  EXPECT_EQ(this->EvaluateFunction("TOSTRING", true).ValueString(), "true");
  EXPECT_EQ(this->EvaluateFunction("TOSTRING", false).ValueString(), "false");
}

TYPED_TEST(FunctionTest, ToStringDate) {
  const auto date = memgraph::utils::Date({1970, 1, 2});
  EXPECT_EQ(this->EvaluateFunction("TOSTRING", date).ValueString(), "1970-01-02");
}

TYPED_TEST(FunctionTest, ToStringLocalTime) {
  const auto lt = memgraph::utils::LocalTime({13, 2, 40, 100, 50});
  EXPECT_EQ(this->EvaluateFunction("TOSTRING", lt).ValueString(), "13:02:40.100050");
}

TYPED_TEST(FunctionTest, ToStringLocalDateTime) {
  auto test = [&]() {
    const auto ldt = memgraph::utils::LocalDateTime({1970, 1, 2}, {23, 02, 59});
    EXPECT_EQ(this->EvaluateFunction("TOSTRING", ldt).ValueString(), "1970-01-02T23:02:59.000000");
  };
  HandleTimezone htz;
  test();
  htz.Set("Europe/Rome");
  test();
  htz.Set("America/Los_Angeles");
  test();
}

TYPED_TEST(FunctionTest, ToStringDuration) {
  memgraph::utils::Duration duration{{.minute = 2, .second = 2, .microsecond = 33}};
  EXPECT_EQ(this->EvaluateFunction("TOSTRING", duration).ValueString(), "P0DT0H2M2.000033S");
}

TYPED_TEST(FunctionTest, ToStringZonedDateTime) {
  const auto zdt = memgraph::utils::ZonedDateTime(
      {{2024, 3, 25}, {14, 18, 13, 206, 22}, memgraph::utils::Timezone("Europe/Zagreb")});
  EXPECT_EQ(this->EvaluateFunction("TOSTRING", zdt).ValueString(), "2024-03-25T14:18:13.206022+01:00[Europe/Zagreb]");
}

TYPED_TEST(FunctionTest, ToStringExceptions) {
  EXPECT_THROW(this->EvaluateFunction("TOSTRING", 1, 2, 3), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, ToStringOrNullNull) {
  EXPECT_TRUE(this->EvaluateFunction("TOSTRINGORNULL", TypedValue()).IsNull());
}

TYPED_TEST(FunctionTest, ToStringOrNullString) {
  EXPECT_EQ(this->EvaluateFunction("TOSTRINGORNULL", "").ValueString(), "");
  EXPECT_EQ(this->EvaluateFunction("TOSTRINGORNULL", "this is a string").ValueString(), "this is a string");
}

TYPED_TEST(FunctionTest, ToStringOrNullInteger) {
  EXPECT_EQ(this->EvaluateFunction("TOSTRINGORNULL", -23'321'312).ValueString(), "-23321312");
  EXPECT_EQ(this->EvaluateFunction("TOSTRINGORNULL", 0).ValueString(), "0");
  EXPECT_EQ(this->EvaluateFunction("TOSTRINGORNULL", 42).ValueString(), "42");
}

TYPED_TEST(FunctionTest, ToStringOrNullDouble) {
  EXPECT_EQ(this->EvaluateFunction("TOSTRINGORNULL", -42.42).ValueString(), "-42.420000000000002");
  EXPECT_EQ(this->EvaluateFunction("TOSTRINGORNULL", 0.0).ValueString(), "0");
  EXPECT_EQ(this->EvaluateFunction("TOSTRINGORNULL", 238910.2313217).ValueString(), "238910.231321700004628");
  EXPECT_EQ(this->EvaluateFunction("TOSTRINGORNULL", 238910.23132171234).ValueString(), "238910.231321712344652");
}

TYPED_TEST(FunctionTest, ToStringOrNullBool) {
  EXPECT_EQ(this->EvaluateFunction("TOSTRINGORNULL", true).ValueString(), "true");
  EXPECT_EQ(this->EvaluateFunction("TOSTRINGORNULL", false).ValueString(), "false");
}

TYPED_TEST(FunctionTest, ToStringOrNullDate) {
  const auto date = memgraph::utils::Date({1970, 1, 2});
  EXPECT_EQ(this->EvaluateFunction("TOSTRINGORNULL", date).ValueString(), "1970-01-02");
}

TYPED_TEST(FunctionTest, ToStringOrNullLocalTime) {
  const auto lt = memgraph::utils::LocalTime({13, 2, 40, 100, 50});
  EXPECT_EQ(this->EvaluateFunction("TOSTRINGORNULL", lt).ValueString(), "13:02:40.100050");
}

TYPED_TEST(FunctionTest, ToStringOrNullLocalDateTime) {
  auto test = [&]() {
    const auto ldt = memgraph::utils::LocalDateTime({1970, 1, 2}, {23, 02, 59});
    EXPECT_EQ(this->EvaluateFunction("TOSTRINGORNULL", ldt).ValueString(), "1970-01-02T23:02:59.000000");
  };
  HandleTimezone htz;
  test();
  htz.Set("Europe/Rome");
  test();
  htz.Set("America/Los_Angeles");
  test();
}

TYPED_TEST(FunctionTest, ToStringOrNullDuration) {
  memgraph::utils::Duration duration{{.minute = 2, .second = 2, .microsecond = 33}};
  EXPECT_EQ(this->EvaluateFunction("TOSTRINGORNULL", duration).ValueString(), "P0DT0H2M2.000033S");
}

TYPED_TEST(FunctionTest, ToStringOrNullZonedDateTime) {
  const auto zdt = memgraph::utils::ZonedDateTime(
      {{2024, 3, 25}, {14, 18, 13, 206, 22}, memgraph::utils::Timezone("Europe/Zagreb")});
  EXPECT_EQ(this->EvaluateFunction("TOSTRINGORNULL", zdt).ValueString(),
            "2024-03-25T14:18:13.206022+01:00[Europe/Zagreb]");
}

TYPED_TEST(FunctionTest, ToStringOrNullUnstringifiableType) {
  EXPECT_TRUE(this->EvaluateFunction("TOSTRINGORNULL", MakeTypedValueList(1, 2, 3)).IsNull());
}

TYPED_TEST(FunctionTest, ToStringOrNullUnconvertibleEnum) {
  // Enum id not in the store -> toStringOrNull returns null (strict toString throws).
  using memgraph::storage::Enum;
  using memgraph::storage::EnumTypeId;
  using memgraph::storage::EnumValueId;
  EXPECT_TRUE(this->EvaluateFunction("TOSTRINGORNULL", TypedValue(Enum{EnumTypeId{0}, EnumValueId{0}})).IsNull());
}

TYPED_TEST(FunctionTest, ToStringPoint) {
  using memgraph::storage::Point2d;
  using memgraph::storage::Point3d;
  using enum memgraph::storage::CoordinateReferenceSystem;
  const auto p2 = Point2d(Cartesian_2d, 1, 2);
  const auto p3 = Point3d(Cartesian_3d, 1, 2, 3);
  // Pin the exact format; the rest of the cases assert agreement with the canonical representation.
  EXPECT_EQ(this->EvaluateFunction("TOSTRING", TypedValue(p2)).ValueString(), "POINT({ x:1, y:2, srid: 7203 })");
  EXPECT_EQ(this->EvaluateFunction("TOSTRING", TypedValue(p3)).ValueString(), "POINT({ x:1, y:2, z:3, srid: 9157 })");
  EXPECT_EQ(this->EvaluateFunction("TOSTRING", TypedValue(p2)).ValueString(),
            memgraph::query::CypherConstructionFor(p2).c_str());
  EXPECT_EQ(this->EvaluateFunction("TOSTRING", TypedValue(p3)).ValueString(),
            memgraph::query::CypherConstructionFor(p3).c_str());
}

TYPED_TEST(FunctionTest, ToStringOrNullPoint) {
  using memgraph::storage::Point2d;
  using enum memgraph::storage::CoordinateReferenceSystem;
  const auto p2 = Point2d(Cartesian_2d, 1, 2);
  EXPECT_EQ(this->EvaluateFunction("TOSTRINGORNULL", TypedValue(p2)).ValueString(),
            memgraph::query::CypherConstructionFor(p2).c_str());
}

TYPED_TEST(FunctionTest, ToStringListPoint) {
  using memgraph::storage::Point2d;
  using memgraph::storage::Point3d;
  using enum memgraph::storage::CoordinateReferenceSystem;
  const auto p2 = Point2d(Cartesian_2d, 1, 2);
  const auto p3 = Point3d(Cartesian_3d, 1, 2, 3);
  CompareList(
      this->EvaluateFunction("TOSTRINGLIST", MakeTypedValueList(TypedValue(p2), TypedValue(p3))),
      MakeTypedValueList(memgraph::query::CypherConstructionFor(p2), memgraph::query::CypherConstructionFor(p3)));
}

TYPED_TEST(FunctionTest, TimestampVoid) {
  this->ctx.timestamp = 42;
  EXPECT_EQ(this->EvaluateFunction("TIMESTAMP").ValueInt(), 42);
}

TYPED_TEST(FunctionTest, TimestampDate) {
  this->ctx.timestamp = 42;
  EXPECT_EQ(this->EvaluateFunction("TIMESTAMP", memgraph::utils::Date({1970, 1, 1})).ValueInt(), 0);
  EXPECT_EQ(this->EvaluateFunction("TIMESTAMP", memgraph::utils::Date({1971, 1, 1})).ValueInt(), 31'536'000'000'000);
}

TYPED_TEST(FunctionTest, TimestampLocalTime) {
  this->ctx.timestamp = 42;
  const memgraph::utils::LocalTime time(10'000);
  EXPECT_EQ(this->EvaluateFunction("TIMESTAMP", time).ValueInt(), 10'000);
}

TYPED_TEST(FunctionTest, TimestampLocalDateTime) {
  auto test = [&]() {
    this->ctx.timestamp = 42;
    const memgraph::utils::LocalDateTime time(20'000);
    EXPECT_EQ(this->EvaluateFunction("TIMESTAMP", time).ValueInt(), 20'000);
  };
  HandleTimezone htz;
  test();
  htz.Set("Europe/Rome");
  test();
  htz.Set("America/Los_Angeles");
  test();
}

TYPED_TEST(FunctionTest, TimestampDuration) {
  this->ctx.timestamp = 42;
  const memgraph::utils::Duration time(20'000);
  EXPECT_EQ(this->EvaluateFunction("TIMESTAMP", time).ValueInt(), 20'000);
}

TYPED_TEST(FunctionTest, TimestampZonedDateTime) {
  this->ctx.timestamp = 42;

  const int64_t microseconds = 20'000;
  const auto zdt = memgraph::utils::ZonedDateTime(memgraph::utils::AsSysTime(microseconds),
                                                  memgraph::utils::Timezone("America/Los_Angeles"));
  EXPECT_EQ(this->EvaluateFunction("TIMESTAMP", zdt).ValueInt(), microseconds);
}

TYPED_TEST(FunctionTest, TimestampExceptions) {
  this->ctx.timestamp = 42;
  EXPECT_THROW(this->EvaluateFunction("TIMESTAMP", 1).ValueInt(), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, Left) {
  EXPECT_THROW(this->EvaluateFunction("LEFT"), QueryRuntimeException);

  EXPECT_TRUE(this->EvaluateFunction("LEFT", TypedValue(), TypedValue()).IsNull());
  EXPECT_TRUE(this->EvaluateFunction("LEFT", TypedValue(), 10).IsNull());
  EXPECT_THROW(this->EvaluateFunction("LEFT", TypedValue(), -10), QueryRuntimeException);

  EXPECT_EQ(this->EvaluateFunction("LEFT", "memgraph", 0).ValueString(), "");
  EXPECT_EQ(this->EvaluateFunction("LEFT", "memgraph", 3).ValueString(), "mem");
  EXPECT_EQ(this->EvaluateFunction("LEFT", "memgraph", 1000).ValueString(), "memgraph");
  EXPECT_THROW(this->EvaluateFunction("LEFT", "memgraph", -10), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("LEFT", "memgraph", "graph"), QueryRuntimeException);

  EXPECT_THROW(this->EvaluateFunction("LEFT", 132, 10), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, Right) {
  EXPECT_THROW(this->EvaluateFunction("RIGHT"), QueryRuntimeException);

  EXPECT_TRUE(this->EvaluateFunction("RIGHT", TypedValue(), TypedValue()).IsNull());
  EXPECT_TRUE(this->EvaluateFunction("RIGHT", TypedValue(), 10).IsNull());
  EXPECT_THROW(this->EvaluateFunction("RIGHT", TypedValue(), -10), QueryRuntimeException);

  EXPECT_EQ(this->EvaluateFunction("RIGHT", "memgraph", 0).ValueString(), "");
  EXPECT_EQ(this->EvaluateFunction("RIGHT", "memgraph", 3).ValueString(), "aph");
  EXPECT_EQ(this->EvaluateFunction("RIGHT", "memgraph", 1000).ValueString(), "memgraph");
  EXPECT_THROW(this->EvaluateFunction("RIGHT", "memgraph", -10), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("RIGHT", "memgraph", "graph"), QueryRuntimeException);

  EXPECT_THROW(this->EvaluateFunction("RIGHT", 132, 10), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, Trimming) {
  EXPECT_TRUE(this->EvaluateFunction("LTRIM", TypedValue()).IsNull());
  EXPECT_TRUE(this->EvaluateFunction("RTRIM", TypedValue()).IsNull());
  EXPECT_TRUE(this->EvaluateFunction("TRIM", TypedValue()).IsNull());

  EXPECT_EQ(this->EvaluateFunction("LTRIM", "  abc    ").ValueString(), "abc    ");
  EXPECT_EQ(this->EvaluateFunction("RTRIM", " abc ").ValueString(), " abc");
  EXPECT_EQ(this->EvaluateFunction("TRIM", "abc").ValueString(), "abc");

  EXPECT_THROW(this->EvaluateFunction("LTRIM", "x", "y"), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("RTRIM", "x", "y"), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("TRIM", "x", "y"), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, Reverse) {
  EXPECT_TRUE(this->EvaluateFunction("REVERSE", TypedValue()).IsNull());
  EXPECT_EQ(this->EvaluateFunction("REVERSE", "abc").ValueString(), "cba");
  EXPECT_THROW(this->EvaluateFunction("REVERSE", "x", "y"), QueryRuntimeException);

  EXPECT_THROW(this->EvaluateFunction("REVERSE", 132), QueryRuntimeException);
  CompareList(this->EvaluateFunction("REVERSE", MakeTypedValueList(3, 4, 5)), MakeTypedValueList(5, 4, 3));
  CompareList(this->EvaluateFunction("REVERSE", MakeTypedValueList()), MakeTypedValueList());
  const auto nested = this->EvaluateFunction("REVERSE", MakeTypedValueList(MakeTypedValueList(1, 2), 3)).ValueList();
  ASSERT_EQ(nested.size(), 2U);
  EXPECT_EQ(nested[0].ValueInt(), 3);
  CompareList(nested[1], MakeTypedValueList(1, 2));
}

TYPED_TEST(FunctionTest, ReverseNonAscii) {
  // Escapes rather than typed characters: an accented character may reach the
  // compiler precomposed or as a base plus a combining mark, and the two forms
  // have different correct answers here.
  EXPECT_EQ(this->EvaluateFunction("REVERSE", "caf\u00E9").ValueString(), "\u00E9fac");
  EXPECT_EQ(this->EvaluateFunction("REVERSE", "a\u4E2Db").ValueString(), "b\u4E2Da");
  EXPECT_EQ(this->EvaluateFunction("REVERSE", "\u00E9").ValueString(), "\u00E9");
  EXPECT_EQ(this->EvaluateFunction("REVERSE", "ab\u0107").ValueString(), "\u0107ba");
  // Decomposed: the combining mark is a code point of its own, so it leads the
  // result rather than staying with the character it followed.
  EXPECT_EQ(this->EvaluateFunction("REVERSE", "abc\u0301").ValueString(), "\u0301cba");
  EXPECT_EQ(this->EvaluateFunction("REVERSE", "").ValueString(), "");
}

TYPED_TEST(FunctionTest, Replace) {
  EXPECT_THROW(this->EvaluateFunction("REPLACE"), QueryRuntimeException);
  EXPECT_TRUE(this->EvaluateFunction("REPLACE", TypedValue(), "l", "w").IsNull());
  EXPECT_TRUE(this->EvaluateFunction("REPLACE", "hello", TypedValue(), "w").IsNull());
  EXPECT_TRUE(this->EvaluateFunction("REPLACE", "hello", "l", TypedValue()).IsNull());
  EXPECT_EQ(this->EvaluateFunction("REPLACE", "hello", "l", "w").ValueString(), "hewwo");
  EXPECT_EQ(this->EvaluateFunction("REPLACE", "A", "", "B").ValueString(), "BAB");
  EXPECT_EQ(this->EvaluateFunction("REPLACE", "abc", "", "-").ValueString(), "-a-b-c-");
  EXPECT_EQ(this->EvaluateFunction("REPLACE", "", "", "a").ValueString(), "a");
  EXPECT_EQ(this->EvaluateFunction("REPLACE", "A", "", "").ValueString(), "A");

  EXPECT_THROW(this->EvaluateFunction("REPLACE", 1, "l", "w"), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("REPLACE", "hello", 1, "w"), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("REPLACE", "hello", "l", 1), QueryRuntimeException);
}

TYPED_TEST(FunctionTest, Split) {
  EXPECT_THROW(this->EvaluateFunction("SPLIT"), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("SPLIT", "one,two", 1), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("SPLIT", 1, "one,two"), QueryRuntimeException);

  EXPECT_TRUE(this->EvaluateFunction("SPLIT", TypedValue(), TypedValue()).IsNull());
  EXPECT_TRUE(this->EvaluateFunction("SPLIT", "one,two", TypedValue()).IsNull());
  EXPECT_TRUE(this->EvaluateFunction("SPLIT", TypedValue(), ",").IsNull());

  auto result = this->EvaluateFunction("SPLIT", "one,two", ",");
  EXPECT_TRUE(result.IsList());
  EXPECT_EQ(result.ValueList()[0].ValueString(), "one");
  EXPECT_EQ(result.ValueList()[1].ValueString(), "two");
}

TYPED_TEST(FunctionTest, SplitEmptyString) {
  // Splitting a non-null string always yields at least one element, so the
  // empty string splits to a single empty field rather than to no fields.
  auto empty_input = this->EvaluateFunction("SPLIT", "", ",");
  ASSERT_TRUE(empty_input.IsList());
  ASSERT_EQ(empty_input.ValueList().size(), 1);
  EXPECT_EQ(empty_input.ValueList()[0].ValueString(), "");

  // A delimiter with nothing either side of it already produced empty fields;
  // the empty input is the same rule applied to a string with no delimiter.
  auto lone_delimiter = this->EvaluateFunction("SPLIT", ",", ",");
  ASSERT_TRUE(lone_delimiter.IsList());
  ASSERT_EQ(lone_delimiter.ValueList().size(), 2);
  EXPECT_EQ(lone_delimiter.ValueList()[0].ValueString(), "");
  EXPECT_EQ(lone_delimiter.ValueList()[1].ValueString(), "");

  auto no_delimiter_present = this->EvaluateFunction("SPLIT", "abc", ",");
  ASSERT_TRUE(no_delimiter_present.IsList());
  ASSERT_EQ(no_delimiter_present.ValueList().size(), 1);
  EXPECT_EQ(no_delimiter_present.ValueList()[0].ValueString(), "abc");
}

TYPED_TEST(FunctionTest, Substring) {
  EXPECT_THROW(this->EvaluateFunction("SUBSTRING"), QueryRuntimeException);

  EXPECT_TRUE(this->EvaluateFunction("SUBSTRING", TypedValue(), 0, 10).IsNull());
  EXPECT_THROW(this->EvaluateFunction("SUBSTRING", TypedValue(), TypedValue()), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("SUBSTRING", TypedValue(), -10), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("SUBSTRING", TypedValue(), 0, TypedValue()), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("SUBSTRING", TypedValue(), 0, -10), QueryRuntimeException);

  EXPECT_EQ(this->EvaluateFunction("SUBSTRING", "hello", 2).ValueString(), "llo");
  EXPECT_EQ(this->EvaluateFunction("SUBSTRING", "hello", 10).ValueString(), "");
  EXPECT_EQ(this->EvaluateFunction("SUBSTRING", "hello", 2, 0).ValueString(), "");
  EXPECT_EQ(this->EvaluateFunction("SUBSTRING", "hello", 1, 3).ValueString(), "ell");
  EXPECT_EQ(this->EvaluateFunction("SUBSTRING", "hello", 1, 4).ValueString(), "ello");
  EXPECT_EQ(this->EvaluateFunction("SUBSTRING", "hello", 1, 10).ValueString(), "ello");
}

TYPED_TEST(FunctionTest, SubstringLeftRightCountCodePoints) {
  // Positions and lengths follow size(): a multi-byte character is one unit,
  // and is never cut in half into invalid UTF-8 as byte offsets would do.
  EXPECT_EQ(this->EvaluateFunction("SUBSTRING", "a\u4E2Db", 1, 1).ValueString(), "\u4E2D");
  EXPECT_EQ(this->EvaluateFunction("SUBSTRING", "\U0001F600\U0001F600", 0, 1).ValueString(), "\U0001F600");
  EXPECT_EQ(this->EvaluateFunction("SUBSTRING", "\u00E9\u4E2D", 1).ValueString(), "\u4E2D");
  EXPECT_EQ(this->EvaluateFunction("LEFT", "\U0001F600\U0001F600", 1).ValueString(), "\U0001F600");
  EXPECT_EQ(this->EvaluateFunction("RIGHT", "\U0001F600\U0001F600", 1).ValueString(), "\U0001F600");
  EXPECT_EQ(this->EvaluateFunction("RIGHT", "a\u4E2Db", 2).ValueString(), "\u4E2Db");
  EXPECT_EQ(this->EvaluateFunction("LEFT", "a\u4E2Db", 2).ValueString(), "a\u4E2D");

  // Asking for more than there is yields the whole string, not a broken one.
  EXPECT_EQ(this->EvaluateFunction("RIGHT", "\u4E2D", 5).ValueString(), "\u4E2D");
  EXPECT_EQ(this->EvaluateFunction("LEFT", "\u4E2D", 5).ValueString(), "\u4E2D");
  EXPECT_EQ(this->EvaluateFunction("SUBSTRING", "\u4E2D", 5).ValueString(), "");

  // The functions agree with each other on what one unit is.
  EXPECT_EQ(this->EvaluateFunction("SIZE", this->EvaluateFunction("LEFT", "\U0001F600\U0001F600", 1)).ValueInt(), 1);
}

TYPED_TEST(FunctionTest, ToLower) {
  EXPECT_THROW(this->EvaluateFunction("TOLOWER"), QueryRuntimeException);
  EXPECT_TRUE(this->EvaluateFunction("TOLOWER", TypedValue()).IsNull());
  EXPECT_EQ(this->EvaluateFunction("TOLOWER", "Ab__C").ValueString(), "ab__c");
}

TYPED_TEST(FunctionTest, ToUpper) {
  EXPECT_THROW(this->EvaluateFunction("TOUPPER"), QueryRuntimeException);
  EXPECT_TRUE(this->EvaluateFunction("TOUPPER", TypedValue()).IsNull());
  EXPECT_EQ(this->EvaluateFunction("TOUPPER", "Ab__C").ValueString(), "AB__C");
}

TYPED_TEST(FunctionTest, ToByteString) {
  EXPECT_THROW(this->EvaluateFunction("TOBYTESTRING"), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("TOBYTESTRING", 42), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("TOBYTESTRING", TypedValue()), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("TOBYTESTRING", "", 42), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("TOBYTESTRING", "ff"), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("TOBYTESTRING", "00"), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("TOBYTESTRING", "0xG"), QueryRuntimeException);
  EXPECT_EQ(this->EvaluateFunction("TOBYTESTRING", "").ValueString(), "");
  EXPECT_EQ(this->EvaluateFunction("TOBYTESTRING", "0x").ValueString(), "");
  EXPECT_EQ(this->EvaluateFunction("TOBYTESTRING", "0X").ValueString(), "");
  EXPECT_EQ(this->EvaluateFunction("TOBYTESTRING", "0x0123456789aAbBcCdDeEfF").ValueString(),
            "\x01\x23\x45\x67\x89\xAA\xBB\xCC\xDD\xEE\xFF");
  EXPECT_EQ(this->EvaluateFunction("TOBYTESTRING", "0x042").ValueString().size(), 2);
  EXPECT_EQ(this->EvaluateFunction("TOBYTESTRING", "0x042").ValueString(),
            memgraph::utils::pmr::string("\x00\x42", 2, memgraph::utils::NewDeleteResource()));
}

TYPED_TEST(FunctionTest, FromByteString) {
  EXPECT_THROW(this->EvaluateFunction("FROMBYTESTRING"), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("FROMBYTESTRING", 42), QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("FROMBYTESTRING", TypedValue()), QueryRuntimeException);
  EXPECT_EQ(this->EvaluateFunction("FROMBYTESTRING", "").ValueString(), "");
  auto bytestring = this->EvaluateFunction("TOBYTESTRING", "0x123456789aAbBcCdDeEfF");
  EXPECT_EQ(this->EvaluateFunction("FROMBYTESTRING", bytestring).ValueString(), "0x0123456789aabbccddeeff");
  EXPECT_EQ(this->EvaluateFunction("FROMBYTESTRING", std::string("\x00\x42", 2)).ValueString(), "0x0042");
}

TYPED_TEST(FunctionTest, Date) {
  const auto unix_epoch = memgraph::utils::Date({1970, 1, 1});
  EXPECT_EQ(this->EvaluateFunction("DATE", "1970-01-01").ValueDate(), unix_epoch);
  const auto map_param = TypedValue(
      std::map<std::string, TypedValue>{{"year", TypedValue(1970)}, {"month", TypedValue(1)}, {"day", TypedValue(1)}});
  EXPECT_EQ(this->EvaluateFunction("DATE", map_param).ValueDate(), unix_epoch);
  const auto today = memgraph::utils::CurrentDate();
  EXPECT_EQ(this->EvaluateFunction("DATE").ValueDate(), today);

  EXPECT_THROW(this->EvaluateFunction("DATE", "{}"), memgraph::utils::BasicException);
  EXPECT_THROW(this->EvaluateFunction("DATE", std::map<std::string, TypedValue>{{"years", TypedValue(1970)}}),
               QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("DATE", std::map<std::string, TypedValue>{{"mnths", TypedValue(1970)}}),
               QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("DATE", std::map<std::string, TypedValue>{{"dayz", TypedValue(1970)}}),
               QueryRuntimeException);

  EXPECT_EQ(this->EvaluateFunction("DATE", memgraph::utils::Date({1977, 1, 11})).ValueDate(),
            memgraph::utils::Date({1977, 1, 11}));

  EXPECT_EQ(
      this->EvaluateFunction("DATE",
                             memgraph::utils::ZonedDateTime(
                                 {{2013, 2, 1}, {12, 52, 34, 12, 11}, memgraph::utils::Timezone("America/Barbados")}))
          .ValueDate(),
      memgraph::utils::Date({2013, 2, 1}));

  EXPECT_TRUE(this->EvaluateFunction("DATE", TypedValue()).IsNull());
}

TYPED_TEST(FunctionTest, DateRequiresTheYear) {
  // Every other component is an offset within the year, so naming one without
  // it leaves the value anchored nowhere.
  EXPECT_THROW(this->EvaluateFunction("DATE", TypedValue(std::map<std::string, TypedValue>{{"month", TypedValue(10)}})),
               QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("DATE", TypedValue(std::map<std::string, TypedValue>{{"day", TypedValue(5)}})),
               QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("DATE", TypedValue(std::map<std::string, TypedValue>{})), QueryRuntimeException);

  // Any component below the year may be left out, and takes its lowest value.
  EXPECT_EQ(this->EvaluateFunction("DATE", TypedValue(std::map<std::string, TypedValue>{{"year", TypedValue(1984)}}))
                .ValueDate(),
            memgraph::utils::Date({1984, 1, 1}));
  EXPECT_EQ(this->EvaluateFunction("DATE",
                                   TypedValue(std::map<std::string, TypedValue>{{"year", TypedValue(1984)},
                                                                                {"month", TypedValue(10)}}))
                .ValueDate(),
            memgraph::utils::Date({1984, 10, 1}));

  // Including one with a gap above it, which openCypher and Neo4j refuse.
  EXPECT_EQ(
      this->EvaluateFunction(
              "DATE", TypedValue(std::map<std::string, TypedValue>{{"year", TypedValue(1984)}, {"day", TypedValue(5)}}))
          .ValueDate(),
      memgraph::utils::Date({1984, 1, 5}));
}

TYPED_TEST(FunctionTest, LocalTimeRequiresTheHour) {
  EXPECT_THROW(
      this->EvaluateFunction("LOCALTIME", TypedValue(std::map<std::string, TypedValue>{{"minute", TypedValue(30)}})),
      QueryRuntimeException);
  EXPECT_THROW(
      this->EvaluateFunction("LOCALTIME", TypedValue(std::map<std::string, TypedValue>{{"second", TypedValue(30)}})),
      QueryRuntimeException);
  EXPECT_THROW(this->EvaluateFunction("LOCALTIME", TypedValue(std::map<std::string, TypedValue>{})),
               QueryRuntimeException);

  EXPECT_EQ(this->EvaluateFunction("LOCALTIME", TypedValue(std::map<std::string, TypedValue>{{"hour", TypedValue(10)}}))
                .ValueLocalTime(),
            memgraph::utils::LocalTime({10, 0, 0, 0, 0}));
  EXPECT_EQ(this->EvaluateFunction(
                    "LOCALTIME",
                    TypedValue(std::map<std::string, TypedValue>{{"hour", TypedValue(10)}, {"minute", TypedValue(5)}}))
                .ValueLocalTime(),
            memgraph::utils::LocalTime({10, 5, 0, 0, 0}));
}

TYPED_TEST(FunctionTest, LocalTimeFillsComponentsLeftOutBelowTheHour) {
  // A component may be named with coarser ones missing between it and the
  // hour, each of those taking zero.
  EXPECT_EQ(this->EvaluateFunction(
                    "LOCALTIME",
                    TypedValue(std::map<std::string, TypedValue>{{"hour", TypedValue(5)}, {"second", TypedValue(32)}}))
                .ValueLocalTime(),
            memgraph::utils::LocalTime({5, 0, 32, 0, 0}));
  EXPECT_EQ(
      this->EvaluateFunction("LOCALTIME",
                             TypedValue(std::map<std::string, TypedValue>{
                                 {"hour", TypedValue(1)}, {"minute", TypedValue(2)}, {"microsecond", TypedValue(5)}}))
          .ValueLocalTime(),
      memgraph::utils::LocalTime({1, 2, 0, 0, 5}));
  EXPECT_EQ(this->EvaluateFunction("LOCALTIME",
                                   TypedValue(std::map<std::string, TypedValue>{{"hour", TypedValue(1)},
                                                                                {"millisecond", TypedValue(4)}}))
                .ValueLocalTime(),
            memgraph::utils::LocalTime({1, 0, 0, 4, 0}));
}

TYPED_TEST(FunctionTest, LocalTimeSubSecondComponentsShareOneLevel) {
  // Either sub-second field may be given without the other. A microsecond
  // given alone still counts as microseconds, the coarser scale taking zero.
  EXPECT_EQ(this->EvaluateFunction("LOCALTIME",
                                   TypedValue(std::map<std::string, TypedValue>{{"hour", TypedValue(1)},
                                                                                {"minute", TypedValue(2)},
                                                                                {"second", TypedValue(3)},
                                                                                {"microsecond", TypedValue(5)}}))
                .ValueLocalTime(),
            memgraph::utils::LocalTime({1, 2, 3, 0, 5}));
  EXPECT_EQ(this->EvaluateFunction("LOCALTIME",
                                   TypedValue(std::map<std::string, TypedValue>{{"hour", TypedValue(1)},
                                                                                {"minute", TypedValue(2)},
                                                                                {"second", TypedValue(3)},
                                                                                {"millisecond", TypedValue(4)}}))
                .ValueLocalTime(),
            memgraph::utils::LocalTime({1, 2, 3, 4, 0}));
}

TYPED_TEST(FunctionTest, LocalTimeSubSecondFieldsCarry) {
  // A fraction may be written at whichever scale the caller has it in, so a
  // count of microseconds beyond a millisecond is read as the time it names
  // rather than refused.
  EXPECT_EQ(this->EvaluateFunction("LOCALTIME",
                                   TypedValue(std::map<std::string, TypedValue>{{"hour", TypedValue(1)},
                                                                                {"minute", TypedValue(2)},
                                                                                {"second", TypedValue(3)},
                                                                                {"microsecond", TypedValue(1500)}}))
                .ValueLocalTime(),
            memgraph::utils::LocalTime({1, 2, 3, 1, 500}));

  // The fraction stops short of a whole second, which would otherwise carry
  // into the second the caller gave.
  EXPECT_THROW(
      this->EvaluateFunction("LOCALTIME",
                             TypedValue(std::map<std::string, TypedValue>{{"hour", TypedValue(1)},
                                                                          {"minute", TypedValue(2)},
                                                                          {"second", TypedValue(3)},
                                                                          {"microsecond", TypedValue(1'000'000)}})),
      memgraph::utils::temporal::InvalidArgumentException);
}

TYPED_TEST(FunctionTest, LocalTime) {
  const auto local_time = memgraph::utils::LocalTime({13, 3, 2, 0, 0});
  EXPECT_EQ(this->EvaluateFunction("LOCALTIME", "130302").ValueLocalTime(), local_time);
  const auto one_sec_in_microseconds = 1'000'000;
  const auto map_param = TypedValue(std::map<std::string, TypedValue>{{"hour", TypedValue(1)},
                                                                      {"minute", TypedValue(2)},
                                                                      {"second", TypedValue(3)},
                                                                      {"millisecond", TypedValue(4)},
                                                                      {"microsecond", TypedValue(5)}});
  EXPECT_EQ(this->EvaluateFunction("LOCALTIME", map_param).ValueLocalTime(),
            memgraph::utils::LocalTime({1, 2, 3, 4, 5}));
  const auto today = memgraph::utils::CurrentLocalTime();
  EXPECT_NEAR(this->EvaluateFunction("LOCALTIME").ValueLocalTime().MicrosecondsSinceEpoch(),
              today.MicrosecondsSinceEpoch(),
              one_sec_in_microseconds);

  EXPECT_THROW(this->EvaluateFunction("LOCALTIME", "{}"), memgraph::utils::BasicException);
  EXPECT_THROW(
      this->EvaluateFunction("LOCALTIME", TypedValue(std::map<std::string, TypedValue>{{"hous", TypedValue(1970)}})),
      QueryRuntimeException);
  EXPECT_THROW(
      this->EvaluateFunction("LOCALTIME", TypedValue(std::map<std::string, TypedValue>{{"minut", TypedValue(1970)}})),
      QueryRuntimeException);
  EXPECT_THROW(
      this->EvaluateFunction("LOCALTIME", TypedValue(std::map<std::string, TypedValue>{{"seconds", TypedValue(1970)}})),
      QueryRuntimeException);

  EXPECT_EQ(this->EvaluateFunction("LOCALTIME", memgraph::utils::LocalTime({10, 33, 23, 42, 123})).ValueLocalTime(),
            memgraph::utils::LocalTime({10, 33, 23, 42, 123}));

  EXPECT_EQ(
      this->EvaluateFunction("LOCALTIME",
                             memgraph::utils::ZonedDateTime(
                                 {{2013, 2, 1}, {13, 52, 34, 12, 11}, memgraph::utils::Timezone("America/Barbados")}))
          .ValueLocalTime(),
      memgraph::utils::LocalTime({13, 52, 34, 12, 11}));

  EXPECT_TRUE(this->EvaluateFunction("LOCALTIME", TypedValue()).IsNull());
}

TYPED_TEST(FunctionTest, LocalDateTime) {
  auto test = [&]() {
    const auto local_date_time = memgraph::utils::LocalDateTime({1970, 1, 1}, {13, 3, 2, 0, 0});
    EXPECT_EQ(this->EvaluateFunction("LOCALDATETIME", "1970-01-01T13:03:02").ValueLocalDateTime(), local_date_time);
    const auto today = memgraph::utils::CurrentLocalDateTime();
    const auto one_sec_in_microseconds = 1'000'000;
    const auto map_param = TypedValue(std::map<std::string, TypedValue>{{"year", TypedValue(1972)},
                                                                        {"month", TypedValue(2)},
                                                                        {"day", TypedValue(3)},
                                                                        {"hour", TypedValue(4)},
                                                                        {"minute", TypedValue(5)},
                                                                        {"second", TypedValue(6)},
                                                                        {"millisecond", TypedValue(7)},
                                                                        {"microsecond", TypedValue(8)}});

    EXPECT_EQ(this->EvaluateFunction("LOCALDATETIME", map_param).ValueLocalDateTime(),
              memgraph::utils::LocalDateTime({1972, 2, 3}, {4, 5, 6, 7, 8}));
    EXPECT_NEAR(this->EvaluateFunction("LOCALDATETIME").ValueLocalDateTime().MicrosecondsSinceEpoch(),
                today.MicrosecondsSinceEpoch(),
                one_sec_in_microseconds);
    EXPECT_NEAR(this->EvaluateFunction("LOCALDATETIME").ValueLocalDateTime().SysMicrosecondsSinceEpoch(),
                today.SysMicrosecondsSinceEpoch(),
                one_sec_in_microseconds);
    EXPECT_THROW(this->EvaluateFunction("LOCALDATETIME", "{}"), memgraph::utils::BasicException);
    EXPECT_THROW(this->EvaluateFunction("LOCALDATETIME",
                                        TypedValue(std::map<std::string, TypedValue>{{"hours", TypedValue(1970)}})),
                 QueryRuntimeException);
    EXPECT_THROW(this->EvaluateFunction("LOCALDATETIME",
                                        TypedValue(std::map<std::string, TypedValue>{{"seconds", TypedValue(1970)}})),
                 QueryRuntimeException);

    EXPECT_EQ(
        this->EvaluateFunction("LOCALDATETIME", memgraph::utils::LocalDateTime({2025, 1, 22}, {10, 33, 23, 42, 123}))
            .ValueLocalDateTime(),
        memgraph::utils::LocalDateTime({2025, 1, 22}, {10, 33, 23, 42, 123}));

    EXPECT_EQ(
        this->EvaluateFunction("LOCALDATETIME",
                               memgraph::utils::ZonedDateTime(
                                   {{2013, 2, 1}, {13, 52, 34, 12, 11}, memgraph::utils::Timezone("America/Barbados")}))
            .ValueLocalDateTime(),
        memgraph::utils::LocalDateTime({2013, 2, 1}, {13, 52, 34, 12, 11}));
  };

  HandleTimezone htz;
  test();
  htz.Set("Europe/Rome");
  test();
  htz.Set("America/Los_Angeles");
  test();

  EXPECT_TRUE(this->EvaluateFunction("LOCALDATETIME", TypedValue()).IsNull());
}

TYPED_TEST(FunctionTest, Duration) {
  const auto map_param = TypedValue(std::map<std::string, TypedValue>{{"day", TypedValue(3)},
                                                                      {"hour", TypedValue(4)},
                                                                      {"minute", TypedValue(5)},
                                                                      {"second", TypedValue(6)},
                                                                      {"millisecond", TypedValue(7)},
                                                                      {"microsecond", TypedValue(8)}});

  EXPECT_EQ(this->EvaluateFunction("DURATION", map_param).ValueDuration(),
            memgraph::utils::Duration({3, 4, 5, 6, 7, 8}));
  EXPECT_THROW(this->EvaluateFunction("DURATION", "{}"), memgraph::utils::BasicException);
  EXPECT_THROW(
      this->EvaluateFunction("DURATION", TypedValue(std::map<std::string, TypedValue>{{"hours", TypedValue(1970)}})),
      QueryRuntimeException);
  EXPECT_THROW(
      this->EvaluateFunction("DURATION", TypedValue(std::map<std::string, TypedValue>{{"seconds", TypedValue(1970)}})),
      QueryRuntimeException);

  const auto map_param_negative = TypedValue(std::map<std::string, TypedValue>{{"day", TypedValue(-3)},
                                                                               {"hour", TypedValue(-4)},
                                                                               {"minute", TypedValue(-5)},
                                                                               {"second", TypedValue(-6)},
                                                                               {"millisecond", TypedValue(-7)},
                                                                               {"microsecond", TypedValue(-8)}});
  EXPECT_EQ(this->EvaluateFunction("DURATION", map_param_negative).ValueDuration(),
            memgraph::utils::Duration({-3, -4, -5, -6, -7, -8}));

  EXPECT_EQ(this->EvaluateFunction("DURATION", "P4DT4H5M6.2S").ValueDuration(),
            memgraph::utils::Duration({4, 4, 5, 6, 0, 200'000}));
  EXPECT_EQ(this->EvaluateFunction("DURATION", "P3DT4H5M6.100S").ValueDuration(),
            memgraph::utils::Duration({3, 4, 5, 6, 0, 100'000}));
  EXPECT_EQ(this->EvaluateFunction("DURATION", "P3DT4H5M6.100110S").ValueDuration(),
            memgraph::utils::Duration({3, 4, 5, 6, 100, 110}));

  EXPECT_TRUE(this->EvaluateFunction("DURATION", TypedValue()).IsNull());
}

TYPED_TEST(FunctionTest, ZonedDateTime) {
  const auto date_parameters = memgraph::utils::DateParameters{2024, 6, 22};
  const auto local_time_parameters = memgraph::utils::LocalTimeParameters{12, 6, 3, 0, 0};
  const auto zdt = memgraph::utils::ZonedDateTime(
      {date_parameters, local_time_parameters, memgraph::utils::Timezone("America/Los_Angeles")});
  EXPECT_EQ(this->EvaluateFunction("DATETIME", "2024-06-22T12:06:03[America/Los_Angeles]").ValueZonedDateTime(), zdt);

  const auto map_param = TypedValue(std::map<std::string, TypedValue>{{"year", TypedValue(2024)},
                                                                      {"month", TypedValue(6)},
                                                                      {"day", TypedValue(22)},
                                                                      {"hour", TypedValue(12)},
                                                                      {"minute", TypedValue(6)},
                                                                      {"second", TypedValue(3)},
                                                                      {"millisecond", TypedValue(0)},
                                                                      {"microsecond", TypedValue(0)},
                                                                      {"timezone", TypedValue("America/Los_Angeles")}});
  EXPECT_EQ(this->EvaluateFunction("DATETIME", map_param).ValueZonedDateTime(), zdt);

  // A UTC offset is accepted for the timezone field, in the same forms the
  // string constructor takes.
  auto with_offset = [&](const char *timezone) {
    return this
        ->EvaluateFunction("DATETIME",
                           TypedValue(std::map<std::string, TypedValue>{{"year", TypedValue(2024)},
                                                                        {"month", TypedValue(6)},
                                                                        {"day", TypedValue(22)},
                                                                        {"hour", TypedValue(12)},
                                                                        {"timezone", TypedValue(timezone)}}))
        .ValueZonedDateTime();
  };
  EXPECT_EQ(with_offset("+01:00").GetTimezone(), memgraph::utils::Timezone(std::chrono::minutes{60}));
  EXPECT_EQ(with_offset("-05:30").GetTimezone(), memgraph::utils::Timezone(std::chrono::minutes{-330}));
  EXPECT_EQ(with_offset("+0100").GetTimezone(), memgraph::utils::Timezone(std::chrono::minutes{60}));
  EXPECT_EQ(with_offset("Z").GetTimezone(), memgraph::utils::Timezone(std::chrono::minutes{0}));

  // A timezone that cannot be understood is a problem with the argument, so it
  // has to be reported as one rather than escaping as an internal error.
  EXPECT_THROW(with_offset("not/a/zone"), memgraph::utils::BasicException);
  EXPECT_THROW(with_offset("+99:00"), memgraph::utils::BasicException);
  EXPECT_THROW(with_offset(""), memgraph::utils::BasicException);

  const auto one_sec_in_microseconds = 1'000'000;
  const auto today = memgraph::utils::CurrentZonedDateTime();
  EXPECT_NEAR(this->EvaluateFunction("DATETIME").ValueZonedDateTime().SysMicrosecondsSinceEpoch().count(),
              today.SysMicrosecondsSinceEpoch().count(),
              one_sec_in_microseconds);
  EXPECT_NEAR(this->EvaluateFunction("DATETIME", TypedValue(std::map<std::string, TypedValue>{}))
                  .ValueZonedDateTime()
                  .SysMicrosecondsSinceEpoch()
                  .count(),
              today.SysMicrosecondsSinceEpoch().count(),
              one_sec_in_microseconds);

  // No parameters
  EXPECT_THROW(this->EvaluateFunction("DATETIME", "{}"), memgraph::utils::BasicException);

  // Nonexistent fields
  EXPECT_THROW(
      this->EvaluateFunction("DATETIME", TypedValue(std::map<std::string, TypedValue>{{"hours", TypedValue(1970)}})),
      QueryRuntimeException);
  EXPECT_THROW(
      this->EvaluateFunction("DATETIME", TypedValue(std::map<std::string, TypedValue>{{"seconds", TypedValue(1970)}})),
      QueryRuntimeException);

  // Only some fields
  auto date_params = memgraph::utils::DateParameters{};
  date_params.month = 7;
  EXPECT_EQ(this->EvaluateFunction("DATETIME", TypedValue(std::map<std::string, TypedValue>{{"month", TypedValue(7)}}))
                .ValueZonedDateTime(),
            memgraph::utils::ZonedDateTime({date_params, {}, memgraph::utils::DefaultTimezone()}));

  auto lt_params = memgraph::utils::LocalTimeParameters{};
  lt_params.hour = 17;
  EXPECT_EQ(this->EvaluateFunction("DATETIME", TypedValue(std::map<std::string, TypedValue>{{"hour", TypedValue(17)}}))
                .ValueZonedDateTime(),
            memgraph::utils::ZonedDateTime({{}, lt_params, memgraph::utils::DefaultTimezone()}));

  auto result_with_tz_only =
      this->EvaluateFunction(
              "DATETIME",
              TypedValue(std::map<std::string, TypedValue>{{"timezone", TypedValue("America/Los_Angeles")}}))
          .ValueZonedDateTime();
  EXPECT_EQ(result_with_tz_only.GetTimezone(), memgraph::utils::Timezone("America/Los_Angeles"));
  EXPECT_NEAR(result_with_tz_only.SysMicrosecondsSinceEpoch().count(),
              today.SysMicrosecondsSinceEpoch().count(),
              one_sec_in_microseconds);

  EXPECT_EQ(this->EvaluateFunction(
                    "DATETIME",
                    memgraph::utils::ZonedDateTime(
                        {{2025, 1, 22}, {10, 33, 23, 42, 123}, memgraph::utils::Timezone("America/Los_Angeles")}))
                .ValueZonedDateTime(),
            memgraph::utils::ZonedDateTime(
                {{2025, 1, 22}, {10, 33, 23, 42, 123}, memgraph::utils::Timezone("America/Los_Angeles")}));

  EXPECT_TRUE(this->EvaluateFunction("DATETIME", TypedValue()).IsNull());
}

// A query that opened no storage transaction evaluates its expressions with no accessor. Whatever it
// evaluates must either succeed without one or say so; it must never reach through the null accessor.
class NoAccessorEvaluatorTest : public ::testing::Test {
 protected:
  AstStorage storage;
  memgraph::utils::MonotonicBufferResource mem{1024};
  ExecutionContext execution_context{
      .db_accessor = nullptr, .evaluation_context = {.memory = &mem, .timestamp = memgraph::query::QueryTimestamp()}};
  Frame frame{128};
  ExpressionEvaluator eval{&frame, execution_context, memgraph::storage::View::OLD};
};

TEST_F(NoAccessorEvaluatorTest, ArithmeticEvaluates) {
  auto *expr = storage.Create<memgraph::query::AdditionOperator>(storage.Create<memgraph::query::PrimitiveLiteral>(2),
                                                                 storage.Create<memgraph::query::PrimitiveLiteral>(3));
  EXPECT_EQ(expr->Accept(eval).ValueInt(), 5);
}

TEST_F(NoAccessorEvaluatorTest, FunctionCallThrows) {
  auto *expr = storage.Create<memgraph::query::Function>(
      "TOSTRING", std::vector<memgraph::query::Expression *>{storage.Create<memgraph::query::PrimitiveLiteral>(1)});
  EXPECT_THROW(expr->Accept(eval), QueryRuntimeException);
}

// A record cannot exist without an accessor, so the paths that read a property off one are unreachable
// on a query that opened no transaction. They refuse rather than rely on that: the value here is a real
// vertex, put in the frame by hand, which is the state the guard exists for.
TYPED_TEST(ExpressionEvaluatorTest, RecordPropertyWithoutAccessorThrows) {
  auto vertex = this->dba.InsertVertex();
  ASSERT_TRUE(vertex.SetProperty(this->dba.NameToProperty("prop"), memgraph::storage::PropertyValue(1)));

  auto *identifier = this->CreateIdentifierWithValue("n", TypedValue(vertex));

  ExecutionContext no_accessor_context{
      .db_accessor = nullptr,
      .symbol_table = this->symbol_table,
      .evaluation_context = {.memory = &this->mem, .timestamp = memgraph::query::QueryTimestamp()}};
  ExpressionEvaluator no_accessor_eval{&this->frame, no_accessor_context, memgraph::storage::View::OLD};

  // n["prop"] resolves the property name at run time, so the name never reaches the AST's property list.
  auto *by_string = this->storage.template Create<memgraph::query::SubscriptOperator>(
      identifier, this->storage.template Create<memgraph::query::PrimitiveLiteral>("prop"));
  EXPECT_THROW(by_string->Accept(no_accessor_eval), QueryRuntimeException);

  // n.prop names the property at parse time and takes the other path into the same accessor.
  auto *by_name =
      this->storage.template Create<memgraph::query::PropertyLookup>(identifier, this->storage.GetPropertyIx("prop"));
  EXPECT_THROW(by_name->Accept(no_accessor_eval), QueryRuntimeException);
}

TEST_F(NoAccessorEvaluatorTest, EnumValueAccessThrows) {
  auto *expr = storage.Create<memgraph::query::EnumValueAccess>("Color", "RED");
  EXPECT_THROW(expr->Accept(eval), QueryRuntimeException);
}

}  // namespace
