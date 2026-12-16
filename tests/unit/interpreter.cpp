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
#include <atomic>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <map>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "auth_query_handler_fixture.hpp"
#include "auth_test_utils.hpp"
#include "communication/bolt/v1/value.hpp"
#include "communication/result_stream_faker.hpp"
#include "dbms/constants.hpp"
#include "flags/experimental.hpp"
#include "flags/run_time_configurable.hpp"
#include "glue/communication.hpp"
#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "interpreter_faker.hpp"
#include "license/license.hpp"
#include "parameters/parameters.hpp"
#include "query/auth_checker.hpp"
#include "query/config.hpp"
#include "query/exceptions.hpp"
#include "query/frontend/stripped.hpp"
#include "query/interpreter.hpp"
#include "query/interpreter_context.hpp"
#include "query/metadata.hpp"
#include "query/procedure/mg_procedure_impl.hpp"
#include "query/procedure/module.hpp"
#include "query/stream.hpp"
#include "query/typed_value.hpp"
#include "query_common.hpp"
#include "replication/state.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/isolation_level.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/storage_mode.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "utils/logging.hpp"
#include "utils/lru_cache.hpp"
#include "utils/on_scope_exit.hpp"
#include "utils/synchronized.hpp"

import memgraph.csv.parsing;

namespace {

auto ToEdgeList(const memgraph::communication::bolt::Value &v) {
  std::vector<memgraph::communication::bolt::Edge> list;
  for (auto x : v.ValueList()) {
    list.push_back(x.ValueEdge());
  }
  return list;
};

}  // namespace

// TODO: This is not a unit test, but tests/integration dir is chaotic at the
// moment. After tests refactoring is done, move/rename this.

constexpr auto kNoHandler = nullptr;

template <typename StorageType>
class InterpreterTest : public ::testing::Test {
 public:
  const std::string testSuite = "interpreter";
  const std::string testSuiteCsv = "interpreter_csv";
  std::filesystem::path data_directory = std::filesystem::temp_directory_path() / "MG_tests_unit_interpreter";

  InterpreterTest() = default;

  memgraph::storage::Config config{
      [&]() {
        memgraph::storage::Config config{};
        config.salient.name = memgraph::dbms::kDefaultDB;
        config.durability.storage_directory = data_directory;
        return config;
      }()  // iile
  };

  memgraph::utils::Synchronized<memgraph::replication::ReplicationState, memgraph::utils::RWSpinLock> repl_state{
      memgraph::storage::ReplicationStateRootPath(config)};
  memgraph::utils::Gatekeeper<memgraph::dbms::Database> db_gk{config};
  memgraph::dbms::DatabaseAccess db{
      [&]() {
        auto db_acc_opt = db_gk.access();
        MG_ASSERT(db_acc_opt, "Failed to access db");
        auto &db_acc = *db_acc_opt;
        MG_ASSERT(db_acc->GetStorageMode() == memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL,
                  "Wrong storage mode!");
        return db_acc;
      }()  // iile
  };

  memgraph::system::System system_state;
  memgraph::query::InterpreterContext interpreter_context{{},
                                                          nullptr,
                                                          nullptr,
                                                          kNoHandler,
                                                          &repl_state,
                                                          system_state,
                                                          nullptr
#ifdef MG_ENTERPRISE
                                                          ,
                                                          nullptr,
                                                          nullptr
#endif
  };

  void TearDown() override { std::filesystem::remove_all(data_directory); }

  InterpreterFaker default_interpreter{&interpreter_context, db};

  auto Prepare(const std::string &query, const memgraph::storage::ExternalPropertyValue::map_t &params = {}) {
    return default_interpreter.Prepare(query, params);
  }

  void Pull(ResultStreamFaker *stream, std::optional<int> n = {}, std::optional<int> qid = {}) {
    default_interpreter.Pull(stream, n, qid);
  }

  auto Interpret(const std::string &query, const memgraph::storage::ExternalPropertyValue::map_t &params = {}) {
    return default_interpreter.Interpret(query, params);
  }

  auto AstCacheSize() {
    return interpreter_context.ast_cache.WithLock([](auto &cache) { return cache.size(); });
  }
};

using StorageTypes = ::testing::Types<memgraph::storage::InMemoryStorage>;
TYPED_TEST_SUITE(InterpreterTest, StorageTypes);

// A rejected nested BEGIN must leave the open transaction as it was. An auth transaction buffers its writes in the
// interpreter, so clearing the interpreter on the way to the rejection would lose them and let COMMIT succeed.
TYPED_TEST(InterpreterTest, NestedBeginKeepsAnOpenAuthTransaction) {
  AuthQueryHandlerFixture auth{this->data_directory / "auth"};
  this->interpreter_context.auth = &auth.handler;

  this->default_interpreter.Interpret("BEGIN");
  this->default_interpreter.Interpret("CREATE USER alice");
  EXPECT_THROW(this->default_interpreter.Interpret("BEGIN"), memgraph::query::ExplicitTransactionUsageException);
  this->default_interpreter.Interpret("COMMIT");

  EXPECT_TRUE(auth.auth.ReadLock()->GetUser("alice").has_value());
}

// A statement refused for mixing auth and data fails the transaction like any other error, so COMMIT cannot land
// the statements before it.
TYPED_TEST(InterpreterTest, MixingAuthThenDataFailsTheTransaction) {
  AuthQueryHandlerFixture auth{this->data_directory / "auth"};
  this->interpreter_context.auth = &auth.handler;

  this->default_interpreter.Interpret("BEGIN");
  this->default_interpreter.Interpret("CREATE USER alice");
  EXPECT_THROW(this->default_interpreter.Interpret("MATCH (n) RETURN n"), memgraph::query::MixedAuthAndDataTxException);
  EXPECT_THROW(this->default_interpreter.Interpret("COMMIT"), memgraph::query::ExplicitTransactionUsageException);

  EXPECT_FALSE(auth.auth.ReadLock()->GetUser("alice").has_value());
}

// A failed auth COMMIT leaves the transaction open until ROLLBACK, as a failed statement does: still active, still
// listed, and refusing a second COMMIT.
TYPED_TEST(InterpreterTest, AFailedAuthCommitLeavesTheTransactionOpenUntilRollback) {
  // Licensed, so the commit has replication actions and takes the system transaction it must then give back.
  memgraph::license::global_license_checker.EnableTesting();
  AuthQueryHandlerFixture auth{this->data_directory / "auth"};
  this->interpreter_context.auth = &auth.handler;

  this->default_interpreter.Interpret("BEGIN");
  this->default_interpreter.Interpret("CREATE USER alice");
  ASSERT_TRUE(AddUser(*auth.auth.Lock(), "alice").has_value());
  EXPECT_THROW(this->default_interpreter.Interpret("COMMIT"), memgraph::query::TransactionSerializationException);

  EXPECT_EQ(this->default_interpreter.interpreter.transaction_status_.load(),
            memgraph::query::TransactionStatus::ACTIVE);
  EXPECT_TRUE(this->default_interpreter.interpreter.GetTransactionId().has_value());
  EXPECT_EQ(this->default_interpreter.interpreter.system_transaction_ptr(), nullptr)
      << "a failed commit kept the system mutex";
  EXPECT_THROW(this->default_interpreter.Interpret("COMMIT"), memgraph::query::ExplicitTransactionUsageException);

  this->default_interpreter.Interpret("ROLLBACK");
  EXPECT_EQ(this->default_interpreter.interpreter.transaction_status_.load(), memgraph::query::TransactionStatus::IDLE);
}

#ifdef MG_ENTERPRISE
// An auth COMMIT that cannot take the system transaction loses every buffered statement, so it reports a
// serialization error, which a driver retries, rather than a client error it does not.
TYPED_TEST(InterpreterTest, AnAuthCommitBlockedBySystemQueryIsRetryable) {
  // Licensed, so the commit has replication actions and needs the system transaction.
  memgraph::license::global_license_checker.EnableTesting();
  AuthQueryHandlerFixture auth{this->data_directory / "auth"};
  this->interpreter_context.auth = &auth.handler;

  this->default_interpreter.Interpret("BEGIN");
  this->default_interpreter.Interpret("CREATE USER alice");
  {
    // Another session's system query, held on its own thread: the system mutex is not recursive.
    std::promise<bool> held;
    std::promise<void> release;
    std::jthread const holder([&] {
      auto const tx = this->system_state.TryCreateTransaction();
      held.set_value(tx.has_value());
      release.get_future().wait();
    });
    bool const holding = held.get_future().get();
    if (holding) {
      EXPECT_THROW(this->default_interpreter.Interpret("COMMIT"), memgraph::query::TransactionSerializationException);
    }
    release.set_value();
    ASSERT_TRUE(holding);
  }
  this->default_interpreter.Interpret("ROLLBACK");

  EXPECT_FALSE(auth.auth.ReadLock()->GetUser("alice").has_value());
}
#endif

TYPED_TEST(InterpreterTest, MixingDataThenAuthFailsTheTransaction) {
  AuthQueryHandlerFixture auth{this->data_directory / "auth"};
  this->interpreter_context.auth = &auth.handler;

  this->default_interpreter.Interpret("BEGIN");
  this->default_interpreter.Interpret("CREATE (:Node)");
  EXPECT_THROW(this->default_interpreter.Interpret("CREATE USER alice"), memgraph::query::MixedAuthAndDataTxException);
  EXPECT_THROW(this->default_interpreter.Interpret("COMMIT"), memgraph::query::ExplicitTransactionUsageException);
  this->default_interpreter.Interpret("ROLLBACK");

  EXPECT_EQ(this->Interpret("MATCH (n) RETURN count(n)").GetResults()[0][0].ValueInt(), 0);
}

// Lab's connection-check / probe queries are constant RETURNs and take the accessor-free fast
// path; presence of "graph_free" in the summary marks that no storage transaction was opened.
// (The query is still planned and executed like any other, so it also records "plan_execution_time".)
TYPED_TEST(InterpreterTest, ConstantReturnUsesAccessorFreeFastPath) {
  {
    auto stream = this->Interpret("RETURN 1 AS APP_INTERNAL_EXEC_VAR");
    ASSERT_EQ(stream.GetHeader().size(), 1U);
    EXPECT_EQ(stream.GetHeader()[0], "APP_INTERNAL_EXEC_VAR");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    ASSERT_EQ(stream.GetResults()[0].size(), 1U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), 1);
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
  }
  {
    auto stream = this->Interpret("RETURN 1");
    ASSERT_EQ(stream.GetHeader().size(), 1U);
    EXPECT_EQ(stream.GetHeader()[0], "1");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), 1);
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
  }
  {
    // Multiple constants, mixed types, alias vs. no alias.
    auto stream = this->Interpret("RETURN 1, 'x' AS s, true AS b");
    ASSERT_EQ(stream.GetHeader().size(), 3U);
    EXPECT_EQ(stream.GetHeader()[0], "1");
    EXPECT_EQ(stream.GetHeader()[1], "s");
    EXPECT_EQ(stream.GetHeader()[2], "b");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), 1);
    EXPECT_EQ(stream.GetResults()[0][1].ValueString(), "x");
    EXPECT_EQ(stream.GetResults()[0][2].ValueBool(), true);
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
  }
  {
    // List/map built solely from constants are still constant.
    auto stream = this->Interpret("RETURN [1, 2] AS l, {a: 1} AS m");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    ASSERT_EQ(stream.GetResults()[0][0].ValueList().size(), 2U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueList()[0].ValueInt(), 1);
    EXPECT_EQ(stream.GetResults()[0][1].ValueMap().at("a").ValueInt(), 1);
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
  }
}

// Queries that reach the graph take the normal, accessor-backed path, marked by the absence of
// "graph_free" in the summary. A function call is the interesting control: it computes nothing
// from the graph, but implementations receive the accessor, so the analysis will not admit one.
TYPED_TEST(InterpreterTest, QueriesThatReachTheGraphTakeNormalPath) {
  {
    auto stream = this->Interpret("RETURN abs(-3) AS x");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), 3);
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 0U);
  }
  {
    auto stream = this->Interpret("MATCH (n) RETURN count(n) AS c");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), 0);
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 0U);
  }
}

// IsConstantExpression (interpreter.cpp) was broadened from literals-only to also recurse into
// arithmetic/comparison/logical/unary operators, CASE (IfOperator) and coalesce; each of these must
// now take the accessor-free fast path ("graph_free" present) and still return the right value.
// `coalesce(...)` parses to a Coalesce AST node, not a Function call (see
// cypher_main_visitor.cpp:3754), so it is fast-path eligible like the operators above.
TYPED_TEST(InterpreterTest, ConstantExpressionReturnUsesAccessorFreeFastPath) {
  {
    auto stream = this->Interpret("RETURN 1 + 1 AS x");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), 2);
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
  }
  {
    auto stream = this->Interpret("RETURN 2 > 1 AS b");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueBool(), true);
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
  }
  {
    auto stream = this->Interpret("RETURN CASE WHEN true THEN 10 ELSE 20 END AS c");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), 10);
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
  }
  {
    auto stream = this->Interpret("RETURN coalesce(null, 5) AS d");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), 5);
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
  }
  {
    auto stream = this->Interpret("RETURN [1+1, 2*2] AS l");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    ASSERT_EQ(stream.GetResults()[0][0].ValueList().size(), 2U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueList()[0].ValueInt(), 2);
    EXPECT_EQ(stream.GetResults()[0][0].ValueList()[1].ValueInt(), 4);
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
  }
  {
    auto stream = this->Interpret("RETURN -5 AS n");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), -5);
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
  }
  {
    auto stream = this->Interpret("RETURN NOT false AS t");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueBool(), true);
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
  }
}

// Parity: the accessor-free evaluator (PrimitiveLiteralExpressionEvaluator, dba=nullptr) must return
// exactly what the normal, accessor-backed ExpressionEvaluator returns for the same expression. A
// leading `WITH 1 AS ignored` makes the query multi-clause, which IsConstantReturnQuery's single-RETURN-
// clause gate (interpreter.cpp) rejects, forcing the normal path -- giving an in-process baseline.
// communication::bolt::Value has no operator== (see src/communication/bolt/v1/value.hpp), so the two
// sides are compared via its operator<< string rendering instead.
TYPED_TEST(InterpreterTest, ConstantExpressionFastPathMatchesNormalPath) {
  auto render = [](const memgraph::communication::bolt::Value &value) {
    std::ostringstream out;
    out << value;
    return out.str();
  };
  // One expression per duplicated node in the hand-copied PrimitiveLiteralExpressionEvaluator visitor
  // surface (OrOperator, Exponentiation, IsNull, Coalesce, UnaryPlus and the full comparison set), plus
  // null-operand cases that assert the two evaluators agree on null-propagation.
  for (auto const *expr : {"1+1",
                           "3*4-2",
                           "7/2",
                           "7%3",
                           "2>1",
                           "1=1",
                           "1<>2",
                           "1<2",
                           "2<=2",
                           "3>=1",
                           "true AND false",
                           "true OR false",
                           "NOT false",
                           "2 ^ 10",
                           "null IS NULL",
                           "coalesce(null, 2)",
                           "+5",
                           "-5",
                           "null + 1",
                           "1 = null",
                           "CASE WHEN false THEN 1 ELSE 2 END"}) {
    SCOPED_TRACE(expr);
    auto fast = this->Interpret(std::string("RETURN ") + expr + " AS r");
    // An explicit transaction is the control: the accessor is already open inside one, so the same query
    // runs the transaction-backed path there whatever the graph-access analysis says about it.
    this->Interpret("BEGIN");
    auto normal = this->Interpret(std::string("RETURN ") + expr + " AS r");
    this->Interpret("COMMIT");
    ASSERT_EQ(fast.GetSummary().count("graph_free"), 1U);
    ASSERT_EQ(normal.GetSummary().count("graph_free"), 0U);
    ASSERT_EQ(fast.GetResults().size(), 1U);
    ASSERT_EQ(normal.GetResults().size(), 1U);
    EXPECT_EQ(render(fast.GetResults()[0][0]), render(normal.GetResults()[0][0]));
  }

  // Outcome parity on an expression that fails: skipping the transaction must not change whether a query
  // throws or what it says. `capture()` returns the exception text if one is thrown, else the rendered
  // value, so a single comparison covers both outcomes.
  {
    auto capture = [this, &render](const std::string &query) -> std::string {
      try {
        auto res = this->Interpret(query);
        return res.GetResults().empty() ? "<no rows>" : render(res.GetResults()[0][0]);
      } catch (const memgraph::query::QueryRuntimeException &e) {
        return std::string("throw: ") + e.what();
      }
    };
    const auto fast = capture("RETURN 1 / 0 AS r");
    this->Interpret("BEGIN");
    const auto normal = capture("RETURN 1 / 0 AS r");
    this->Interpret("ROLLBACK");
    EXPECT_EQ(fast, normal);
  }
}

// Only implicit (autocommit) transactions are eligible for the accessor-free fast path. Inside an
// explicit BEGIN...COMMIT block the accessor is already open, so `RETURN 1` must take the NORMAL path
// (no "graph_free" marker) and leave the session mid-transaction.
TYPED_TEST(InterpreterTest, ConstantReturnInExplicitTxTakesNormalPath) {
  auto &interpreter = this->default_interpreter.interpreter;
  this->Interpret("BEGIN");
  auto stream = this->Interpret("RETURN 1");
  // Normal path: an accessor-backed transaction was opened, so no "graph_free" marker is set.
  EXPECT_EQ(stream.GetSummary().count("graph_free"), 0U);
  ASSERT_EQ(stream.GetResults().size(), 1U);
  EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), 1);
  // Still inside the explicit transaction (fast-path autocommit would have cleared the id).
  EXPECT_NE(interpreter.GetTransactionId(), std::nullopt);
  this->Interpret("COMMIT");
}

// Lab's `CALL mg.procedures() YIELD *` and sibling mg.* introspection calls read only the module
// registry, so they also take the accessor-free fast path.
TYPED_TEST(InterpreterTest, BuiltinIntrospectionUsesAccessorFreeFastPath) {
  {
    // YIELD * exposes all result fields in the procedure's (alphabetical) map order.
    auto stream = this->Interpret("CALL mg.procedures() YIELD *");
    ASSERT_EQ(stream.GetHeader().size(), 5U);
    EXPECT_EQ(stream.GetHeader()[0], "is_editable");
    EXPECT_EQ(stream.GetHeader()[1], "is_write");
    EXPECT_EQ(stream.GetHeader()[2], "name");
    EXPECT_EQ(stream.GetHeader()[3], "path");
    EXPECT_EQ(stream.GetHeader()[4], "signature");
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
    // mg.procedures must list itself, and it is a read procedure.
    bool found_self = false;
    for (auto &row : stream.GetResults()) {
      if (row[2].ValueString() == "mg.procedures") {
        found_self = true;
        EXPECT_FALSE(row[1].ValueBool());
      }
    }
    EXPECT_TRUE(found_self);
  }
  {
    auto stream = this->Interpret("CALL mg.functions() YIELD name");
    ASSERT_EQ(stream.GetHeader().size(), 1U);
    EXPECT_EQ(stream.GetHeader()[0], "name");
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
  }
  {
    auto stream = this->Interpret("CALL mg.procedures() YIELD name AS n");
    ASSERT_EQ(stream.GetHeader().size(), 1U);
    EXPECT_EQ(stream.GetHeader()[0], "n");
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
  }
}

// The accessor-free fast path must return exactly the rows the normal (planned) path would. A
// trailing RETURN forces the normal path, giving a baseline to diff against.
TYPED_TEST(InterpreterTest, BuiltinIntrospectionMatchesNormalPath) {
  auto sorted_names = [](auto &stream) {
    std::vector<std::string> out;
    out.reserve(stream.GetResults().size());
    for (auto &row : stream.GetResults()) out.push_back(row[0].ValueString());
    std::sort(out.begin(), out.end());
    return out;
  };
  auto fast = this->Interpret("CALL mg.procedures() YIELD name");
  // Inside an explicit transaction the accessor is already open, so the same call runs the
  // transaction-backed path.
  this->Interpret("BEGIN");
  auto normal = this->Interpret("CALL mg.procedures() YIELD name");
  this->Interpret("COMMIT");
  EXPECT_EQ(fast.GetSummary().count("graph_free"), 1U);
  EXPECT_EQ(normal.GetSummary().count("graph_free"), 0U);
  EXPECT_FALSE(sorted_names(fast).empty());
  EXPECT_EQ(sorted_names(fast), sorted_names(normal));
}

// `Apply` restarts the subquery branch per input row, so the procedure's cursor must rewind everything
// on a reset -- its input included -- or every row after the first silently yields nothing.
TYPED_TEST(InterpreterTest, ProcedureInsideSubqueryRunsForEveryInputRow) {
  auto baseline = this->Interpret("CALL mg.procedures() YIELD name RETURN count(name) AS c");
  ASSERT_EQ(baseline.GetResults().size(), 1U);
  const auto expected_count = baseline.GetResults()[0][0].ValueInt();
  ASSERT_GT(expected_count, 0);
  {
    auto stream = this->Interpret(
        "UNWIND [1, 2, 3] AS x CALL (x) { CALL mg.procedures() YIELD name RETURN count(name) AS c } RETURN x, c");
    ASSERT_EQ(stream.GetResults().size(), 3U);
    for (auto &row : stream.GetResults()) {
      SCOPED_TRACE(row[0].ValueInt());
      EXPECT_EQ(row[1].ValueInt(), expected_count);
    }
  }
  {
    // The subquery's LIMIT stops pulling mid-stream, so the reset interrupts a live procedure.
    auto stream = this->Interpret(
        "UNWIND [1, 2, 3] AS x CALL (x) { CALL mg.procedures() YIELD name RETURN name LIMIT 1 } RETURN x, name");
    EXPECT_EQ(stream.GetResults().size(), 3U);
  }
  {
    // Same restart via the periodic-commit subquery operator; it returns no rows, so check the writes.
    this->Interpret("MATCH (n) DETACH DELETE n");
    this->Interpret(
        "UNWIND [1, 2, 3] AS x CALL (x) { CALL mg.procedures() YIELD name WITH x, count(name) AS c "
        "CREATE (:Row {x: x, c: c}) } IN TRANSACTIONS OF 1 ROWS");
    auto stream = this->Interpret("MATCH (r:Row) RETURN r.x AS x, r.c AS c ORDER BY x");
    ASSERT_EQ(stream.GetResults().size(), 3U);
    for (int64_t i = 0; i < 3; ++i) {
      SCOPED_TRACE(i);
      EXPECT_EQ(stream.GetResults()[i][0].ValueInt(), i + 1);
      EXPECT_EQ(stream.GetResults()[i][1].ValueInt(), expected_count);
    }
    this->Interpret("MATCH (n) DETACH DELETE n");
  }
}

// Restarting the procedure's cursor restarts everything it feeds on, so a write below it runs per row
// too. The body without a procedure is the reference; the procedure variant used to run the write once.
TYPED_TEST(InterpreterTest, WriteBelowProcedureInsideSubqueryRunsForEveryInputRow) {
  auto count_nodes = [this](const std::string &label) {
    auto stream = this->Interpret("MATCH (n:" + label + ") RETURN count(n) AS c");
    return stream.GetResults()[0][0].ValueInt();
  };

  this->Interpret("MATCH (n) DETACH DELETE n");
  auto reference = this->Interpret("UNWIND [1, 2, 3] AS x CALL (x) { CREATE (:Ref) WITH x RETURN 1 AS r } RETURN x, r");
  EXPECT_EQ(reference.GetResults().size(), 3U);
  EXPECT_EQ(count_nodes("Ref"), 3);

  auto with_procedure = this->Interpret(
      "UNWIND [1, 2, 3] AS x CALL (x) { CREATE (:Proc) WITH x CALL mg.procedures() YIELD name "
      "RETURN count(name) AS c } RETURN x, c");
  EXPECT_EQ(with_procedure.GetResults().size(), 3U);
  EXPECT_EQ(count_nodes("Proc"), 3);

  this->Interpret("MATCH (n) DETACH DELETE n");
}

namespace {

namespace procedure = memgraph::query::procedure;

class ProbeModule : public procedure::Module {
 public:
  bool Close() override { return true; }

  const std::map<std::string, mgp_proc, std::less<>> *Procedures() const override { return &procedures; }

  const std::map<std::string, mgp_trans, std::less<>> *Transformations() const override { return &transformations; }

  const std::map<std::string, mgp_func, std::less<>> *Functions() const override { return &functions; }

  std::optional<std::filesystem::path> Path() const override { return std::nullopt; }

  std::map<std::string, mgp_proc, std::less<>> procedures{};
  std::map<std::string, mgp_trans, std::less<>> transformations{};
  std::map<std::string, mgp_func, std::less<>> functions{};
};

// A batched procedure that counts its own lifecycle, so a test can assert on the teardown the plan
// performed instead of on the plan's shape. Each initializer starts a stream of `rows_per_stream`
// records; stopping the pull before that many leaves the stream live.
struct BatchedProbe {
  int inits{0};
  int cleanups{0};
  int rows_per_stream{2};
  bool cleanup_throws{false};
  int remaining{0};
};

void AddBatchedProbe(ProbeModule &module, const char *name, BatchedProbe *probe) {
  auto *memory = memgraph::utils::NewDeleteResource();
  mgp_type *int_type{nullptr};
  MG_ASSERT(mgp_type_int(&int_type) == mgp_error::MGP_ERROR_NO_ERROR);

  auto initializer = [probe](mgp_list * /*args*/, mgp_graph * /*graph*/, mgp_memory * /*memory*/) {
    ++probe->inits;
    probe->remaining = probe->rows_per_stream;
  };
  auto cleanup = [probe] {
    ++probe->cleanups;
    probe->remaining = 0;
    if (probe->cleanup_throws) {
      throw memgraph::utils::BasicException("the cleanup of a mock procedure failed");
    }
  };
  auto callback = [probe](mgp_list * /*args*/, mgp_graph * /*graph*/, mgp_result *result, mgp_memory *result_memory) {
    if (probe->remaining == 0) return;
    --probe->remaining;
    mgp_result_record *record{nullptr};
    MG_ASSERT(mgp_result_new_record(result, &record) == mgp_error::MGP_ERROR_NO_ERROR);
    mgp_value *value{nullptr};
    MG_ASSERT(mgp_value_make_int(probe->remaining, result_memory, &value) == mgp_error::MGP_ERROR_NO_ERROR);
    MG_ASSERT(mgp_result_record_insert(record, "num", value) == mgp_error::MGP_ERROR_NO_ERROR);
    mgp_value_destroy(value);
  };

  mgp_proc proc(name,
                callback,
                initializer,
                cleanup,
                memory,
                {.graph_access = memgraph::query::GraphAccess::None, .is_batched = true});
  proc.results.emplace(memgraph::utils::pmr::string{"num", memory}, std::make_pair(int_type->impl.get(), false));
  module.procedures.emplace(name, std::move(proc));
}

}  // namespace

// Registering a module is private to the registry, so the probes are set up from the fixture, which
// the registry befriends.
class ProcedureTeardownTest : public InterpreterTest<memgraph::storage::InMemoryStorage> {
 protected:
  // The probes outlive the test body on purpose: a stream left live at the end of a test is torn
  // down from `TearDown`, and the cleanup that runs then writes to the probe it was registered with.
  BatchedProbe probe;
  BatchedProbe lower;
  BatchedProbe upper;

  void RegisterProbes(std::initializer_list<std::pair<const char *, BatchedProbe *>> probes) {
    auto module = std::make_unique<ProbeModule>();
    for (auto [name, p] : probes) {
      AddBatchedProbe(*module, name, p);
    }
    const std::unique_lock registry_lock{procedure::gModuleRegistry.lock_};
    ASSERT_TRUE(procedure::gModuleRegistry.RegisterModule("probe_module", std::move(module)));
  }

  // Set by a test that ends with a stream still live, to pin where that stream is torn down.
  bool expect_teardown_to_clean_up{false};

  void TearDown() override {
    // A test that stops mid-query leaves the plan, and with it the module's shared_ptr, alive.
    const auto cleanups_before = probe.cleanups;
    default_interpreter.Abort();
    if (expect_teardown_to_clean_up) {
      EXPECT_EQ(probe.cleanups, cleanups_before + 1);
    }
    procedure::gModuleRegistry.UnloadAllModules();
    InterpreterTest<memgraph::storage::InMemoryStorage>::TearDown();
  }
};

// Two stacked procedures whose cleanups both throw: the query has to fail, and every stream still
// has to be torn down. Teardown that ran a second cleanup from a destructor while the first was
// unwinding aborted the process instead.
TEST_F(ProcedureTeardownTest, ThrowingProcedureCleanupFailsTheQueryInsteadOfTheProcess) {
  lower.rows_per_stream = 4;
  upper.rows_per_stream = 4;
  RegisterProbes({{"lower", &lower}, {"upper", &upper}});

  // `LIMIT 2` is reached with both streams still live, so `Shutdown` is what tears them down.
  // Arming the throw between the two pulls keeps it out of everything that runs earlier, which
  // would fail the query before it ever reaches `Shutdown`.
  auto [stream, qid] =
      Prepare("CALL probe_module.lower() YIELD num AS a CALL probe_module.upper() YIELD num AS b RETURN a, b LIMIT 2");
  Pull(&stream, 1);
  ASSERT_EQ(lower.inits, 1);
  ASSERT_EQ(upper.inits, 1);
  lower.cleanup_throws = true;
  upper.cleanup_throws = true;

  EXPECT_ANY_THROW(Pull(&stream));
  EXPECT_EQ(upper.cleanups, 1);
  EXPECT_EQ(lower.cleanups, 1);
}

// A query that ends in an exception never reaches `Shutdown`, so without a teardown of its own the
// module keeps the stream's state long after the query that started it is gone.
TEST_F(ProcedureTeardownTest, ProcedureStreamIsTornDownWhenTheQueryFails) {
  RegisterProbes({{"probe", &probe}});

  // The division fails on the first row, with rows of the stream still unread.
  EXPECT_THROW(Interpret("CALL probe_module.probe() YIELD num RETURN num / 0"), memgraph::query::QueryRuntimeException);
  EXPECT_EQ(probe.inits, 1);
  EXPECT_EQ(probe.cleanups, 1);
  // Only the cleanup clears what the initializer set up, so this is what the module was left holding.
  EXPECT_EQ(probe.remaining, 0);
}

// One initializer, one cleanup: a reset defers the teardown to the next pull rather than doing it
// itself, and no later teardown repeats it.
TEST_F(ProcedureTeardownTest, ProcedureRunsOneCleanupPerInitializer) {
  RegisterProbes({{"probe", &probe}});

  // The subquery restarts the procedure per input row, and its `LIMIT` leaves every stream live.
  Interpret("UNWIND [1, 2, 3] AS x CALL (x) { CALL probe_module.probe() YIELD num RETURN num LIMIT 1 } RETURN x, num");
  EXPECT_EQ(probe.inits, 3);
  EXPECT_EQ(probe.cleanups, 3);
}

// Rolling back is the other way a query ends without reaching `Shutdown`. The plan is released while
// the transaction it reads is still open, so the cleanup does not run against a dead accessor.
TEST_F(ProcedureTeardownTest, ProcedureStreamIsTornDownWhenTheTransactionRollsBack) {
  probe.rows_per_stream = 4;
  RegisterProbes({{"probe", &probe}});

  Interpret("BEGIN");
  auto [stream, qid] = Prepare("CALL probe_module.probe() YIELD num RETURN num");
  Pull(&stream, 1, qid);
  ASSERT_EQ(probe.inits, 1);
  ASSERT_GT(probe.remaining, 0);

  Interpret("ROLLBACK");
  // Only the cleanup clears what the initializer set up, so this is the teardown, not a count that
  // some other cleanup site could also have produced.
  EXPECT_EQ(probe.remaining, 0);
  EXPECT_EQ(probe.cleanups, probe.inits);
}

// A stream left live when the test ends is torn down from `TearDown`, after the test body's locals
// are gone. The cleanup writes to its probe as it goes, so the probe has to outlive the body.
TEST_F(ProcedureTeardownTest, ProcedureStreamOutlivesTheQueryUntilTheInterpreterIsAborted) {
  probe.rows_per_stream = 4;
  RegisterProbes({{"probe", &probe}});
  expect_teardown_to_clean_up = true;

  Interpret("BEGIN");
  auto [stream, qid] = Prepare("CALL probe_module.probe() YIELD num RETURN num");
  Pull(&stream, 1, qid);
  ASSERT_EQ(probe.inits, 1);
  ASSERT_GT(probe.remaining, 0);
}

// Column headers from the accessor-free path must be byte-identical to the normal path's (clients
// rely on stable column names); the two paths derive them via different code (AST names vs. output
// symbols), so this pins the cases where they could drift.
TYPED_TEST(InterpreterTest, AccessorFreePathHeaderParity) {
  using Headers = std::vector<std::string>;
  auto header_of = [this](const std::string &query,
                          const memgraph::storage::ExternalPropertyValue::map_t &params = {}) {
    auto stream = this->Interpret(query, params);
    // Guard that we actually exercised the accessor-free path, so this stays a fast-path parity test.
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U) << query;
    return stream.GetHeader();
  };
  // Constant RETURN: unaliased literal keeps its stripped-query spelling; aliases and $param too.
  EXPECT_EQ(header_of("RETURN 1"), Headers({"1"}));
  EXPECT_EQ(header_of("RETURN 1 AS APP_INTERNAL_EXEC_VAR"), Headers({"APP_INTERNAL_EXEC_VAR"}));
  EXPECT_EQ(header_of("RETURN 1, 'x' AS s, true AS b"), Headers({"1", "s", "b"}));
  EXPECT_EQ(header_of("RETURN [1, 2] AS l, {a: 1} AS m"), Headers({"l", "m"}));
  {
    memgraph::storage::ExternalPropertyValue::map_t params;
    params.emplace("p", memgraph::storage::ExternalPropertyValue(int64_t{7}));
    EXPECT_EQ(header_of("RETURN $p", params), Headers({"$p"}));
  }
  // Introspection: YIELD * exposes the fields in the procedure's map order; explicit and aliased
  // YIELD use the yielded names / aliases, in order.
  EXPECT_EQ(header_of("CALL mg.procedures() YIELD *"),
            Headers({"is_editable", "is_write", "name", "path", "signature"}));
  EXPECT_EQ(header_of("CALL mg.procedures() YIELD name"), Headers({"name"}));
  EXPECT_EQ(header_of("CALL mg.procedures() YIELD name AS n"), Headers({"n"}));
  EXPECT_EQ(header_of("CALL mg.procedures() YIELD name, is_write, path"), Headers({"name", "is_write", "path"}));
}

// SetupInterpreterTransaction stamps a fresh transaction id / ACTIVE status for every autocommit
// query, including accessor-free ones whose handler returns NOTHING; NOTHING must dispose that
// tracking state itself (Commit/Abort do it for their paths) or the session is left permanently
// mid-transaction.
TYPED_TEST(InterpreterTest, AccessorFreePathClearsTransactionTracking) {
  auto &interpreter = this->default_interpreter.interpreter;
  for (auto const *query : {"RETURN 1",
                            "RETURN 1 AS APP_INTERNAL_EXEC_VAR",
                            "CALL mg.procedures() YIELD name",
                            "CALL mg.functions() YIELD name"}) {
    SCOPED_TRACE(query);
    auto stream = this->Interpret(query);
    // Confirm we took the fast path, otherwise this isn't exercising the NOTHING cleanup at all.
    ASSERT_EQ(stream.GetSummary().count("graph_free"), 1U);
    EXPECT_EQ(interpreter.GetTransactionId(), std::nullopt);
  }
}

// Shapes the two hardcoded recognizers could not accept, now admitted by the graph-access analysis.
TYPED_TEST(InterpreterTest, ComposedGraphFreeQueriesUseAccessorFreePath) {
  for (auto const *query : {"UNWIND [1, 2, 3] AS x RETURN x",
                            "WITH 1 AS x RETURN x",
                            "WITH 1 AS x WHERE x > 0 RETURN x",
                            "UNWIND [3, 1, 2] AS x RETURN DISTINCT x ORDER BY x SKIP 1 LIMIT 1",
                            "UNWIND [1, 2, 3] AS x RETURN count(x) AS c",
                            "RETURN 1 UNION RETURN 2",
                            "CALL mg.procedures() YIELD name RETURN count(name) AS c"}) {
    SCOPED_TRACE(query);
    auto stream = this->Interpret(query);
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
  }
}

TYPED_TEST(InterpreterTest, ComposedGraphFreeQueriesProduceTheSameResults) {
  {
    auto stream = this->Interpret("UNWIND [1, 2, 3] AS x RETURN x");
    ASSERT_EQ(stream.GetResults().size(), 3U);
    EXPECT_EQ(stream.GetResults()[2][0].ValueInt(), 3);
  }
  {
    auto stream = this->Interpret("UNWIND [3, 1, 2] AS x RETURN DISTINCT x ORDER BY x SKIP 1 LIMIT 1");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), 2);
  }
  {
    auto stream = this->Interpret("UNWIND [1, 2, 3] AS x RETURN count(x) AS c");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), 3);
  }
  {
    auto stream = this->Interpret("RETURN 1 UNION RETURN 2");
    ASSERT_EQ(stream.GetResults().size(), 2U);
  }
}

// A privileged query stays on the transaction-backed path even when it reaches no graph, so that
// privileged queries are audited one way.
TYPED_TEST(InterpreterTest, PrivilegedGraphFreeQueryTakesNormalPath) {
  auto stream = this->Interpret("CALL mg.get_module_files() YIELD path");
  EXPECT_EQ(stream.GetSummary().count("graph_free"), 0U);
}

// A procedure that reaches no graph is still a read: the type reported to drivers and the read counter
// must not change just because the query skipped its transaction.
TYPED_TEST(InterpreterTest, GraphFreeProcedureCallIsReportedAsARead) {
  auto stream = this->Interpret("CALL mg.procedures() YIELD name");
  ASSERT_EQ(stream.GetSummary().count("type"), 1U);
  EXPECT_EQ(stream.GetSummary().at("type").ValueString(), "r");
  EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
}

// What storage access a Cypher query needs is one decision with four outcomes, and three of them are
// reachable here (UNIQUE needs schema.assert, which is a module). Pinned through what each query reports
// so that how the decision is encoded can change without the behaviour moving.
TYPED_TEST(InterpreterTest, CypherQueriesTakeTheAccessTheyNeed) {
  {
    // A plan that touches nothing is RWType::NONE, which is reported as "rw" because the Neo4j drivers
    // accept no other spelling. Unrelated to the transaction, and unchanged by skipping one.
    SCOPED_TRACE("reaching no graph opens no transaction");
    auto stream = this->Interpret("RETURN 1");
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
    EXPECT_EQ(stream.GetSummary().at("type").ValueString(), "rw");
  }
  {
    SCOPED_TRACE("a read of the graph");
    auto stream = this->Interpret("MATCH (n) RETURN n");
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 0U);
    EXPECT_EQ(stream.GetSummary().at("type").ValueString(), "r");
  }
  {
    SCOPED_TRACE("a write");
    auto stream = this->Interpret("CREATE ()");
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 0U);
    EXPECT_EQ(stream.GetSummary().at("type").ValueString(), "w");
  }
  {
    // PROFILE shares the access decision with the query it profiles but never its transaction-free path:
    // it reports what execution did, so there has to be an execution to report on.
    SCOPED_TRACE("profiling a query that would otherwise reach no graph");
    auto stream = this->Interpret("PROFILE RETURN 1");
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 0U);
  }
}

// The graph-access analysis reads the query and the storage-access check reads the plan built from it.
// Nothing makes them disagree today, so the disagreement is forced: a plan that scans is planted in the
// plan cache under a graph-free query's key. Preparing that query must refuse it, because running a plan
// that reaches storage with no transaction open is a crash rather than a wrong answer.
TYPED_TEST(InterpreterTest, PlanThatReachesStorageIsRefused) {
  auto *plan_cache = this->db->plan_cache();
  ASSERT_NE(plan_cache, nullptr);

  this->Interpret("MATCH (n) RETURN 1");
  const memgraph::query::frontend::StrippedQuery scanning{"MATCH (n) RETURN 1"};
  const memgraph::query::frontend::StrippedQuery ping{"RETURN 1"};

  auto scanning_plan = plan_cache->WithLock([&](auto &cache) { return cache.get(scanning.stripped_query()); });
  ASSERT_TRUE(scanning_plan.has_value());
  plan_cache->WithLock([&](auto &cache) { cache.put(ping.stripped_query(), *scanning_plan); });

  EXPECT_THROW(this->Interpret("RETURN 1"), memgraph::query::QueryRuntimeException);

  // The session is usable afterwards: the refusal is one query's, not the connection's.
  auto stream = this->Interpret("MATCH (n) RETURN 1");
  EXPECT_EQ(stream.GetSummary().count("graph_free"), 0U);
}

#ifdef MG_ENTERPRISE
// A quota is charged through whichever tracker the query has, so having one no longer costs a user the
// transaction-free path.
TYPED_TEST(InterpreterTest, UserWithAMemoryQuotaStillSkipsTheTransaction) {
  // A user resource is only attached to a session under an enterprise license. The checker is process
  // state shared with every other test in this binary, so put it back.
  memgraph::license::global_license_checker.EnableTesting();
  const memgraph::utils::OnScopeExit restore_license{
      []() { memgraph::license::global_license_checker.DisableTesting(); }};
  auto &interpreter = this->default_interpreter.interpreter;
  auto quota = std::make_shared<memgraph::utils::UserResources>();
  quota->SetTransactionsMemoryLimit(1024UL * 1024UL * 1024UL);
  interpreter.SetUser(this->default_interpreter.auth_checker.GenQueryUser("alice", {}), quota);

  // The quota is charged through the tracker the query execution owns, so it no longer costs the user
  // their transaction-free path.
  for (auto const *query : {"RETURN 1", "CALL mg.procedures() YIELD name"}) {
    SCOPED_TRACE(query);
    auto stream = this->Interpret(query);
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
  }
}
#endif

// Charging runs on the jemalloc hooks, so without them nothing is charged and every assertion here
// holds vacuously.
#if defined(MG_ENTERPRISE) && USE_JEMALLOC
// What a query is charged is returned when it ends. A query that opens no transaction has no commit or
// abort to reconcile through, so its charge has to be settled elsewhere; if it is not, a session's usage
// climbs with every query until the user is refused for memory nothing is holding.
TYPED_TEST(InterpreterTest, GraphFreeQueriesDoNotAccumulateAgainstTheQuota) {
  memgraph::license::global_license_checker.EnableTesting();
  const memgraph::utils::OnScopeExit restore_license{
      []() { memgraph::license::global_license_checker.DisableTesting(); }};
  auto &interpreter = this->default_interpreter.interpreter;
  auto quota = std::make_shared<memgraph::utils::UserResources>();
  quota->SetTransactionsMemoryLimit(1024UL * 1024UL * 1024UL);
  interpreter.SetUser(this->default_interpreter.auth_checker.GenQueryUser("alice", {}), quota);

  // Ordering buffers every row, so the query still holds it when the last pull returns. Built from a
  // parameter because the analysis admits no function, and `range` is one.
  auto values = std::vector<memgraph::storage::ExternalPropertyValue>{};
  values.reserve(50000);
  for (auto i = 0; i < 50000; ++i) values.emplace_back(static_cast<int64_t>(i));
  memgraph::storage::ExternalPropertyValue::map_t params;
  params.emplace("values", memgraph::storage::ExternalPropertyValue(std::move(values)));

  auto const run = [&] {
    auto stream = this->Interpret("UNWIND $values AS x RETURN x ORDER BY x", params);
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
    return quota->GetTransactionsMemory().first;
  };

  auto const after_first = run();
  EXPECT_EQ(after_first, 0U);
  for (auto i = 0; i < 4; ++i) {
    EXPECT_EQ(run(), 0U) << "usage grew on run " << i + 2;
  }

  // The quota is enforced on this path and not merely counted, which is also what stops the assertions
  // above passing on a query that was never charged.
  quota->SetTransactionsMemoryLimit(1024UL * 1024UL);
  EXPECT_THROW(this->Interpret("UNWIND $values AS x RETURN x ORDER BY x", params), std::exception);
  EXPECT_EQ(quota->GetTransactionsMemory().first, 0U) << "a refused query left its charge behind";
}
#endif  // MG_ENTERPRISE && USE_JEMALLOC

#ifdef MG_ENTERPRISE
// A query that skips its transaction must not disturb what the session has cached. The fine-grained
// auth cache is keyed on the database and rebuilt from the accessor, so dropping it on every graph-free
// query would make the next real query pay to rebuild it.
TYPED_TEST(InterpreterTest, GraphFreeQueryLeavesTheAuthCacheWarm) {
  using State = memgraph::query::CachedFineGrainedAuth::State;
  auto &interpreter = this->default_interpreter.interpreter;
  // The cache is only populated for a named user; the fixture's default user has no name.
  interpreter.SetUser(this->default_interpreter.auth_checker.GenQueryUser("alice", {}));

  this->Interpret("MATCH (n) RETURN n");
  const auto warmed = interpreter.cached_fga_->state;
  ASSERT_NE(warmed, State::EMPTY);

  for (auto const *query : {"RETURN 1", "CALL mg.procedures() YIELD name", "UNWIND [1] AS x RETURN x"}) {
    SCOPED_TRACE(query);
    auto stream = this->Interpret(query);
    ASSERT_EQ(stream.GetSummary().count("graph_free"), 1U);
    EXPECT_EQ(interpreter.cached_fga_->state, warmed);
  }
}
#endif

#ifdef MG_ENTERPRISE
// A session whose current database was dropped out from under it has no database to run against. Both a
// graph-free query and a graph-touching one must report that, not abort the process. Only a deployment
// that can hold more than one database can drop the one a session is on.
TYPED_TEST(InterpreterTest, CypherQueryWithoutCurrentDatabaseThrows) {
  this->default_interpreter.interpreter.ResetDB();
  for (auto const *query : {"RETURN 1", "CALL mg.procedures() YIELD name", "MATCH (n) RETURN n"}) {
    SCOPED_TRACE(query);
    EXPECT_THROW(this->Interpret(query), memgraph::query::DatabaseContextRequiredException);
  }
}
#endif

// Modifier routing on the accessor-free path. The path now runs a real plan, so a per-call PROCEDURE
// MEMORY LIMIT is carried by the CallProcedure operator and honoured on it. Modifiers that would need a
// storage transaction or a graph-touching plan -- a YIELD ... WHERE, a query-level QUERY MEMORY LIMIT, or
// USING pre-query directives -- instead fall through to the normal transaction path. "graph_free"
// in the summary marks the accessor-free path; its absence marks the normal (transaction) path.
TYPED_TEST(InterpreterTest, AccessorFreePathModifierRouting) {
  {
    // A YIELD ... WHERE whose predicate reaches no graph plans a Filter, which reaches no storage
    // either, so it stays on the accessor-free path and still filters.
    SCOPED_TRACE("graph-free YIELD ... WHERE stays on the accessor-free path");
    auto unfiltered = this->Interpret("CALL mg.procedures() YIELD name");
    EXPECT_EQ(unfiltered.GetSummary().count("graph_free"), 1U);
    EXPECT_GT(unfiltered.GetResults().size(), 1U);

    auto filtered = this->Interpret("CALL mg.procedures() YIELD name WHERE name = 'mg.procedures' RETURN name");
    EXPECT_EQ(filtered.GetSummary().count("graph_free"), 1U);
    ASSERT_EQ(filtered.GetResults().size(), 1U);
    EXPECT_EQ(filtered.GetResults()[0][0].ValueString(), "mg.procedures");
  }
  {
    // A predicate that reaches the graph pulls the whole query onto the transaction path.
    SCOPED_TRACE("graph-touching YIELD ... WHERE takes the normal path");
    auto stream = this->Interpret("CALL mg.procedures() YIELD name WHERE name STARTS WITH 'mg' RETURN name");
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 0U);
    EXPECT_GT(stream.GetResults().size(), 1U);
  }
  {
    // A per-call PROCEDURE MEMORY LIMIT is carried by the CallProcedure operator and installed by its
    // cursor via thread-local tracking (no accessor needed), so the query stays on the accessor-free path
    // with the limit honoured -- not dropped, and not forced onto the transaction path. (Enforcement is
    // not asserted with a throw: the tracked-allocation size of mg.procedures relative to any small limit
    // is environment-dependent, so a throw would be flaky; the dedicated procedure-memory-limit tests
    // cover enforcement.)
    SCOPED_TRACE("per-call PROCEDURE MEMORY LIMIT stays on the accessor-free path");
    auto stream = this->Interpret("CALL mg.procedures() PROCEDURE MEMORY LIMIT 100 MB YIELD name");
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
    EXPECT_GT(stream.GetResults().size(), 1U);
  }
  {
    // A memory limit is armed on the tracker the query execution owns, so it needs no transaction.
    SCOPED_TRACE("query-level QUERY MEMORY LIMIT stays on the graph-free path");
    auto stream = this->Interpret("RETURN 1 QUERY MEMORY LIMIT 1024 MB");
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
    ASSERT_EQ(stream.GetResults().size(), 1U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), 1);
  }
  {
    SCOPED_TRACE("USING pre-query directives take the normal path");
    auto stream = this->Interpret("USING INDEX :Foo RETURN 1");
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 0U);
    ASSERT_EQ(stream.GetResults().size(), 1U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), 1);
  }
}

// The accessor-free path is gated on procedure metadata (graph_free AND no required privilege),
// not on the procedure name.
TYPED_TEST(InterpreterTest, AccessorFreePathRequiresDeclaredGraphFree) {
  for (auto const *query :
       {"CALL mg.procedures() YIELD name", "CALL mg.functions() YIELD name", "CALL mg.transformations() YIELD name"}) {
    SCOPED_TRACE(query);
    auto stream = this->Interpret(query);
    EXPECT_EQ(stream.GetSummary().count("graph_free"), 1U);
  }
}

// mg.get_module_files declares graph_free but requires MODULE_READ, so it is not accessor-free
// eligible: the fast path would invoke the callback during Prepare, before the auth check.
TYPED_TEST(InterpreterTest, AccessorFreePathExcludesPrivilegedProcedures) {
  auto stream = this->Interpret("CALL mg.get_module_files() YIELD path");
  EXPECT_EQ(stream.GetSummary().count("graph_free"), 0U);
}

// Interpreter under the experimental plan_v2 planner. plan_v2 does not cache
// plans, so a query's stripped literals and user parameters - whose values are
// known for this execution - are folded to constants during lowering. These
// tests exercise that the constant-dependent optimisations reach the runtime
// plan through the real interpreter path.
class PlannerV2InterpreterTest : public InterpreterTest<memgraph::storage::InMemoryStorage> {
 protected:
  void SetUp() override { memgraph::flags::SetExperimental(memgraph::flags::Experiments::PLANNER_V2); }

  void TearDown() override {
    memgraph::flags::SetExperimental(memgraph::flags::Experiments{});
    InterpreterTest<memgraph::storage::InMemoryStorage>::TearDown();
  }

  // Collect the plan operator names from an EXPLAIN result stream.
  static auto PlanText(ResultStreamFaker const &stream) -> std::string {
    std::string out;
    for (auto const &row : stream.GetResults()) out += row[0].ValueString() + "\n";
    return out;
  }
};

TEST_F(PlannerV2InterpreterTest, UnwindOverProvableLengthRangeElidesUnusedBinding) {
  // range(0, 100) has a provable length and x is unused, so the binding elides
  // to a CardinalityScale. The int literals reach the planner as constants
  // because plan_v2 folds the (stripped) literal parameters during lowering.
  auto stream = Interpret("EXPLAIN UNWIND range(1, 100) AS x RETURN 42;");
  auto const plan = PlanText(stream);
  // The deduced row count is carried on the operator and shown in EXPLAIN.
  EXPECT_NE(plan.find("CardinalityScale {n=100}"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("Unwind"), std::string::npos) << plan;
}

TEST_F(PlannerV2InterpreterTest, SingletonUnwindIsIdentityAndDropsTheOperator) {
  // A length-1 list scales each input row to exactly one row, so the elided
  // Unwind is identity and no operator is emitted at all.
  auto stream = Interpret("EXPLAIN UNWIND [10] AS x RETURN 1 AS r;");
  auto const plan = PlanText(stream);
  EXPECT_EQ(plan.find("CardinalityScale"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("Unwind"), std::string::npos) << plan;

  auto exec = Interpret("UNWIND [10] AS x RETURN 1;");
  EXPECT_EQ(exec.GetResults().size(), 1U);
}

TEST_F(PlannerV2InterpreterTest, EmptyUnwindProducesNoRows) {
  // A length-0 list scales every input row to zero rows, so the plan is empty:
  // an EmptyResult, never a CardinalityScale.
  auto stream = Interpret("EXPLAIN UNWIND [] AS x RETURN 1 AS r;");
  auto const plan = PlanText(stream);
  EXPECT_NE(plan.find("EmptyResult"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("CardinalityScale"), std::string::npos) << plan;

  auto exec = Interpret("UNWIND [] AS x RETURN 1;");
  EXPECT_EQ(exec.GetResults().size(), 0U);
}

TEST_F(PlannerV2InterpreterTest, UnwindOverConstantListElidesUnusedBinding) {
  // A list literal's elements are stripped to parameters, so the converter must
  // resolve them back to constants to know the list's length; with x unused the
  // binding elides to a CardinalityScale.
  auto stream = Interpret("EXPLAIN UNWIND [1, 2, 3] AS x RETURN 42;");
  auto const plan = PlanText(stream);
  EXPECT_NE(plan.find("CardinalityScale"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("Unwind"), std::string::npos) << plan;
}

TEST_F(PlannerV2InterpreterTest, ConstantListUnwindExecutesToScaledRows) {
  auto stream = Interpret("UNWIND [1, 2, 3] AS x RETURN 42;");
  ASSERT_EQ(stream.GetResults().size(), 3U);
  for (auto const &row : stream.GetResults()) {
    ASSERT_EQ(row.size(), 1U);
    EXPECT_EQ(row[0].ValueInt(), 42);
  }
}

TEST_F(PlannerV2InterpreterTest, ElidedUnwindExecutesToScaledRows) {
  // The CardinalityScale plan executes: one row per range element, each the
  // scalar 42.
  auto stream = Interpret("UNWIND range(1, 3) AS x RETURN 42;");
  ASSERT_EQ(stream.GetResults().size(), 3U);
  for (auto const &row : stream.GetResults()) {
    ASSERT_EQ(row.size(), 1U);
    EXPECT_EQ(row[0].ValueInt(), 42);
  }
}

TEST_F(PlannerV2InterpreterTest, ConcatenatedKnownListsHaveKnownLength) {
  // List concatenation of two known-length lists has a known length
  // (3 + 100 = 103), so an unused binding over it still elides to a
  // CardinalityScale.
  auto stream = Interpret("EXPLAIN UNWIND [1, 2, 3] + range(1, 100) AS x RETURN 42;");
  auto const plan = PlanText(stream);
  EXPECT_NE(plan.find("CardinalityScale"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("Unwind"), std::string::npos) << plan;

  // The known length must be exact (3 + 100), or the elided plan would scale to
  // the wrong row count.
  auto exec = Interpret("UNWIND [1, 2, 3] + range(1, 100) AS x RETURN 42;");
  EXPECT_EQ(exec.GetResults().size(), 103U);

  // The concatenation's known length survives being bound by a WITH and inlined
  // into the UNWIND.
  auto via_with = Interpret("EXPLAIN WITH [1, 2, 3] + range(1, 100) AS l UNWIND l AS x RETURN 42;");
  EXPECT_NE(PlanText(via_with).find("CardinalityScale"), std::string::npos) << PlanText(via_with);
}

TEST_F(PlannerV2InterpreterTest, ConstantFoldableListElementsAreRecognised) {
  // A list element that is a constant expression (1 + 5) folds to 6, so the
  // list is constant with a known length; concatenated with range(1, 5) the
  // total length is 3 + 5 = 8 and the unused binding elides.
  auto stream = Interpret("EXPLAIN UNWIND [1 + 5, 2, 3] + range(1, 5) AS x RETURN 42 AS answer;");
  auto const plan = PlanText(stream);
  EXPECT_NE(plan.find("CardinalityScale"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("Unwind"), std::string::npos) << plan;

  auto exec = Interpret("UNWIND [1 + 5, 2, 3] + range(1, 5) AS x RETURN 42;");
  EXPECT_EQ(exec.GetResults().size(), 8U);
}

TEST_F(PlannerV2InterpreterTest, SizeOfKnownLengthListFoldsToItsLength) {
  // size() of a known-length list folds to that length at plan time, with no
  // materialisation, so range proves its bound and the unused binding elides.
  auto stream = Interpret("EXPLAIN UNWIND range(1, size([1, 2, 3])) AS x RETURN 42;");
  auto const plan = PlanText(stream);
  EXPECT_NE(plan.find("CardinalityScale {n=3}"), std::string::npos) << plan;
  EXPECT_EQ(plan.find("Unwind"), std::string::npos) << plan;
}

TEST_F(PlannerV2InterpreterTest, ReturningBoundVariableYieldsItsValues) {
  // The bound variable is reachable both as the Unwind binder and as the RETURN
  // reference; it must reconstruct to one symbol (one frame slot) so the rows
  // carry x's values rather than reading an unpopulated slot.
  auto stream = Interpret("UNWIND [1, 2, 3] AS x RETURN x;");
  ASSERT_EQ(stream.GetResults().size(), 3U);
  EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), 1);
  EXPECT_EQ(stream.GetResults()[1][0].ValueInt(), 2);
  EXPECT_EQ(stream.GetResults()[2][0].ValueInt(), 3);
}

TEST_F(PlannerV2InterpreterTest, UserParameterRangeLengthEnablesElision) {
  // A user parameter's value is known for this execution and plan_v2 is
  // uncached, so range($lo, $hi) folds to a provable length: the unused binding
  // elides to a CardinalityScale and executes to the scaled row count.
  auto stream = Interpret(
      "EXPLAIN UNWIND range($lo, $hi) AS x RETURN 42;",
      {{"lo", memgraph::storage::ExternalPropertyValue(0)}, {"hi", memgraph::storage::ExternalPropertyValue(2)}});
  EXPECT_NE(PlanText(stream).find("CardinalityScale"), std::string::npos) << PlanText(stream);

  auto exec = Interpret(
      "UNWIND range($lo, $hi) AS x RETURN 42;",
      {{"lo", memgraph::storage::ExternalPropertyValue(0)}, {"hi", memgraph::storage::ExternalPropertyValue(2)}});
  ASSERT_EQ(exec.GetResults().size(), 3U);
  for (auto const &row : exec.GetResults()) EXPECT_EQ(row[0].ValueInt(), 42);
}

TYPED_TEST(InterpreterTest, MultiplePulls) {
  {
    auto [stream, qid] = this->Prepare("UNWIND [1,2,3,4,5] as n RETURN n");
    ASSERT_EQ(stream.GetHeader().size(), 1U);
    EXPECT_EQ(stream.GetHeader()[0], "n");
    this->Pull(&stream, 1);
    ASSERT_EQ(stream.GetSummary().count("has_more"), 1);
    ASSERT_TRUE(stream.GetSummary().at("has_more").ValueBool());
    ASSERT_EQ(stream.GetResults()[0].size(), 1U);
    ASSERT_EQ(stream.GetResults()[0][0].ValueInt(), 1);
    this->Pull(&stream, 2);
    ASSERT_EQ(stream.GetSummary().count("has_more"), 1);
    ASSERT_TRUE(stream.GetSummary().at("has_more").ValueBool());
    ASSERT_EQ(stream.GetResults().size(), 3U);
    ASSERT_EQ(stream.GetResults()[1][0].ValueInt(), 2);
    ASSERT_EQ(stream.GetResults()[2][0].ValueInt(), 3);
    this->Pull(&stream);
    ASSERT_EQ(stream.GetSummary().count("has_more"), 1);
    ASSERT_FALSE(stream.GetSummary().at("has_more").ValueBool());
    ASSERT_EQ(stream.GetResults().size(), 5U);
    ASSERT_EQ(stream.GetResults()[3][0].ValueInt(), 4);
    ASSERT_EQ(stream.GetResults()[4][0].ValueInt(), 5);
  }
}

// Run query with different ast twice to see if query executes correctly when
// ast is read from cache.
TYPED_TEST(InterpreterTest, AstCache) {
  {
    auto stream = this->Interpret("RETURN 2 + 3");
    ASSERT_EQ(stream.GetHeader().size(), 1U);
    EXPECT_EQ(stream.GetHeader()[0], "2 + 3");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    ASSERT_EQ(stream.GetResults()[0].size(), 1U);
    ASSERT_EQ(stream.GetResults()[0][0].ValueInt(), 5);
  }
  {
    // Cached ast, different literals.
    auto stream = this->Interpret("RETURN 5 + 4");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    ASSERT_EQ(stream.GetResults()[0].size(), 1U);
    ASSERT_EQ(stream.GetResults()[0][0].ValueInt(), 9);
  }
  {
    // Different ast (because of different types).
    auto stream = this->Interpret("RETURN 5.5 + 4");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    ASSERT_EQ(stream.GetResults()[0].size(), 1U);
    ASSERT_EQ(stream.GetResults()[0][0].ValueDouble(), 9.5);
  }
  {
    // Cached ast, same literals.
    auto stream = this->Interpret("RETURN 2 + 3");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    ASSERT_EQ(stream.GetResults()[0].size(), 1U);
    ASSERT_EQ(stream.GetResults()[0][0].ValueInt(), 5);
  }
  {
    // Cached ast, different literals.
    auto stream = this->Interpret("RETURN 10.5 + 1");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    ASSERT_EQ(stream.GetResults()[0].size(), 1U);
    ASSERT_EQ(stream.GetResults()[0][0].ValueDouble(), 11.5);
  }
  {
    // Cached ast, same literals, different whitespaces.
    auto stream = this->Interpret("RETURN  10.5 + 1");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    ASSERT_EQ(stream.GetResults()[0].size(), 1U);
    ASSERT_EQ(stream.GetResults()[0][0].ValueDouble(), 11.5);
  }
  {
    // Cached ast, same literals, different named header.
    auto stream = this->Interpret("RETURN  10.5+1");
    ASSERT_EQ(stream.GetHeader().size(), 1U);
    EXPECT_EQ(stream.GetHeader()[0], "10.5+1");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    ASSERT_EQ(stream.GetResults()[0].size(), 1U);
    ASSERT_EQ(stream.GetResults()[0][0].ValueDouble(), 11.5);
  }
}

// Run query with same ast multiple times with different parameters.
TYPED_TEST(InterpreterTest, Parameters) {
  {
    auto stream = this->Interpret(
        "RETURN $2 + $`a b`",
        {{"2", memgraph::storage::ExternalPropertyValue(10)}, {"a b", memgraph::storage::ExternalPropertyValue(15)}});
    ASSERT_EQ(stream.GetHeader().size(), 1U);
    EXPECT_EQ(stream.GetHeader()[0], "$2 + $`a b`");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    ASSERT_EQ(stream.GetResults()[0].size(), 1U);
    ASSERT_EQ(stream.GetResults()[0][0].ValueInt(), 25);
  }
  {
    // Not needed parameter.
    auto stream = this->Interpret("RETURN $2 + $`a b`",
                                  {{"2", memgraph::storage::ExternalPropertyValue(10)},
                                   {"a b", memgraph::storage::ExternalPropertyValue(15)},
                                   {"c", memgraph::storage::ExternalPropertyValue(10)}});
    ASSERT_EQ(stream.GetHeader().size(), 1U);
    EXPECT_EQ(stream.GetHeader()[0], "$2 + $`a b`");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    ASSERT_EQ(stream.GetResults()[0].size(), 1U);
    ASSERT_EQ(stream.GetResults()[0][0].ValueInt(), 25);
  }
  {
    // Cached ast, different parameters.
    auto stream = this->Interpret("RETURN $2 + $`a b`",
                                  {{"2", memgraph::storage::ExternalPropertyValue("da")},
                                   {"a b", memgraph::storage::ExternalPropertyValue("ne")}});
    ASSERT_EQ(stream.GetResults().size(), 1U);
    ASSERT_EQ(stream.GetResults()[0].size(), 1U);
    ASSERT_EQ(stream.GetResults()[0][0].ValueString(), "dane");
  }
  {
    // Non-primitive literal.
    auto stream = this->Interpret(
        "RETURN $2",
        {{"2",
          memgraph::storage::ExternalPropertyValue(
              std::vector<memgraph::storage::ExternalPropertyValue>{memgraph::storage::ExternalPropertyValue(5),
                                                                    memgraph::storage::ExternalPropertyValue(2),
                                                                    memgraph::storage::ExternalPropertyValue(3)})}});
    ASSERT_EQ(stream.GetResults().size(), 1U);
    ASSERT_EQ(stream.GetResults()[0].size(), 1U);
    auto result =
        memgraph::query::test_common::ToIntList(memgraph::glue::ToTypedValue(stream.GetResults()[0][0], nullptr));
    ASSERT_THAT(result, testing::ElementsAre(5, 2, 3));
  }
  {
    // Cached ast, unprovided parameter.
    ASSERT_THROW(this->Interpret("RETURN $2 + $`a b`",
                                 {{"2", memgraph::storage::ExternalPropertyValue("da")},
                                  {"ab", memgraph::storage::ExternalPropertyValue("ne")}}),
                 memgraph::query::UnprovidedParameterError);
  }
}

// With a label+property index, n.prop IN <list> unwinds the list into
// per-element index lookups. This must stay result-identical to the membership
// Filter: a node matched by a duplicated element is emitted once, a parameter
// list drives the same lookup, null and empty yield no rows, and a non-list
// scalar throws.
TYPED_TEST(InterpreterTest, PropertyInListIndexedEquivalence) {
  using EPV = memgraph::storage::ExternalPropertyValue;

  this->Interpret("CREATE INDEX ON :L(prop)");
  this->Interpret("CREATE (:L {prop: 1}), (:L {prop: 2}), (:L {prop: 3})");

  auto count = [&](const std::string &query, EPV::map_t params = {}) {
    auto stream = this->Interpret(query, params);
    return static_cast<int64_t>(stream.GetResults().size());
  };
  auto list = [](std::vector<EPV> xs) { return EPV(std::move(xs)); };

  // Duplicate list elements must not emit a matched node more than once.
  EXPECT_EQ(count("MATCH (n:L) WHERE n.prop IN [1, 1] RETURN n"), 1);
  // Whole-number doubles collapse onto their int, and the index matches both.
  EXPECT_EQ(count("MATCH (n:L) WHERE n.prop IN [1, 1.0] RETURN n"), 1);
  EXPECT_EQ(count("MATCH (n:L) WHERE n.prop IN [1, 2] RETURN n"), 2);

  // A parameter list drives the same indexed lookup.
  EXPECT_EQ(count("MATCH (n:L) WHERE n.prop IN $v RETURN n", {{"v", list({EPV(int64_t{1}), EPV(int64_t{2})})}}), 2);
  EXPECT_EQ(count("MATCH (n:L) WHERE n.prop IN $v RETURN n", {{"v", list({EPV(int64_t{1}), EPV(int64_t{1})})}}), 1);
  EXPECT_EQ(count("MATCH (n:L) WHERE n.prop IN $v RETURN n", {{"v", EPV{}}}), 0);                    // null -> 0 rows
  EXPECT_EQ(count("MATCH (n:L) WHERE n.prop IN $v RETURN n", {{"v", list({})}}), 0);                 // empty -> 0 rows
  EXPECT_EQ(count("MATCH (n:L) WHERE n.prop IN $v RETURN n", {{"v", list({EPV(int64_t{9})})}}), 0);  // no match

  // A non-list scalar parameter throws, matching the membership Filter.
  EXPECT_ANY_THROW(this->Interpret("MATCH (n:L) WHERE n.prop IN $v RETURN n", {{"v", EPV(int64_t{1})}}));
}

// With an edge-type+property index, e.prop IN <list> unwinds the list into
// per-element index lookups. Like the vertex path, this must stay
// result-identical to the membership Filter: an edge matched by a duplicated
// element is emitted once, a parameter list drives the same lookup, null and
// empty yield no rows, and a non-list scalar throws.
TYPED_TEST(InterpreterTest, EdgePropertyInListIndexedEquivalence) {
  using EPV = memgraph::storage::ExternalPropertyValue;

  // Edge-type indexes are only supported on in-memory storage.

  this->Interpret("CREATE EDGE INDEX ON :R(prop)");
  this->Interpret("CREATE ()-[:R {prop: 1}]->(), ()-[:R {prop: 2}]->(), ()-[:R {prop: 3}]->()");

  auto count = [&](const std::string &query, EPV::map_t params = {}) {
    auto stream = this->Interpret(query, params);
    return static_cast<int64_t>(stream.GetResults().size());
  };
  auto list = [](std::vector<EPV> xs) { return EPV(std::move(xs)); };

  // Duplicate list elements must not emit a matched edge more than once.
  EXPECT_EQ(count("MATCH ()-[e:R]->() WHERE e.prop IN [1, 1] RETURN e"), 1);
  // Whole-number doubles collapse onto their int, and the index matches both.
  EXPECT_EQ(count("MATCH ()-[e:R]->() WHERE e.prop IN [1, 1.0] RETURN e"), 1);
  EXPECT_EQ(count("MATCH ()-[e:R]->() WHERE e.prop IN [1, 2] RETURN e"), 2);

  // A parameter list drives the same indexed lookup.
  EXPECT_EQ(count("MATCH ()-[e:R]->() WHERE e.prop IN $v RETURN e", {{"v", list({EPV(int64_t{1}), EPV(int64_t{2})})}}),
            2);
  EXPECT_EQ(count("MATCH ()-[e:R]->() WHERE e.prop IN $v RETURN e", {{"v", list({EPV(int64_t{1}), EPV(int64_t{1})})}}),
            1);
  EXPECT_EQ(count("MATCH ()-[e:R]->() WHERE e.prop IN $v RETURN e", {{"v", EPV{}}}), 0);     // null -> 0 rows
  EXPECT_EQ(count("MATCH ()-[e:R]->() WHERE e.prop IN $v RETURN e", {{"v", list({})}}), 0);  // empty -> 0 rows
  EXPECT_EQ(count("MATCH ()-[e:R]->() WHERE e.prop IN $v RETURN e", {{"v", list({EPV(int64_t{9})})}}), 0);  // no match

  // A non-list scalar parameter throws, matching the membership Filter.
  EXPECT_ANY_THROW(this->Interpret("MATCH ()-[e:R]->() WHERE e.prop IN $v RETURN e", {{"v", EPV(int64_t{1})}}));
}

// The Unwind feeding an edge property-index scan emits edges in per-element
// order, so an ORDER BY on the indexed property must still sort rather than
// being elided as already-ordered.
TYPED_TEST(InterpreterTest, EdgePropertyInListOrderByNotElided) {
  // Edge-type indexes are only supported on in-memory storage.

  this->Interpret("CREATE EDGE INDEX ON :R(prop)");
  this->Interpret("CREATE ()-[:R {prop: 1}]->(), ()-[:R {prop: 2}]->(), ()-[:R {prop: 3}]->()");

  // Drive the scan with the values out of order; ORDER BY must re-sort.
  auto stream = this->Interpret("MATCH ()-[e:R]->() WHERE e.prop IN [3, 1, 2] RETURN e.prop AS prop ORDER BY e.prop");
  std::vector<int64_t> out;
  for (const auto &row : stream.GetResults()) out.push_back(row[0].ValueInt());
  EXPECT_THAT(out, testing::ElementsAre(1, 2, 3));
}

// `id(n) IN <list>` is lowered to Unwind(toSet(coalesce(value, []))) feeding a
// per-element ScanAllById. The optimised plan must be result-identical to the
// ScanAll + membership Filter it replaces for every input shape.
TYPED_TEST(InterpreterTest, IdInListEquivalence) {
  using EPV = memgraph::storage::ExternalPropertyValue;

  // Three vertices; capture their ids in creation order.
  std::vector<int64_t> ids;
  {
    auto stream = this->Interpret("UNWIND range(1, 3) AS i CREATE (n) RETURN id(n) AS id");
    for (const auto &row : stream.GetResults()) ids.push_back(row[0].ValueInt());
  }
  ASSERT_EQ(ids.size(), 3U);
  std::sort(ids.begin(), ids.end());
  const int64_t present = ids.front();
  const int64_t missing = ids.back() + 1000;

  auto matched_ids = [&](EPV ids_param) {
    auto stream = this->Interpret("MATCH (n) WHERE id(n) IN $ids RETURN id(n) AS id", {{"ids", std::move(ids_param)}});
    std::vector<int64_t> out;
    for (const auto &row : stream.GetResults()) out.push_back(row[0].ValueInt());
    std::sort(out.begin(), out.end());
    return out;
  };
  auto list = [](std::vector<EPV> xs) { return EPV(std::move(xs)); };
  const auto present_dbl = static_cast<double>(present);

  EXPECT_THAT(matched_ids(EPV{}), testing::IsEmpty());          // null parameter -> 0 rows
  EXPECT_THAT(matched_ids(list({})), testing::IsEmpty());       // empty list -> 0 rows
  EXPECT_THAT(matched_ids(list({EPV(present), EPV(present)})),  // duplicates -> once
              testing::ElementsAre(present));
  EXPECT_THAT(matched_ids(list({EPV(present), EPV(present_dbl)})),  // int/double dup -> once
              testing::ElementsAre(present));
  EXPECT_THAT(matched_ids(list({EPV(present), EPV{}})),  // null element dropped
              testing::ElementsAre(present));
  EXPECT_THAT(matched_ids(list({EPV(1.5), EPV(std::string("x"))})),  // no coercible id -> none
              testing::IsEmpty());
  EXPECT_THAT(matched_ids(list({EPV(present_dbl)})), testing::ElementsAre(present));  // exact-int double matches
  EXPECT_THAT(matched_ids(list({EPV(missing)})), testing::IsEmpty());                 // missing id -> 0 rows

  // A non-list scalar throws, matching the membership Filter's "IN expected a list".
  EXPECT_ANY_THROW(this->Interpret("MATCH (n) WHERE id(n) IN $ids RETURN n", {{"ids", EPV(int64_t{5})}}));
}

// The Unwind feeding the id scan emits nodes in list order, so an ORDER BY
// id(n) must still sort rather than being elided as already-ordered.
TYPED_TEST(InterpreterTest, IdInListOrderByNotElided) {
  using EPV = memgraph::storage::ExternalPropertyValue;

  std::vector<int64_t> ids;
  {
    auto stream = this->Interpret("UNWIND range(1, 4) AS i CREATE (n) RETURN id(n) AS id");
    for (const auto &row : stream.GetResults()) ids.push_back(row[0].ValueInt());
  }
  std::sort(ids.begin(), ids.end());

  // Drive the scan with the ids in descending order; ORDER BY must re-sort.
  EPV::list_t param;
  for (auto it = ids.rbegin(); it != ids.rend(); ++it) param.emplace_back(EPV(*it));
  auto stream = this->Interpret("MATCH (n) WHERE id(n) IN $ids RETURN id(n) AS id ORDER BY id(n)",
                                {{"ids", EPV(std::move(param))}});
  std::vector<int64_t> out;
  for (const auto &row : stream.GetResults()) out.push_back(row[0].ValueInt());
  EXPECT_THAT(out, testing::ElementsAreArray(ids));
}

// A user UNWIND driving a label+property equality lookup feeds the value scan
// per element, so its output follows list order, not property order. An ORDER
// BY on the property must still sort rather than being elided as
// already-ordered.
TYPED_TEST(InterpreterTest, PropertyEqualityFromUnwindOrderByNotElided) {
  this->Interpret("CREATE INDEX ON :L(prop)");
  this->Interpret("CREATE (:L {prop: 1}), (:L {prop: 2}), (:L {prop: 3})");

  auto stream =
      this->Interpret("UNWIND [3, 1, 2] AS x MATCH (n:L) WHERE n.prop = x RETURN n.prop AS prop ORDER BY n.prop");
  std::vector<int64_t> out;
  for (const auto &row : stream.GetResults()) out.push_back(row[0].ValueInt());
  EXPECT_THAT(out, testing::ElementsAre(1, 2, 3));
}

// A nested property predicate `e.a.b = x` filters on the path [a, b], which no
// single-property edge index covers. With an edge index on the outer key `a`,
// the rewriter must not reinterpret it as `e.a = x` (which would compare the
// whole map to a scalar and drop the real predicate); it must keep the filter.
TYPED_TEST(InterpreterTest, EdgeNestedPropertyFilterNotIndexMisread) {
  // Edge-type indexes are only supported on in-memory storage.

  this->Interpret("CREATE EDGE INDEX ON :T(a)");
  this->Interpret("CREATE ()-[:T {a: {b: 5}}]->(), ()-[:T {a: {b: 99}}]->()");

  auto count = [&](const std::string &query) {
    auto stream = this->Interpret(query);
    return static_cast<int64_t>(stream.GetResults().size());
  };

  EXPECT_EQ(count("MATCH ()-[e:T]->() WHERE e.a.b = 5 RETURN e"), 1);
  EXPECT_EQ(count("MATCH ()-[e:T]->() WHERE e.a.b = 99 RETURN e"), 1);
  EXPECT_EQ(count("MATCH ()-[e:T]->() WHERE e.a.b = 7 RETURN e"), 0);
}

// A composite index stores a missing property as NULL and sorts NULL first,
// but Cypher ORDER BY places NULL last. When an ORDER BY targets an unconstrained
// suffix column of the index (only the prefix is pinned), the scan's index order
// disagrees with ORDER BY on NULL placement, so the sort must not be eliminated.
// A constrained suffix column (its own filter excludes NULL) is safe to eliminate.
TYPED_TEST(InterpreterTest, CompositeIndexNullableSuffixOrderByNotElided) {
  // Composite indexes are only supported on in-memory storage.

  this->Interpret("CREATE INDEX ON :L(a, b)");
  // One row leaves b missing (stored as NULL in the index).
  this->Interpret("CREATE (:L {a: 5, b: 3}), (:L {a: 5, b: 1}), (:L {a: 5}), (:L {a: 5, b: 2})");

  // Records each row's b as an int, or -1 for NULL, preserving result order.
  auto values = [&](const std::string &query) {
    auto stream = this->Interpret(query);
    std::vector<int64_t> out;
    for (const auto &row : stream.GetResults()) {
      out.push_back(row[0].type() == memgraph::communication::bolt::Value::Type::Null ? -1 : row[0].ValueInt());
    }
    return out;
  };

  // Unconstrained suffix: NULL must sort last, not first.
  EXPECT_THAT(values("MATCH (n:L) WHERE n.a = 5 RETURN n.b AS b ORDER BY n.b"), testing::ElementsAre(1, 2, 3, -1));
  // With LIMIT the misordering would return the wrong rows entirely.
  EXPECT_THAT(values("MATCH (n:L) WHERE n.a = 5 RETURN n.b AS b ORDER BY n.b LIMIT 2"), testing::ElementsAre(1, 2));
  // A constrained suffix stays correct (and remains eligible for elimination).
  EXPECT_THAT(values("MATCH (n:L) WHERE n.a = 5 AND n.b > 0 RETURN n.b AS b ORDER BY n.b"),
              testing::ElementsAre(1, 2, 3));
}

// The DESC counterpart: a DESC composite index sorts NULL last (a full reversal
// of ASC's NULL-first), but ORDER BY ... DESC places NULL first, so the mismatch
// is symmetric and the sort must be kept for DESC too. Eliminating it (e.g. by
// gating the guard on ASC only) would return NULLs last here.
TYPED_TEST(InterpreterTest, CompositeIndexNullableSuffixDescOrderByNotElided) {
  // Composite indexes are only supported on in-memory storage.

  this->Interpret(R"(CREATE INDEX ON :L(a, b) WITH CONFIG {"order": "DESC"})");
  // One row leaves b missing (stored as NULL in the index).
  this->Interpret("CREATE (:L {a: 5, b: 3}), (:L {a: 5, b: 1}), (:L {a: 5}), (:L {a: 5, b: 2})");

  auto values = [&](const std::string &query) {
    auto stream = this->Interpret(query);
    std::vector<int64_t> out;
    for (const auto &row : stream.GetResults()) {
      out.push_back(row[0].type() == memgraph::communication::bolt::Value::Type::Null ? -1 : row[0].ValueInt());
    }
    return out;
  };

  // Unconstrained suffix, DESC: NULL must sort first, not last.
  EXPECT_THAT(values("MATCH (n:L) WHERE n.a = 5 RETURN n.b AS b ORDER BY n.b DESC"), testing::ElementsAre(-1, 3, 2, 1));
  // With LIMIT the misordering would return the wrong rows entirely.
  EXPECT_THAT(values("MATCH (n:L) WHERE n.a = 5 RETURN n.b AS b ORDER BY n.b DESC LIMIT 2"),
              testing::ElementsAre(-1, 3));
}

// `MATCH (n:L) WHERE id(n) IN $ids` selects the id scan and keeps the label as a
// residual filter, so only labelled vertices come back.
TYPED_TEST(InterpreterTest, IdInListLabelResidual) {
  using EPV = memgraph::storage::ExternalPropertyValue;

  std::vector<int64_t> labelled;
  std::vector<int64_t> all;
  {
    auto stream = this->Interpret("CREATE (a:L), (b) RETURN id(a) AS la, id(b) AS lb");
    labelled.push_back(stream.GetResults()[0][0].ValueInt());
    all.push_back(stream.GetResults()[0][0].ValueInt());
    all.push_back(stream.GetResults()[0][1].ValueInt());
  }

  EPV::list_t param;
  for (auto id : all) param.emplace_back(EPV(id));
  auto stream = this->Interpret("MATCH (n:L) WHERE id(n) IN $ids RETURN id(n) AS id", {{"ids", EPV(std::move(param))}});
  std::vector<int64_t> out;
  for (const auto &row : stream.GetResults()) out.push_back(row[0].ValueInt());
  EXPECT_THAT(out, testing::ElementsAreArray(labelled));
}

// `id(e) IN <list>` over an edge is lowered to Unwind(toSet(coalesce(value,
// []))) feeding a per-element ScanAllByEdgeId, mirroring the vertex id scan. On
// in-memory storage the optimised plan must be result-identical to the ScanAll
// + membership Filter it replaces for every input shape. On-disk storage does
// not implement edge id lookup, so IN stays consistent with `id(e) = x` there
// and surfaces the same unsupported-operation error rather than silently
// returning nothing.
TYPED_TEST(InterpreterTest, EdgeIdInListEquivalence) {
  using EPV = memgraph::storage::ExternalPropertyValue;

  // Three edges; capture their ids in creation order.
  std::vector<int64_t> ids;
  {
    auto stream = this->Interpret("UNWIND range(1, 3) AS i CREATE ()-[r:R]->() RETURN id(r) AS id");
    for (const auto &row : stream.GetResults()) ids.push_back(row[0].ValueInt());
  }
  ASSERT_EQ(ids.size(), 3U);
  std::sort(ids.begin(), ids.end());
  const int64_t present = ids.front();
  const int64_t missing = ids.back() + 1000;
  auto list = [](std::vector<EPV> xs) { return EPV(std::move(xs)); };

  auto matched_ids = [&](EPV ids_param) {
    auto stream =
        this->Interpret("MATCH ()-[e]->() WHERE id(e) IN $ids RETURN id(e) AS id", {{"ids", std::move(ids_param)}});
    std::vector<int64_t> out;
    for (const auto &row : stream.GetResults()) out.push_back(row[0].ValueInt());
    std::sort(out.begin(), out.end());
    return out;
  };
  const auto present_dbl = static_cast<double>(present);

  EXPECT_THAT(matched_ids(list({EPV(ids[0]), EPV(ids[1]), EPV(ids[2])})),  // all present -> all matched
              testing::ElementsAreArray(ids));
  EXPECT_THAT(matched_ids(EPV{}), testing::IsEmpty());          // null parameter -> 0 rows
  EXPECT_THAT(matched_ids(list({})), testing::IsEmpty());       // empty list -> 0 rows
  EXPECT_THAT(matched_ids(list({EPV(present), EPV(present)})),  // duplicates -> once
              testing::ElementsAre(present));
  EXPECT_THAT(matched_ids(list({EPV(present), EPV(present_dbl)})),  // int/double dup -> once
              testing::ElementsAre(present));
  EXPECT_THAT(matched_ids(list({EPV(present), EPV{}})),  // null element dropped
              testing::ElementsAre(present));
  EXPECT_THAT(matched_ids(list({EPV(1.5), EPV(std::string("x"))})),  // no coercible id -> none
              testing::IsEmpty());
  EXPECT_THAT(matched_ids(list({EPV(present_dbl)})), testing::ElementsAre(present));  // exact-int double matches
  EXPECT_THAT(matched_ids(list({EPV(missing)})), testing::IsEmpty());                 // missing id -> 0 rows

  // A non-list scalar throws, matching the membership Filter's "IN expected a list".
  EXPECT_ANY_THROW(this->Interpret("MATCH ()-[e]->() WHERE id(e) IN $ids RETURN e", {{"ids", EPV(int64_t{5})}}));
}

// Run CREATE/MATCH/MERGE queries with property map
TYPED_TEST(InterpreterTest, ParametersAsPropertyMap) {
  {
    memgraph::storage::ExternalPropertyValue::map_t property_map{};
    property_map["name"] = memgraph::storage::ExternalPropertyValue("name1");
    property_map["age"] = memgraph::storage::ExternalPropertyValue(25);
    auto stream = this->Interpret("CREATE (n $prop) RETURN n",
                                  {
                                      {"prop", memgraph::storage::ExternalPropertyValue(property_map)},
                                  });
    ASSERT_EQ(stream.GetHeader().size(), 1U);
    ASSERT_EQ(stream.GetHeader()[0], "n");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    ASSERT_EQ(stream.GetResults()[0].size(), 1U);
    auto result = stream.GetResults()[0][0].ValueVertex();
    EXPECT_EQ(result.properties["name"].ValueString(), "name1");
    EXPECT_EQ(result.properties["age"].ValueInt(), 25);
  }
  {
    memgraph::storage::ExternalPropertyValue::map_t property_map{};
    property_map["name"] = memgraph::storage::ExternalPropertyValue("name1");
    property_map["age"] = memgraph::storage::ExternalPropertyValue(25);
    this->Interpret("CREATE (:Person)");
    auto stream = this->Interpret("MATCH (m: Person) CREATE (n $prop) RETURN n",
                                  {
                                      {"prop", memgraph::storage::ExternalPropertyValue(property_map)},
                                  });
    ASSERT_EQ(stream.GetHeader().size(), 1U);
    ASSERT_EQ(stream.GetHeader()[0], "n");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    ASSERT_EQ(stream.GetResults()[0].size(), 1U);
    auto result = stream.GetResults()[0][0].ValueVertex();
    EXPECT_EQ(result.properties["name"].ValueString(), "name1");
    EXPECT_EQ(result.properties["age"].ValueInt(), 25);
  }
  {
    memgraph::storage::ExternalPropertyValue::map_t property_map{};
    property_map["name"] = memgraph::storage::ExternalPropertyValue("name1");
    property_map["weight"] = memgraph::storage::ExternalPropertyValue(121);
    auto stream = this->Interpret("CREATE ()-[r:TO $prop]->() RETURN r",
                                  {
                                      {"prop", memgraph::storage::ExternalPropertyValue(property_map)},
                                  });
    ASSERT_EQ(stream.GetHeader().size(), 1U);
    ASSERT_EQ(stream.GetHeader()[0], "r");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    ASSERT_EQ(stream.GetResults()[0].size(), 1U);
    auto result = stream.GetResults()[0][0].ValueEdge();
    EXPECT_EQ(result.properties["name"].ValueString(), "name1");
    EXPECT_EQ(result.properties["weight"].ValueInt(), 121);
  }
  {
    memgraph::storage::ExternalPropertyValue::map_t property_map{};
    property_map["name"] = memgraph::storage::ExternalPropertyValue("name1");
    property_map["age"] = memgraph::storage::ExternalPropertyValue(15);
    ASSERT_THROW(this->Interpret("MATCH (n $prop) RETURN n",
                                 {
                                     {"prop", memgraph::storage::ExternalPropertyValue(property_map)},
                                 }),
                 memgraph::query::SemanticException);
  }
  {
    memgraph::storage::ExternalPropertyValue::map_t property_map{};
    property_map["name"] = memgraph::storage::ExternalPropertyValue("name1");
    property_map["age"] = memgraph::storage::ExternalPropertyValue(15);
    ASSERT_THROW(this->Interpret("MERGE (n $prop) RETURN n",
                                 {
                                     {"prop", memgraph::storage::ExternalPropertyValue(property_map)},
                                 }),
                 memgraph::query::SemanticException);
  }
  {
    // A parameter states properties just as a literal map does, so giving either to a node the query has
    // already declared is the same error. Creation skips a node whose variable is bound, so accepting it would
    // drop the properties the query asked for.
    ASSERT_THROW(this->Interpret("MATCH (n) CREATE (n {name: 'name1'})-[:TO]->() RETURN n"),
                 memgraph::query::SemanticException);

    memgraph::storage::ExternalPropertyValue::map_t property_map{};
    property_map["name"] = memgraph::storage::ExternalPropertyValue("name1");
    ASSERT_THROW(this->Interpret("MATCH (n) CREATE (n $prop)-[:TO]->() RETURN n",
                                 {
                                     {"prop", memgraph::storage::ExternalPropertyValue(property_map)},
                                 }),
                 memgraph::query::SemanticException);
  }
}

TYPED_TEST(InterpreterTest, WhitespaceBetweenDollarAndParameterName) {
  auto stream = this->Interpret("RETURN $ 1", {{"1", memgraph::storage::ExternalPropertyValue(42)}});
  ASSERT_EQ(stream.GetResults().size(), 1U);
  ASSERT_EQ(stream.GetResults()[0][0].ValueInt(), 42);
}

TYPED_TEST(InterpreterTest, CurrencySymbolsAllowedInIdentifiers) {
  this->Interpret("CREATE (a:Label {i$: 3})");
  auto stream = this->Interpret("MATCH (a:Label) RETURN a.i$");
  ASSERT_EQ(stream.GetResults().size(), 1U);
  ASSERT_EQ(stream.GetResults()[0][0].ValueInt(), 3);
}

// Test bfs end to end.
TYPED_TEST(InterpreterTest, Bfs) {
  srand(0);
  auto kNumLevels = 10;
  auto kNumNodesPerLevel = 100;
  auto kNumEdgesPerNode = 100;
  auto kNumUnreachableNodes = 1000;
  auto kNumUnreachableEdges = 100'000;
  auto kResCoeff = 5;
  const auto *const kReachable = "reachable";
  const auto kId = "id";

  std::vector<std::vector<memgraph::query::VertexAccessor>> levels(kNumLevels);
  int id = 0;

  // Set up.
  {
    auto storage_dba = this->db->Access(memgraph::storage::WRITE);
    memgraph::query::DbAccessor dba(storage_dba.get());
    auto add_node = [&](int level, bool reachable) {
      auto node = dba.InsertVertex();
      MG_ASSERT(node.SetProperty(dba.NameToProperty(kId), memgraph::storage::PropertyValue(id++)).has_value());
      MG_ASSERT(
          node.SetProperty(dba.NameToProperty(kReachable), memgraph::storage::PropertyValue(reachable)).has_value());
      levels[level].push_back(node);
      return node;
    };

    auto add_edge = [&](auto &v1, auto &v2, bool reachable) {
      auto edge = dba.InsertEdge(&v1, &v2, dba.NameToEdgeType("edge"));
      MG_ASSERT(
          edge->SetProperty(dba.NameToProperty(kReachable), memgraph::storage::PropertyValue(reachable)).has_value());
    };

    // Add source node.
    add_node(0, true);

    // Add reachable nodes.
    for (int i = 1; i < kNumLevels; ++i) {
      for (int j = 0; j < kNumNodesPerLevel; ++j) {
        auto node = add_node(i, true);
        for (int k = 0; k < kNumEdgesPerNode; ++k) {
          auto &node2 = levels[i - 1][rand() % levels[i - 1].size()];
          add_edge(node2, node, true);
        }
      }
    }

    // Add unreachable nodes.
    for (int i = 0; i < kNumUnreachableNodes; ++i) {
      auto node = add_node(rand() % kNumLevels,  // Not really important.
                           false);
      for (int j = 0; j < kNumEdgesPerNode; ++j) {
        auto &level = levels[rand() % kNumLevels];
        auto &node2 = level[rand() % level.size()];
        add_edge(node2, node, true);
        add_edge(node, node2, true);
      }
    }

    // Add unreachable edges.
    for (int i = 0; i < kNumUnreachableEdges; ++i) {
      auto &level1 = levels[rand() % kNumLevels];
      auto &node1 = level1[rand() % level1.size()];
      auto &level2 = levels[rand() % kNumLevels];
      auto &node2 = level2[rand() % level2.size()];
      add_edge(node1, node2, false);
    }

    ASSERT_TRUE(dba.Commit(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto stream = this->Interpret(
      "MATCH (n {id: 0})-[r *bfs..5 (e, n | n.reachable and "
      "e.reachable)]->(m) RETURN n, r, m");

  ASSERT_EQ(stream.GetHeader().size(), 3U);
  EXPECT_EQ(stream.GetHeader()[0], "n");
  EXPECT_EQ(stream.GetHeader()[1], "r");
  EXPECT_EQ(stream.GetHeader()[2], "m");
  ASSERT_EQ(stream.GetResults().size(), kResCoeff * kNumNodesPerLevel);

  int expected_level = 1;
  int remaining_nodes_in_level = kNumNodesPerLevel;
  std::unordered_set<int64_t> matched_ids;

  for (const auto &result : stream.GetResults()) {
    const auto &begin = result[0].ValueVertex();
    const auto &edges = ToEdgeList(result[1]);
    const auto &end = result[2].ValueVertex();

    // Check that path is of expected length. Returned paths should be from
    // shorter to longer ones.
    EXPECT_EQ(edges.size(), expected_level);
    // Check that starting node is correct.
    EXPECT_EQ(edges.front().from, begin.id);
    EXPECT_EQ(begin.properties.at(kId).ValueInt(), 0);
    for (int i = 1; i < static_cast<int>(edges.size()); ++i) {
      // Check that edges form a connected path.
      EXPECT_EQ(edges[i - 1].to.AsInt(), edges[i].from.AsInt());
    }
    auto matched_id = end.properties.at(kId).ValueInt();
    EXPECT_EQ(edges.back().to, end.id);
    // Check that we didn't match that node already.
    EXPECT_TRUE(matched_ids.insert(matched_id).second);
    // Check that shortest path was found.
    EXPECT_TRUE(matched_id > kNumNodesPerLevel * (expected_level - 1) &&
                matched_id <= kNumNodesPerLevel * expected_level);
    if (!--remaining_nodes_in_level) {
      remaining_nodes_in_level = kNumNodesPerLevel;
      ++expected_level;
    }
  }
}

// Test shortest path end to end.
TYPED_TEST(InterpreterTest, ShortestPath) {
  const auto test_shortest_path = [this](const bool use_duration) {
    const auto get_weight = [use_duration](const auto value) {
      return fmt::format(fmt::runtime(use_duration ? "DURATION('PT{}S')" : "{}"), value);
    };

    this->Interpret(
        fmt::format("CREATE (n:A {{x: 1}}), (m:B {{x: 2}}), (l:C {{x: 1}}), (n)-[:r1 {{w: {} "
                    "}}]->(m)-[:r2 {{w: {}}}]->(l), (n)-[:r3 {{w: {}}}]->(l)",
                    get_weight(1),
                    get_weight(2),
                    get_weight(4)));

    auto stream = this->Interpret("MATCH (n)-[e *wshortest 5 (e, n | e.w) ]->(m) return e");

    ASSERT_EQ(stream.GetHeader().size(), 1U);
    EXPECT_EQ(stream.GetHeader()[0], "e");
    ASSERT_EQ(stream.GetResults().size(), 3U);

    std::vector<std::vector<std::string>> expected_results{{"r1"}, {"r2"}, {"r1", "r2"}};

    for (const auto &result : stream.GetResults()) {
      const auto &edges = ToEdgeList(result[0]);

      std::vector<std::string> datum;
      datum.reserve(edges.size());

      for (const auto &edge : edges) {
        datum.push_back(edge.type);
      }

      bool any_match = false;
      for (const auto &expected : expected_results) {
        if (expected == datum) {
          any_match = true;
          break;
        }
      }

      EXPECT_TRUE(any_match);
    }

    this->Interpret("MATCH (n) DETACH DELETE n");
  };

  static constexpr bool kUseNumeric{false};
  static constexpr bool kUseDuration{true};
  {
    SCOPED_TRACE("Test with numeric values");
    test_shortest_path(kUseNumeric);
  }
  {
    SCOPED_TRACE("Test with Duration values");
    test_shortest_path(kUseDuration);
  }
}

TYPED_TEST(InterpreterTest, AllShortestById) {
  auto stream_init = this->Interpret(
      "CREATE (n:A {x: 1}), (m:B {x: 2}), (l:C {x: 3}), (k:D {x: 4}), (n)-[:r1 {w: 1 "
      "}]->(m)-[:r2 {w: 2}]->(l), (n)-[:r3 {w: 4}]->(l), (k)-[:r4 {w: 3}]->(l) return id(n), id(l)");

  auto id_n = stream_init.GetResults().front()[0].ValueInt();
  auto id_l = stream_init.GetResults().front()[1].ValueInt();

  auto stream = this->Interpret(
      fmt::format("MATCH (n)-[e *allshortest 5 (e, n | e.w) ]->(l) WHERE id(n)={} AND id(l)={} return e", id_n, id_l));

  ASSERT_EQ(stream.GetHeader().size(), 1U);
  EXPECT_EQ(stream.GetHeader()[0], "e");
  ASSERT_EQ(stream.GetResults().size(), 1U);

  std::vector<std::string> expected_result = {"r1", "r2"};

  const auto &result = stream.GetResults()[0];
  const auto &edges = ToEdgeList(result[0]);

  std::vector<std::string> datum;
  datum.reserve(edges.size());

  for (const auto &edge : edges) {
    datum.push_back(edge.type);
  }

  EXPECT_TRUE(expected_result == datum);

  this->Interpret("MATCH (n) DETACH DELETE n");
}

TYPED_TEST(InterpreterTest, CreateLabelIndexInMulticommandTransaction) {
  this->Interpret("BEGIN");
  ASSERT_THROW(this->Interpret("CREATE INDEX ON :X"), memgraph::query::IndexInMulticommandTxException);
  this->Interpret("ROLLBACK");
}

TYPED_TEST(InterpreterTest, CreateLabelPropertyIndexInMulticommandTransaction) {
  this->Interpret("BEGIN");
  ASSERT_THROW(this->Interpret("CREATE INDEX ON :X(y)"), memgraph::query::IndexInMulticommandTxException);
  this->Interpret("ROLLBACK");
}

TYPED_TEST(InterpreterTest, CreateExistenceConstraintInMulticommandTransaction) {
  this->Interpret("BEGIN");
  ASSERT_THROW(this->Interpret("CREATE CONSTRAINT ON (n:A) ASSERT EXISTS (n.a)"),
               memgraph::query::ConstraintInMulticommandTxException);
  this->Interpret("ROLLBACK");
}

TYPED_TEST(InterpreterTest, CreateUniqueConstraintInMulticommandTransaction) {
  this->Interpret("BEGIN");
  ASSERT_THROW(this->Interpret("CREATE CONSTRAINT ON (n:A) ASSERT n.a, n.b IS UNIQUE"),
               memgraph::query::ConstraintInMulticommandTxException);
  this->Interpret("ROLLBACK");
}

TYPED_TEST(InterpreterTest, ShowIndexInfoInMulticommandTransaction) {
  this->Interpret("BEGIN");
  ASSERT_THROW(this->Interpret("SHOW INDEX INFO"), memgraph::query::InfoInMulticommandTxException);
  this->Interpret("ROLLBACK");
}

TYPED_TEST(InterpreterTest, ShowConstraintInfoInMulticommandTransaction) {
  this->Interpret("BEGIN");
  ASSERT_THROW(this->Interpret("SHOW CONSTRAINT INFO"), memgraph::query::InfoInMulticommandTxException);
  this->Interpret("ROLLBACK");
}

TYPED_TEST(InterpreterTest, ShowStorageInfoInMulticommandTransaction) {
  this->Interpret("BEGIN");
  ASSERT_THROW(this->Interpret("SHOW STORAGE INFO"), memgraph::query::InfoInMulticommandTxException);
  this->Interpret("ROLLBACK");
}

TYPED_TEST(InterpreterTest, ShowStorageInfoIncludesQueryTrackingFields) {
  auto stream = this->Interpret("SHOW STORAGE INFO");
  ASSERT_EQ(stream.GetHeader().size(), 2U);
  EXPECT_EQ(stream.GetHeader()[0], "storage info");
  EXPECT_EQ(stream.GetHeader()[1], "value");

  std::map<std::string, memgraph::communication::bolt::Value> values;
  for (const auto &row : stream.GetResults()) {
    ASSERT_EQ(row.size(), 2U);
    values.emplace(row[0].ValueString(), row[1]);
  }

  EXPECT_TRUE(values.contains("memory_tracked"));
  EXPECT_TRUE(values.contains("memory_limit"));
  EXPECT_TRUE(values.contains("license_memory_limit"));
  EXPECT_TRUE(values.contains("disk_usage"));
  EXPECT_TRUE(values.contains("disk_available"));
  EXPECT_TRUE(values.contains("query+graph_memory_tracked"));

  EXPECT_TRUE(values.at("memory_tracked").IsString());
  EXPECT_TRUE(values.at("disk_available").IsString());
  EXPECT_TRUE(values.at("license_memory_limit").IsString());
  EXPECT_TRUE(values.at("query+graph_memory_tracked").IsString());
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(InterpreterTest, ExistenceConstraintTest) {
  this->Interpret("CREATE CONSTRAINT ON (n:A) ASSERT EXISTS (n.a);");
  this->Interpret("CREATE (:A{a:1})");
  this->Interpret("CREATE (:A{a:2})");
  ASSERT_THROW(this->Interpret("CREATE (:A)"), memgraph::query::QueryException);
  this->Interpret("MATCH (n:A{a:2}) SET n.a=3");
  this->Interpret("CREATE (:A{a:2})");
  this->Interpret("MATCH (n:A{a:2}) DETACH DELETE n");
  this->Interpret("CREATE (n:A{a:2})");
  ASSERT_THROW(this->Interpret("CREATE CONSTRAINT ON (n:A) ASSERT EXISTS (n.b);"),
               memgraph::query::QueryRuntimeException);
}

TYPED_TEST(InterpreterTest, UniqueConstraintTest) {
  // Empty property list should result with syntax exception.
  ASSERT_THROW(this->Interpret("CREATE CONSTRAINT ON (n:A) ASSERT IS UNIQUE;"), memgraph::query::SyntaxException);
  ASSERT_THROW(this->Interpret("DROP CONSTRAINT ON (n:A) ASSERT IS UNIQUE;"), memgraph::query::SyntaxException);

  // Too large list of properties should also result with syntax exception.
  {
    std::stringstream stream;
    stream << " ON (n:A) ASSERT ";
    for (size_t i = 0; i < 33; ++i) {
      if (i > 0) stream << ", ";
      stream << "n.prop" << i;
    }
    stream << " IS UNIQUE;";
    std::string create_query = "CREATE CONSTRAINT" + stream.str();
    std::string drop_query = "DROP CONSTRAINT" + stream.str();
    ASSERT_THROW(this->Interpret(create_query), memgraph::query::SyntaxException);
    ASSERT_THROW(this->Interpret(drop_query), memgraph::query::SyntaxException);
  }

  // Providing property list with duplicates results with syntax exception.
  ASSERT_THROW(this->Interpret("CREATE CONSTRAINT ON (n:A) ASSERT n.a, n.b, n.a IS UNIQUE;"),
               memgraph::query::SyntaxException);
  ASSERT_THROW(this->Interpret("DROP CONSTRAINT ON (n:A) ASSERT n.a, n.b, n.a IS UNIQUE;"),
               memgraph::query::SyntaxException);

  // Commit of vertex should fail if a constraint is violated.
  this->Interpret("CREATE CONSTRAINT ON (n:A) ASSERT n.a, n.b IS UNIQUE;");
  this->Interpret("CREATE (:A{a:1, b:2})");
  this->Interpret("CREATE (:A{a:1, b:3})");
  ASSERT_THROW(this->Interpret("CREATE (:A{a:1, b:2})"), memgraph::query::QueryException);

  // Attempt to create a constraint should fail if it's violated.
  this->Interpret("CREATE (:A{a:1, c:2})");
  this->Interpret("CREATE (:A{a:1, c:2})");
  ASSERT_THROW(this->Interpret("CREATE CONSTRAINT ON (n:A) ASSERT n.a, n.c IS UNIQUE;"),
               memgraph::query::QueryRuntimeException);

  this->Interpret("MATCH (n:A{a:2, b:2}) SET n.a=1");
  this->Interpret("CREATE (:A{a:2})");
  this->Interpret("MATCH (n:A{a:2}) DETACH DELETE n");
  this->Interpret("CREATE (n:A{a:2})");

  // Show constraint info.
  {
    auto stream = this->Interpret("SHOW CONSTRAINT INFO");
    ASSERT_EQ(stream.GetHeader().size(), 4U);
    const auto &header = stream.GetHeader();
    ASSERT_EQ(header[0], "constraint type");
    ASSERT_EQ(header[1], "label");
    ASSERT_EQ(header[2], "properties");
    ASSERT_EQ(header[3], "data_type");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    const auto &result = stream.GetResults().front();
    ASSERT_EQ(result.size(), 4U);
    ASSERT_EQ(result[0].ValueString(), "unique");
    ASSERT_EQ(result[1].ValueString(), "A");
    const auto &properties = result[2].ValueList();
    ASSERT_EQ(properties.size(), 2U);
    ASSERT_EQ(properties[0].ValueString(), "a");
    ASSERT_EQ(properties[1].ValueString(), "b");
    ASSERT_EQ(result[3].ValueString(), "");
  }

  // Drop constraint.
  this->Interpret("DROP CONSTRAINT ON (n:A) ASSERT n.a, n.b IS UNIQUE;");
  // Removing the same constraint twice should not throw any exception.
  this->Interpret("DROP CONSTRAINT ON (n:A) ASSERT n.a, n.b IS UNIQUE;");
}

TYPED_TEST(InterpreterTest, ExplainQuery) {
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 0U);
  EXPECT_EQ(this->AstCacheSize(), 0U);
  auto stream = this->Interpret("EXPLAIN MATCH (n) RETURN *;");
  ASSERT_EQ(stream.GetHeader().size(), 1U);
  EXPECT_EQ(stream.GetHeader().front(), "QUERY PLAN");
  std::vector<std::string> expected_rows{" * Produce {n}", " * ScanAll (n)", " * Once"};
  ASSERT_EQ(stream.GetResults().size(), expected_rows.size());
  auto expected_it = expected_rows.begin();
  for (const auto &row : stream.GetResults()) {
    ASSERT_EQ(row.size(), 1U);
    EXPECT_EQ(row.front().ValueString(), *expected_it);
    ++expected_it;
  }
  // We should have a plan cache for MATCH ...
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 1U);
  // We should have AST cache for EXPLAIN ... and for inner MATCH ...
  EXPECT_EQ(this->AstCacheSize(), 2U);
  this->Interpret("MATCH (n) RETURN *;");
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 1U);
  EXPECT_EQ(this->AstCacheSize(), 2U);
}

// A cached plan whose index lives only inside a WHEN branch is dropped with the index.
TYPED_TEST(InterpreterTest, ConditionalBranchIndexDropInvalidatesCachedPlan) {
  this->Interpret("CREATE INDEX ON :L;");
  this->Interpret("CREATE (:L {k: 1}), (:L {k: 2});");
  auto const query =
      "UNWIND [1, 2] AS i CALL (i) { WHEN i = 1 THEN MATCH (n:L) RETURN count(n) AS c ELSE RETURN 0 AS c } "
      "RETURN i, c ORDER BY i;";
  auto const explain_has_label_scan = [&] {
    auto stream = this->Interpret(std::string("EXPLAIN ") + query);
    return std::ranges::any_of(stream.GetResults(), [](const auto &row) {
      return row.front().ValueString().find("ScanAllByLabel") != std::string::npos;
    });
  };
  auto const rows = [&] {
    std::vector<std::pair<int64_t, int64_t>> out;
    for (const auto &row : this->Interpret(query).GetResults()) out.emplace_back(row[0].ValueInt(), row[1].ValueInt());
    return out;
  };
  auto const expected = std::vector<std::pair<int64_t, int64_t>>{{1, 2}, {2, 0}};
  EXPECT_EQ(rows(), expected);
  EXPECT_TRUE(explain_has_label_scan());
  this->Interpret("DROP INDEX ON :L;");
  EXPECT_EQ(rows(), expected);
  EXPECT_FALSE(explain_has_label_scan());
}

TYPED_TEST(InterpreterTest, ExplainQueryMultiplePulls) {
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 0U);
  EXPECT_EQ(this->AstCacheSize(), 0U);
  auto [stream, qid] = this->Prepare("EXPLAIN MATCH (n) RETURN *;");
  ASSERT_EQ(stream.GetHeader().size(), 1U);
  EXPECT_EQ(stream.GetHeader().front(), "QUERY PLAN");
  std::vector<std::string> expected_rows{" * Produce {n}", " * ScanAll (n)", " * Once"};
  this->Pull(&stream, 1);
  ASSERT_EQ(stream.GetResults().size(), 1);
  auto expected_it = expected_rows.begin();
  ASSERT_EQ(stream.GetResults()[0].size(), 1U);
  EXPECT_EQ(stream.GetResults()[0].front().ValueString(), *expected_it);
  ++expected_it;

  this->Pull(&stream, 1);
  ASSERT_EQ(stream.GetResults().size(), 2);
  ASSERT_EQ(stream.GetResults()[1].size(), 1U);
  EXPECT_EQ(stream.GetResults()[1].front().ValueString(), *expected_it);
  ++expected_it;

  this->Pull(&stream);
  ASSERT_EQ(stream.GetResults().size(), 3);
  ASSERT_EQ(stream.GetResults()[2].size(), 1U);
  EXPECT_EQ(stream.GetResults()[2].front().ValueString(), *expected_it);
  // We should have a plan cache for MATCH ...
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 1U);
  // We should have AST cache for EXPLAIN ... and for inner MATCH ...
  EXPECT_EQ(this->AstCacheSize(), 2U);
  this->Interpret("MATCH (n) RETURN *;");
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 1U);
  EXPECT_EQ(this->AstCacheSize(), 2U);
}

TYPED_TEST(InterpreterTest, ExplainQueryInMulticommandTransaction) {
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 0U);
  EXPECT_EQ(this->AstCacheSize(), 0U);
  this->Interpret("BEGIN");
  auto stream = this->Interpret("EXPLAIN MATCH (n) RETURN *;");
  this->Interpret("COMMIT");
  ASSERT_EQ(stream.GetHeader().size(), 1U);
  EXPECT_EQ(stream.GetHeader().front(), "QUERY PLAN");
  std::vector<std::string> expected_rows{" * Produce {n}", " * ScanAll (n)", " * Once"};
  ASSERT_EQ(stream.GetResults().size(), expected_rows.size());
  auto expected_it = expected_rows.begin();
  for (const auto &row : stream.GetResults()) {
    ASSERT_EQ(row.size(), 1U);
    EXPECT_EQ(row.front().ValueString(), *expected_it);
    ++expected_it;
  }
  // We should have a plan cache for MATCH ...
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 1U);
  // We should have AST cache for EXPLAIN ... and for inner MATCH ...
  EXPECT_EQ(this->AstCacheSize(), 2U);
  this->Interpret("MATCH (n) RETURN *;");
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 1U);
  EXPECT_EQ(this->AstCacheSize(), 2U);
}

TYPED_TEST(InterpreterTest, ExplainQueryWithParams) {
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 0U);
  EXPECT_EQ(this->AstCacheSize(), 0U);
  auto stream = this->Interpret("EXPLAIN MATCH (n) WHERE n.id = $id RETURN *;",
                                {{"id", memgraph::storage::ExternalPropertyValue(42)}});
  ASSERT_EQ(stream.GetHeader().size(), 1U);
  EXPECT_EQ(stream.GetHeader().front(), "QUERY PLAN");
  std::vector<std::string> expected_rows{" * Produce {n}", " * Filter {n.id}", " * ScanAll (n)", " * Once"};
  ASSERT_EQ(stream.GetResults().size(), expected_rows.size());
  auto expected_it = expected_rows.begin();
  for (const auto &row : stream.GetResults()) {
    ASSERT_EQ(row.size(), 1U);
    EXPECT_EQ(row.front().ValueString(), *expected_it);
    ++expected_it;
  }
  // We should have a plan cache for MATCH ...
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 1U);
  // We should have AST cache for EXPLAIN ... and for inner MATCH ...
  EXPECT_EQ(this->AstCacheSize(), 2U);
  this->Interpret("MATCH (n) WHERE n.id = $id RETURN *;",
                  {{"id", memgraph::storage::ExternalPropertyValue("something else")}});
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 1U);
  EXPECT_EQ(this->AstCacheSize(), 2U);
}

TYPED_TEST(InterpreterTest, ProfileQuery) {
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 0U);
  EXPECT_EQ(this->AstCacheSize(), 0U);
  auto stream = this->Interpret("PROFILE MATCH (n) RETURN *;");
  std::vector<std::string> expected_header{"OPERATOR", "ACTUAL HITS", "RELATIVE TIME", "ABSOLUTE TIME"};
  EXPECT_EQ(stream.GetHeader(), expected_header);
  std::vector<std::string> expected_rows{"* Produce {n}", "* ScanAll (n)", "* Once"};
  ASSERT_EQ(stream.GetResults().size(), expected_rows.size());
  auto expected_it = expected_rows.begin();
  for (const auto &row : stream.GetResults()) {
    ASSERT_EQ(row.size(), 4U);
    EXPECT_EQ(row.front().ValueString(), *expected_it);
    ++expected_it;
  }
  // We should have a plan cache for MATCH ...
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 1U);
  // We should have AST cache for PROFILE ... and for inner MATCH ...
  EXPECT_EQ(this->AstCacheSize(), 2U);
  this->Interpret("MATCH (n) RETURN *;");
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 1U);
  EXPECT_EQ(this->AstCacheSize(), 2U);
}

TYPED_TEST(InterpreterTest, ProfileQueryMultiplePulls) {
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 0U);
  EXPECT_EQ(this->AstCacheSize(), 0U);
  auto [stream, qid] = this->Prepare("PROFILE MATCH (n) RETURN *;");
  std::vector<std::string> expected_header{"OPERATOR", "ACTUAL HITS", "RELATIVE TIME", "ABSOLUTE TIME"};
  EXPECT_EQ(stream.GetHeader(), expected_header);

  std::vector<std::string> expected_rows{"* Produce {n}", "* ScanAll (n)", "* Once"};
  auto expected_it = expected_rows.begin();

  this->Pull(&stream, 1);
  ASSERT_EQ(stream.GetResults().size(), 1U);
  ASSERT_EQ(stream.GetResults()[0].size(), 4U);
  ASSERT_EQ(stream.GetResults()[0][0].ValueString(), *expected_it);
  ++expected_it;

  this->Pull(&stream, 1);
  ASSERT_EQ(stream.GetResults().size(), 2U);
  ASSERT_EQ(stream.GetResults()[1].size(), 4U);
  ASSERT_EQ(stream.GetResults()[1][0].ValueString(), *expected_it);
  ++expected_it;

  this->Pull(&stream);
  ASSERT_EQ(stream.GetResults().size(), 3U);
  ASSERT_EQ(stream.GetResults()[2].size(), 4U);
  ASSERT_EQ(stream.GetResults()[2][0].ValueString(), *expected_it);

  // We should have a plan cache for MATCH ...
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 1U);
  // We should have AST cache for PROFILE ... and for inner MATCH ...
  EXPECT_EQ(this->AstCacheSize(), 2U);
  this->Interpret("MATCH (n) RETURN *;");
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 1U);
  EXPECT_EQ(this->AstCacheSize(), 2U);
}

TYPED_TEST(InterpreterTest, ProfileQueryInMulticommandTransaction) {
  this->Interpret("BEGIN");
  ASSERT_THROW(this->Interpret("PROFILE MATCH (n) RETURN *;"), memgraph::query::ProfileInMulticommandTxException);
  this->Interpret("ROLLBACK");
}

TYPED_TEST(InterpreterTest, ProfileQueryWithParams) {
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 0U);
  EXPECT_EQ(this->AstCacheSize(), 0U);
  auto stream = this->Interpret("PROFILE MATCH (n) WHERE n.id = $id RETURN *;",
                                {{"id", memgraph::storage::ExternalPropertyValue(42)}});
  std::vector<std::string> expected_header{"OPERATOR", "ACTUAL HITS", "RELATIVE TIME", "ABSOLUTE TIME"};
  EXPECT_EQ(stream.GetHeader(), expected_header);
  std::vector<std::string> expected_rows{"* Produce {n}", "* Filter {n.id}", "* ScanAll (n)", "* Once"};
  ASSERT_EQ(stream.GetResults().size(), expected_rows.size());
  auto expected_it = expected_rows.begin();
  for (const auto &row : stream.GetResults()) {
    ASSERT_EQ(row.size(), 4U);
    EXPECT_EQ(row.front().ValueString(), *expected_it);
    ++expected_it;
  }
  // We should have a plan cache for MATCH ...
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 1U);
  // We should have AST cache for PROFILE ... and for inner MATCH ...
  EXPECT_EQ(this->AstCacheSize(), 2U);
  this->Interpret("MATCH (n) WHERE n.id = $id RETURN *;",
                  {{"id", memgraph::storage::ExternalPropertyValue("something else")}});
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 1U);
  EXPECT_EQ(this->AstCacheSize(), 2U);
}

TYPED_TEST(InterpreterTest, ProfileQueryWithLiterals) {
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 0U);
  EXPECT_EQ(this->AstCacheSize(), 0U);
  auto stream = this->Interpret("PROFILE UNWIND range(1, 1000) AS x CREATE (:Node {id: x});", {});
  std::vector<std::string> expected_header{"OPERATOR", "ACTUAL HITS", "RELATIVE TIME", "ABSOLUTE TIME"};
  EXPECT_EQ(stream.GetHeader(), expected_header);
  std::vector<std::string> expected_rows{"* EmptyResult", "* CreateNode", "* Unwind", "* Once"};
  ASSERT_EQ(stream.GetResults().size(), expected_rows.size());
  auto expected_it = expected_rows.begin();
  for (const auto &row : stream.GetResults()) {
    ASSERT_EQ(row.size(), 4U);
    EXPECT_EQ(row.front().ValueString(), *expected_it);
    ++expected_it;
  }
  // We should have a plan cache for UNWIND ...
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 1U);
  // We should have AST cache for PROFILE ... and for inner UNWIND ...
  EXPECT_EQ(this->AstCacheSize(), 2U);
  this->Interpret("UNWIND range(42, 4242) AS x CREATE (:Node {id: x});", {});
  EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 1U);
  EXPECT_EQ(this->AstCacheSize(), 2U);
}

TYPED_TEST(InterpreterTest, Transactions) {
  auto &interpreter = this->default_interpreter.interpreter;
  {
    ASSERT_THROW(interpreter.CommitTransaction(), memgraph::query::ExplicitTransactionUsageException);
    ASSERT_THROW(interpreter.RollbackTransaction(), memgraph::query::ExplicitTransactionUsageException);
    interpreter.BeginTransaction();
    ASSERT_THROW(interpreter.BeginTransaction(), memgraph::query::ExplicitTransactionUsageException);
    auto [stream, qid] = this->Prepare("RETURN 2");
    ASSERT_EQ(stream.GetHeader().size(), 1U);
    EXPECT_EQ(stream.GetHeader()[0], "2");
    this->Pull(&stream, 1);
    ASSERT_EQ(stream.GetSummary().count("has_more"), 1);
    ASSERT_FALSE(stream.GetSummary().at("has_more").ValueBool());
    ASSERT_EQ(stream.GetResults()[0].size(), 1U);
    ASSERT_EQ(stream.GetResults()[0][0].ValueInt(), 2);
    interpreter.CommitTransaction();
  }
  {
    interpreter.BeginTransaction();
    auto [stream, qid] = this->Prepare("RETURN 2");
    ASSERT_EQ(stream.GetHeader().size(), 1U);
    EXPECT_EQ(stream.GetHeader()[0], "2");
    this->Pull(&stream, 1);
    ASSERT_EQ(stream.GetSummary().count("has_more"), 1);
    ASSERT_FALSE(stream.GetSummary().at("has_more").ValueBool());
    ASSERT_EQ(stream.GetResults()[0].size(), 1U);
    ASSERT_EQ(stream.GetResults()[0][0].ValueInt(), 2);
    interpreter.RollbackTransaction();
  }
}

TYPED_TEST(InterpreterTest, Qid) {
  auto &interpreter = this->default_interpreter.interpreter;
  {
    interpreter.BeginTransaction();
    auto [stream, qid] = this->Prepare("RETURN 2");
    ASSERT_TRUE(qid);
    ASSERT_THROW(this->Pull(&stream, {}, *qid + 1), memgraph::query::InvalidArgumentsException);
    interpreter.RollbackTransaction();
  }
  {
    interpreter.BeginTransaction();
    auto [stream1, qid1] = this->Prepare("UNWIND(range(1,3)) as n RETURN n");
    ASSERT_TRUE(qid1);
    ASSERT_EQ(stream1.GetHeader().size(), 1U);
    EXPECT_EQ(stream1.GetHeader()[0], "n");

    auto [stream2, qid2] = this->Prepare("UNWIND(range(4,6)) as n RETURN n");
    ASSERT_TRUE(qid2);
    ASSERT_EQ(stream2.GetHeader().size(), 1U);
    EXPECT_EQ(stream2.GetHeader()[0], "n");

    this->Pull(&stream1, 1, qid1);
    ASSERT_EQ(stream1.GetSummary().count("has_more"), 1);
    ASSERT_TRUE(stream1.GetSummary().at("has_more").ValueBool());
    ASSERT_EQ(stream1.GetResults().size(), 1U);
    ASSERT_EQ(stream1.GetResults()[0].size(), 1U);
    ASSERT_EQ(stream1.GetResults()[0][0].ValueInt(), 1);

    auto [stream3, qid3] = this->Prepare("UNWIND(range(7,9)) as n RETURN n");
    ASSERT_TRUE(qid3);
    ASSERT_EQ(stream3.GetHeader().size(), 1U);
    EXPECT_EQ(stream3.GetHeader()[0], "n");

    this->Pull(&stream2, {}, qid2);
    ASSERT_EQ(stream2.GetSummary().count("has_more"), 1);
    ASSERT_FALSE(stream2.GetSummary().at("has_more").ValueBool());
    ASSERT_EQ(stream2.GetResults().size(), 3U);
    ASSERT_EQ(stream2.GetResults()[0].size(), 1U);
    ASSERT_EQ(stream2.GetResults()[0][0].ValueInt(), 4);
    ASSERT_EQ(stream2.GetResults()[1][0].ValueInt(), 5);
    ASSERT_EQ(stream2.GetResults()[2][0].ValueInt(), 6);

    this->Pull(&stream3, 1, qid3);
    ASSERT_EQ(stream3.GetSummary().count("has_more"), 1);
    ASSERT_TRUE(stream3.GetSummary().at("has_more").ValueBool());
    ASSERT_EQ(stream3.GetResults().size(), 1U);
    ASSERT_EQ(stream3.GetResults()[0].size(), 1U);
    ASSERT_EQ(stream3.GetResults()[0][0].ValueInt(), 7);

    this->Pull(&stream1, {}, qid1);
    ASSERT_EQ(stream1.GetSummary().count("has_more"), 1);
    ASSERT_FALSE(stream1.GetSummary().at("has_more").ValueBool());
    ASSERT_EQ(stream1.GetResults().size(), 3U);
    ASSERT_EQ(stream1.GetResults()[1].size(), 1U);
    ASSERT_EQ(stream1.GetResults()[1][0].ValueInt(), 2);
    ASSERT_EQ(stream1.GetResults()[2][0].ValueInt(), 3);

    this->Pull(&stream3);
    ASSERT_EQ(stream3.GetSummary().count("has_more"), 1);
    ASSERT_FALSE(stream3.GetSummary().at("has_more").ValueBool());
    ASSERT_EQ(stream3.GetResults().size(), 3U);
    ASSERT_EQ(stream3.GetResults()[1].size(), 1U);
    ASSERT_EQ(stream3.GetResults()[1][0].ValueInt(), 8);
    ASSERT_EQ(stream3.GetResults()[2][0].ValueInt(), 9);

    interpreter.CommitTransaction();
  }
}

namespace {
// copied from utils_csv_parsing.cpp - tmp dir management and csv file writer
class TmpDirManager final {
 public:
  explicit TmpDirManager(const std::string_view directory)
      : tmp_dir_{std::filesystem::temp_directory_path() / directory} {
    CreateDir();
  }

  ~TmpDirManager() { Clear(); }

  const std::filesystem::path &Path() const { return tmp_dir_; }

 private:
  std::filesystem::path tmp_dir_;

  void CreateDir() {
    if (!std::filesystem::exists(tmp_dir_)) {
      std::filesystem::create_directory(tmp_dir_);
    }
  }

  void Clear() {
    if (!std::filesystem::exists(tmp_dir_)) return;
    std::filesystem::remove_all(tmp_dir_);
  }
};

class FileWriter {
 public:
  explicit FileWriter(const std::filesystem::path path) { stream_.open(path); }

  FileWriter(const FileWriter &) = delete;
  FileWriter &operator=(const FileWriter &) = delete;

  FileWriter(FileWriter &&) = delete;
  FileWriter &operator=(FileWriter &&) = delete;

  void Close() { stream_.close(); }

  size_t WriteLine(const std::string_view line) {
    if (!stream_.is_open()) {
      return 0;
    }

    stream_ << line << std::endl;

    // including the newline character
    return line.size() + 1;
  }

 private:
  std::ofstream stream_;
};

std::string CreateRow(const std::vector<std::string> &columns, const std::string_view delim) {
  return memgraph::utils::Join(columns, delim);
}
}  // namespace

TYPED_TEST(InterpreterTest, LoadCsvClause) {
  auto dir_manager = TmpDirManager("csv_directory");
  const auto csv_path = dir_manager.Path() / "file.csv";
  auto writer = FileWriter(csv_path);

  const std::string delimiter{"|"};

  const std::vector<std::string> header{"A", "B", "C"};
  writer.WriteLine(CreateRow(header, delimiter));

  const std::vector<std::string> good_columns_1{"a", "b", "c"};
  writer.WriteLine(CreateRow(good_columns_1, delimiter));

  const std::vector<std::string> bad_columns{"\"\"1", "2", "3"};
  writer.WriteLine(CreateRow(bad_columns, delimiter));

  const std::vector<std::string> good_columns_2{"d", "e", "f"};
  writer.WriteLine(CreateRow(good_columns_2, delimiter));

  writer.Close();

  {
    const std::string query = fmt::format(
        R"(LOAD CSV FROM "{}" WITH HEADER IGNORE BAD DELIMITER "{}" AS x RETURN x.A)", csv_path.string(), delimiter);
    auto [stream, qid] = this->Prepare(query);
    ASSERT_EQ(stream.GetHeader().size(), 1U);
    EXPECT_EQ(stream.GetHeader()[0], "x.A");

    this->Pull(&stream, 1);
    ASSERT_EQ(stream.GetSummary().count("has_more"), 1);
    ASSERT_TRUE(stream.GetSummary().at("has_more").ValueBool());
    ASSERT_EQ(stream.GetResults().size(), 1U);
    ASSERT_EQ(stream.GetResults()[0][0].ValueString(), "a");

    this->Pull(&stream, 1);
    ASSERT_EQ(stream.GetSummary().count("has_more"), 1);
    ASSERT_FALSE(stream.GetSummary().at("has_more").ValueBool());
    ASSERT_EQ(stream.GetResults().size(), 2U);
    ASSERT_EQ(stream.GetResults()[1][0].ValueString(), "d");
  }

  {
    const std::string query = fmt::format(
        R"(LOAD CSV FROM "{}" WITH HEADER IGNORE BAD DELIMITER "{}" AS x RETURN x.C)", csv_path.string(), delimiter);
    auto [stream, qid] = this->Prepare(query);
    ASSERT_EQ(stream.GetHeader().size(), 1U);
    EXPECT_EQ(stream.GetHeader()[0], "x.C");

    this->Pull(&stream);
    ASSERT_EQ(stream.GetSummary().count("has_more"), 1);
    ASSERT_FALSE(stream.GetSummary().at("has_more").ValueBool());
    ASSERT_EQ(stream.GetResults().size(), 2U);
    ASSERT_EQ(stream.GetResults()[0][0].ValueString(), "c");
    ASSERT_EQ(stream.GetResults()[1][0].ValueString(), "f");
  }
}

TYPED_TEST(InterpreterTest, CacheableQueries) {
  // Accessor-free queries are planned and executed like any Cypher query (just without opening a storage
  // transaction), so they populate both the AST cache and the plan cache -- which lets a repeated Lab ping
  // reuse its cached plan instead of re-planning.
  {
    SCOPED_TRACE("Constant RETURN is AST- and plan-cached");
    this->Interpret("RETURN 1");
    EXPECT_EQ(this->AstCacheSize(), 1U);
    EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 1U);
  }

  {
    SCOPED_TRACE("Cacheable procedure query");
    this->Interpret("CALL mg.procedures() YIELD name RETURN name");
    EXPECT_EQ(this->AstCacheSize(), 2U);
    EXPECT_EQ(this->db->plan_cache()->WithLock([&](auto &cache) { return cache.size(); }), 2U);
  }
}

TYPED_TEST(InterpreterTest, ProcedurePlanReuseAndGenerationInvalidation) {
  const std::string query = "CALL mg.procedures() YIELD name RETURN name";
  const auto key = memgraph::query::frontend::StrippedQuery{query}.stripped_query();
  auto cached_plan = [&] {
    return this->db->plan_cache()->WithLock([&](auto &cache) {
      auto entry = cache.get(key);
      return entry ? *entry : nullptr;
    });
  };

  this->Interpret(query);
  auto first = cached_plan();
  ASSERT_NE(first, nullptr);

  this->Interpret(query);
  EXPECT_EQ(cached_plan(), first);

  this->Interpret("CALL mg.load_all()");
  this->Interpret(query);
  EXPECT_NE(cached_plan(), first);
}

// A query that names no procedure and no user-defined function bakes in nothing a module reload
// can invalidate, so a reload must leave its cached plan and AST alone.
TYPED_TEST(InterpreterTest, ModuleFreePlanSurvivesModuleReload) {
  const std::string query = "MATCH (n) RETURN n";
  const auto key = memgraph::query::frontend::StrippedQuery{query}.stripped_query();
  auto cached_plan = [&] {
    return this->db->plan_cache()->WithLock([&](auto &cache) {
      auto entry = cache.get(key);
      return entry ? *entry : nullptr;
    });
  };

  this->Interpret(query);
  auto first = cached_plan();
  ASSERT_NE(first, nullptr);

  this->Interpret("CALL mg.load_all()");
  this->Interpret(query);
  EXPECT_EQ(cached_plan(), first);
}

TYPED_TEST(InterpreterTest, AllowLoadCsvConfig) {
  const auto check_load_csv_queries = [&](const bool allow_load_csv) {
    TmpDirManager directory_manager{"allow_load_csv"};
    const auto csv_path = directory_manager.Path() / "file.csv";
    auto writer = FileWriter(csv_path);
    const std::vector<std::string> data{"A", "B", "C"};
    writer.WriteLine(CreateRow(data, ","));
    writer.Close();

    const std::array<std::string, 2> queries = {
        fmt::format("LOAD CSV FROM \"{}\" WITH HEADER AS row RETURN row", csv_path.string()),
        "CREATE TRIGGER trigger ON CREATE BEFORE COMMIT EXECUTE LOAD CSV FROM 'file.csv' WITH HEADER AS row RETURN "
        "row"};

    memgraph::storage::Config config2{};

    config2.salient.name = memgraph::dbms::kDefaultDB;
    config2.durability.storage_directory = directory_manager.Path();

    memgraph::utils::Synchronized<memgraph::replication::ReplicationState, memgraph::utils::RWSpinLock> repl_state2{
        memgraph::storage::ReplicationStateRootPath(config2)};
    memgraph::utils::Gatekeeper<memgraph::dbms::Database> db_gk2(config2);
    auto db_acc_opt = db_gk2.access();
    ASSERT_TRUE(db_acc_opt) << "Failed to access db2";
    auto &db_acc = *db_acc_opt;
    ASSERT_TRUE(db_acc->GetStorageMode() == memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL)
        << "Wrong storage mode!";

    memgraph::utils::Synchronized<memgraph::replication::ReplicationState, memgraph::utils::RWSpinLock> repl_state{
        std::nullopt};
    memgraph::system::System system_state;
    memgraph::query::InterpreterContext csv_interpreter_context{{.query = {.allow_load_csv = allow_load_csv}},
                                                                nullptr,
                                                                nullptr,
                                                                nullptr,
                                                                &repl_state,
                                                                system_state,
                                                                nullptr
#ifdef MG_ENTERPRISE
                                                                ,
                                                                nullptr,
                                                                nullptr
#endif
    };
    InterpreterFaker interpreter_faker{&csv_interpreter_context, db_acc};
    for (const auto &query : queries) {
      if (allow_load_csv) {
        SCOPED_TRACE(fmt::format("'{}' should not throw because LOAD CSV is allowed", query));
        ASSERT_NO_THROW(interpreter_faker.Interpret(query));
      } else {
        SCOPED_TRACE(fmt::format("'{}' should throw becuase LOAD CSV is not allowed", query));
        ASSERT_THROW(interpreter_faker.Interpret(query), memgraph::utils::BasicException);
      }
      SCOPED_TRACE(fmt::format("Normal query should not throw (allow_load_csv: {})", allow_load_csv));
      ASSERT_NO_THROW(interpreter_faker.Interpret("RETURN 1"));
    }
  };

  check_load_csv_queries(true);
  check_load_csv_queries(false);
}

void AssertAllValuesAreZero(const memgraph::communication::bolt::map_t &map,
                            const std::vector<std::string> &exceptions) {
  for (const auto &[key, value] : map) {
    if (const auto it = std::find(exceptions.begin(), exceptions.end(), key); it != exceptions.end()) continue;
    ASSERT_EQ(value.ValueInt(), 0);
  }
}

TYPED_TEST(InterpreterTest, ExecutionStatsIsValid) {
  {
    auto [stream, qid] = this->Prepare("MATCH (n) DELETE n;");
    this->Pull(&stream);

    ASSERT_EQ(stream.GetSummary().count("stats"), 0);
  }
  {
    std::array stats_keys{"nodes-created",
                          "nodes-deleted",
                          "relationships-created",
                          "relationships-deleted",
                          "properties-set",
                          "labels-added",
                          "labels-removed"};
    auto [stream, qid] = this->Prepare("CREATE ();");
    this->Pull(&stream);

    ASSERT_EQ(stream.GetSummary().count("stats"), 1);
    ASSERT_TRUE(stream.GetSummary().at("stats").IsMap());
    auto stats = stream.GetSummary().at("stats").ValueMap();
    ASSERT_TRUE(
        std::all_of(stats_keys.begin(), stats_keys.end(), [&stats](const auto &key) { return stats.contains(key); }));
    AssertAllValuesAreZero(stats, {"nodes-created"});
  }
}

TYPED_TEST(InterpreterTest, ExecutionStatsValues) {
  {
    auto [stream, qid] = this->Prepare("CREATE (),(),(),();");

    this->Pull(&stream);
    auto stats = stream.GetSummary().at("stats").ValueMap();
    ASSERT_EQ(stats["nodes-created"].ValueInt(), 4);
    AssertAllValuesAreZero(stats, {"nodes-created"});
  }
  {
    auto [stream, qid] = this->Prepare("MATCH (n) DELETE n;");
    this->Pull(&stream);

    auto stats = stream.GetSummary().at("stats").ValueMap();
    ASSERT_EQ(stats["nodes-deleted"].ValueInt(), 4);
    AssertAllValuesAreZero(stats, {"nodes-deleted"});
  }
  {
    auto [stream, qid] = this->Prepare("CREATE (n)-[:TO]->(m), (n)-[:TO]->(m), (n)-[:TO]->(m);");
    this->Pull(&stream);

    auto stats = stream.GetSummary().at("stats").ValueMap();
    ASSERT_EQ(stats["nodes-created"].ValueInt(), 2);
    ASSERT_EQ(stats["relationships-created"].ValueInt(), 3);
    AssertAllValuesAreZero(stats, {"nodes-created", "relationships-created"});
  }
  {
    auto [stream, qid] = this->Prepare("MATCH (n) DETACH DELETE n;");
    this->Pull(&stream);

    auto stats = stream.GetSummary().at("stats").ValueMap();
    ASSERT_EQ(stats["nodes-deleted"].ValueInt(), 2);
    ASSERT_EQ(stats["relationships-deleted"].ValueInt(), 3);
    AssertAllValuesAreZero(stats, {"nodes-deleted", "relationships-deleted"});
  }
  {
    auto [stream, qid] = this->Prepare("CREATE (n)-[:TO]->(m);");
    this->Pull(&stream);

    auto stats = stream.GetSummary().at("stats").ValueMap();
    ASSERT_EQ(stats["nodes-created"].ValueInt(), 2);
    ASSERT_EQ(stats["relationships-created"].ValueInt(), 1);
    AssertAllValuesAreZero(stats, {"nodes-created", "relationships-created"});
  }
  {
    auto [stream, qid] = this->Prepare("MATCH (n)-[r]->(m) DELETE r;");
    this->Pull(&stream);

    auto stats = stream.GetSummary().at("stats").ValueMap();
    ASSERT_EQ(stats["relationships-deleted"].ValueInt(), 1);
    AssertAllValuesAreZero(stats, {"nodes-deleted", "relationships-deleted"});
  }
  {
    auto [stream, qid] = this->Prepare("MATCH (n) DELETE n;");
    this->Pull(&stream);

    auto stats = stream.GetSummary().at("stats").ValueMap();
    ASSERT_EQ(stats["nodes-deleted"].ValueInt(), 2);
    AssertAllValuesAreZero(stats, {"nodes-deleted", ""});
  }
  {
    auto [stream, qid] = this->Prepare("CREATE (:L1:L2:L3), (:L1), (:L1), (:L2);");
    this->Pull(&stream);

    auto stats = stream.GetSummary().at("stats").ValueMap();
    ASSERT_EQ(stats["nodes-created"].ValueInt(), 4);
    ASSERT_EQ(stats["labels-added"].ValueInt(), 6);
    AssertAllValuesAreZero(stats, {"nodes-created", "labels-added"});
  }
  {
    auto [stream, qid] = this->Prepare("MATCH (n:L1) SET n.name='test';");
    this->Pull(&stream);

    auto stats = stream.GetSummary().at("stats").ValueMap();
    ASSERT_EQ(stats["properties-set"].ValueInt(), 3);
    AssertAllValuesAreZero(stats, {"properties-set"});
  }
}

// A name a node already carries adds no label, so it is not counted. A dynamic list is the only way to
// name one twice: the static spelling `:X:X` is folded before the count is reached.
TYPED_TEST(InterpreterTest, ExecutionStatsCountsALabelOnlyOnceItIsAdded) {
  {
    auto [stream, qid] = this->Prepare("CREATE (n:$(['X', 'X']));");
    this->Pull(&stream);

    auto stats = stream.GetSummary().at("stats").ValueMap();
    ASSERT_EQ(stats["nodes-created"].ValueInt(), 1);
    ASSERT_EQ(stats["labels-added"].ValueInt(), 1);
    AssertAllValuesAreZero(stats, {"nodes-created", "labels-added"});
  }
  {
    auto [stream, qid] = this->Prepare("CREATE (n:Y:$(['Y', 'Z']));");
    this->Pull(&stream);

    auto stats = stream.GetSummary().at("stats").ValueMap();
    ASSERT_EQ(stats["labels-added"].ValueInt(), 2);
  }
  {
    auto [stream, qid] = this->Prepare("CREATE (n:$(['A', 'B']));");
    this->Pull(&stream);

    auto stats = stream.GetSummary().at("stats").ValueMap();
    ASSERT_EQ(stats["labels-added"].ValueInt(), 2);
  }
  {
    // MERGE's create branch counts on the same terms.
    auto [stream, qid] = this->Prepare("MERGE (n:$(['M', 'M']));");
    this->Pull(&stream);

    auto stats = stream.GetSummary().at("stats").ValueMap();
    ASSERT_EQ(stats["nodes-created"].ValueInt(), 1);
    ASSERT_EQ(stats["labels-added"].ValueInt(), 1);
    AssertAllValuesAreZero(stats, {"nodes-created", "labels-added"});
  }
}

// A label named by a property lookup requires every name it yields, so it is a plain conjunct and writes
// beside a static label. A write refuses anything that is not a conjunction.
TYPED_TEST(InterpreterTest, PropertyLookupLabelWritesAsAConjunct) {
  this->Interpret("CREATE (:Src {l: 'Written'})");
  this->Interpret("MATCH (m:Src) CREATE (:Static:m.l)");
  auto stream = this->Interpret("MATCH (n:Static) RETURN labels(n) AS l ORDER BY l");
  ASSERT_EQ(stream.GetResults().size(), 1U);
  auto const &labels = stream.GetResults()[0][0].ValueList();
  ASSERT_EQ(labels.size(), 2U);
  EXPECT_EQ(labels[0].ValueString(), "Static");
  EXPECT_EQ(labels[1].ValueString(), "Written");
}

// SET reports an added label on the same terms CREATE does: a name the node already carries adds nothing.
TYPED_TEST(InterpreterTest, ExecutionStatsCountsALabelSetAdds) {
  this->Interpret("CREATE (:A)");
  {
    auto [stream, qid] = this->Prepare("MATCH (n:A) SET n:Added:AlsoAdded;");
    this->Pull(&stream);

    auto stats = stream.GetSummary().at("stats").ValueMap();
    EXPECT_EQ(stats["labels-added"].ValueInt(), 2);
  }
  {
    // Already carried, so nothing is added and the summary carries no stats at all.
    auto [stream, qid] = this->Prepare("MATCH (n:A) SET n:Added;");
    this->Pull(&stream);

    EXPECT_EQ(stream.GetSummary().count("stats"), 0);
  }
}

// A label the node does not carry is removed by nobody, so it is not counted. The static spelling reaches this
// with a name no node carries; a dynamic list reaches it with a name written twice.
TYPED_TEST(InterpreterTest, ExecutionStatsCountsALabelOnlyOnceItIsRemoved) {
  this->Interpret("CREATE (:A:B)");
  {
    // Counting nothing leaves every counter at zero, and the summary carries no stats at all.
    auto [stream, qid] = this->Prepare("MATCH (n:A) REMOVE n:NeverStored;");
    this->Pull(&stream);

    EXPECT_EQ(stream.GetSummary().count("stats"), 0);
  }
  {
    auto [stream, qid] = this->Prepare("MATCH (n:A) REMOVE n:$(['A', 'A']);");
    this->Pull(&stream);

    auto stats = stream.GetSummary().at("stats").ValueMap();
    EXPECT_EQ(stats["labels-removed"].ValueInt(), 1);
  }
  {
    auto [stream, qid] = this->Prepare("MATCH (n:B) REMOVE n:B;");
    this->Pull(&stream);

    auto stats = stream.GetSummary().at("stats").ValueMap();
    EXPECT_EQ(stats["labels-removed"].ValueInt(), 1);
  }
}

#if defined(MG_ENTERPRISE) && USE_JEMALLOC
TYPED_TEST(InterpreterTest, UserTransactionMemoryLimitWithoutExplicitQueryLimitIsEnforced) {
  memgraph::utils::MemoryTracker::OutOfMemoryExceptionEnabler oom_enabler;
  memgraph::license::global_license_checker.EnableTesting();

  auto user_resource = std::make_shared<memgraph::utils::UserResources>();
  user_resource->SetTransactionsMemoryLimit(1);
  this->default_interpreter.interpreter.SetUser(
      this->default_interpreter.auth_checker.GenQueryUser(std::optional<std::string>{"user1"}, {}), user_resource);

  ASSERT_THROW(this->Interpret("UNWIND range(1, 1000) AS i RETURN collect(i)"), memgraph::utils::BasicException);
  EXPECT_EQ(user_resource->GetTransactionsMemory().first, 0);
}
#endif  // MG_ENTERPRISE && USE_JEMALLOC

TYPED_TEST(InterpreterTest, ExecutionStatsValuesPropertiesSet) {
  {
    auto [stream, qid] = this->Prepare(
        "CREATE (u:Employee {Uid: 'EMP_AAAAA', FirstName: 'Bong', LastName: 'Revilla'}) RETURN u.name AS name;");
    this->Pull(&stream);
  }
  {
    auto [stream, qid] = this->Prepare(
        "MATCH (node:Employee) WHERE node.Uid='EMP_AAAAA' SET node={FirstName: 'James', LastName: 'Revilla', Uid: "
        "'EMP_AAAAA', CreatedOn: 'null', CreatedBy: 'null', LastModifiedOn: '1698226931701', LastModifiedBy: 'null', "
        "Description: 'null'};");
    this->Pull(&stream);
    auto stats = stream.GetSummary().at("stats").ValueMap();
    auto key = memgraph::query::ExecutionStatsKeyToString(memgraph::query::ExecutionStats::Key::UPDATED_PROPERTIES);
    ASSERT_EQ(stats[key].ValueInt(), 8);
  }
}

#ifdef MG_ENTERPRISE
TYPED_TEST(InterpreterTest, DenyDatabaseFromWarnsItIsDeprecated) {
  memgraph::license::global_license_checker.EnableTesting();
  AuthQueryHandlerFixture auth{this->data_directory / "auth"};
  this->interpreter_context.auth = &auth.handler;
  this->default_interpreter.Interpret("CREATE USER alice");

  using CodeAndSeverity = std::pair<std::string, std::string>;
  auto const notifications = [this](std::string const &query) {
    auto [stream, qid] = this->Prepare(query);
    this->Pull(&stream);
    std::vector<CodeAndSeverity> result;
    if (stream.GetSummary().contains("notifications")) {
      for (auto const &notification : stream.GetSummary().at("notifications").ValueList()) {
        auto const &map = notification.ValueMap();
        result.emplace_back(map.at("code").ValueString(), map.at("severity").ValueString());
      }
    }
    return result;
  };

  EXPECT_EQ(notifications("DENY DATABASE * FROM alice"),
            (std::vector<CodeAndSeverity>{{"DeprecatedQuery", "WARNING"}}));
  EXPECT_TRUE(notifications("DENY DATABASE * TO alice").empty());
}
#endif

TYPED_TEST(InterpreterTest, NotificationsValidStructure) {
  {
    auto [stream, qid] = this->Prepare("MATCH (n) DELETE n;");
    this->Pull(&stream);

    ASSERT_EQ(stream.GetSummary().count("notifications"), 0);
  }
  {
    auto [stream, qid] = this->Prepare("CREATE INDEX ON :Person(id);");
    this->Pull(&stream);

    // Assert notifications list
    ASSERT_EQ(stream.GetSummary().count("notifications"), 1);
    ASSERT_TRUE(stream.GetSummary().at("notifications").IsList());
    auto notifications = stream.GetSummary().at("notifications").ValueList();

    // Assert one notification structure
    ASSERT_EQ(notifications.size(), 1);
    ASSERT_TRUE(notifications[0].IsMap());
    auto notification = notifications[0].ValueMap();
    ASSERT_TRUE(notification.contains("severity"));
    ASSERT_TRUE(notification.contains("code"));
    ASSERT_TRUE(notification.contains("title"));
    ASSERT_TRUE(notification.contains("description"));
    ASSERT_TRUE(notification["severity"].IsString());
    ASSERT_TRUE(notification["code"].IsString());
    ASSERT_TRUE(notification["title"].IsString());
    ASSERT_TRUE(notification["description"].IsString());
  }
}

TYPED_TEST(InterpreterTest, IndexInfoNotifications) {
  {
    auto [stream, qid] = this->Prepare("CREATE INDEX ON :Person;");
    this->Pull(&stream);

    ASSERT_EQ(stream.GetSummary().count("notifications"), 1);
    auto notifications = stream.GetSummary().at("notifications").ValueList();

    auto notification = notifications[0].ValueMap();
    ASSERT_EQ(notification["severity"].ValueString(), "INFO");
    ASSERT_EQ(notification["code"].ValueString(), "CreateIndex");
    ASSERT_EQ(notification["title"].ValueString(), "Created index on label Person on properties .");
    ASSERT_EQ(notification["description"].ValueString(), "");
  }
  {
    auto [stream, qid] = this->Prepare("CREATE INDEX ON :Person(id);");
    this->Pull(&stream);

    ASSERT_EQ(stream.GetSummary().count("notifications"), 1);
    auto notifications = stream.GetSummary().at("notifications").ValueList();

    auto notification = notifications[0].ValueMap();
    ASSERT_EQ(notification["severity"].ValueString(), "INFO");
    ASSERT_EQ(notification["code"].ValueString(), "CreateIndex");
    ASSERT_EQ(notification["title"].ValueString(), "Created index on label Person on properties id.");
    ASSERT_EQ(notification["description"].ValueString(), "");
  }
  {
    auto [stream, qid] = this->Prepare("CREATE INDEX ON :Person(id);");
    this->Pull(&stream);

    ASSERT_EQ(stream.GetSummary().count("notifications"), 1);
    auto notifications = stream.GetSummary().at("notifications").ValueList();

    auto notification = notifications[0].ValueMap();
    ASSERT_EQ(notification["severity"].ValueString(), "INFO");
    ASSERT_EQ(notification["code"].ValueString(), "IndexAlreadyExists");
    ASSERT_EQ(notification["title"].ValueString(), "Index on label Person on properties id already exists.");
    ASSERT_EQ(notification["description"].ValueString(), "");
  }
  {
    auto [stream, qid] = this->Prepare("DROP INDEX ON :Person(id);");
    this->Pull(&stream);

    ASSERT_EQ(stream.GetSummary().count("notifications"), 1);
    auto notifications = stream.GetSummary().at("notifications").ValueList();

    auto notification = notifications[0].ValueMap();
    ASSERT_EQ(notification["severity"].ValueString(), "INFO");
    ASSERT_EQ(notification["code"].ValueString(), "DropIndex");
    ASSERT_EQ(notification["title"].ValueString(), "Dropped index on label Person on properties id.");
    ASSERT_EQ(notification["description"].ValueString(), "");
  }
  {
    auto [stream, qid] = this->Prepare("DROP INDEX ON :Person(id);");
    this->Pull(&stream);

    ASSERT_EQ(stream.GetSummary().count("notifications"), 1);
    auto notifications = stream.GetSummary().at("notifications").ValueList();

    auto notification = notifications[0].ValueMap();
    ASSERT_EQ(notification["severity"].ValueString(), "INFO");
    ASSERT_EQ(notification["code"].ValueString(), "IndexDoesNotExist");
    ASSERT_EQ(notification["title"].ValueString(), "Index on label Person on properties id doesn't exist.");
    ASSERT_EQ(notification["description"].ValueString(), "");
  }
}

TYPED_TEST(InterpreterTest, ConstraintUniqueInfoNotifications) {
  {
    auto [stream, qid] = this->Prepare("CREATE CONSTRAINT ON (n:Person) ASSERT n.email, n.id IS UNIQUE;");
    this->Pull(&stream);

    ASSERT_EQ(stream.GetSummary().count("notifications"), 1);
    auto notifications = stream.GetSummary().at("notifications").ValueList();

    auto notification = notifications[0].ValueMap();
    ASSERT_EQ(notification["severity"].ValueString(), "INFO");
    ASSERT_EQ(notification["code"].ValueString(), "CreateConstraint");
    ASSERT_EQ(notification["title"].ValueString(),
              "Created UNIQUE constraint on label Person on properties email, id.");
    ASSERT_EQ(notification["description"].ValueString(), "");
  }
  {
    auto [stream, qid] = this->Prepare("CREATE CONSTRAINT ON (n:Person) ASSERT n.email, n.id IS UNIQUE;");
    this->Pull(&stream);

    ASSERT_EQ(stream.GetSummary().count("notifications"), 1);
    auto notifications = stream.GetSummary().at("notifications").ValueList();

    auto notification = notifications[0].ValueMap();
    ASSERT_EQ(notification["severity"].ValueString(), "INFO");
    ASSERT_EQ(notification["code"].ValueString(), "ConstraintAlreadyExists");
    ASSERT_EQ(notification["title"].ValueString(),
              "Constraint UNIQUE on label Person on properties email, id already exists.");
    ASSERT_EQ(notification["description"].ValueString(), "");
  }
  {
    auto [stream, qid] = this->Prepare("DROP CONSTRAINT ON (n:Person) ASSERT n.email, n.id IS UNIQUE;");
    this->Pull(&stream);

    ASSERT_EQ(stream.GetSummary().count("notifications"), 1);
    auto notifications = stream.GetSummary().at("notifications").ValueList();

    auto notification = notifications[0].ValueMap();
    ASSERT_EQ(notification["severity"].ValueString(), "INFO");
    ASSERT_EQ(notification["code"].ValueString(), "DropConstraint");
    ASSERT_EQ(notification["title"].ValueString(),
              "Dropped UNIQUE constraint on label Person on properties email, id.");
    ASSERT_EQ(notification["description"].ValueString(), "");
  }
  {
    auto [stream, qid] = this->Prepare("DROP CONSTRAINT ON (n:Person) ASSERT n.email, n.id IS UNIQUE;");
    this->Pull(&stream);

    ASSERT_EQ(stream.GetSummary().count("notifications"), 1);
    auto notifications = stream.GetSummary().at("notifications").ValueList();

    auto notification = notifications[0].ValueMap();
    ASSERT_EQ(notification["severity"].ValueString(), "INFO");
    ASSERT_EQ(notification["code"].ValueString(), "ConstraintDoesNotExist");
    ASSERT_EQ(notification["title"].ValueString(),
              "Constraint UNIQUE on label Person on properties email, id doesn't exist.");
    ASSERT_EQ(notification["description"].ValueString(), "");
  }
}

TYPED_TEST(InterpreterTest, ConstraintExistsInfoNotifications) {
  {
    auto [stream, qid] = this->Prepare("CREATE CONSTRAINT ON (n:L1) ASSERT EXISTS (n.name);");
    this->Pull(&stream);

    ASSERT_EQ(stream.GetSummary().count("notifications"), 1);
    auto notifications = stream.GetSummary().at("notifications").ValueList();

    auto notification = notifications[0].ValueMap();
    ASSERT_EQ(notification["severity"].ValueString(), "INFO");
    ASSERT_EQ(notification["code"].ValueString(), "CreateConstraint");
    ASSERT_EQ(notification["title"].ValueString(), "Created EXISTS constraint on label L1 on properties name.");
    ASSERT_EQ(notification["description"].ValueString(), "");
  }
  {
    auto [stream, qid] = this->Prepare("CREATE CONSTRAINT ON (n:L1) ASSERT EXISTS (n.name);");
    this->Pull(&stream);

    ASSERT_EQ(stream.GetSummary().count("notifications"), 1);
    auto notifications = stream.GetSummary().at("notifications").ValueList();

    auto notification = notifications[0].ValueMap();
    ASSERT_EQ(notification["severity"].ValueString(), "INFO");
    ASSERT_EQ(notification["code"].ValueString(), "ConstraintAlreadyExists");
    ASSERT_EQ(notification["title"].ValueString(), "Constraint EXISTS on label L1 on properties name already exists.");
    ASSERT_EQ(notification["description"].ValueString(), "");
  }
  {
    auto [stream, qid] = this->Prepare("DROP CONSTRAINT ON (n:L1) ASSERT EXISTS (n.name);");
    this->Pull(&stream);

    ASSERT_EQ(stream.GetSummary().count("notifications"), 1);
    auto notifications = stream.GetSummary().at("notifications").ValueList();

    auto notification = notifications[0].ValueMap();
    ASSERT_EQ(notification["severity"].ValueString(), "INFO");
    ASSERT_EQ(notification["code"].ValueString(), "DropConstraint");
    ASSERT_EQ(notification["title"].ValueString(), "Dropped EXISTS constraint on label L1 on properties name.");
    ASSERT_EQ(notification["description"].ValueString(), "");
  }
  {
    auto [stream, qid] = this->Prepare("DROP CONSTRAINT ON (n:L1) ASSERT EXISTS (n.name);");
    this->Pull(&stream);

    ASSERT_EQ(stream.GetSummary().count("notifications"), 1);
    auto notifications = stream.GetSummary().at("notifications").ValueList();

    auto notification = notifications[0].ValueMap();
    ASSERT_EQ(notification["severity"].ValueString(), "INFO");
    ASSERT_EQ(notification["code"].ValueString(), "ConstraintDoesNotExist");
    ASSERT_EQ(notification["title"].ValueString(), "Constraint EXISTS on label L1 on properties name doesn't exist.");
    ASSERT_EQ(notification["description"].ValueString(), "");
  }
}

TYPED_TEST(InterpreterTest, TriggerInfoNotifications) {
  {
    auto [stream, qid] = this->Prepare(
        "CREATE TRIGGER bestTriggerEver ON  CREATE AFTER COMMIT EXECUTE "
        "CREATE ();");
    this->Pull(&stream);

    ASSERT_EQ(stream.GetSummary().count("notifications"), 1);
    auto notifications = stream.GetSummary().at("notifications").ValueList();

    auto notification = notifications[0].ValueMap();
    ASSERT_EQ(notification["severity"].ValueString(), "INFO");
    ASSERT_EQ(notification["code"].ValueString(), "CreateTrigger");
    ASSERT_EQ(notification["title"].ValueString(), "Created trigger bestTriggerEver.");
    ASSERT_EQ(notification["description"].ValueString(), "");
  }
  {
    auto [stream, qid] = this->Prepare("DROP TRIGGER bestTriggerEver;");
    this->Pull(&stream);

    ASSERT_EQ(stream.GetSummary().count("notifications"), 1);
    auto notifications = stream.GetSummary().at("notifications").ValueList();

    auto notification = notifications[0].ValueMap();
    ASSERT_EQ(notification["severity"].ValueString(), "INFO");
    ASSERT_EQ(notification["code"].ValueString(), "DropTrigger");
    ASSERT_EQ(notification["title"].ValueString(), "Dropped trigger bestTriggerEver.");
    ASSERT_EQ(notification["description"].ValueString(), "");
  }
}

TYPED_TEST(InterpreterTest, LoadCsvClauseNotification) {
  auto dir_manager = TmpDirManager("csv_directory");
  const auto csv_path = dir_manager.Path() / "file.csv";
  auto writer = FileWriter(csv_path);

  const std::string delimiter{"|"};

  const std::vector<std::string> header{"A", "B", "C"};
  writer.WriteLine(CreateRow(header, delimiter));

  const std::vector<std::string> good_columns_1{"a", "b", "c"};
  writer.WriteLine(CreateRow(good_columns_1, delimiter));

  writer.Close();

  const std::string query = fmt::format(
      R"(LOAD CSV FROM "{}" WITH HEADER IGNORE BAD DELIMITER "{}" AS x RETURN x;)", csv_path.string(), delimiter);
  auto [stream, qid] = this->Prepare(query);
  this->Pull(&stream);

  ASSERT_EQ(stream.GetSummary().count("notifications"), 1);
  auto notifications = stream.GetSummary().at("notifications").ValueList();

  auto notification = notifications[0].ValueMap();
  ASSERT_EQ(notification["severity"].ValueString(), "INFO");
  ASSERT_EQ(notification["code"].ValueString(), "LoadCSVTip");
  ASSERT_EQ(notification["title"].ValueString(),
            "It's important to note that the parser parses the values as strings. It's up to the user to "
            "convert the parsed row values to the appropriate type. This can be done using the built-in "
            "conversion functions such as ToInteger, ToFloat, ToBoolean etc.");
  ASSERT_EQ(notification["description"].ValueString(), "");
}

// Accessor-free fast-path shapes (constant RETURN / builtin mg.* introspection) are Lab's health-check
// pings, so both PrepareConstantReturnQuery and PrepareBuiltinIntrospectionQuery mark them HIGH
// (interpreter.cpp) -- a normal Cypher query that opens an accessor stays LOW.
TYPED_TEST(InterpreterTest, ConstantReturnQueryPriorityIsHigh) {
  auto [stream, qid] = this->Prepare("RETURN 1");
  EXPECT_EQ(this->default_interpreter.interpreter.GetQueryPriority(qid), memgraph::utils::Priority::HIGH);
}

TYPED_TEST(InterpreterTest, ConstantExpressionReturnQueryPriorityIsHigh) {
  auto [stream, qid] = this->Prepare("RETURN 1+1");
  EXPECT_EQ(this->default_interpreter.interpreter.GetQueryPriority(qid), memgraph::utils::Priority::HIGH);
}

TYPED_TEST(InterpreterTest, BuiltinIntrospectionQueryPriorityIsHigh) {
  auto [stream, qid] = this->Prepare("CALL mg.procedures() YIELD *");
  EXPECT_EQ(this->default_interpreter.interpreter.GetQueryPriority(qid), memgraph::utils::Priority::HIGH);
}

TYPED_TEST(InterpreterTest, NonAccessorFreeCypherQueryPriorityIsLow) {
  auto [stream, qid] = this->Prepare("MATCH (n) RETURN n");
  EXPECT_EQ(this->default_interpreter.interpreter.GetQueryPriority(qid), memgraph::utils::Priority::LOW);
}

TYPED_TEST(InterpreterTest, BeginIsLow) {
  auto [stream, qid] = this->Prepare("BEGIN");
  EXPECT_EQ(this->default_interpreter.interpreter.GetQueryPriority(qid), memgraph::utils::Priority::LOW);
}

TYPED_TEST(InterpreterTest, CommitIsLow) {
  auto [stream, qid] = this->Prepare("COMMIT");
  EXPECT_EQ(this->default_interpreter.interpreter.GetQueryPriority(qid), memgraph::utils::Priority::LOW);
}

// SessionHL::ApproximateQueryPriority routes an explicit COMMIT to HIGH only when the active transaction
// has no pending writes (empty deltas), because only then is the COMMIT a near-noop (no
// engine_lock/WAL/replication). The routing's sole discriminator is Interpreter::IsCurrentTransactionEmpty()
// -- the SessionHL glue itself is a Bolt session (covered by e2e), so assert the predicate that drives it.
// (CommitIsLow above exercises the unrelated GetQueryPriority path, which stores LOW on the prepared COMMIT.)
TYPED_TEST(InterpreterTest, EmptyTransactionRoutesCommitHigh) {
  auto &interpreter = this->default_interpreter.interpreter;
  // No active transaction -> nothing to promote.
  EXPECT_FALSE(interpreter.IsCurrentTransactionEmpty());

  interpreter.BeginTransaction(memgraph::query::QueryExtras{.is_read = true});
  EXPECT_TRUE(interpreter.IsCurrentTransactionEmpty());  // no writes -> COMMIT routed HIGH
  interpreter.RollbackTransaction();

  // Cleared once the transaction ends.
  EXPECT_FALSE(interpreter.IsCurrentTransactionEmpty());
}

// The signal is deltas, not the declared read/write mode: a write-capable transaction that actually
// wrote has deltas, so its COMMIT is not a noop and stays LOW. (A write-capable transaction that only
// read would have empty deltas and route HIGH -- the case the plain read/write mode flag would miss.)
TYPED_TEST(InterpreterTest, TransactionWithWritesKeepsCommitLow) {
  auto &interpreter = this->default_interpreter.interpreter;
  interpreter.BeginTransaction(memgraph::query::QueryExtras{.is_read = false});
  auto [stream, qid] = this->Prepare("CREATE (:Node)");
  this->Pull(&stream);
  EXPECT_FALSE(interpreter.IsCurrentTransactionEmpty());  // wrote deltas -> COMMIT stays LOW
  interpreter.RollbackTransaction();
}

TYPED_TEST(InterpreterTest, CreateIndexQueryPriorityIsLow) {
  auto [stream, qid] = this->Prepare("CREATE INDEX ON :Person(id)");
  EXPECT_EQ(this->default_interpreter.interpreter.GetQueryPriority(qid), memgraph::utils::Priority::LOW);
}

TYPED_TEST(InterpreterTest, ShowVersionQueryPriorityIsHigh) {
  auto [stream, qid] = this->Prepare("SHOW VERSION");
  EXPECT_EQ(this->default_interpreter.interpreter.GetQueryPriority(qid), memgraph::utils::Priority::HIGH);
}

TYPED_TEST(InterpreterTest, ShowConfigQueryPriorityIsHigh) {
  auto [stream, qid] = this->Prepare("SHOW CONFIG");
  EXPECT_EQ(this->default_interpreter.interpreter.GetQueryPriority(qid), memgraph::utils::Priority::HIGH);
}

TYPED_TEST(InterpreterTest, ShowTransactionsQueryPriorityIsHigh) {
  auto [stream, qid] = this->Prepare("SHOW TRANSACTIONS");
  EXPECT_EQ(this->default_interpreter.interpreter.GetQueryPriority(qid), memgraph::utils::Priority::HIGH);
}

// When ASC and DESC label-property indexes coexist on the same
// (label, properties), ANALYZE GRAPH would scan vertices and emit stats once
// per index order, producing duplicate result rows and redundant
// SetIndexStats writes for the same (label, properties) slot.
//
// The create-side dedup is observable through duplicate result rows. The
// delete-side dedup eliminates redundant `MetadataDelta::label_property_index
// _stats_clear` emissions, which are not visible through query results — the
// assertion below only verifies that `DELETE STATISTICS` returns one row per
// (label, properties) regardless of the number of (label, properties, order)
// entries that were deduplicated.
TYPED_TEST(InterpreterTest, AnalyzeGraphDeduplicatesAscDescIndexes) {
  this->Interpret("CREATE INDEX ON :LabelA(prop);");
  this->Interpret(R"(CREATE INDEX ON :LabelA(prop) WITH CONFIG {"order": "DESC"};)");
  this->Interpret("CREATE INDEX ON :LabelB(prop);");
  this->Interpret(R"(CREATE INDEX ON :LabelB(prop) WITH CONFIG {"order": "DESC"};)");
  this->Interpret("FOREACH (i IN range(1, 10) | CREATE (n:LabelA {prop: i}));");
  this->Interpret("FOREACH (i IN range(1, 5) | CREATE (n:LabelB {prop: i}));");

  // ANALYZE GRAPH result columns: label, property, num estimation nodes, ...
  constexpr std::size_t kLabelCol = 0;
  constexpr std::size_t kPropertyCol = 1;
  constexpr std::size_t kCountCol = 2;

  auto stream = this->Interpret("ANALYZE GRAPH;");
  const auto &results = stream.GetResults();
  ASSERT_EQ(results.size(), 2U) << "ANALYZE GRAPH should produce exactly one row per "
                                   "(label, properties); ASC/DESC duplicates must be deduped.";
  std::map<std::string, int64_t> counts_by_label;
  for (const auto &row : results) {
    const auto &props = row[kPropertyCol].ValueList();
    ASSERT_EQ(props.size(), 1U);
    EXPECT_EQ(props[0].ValueString(), "prop");
    counts_by_label[row[kLabelCol].ValueString()] = row[kCountCol].ValueInt();
  }
  EXPECT_EQ(counts_by_label["LabelA"], 10);
  EXPECT_EQ(counts_by_label["LabelB"], 5);

  auto delete_stream = this->Interpret("ANALYZE GRAPH DELETE STATISTICS;");
  const auto &delete_results = delete_stream.GetResults();
  ASSERT_EQ(delete_results.size(), 2U) << "ANALYZE GRAPH DELETE STATISTICS should report each "
                                          "(label, properties) at most once.";
  std::set<std::string> deleted_labels;
  for (const auto &row : delete_results) {
    deleted_labels.insert(row[kLabelCol].ValueString());
  }
  EXPECT_EQ(deleted_labels, (std::set<std::string>{"LabelA", "LabelB"}));
}

TYPED_TEST(InterpreterTest, MixedSignListSharesCacheEntryAndKeepsValues) {
  auto values = [](const auto &stream) {
    std::vector<int64_t> out;
    for (const auto &v : stream.GetResults()[0][0].ValueList()) out.push_back(v.ValueInt());
    return out;
  };
  EXPECT_EQ(this->AstCacheSize(), 0U);
  auto s1 = this->Interpret("RETURN [-1, 2, -3] AS x");
  auto s2 = this->Interpret("RETURN [4, -5, 6] AS x");
  EXPECT_EQ(values(s1), (std::vector<int64_t>{-1, 2, -3}));
  EXPECT_EQ(values(s2), (std::vector<int64_t>{4, -5, 6}));
  EXPECT_EQ(this->AstCacheSize(), 1U);
}

TYPED_TEST(InterpreterTest, ListWithSubtractionKeepsBinaryMinus) {
  auto stream = this->Interpret("RETURN [1-2, 3] AS x");
  const auto &list = stream.GetResults()[0][0].ValueList();
  EXPECT_EQ(list[0].ValueInt(), -1);
  EXPECT_EQ(list[1].ValueInt(), 3);
}

// `OPTIONAL CALL ( ) { ... }` keeps an input row whose body returned nothing, with the body's own symbols null -
// the same contract as OPTIONAL MATCH. Every expectation here was measured against Neo4j 2026.02.2.
TYPED_TEST(InterpreterTest, OptionalCallSubquery) {
  // 1 -> 2 and 1 -> 3, so node 1 exercises the branch that yields several rows and then runs out, while nodes 2
  // and 3 exercise the branch that yields nothing at all.
  this->Interpret("CREATE (a:P {id: 1}), (b:P {id: 2}), (c:P {id: 3}), (a)-[:R]->(b), (a)-[:R]->(c)");

  using Row = std::pair<int64_t, std::optional<int64_t>>;
  auto pairs = [](const auto &stream) {
    std::vector<Row> out;
    for (const auto &row : stream.GetResults()) {
      auto const is_null = row[1].type() == memgraph::communication::bolt::Value::Type::Null;
      out.emplace_back(row[0].ValueInt(), is_null ? std::nullopt : std::optional<int64_t>{row[1].ValueInt()});
    }
    std::ranges::sort(out);
    return out;
  };

  {
    auto stream = this->Interpret(
        "MATCH (n:P) OPTIONAL CALL (n) { MATCH (n)-[:R]->(m) RETURN m.id AS mid } RETURN n.id AS nid, mid");
    EXPECT_EQ(pairs(stream), (std::vector<Row>{{1, 2}, {1, 3}, {2, std::nullopt}, {3, std::nullopt}}));
  }
  {
    // Without OPTIONAL the rows that produced nothing are still dropped.
    auto stream =
        this->Interpret("MATCH (n:P) CALL (n) { MATCH (n)-[:R]->(m) RETURN m.id AS mid } RETURN n.id AS nid, mid");
    EXPECT_EQ(pairs(stream), (std::vector<Row>{{1, 2}, {1, 3}}));
  }
  {
    // An uncorrelated body that matches nothing nulls every row rather than emptying the result.
    auto stream =
        this->Interpret("MATCH (n:P) OPTIONAL CALL { MATCH (z:Missing) RETURN z.id AS zid } RETURN n.id AS nid, zid");
    EXPECT_EQ(pairs(stream), (std::vector<Row>{{1, std::nullopt}, {2, std::nullopt}, {3, std::nullopt}}));
  }
  {
    // A UNION body's projected symbols are what get nulled.
    auto stream = this->Interpret(
        "MATCH (n:P) OPTIONAL CALL (n) { MATCH (n)-[:R]->(m) WHERE m.id = 2 RETURN m.id AS v "
        "UNION MATCH (n)-[:R]->(m) WHERE m.id = 3 RETURN m.id AS v } RETURN n.id AS nid, v");
    EXPECT_EQ(pairs(stream), (std::vector<Row>{{1, 2}, {1, 3}, {2, std::nullopt}, {3, std::nullopt}}));
  }
  {
    // `IN TRANSACTIONS` plans a different operator with the same contract.
    auto stream = this->Interpret(
        "MATCH (n:P) OPTIONAL CALL (n) { MATCH (n)-[:R]->(m) RETURN m.id AS mid } IN TRANSACTIONS OF 1 ROWS "
        "RETURN n.id AS nid, mid");
    EXPECT_EQ(pairs(stream), (std::vector<Row>{{1, 2}, {1, 3}, {2, std::nullopt}, {3, std::nullopt}}));
  }
  {
    // `RETURN *` projects the imported variable back out; nulling it would wipe the caller's own row.
    auto stream = this->Interpret(
        "MATCH (n:P) OPTIONAL CALL (n) { MATCH (n)-[:R]->(m) RETURN * } RETURN n.id AS nid, m.id AS mid");
    EXPECT_EQ(pairs(stream), (std::vector<Row>{{1, 2}, {1, 3}, {2, std::nullopt}, {3, std::nullopt}}));
  }
}

// A query the AST cache never holds is handed out as the parser built it. Where ORDER BY repeated a projected item,
// the parser left the replaced subtree in the AST storage with its identifiers unresolved, so whatever reads the
// storage rather than walking the tree meets an identifier that symbol generation never reached.
// Statistics count the records an index holds, so they have to read a path the way the index
// keyed it. An index over `a.year` keys a record whose `a` is a moment on the year that moment
// carries, so statistics that read only map keys would report an index that holds entries as
// holding none, and a plan would be costed against nothing.
TYPED_TEST(InterpreterTest, AnalyzeGraphCountsWhatANestedIndexHolds) {
  for (auto const year : {2021, 2022, 2023}) {
    this->Interpret(fmt::format("CREATE (:Moment {{a: date('{}-03-05')}})", year));
    this->Interpret(fmt::format("CREATE (:Keyed {{a: {{year: {}}}}})", year));
  }
  this->Interpret("CREATE INDEX ON :Moment(a.year)");
  this->Interpret("CREATE INDEX ON :Keyed(a.year)");

  auto const stats = this->Interpret("ANALYZE GRAPH ON LABELS :Moment, :Keyed").GetResults();
  ASSERT_EQ(stats.size(), 2U);

  // Both indexes hold the same three records, so both report the same counts. The second is a
  // map key, which was always read, and is here to show the first is not failing for some
  // reason of its own.
  for (auto const &row : stats) {
    EXPECT_EQ(row[2].ValueInt(), 3) << "number of records for " << row[0].ValueString();
    EXPECT_EQ(row[3].ValueInt(), 3) << "distinct values for " << row[0].ValueString();
  }
}

TYPED_TEST(InterpreterTest, UncacheableQueryDetachingAnInListTest) {
  using EPV = memgraph::storage::ExternalPropertyValue;
  this->Interpret("CREATE (:Node {x: 1, list: [1, 2]}), (:Node {x: 3, list: [1, 2]}), (:Node {x: 3, list: [1, 2]})");

  auto stream = this->Interpret("MATCH (n:$label) RETURN n.x IN n.list AS found, COUNT(*) AS c ORDER BY n.x IN n.list",
                                {{"label", EPV(std::string("Node"))}});

  ASSERT_EQ(stream.GetResults().size(), 2U);
  EXPECT_FALSE(stream.GetResults()[0][0].ValueBool());
  EXPECT_EQ(stream.GetResults()[0][1].ValueInt(), 2);
  EXPECT_TRUE(stream.GetResults()[1][0].ValueBool());
  EXPECT_EQ(stream.GetResults()[1][1].ValueInt(), 1);
}

// A list named by an identifier is keyed for caching on the symbol that holds it, so reading the key at all requires
// the identifier to have one. A detached subtree keeps whatever identifiers it was built with, and those were never
// reached by symbol generation.
TYPED_TEST(InterpreterTest, UncacheableQueryDetachingAnInListOverAnIdentifier) {
  using EPV = memgraph::storage::ExternalPropertyValue;
  this->Interpret("CREATE (:Node {x: 1}), (:Node {x: 3}), (:Node {x: 3})");

  auto stream = this->Interpret(
      "MATCH (n:$label) UNWIND [[1, 2]] AS lst RETURN n.x IN lst AS found, COUNT(*) AS c ORDER BY n.x IN lst",
      {{"label", EPV(std::string("Node"))}});

  ASSERT_EQ(stream.GetResults().size(), 2U);
  EXPECT_FALSE(stream.GetResults()[0][0].ValueBool());
  EXPECT_EQ(stream.GetResults()[0][1].ValueInt(), 2);
  EXPECT_TRUE(stream.GetResults()[1][0].ValueBool());
  EXPECT_EQ(stream.GetResults()[1][1].ValueInt(), 1);
}

// A regex is keyed for caching the same way a list is, so detaching one reaches the same key.
TYPED_TEST(InterpreterTest, UncacheableQueryDetachingARegexMatchOverAnIdentifier) {
  using EPV = memgraph::storage::ExternalPropertyValue;
  this->Interpret("CREATE (:Node {name: 'aa'}), (:Node {name: 'bb'}), (:Node {name: 'bb'})");

  auto stream = this->Interpret(
      "MATCH (n:$label) UNWIND ['a.*'] AS pat RETURN n.name =~ pat AS m, COUNT(*) AS c ORDER BY n.name =~ pat",
      {{"label", EPV(std::string("Node"))}});

  ASSERT_EQ(stream.GetResults().size(), 2U);
  EXPECT_FALSE(stream.GetResults()[0][0].ValueBool());
  EXPECT_EQ(stream.GetResults()[0][1].ValueInt(), 2);
  EXPECT_TRUE(stream.GetResults()[1][0].ValueBool());
  EXPECT_EQ(stream.GetResults()[1][1].ValueInt(), 1);
}

// The texts a bad dynamic property key raises. The key's type is checked before a null subject skips the row,
// its emptiness after.
TYPED_TEST(InterpreterTest, DynamicPropertyKeyErrors) {
  this->Interpret("CREATE (:A {a: 1, m: {x: 1}})");
  auto error_of = [this](const std::string &query) -> std::string {
    try {
      this->Interpret(query);
    } catch (const memgraph::query::QueryRuntimeException &e) {
      return e.what();
    }
    return "<no error>";
  };
  EXPECT_EQ(error_of("MATCH (n:A) WITH n, 42 AS k SET n[k] = 1"), "A dynamic property key must be a STRING, got int.");
  EXPECT_EQ(error_of("MATCH (n:A) WITH n, null AS k SET n[k] = 1"),
            "A dynamic property key must be a STRING, got null.");
  EXPECT_EQ(error_of("MATCH (n:A) WITH n, '' AS k SET n[k] = 1"), "A dynamic property key must not be empty.");
  EXPECT_EQ(error_of("OPTIONAL MATCH (n:Nope) WITH n, null AS k SET n[k] = 1"),
            "A dynamic property key must be a STRING, got null.");
  EXPECT_EQ(error_of("OPTIONAL MATCH (n:Nope) WITH n, 42 AS k REMOVE n[k]"),
            "A dynamic property key must be a STRING, got int.");
  EXPECT_EQ(error_of("OPTIONAL MATCH (n:Nope) WITH n, '' AS k SET n[k] = 1"), "<no error>");
  EXPECT_EQ(error_of("OPTIONAL MATCH (n:Nope) WITH n, '' AS k REMOVE n[k]"), "<no error>");
  // The value is evaluated before a null subject skips the row, as for the static spelling.
  const auto static_rhs_error = error_of("OPTIONAL MATCH (n:Nope) SET n.q = 1 / 0");
  EXPECT_NE(static_rhs_error, "<no error>");
  EXPECT_EQ(error_of("OPTIONAL MATCH (n:Nope) WITH n, 'q' AS k SET n[k] = 1 / 0"), static_rhs_error);
  // A subject that is not a node, edge or null is an error, not a skipped row.
  EXPECT_EQ(error_of("MATCH (n:A) SET n.m['q'] = 1"), "Properties can only be set on edges and vertices.");
}

// `SET n += <map>` names its keys by its own rules, which accept the empty name that `SET n[k]` rejects.
TYPED_TEST(InterpreterTest, SetPropertiesAcceptsAMapKeyThatADynamicKeyRejects) {
  using EPV = memgraph::storage::ExternalPropertyValue;
  this->Interpret("CREATE (:A {id: 1}), (:A {id: 2})");

  EPV::map_t property_map{};
  property_map[""] = EPV(std::string("empty"));
  this->Interpret("MATCH (n:A) SET n += $prop", {{"prop", EPV(property_map)}});

  auto stream = this->Interpret("MATCH (n:A) RETURN n[''] AS under_empty_name ORDER BY n.id");
  ASSERT_EQ(stream.GetResults().size(), 2U);
  EXPECT_EQ(stream.GetResults()[0][0].ValueString(), "empty");
  EXPECT_EQ(stream.GetResults()[1][0].ValueString(), "empty");
}

// Every row resolves the same key, and each row writes the value its own input produced.
TYPED_TEST(InterpreterTest, DynamicPropertyKeyRepeatedAcrossRows) {
  this->Interpret("CREATE (:A {id: 1}), (:A {id: 2}), (:A {id: 3})");
  this->Interpret("MATCH (n:A) WITH n, 'written' AS k SET n[k] = n.id * 10");

  auto stream = this->Interpret("MATCH (n:A) RETURN n.written AS written ORDER BY n.id");
  ASSERT_EQ(stream.GetResults().size(), 3U);
  EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), 10);
  EXPECT_EQ(stream.GetResults()[1][0].ValueInt(), 20);
  EXPECT_EQ(stream.GetResults()[2][0].ValueInt(), 30);

  this->Interpret("MATCH (n:A) WITH n, 'written' AS k REMOVE n[k]");
  auto after = this->Interpret("MATCH (n:A) RETURN n.written AS written");
  ASSERT_EQ(after.GetResults().size(), 3U);
  for (const auto &row : after.GetResults()) EXPECT_EQ(row[0].type(), memgraph::communication::bolt::Value::Type::Null);
}

// A trigger sees the property an `n[key]` write evaluated, as for the static spelling.
TYPED_TEST(InterpreterTest, DynamicPropertyKeyWritesReachTriggers) {
  this->Interpret("CREATE (:A {gone: 1})-[:R]->(:B)");
  this->Interpret(
      "CREATE TRIGGER edgeSetLog ON --> UPDATE BEFORE COMMIT EXECUTE UNWIND setEdgeProperties AS e CREATE "
      "(:EdgeSetLog {key: e.key, new: e.new})");
  this->Interpret(
      "CREATE TRIGGER setLog ON () UPDATE BEFORE COMMIT EXECUTE UNWIND setVertexProperties AS e CREATE (:SetLog "
      "{key: e.key, new: e.new})");
  this->Interpret(
      "CREATE TRIGGER removeLog ON () UPDATE BEFORE COMMIT EXECUTE UNWIND removedVertexProperties AS e CREATE "
      "(:RemoveLog {key: e.key, old: e.old})");
  this->Interpret("MATCH (n:A) WITH n, 'written' AS k, 'gone' AS g SET n[k] = 7 REMOVE n[g]");
  {
    auto stream = this->Interpret("MATCH (l:SetLog) RETURN l.key AS key, l.new AS new");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueString(), "written");
    EXPECT_EQ(stream.GetResults()[0][1].ValueInt(), 7);
  }
  {
    auto stream = this->Interpret("MATCH (l:RemoveLog) RETURN l.key AS key, l.old AS old");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueString(), "gone");
    EXPECT_EQ(stream.GetResults()[0][1].ValueInt(), 1);
  }
  this->Interpret("MATCH ()-[r:R]->() WITH r, 'w' AS k SET r[k] = 3");
  {
    auto stream = this->Interpret("MATCH (l:EdgeSetLog) RETURN l.key AS key, l.new AS new");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueString(), "w");
    EXPECT_EQ(stream.GetResults()[0][1].ValueInt(), 3);
  }
  this->Interpret("DROP TRIGGER edgeSetLog");
  this->Interpret("DROP TRIGGER setLog");
  this->Interpret("DROP TRIGGER removeLog");
}

// One cursor sees 'p', 'q', then 'p', 'q' again on the second node: each row writes the key it evaluated, not an
// earlier row's. REMOVE leaves the other properties.
TYPED_TEST(InterpreterTest, DynamicPropertyKeyChangesAcrossRows) {
  this->Interpret("CREATE (:A {keep: 1}), (:A {keep: 2})");
  this->Interpret("MATCH (n:A) UNWIND ['p', 'q'] AS k SET n[k] = k");
  {
    auto stream = this->Interpret("MATCH (n:A) RETURN n.p AS p, n.q AS q");
    ASSERT_EQ(stream.GetResults().size(), 2U);
    for (const auto &row : stream.GetResults()) {
      EXPECT_EQ(row[0].ValueString(), "p");
      EXPECT_EQ(row[1].ValueString(), "q");
    }
  }
  this->Interpret("MATCH (n:A) UNWIND ['p', 'q'] AS k REMOVE n[k]");
  auto stream = this->Interpret("MATCH (n:A) RETURN keys(n) AS keys");
  ASSERT_EQ(stream.GetResults().size(), 2U);
  for (const auto &row : stream.GetResults()) {
    ASSERT_EQ(row[0].ValueList().size(), 1U);
    EXPECT_EQ(row[0].ValueList()[0].ValueString(), "keep");
  }
}

// With the REMOVE first, a never-stored-key REMOVE holds the node and the edge as the static spelling does.
TYPED_TEST(InterpreterTest, RemoveOfANeverStoredKeyBlocksALaterWriter) {
  this->Interpret("CREATE (:A)-[:R]->()");
  for (const auto *remove : {"MATCH (n:A)-[r:R]->() REMOVE n.staticHold, r.staticHoldE",
                             "MATCH (n:A)-[r:R]->() REMOVE n['neverHold'], r['neverHoldE']"}) {
    InterpreterFaker remover{&this->interpreter_context, this->db};
    remover.Interpret("BEGIN");
    remover.Interpret(remove);
    EXPECT_THROW(this->Interpret("MATCH (n:A) SET n.later = 1"), memgraph::query::TransactionSerializationException)
        << remove;
    EXPECT_THROW(this->Interpret("MATCH ()-[r:R]->() SET r.later = 1"),
                 memgraph::query::TransactionSerializationException)
        << remove;
    remover.Interpret("ROLLBACK");
  }
}

namespace {
// The refusal quotes the lookup the query wrote.
std::string PropertyLookupLabelRefusal(std::string_view written) {
  return fmt::format(
      "A label named by a property lookup ('{0}') can only be written by CREATE, SET and REMOVE. Use $({0}) to match "
      "or test it; for a label whose name contains a dot, put the name in backticks.",
      written);
}

std::string LabelReadsWrittenRefusal(std::string_view name) {
  return fmt::format(
      "A dynamic label in CREATE or MERGE cannot read '{}', which the pattern writes with the label or after it. "
      "Compute the label in an earlier clause, as in: WITH 'Admin' AS label CREATE (n:$(label)).",
      name);
}
}  // namespace

// The guard on a CREATE label reading its own node is keyed on the node's symbol, not on the clause it sits
// in, so it has to hold wherever a CREATE can appear and for every leaf of the node.
TYPED_TEST(InterpreterTest, CreateLabelGuardReachesEveryCreate) {
  auto error_of = [this](const std::string &query) -> std::string {
    try {
      this->Interpret(query);
    } catch (const memgraph::utils::BasicException &e) {
      return std::string{e.what()};
    }
    return "<no error>";
  };
  const std::string reads_created_node = LabelReadsWrittenRefusal("n");
  // A CREATE nested in another clause keeps the guard.
  EXPECT_EQ(error_of("FOREACH (i IN [1] | CREATE (n:$(n.l)))"), reads_created_node);
  EXPECT_EQ(error_of("CALL { CREATE (n:$(n.l)) } RETURN 1 AS r"), reads_created_node);
  // The node itself reads as the node, not only a property of it.
  EXPECT_EQ(error_of("CREATE (n:$(n))"), reads_created_node);
  // A node carries several dynamic labels, and the guard covers each, not just the first.
  EXPECT_EQ(error_of("CREATE (n:$('A'):$(n.l))"), reads_created_node);
  // A node later in the same CREATE is not in scope yet, so reading it is unbound rather than unguarded.
  EXPECT_EQ(error_of("CREATE (a:$(b.l)), (b:$('P'))"), "Unbound variable: b.");
  // An earlier node of the same CREATE is written by the time the next one is labelled.
  EXPECT_EQ(error_of("CREATE (a:$('P') {l: 'Q'}), (b:$(a.l))"), "<no error>");
}

TYPED_TEST(InterpreterTest, DynamicLabelErrors) {
  this->Interpret("CREATE (:A {l: '', i: 1, xs: [1]})");
  auto error_of = [this](const std::string &query) -> std::string {
    try {
      this->Interpret(query);
    } catch (const memgraph::query::QueryException &e) {
      return e.what();
    }
    return "<no error>";
  };
  const std::string not_a_name = "A dynamic label must be a STRING or a LIST of STRINGs, got ";
  EXPECT_EQ(error_of("MATCH (n:A) WITH n, 42 AS k SET n:$(k)"), not_a_name + "int.");
  EXPECT_EQ(error_of("MATCH (n:A) WITH n, null AS k SET n:$(k)"), not_a_name + "null.");
  EXPECT_EQ(error_of("MATCH (n:A) WITH n, ['X', 1] AS k SET n:$(k)"), not_a_name + "a LIST holding int.");
  EXPECT_EQ(error_of("MATCH (n:A) WITH n, '' AS k SET n:$(k)"), "A dynamic label must not be empty.");
  EXPECT_EQ(error_of("MATCH (n:A) WITH n, ['X', ''] AS k REMOVE n:$(k)"), "A dynamic label must not be empty.");
  EXPECT_EQ(error_of("WITH 42 AS k CREATE (:$(k))"), not_a_name + "int.");
  EXPECT_EQ(error_of("WITH '' AS k CREATE (:$(k))"), "A dynamic label must not be empty.");
  // The first name that names no label decides the text.
  EXPECT_EQ(error_of("MATCH (n:A) SET n:$(null):$('')"), not_a_name + "null.");
  // A node's labels cannot read the node CREATE is making, directly or through a pattern comprehension.
  const std::string reads_created_node = LabelReadsWrittenRefusal("m");
  EXPECT_EQ(error_of("CREATE (m:$(m.x))"), reads_created_node);
  // The worked example stands on its own, so it reads the same whatever the node is called. Building it
  // from the node's name made the advice for a node called `l` repeat the query being refused.
  {
    const auto for_m = error_of("CREATE (m:$(m.x))");
    const auto for_l = error_of("CREATE (l:$(l.x))");
    ASSERT_NE(for_m.find("Compute"), std::string::npos);
    ASSERT_NE(for_l.find("Compute"), std::string::npos);
    EXPECT_EQ(for_m.substr(for_m.find("Compute")), for_l.substr(for_l.find("Compute")));
  }
  EXPECT_EQ(error_of("MATCH (a:A) CREATE (m:$([(m)-->(x) | x.l]))"), reads_created_node);
  EXPECT_EQ(error_of("MATCH (a:A) CREATE (m:a.l:m.l)"), reads_created_node);
  // A labelled node inside the comprehension does not end the rule.
  EXPECT_EQ(error_of("MATCH (a:A) CREATE (m:$([(q:A)-->(m) | m.l]))"), reads_created_node);
  EXPECT_EQ(error_of("CREATE (m:$([(a:L)-->(x) | x.l] + [(m)-->(x) | x.l]))"), reads_created_node);
  // The rule is on the node's symbol: a comprehension variable of the same name is another symbol.
  EXPECT_EQ(error_of("CREATE (m:$([m IN ['A'] | m]))"), "<no error>");
  EXPECT_EQ(error_of("CREATE (m:$([x IN [1] | m.l]))"), reads_created_node);
  EXPECT_EQ(error_of("CREATE (m:$([(x:A)-->(y) WHERE m.l = 'P' | 'Q']))"), reads_created_node);
  // An earlier node of the pattern is written before this one, as for properties.
  EXPECT_EQ(error_of("CREATE (m:$('A') {l: 'B'})-[:R]->(k:$(m.l))"), "<no error>");
  // So are an earlier edge and an earlier pattern's path; the edge into the node and its own path come after.
  EXPECT_EQ(error_of("CREATE (a)-[r1:S {t: 'P1'}]->(m)-[r2:S]->(c:$(r1.t))"), "<no error>");
  EXPECT_EQ(error_of("CREATE p = (a {n: 'P'})-[:S]->(b), (c:$(head(nodes(p)).n))"), "<no error>");
  EXPECT_EQ(error_of("UNWIND ['P'] AS x MERGE (a {n: x})-[r:S {t: x}]->(b:$(r.t))"), LabelReadsWrittenRefusal("r"));
  EXPECT_EQ(error_of("CREATE (a)-[r:S {t: 'P'}]->(b:$(r.t))"), LabelReadsWrittenRefusal("r"));
  EXPECT_EQ(error_of("CREATE (a)-[r:S {t: 'P'}]->(:$(r.t))"), LabelReadsWrittenRefusal("r"));
  EXPECT_EQ(error_of("CREATE (a)-[r:S {t: 'P'}]->(b:$([x IN [1] | r.t]))"), LabelReadsWrittenRefusal("r"));
  EXPECT_EQ(error_of("CREATE p = (a {n: 'P'})-[:S]->(b:$(head(nodes(p)).n))"), LabelReadsWrittenRefusal("p"));
  // A comprehension's own pattern in a leaf is not the pattern the CREATE writes.
  EXPECT_EQ(error_of("CREATE (m:$(head([(a:L)-->(x) | x.l] + ['P'])))-[:R]->(k:$('Q'))"), "<no error>");
  EXPECT_EQ(error_of("CREATE p = (m:$(head([(a:L)-->(x) | x.l] + ['P'])))-[:R]->(k:$(toString(length(p))))"),
            LabelReadsWrittenRefusal("p"));
  EXPECT_EQ(error_of("CREATE p = (a:$(toString(length(p))))"), LabelReadsWrittenRefusal("p"));
  EXPECT_EQ(error_of("MERGE p = (a {n: 'pp'})-[:S]->(b:$(head(nodes(p)).n))"), LabelReadsWrittenRefusal("p"));
  EXPECT_EQ(error_of("MERGE p = (a:$(toString(size(nodes(p)))))"), LabelReadsWrittenRefusal("p"));
  // MERGE rebinds a bound path name at each match, before the next candidate's labels read it.
  EXPECT_EQ(error_of("WITH 'A' AS p MERGE p = (a:$(p)) RETURN 1"), LabelReadsWrittenRefusal("p"));
  EXPECT_EQ(error_of("WITH 'A' AS p MERGE p = (:A)-[:R]->(b:$(p)) RETURN 1"), LabelReadsWrittenRefusal("p"));
  EXPECT_EQ(error_of("WITH 'A' AS p FOREACH (i IN [1] | MERGE p = (a:$(p)))"), LabelReadsWrittenRefusal("p"));
  EXPECT_EQ(error_of("WITH 'A' AS p CALL (p) { MERGE p = (a:$(p)) RETURN a } RETURN 1 AS r"),
            LabelReadsWrittenRefusal("p"));
  // Rebinding without a label read, a read after the MERGE, and a read of an earlier node stay accepted.
  EXPECT_EQ(error_of("WITH 1 AS p MERGE p = (a:A) RETURN 1"), "<no error>");
  EXPECT_EQ(error_of("WITH 'A' AS p MERGE p = (a:A) WITH p MERGE (b:$(labels(nodes(p)[0]))) RETURN 1"), "<no error>");
  EXPECT_EQ(error_of("MERGE (a:$('A') {l: 'P'})-[:R]->(b:$(a.l)) RETURN 1"), "<no error>");
  EXPECT_EQ(error_of("MERGE (b:$(r.t))<-[r:S]-(a)"), "Unbound variable: r.");
  // On a null node a value that cannot name a label still raises; null and '' name nothing to write.
  EXPECT_EQ(error_of("OPTIONAL MATCH (n:Nope) WITH n, 42 AS k SET n:$(k)"), not_a_name + "int.");
  EXPECT_EQ(error_of("OPTIONAL MATCH (n:Nope) WITH n, [42] AS k REMOVE n:$(k)"), not_a_name + "a LIST holding int.");
  EXPECT_EQ(error_of("OPTIONAL MATCH (n:Nope) WITH n, [null] AS k SET n:$(k)"), not_a_name + "a LIST holding null.");
  EXPECT_EQ(error_of("OPTIONAL MATCH (n:Nope) WITH n, null AS k SET n:$(k)"), "<no error>");
  EXPECT_EQ(error_of("OPTIONAL MATCH (n:Nope) WITH n, '' AS k REMOVE n:$(k)"), "<no error>");
  // The property-lookup `m.k` spelling shares the validator.
  EXPECT_EQ(error_of("MATCH (m:A) CREATE (:m.l)"), "A dynamic label must not be empty.");
  EXPECT_EQ(error_of("MATCH (m:A) CREATE (:m.xs)"), not_a_name + "a LIST holding int.");
  EXPECT_EQ(error_of("MATCH (m:A) SET m:m.i"), not_a_name + "int.");
  // An edge subject reports the subject's error, as the static spelling does.
  this->Interpret("MATCH (a:A) CREATE (a)-[:R]->(:B)");
  EXPECT_EQ(error_of("MATCH ()-[r:R]->() WITH r, '' AS k SET r:$(k)"), error_of("MATCH ()-[r:R]->() SET r:X"));
  // `$any` names one of several labels, which leaves nothing to write.
  EXPECT_EQ(error_of("CREATE (:$any(['X']))"),
            "$any cannot write labels: CREATE and MERGE need every label. Use $(...) or $all(...).");
  EXPECT_EQ(error_of("WITH 'A' AS x CALL { CREATE (n:$(x)) RETURN n } RETURN n"), "Unbound variable: x.");
  EXPECT_EQ(error_of("WITH 'L' AS x CALL { FOREACH (i IN [1] | CREATE (:$(x))) } RETURN 1"), "Unbound variable: x.");
  EXPECT_EQ(error_of("MERGE (n:$any(['X']))"),
            "$any cannot write labels: CREATE and MERGE need every label. Use $(...) or $all(...).");
  EXPECT_EQ(error_of("MATCH (m:A) CREATE (:m.l&$any(['X']))"),
            "$any cannot write labels: CREATE and MERGE need every label. Use $(...) or $all(...).");
  for (const auto &[query, written] :
       std::vector<std::pair<std::string, std::string>>{{"MATCH (m) MATCH (n:m.l) RETURN n", "m.l"},
                                                        {"MATCH (n) WHERE n:x.y RETURN n", "x.y"},
                                                        {"MATCH (n) RETURN n:x.y AS v", "x.y"},
                                                        {"MATCH (n) WHERE n:a.b.c RETURN n", "a.b.c"},
                                                        {"MATCH (m) MERGE (n:m.l)", "m.l"}}) {
    EXPECT_EQ(error_of(query), PropertyLookupLabelRefusal(written)) << query;
  }
}

// Each read position of a dynamic label, on a fixture where a self-reading leaf, a list, `$any` and a miss
// each pick different nodes. Rows are the first column (or `a|b` for two), sorted unless the query orders them.
TYPED_TEST(InterpreterTest, DynamicLabelReads) {
  this->Interpret(
      "CREATE (a:A {n: 'a', l: 'B', k: 'A'}), (b:B {n: 'b', l: 'B', k: 'B'}), (:A:B {n: 'ab', l: 'A'}), "
      "(c:C {n: 'c', l: 'C'}), (a)-[:R]->(b), (b)-[:R]->(c)");
  auto text = [](const auto &value) -> std::string {
    if (value.type() == memgraph::communication::bolt::Value::Type::Null) return "null";
    if (value.IsBool()) return value.ValueBool() ? "true" : "false";
    if (value.IsInt()) return std::to_string(value.ValueInt());
    if (value.IsString()) return std::string{value.ValueString()};
    if (value.IsList()) {
      std::string out = "[";
      for (const auto &item : value.ValueList()) out += std::string{item.ValueString()} + (" ");
      return out + "]";
    }
    return "?";
  };
  // A row that raises yields its error text, so one failing row does not stop the rows after it.
  auto rows = [&](const std::string &query, bool sort = true) -> std::vector<std::string> {
    std::vector<std::string> out;
    try {
      auto stream = this->Interpret(query);
      for (const auto &row : stream.GetResults()) {
        std::string line = text(row[0]);
        for (size_t i = 1; i < row.size(); ++i) line += "|" + text(row[i]);
        out.push_back(line);
      }
    } catch (const memgraph::query::QueryException &e) {
      return {e.what()};
    }
    if (sort) std::ranges::sort(out);
    return out;
  };
  auto error_of = [this](const std::string &query) -> std::string {
    try {
      this->Interpret(query);
    } catch (const memgraph::query::QueryException &e) {
      return e.what();
    }
    return "<no error>";
  };
  using Rows = std::vector<std::string>;
  // Patterns.
  EXPECT_EQ(rows("WITH 'A' AS x MATCH (n:$(x)) RETURN n.n"), (Rows{"a", "ab"}));
  EXPECT_EQ(rows("MATCH (n:$(['A', 'B'])) RETURN n.n"), (Rows{"ab"}));
  EXPECT_EQ(rows("MATCH (n:$all(['A', 'A'])) RETURN n.n"), (Rows{"a", "ab"}));
  EXPECT_EQ(rows("MATCH (n:$any(['A', 'C'])) RETURN n.n"), (Rows{"a", "ab", "c"}));
  EXPECT_EQ(rows("MATCH (n:$([])) RETURN n.n"), (Rows{"a", "ab", "b", "c"}));
  EXPECT_EQ(rows("MATCH (n:$any([])) RETURN n.n"), (Rows{}));
  EXPECT_EQ(rows("MATCH (n:A&!$('B')) RETURN n.n"), (Rows{"a"}));
  EXPECT_EQ(rows("MATCH (n:$('A')|C) RETURN n.n"), (Rows{"a", "ab", "c"}));
  EXPECT_EQ(rows("MATCH (n:%&!$any(['A', 'B'])) RETURN n.n"), (Rows{"c"}));
  // A leaf reads its own node per row, and any other pattern variable, before or after it.
  EXPECT_EQ(rows("MATCH (x:$(coalesce(x.l, 'C'))) RETURN x.n"), (Rows{"ab", "b", "c"}));
  EXPECT_EQ(rows("MATCH (x:$(x.l))-->(y) RETURN x.n"), (Rows{"b"}));
  EXPECT_EQ(rows("MATCH (n:$(m.k)), (m {n: 'b'}) RETURN n.n"), (Rows{"ab", "b"}));
  EXPECT_EQ(rows("MATCH (m {n: 'a'}), (n:$(m.l)) RETURN n.n"), (Rows{"ab", "b"}));
  EXPECT_EQ(rows("MATCH (x) MATCH (x:$(x.l)) RETURN x.n"), (Rows{"ab", "b", "c"}));
  // Expressions.
  EXPECT_EQ(rows("MATCH (n) WHERE n:$(n.l) RETURN n.n"), (Rows{"ab", "b", "c"}));
  EXPECT_EQ(rows("MATCH (n) WHERE NOT n:$(coalesce(n.l, 'C')) RETURN n.n"), (Rows{"a"}));
  EXPECT_EQ(rows("MATCH (n) WITH n, 'A' AS x RETURN n.n, n:$(x)"), (Rows{"ab|true", "a|true", "b|false", "c|false"}));
  EXPECT_EQ(rows("MATCH (n) WITH n, 'B' AS x WHERE head([n]):A&$(x) RETURN n.n"), (Rows{"ab"}));
  EXPECT_EQ(rows("MATCH (n) WITH n, 'B' AS x WITH * ORDER BY n.n LIMIT 2 WHERE n:$(x) RETURN n.n"), (Rows{"ab"}));
  EXPECT_EQ(rows("MATCH (x) WHERE EXISTS { (x:$(x.l)) } RETURN x.n"), (Rows{"ab", "b", "c"}));
  // `x` reaches the body only through the leaf, so the EXISTS filter must wait for `x` (external symbol).
  EXPECT_EQ(rows("MATCH (x {n: 'b'}) WHERE EXISTS { MATCH (m:$(x.k)) } RETURN x.n"), (Rows{"b"}));
  EXPECT_EQ(rows("MATCH (x {n: 'b'}) RETURN COUNT { MATCH (m:$(x.k)) } AS c"), (Rows{"2"}));
  EXPECT_EQ(rows("RETURN [(y:$(y.l))-->(z) | z.n] AS zs"), (Rows{"[c ]"}));
  // A pattern comprehension in a leaf: what its pattern declares is its own, as in WHERE, in every read position.
  EXPECT_EQ(rows("MATCH (m {n: 'a'}) MATCH (x:$(head([(m)-[e]->(o) | o.k]))) RETURN x.n"), (Rows{"ab", "b"}));
  EXPECT_EQ(rows("MATCH (x:$(coalesce(head([(x)<--(o) | o.l]), 'X'))) RETURN x.n"), (Rows{"b"}));
  EXPECT_EQ(rows("MATCH (n:$(coalesce(head([(p {n: 'a'})-->(o) | o.k]), 'Z'))) RETURN n.n"), (Rows{"ab", "b"}));
  EXPECT_EQ(rows("MATCH (m {n: 'a'}) OPTIONAL MATCH (x:$(head([(m)-->(o) | o.k]))) RETURN x.n"), (Rows{"ab", "b"}));
  EXPECT_EQ(rows("MATCH (m {n: 'a'}) RETURN EXISTS { MATCH (x:$(head([(m)-->(o) | o.k]))) } AS e"), (Rows{"true"}));
  EXPECT_EQ(rows("MATCH (m) WHERE EXISTS { (m)-->(:$(coalesce(head([(m)-->(o) | o.k]), 'Z'))) } RETURN m.n"),
            (Rows{"a"}));
  EXPECT_EQ(rows("MATCH (m {n: 'a'}) WHERE EXISTS { MATCH (:C:$(head([(m)-->(o)-->(q) | q.l]))) } RETURN m.n"),
            (Rows{"a"}));
  EXPECT_EQ(rows("MATCH (m {n: 'a'}) RETURN [(m)-->(o:$(head([(m)-->(q) | q.k]))) | o.n] AS r"), (Rows{"[b ]"}));
  EXPECT_EQ(error_of("MATCH (x:$(head([(x)-->(o {k: zz}) | 'A']))) RETURN x.n"), "Unbound variable: zz.");
  // A name the same MATCH binds is refused: a plain leaf name would refer to that later binding.
  EXPECT_EQ(error_of("MATCH (n:$(head([(m)-->(o) | o.k]))), (m {n: 'a'}) RETURN n.n"),
            "A pattern in a MATCH label cannot declare 'm', which the same MATCH binds. Test the label in WHERE.");
  // At any depth inside the leaf: a nested comprehension, its WHERE, a nested leaf, an EXISTS body, a CALL body.
  const std::string binds_m =
      "A pattern in a MATCH label cannot declare 'm', which the same MATCH binds. Test the label in WHERE.";
  EXPECT_EQ(error_of("MATCH (n:$(head([(p {n: 'b'})-->(q) | CASE size([(m)-->(o) | 1]) WHEN 1 THEN 'C' ELSE 'A' "
                     "END]))), (m {n: 'b'}) RETURN n.n"),
            binds_m);
  EXPECT_EQ(error_of("MATCH (n:$(head([(p:$(head([(m)-->(o) | 'A'])))-->(q) | 'A']))), (m {n: 'b'}) RETURN n.n"),
            binds_m);
  EXPECT_EQ(error_of("MATCH (n:$(head([(p)-->(q) WHERE size([(m)-->(o) | 1]) > 0 | 'A']))), (m {n: 'b'}) RETURN n.n"),
            binds_m);
  EXPECT_EQ(error_of("MATCH (n:$(coalesce(head([(p {n: 'a'})-->(q) WHERE EXISTS { MATCH (m)-->(o) } | 'A']), 'C'))), "
                     "(m {n: 'c'}) RETURN n.n"),
            binds_m);
  EXPECT_EQ(error_of("MATCH (n:$(coalesce(head([(p {n: 'a'})-->(q) WHERE EXISTS { MATCH (x:$(head([(m)-->(o) | "
                     "'B']))) } | 'A']), 'C'))), (m {n: 'c'}) RETURN n.n"),
            binds_m);
  EXPECT_EQ(error_of("CALL { MATCH (n:$(head([(p)-->(q) | CASE size([(m)-->(o) | 1]) WHEN 1 THEN 'C' ELSE 'A' "
                     "END]))), (m {n: 'b'}) RETURN n } RETURN n.n"),
            binds_m);
  // A path a nested pattern names is declared there too.
  EXPECT_EQ(error_of("MATCH (n:$(head([(a)-->(b) WHERE COUNT { MATCH p = ()-->() RETURN p } > 0 | 'A']))), "
                     "p = ()-->() RETURN count(*)"),
            "A pattern in a MATCH label cannot declare 'p', which the same MATCH binds. Test the label in WHERE.");
  // So is the total weight of a weighted shortest path.
  EXPECT_EQ(error_of("MATCH (n:$(head([(a)-->(b) WHERE COUNT { MATCH (x)-[e *WSHORTEST (r, y | 5) tw]->(z) RETURN tw "
                     "} > 0 | 'A']))), (tw) RETURN count(*)"),
            "A pattern in a MATCH label cannot declare 'tw', which the same MATCH binds. Test the label in WHERE.");
  // The names a leaf reports are checked and dropped by their own MATCH; a later MATCH may bind them.
  EXPECT_EQ(rows("MATCH (n:$(coalesce(head([(p {n: 'a'})-->(o) | o.k]), 'Z'))) MATCH (o {n: 'c'}) RETURN n.n"),
            (Rows{"ab", "b"}));
  // A leaf comprehension that is a filter builds its named path.
  EXPECT_EQ(rows("MATCH (n:$(coalesce([p = (n)-->(y) | CASE length(p) WHEN 1 THEN 'A' END][0], 'B'))) RETURN n.n"),
            (Rows{"a", "ab"}));
  // A nested name no enclosing MATCH binds stays local to its comprehension.
  EXPECT_EQ(rows("MATCH (n:$(head([(p {n: 'b'})-->(q) | CASE size([(z)-->(o) | 1]) WHEN 2 THEN 'C' ELSE 'A' "
                 "END]))) RETURN n.n"),
            (Rows{"c"}));
  EXPECT_EQ(rows("MATCH (n:$(coalesce(head([(p {n: 'a'})-->(q) WHERE EXISTS { MATCH (x:$(head([(z)-->(o) | "
                 "'B']))) } | 'A']), 'C'))) RETURN n.n"),
            (Rows{"a", "ab"}));
  // The IN-list cache depends on the leaf's symbol (DependantSymbolVisitor).
  EXPECT_EQ(rows("MATCH (n {n: 'a'}) UNWIND ['A', 'B', 'A', 'Q'] AS l RETURN l, true IN [n:$(l)]", false),
            (Rows{"A|true", "B|false", "A|true", "Q|false"}));
  // Aggregation: a leaf is a part of its test (ReturnBodyContext), and a projected test is read by ORDER BY.
  EXPECT_EQ(rows("MATCH (n) WITH n, 'A' AS k RETURN n:$(k) AS t, count(*) AS c ORDER BY n:$(k)", false),
            (Rows{"false|2", "true|2"}));
  EXPECT_EQ(rows("MATCH (n) WITH n, 'A' AS a, 'B' AS b RETURN n:$(a)&$(b) AS t, count(*) AS c ORDER BY t", false),
            (Rows{"false|3", "true|1"}));
  EXPECT_EQ(rows("MATCH (n) WITH n, 'C' AS a RETURN n:!$(a)|$any([]) AS t, count(*) AS c ORDER BY t", false),
            (Rows{"false|1", "true|3"}));
  EXPECT_EQ(rows("MATCH (n) RETURN n.n AS name, n:$(max(n.l)) AS t"), (Rows{"ab|true", "a|false", "b|true", "c|true"}));
  EXPECT_EQ(rows("MATCH (n) WITH n, 'A' AS a, 'B' AS b, 'C' AS c WITH n:$(a)|$(b)&!$(c) AS t, count(*) AS k "
                 "RETURN t, k ORDER BY t",
                 false),
            (Rows{"false|1", "true|3"}));
  EXPECT_EQ(rows("MATCH (n {n: 'b'}) RETURN COLLECT { MATCH (m:$(n.k)) RETURN m.n ORDER BY m.n } AS ms"),
            (Rows{"[ab b ]"}));
  // Two queries differing only in the literal share a cached plan; each still reads its own name.
  EXPECT_EQ(rows("MATCH (n:$('C')) RETURN n.n"), (Rows{"c"}));
  EXPECT_EQ(rows("MATCH (n:$('B')) RETURN n.n"), (Rows{"ab", "b"}));
  // A read does not grow the name map.
  EXPECT_EQ(rows("MATCH (n:$('NeverRead')) RETURN n.n"), (Rows{}));
  EXPECT_EQ(rows("MATCH (n) WHERE n:$any(['NeverReadEither', 'A']) RETURN n.n"), (Rows{"a", "ab"}));
  EXPECT_FALSE(this->db->storage()->NameToLabelIfExists("NeverRead").has_value());
  EXPECT_FALSE(this->db->storage()->NameToLabelIfExists("NeverReadEither").has_value());
  // Errors: every name a leaf holds is checked, the subject's kind first.
  const std::string not_a_name = "A dynamic label must be a STRING or a LIST of STRINGs, got ";
  EXPECT_EQ(error_of("MATCH (n) WHERE n:$(42) RETURN n"), not_a_name + "int.");
  EXPECT_EQ(error_of("WITH null AS x MATCH (n:$(x)) RETURN n"), not_a_name + "null.");
  EXPECT_EQ(error_of("MATCH (n) RETURN n:$any(['A', 1]) AS t"), not_a_name + "a LIST holding int.");
  // A name after the one that settles the answer is still checked.
  EXPECT_EQ(error_of("MATCH (n) RETURN n:$(['Q', '']) AS t"), "A dynamic label must not be empty.");
  EXPECT_EQ(error_of("MATCH ()-[r]->() RETURN r:$('A') AS t"), "Only nodes have labels.");
  if constexpr (std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>) {  // disk storage has no enums
    this->Interpret("CREATE ENUM Status VALUES { Good }");
    EXPECT_EQ(error_of("MATCH (n) RETURN n:$(Status::Good) AS t"), not_a_name + "enum.");
  }
  EXPECT_EQ(rows("OPTIONAL MATCH (n:Nope) RETURN n:$(42) AS t"), (Rows{"null"}));
  // A name the leaf binds itself (a comprehension, reduce or quantifier variable) resolves while it is bound,
  // even next to a forward reference and inside CALL {}.
  EXPECT_EQ(rows("MATCH (n:$([x IN [n.l] | x])) RETURN n.n"), (Rows{"ab", "b", "c"}));
  EXPECT_EQ(rows("MATCH (n:$(reduce(s = 'A', y IN [] | s))) RETURN n.n"), (Rows{"a", "ab"}));
  EXPECT_EQ(rows("MATCH (n:$(CASE WHEN any(x IN [n.l] WHERE x = 'C') THEN 'C' ELSE 'A' END)) RETURN n.n"),
            (Rows{"a", "ab", "c"}));
  EXPECT_EQ(rows("MATCH (n:$([x IN ['A'] | x])), (x {n: 'c'}) RETURN n.n"), (Rows{"a", "ab"}));
  EXPECT_EQ(rows("WITH 'C' AS x MATCH (n:$([x IN ['A'] | x])) RETURN n.n"), (Rows{"a", "ab"}));
  EXPECT_EQ(rows("MATCH (n:$([x IN [m.k] | x])), (m {n: 'b'}) RETURN n.n"), (Rows{"ab", "b"}));
  EXPECT_EQ(rows("CALL { MATCH (n:$([x IN ['A'] | x])) RETURN n.n AS nn } RETURN nn"), (Rows{"a", "ab"}));
  EXPECT_EQ(rows("MATCH (x {n: 'b'}) WHERE EXISTS { MATCH (m:$([y IN [x.k] | y])) } RETURN x.n"), (Rows{"b"}));
  EXPECT_EQ(error_of("MATCH (n:$([x IN ['A'] | zz])) RETURN n"), "Unbound variable: zz.");
  EXPECT_EQ(error_of("MATCH (n:$([x IN ['A'] | x])), (m:$(x)) RETURN n"), "Unbound variable: x.");
  EXPECT_EQ(error_of("WITH 'A' AS x CALL { MATCH (n:$(x)) RETURN n.n AS nn } RETURN nn"), "Unbound variable: x.");
  // Also from a comprehension in the body; a WITH in the body reads outer names, as any WITH there does.
  EXPECT_EQ(error_of("WITH 'B' AS x CALL { MATCH (m {n: 'a'}) RETURN [(m)-->(o:$(x)) | o.n] AS r } RETURN r"),
            "Unbound variable: x.");
  EXPECT_EQ(rows("WITH 'B' AS x CALL (x) { MATCH (m {n: 'a'}) RETURN [(m)-->(o:$(x)) | o.n] AS r } RETURN r"),
            (Rows{"[b ]"}));
  EXPECT_EQ(rows("WITH 'B' AS x MATCH (m {n: 'a'}) CALL { WITH m, [(m)-->(o:$(x)) | o.n] AS r RETURN r } RETURN r"),
            (Rows{"[b ]"}));
  EXPECT_EQ(rows("WITH 'B' AS x MATCH (m {n: 'a'}) CALL (m) { WHEN true THEN { WITH m, [(m)-->(o:$(x)) | o.n] AS r "
                 "RETURN r } } RETURN r"),
            (Rows{"[b ]"}));
  // A `CALL (x)` import survives a WITH in a WHEN branch, in a label as in any expression.
  EXPECT_EQ(rows("WITH 'WhenImport' AS x CALL (x) { WHEN true THEN { WITH 1 AS one CREATE (:$(x)) } } RETURN 1 AS r"),
            (Rows{"1"}));
  EXPECT_EQ(rows("MATCH (n:WhenImport) RETURN count(n)"), (Rows{"1"}));
  // Names a leaf reads resolve as in an expression; MATCH lets them come later in the same MATCH.
  EXPECT_EQ(error_of("MATCH (n:$(zz)) RETURN n"), "Unbound variable: zz.");
  EXPECT_EQ(error_of("MATCH (n) WHERE size([(n)-->(m:$(zz)) | 1]) > 0 RETURN n"), "Unbound variable: zz.");
  EXPECT_EQ(error_of("MATCH (n) WHERE EXISTS { (n)-->(m:$(zz)) } RETURN n"), "Unbound variable: zz.");
  // In the `exists(...)` pattern a label's name is not a pattern variable.
  EXPECT_EQ(error_of("MATCH (n) WHERE exists((n)-->(:$(zz))) RETURN n"), "Unbound variable: zz.");
  EXPECT_EQ(error_of("RETURN [(y:$(z.l))-->(z) | z.n] AS zs"), "Unbound variable: z.");
  // MERGE matches on the evaluated labels, and creates them when nothing matches.
  EXPECT_EQ(rows("WITH 'A' AS x MERGE (n:$(x) {n: 'a'}) RETURN n.n"), (Rows{"a"}));
  EXPECT_EQ(rows("UNWIND [1, 2] AS i WITH 'M' AS x MERGE (n:$(x)) RETURN labels(n)"), (Rows{"[M ]", "[M ]"}));
  EXPECT_EQ(rows("MATCH (n:M) RETURN count(n)"), (Rows{"1"}));
  // A write leaf's comprehension names belong to no MATCH: a later MATCH may bind them.
  EXPECT_EQ(rows("MATCH (m {n: 'a'}) MERGE (x:$(head([(m)-->(o) | o.k]))) WITH x MATCH (o {n: 'c'}) RETURN x.n"),
            (Rows{"ab", "b"}));
  const std::string reads_merged_node = LabelReadsWrittenRefusal("n");
  EXPECT_EQ(error_of("MERGE (n:$(n.l))"), reads_merged_node);
  EXPECT_EQ(error_of("UNWIND [1, 2] AS i MERGE (n:$(n.l) {i: i})"), reads_merged_node);
  // A comprehension in a MERGE leaf feeds the match side and the create side.
  EXPECT_EQ(rows("MATCH (m {n: 'a'}) MERGE (n:$(head([(m)-->(o) | o.k]))) RETURN n.n"), (Rows{"ab", "b"}));
  EXPECT_EQ(rows("MATCH (m {n: 'a'}) MERGE (x:$(head([(m)-->(o) | o.k])) {n: 'b'}) RETURN x.n"), (Rows{"b"}));
  EXPECT_EQ(rows("MATCH (m {n: 'a'}) MERGE (x:$(head([(m)-->(o) | o.k + 'Q']))) RETURN labels(x)"), (Rows{"[BQ ]"}));
  EXPECT_EQ(rows("MATCH (n {n: 'b'}) RETURN count(n)"), (Rows{"1"}));
  // A comprehension cannot read what the MERGE pattern binds: the Merge operator binds it and reads the result.
  auto written_and_read = [](const std::string &name) {
    return fmt::format("Entity '{}' cannot be created and referenced by a pattern comprehension in the same clause.",
                       name);
  };
  EXPECT_EQ(error_of("MERGE (x:A)-[:R]->(y:$(head([(x)-->(o) | 'B'])))"), written_and_read("x"));
  EXPECT_EQ(error_of("MERGE (x:A)-[:R]->(y:$(head([(p {n: 'a'})-->(o) | head([(x)-->(q) | labels(q)[0]])])))"),
            written_and_read("x"));
  EXPECT_EQ(error_of("MERGE (x:A)-[:R]->(y:$(head([(p)-->(o) WHERE p = x | labels(o)[0]])))"), written_and_read("x"));
  EXPECT_EQ(error_of("MERGE (x:A)-[:R]->(y:$(head([(p {n: 'a'})-->(o) | CASE x.n WHEN 'a' THEN 'B' END])))"),
            written_and_read("x"));
  EXPECT_EQ(error_of("MERGE (x:A)-[:R]->(y:$(head([(p {n: 'a'})-->(o) WHERE COUNT { MATCH (x)-->() } > 0 | 'B'])))"),
            written_and_read("x"));
  EXPECT_EQ(error_of("MERGE (x:A {p: [(x)-->() | 1]})"), written_and_read("x"));
  EXPECT_EQ(error_of("MERGE (x:A)-[r:R]->(y:B)-[:R]->(z:$(head([(p)-[e]->() WHERE e = r | 'C'])))"),
            written_and_read("r"));
  EXPECT_EQ(error_of("MERGE w = (x:A)-[:R]->(y {q: [()-->() | length(w)]})"), written_and_read("w"));
  EXPECT_EQ(error_of("CREATE w = (x:Q), (y:Q {q: [(p {n: 'a'})-->() | length(w)]})"), written_and_read("w"));
  EXPECT_EQ(error_of("MERGE (x:A)-[r:R]->(y {q: size([()-[e]->() WHERE e = r | 1])})"), written_and_read("r"));
  EXPECT_EQ(error_of("MERGE (x:A)-[:R]->(y:$(head([(p {n: 'a'})-->(o) WHERE EXISTS { (o)<--(x) } | 'B'])))"),
            written_and_read("x"));
  EXPECT_EQ(error_of("FOREACH (i IN [1] | MERGE (x:A)-[:R]->(y:$(head([(x)-->(o) | 'B']))))"), written_and_read("x"));
  EXPECT_EQ(error_of("CALL { MERGE (x:A)-[:R]->(y:$(head([(x)-->(o) | 'B']))) RETURN x.n AS n } RETURN n"),
            written_and_read("x"));
  EXPECT_EQ(error_of("CREATE (x:A)-[:R]->(y {q: size([(p)-->() WHERE COUNT { MATCH (x)-->() } > 0 | 1])})"),
            written_and_read("x"));
  EXPECT_EQ(error_of("CREATE (x:Q)-[:R]->(y {q: size([(p)-->() WHERE EXISTS { (p)-->(x) } | 1])})"),
            written_and_read("x"));
  // Bound before the MERGE, or read after its pattern, the node is on the frame when the comprehension runs.
  EXPECT_EQ(rows("MATCH (x {n: 'a'}) MERGE (x)-[:R]->(y:$(head([(x)-->(o) | labels(o)[0]]))) RETURN y.n"), (Rows{"b"}));
  EXPECT_EQ(rows("MERGE (x {n: 'a'}) MERGE (x)-[:R]->(y:$(head([(x)-->(o) | labels(o)[0]]))) RETURN y.n"), (Rows{"b"}));
  EXPECT_EQ(rows("MERGE (x:$('A') {n: 'a'}) ON MATCH SET x.d = size([(x)-->(o) | 1]) RETURN x.d"), (Rows{"1"}));
  EXPECT_EQ(rows("MERGE (x:$('Z')) ON CREATE SET x.d = size([(x)-->(o) | 1]) RETURN x.d"), (Rows{"0"}));
}

// A leaf naming the same labels on every row (a literal, a parameter, a list literal of those) is resolved once per
// execution; it must answer, refuse and see later-created names exactly as a leaf evaluated per row.
TYPED_TEST(InterpreterTest, DynamicLabelReadsConstantNames) {
  this->Interpret("CREATE (:A {n: 'a'}), (:B {n: 'b'}), (:A:B {n: 'ab'}), (:C {n: 'c'})");
  using EPV = memgraph::storage::ExternalPropertyValue;
  using Rows = std::vector<std::string>;
  auto run = [this](const std::string &query, const EPV::map_t &params = {}) -> Rows {
    Rows out;
    try {
      auto stream = this->Interpret(query, params);
      for (const auto &row : stream.GetResults()) {
        const auto &value = row[0];
        if (value.IsString())
          out.emplace_back(value.ValueString());
        else if (value.IsBool())
          out.emplace_back(value.ValueBool() ? "true" : "false");
        else if (value.IsInt())
          out.emplace_back(std::to_string(value.ValueInt()));
        else
          out.emplace_back("?");
      }
    } catch (const memgraph::query::QueryException &e) {
      return {e.what()};
    }
    std::ranges::sort(out);
    return out;
  };
  auto p = [](EPV value) { return EPV::map_t{{"p", std::move(value)}}; };
  auto list = [](std::initializer_list<EPV> items) { return EPV(std::vector<EPV>(items)); };
  // One cached plan, several parameter values; each reads its own names.
  EXPECT_EQ(run("MATCH (n:$($p)) RETURN n.n", p(EPV("A"))), (Rows{"a", "ab"}));
  EXPECT_EQ(run("MATCH (n:$($p)) RETURN n.n", p(EPV("C"))), (Rows{"c"}));
  EXPECT_EQ(run("MATCH (n:$($p)) RETURN n.n", p(list({EPV("A"), EPV("B")}))), (Rows{"ab"}));
  EXPECT_EQ(run("MATCH (n:$any($p)) RETURN n.n", p(list({EPV("Q"), EPV("C")}))), (Rows{"c"}));
  EXPECT_EQ(run("MATCH (n:$($p)) RETURN n.n", p(list({}))), (Rows{"a", "ab", "b", "c"}));
  EXPECT_EQ(run("MATCH (n:$any($p)) RETURN n.n", p(list({}))), (Rows{}));
  EXPECT_EQ(run("MATCH (n:!$($p)|C) RETURN n.n", p(list({EPV("A"), EPV("B")}))), (Rows{"a", "b", "c"}));
  EXPECT_EQ(run("MATCH (n:$(['A', $p])) RETURN n.n", p(EPV("B"))), (Rows{"ab"}));
  // A read does not grow the name map.
  EXPECT_EQ(run("MATCH (n:$($p)) RETURN n.n", p(EPV("NeverReadParam"))), (Rows{}));
  EXPECT_FALSE(this->db->storage()->NameToLabelIfExists("NeverReadParam").has_value());
  // A value the per-row check refuses keeps its text, and raises only when a row reaches it.
  const std::string not_a_name = "A dynamic label must be a STRING or a LIST of STRINGs, got ";
  const std::string empty = "A dynamic label must not be empty.";
  EXPECT_EQ(run("MATCH (n) RETURN n:$($p) AS t", p(EPV())), (Rows{not_a_name + "null."}));
  EXPECT_EQ(run("MATCH (n) RETURN n:$($p) AS t", p(EPV(""))), (Rows{empty}));
  EXPECT_EQ(run("MATCH (n) RETURN n:$($p) AS t", p(EPV(int64_t{42}))), (Rows{not_a_name + "int."}));
  EXPECT_EQ(run("MATCH (n) RETURN n:$($p) AS t", p(list({EPV("A"), EPV(int64_t{1})}))),
            (Rows{not_a_name + "a LIST holding int."}));
  EXPECT_EQ(run("MATCH (n) RETURN n:$($p) AS t", p(list({EPV("A"), EPV()}))),
            (Rows{not_a_name + "a LIST holding null."}));
  EXPECT_EQ(run("MATCH (n) RETURN n:$any($p) AS t", p(list({EPV("A"), EPV("")}))), (Rows{empty}));
  EXPECT_EQ(run("MATCH (n) RETURN n:$(['', 1 / 0]) AS t").size(), 1U);
  EXPECT_NE(run("MATCH (n) RETURN n:$(['', 1 / 0]) AS t"), (Rows{empty}));
  EXPECT_EQ(run("MATCH (n) RETURN n:$([null, '']) AS t"), (Rows{not_a_name + "a LIST holding null."}));
  EXPECT_EQ(run("MATCH (n:Nope) WHERE n:$('') RETURN n.n"), (Rows{}));
  EXPECT_EQ(run("MATCH (n) RETURN n:$('NeverHeld')&$(42) AS t"), (Rows{"false", "false", "false", "false"}));
  EXPECT_EQ(run("MATCH (n {n: 'a'}) RETURN n:$('A')&$(42) AS t"), (Rows{not_a_name + "int."}));
  // A name no label has when the query starts is looked up again on every row: a clause may create it.
  EXPECT_EQ(run("UNWIND ['LateX', 'LateRead'] AS l CREATE (m:$(l)) WITH m WHERE m:$('LateRead') RETURN labels(m)[0]"),
            (Rows{"LateRead"}));
  EXPECT_EQ(run("UNWIND [1, 2] AS i MERGE (m:$('MergedOnce')) RETURN i"), (Rows{"1", "2"}));
  EXPECT_EQ(run("MATCH (m:MergedOnce) RETURN count(m)"), (Rows{"1"}));
  EXPECT_EQ(run("UNWIND [1, 2] AS i MERGE (m:$(['MergedList'])) RETURN i"), (Rows{"1", "2"}));
  EXPECT_EQ(run("MATCH (m:MergedList) RETURN count(m)"), (Rows{"1"}));
  // A leaf that reads the row stays per row.
  EXPECT_EQ(run("UNWIND ['A', 'C'] AS l MATCH (n:$([l])) RETURN l + n.n"), (Rows{"Aa", "Aab", "Cc"}));
}

// A static label of the pattern still picks the scan; the dynamic rest is a filter on its rows.
TYPED_TEST(InterpreterTest, DynamicLabelKeepsTheStaticLabelIndex) {
  this->Interpret("CREATE (:A {n: 'a', p: 1}), (:A:B {n: 'ab', p: 1}), (:B {n: 'b', p: 1})");
  auto check = [&](const std::string &query, const std::string &scan) {
    std::string plan;
    for (const auto &row : this->Interpret("EXPLAIN " + query).GetResults()) {
      plan += std::string{row[0].ValueString()} + "\n";
    }
    EXPECT_NE(plan.find(scan), std::string::npos) << plan;
    EXPECT_NE(plan.find("Generic {n, x}"), std::string::npos) << plan;
    auto results = this->Interpret(query).GetResults();
    ASSERT_EQ(results.size(), 1U) << query;
    EXPECT_EQ(results[0][0].ValueString(), "ab") << query;
  };
  this->Interpret("CREATE INDEX ON :A");
  check("WITH 'B' AS x MATCH (n:A:$(x)) RETURN n.n", "ScanAllByLabel (n :A)");
  this->Interpret("CREATE INDEX ON :A(p)");
  check("WITH 'B' AS x MATCH (n:A:$(x) {p: 1}) RETURN n.n", "ScanAllByLabelProperties (n :A {p})");
}

// A lone `$(...)` naming the same labels on every row scans one label index it names; the filter still judges rows.
TYPED_TEST(InterpreterTest, DynamicLabelScansALabelIndex) {
  this->Interpret("UNWIND range(1, 10) AS i CREATE ({n: 'none'})");
  this->Interpret("CREATE (:A {n: 'a'}), (:A:B {n: 'ab'}), (:B {n: 'b'})");
  using EPV = memgraph::storage::ExternalPropertyValue;
  auto rows = [this](const std::string &query, const EPV::map_t &params = {}) {
    std::vector<std::string> out;
    for (const auto &row : this->Interpret(query, params).GetResults()) out.emplace_back(row[0].ValueString());
    std::ranges::sort(out);
    return out;
  };
  // The scan's own hits: 13 vertices when it scans them all, a label's few when it scans an index.
  auto scan_hits = [this](const std::string &query, const EPV::map_t &params = {}) -> int64_t {
    for (const auto &row : this->Interpret("PROFILE " + query, params).GetResults()) {
      if (row[0].ValueString().starts_with("* ScanAll (n)")) return row[1].ValueInt();
    }
    ADD_FAILURE() << "no ScanAll (n) row in the profile of " << query;
    return -1;
  };
  auto p = [](EPV value) { return EPV::map_t{{"p", std::move(value)}}; };
  using Rows = std::vector<std::string>;
  this->Interpret("CREATE INDEX ON :B");
  for (const auto *query : {"MATCH (n:$('B')) RETURN n.n", "MATCH (n) WHERE n:$all(['A', 'B']) RETURN n.n"}) {
    std::string plan;
    for (const auto &row : this->Interpret(std::string{"EXPLAIN "} + query).GetResults()) plan += row[0].ValueString();
    EXPECT_NE(plan.find("ScanAll (n) by a dynamic label index"), std::string::npos) << plan;
    EXPECT_NE(plan.find("Filter Generic {n}"), std::string::npos) << plan;
  }
  EXPECT_EQ(rows("MATCH (n:$('B')) RETURN n.n"), (Rows{"ab", "b"}));
  EXPECT_LT(scan_hits("MATCH (n:$('B')) RETURN n.n"), 5);
  // Only B has an index: the scan reads it, and the filter keeps the vertices that also carry A.
  EXPECT_EQ(rows("MATCH (n:$(['A', 'B'])) RETURN n.n"), (Rows{"ab"}));
  EXPECT_LT(scan_hits("MATCH (n:$(['A', 'B'])) RETURN n.n"), 5);
  EXPECT_EQ(rows("MATCH (n:$(['A', $p])) RETURN n.n", p(EPV("B"))), (Rows{"ab"}));
  // One cached plan: an indexed name, a name with no index, a missing name, no name at all.
  EXPECT_EQ(rows("MATCH (n:$($p)) RETURN n.n", p(EPV("B"))), (Rows{"ab", "b"}));
  EXPECT_EQ(rows("MATCH (n:$($p)) RETURN n.n", p(EPV("A"))), (Rows{"a", "ab"}));
  EXPECT_GE(scan_hits("MATCH (n:$($p)) RETURN n.n", p(EPV("A"))), 13);
  EXPECT_EQ(rows("MATCH (n:$($p)) RETURN n.n", p(EPV("Absent"))), (Rows{}));
  EXPECT_FALSE(this->db->storage()->NameToLabelIfExists("Absent").has_value());
  EXPECT_EQ(rows("MATCH (n:$($p)) RETURN n.n", p(EPV(std::vector<EPV>{}))).size(), 13U);
  // An invalid value still raises on the first row, and not at all on an empty scan.
  EXPECT_THROW(this->Interpret("MATCH (n:$($p)) RETURN n.n", p(EPV(int64_t{42}))),
               memgraph::query::QueryRuntimeException);
  EXPECT_EQ(rows("MATCH (n:B {n: 'none'}) MATCH (m:$($p)) RETURN m.n", p(EPV(int64_t{42}))), (Rows{}));
  // A label an earlier row created is scanned for on the next pull, with or without its index.
  EXPECT_EQ(rows("UNWIND [1, 2] AS i MERGE (m:$('Fresh')) RETURN toString(i)"), (Rows{"1", "2"}));
  EXPECT_EQ(rows("MATCH (m:Fresh) RETURN toString(count(m))"), (Rows{"1"}));
  this->Interpret("CREATE INDEX ON :Indexed");
  EXPECT_EQ(rows("UNWIND [1, 2, 3] AS i MERGE (m:$('Indexed') {n: 'x'}) RETURN m.n"), (Rows{"x", "x", "x"}));
  EXPECT_EQ(rows("MATCH (m:Indexed) RETURN m.n"), (Rows{"x"}));
  // The index goes away between two runs of the cached plan.
  this->Interpret("DROP INDEX ON :B");
  EXPECT_EQ(rows("MATCH (n:$($p)) RETURN n.n", p(EPV("B"))), (Rows{"ab", "b"}));
  // `$any` and terms of several leaves keep scanning every vertex.
  EXPECT_EQ(rows("MATCH (n:$any(['A', 'B'])) RETURN n.n"), (Rows{"a", "ab", "b"}));
  EXPECT_GE(scan_hits("MATCH (n:$any(['A', 'B'])) RETURN n.n"), 13);
  // The index with the fewest vertices among the names, in either order.
  this->Interpret("CREATE INDEX ON :Big");
  this->Interpret("CREATE INDEX ON :Small");
  this->Interpret("UNWIND range(1, 5) AS i CREATE (:Big {n: 'big'})");
  this->Interpret("CREATE (:Big:Small {n: 'both'})");
  EXPECT_EQ(rows("MATCH (n:$(['Big', 'Small'])) RETURN n.n"), (Rows{"both"}));
  const auto small = scan_hits("MATCH (n:$('Small')) RETURN n.n");
  EXPECT_LT(small, scan_hits("MATCH (n:$('Big')) RETURN n.n"));
  EXPECT_EQ(scan_hits("MATCH (n:$(['Big', 'Small'])) RETURN n.n"), small);
  EXPECT_EQ(scan_hits("MATCH (n:$(['Small', 'Big'])) RETURN n.n"), small);
  // A missing name scans nothing, also next to an indexed name.
  this->Interpret("CREATE INDEX ON :Empty");
  const auto none = scan_hits("MATCH (n:$('Empty')) RETURN n.n");
  EXPECT_EQ(scan_hits("MATCH (n:$($p)) RETURN n.n", p(EPV("Absent2"))), none);
  EXPECT_EQ(scan_hits("MATCH (n:$(['Big', $p])) RETURN n.n", p(EPV("Absent2"))), none);
  EXPECT_FALSE(this->db->storage()->NameToLabelIfExists("Absent2").has_value());
}

// The scan takes its dynamic label only from the filters right on it: an operator between the scan and a filter
// further up may write the label (SET, FOREACH, ...) or cut rows first (LIMIT, SKIP). Each check names a fresh
// label, since a label that exists without an index hides the defect.
TYPED_TEST(InterpreterTest, DynamicLabelHintComesOnlyFromTheFilterOnTheScan) {
  this->Interpret("UNWIND range(1, 3) AS k CREATE (:X {k: k})");
  this->Interpret("CREATE (:Y)");
  using EPV = memgraph::storage::ExternalPropertyValue;
  auto ints = [this](const std::string &query, const EPV::map_t &params = {}) {
    std::vector<int64_t> out;
    for (const auto &row : this->Interpret(query, params).GetResults()) out.push_back(row[0].ValueInt());
    std::ranges::sort(out);
    return out;
  };
  using Ints = std::vector<int64_t>;
  auto set_then_filter = [](const std::string &label, const std::string &between, const std::string &test) {
    return fmt::format("MATCH (n:X) SET n:$('{}') WITH * {} WHERE {} RETURN count(n)", label, between, test);
  };
  EXPECT_EQ(ints(set_then_filter("Q1", "", "n:$('Q1')")), (Ints{3}));
  this->Interpret("CREATE INDEX ON :Q2");
  EXPECT_EQ(ints(set_then_filter("Q2", "", "n:$('Q2')")), (Ints{3}));
  EXPECT_EQ(ints("MATCH (n:X) FOREACH (i IN [1] | SET n:$('Q5')) WITH * WHERE n:$('Q5') RETURN count(n)"), (Ints{3}));
  EXPECT_EQ(ints(set_then_filter("Q7", "", "n:$('Q7')") + " AS c UNION ALL RETURN -1 AS c"), (Ints{-1, 3}));
  EXPECT_EQ(ints("MATCH (a:Y), (n:X) SET n:$('Q8') WITH * WHERE n:$('Q8') RETURN count(n)"), (Ints{3}));
  EXPECT_EQ(ints(set_then_filter("Q10", "UNWIND [1] AS i WITH *", "n:$('Q10')")), (Ints{3}));
  EXPECT_EQ(ints(set_then_filter("Q11", "ORDER BY n.k LIMIT 10", "n:$('Q11')")), (Ints{3}));
  EXPECT_EQ(ints(set_then_filter("Q12", "", "n:$('Q12') AND n.k > 0")), (Ints{3}));
  EXPECT_EQ(ints(set_then_filter("Q13", "", "n:$(['Q13', 'X'])")), (Ints{3}));
  EXPECT_EQ(ints(set_then_filter("Q14", "", "n:$all(['Q14'])")), (Ints{3}));
  EXPECT_EQ(ints(set_then_filter("Q15", "", "n:$($p)"), {{"p", EPV("Q15")}}), (Ints{3}));
  // No write: LIMIT and SKIP cut rows before the filter, so the scan cannot narrow them first.
  this->Interpret("CREATE INDEX ON :L1");
  this->Interpret("CREATE (:Z {k: 1}), (:Z:L1 {k: 2})");
  EXPECT_EQ(ints("MATCH (n:Z) WITH * ORDER BY n.k LIMIT 1 WHERE n:$('L1') RETURN count(n)"), (Ints{0}));
  EXPECT_EQ(ints("MATCH (n:Z) WITH * ORDER BY n.k SKIP 1 WHERE n:$('L1') RETURN count(n)"), (Ints{1}));
  auto plan = [this](const std::string &query, const EPV::map_t &params = {}) {
    std::string out;
    for (const auto &row : this->Interpret("EXPLAIN " + query, params).GetResults()) out += row[0].ValueString();
    return out;
  };
  constexpr std::string_view kHint = "by a dynamic label index";
  EXPECT_EQ(plan(set_then_filter("Q16", "", "n:$('Q16')")).find(kHint), std::string::npos);
  // A filter right on its scan keeps the hint.
  for (const auto *query : {"MATCH (n:$('A')) SET n.x = 1",
                            "MATCH (n) WHERE n:$($p) AND n.x > 1 RETURN n",
                            "MATCH (a:Y), (n:$('A')) RETURN *",
                            "MERGE (m:$('B'))"}) {
    EXPECT_NE(plan(query, {{"p", EPV("A")}}).find(kHint), std::string::npos) << query;
  }
}

// The stripper runs before the parser, and reports an unprovided parameter before the parser can report a
// syntax error. So it holds `$all(` and `$any(` back, and each reaches the parser as written.
TYPED_TEST(InterpreterTest, DynamicLabelQuantifierSpellingReachesTheParser) {
  for (const auto *query :
       {"MATCH (n:$all(['A'])) RETURN n", "WITH 'A' AS x CREATE (n:$all(x))", "MATCH (n) RETURN n:$any(['A']) AS t"}) {
    EXPECT_NO_THROW(this->Interpret(query)) << query;
  }
  // SET and REMOVE take no quantifier, so the parser reports the syntax error.
  EXPECT_THROW(this->Interpret("MATCH (n) SET n:$all(['X'])"), memgraph::query::SyntaxException);
  // Both words stay parameter names where no `(` follows.
  using EPV = memgraph::storage::ExternalPropertyValue;
  auto stream = this->Interpret("RETURN $any AS a, $all AS b", {{"any", EPV(int64_t{1})}, {"all", EPV(int64_t{2})}});
  ASSERT_EQ(stream.GetResults().size(), 1U);
  EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), 1);
  EXPECT_EQ(stream.GetResults()[0][1].ValueInt(), 2);
}

// A REMOVE of a never-stored label writes nothing, but raises the errors the static spelling raises.
TYPED_TEST(InterpreterTest, RemoveOfANeverStoredLabelOnADeletedNodeErrors) {
  auto error_of = [this](const std::string &query) -> std::string {
    try {
      this->Interpret(query);
    } catch (const memgraph::utils::BasicException &e) {
      return e.what();
    }
    return "<no error>";
  };
  this->Interpret("CREATE (:A)");
  const auto static_error = error_of("MATCH (n:A) DELETE n WITH n REMOVE n:NeverStoredStatic");
  EXPECT_EQ(static_error, "Trying to remove labels from a deleted node.");
  EXPECT_EQ(error_of("MATCH (n:A) DELETE n WITH n REMOVE n:$('NeverStoredDynamic')"), static_error);
}

TYPED_TEST(InterpreterTest, DynamicLabelWritesReachTriggers) {
  this->Interpret("CREATE (:A:Gone)");
  this->Interpret(
      "CREATE TRIGGER setLabelLog ON () UPDATE BEFORE COMMIT EXECUTE UNWIND setVertexLabels AS e CREATE "
      "(:SetLabelLog {label: e.label})");
  this->Interpret(
      "CREATE TRIGGER removeLabelLog ON () UPDATE BEFORE COMMIT EXECUTE UNWIND removedVertexLabels AS e CREATE "
      "(:RemoveLabelLog {label: e.label})");
  this->Interpret("MATCH (n:A) WITH n, 'Written' AS w, 'Gone' AS g SET n:$(w) REMOVE n:$(g)");
  {
    auto stream = this->Interpret("MATCH (l:SetLabelLog) RETURN l.label AS label");
    ASSERT_EQ(stream.GetResults().size(), 1U);
    EXPECT_EQ(stream.GetResults()[0][0].ValueString(), "Written");
  }
  auto stream = this->Interpret("MATCH (l:RemoveLabelLog) RETURN l.label AS label");
  ASSERT_EQ(stream.GetResults().size(), 1U);
  EXPECT_EQ(stream.GetResults()[0][0].ValueString(), "Gone");
}

TEST(AstCacheBounded, EvictsBeyondMaxSize) {
  constexpr std::size_t kMaxSize = 2;
  memgraph::query::AstCache cache{kMaxSize};
  memgraph::query::InterpreterConfig::Query const query_config{};
  auto const cache_size = [&] { return cache.WithLock([](auto &c) { return c.size(); }); };

  for (int i = 0; i < 10; ++i) {
    auto const query = "RETURN 1 AS a" + std::to_string(i);
    memgraph::query::ParseQuery(query, {}, &cache, query_config, "uuid", nullptr);
    EXPECT_LE(cache_size(), kMaxSize) << "cache grew past its bound at iteration " << i;
  }
  EXPECT_EQ(cache_size(), kMaxSize);
}

TEST(AstCacheConcurrency, CorrectUnderEvictionContention) {
  memgraph::query::AstCache cache{1};
  memgraph::query::InterpreterConfig::Query const query_config{};
  constexpr int kThreads = 8;
  constexpr int kIters = 3000;
  std::atomic<int> failures{0};

  {
    std::vector<std::jthread> threads;
    for (int t = 0; t < kThreads; ++t) {
      threads.emplace_back([&, t] {
        for (int i = 0; i < kIters; ++i) {
          int const value = t * kIters + i;  // disjoint per thread -> all distinct -> constant eviction
          auto parsed =
              memgraph::query::ParseQuery("RETURN " + std::to_string(value), {}, &cache, query_config, "uuid", nullptr);
          // "RETURN <value>" strips to "RETURN 0" with the literal at token position 1.
          if (parsed.query == nullptr || parsed.parameters.AtTokenPosition(1).ValueInt() != value) {
            failures.fetch_add(1, std::memory_order_relaxed);
          }
        }
      });
    }
  }
  EXPECT_EQ(failures.load(), 0);
  EXPECT_LE(cache.WithLock([](auto &c) { return c.size(); }), 1U);
}

// Server-side parameters are evaluated by PrimitiveLiteralExpressionEvaluator, so they exercise it directly.
class ParameterQueryTest : public InterpreterTest<memgraph::storage::InMemoryStorage> {
 protected:
  ParameterQueryTest() { interpreter_context.parameters = &server_parameters; }

  memgraph::parameters::Parameters server_parameters{data_directory / "parameters"};

  std::optional<std::string> GetParameter(std::string_view name) const {
    return server_parameters.GetParameter(name, memgraph::parameters::kGlobalScope);
  }
};

TEST_F(ParameterQueryTest, SignedNumbersInMapAndListLiteralValues) {
  Interpret("SET GLOBAL PARAMETER p = {a: -1, b: -2.5, c: +3}");
  EXPECT_EQ(GetParameter("p"), R"({"a":-1,"b":-2.5,"c":3})");

  // The query stripper folds a sign at the start of a list element into the number literal,
  // so the parentheses are what route -1 through the unary operator.
  Interpret("SET GLOBAL PARAMETER q = [(-1)]");
  EXPECT_EQ(GetParameter("q"), "[-1]");
}

TEST_F(ParameterQueryTest, UnarySignAcceptedForms) {
  constexpr std::pair<std::string_view, std::string_view> kCases[] = {
      {"{a: --1}", R"({"a":1})"},
      {"{a: - -1}", R"({"a":1})"},
      {"{a: -(-1)}", R"({"a":1})"},
      {"{a: +-1}", R"({"a":-1})"},
      {"{a: -null}", R"({"a":null})"},
      {"{a: -9223372036854775807}", R"({"a":-9223372036854775807})"},
      {"{a: {b: [(-1), +2, {c: -3}]}}", R"({"a":{"b":[-1,2,{"c":-3}]}})"},
  };
  for (auto const &[value, expected] : kCases) {
    SCOPED_TRACE(value);
    Interpret("SET GLOBAL PARAMETER p = " + std::string(value));
    EXPECT_EQ(GetParameter("p"), expected);
  }
}

TEST_F(ParameterQueryTest, UnarySignOnQueryParameter) {
  Interpret("SET GLOBAL PARAMETER p = {a: -$x}", {{"x", memgraph::storage::ExternalPropertyValue(5)}});
  EXPECT_EQ(GetParameter("p"), R"({"a":-5})");

  EXPECT_THROW(Interpret("SET GLOBAL PARAMETER r = {a: -$x}",
                         {{"x", memgraph::storage::ExternalPropertyValue(std::string("s"))}}),
               memgraph::query::QueryRuntimeException);
  EXPECT_EQ(GetParameter("r"), std::nullopt);
}

TEST_F(ParameterQueryTest, MalformedSignIsSyntaxError) {
  for (std::string_view const query :
       {"SET GLOBAL PARAMETER p = -1", "SET GLOBAL PARAMETER p = {a: 1-}", "SET GLOBAL PARAMETER p = {a: -}"}) {
    SCOPED_TRACE(query);
    EXPECT_THROW(Interpret(std::string(query)), memgraph::query::SyntaxException);
    EXPECT_EQ(GetParameter("p"), std::nullopt);
  }
}

TEST_F(ParameterQueryTest, UnsupportedExpressionInLiteralValueIsRejected) {
  for (std::string_view const value : {"{a: -'s'}",
                                       "{a: +'s'}",
                                       "{a: -true}",
                                       "{a: -[1]}",
                                       "{a: -{b: 1}}",
                                       "{a: -a}",
                                       "{a: +a}",
                                       "{a: -(1+1)}",
                                       "{a: -n.x}",
                                       "{a: 1 - 1}",
                                       "{a: 1+1}"}) {
    SCOPED_TRACE(value);
    EXPECT_THROW(Interpret("SET GLOBAL PARAMETER p = " + std::string(value)), memgraph::query::QueryRuntimeException);
    EXPECT_EQ(GetParameter("p"), std::nullopt);
  }
}

TEST_F(ParameterQueryTest, MinInt64LiteralExceedsRange) {
  EXPECT_THROW(Interpret("SET GLOBAL PARAMETER p = {a: -9223372036854775808}"), memgraph::query::SemanticException);
  EXPECT_EQ(GetParameter("p"), std::nullopt);
}
