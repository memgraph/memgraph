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

// Graph Versioning: schema and storage-global operations refused on a branch, and the operations refused on main while
// the database has branches. Branches are created and attached through the C++ API.

#include <chrono>
#include <filesystem>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "kvstore/kvstore.hpp"
#include "mg_procedure.h"
#include "query/db_accessor.hpp"
#include "query/procedure/mg_procedure_impl.hpp"
#include "replication/config.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "utils/priority_thread_pool.hpp"
#include "versioning/branch_create.hpp"
#include "versioning/branch_engine.hpp"
#include "versioning/branch_info.hpp"
#include "versioning/refusals.hpp"
#include "versioning/version_store.hpp"
#include "versioning_fixture.hpp"

using memgraph::tests::versioning_fixture::IntRows;
using memgraph::tests::versioning_fixture::Rows;
using memgraph::tests::versioning_fixture::ThrownMessage;

namespace {

constexpr auto kOnBranchError =
    "Schema and storage-global operations are not allowed on a branch. Run it on main instead.";

using QueryAndMessage = std::pair<const char *, const char *>;

constexpr QueryAndMessage kRefusedWhileBranchesExist[] = {
    {"STORAGE MODE IN_MEMORY_ANALYTICAL", "Cannot switch storage mode while branches exist"},
    {"DROP GRAPH", "Cannot run this query while branches exist"},
    {"RECOVER SNAPSHOT \"/nonexistent/snapshot\"", "Cannot run this query while branches exist"},
    {"CREATE ENUM Mood VALUES { Happy, Sad }", "Cannot change enums while branches exist"},
    {"ALTER ENUM Status ADD VALUE Unknown", "Cannot change enums while branches exist"},
    {"ALTER ENUM Status UPDATE VALUE Bad TO Poor", "Cannot change enums while branches exist"},
};

void ExpectRefusedWith(InterpreterFaker &session, const char *query, const char *message) {
  try {
    session.Prepare(query);
    ADD_FAILURE() << "must be refused at Prepare: " << query;
  } catch (const memgraph::query::QueryRuntimeException &e) {
    EXPECT_THAT(e.what(), ::testing::HasSubstr(message)) << query;
    EXPECT_THAT(e.what(), ::testing::HasSubstr("Drop all branches first.")) << query;
  }
}

class VersioningRefusalsTest : public VersioningGatedTest {
 protected:
  void UseMain() { faker.interpreter.current_db_.SetBranch(nullptr); }
};

}  // namespace

// Not in v1: a branch has no constraints, so SHOW CONSTRAINT INFO lists none.
TEST_F(VersioningRefusalsTest, ABranchHasNoConstraints) {
  faker.Interpret("CREATE CONSTRAINT ON (n:P) ASSERT n.id IS UNIQUE");
  Fork();
  EXPECT_TRUE(faker.Interpret("SHOW CONSTRAINT INFO").GetResults().empty());
  UseMain();
  EXPECT_EQ(faker.Interpret("SHOW CONSTRAINT INFO").GetResults().size(), 1U);
}

// Text and vector indexes reflect only main's current state, so a search on a branch errors instead of answering stale.
TEST_F(VersioningRefusalsTest, TextAndVectorSearchOnABranchError) {
  Fork();
  auto txn = faker.interpreter.current_db_.branch()->Access(memgraph::storage::WRITE);
  auto &ctx = *txn;
  memgraph::query::DbAccessor dba{&ctx};

  constexpr auto kText = "Text search is not supported on a branch in v1. Run it on main instead.";
  constexpr auto kVector = "Vector search is not supported on a branch in v1. Run it on main instead.";
  auto const mode = text_search_mode::SPECIFIED_PROPERTIES;
  EXPECT_EQ(ThrownMessage([&] { dba.TextIndexSearch("idx", "data.x:1", mode, {}); }), kText);
  EXPECT_EQ(ThrownMessage([&] { dba.SearchEdgeTextIndex("idx", "data.x:1", mode, {}); }), kText);
  EXPECT_EQ(ThrownMessage([&] { dba.TextIndexAggregate("idx", "data.x:1", "{}"); }), kText);
  EXPECT_EQ(ThrownMessage([&] { dba.TextEdgeIndexAggregate("idx", "data.x:1", "{}"); }), kText);
  EXPECT_EQ(ThrownMessage([&] { dba.VectorIndexSearchOnNodes("idx", 1, {1.0F}); }), kVector);
  EXPECT_EQ(ThrownMessage([&] { dba.VectorIndexSearchOnEdges("idx", 1, {1.0F}); }), kVector);
}

TEST_F(VersioningRefusalsTest, StatementsRejectedOnBranch) {
  Fork();

  static constexpr const char *rejected[] = {
      "CREATE INDEX ON :L(p)",
      "CREATE EDGE INDEX ON :R(p)",
      "CREATE POINT INDEX ON :L(p)",
      "CREATE VECTOR INDEX vi ON :L(p) WITH CONFIG {\"dimension\": 2, \"capacity\": 10}",
      "CREATE TEXT INDEX ti ON :L",
      "CREATE VECTOR EDGE INDEX ve ON :R(p) WITH CONFIG {\"dimension\": 2, \"capacity\": 10}",
      "CREATE TEXT EDGE INDEX te ON :R",
      "DROP ALL INDEXES",
      "CREATE CONSTRAINT ON (n:L) ASSERT n.p IS UNIQUE",
      "DROP ALL CONSTRAINTS",
      "CREATE ENUM Status VALUES { Good, Bad }",
      "ALTER ENUM Status ADD VALUE Unknown",
      "ALTER ENUM Status UPDATE VALUE Bad TO Poor",
      "ANALYZE GRAPH",
      "DROP GRAPH",
      "STORAGE MODE IN_MEMORY_ANALYTICAL",
      "RECOVER SNAPSHOT \"/nonexistent/snapshot\"",
      "EDGE IMPORT MODE ACTIVE",
      "ENABLE TTL",
      "CREATE TRIGGER my_trigger AFTER COMMIT EXECUTE RETURN 1",
      // Must pass semantic validation (TOPICS/TRANSFORM are required) to reach the guard.
      "CREATE KAFKA STREAM my_stream TOPICS my_topic TRANSFORM my_module.my_transform",
      "SET DESCRIPTION ON LABEL :Person \"d\"",
  };
  for (const auto *query : rejected) {
    SCOPED_TRACE(query);
    try {
      faker.Interpret(query);
      ADD_FAILURE() << "must be rejected on a branch";
    } catch (const memgraph::query::QueryRuntimeException &e) {
      EXPECT_STREQ(e.what(), kOnBranchError);
    }
  }

  try {
    faker.Interpret("SHOW SCHEMA INFO");
    ADD_FAILURE() << "SHOW SCHEMA INFO must be refused on a branch";
  } catch (const memgraph::query::QueryRuntimeException &e) {
    EXPECT_THAT(e.what(), ::testing::StartsWith("SHOW SCHEMA INFO on a branch is not in v1"));
  }
}

TEST_F(VersioningRefusalsTest, ReadOnlyShowFormsRunOnABranch) {
  Fork();
  for (const auto *query : {"SHOW DESCRIPTIONS", "SHOW TRIGGERS", "SHOW STREAMS"}) {
    SCOPED_TRACE(query);
    EXPECT_NO_THROW(faker.Interpret(query));
  }
}

TEST_F(VersioningRefusalsTest, SchemaProceduresRefusedOnBranch) {
  mgp_memory memory{memgraph::utils::NewDeleteResource()};
  mgp_list *empty_list = nullptr;
  ASSERT_EQ(mgp_list_make_empty(0, &memory, &empty_list), mgp_error::MGP_ERROR_NO_ERROR);

  auto const outcomes = [&](mgp_graph &graph) {
    int result = 0;
    return std::vector<mgp_error>{
        mgp_create_label_index(&graph, "L", &result),
        mgp_drop_label_index(&graph, "L", &result),
        mgp_create_label_property_index(&graph, "L", "p", &result),
        mgp_drop_label_property_index(&graph, "L", "p", &result),
        mgp_create_vertex_property_index(&graph, "p", &result),
        mgp_drop_vertex_property_index(&graph, "p", &result),
        mgp_create_existence_constraint(&graph, "L", "p", &result),
        mgp_drop_existence_constraint(&graph, "L", "p", &result),
        mgp_create_unique_constraint(&graph, "L", empty_list, &result),
        mgp_drop_unique_constraint(&graph, "L", empty_list, &result),
    };
  };

  Fork();
  {
    auto txn = faker.interpreter.current_db_.branch()->Access(memgraph::storage::UNIQUE);
    memgraph::query::DbAccessor dba{txn.get()};
    mgp_graph graph{&dba, memgraph::storage::View::NEW, nullptr, dba.GetStorageMode()};
    for (auto const error : outcomes(graph)) EXPECT_EQ(error, mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);
  }
  {
    auto acc = db->storage()->UniqueAccess();
    memgraph::query::DbAccessor dba{acc.get()};
    mgp_graph graph{&dba, memgraph::storage::View::NEW, nullptr, dba.GetStorageMode()};
    for (auto const error : outcomes(graph)) EXPECT_NE(error, mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);
  }
  mgp_list_destroy(empty_list);
}

// Refused while any branch exists, also from a session on main; allowed again once the last branch is dropped.
TEST_F(VersioningRefusalsTest, BranchExistenceRejectsStorageModeDropGraphAndEnumChanges) {
  faker.Interpret("CREATE ENUM Status VALUES { Good, Bad }");
  faker.Interpret("CREATE (:A {x:1})");
  ASSERT_TRUE(db->version_store()->CreateBranch("b").has_value());
  EXPECT_FALSE(faker.interpreter.current_db_.CurrentVersion().has_value());

  for (const auto &[query, message] : kRefusedWhileBranchesExist) ExpectRefusedWith(faker, query, message);
  EXPECT_EQ(IntRows(faker, "MATCH (n:A) RETURN n.x"), (Rows{{1}}));
  EXPECT_EQ(db->GetStorageMode(), memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL);

  ASSERT_EQ(db->version_store()->DropBranch("b"), memgraph::versioning::DropResult::kDropped);
  faker.Interpret("ALTER ENUM Status ADD VALUE Unknown");
  faker.Interpret("STORAGE MODE IN_MEMORY_ANALYTICAL");
  faker.Interpret("DROP GRAPH");
  EXPECT_EQ(IntRows(faker, "MATCH (n) RETURN count(n)"), (Rows{{0}}));
}

// A branch that startup set aside still owns data these operations would replace.
TEST_F(VersioningRefusalsTest, AnUnavailableBranchKeepsGlobalOperationsRefused) {
  ASSERT_TRUE(db->version_store()->CreateBranch("b").has_value());
  db->version_store()->MarkUnavailable(db->version_store()->Get("b")->info.id, "the write-ahead log is missing");
  for (const auto &[query, message] : kRefusedWhileBranchesExist) ExpectRefusedWith(faker, query, message);
}

// STORAGE MODE checks at Prepare and again under the switch's exclusive hold: a request for the current mode stays a
// no-op with branches, also when one appears after Prepare; a switch is refused once one has.
TEST_F(VersioningRefusalsTest, StorageModeSwitchIsRecheckedForABranchCreatedAfterPrepare) {
  faker.Interpret("CREATE (:A {x:1})");
  ASSERT_TRUE(db->version_store()->CreateBranch("b").has_value());
  faker.Interpret("STORAGE MODE IN_MEMORY_TRANSACTIONAL");
  ASSERT_EQ(db->version_store()->DropBranch("b"), memgraph::versioning::DropResult::kDropped);

  auto [stream, qid] = faker.Prepare("STORAGE MODE IN_MEMORY_TRANSACTIONAL");
  ASSERT_TRUE(db->version_store()->CreateBranch("late").has_value());
  faker.Pull(&stream, {}, qid);
  EXPECT_EQ(IntRows(faker, "MATCH (n:A) RETURN n.x"), (Rows{{1}}));
  ASSERT_EQ(db->version_store()->DropBranch("late"), memgraph::versioning::DropResult::kDropped);

  auto [switching, switching_qid] = faker.Prepare("STORAGE MODE IN_MEMORY_ANALYTICAL");
  ASSERT_TRUE(db->version_store()->CreateBranch("late").has_value());
  try {
    faker.Pull(&switching, {}, switching_qid);
    ADD_FAILURE() << "the storage-mode switch must be refused once a branch exists";
  } catch (const memgraph::query::QueryRuntimeException &e) {
    EXPECT_THAT(e.what(), ::testing::HasSubstr("Cannot switch storage mode while branches exist"));
  }
  EXPECT_EQ(db->GetStorageMode(), memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL);
}

// Branches are not supported with replication in v1: CREATE BRANCH is refused while a replica is registered.
TEST_F(VersioningRefusalsTest, CreateBranchIsRefusedWhileReplicasAreRegistered) {
  repl_state.WithLock([](auto &state) {
    state.GetMainRole().registered_replicas_.emplace_back(memgraph::replication::ReplicationClientConfig{
        .name = "REPLICA", .mode = memgraph::replication_coordination_glue::ReplicationMode::ASYNC});
  });
  EXPECT_EQ(ThrownMessage([&] { faker.Interpret("CREATE BRANCH 'r'"); }),
            memgraph::versioning::kCreateBranchWithReplicas);
  EXPECT_TRUE(db->version_store()->Empty());
}

// A replica registered, or a demotion, while the branch builds is seen by the check after the build, which undoes the
// branch.
TEST_F(VersioningRefusalsTest, CreateBranchUndoesTheBranchWhenReplicationChangesDuringTheBuild) {
  using memgraph::versioning::ReplicationFacts;
  auto *main = static_cast<memgraph::storage::InMemoryStorage *>(db->storage());
  for (auto const &[after_build, message] : {std::pair{ReplicationFacts{.is_main = true, .has_replicas = true},
                                                       memgraph::versioning::kCreateBranchWithReplicas},
                                             std::pair{ReplicationFacts{.is_main = false, .has_replicas = false},
                                                       memgraph::versioning::kBranchesRefusedOnReplica}}) {
    int checks = 0;
    std::optional<memgraph::versioning::VersionStore::Listing> built;
    auto const created = memgraph::versioning::CreateBranch(
        *db->version_store(), *main, "r", std::chrono::seconds{10}, [&, after_build = after_build] {
          if (++checks == 1) return ReplicationFacts{.is_main = true, .has_replicas = false};
          built = db->version_store()->Get("r");
          return after_build;
        });
    ASSERT_FALSE(created) << message;
    EXPECT_EQ(created.error(), message);
    EXPECT_EQ(checks, 2) << message;
    ASSERT_TRUE(built) << message;
    EXPECT_FALSE(db->version_store()->Exists("r")) << message;
    auto const pinned = main->HistoricalAccess(built->fork_ts);
    ASSERT_FALSE(pinned.has_value()) << message;
    EXPECT_EQ(pinned.error(), memgraph::storage::InMemoryStorage::HistoricalAccessError::ForkTimestampNotPinned)
        << message;
    EXPECT_FALSE(std::filesystem::exists(config.durability.storage_directory /
                                         memgraph::versioning::kBranchesDirectory / std::to_string(built->info.id)))
        << message;
  }
}

// With versioning off nothing refuses, as on master: no VersionStore.
TEST_F(VersioningRefusalsTest, VersioningOffLeavesDatabaseGlobalOperationsUnrefused) {
  memgraph::kvstore::KVStore store{data_directory / "off_db_kv"};
  memgraph::storage::Config config{};
  config.durability.storage_directory = data_directory / "off_db";
  config.experimental_versioning = false;
  memgraph::utils::Gatekeeper<memgraph::dbms::Database> gk{std::move(config), &store, "off_db"};
  auto acc = gk.access();
  ASSERT_TRUE(acc);
  ASSERT_EQ((*acc)->version_store(), nullptr);
  InterpreterFaker off{&interpreter_context, *acc};
  EXPECT_NO_THROW(off.Interpret("CREATE ENUM Mood VALUES { Happy, Sad }"));
}

// The chunked scans of USING PARALLEL EXECUTION open the branch storage alone, never the union a branch reads, so a
// branch refuses the directive, whether or not the plan would parallelise.
TEST_F(VersioningRefusalsTest, ParallelExecutionOnABranchIsRefused) {
  memgraph::utils::PriorityThreadPool pool{2, 1};
  interpreter_context.worker_pool = &pool;
  faker.Interpret("CREATE INDEX ON :A(v)");
  faker.Interpret("UNWIND range(1, 50) AS i CREATE (:A {v: i})");
  Fork();

  auto const scan = std::string{"MATCH (n:A) WHERE n.v > 0 RETURN count(n)"};
  UseMain();
  EXPECT_NO_THROW(faker.Interpret("USING PARALLEL EXECUTION " + scan));
  EXPECT_NO_THROW(faker.Interpret("USING PARALLEL EXECUTION RETURN 1"));
  EXPECT_NO_THROW(faker.Interpret("EXPLAIN USING PARALLEL EXECUTION " + scan));
  Attach(faker.interpreter.current_db_, "b");
  for (auto const &query : {"USING PARALLEL EXECUTION " + scan,
                            std::string{"USING PARALLEL EXECUTION RETURN 1"},
                            "PROFILE USING PARALLEL EXECUTION " + scan,
                            "EXPLAIN USING PARALLEL EXECUTION " + scan}) {
    SCOPED_TRACE(query);
    EXPECT_EQ(ThrownMessage([&] { faker.Interpret(query); }), memgraph::versioning::kParallelExecutionOnBranch);
  }
  EXPECT_NO_THROW(faker.Interpret(scan));
  interpreter_context.worker_pool = nullptr;
}
