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

// AI_PLATFORM memory accounting for vector embeddings: reads reconstruct the vector via operator-new,
// charging graph_memory_tracker (AI limit), not the exempt vector_index domain.

#include <gtest/gtest.h>

#include <fmt/format.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <latch>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "cache_properties_flag_guard.hpp"
#include "dbms/constants.hpp"
#include "dbms/database.hpp"
#include "flags/general.hpp"
#include "interpreter_faker.hpp"
#include "license/license.hpp"
#include "memory/db_arena.hpp"
#include "memory/global_memory_control.hpp"
#include "query/db_accessor.hpp"
#include "query/embedding_reads.hpp"
#include "query/exceptions.hpp"
#include "query/interpreter_context.hpp"
#include "query/typed_value.hpp"
#include "replication/state.hpp"
#include "storage/v2/config.hpp"
#include "storage/v2/embedding_read.hpp"
#include "storage/v2/indices/vector_index.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/isolation_level.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/storage_mode.hpp"
#include "storage/v2/vertex_accessor.hpp"
#include "storage/v2/view.hpp"
#include "system/system.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "utils/memory.hpp"
#include "utils/memory_tracker.hpp"
#include "utils/priority_thread_pool.hpp"

using memgraph::storage::PropertyValue;
using memgraph::storage::View;

namespace {

#if USE_JEMALLOC
// graph_memory_tracker moves only on fresh jemalloc extent commits, so the working set must exceed the dirty-page
// slack.
constexpr int kDimBig = 512;
constexpr int kNumVerticesBig = 6000;
constexpr int64_t kOneMiB = 1 << 20;
#endif
constexpr auto kNoHandler = nullptr;

memgraph::storage::Config MakeConfig(
    const std::filesystem::path &dir,
    memgraph::storage::IsolationLevel isolation = memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION,
    memgraph::storage::StorageMode mode = memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL) {
  memgraph::storage::Config config{};
  config.transaction.isolation_level = isolation;
  config.salient.name = memgraph::dbms::kDefaultDB;
  config.salient.storage_mode = mode;
  config.durability.storage_directory = dir;
  config.disk.main_storage_directory = dir / "disk";
  config.gc.type = memgraph::storage::Config::Gc::Type::NONE;
  return config;
}

#if USE_JEMALLOC
int64_t Graph() { return memgraph::utils::graph_memory_tracker.Amount(); }

int64_t VectorIdx() { return memgraph::utils::vector_index_memory_tracker.Amount(); }

int64_t Total() { return memgraph::utils::total_memory_tracker.Amount(); }

void Stabilize(memgraph::dbms::Database *db) {
  db->storage()->FreeMemory();
  db->storage()->FreeMemory();
  memgraph::memory::PurgeUnusedMemory();
}
#endif

memgraph::storage::VectorIndexSpec MakeSpec(memgraph::storage::LabelId label, memgraph::storage::PropertyId prop,
                                            int dim, int count) {
  return memgraph::storage::VectorIndexSpec{
      .index_name = "emb_index",
      .label_filter =
          memgraph::storage::VectorLabelFilter{.mode = memgraph::storage::VectorMatchMode::SINGLE, .ids = {label}},
      .property = prop,
      .metric_kind = unum::usearch::metric_kind_t::cos_k,
      .dimension = static_cast<std::uint16_t>(dim),
      .resize_coefficient = 2,
      .capacity = static_cast<std::uint64_t>(2 * count),
      .scalar_kind = unum::usearch::scalar_kind_t::f32_k,
  };
}

}  // namespace

class AiLicenseEmbeddingTest : public ::testing::Test {
 protected:
  std::filesystem::path data_dir_{std::filesystem::temp_directory_path() / "mg_test_ai_license_embedding"};

  void SetUp() override { std::filesystem::create_directories(data_dir_); }

  void TearDown() override {
    memgraph::license::global_license_checker.DisableTesting();
    std::filesystem::remove_all(data_dir_);
  }

  static void Populate(memgraph::dbms::Database *db, memgraph::storage::LabelId label,
                       memgraph::storage::PropertyId prop, int count, int dim) {
    memgraph::memory::DbArenaScope scope{&db->Arena()};
    auto acc = db->Access();
    for (int i = 0; i < count; ++i) {
      auto v = acc->CreateVertex();
      ASSERT_TRUE(v.AddLabel(label).has_value());
      std::vector<double> embedding(dim, static_cast<double>(i % 7) + 0.5);
      ASSERT_TRUE(v.SetProperty(prop, PropertyValue(embedding)).has_value());
    }
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  static void CreateIndex(memgraph::dbms::Database *db, memgraph::storage::LabelId label,
                          memgraph::storage::PropertyId prop, int dim, int count) {
    memgraph::memory::DbArenaScope scope{&db->Arena()};
    auto acc = db->UniqueAccess();
    ASSERT_TRUE(acc->CreateVectorIndex(MakeSpec(label, prop, dim, count)).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Vertex i holds an embedding whose elements all equal (i % 7) + 0.5 (see Populate).
  struct QueryEnv {
    QueryEnv(const std::filesystem::path &root, const std::string &name, int count, int dim,
             memgraph::storage::IsolationLevel isolation = memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION,
             memgraph::storage::StorageMode mode = memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL)
        : gk{std::make_unique<memgraph::utils::Gatekeeper<memgraph::dbms::Database>>(
              MakeConfig(MakeDir(root / name), isolation, mode))},
          repl_state{memgraph::storage::ReplicationStateRootPath(MakeConfig(root / name))},
          db{*gk->access()},
          interpreter_context{{},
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
          },
          faker{&interpreter_context, db},
          label{db->storage()->NameToLabel("Doc")},
          prop{db->storage()->NameToProperty("emb")} {
      Populate(db.get(), label, prop, count, dim);
      CreateIndex(db.get(), label, prop, dim, count);
    }

    static std::filesystem::path MakeDir(const std::filesystem::path &dir) {
      std::filesystem::create_directories(dir);
      return dir;
    }

    std::unique_ptr<memgraph::utils::Gatekeeper<memgraph::dbms::Database>> gk;
    memgraph::utils::Synchronized<memgraph::replication::ReplicationState, memgraph::utils::RWSpinLock> repl_state;
    memgraph::dbms::DatabaseAccess db;
    memgraph::system::System system_state;
    memgraph::query::InterpreterContext interpreter_context;
    InterpreterFaker faker;
    memgraph::storage::LabelId label;
    memgraph::storage::PropertyId prop;
  };

  template <class Stream>
  static std::vector<std::vector<double>> EmbeddingRows(const Stream &stream) {
    std::vector<std::vector<double>> rows;
    for (const auto &row : stream.GetResults()) {
      auto &out = rows.emplace_back();
      for (const auto &x : row[0].ValueList()) out.push_back(x.ValueDouble());
    }
    return rows;
  }
};

#if USE_JEMALLOC

class AiLicenseEmbeddingMemoryTest : public AiLicenseEmbeddingTest {
 protected:
  void SetUp() override {
    AiLicenseEmbeddingTest::SetUp();
    memgraph::memory::SetHooks();
  }
};

// The exempt index copy stays counted in total, so total carries the embedding twice while a materialized copy is live.
TEST_F(AiLicenseEmbeddingMemoryTest, DoubleCharge_IndexCopyPlusMaterializedCopyBothInTotal) {
  QueryEnv env{data_dir_, "t5", kNumVerticesBig, kDimBig};
  auto &db = env.db;
  const auto prop = env.prop;
  Stabilize(db.get());

  const int64_t retained_bytes = static_cast<int64_t>(kNumVerticesBig) * kDimBig * sizeof(float);
  const int64_t vidx_before = VectorIdx();
  const int64_t graph_before = Graph();
  const int64_t total_before = Total();
  const int64_t storage_before = db->DbStorageMemoryUsage();
  const int64_t dbq_before = db->DbQueryMemoryUsage();

  EXPECT_GT(vidx_before, retained_bytes / 2) << "the exempt vector_index domain holds the embeddings at rest";

  std::vector<PropertyValue> held;
  held.reserve(kNumVerticesBig);
  {
    auto racc = db->Access();
    for (auto v : racc->Vertices(View::OLD)) {
      auto pv = v.GetProperty(prop, View::OLD);
      ASSERT_TRUE(pv.has_value());
      held.push_back(std::move(*pv));
    }
  }

  const int64_t vidx_delta = VectorIdx() - vidx_before;
  const int64_t graph_delta = Graph() - graph_before;
  const int64_t total_delta = Total() - total_before;
  const int64_t storage_delta = db->DbStorageMemoryUsage() - storage_before;
  const int64_t dbq_delta = db->DbQueryMemoryUsage() - dbq_before;

  EXPECT_EQ(held.size(), static_cast<size_t>(kNumVerticesBig));

  EXPECT_LT(vidx_delta, retained_bytes / 8) << "index copy is untouched by reading";
  EXPECT_GT(graph_delta, retained_bytes / 2) << "materialized copy lands in the graph domain";
  EXPECT_GT(total_delta, retained_bytes / 2) << "total_memory_tracker now carries the embedding twice";
  EXPECT_LT(storage_delta, retained_bytes / 8) << "reconstruction does not touch the per-DB storage arena";
  EXPECT_LT(dbq_delta, retained_bytes / 8) << "Reconstruction is not query PMR memory";

  held.clear();
}

// ORDER BY stays within the AI graph cap; RETURN n.emb blows it (proves the cap is tight).
TEST_F(AiLicenseEmbeddingMemoryTest, Variant1Lazy_OrderByBoundedThroughInterpreter) {
  QueryEnv env{data_dir_, "t7", kNumVerticesBig, kDimBig};

  const int64_t retained_bytes = static_cast<int64_t>(kNumVerticesBig) * kDimBig * sizeof(float);
  // Headroom covers the O(N) VectorRef cache but not O(N*dim) materialization.
  const int64_t headroom = 8 * kOneMiB;
  Stabilize(env.db.get());
  const int64_t limit = Graph() + headroom;
  ASSERT_GT(retained_bytes, headroom + 2 * kOneMiB)
      << "materialising every embedding must exceed the cap, so the final RETURN is a real abort";

  memgraph::license::global_license_checker.EnableTesting(memgraph::license::LicenseType::AI_PLATFORM, limit);
  memgraph::utils::MemoryTracker::OutOfMemoryExceptionEnabler enabler;

  // LIMIT keeps the ordering from being optimised away.
  {
    auto stream = env.faker.Interpret("MATCH (n) WITH n ORDER BY n.emb LIMIT 1000000 RETURN count(n) AS c");
    ASSERT_EQ(stream.GetResults().size(), 1u);
    EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), kNumVerticesBig)
        << "every row was sorted by its embedding without exceeding the AI graph cap";
  }

  // Purge so dirty-page slack from the prior query doesn't eat headroom.
  memgraph::memory::PurgeUnusedMemory();
  EXPECT_THROW(env.faker.Interpret("MATCH (n) RETURN n.emb"), memgraph::utils::OutOfMemoryException);
}

// Reading a set of properties in one pass must write what a lookup would have written, so an
// embedding stays a reference. Ordering retains every row, so materialising turns a hold of one
// reference per row into one of dim floats per row, which the cap refuses.
TEST_F(AiLicenseEmbeddingMemoryTest, Variant1Lazy_OnePassLeavesTheEmbeddingAReference) {
  QueryEnv env{data_dir_, "t8", kNumVerticesBig, kDimBig};

  const int64_t retained_bytes = static_cast<int64_t>(kNumVerticesBig) * kDimBig * sizeof(float);
  const int64_t headroom = 8 * kOneMiB;
  Stabilize(env.db.get());
  const int64_t limit = Graph() + headroom;
  ASSERT_GT(retained_bytes, headroom + 2 * kOneMiB)
      << "materialising every embedding must exceed the cap, so a failure here is the cap and not slack";

  memgraph::license::global_license_checker.EnableTesting(memgraph::license::LicenseType::AI_PLATFORM, limit);
  memgraph::utils::MemoryTracker::OutOfMemoryExceptionEnabler enabler;

  // Two properties are what earn the pass for a value a projection keeps. Ordering on the absent
  // one retains every row without ever comparing an embedding, so what is held is the only thing
  // the pass changes.
  auto stream =
      env.faker.Interpret("MATCH (n) WITH n.emb AS e, n.rank AS r ORDER BY r LIMIT 1000000 RETURN count(e) AS c");
  ASSERT_EQ(stream.GetResults().size(), 1u);
  EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), kNumVerticesBig)
      << "every row was ordered and counted without exceeding the AI graph cap";
}

// Every row's map is retained, so an embedding each row holds as a reference costs one reference and
// an embedding each row materialises costs its floats, which the cap refuses.
TEST_F(AiLicenseEmbeddingMemoryTest, Variant1Lazy_PropertiesHoldsAReferencePerRow) {
  QueryEnv env{data_dir_, "t23", kNumVerticesBig, kDimBig};

  const int64_t retained_bytes = static_cast<int64_t>(kNumVerticesBig) * kDimBig * sizeof(float);
  const int64_t headroom = 8 * kOneMiB;
  Stabilize(env.db.get());
  const int64_t limit = Graph() + headroom;
  ASSERT_GT(retained_bytes, headroom + 2 * kOneMiB)
      << "materialising every embedding must exceed the cap, so a refusal here is the cap and not slack";

  memgraph::license::global_license_checker.EnableTesting(memgraph::license::LicenseType::AI_PLATFORM, limit);
  memgraph::utils::MemoryTracker::OutOfMemoryExceptionEnabler enabler;

  // Ordering on the record's id retains every row without reading an embedding to compare, and the
  // limit keeps the ordering from being optimised away.
  auto stream = env.faker.Interpret(
      "MATCH (n) WITH properties(n) AS p, id(n) AS i ORDER BY i LIMIT 1000000 RETURN count(p) AS c");
  ASSERT_EQ(stream.GetResults().size(), 1u);
  EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), kNumVerticesBig)
      << "every row held its properties without exceeding the AI graph cap";
}

TEST_F(AiLicenseEmbeddingMemoryTest, Variant1Lazy_ValuesHoldsAReferencePerRow) {
  QueryEnv env{data_dir_, "t24", kNumVerticesBig, kDimBig};

  const int64_t retained_bytes = static_cast<int64_t>(kNumVerticesBig) * kDimBig * sizeof(float);
  const int64_t headroom = 8 * kOneMiB;
  Stabilize(env.db.get());
  const int64_t limit = Graph() + headroom;
  ASSERT_GT(retained_bytes, headroom + 2 * kOneMiB)
      << "materialising every embedding must exceed the cap, so a refusal here is the cap and not slack";

  memgraph::license::global_license_checker.EnableTesting(memgraph::license::LicenseType::AI_PLATFORM, limit);
  memgraph::utils::MemoryTracker::OutOfMemoryExceptionEnabler enabler;

  auto stream =
      env.faker.Interpret("MATCH (n) WITH values(n) AS vs, id(n) AS i ORDER BY i LIMIT 1000000 RETURN count(vs) AS c");
  ASSERT_EQ(stream.GetResults().size(), 1u);
  EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), kNumVerticesBig)
      << "every row held its values without exceeding the AI graph cap";
}

#endif  // USE_JEMALLOC

// A pass answers what the lookups it replaced answered, embedding included, whichever plan runs.
TEST_F(AiLicenseEmbeddingTest, Variant1Lazy_OnePassAnswersWhatTheLookupsDid) {
  constexpr int kDim = 8;
  QueryEnv env{data_dir_, "t13", 14, kDim};

  // The alias differs per arm because one interpreter caches a plan under the query's text, so
  // arms spelled the same way would both run whichever plan was planned first.
  const auto query = [](std::string_view alias) {
    return fmt::format("MATCH (n) WITH n.emb AS {0}, n.rank AS r RETURN {0} AS e ORDER BY e", alias);
  };

  struct Arm {
    std::vector<std::vector<double>> rows;
    bool planned_a_pass;
  };

  auto run = [&](bool pass, std::string_view alias) {
    CachePropertiesFlagGuard const guard{pass};
    const auto plan = env.faker.Interpret("EXPLAIN " + query(alias));
    bool planned_a_pass = false;
    for (const auto &row : plan.GetResults()) {
      if (std::string_view{row[0].ValueString()}.find("CacheProperties") != std::string_view::npos) {
        planned_a_pass = true;
      }
    }
    return Arm{EmbeddingRows(env.faker.Interpret(query(alias))), planned_a_pass};
  };

  const auto with_pass = run(true, "a");
  const auto without_pass = run(false, "b");

  // Without this the two arms could run one plan and agree about nothing.
  ASSERT_TRUE(with_pass.planned_a_pass) << "the arm that should read the properties in one pass did not";
  ASSERT_FALSE(without_pass.planned_a_pass) << "the arm that should read them one at a time did not";

  ASSERT_EQ(with_pass.rows.size(), 14u);
  for (const auto &row : with_pass.rows) ASSERT_EQ(row.size(), static_cast<size_t>(kDim));
  EXPECT_EQ(with_pass.rows, without_pass.rows);
}

// An UNCOMMITTED SET already updated usearch; a reader (both views, and the writer's own OLD view) must still get
// the committed floats from the delta chain, also after the writer aborts.
TEST_F(AiLicenseEmbeddingTest, Variant1Lazy_MaterializationIgnoresOtherTransactionsUncommittedSet) {
  constexpr int kDim = 8;
  QueryEnv env{data_dir_, "t12", 14, kDim};
  auto &db = env.db;

  auto writer = db->Access();
  auto reader = db->Access();
  auto vertices = writer->Vertices(View::OLD);
  auto it = vertices.begin();
  ASSERT_NE(it, vertices.end());
  const auto gid = (*it).Gid();
  auto wvertex = *it;
  const std::vector<double> uncommitted(kDim, 42.0);
  ASSERT_TRUE(wvertex.SetProperty(env.prop, PropertyValue(uncommitted)).has_value());

  auto rvertex = reader->FindVertex(gid, View::OLD);
  ASSERT_TRUE(rvertex);
  auto *mem = memgraph::utils::NewDeleteResource();
  for (const auto view : {View::OLD, View::NEW}) {
    const memgraph::query::TypedValue ref{memgraph::query::VectorRefValue{*rvertex, env.prop, view}, mem};
    const auto floats = ref.ReadVectorRef();
    ASSERT_EQ(floats.size(), static_cast<size_t>(kDim));
    EXPECT_FLOAT_EQ(floats.front(), 0.5F)
        << "reader must see the committed embedding, not the other transaction's uncommitted SET";
  }

  // The writer's own OLD view must also take the pre-SET floats from the delta, not usearch (which holds 42.0).
  {
    const memgraph::query::TypedValue own{memgraph::query::VectorRefValue{wvertex, env.prop, View::OLD}, mem};
    const auto floats = own.ReadVectorRef();
    ASSERT_EQ(floats.size(), static_cast<size_t>(kDim));
    EXPECT_FLOAT_EQ(floats.front(), 0.5F)
        << "OLD-view ref must materialize the committed embedding, not the same-transaction overwrite";
  }

  writer->Abort();
  const memgraph::query::TypedValue ref{memgraph::query::VectorRefValue{*rvertex, env.prop, View::OLD}, mem};
  EXPECT_FLOAT_EQ(ref.ReadVectorRef().front(), 0.5F);
}

// Write plans must stay eager (EvaluationContext::lazy_vector_refs): a lazy ref held across a rewrite/delete
// would re-read storage and miss the original vector.
TEST_F(AiLicenseEmbeddingTest, Variant1Lazy_WritePlansStayEager) {
  constexpr int kCount = 3;
  constexpr int kSmallDim = 8;
  const std::vector<std::vector<double>> originals = {
      std::vector<double>(kSmallDim, 0.5), std::vector<double>(kSmallDim, 1.5), std::vector<double>(kSmallDim, 2.5)};

  const std::vector<std::string> queries = {
      "MATCH (n:Doc) WITH n, n.emb AS e REMOVE n.emb RETURN e ORDER BY e",
      "MATCH (n:Doc) WITH n, n.emb AS e SET n.emb = [x IN range(1, 8) | 42.0] RETURN e ORDER BY e",
      "MATCH (n:Doc) WITH n, n.emb AS e DETACH DELETE n RETURN e ORDER BY e",
  };
  int case_no = 0;
  for (const auto &query : queries) {
    QueryEnv env{data_dir_, "t13_" + std::to_string(case_no++), kCount, kSmallDim};
    auto stream = env.faker.Interpret(query);
    EXPECT_EQ(EmbeddingRows(stream), originals) << query;
  }
}

// The three conditions that let an embedding stay a reference, each asked of the one question that
// decides it. The queries elsewhere in this file reach the same answer by running a plan; this holds
// the answer itself, so a change to any one term shows up without a plan to read it through.
TEST_F(AiLicenseEmbeddingTest, Variant1Lazy_WhatLetsAnEmbeddingStayAReference) {
  using memgraph::query::EmbeddingsMayStayReferences;
  using RWType = memgraph::query::plan::ReadWriteTypeChecker::RWType;

  QueryEnv env{data_dir_, "t14b", 4, 8};

  {
    auto acc = env.db->Access();
    memgraph::query::DbAccessor dba{acc.get()};
    ASSERT_TRUE(dba.CanHoldLazyVectorRefs()) << "this fixture is meant to allow references";

    EXPECT_TRUE(EmbeddingsMayStayReferences(RWType::R, &dba));

    // A plan that writes resolves a reference after the write, which answers with what the write
    // left rather than what the read would have seen.
    EXPECT_FALSE(EmbeddingsMayStayReferences(RWType::W, &dba));
    EXPECT_FALSE(EmbeddingsMayStayReferences(RWType::RW, &dba));

    // A plan is this only when no operator in it reads, as in `RETURN 1`, so there is no record a
    // reference could be resolved against.
    EXPECT_FALSE(EmbeddingsMayStayReferences(RWType::NONE, &dba));

    // Nothing to resolve a reference against.
    EXPECT_FALSE(EmbeddingsMayStayReferences(RWType::R, nullptr));
  }

  // The index a reference would name is gone, so there is nothing left to read one from. Dropping it
  // needs every reader closed, which is why each accessor above has already gone out of scope.
  {
    auto unique_acc = env.db->UniqueAccess();
    ASSERT_TRUE(unique_acc->DropVectorIndex("emb_index").has_value());
    ASSERT_TRUE(unique_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = env.db->Access();
    memgraph::query::DbAccessor dba{acc.get()};
    EXPECT_FALSE(EmbeddingsMayStayReferences(RWType::R, &dba));
  }
}

// Lazy refs are only legal when IsSnapshotStable(); elsewhere reads stay eager with identical results.
TEST_F(AiLicenseEmbeddingTest, Variant1Lazy_SnapshotStableGateAndReadsUnderEveryMode) {
  struct Case {
    memgraph::storage::IsolationLevel isolation;
    memgraph::storage::StorageMode mode;
    bool stable;
  };

  using memgraph::storage::IsolationLevel;
  using memgraph::storage::StorageMode;
  const Case cases[] = {
      {IsolationLevel::SNAPSHOT_ISOLATION, StorageMode::IN_MEMORY_TRANSACTIONAL, true},
      {IsolationLevel::READ_COMMITTED, StorageMode::IN_MEMORY_TRANSACTIONAL, false},
      {IsolationLevel::READ_UNCOMMITTED, StorageMode::IN_MEMORY_TRANSACTIONAL, false},
      {IsolationLevel::SNAPSHOT_ISOLATION, StorageMode::IN_MEMORY_ANALYTICAL, false},
  };
  int case_no = 0;
  for (const auto &c : cases) {
    SCOPED_TRACE(case_no);
    QueryEnv env{data_dir_, "t14_" + std::to_string(case_no++), 14, 8, c.isolation, c.mode};
    {
      auto acc = env.db->Access();
      memgraph::query::DbAccessor dba{acc.get()};
      EXPECT_EQ(dba.IsSnapshotStable(), c.stable);
      EXPECT_EQ(dba.CanHoldLazyVectorRefs(), c.stable);
    }
    auto stream = env.faker.Interpret("MATCH (n:Doc) WITH n ORDER BY n.emb RETURN DISTINCT n.emb AS e");
    const auto rows = EmbeddingRows(stream);
    ASSERT_EQ(rows.size(), 7u);
    for (size_t i = 0; i < rows.size(); ++i) {
      EXPECT_EQ(rows[i], std::vector<double>(8, static_cast<double>(i) + 0.5));
    }
    if (c.stable) {
      {
        auto unique_acc = env.db->UniqueAccess();
        ASSERT_TRUE(unique_acc->DropVectorIndex("emb_index").has_value());
        ASSERT_TRUE(unique_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
      }
      auto acc = env.db->Access();
      memgraph::query::DbAccessor dba{acc.get()};
      EXPECT_TRUE(dba.IsSnapshotStable());
      EXPECT_FALSE(dba.CanHoldLazyVectorRefs());
    }
  }
}

// A VectorRef must compare, order, hash and test emptiness like its list. The embedding is [0.5, 0.5, 0.5, 0.5]
// (exact in float and double).
TEST_F(AiLicenseEmbeddingTest, Variant1Lazy_BehavesLikeItsListInRelations) {
  QueryEnv env{data_dir_, "t16", 1, 4};

  struct Row {
    const char *literal;
    bool equal;
    bool embedding_less;
    int64_t distinct;
  };

  const Row table[] = {
      {"[0.5, 0.5, 0.5, 0.5]", true, false, 1},
      {"[0.5, 0.5, 0.5]", false, false, 2},           // prefix: e is longer, so greater
      {"[0.5, 0.5, 0.5, 0.5, 0.5]", false, true, 2},  // longer: e is a prefix, so less
      {"[0.5, 0.5, 0.5, 1.5]", false, true, 2},
      {"[0.5, 0.5, 0.5, 0.25]", false, false, 2},
  };
  for (const auto &row : table) {
    SCOPED_TRACE(row.literal);
    const std::string lit = row.literal;
    {
      auto s = env.faker.Interpret("MATCH (n:Doc) WITH n.emb AS e RETURN e = " + lit + " AS eq, e < " + lit +
                                   " AS lt, isEmpty(e) AS emp");
      ASSERT_EQ(s.GetResults().size(), 1u);
      EXPECT_EQ(s.GetResults()[0][0].ValueBool(), row.equal);
      EXPECT_EQ(s.GetResults()[0][1].ValueBool(), row.embedding_less);
      EXPECT_FALSE(s.GetResults()[0][2].ValueBool()) << "isEmpty(VectorRef) must read the materialized list";
    }
    {
      auto s = env.faker.Interpret("MATCH (n:Doc) WITH n.emb AS e UNWIND [e, " + lit +
                                   "] AS x RETURN count(DISTINCT x) AS c");
      EXPECT_EQ(s.GetResults().at(0)[0].ValueInt(), row.distinct) << "hash/equivalence in an aggregation";
    }
  }

  auto s = env.faker.Interpret(
      "MATCH (n:Doc) WITH n.emb AS e UNWIND [[0.5, 0.5, 0.5, 1.5], e, [0.5, 0.5, 0.5], "
      "[0.5, 0.5, 0.5, 0.5, 0.5], [0.5, 0.5, 0.5, 0.25]] AS x RETURN x ORDER BY x");
  const std::vector<std::vector<double>> sorted = {
      {0.5, 0.5, 0.5}, {0.5, 0.5, 0.5, 0.25}, {0.5, 0.5, 0.5, 0.5}, {0.5, 0.5, 0.5, 0.5, 0.5}, {0.5, 0.5, 0.5, 1.5}};
  EXPECT_EQ(EmbeddingRows(s), sorted);

  // Nested refs (`[n.emb]` keeps VectorRef elements), mixed sides, two distinct refs: every result equals the
  // same query over literal lists.
  QueryEnv nested_env{data_dir_, "t16_nested", 1, 4};
  nested_env.faker.Interpret("CREATE (:Doc {emb: [0.5, 0.5, 0.5, 0.25]})");
  const std::string kA = "[0.5, 0.5, 0.5, 0.5]";
  const std::string kB = "[0.5, 0.5, 0.5, 0.25]";
  const std::string ref_prefix =
      "MATCH (n:Doc), (m:Doc) WHERE n.emb[3] = 0.5 AND m.emb[3] = 0.25 WITH n.emb AS a, m.emb AS b ";
  const std::string lit_prefix = "WITH " + kA + " AS a, " + kB + " AS b ";

  const auto render = [](this const auto &self, const memgraph::communication::bolt::Value &v) -> std::string {
    using enum memgraph::communication::bolt::Value::Type;
    if (v.type() == Null) return "null";
    if (v.type() == Bool) return v.ValueBool() ? "true" : "false";
    if (v.type() == Int) return std::to_string(v.ValueInt());
    if (v.type() == Double) return std::to_string(v.ValueDouble());
    if (v.type() == List) {
      std::string out = "[";
      for (const auto &x : v.ValueList()) out += self(x) + ",";
      return out + "]";
    }
    return "?";
  };
  const auto run = [&](const std::string &query) {
    auto stream = nested_env.faker.Interpret(query);
    std::string out;
    for (const auto &row : stream.GetResults()) {
      for (const auto &cell : row) out += render(cell) + ";";
      out += "|";
    }
    return out;
  };
  // `tail` starts with a clause that may reference a and b; `ref` binds them to embeddings, `lit` to equal lists.
  const auto expect_same = [&](const std::string &tail) {
    SCOPED_TRACE(tail);
    const auto from_refs = run(ref_prefix + tail);
    EXPECT_EQ(from_refs, run(lit_prefix + tail));
    EXPECT_FALSE(from_refs.empty());
    return from_refs;
  };

  std::vector<std::string> exprs = {
      "[a] = [b]",
      "[a] = [a]",
      "[a] < [b]",
      "[b] < [a]",
      "[a] < [a]",
      "[a, 1] = [b, 1]",
      "[a, 1] = [a, 1]",
      "[a, 1] < [b, 1]",
      "[b, 1] < [a, 1]",
      "[a, [b]] = [a, [b]]",
      "[[a], b] < [[b], a]",
      "a = b",
      "a < b",
      "b < a",
      "a = a",
      "a < a",
  };
  for (const char *lit : {"[0.5, 0.5, 0.5, 0.5]",
                          "[0.5, 0.5, 0.5, 0.25]",
                          "[0.5, 0.5, 0.5, 1]",
                          "[0.5, 0.5, 0.5, 0]",
                          "[0.5, 0.5, 0.5, null]",
                          "[0.5, 0.5, 0.5]",
                          "[0.5, 0.5, 0.5, 0.5, 0.5]",
                          "[0.5, 0.5, 0.5, 0.5, null]"}) {
    for (const char *ref : {"a", "b"}) {
      for (const char *op : {"=", "<"}) {
        exprs.push_back(std::string{ref} + " " + op + " " + lit);
        exprs.push_back(std::string{lit} + " " + op + " " + ref);
        exprs.push_back("[" + std::string{ref} + "] " + op + " [" + lit + "]");
      }
    }
  }
  for (const auto &expr : exprs) expect_same("RETURN " + expr + " AS r");

  // Pin the aliasing-sensitive results to absolute values, not only to the literal-list twin.
  EXPECT_EQ(expect_same("RETURN a = b AS r"), "false;|");
  EXPECT_EQ(expect_same("RETURN b < a AS r"), "true;|");
  EXPECT_EQ(expect_same("RETURN [a, 1] < [b, 1] AS r"), "false;|");
  EXPECT_EQ(expect_same("RETURN [b, 1] < [a, 1] AS r"), "true;|");

  // ORDER BY over nested and mixed values; the literal side is listed in reverse to force a real sort.
  const std::string ordered = "ORDER BY x RETURN size(x) AS s, x[-1] AS l";
  EXPECT_EQ(run(ref_prefix + "UNWIND [[a], [b]] AS x WITH x " + ordered),
            run("WITH " + kA + " AS a, " + kB + " AS b UNWIND [[b], [a]] AS x WITH x " + ordered));
  EXPECT_EQ(run(ref_prefix + "UNWIND [[a, 1], [b, 1], [a, 0]] AS x WITH x ORDER BY x RETURN x[1] AS i, x[0][-1] AS l"),
            "1;0.250000;|0;0.500000;|1;0.500000;|");
  expect_same(
      "UNWIND [[0.5, 0.5, 0.5, null], a, [0.5, 0.5, 0.5], [0.5, 0.5, 0.5, 1], b, [0.5, 0.5, 0.5, 0.5, 0.5]] AS x "
      "WITH x ORDER BY x RETURN size(x) AS s, x[-1] AS l");

  // hash / equivalence: refs and their equal lists collapse into one group, at depth too
  EXPECT_EQ(expect_same("UNWIND [a, " + kA + ", b, " + kB + ", a] AS x RETURN count(DISTINCT x) AS c"), "2;|");
  EXPECT_EQ(expect_same("UNWIND [[a], [" + kA + "], [b], [" + kB + "]] AS x WITH DISTINCT x RETURN count(*) AS c"),
            "2;|");
  EXPECT_EQ(expect_same("UNWIND [[a, 1], [" + kA + ", 1], [b, 1], [" + kB +
                        ", 1], [a, 2]] AS x RETURN count(DISTINCT x) AS c"),
            "3;|");
  EXPECT_EQ(
      expect_same("UNWIND [a, " + kA + ", b, " + kB + "] AS x WITH x, count(*) AS c RETURN count(*) AS g, max(c) AS m"),
      "2;2;|");

  // ref-vs-ref: vertex i holds (i % 7) + 0.5, so vertices 0 and 7 are equal and the rest differ.
  QueryEnv pair_env{data_dir_, "t16_pairs", 8, 4};
  for (const char *op : {"=", "<"}) {
    SCOPED_TRACE(op);
    const std::string o = op;
    auto refs = pair_env.faker.Interpret("MATCH (a:Doc), (b:Doc) WITH a.emb AS x, b.emb AS y WHERE x " + o +
                                         " y RETURN count(*) AS c");
    EXPECT_EQ(refs.GetResults().at(0)[0].ValueInt(), o == "=" ? 10 : 27);
  }

  // Type names in errors match the eager list, not an internal "vector".
  for (const auto &[query, expected] :
       {std::pair<const char *, const char *>{"MATCH (n:Doc) RETURN CASE WHEN n.emb THEN 1 ELSE 0 END", "got list"},
        {"MATCH (n:Doc) RETURN n.emb - 1", "list and int"}}) {
    SCOPED_TRACE(query);
    try {
      env.faker.Interpret(query);
      ADD_FAILURE() << "expected a type error";
    } catch (const memgraph::query::QueryException &e) {
      EXPECT_NE(std::string{e.what()}.find(expected), std::string::npos) << e.what();
      EXPECT_EQ(std::string{e.what()}.find("vector"), std::string::npos) << e.what();
    }
  }
}

// TypedValue::IsPropertyValue on a VectorRef: an index equality seek with an embedding as lookup value must work.
TEST_F(AiLicenseEmbeddingTest, Variant1Lazy_EmbeddingAsIndexSeekValue) {
  QueryEnv env{data_dir_, "t17", 1, 4};
  auto &faker = env.faker;
  faker.Interpret("CREATE (:B {p: [0.5, 0.5, 0.5, 0.5]}), (:B {p: [0.5, 0.5, 0.5, 0.25]})");
  const std::string query = "MATCH (a:Doc) WITH a LIMIT 1 MATCH (b:B) WHERE b.p = a.emb RETURN count(b) AS c";

  EXPECT_EQ(faker.Interpret(query).GetResults().at(0)[0].ValueInt(), 1) << "without an index";

  faker.Interpret("CREATE INDEX ON :B(p)");
  std::string plan;
  for (const auto &row : faker.Interpret("EXPLAIN " + query).GetResults()) plan += row[0].ValueString() + "\n";
  ASSERT_NE(plan.find("ScanAllByLabelProperties"), std::string::npos) << plan;
  EXPECT_EQ(faker.Interpret(query).GetResults().at(0)[0].ValueInt(), 1) << "through the label-property index";
}

TEST_F(AiLicenseEmbeddingTest, Variant1Lazy_PropertiesAndValuesStayListIdentical) {
  constexpr int kCount = 3;
  constexpr int kSmallDim = 8;
  QueryEnv env{data_dir_, "t20", kCount, kSmallDim};

  std::vector<std::vector<double>> expected;
  for (int i = 0; i < kCount; ++i) expected.emplace_back(kSmallDim, static_cast<double>(i) + 0.5);

  for (const char *expr : {"n.emb", "properties(n).emb", "values(n)[0]", "n{.*}.emb"}) {
    SCOPED_TRACE(expr);
    auto stream = env.faker.Interpret(std::string("MATCH (n:Doc) RETURN ") + expr + " ORDER BY n.emb[0]");
    EXPECT_EQ(EmbeddingRows(stream), expected);
  }
}

// keys(n) names a record's properties, so a property whose value lives in a vector index is named
// like any other. The name is all the function reads, which is what lets it read the record without
// rebuilding an embedding it never returns.
TEST_F(AiLicenseEmbeddingTest, KeysNamesAnIndexBackedProperty) {
  QueryEnv env{data_dir_, "t22", 1, 8};
  env.faker.Interpret("MATCH (n:Doc) SET n.title = 'a'");

  auto stream = env.faker.Interpret("MATCH (n:Doc) UNWIND keys(n) AS k RETURN k ORDER BY k");

  std::vector<std::string> named;
  for (const auto &row : stream.GetResults()) named.push_back(row[0].ValueString());
  EXPECT_EQ(named, (std::vector<std::string>{"emb", "title"}));
}

TEST_F(AiLicenseEmbeddingTest, Variant1Lazy_EdgeEmbeddingReadsThroughIndex) {
  QueryEnv env{data_dir_, "t21", 1, 4};
  env.faker.Interpret(
      "CREATE (:X)-[:E {emb: [3.0, 13.0, 23.0, 33.0]}]->(:X), (:X)-[:E {emb: [1.0, 11.0, 21.0, 31.0]}]->(:X), "
      "(:X)-[:E {emb: [2.0, 12.0, 22.0, 32.0]}]->(:X)");
  env.faker.Interpret(R"(CREATE VECTOR EDGE INDEX edge_emb ON :E(emb) WITH CONFIG {"dimension": 4, "capacity": 10})");

  const std::vector<std::vector<double>> expected = {
      {1.0, 11.0, 21.0, 31.0}, {2.0, 12.0, 22.0, 32.0}, {3.0, 13.0, 23.0, 33.0}};

  auto rows = EmbeddingRows(env.faker.Interpret("MATCH ()-[r:E]->() RETURN r.emb"));
  std::ranges::sort(rows);
  EXPECT_EQ(rows, expected);

  auto stream = env.faker.Interpret("MATCH ()-[r:E]->() RETURN r.emb[0] AS x ORDER BY x");
  ASSERT_EQ(stream.GetResults().size(), 3u);
  for (size_t i = 0; i < 3; ++i) EXPECT_EQ(stream.GetResults()[i][0].ValueDouble(), static_cast<double>(i) + 1.0);
}

// A pass reads a relationship's record as it reads a node's, so an edge holding an embedding
// answers what its lookups did whichever plan runs.
TEST_F(AiLicenseEmbeddingTest, Variant1Lazy_OnePassAnswersWhatTheLookupsDidForAnEdge) {
  QueryEnv env{data_dir_, "t22", 1, 4};
  env.faker.Interpret(
      "CREATE (:X)-[:E {emb: [3.0, 13.0, 23.0, 33.0], tag: 3}]->(:X), "
      "(:X)-[:E {emb: [1.0, 11.0, 21.0, 31.0], tag: 1}]->(:X), "
      "(:X)-[:E {emb: [2.0, 12.0, 22.0, 32.0], tag: 2}]->(:X)");
  env.faker.Interpret(R"(CREATE VECTOR EDGE INDEX edge_emb ON :E(emb) WITH CONFIG {"dimension": 4, "capacity": 10})");

  // Two properties of one relationship, which is what earns the projection a pass. The alias
  // differs per arm because one interpreter caches a plan under the query's text.
  const auto query = [](std::string_view alias) {
    return fmt::format("MATCH ()-[r:E]->() WITH r.emb AS {0}, r.tag AS t RETURN {0} AS e ORDER BY t", alias);
  };

  struct Arm {
    std::vector<std::vector<double>> rows;
    bool planned_a_pass;
  };

  auto run = [&](bool pass, std::string_view alias) {
    CachePropertiesFlagGuard const guard{pass};
    const auto plan = env.faker.Interpret("EXPLAIN " + query(alias));
    bool planned_a_pass = false;
    for (const auto &row : plan.GetResults()) {
      if (std::string_view{row[0].ValueString()}.find("CacheProperties") != std::string_view::npos) {
        planned_a_pass = true;
      }
    }
    return Arm{EmbeddingRows(env.faker.Interpret(query(alias))), planned_a_pass};
  };

  const auto with_pass = run(true, "a");
  const auto without_pass = run(false, "b");

  ASSERT_TRUE(with_pass.planned_a_pass) << "the arm that should read the properties in one pass did not";
  ASSERT_FALSE(without_pass.planned_a_pass) << "the arm that should read them one at a time did not";

  const std::vector<std::vector<double>> expected = {
      {1.0, 11.0, 21.0, 31.0}, {2.0, 12.0, 22.0, 32.0}, {3.0, 13.0, 23.0, 33.0}};
  EXPECT_EQ(with_pass.rows, expected);
  EXPECT_EQ(with_pass.rows, without_pass.rows);
}

// For TSan: parallel plans materializing shared lazy refs, and readers holding lazy refs across sort/dedup
// while a writer overwrites the same embeddings.
TEST_F(AiLicenseEmbeddingTest, Variant1Lazy_ConcurrentReadersWritersAndParallelPlans) {
  constexpr int kCount = 300;
  constexpr int kSmallDim = 8;
  QueryEnv env{data_dir_, "t18", kCount, kSmallDim};

#ifdef MG_ENTERPRISE
  {
    memgraph::license::global_license_checker.EnableTesting(memgraph::license::LicenseType::ENTERPRISE);
    memgraph::utils::PriorityThreadPool pool{3, 1};
    env.interpreter_context.worker_pool = &pool;

    std::vector<double> expected_sorted;
    for (int i = 0; i < kCount; ++i) expected_sorted.push_back(static_cast<double>(i % 7) + 0.5);
    std::ranges::sort(expected_sorted);

    auto first_of = [&](const auto &v) {
      const auto &list = v.ValueList();
      EXPECT_EQ(list.size(), static_cast<size_t>(kSmallDim));
      for (const auto &x : list) EXPECT_EQ(x.ValueDouble(), list.front().ValueDouble());
      return list.front().ValueDouble();
    };
    auto expect_parallel = [&](const auto &stream, const std::string &query) {
      EXPECT_FALSE(stream.GetSummary().contains("notifications")) << "fell back to serial execution: " << query;
    };

    {
      const std::string q = "USING PARALLEL EXECUTION MATCH (n:Doc) RETURN n.emb ORDER BY n.emb";
      auto stream = env.faker.Interpret(q);
      expect_parallel(stream, q);
      ASSERT_EQ(stream.GetResults().size(), static_cast<size_t>(kCount));
      std::vector<double> got;
      for (const auto &row : stream.GetResults()) got.push_back(first_of(row[0]));
      EXPECT_EQ(got, expected_sorted);
    }
    {
      const std::string q = "USING PARALLEL EXECUTION MATCH (n:Doc) RETURN count(DISTINCT n.emb)";
      auto stream = env.faker.Interpret(q);
      expect_parallel(stream, q);
      ASSERT_EQ(stream.GetResults().size(), 1u);
      EXPECT_EQ(stream.GetResults()[0][0].ValueInt(), 7);
    }
    {
      const std::string q = "USING PARALLEL EXECUTION MATCH (n:Doc) RETURN collect(n.emb)";
      auto stream = env.faker.Interpret(q);
      expect_parallel(stream, q);
      ASSERT_EQ(stream.GetResults().size(), 1u);
      std::vector<double> got;
      for (const auto &v : stream.GetResults()[0][0].ValueList()) got.push_back(first_of(v));
      std::ranges::sort(got);
      EXPECT_EQ(got, expected_sorted);
    }
    {
      const std::string q = "USING PARALLEL EXECUTION MATCH (n:Doc) RETURN n.emb AS e, count(*) AS c ORDER BY e";
      auto stream = env.faker.Interpret(q);
      expect_parallel(stream, q);
      ASSERT_EQ(stream.GetResults().size(), 7u);
      int64_t total = 0;
      double prev = -1;
      for (const auto &row : stream.GetResults()) {
        const double e = first_of(row[0]);
        EXPECT_GT(e, prev);
        prev = e;
        total += row[1].ValueInt();
      }
      EXPECT_EQ(total, kCount);
    }
    env.interpreter_context.worker_pool = nullptr;
  }
#endif

  constexpr int kReaders = 3;
  constexpr int kReaderIterations = 20;
  constexpr int kWriterIterations = 40;

  auto write_query = [&](int iteration) {
    const std::string value = std::to_string(100 + iteration) + ".25";
    std::string list = "[";
    for (int i = 0; i < kSmallDim; ++i) list += (i ? "," : "") + value;
    list += "]";
    return "MATCH (n:Doc) WHERE id(n) % 5 = 0 SET n.emb = " + list;
  };

  std::vector<std::unique_ptr<InterpreterFaker>> reader_fakers;
  for (int i = 0; i < kReaders; ++i) {
    reader_fakers.push_back(std::make_unique<InterpreterFaker>(&env.interpreter_context, env.db));
  }
  InterpreterFaker writer_faker{&env.interpreter_context, env.db};

  std::atomic<int> violations{0};
  std::atomic<int> reader_errors{0};
  std::atomic<int> writer_conflicts{0};
  std::atomic<int> writes_committed{0};
  std::latch start{kReaders + 1};

  auto uniform = [&](const auto &v, double &out) {
    const auto &list = v.ValueList();
    if (list.size() != static_cast<size_t>(kSmallDim)) return false;
    out = list.front().ValueDouble();
    return std::ranges::all_of(list, [&](const auto &x) { return x.ValueDouble() == out; });
  };

  auto reader = [&](InterpreterFaker &faker) {
    start.arrive_and_wait();
    for (int it = 0; it < kReaderIterations; ++it) {
      try {
        {
          auto stream = faker.Interpret("MATCH (n:Doc) WITH n ORDER BY n.emb RETURN n.emb");
          if (stream.GetResults().size() != static_cast<size_t>(kCount)) violations.fetch_add(1);
          double prev = -1;
          for (const auto &row : stream.GetResults()) {
            double cur = 0;
            if (!uniform(row[0], cur) || cur < prev) violations.fetch_add(1);
            prev = cur;
          }
        }
        {
          auto stream = faker.Interpret("MATCH (n:Doc) RETURN DISTINCT n.emb");
          std::vector<double> seen;
          for (const auto &row : stream.GetResults()) {
            double cur = 0;
            if (!uniform(row[0], cur)) violations.fetch_add(1);
            seen.push_back(cur);
          }
          std::ranges::sort(seen);
          if (std::ranges::adjacent_find(seen) != seen.end()) violations.fetch_add(1);
        }
        {
          auto stream = faker.Interpret("MATCH (n:Doc) RETURN count(DISTINCT n.emb)");
          if (stream.GetResults().size() != 1 || stream.GetResults()[0][0].ValueInt() < 1 ||
              stream.GetResults()[0][0].ValueInt() > kCount) {
            violations.fetch_add(1);
          }
        }
      } catch (const std::exception &) {
        reader_errors.fetch_add(1);
      }
    }
  };

  auto writer = [&] {
    start.arrive_and_wait();
    for (int it = 0; it < kWriterIterations; ++it) {
      try {
        writer_faker.Interpret(write_query(it));
        writes_committed.fetch_add(1);
      } catch (const std::exception &) {
        writer_conflicts.fetch_add(1);
      }
    }
  };

  {
    std::vector<std::jthread> threads;
    for (auto &faker : reader_fakers) threads.emplace_back(reader, std::ref(*faker));
    threads.emplace_back(writer);
  }

  EXPECT_EQ(violations.load(), 0) << "a reader saw a torn, unsorted, duplicated or wrong-sized embedding";
  EXPECT_EQ(reader_errors.load(), 0);
  EXPECT_GT(writes_committed.load(), 0) << "writer never committed; conflicts=" << writer_conflicts.load();
}
