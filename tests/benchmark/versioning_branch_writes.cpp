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

// Branch writes of base vertices, per vertex: the first write of a vertex creates its overlay (cold), later ones find
// it (warm). Main rewrites every vertex `history` times after the fork, which is what a base lookup by gid walks.
//   SetProperty        a vertex the caller resolved by gid, then one property write
//   VertexForWrite     the branch-storage vertex a write goes to, by gid alone (recovery, edge creation by gid)
//   CreateEdge         a branch-created edge between two base vertices, by gid

#include <benchmark/benchmark.h>

#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <vector>

#include "memory/db_arena.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/property_value.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "utils/logging.hpp"
#include "utils/uuid.hpp"
#include "versioning/branch_engine.hpp"
#include "versioning_core_from_fork.hpp"

namespace {

namespace ms = memgraph::storage;
namespace mv = memgraph::versioning;

constexpr int64_t kVertices = 50'000;

struct Fixture {
  explicit Fixture(int64_t history) {
    pool = std::make_unique<memgraph::memory::ArenaPool>(&tracker);
    scope = std::make_unique<memgraph::memory::DbArenaScope>(pool.get());
    ms::Config config;
    config.gc = {.type = ms::Config::Gc::Type::NONE};
    directory =
        std::filesystem::temp_directory_path() / ("versioning_branch_writes_" + memgraph::utils::GenerateUUID());
    config.durability.storage_directory = directory;
    config.durability.root_data_directory = directory;
    config.durability.snapshot_wal_mode = ms::Config::Durability::SnapshotWalMode::PERIODIC_SNAPSHOT_WITH_WAL;
    main = std::make_unique<ms::InMemoryStorage>(config,
                                                 std::nullopt,
                                                 std::make_unique<ms::PlanInvalidatorDefault>(),
                                                 memgraph::metrics::DatabaseMetricHandles{},
                                                 nullptr,
                                                 pool.get());
    property = main->NameToProperty("p");
    edge_type = main->NameToEdgeType("E");
    {
      auto acc = main->Access(ms::WRITE);
      for (int64_t i = 0; i < kVertices; ++i) {
        auto v = acc->CreateVertex();
        MG_ASSERT(v.SetProperty(property, ms::PropertyValue{i}).has_value());
        gids.push_back(v.Gid());
      }
      MG_ASSERT(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    }
    fork_ts = main->RegisterForkPin();
    auto built = memgraph::tests::versioning_core::BranchFromFork(*main, fork_ts, /*branch_id=*/0);
    MG_ASSERT(built.has_value());
    branch = std::move(*built);
    for (int64_t round = 0; round < history; ++round) {
      auto acc = main->Access(ms::WRITE);
      for (auto const gid : gids) {
        auto v = acc->FindVertex(gid, ms::View::NEW);
        MG_ASSERT(v && v->SetProperty(property, ms::PropertyValue{-round}).has_value());
      }
      MG_ASSERT(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    }
  }

  ~Fixture() {
    branch.reset();
    main->ReleaseForkPin(fork_ts);
    main.reset();
    scope.reset();
    pool.reset();
    std::error_code ec;
    std::filesystem::remove_all(directory, ec);
  }

  Fixture(const Fixture &) = delete;
  Fixture &operator=(const Fixture &) = delete;

  // Gives every vertex an overlay, committed.
  void Warm() {
    auto ctx = branch->core()->Access(branch, ms::WRITE);
    for (auto const gid : gids) {
      auto v = ctx->ResolveVertex(gid, ms::View::NEW);
      MG_ASSERT(v && ctx->SetProperty(*v, property, ms::PropertyValue{1}).has_value());
    }
    MG_ASSERT(ctx->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  std::filesystem::path directory;
  memgraph::utils::MemoryTracker tracker;
  std::unique_ptr<memgraph::memory::ArenaPool> pool;
  std::unique_ptr<memgraph::memory::DbArenaScope> scope;
  std::unique_ptr<ms::InMemoryStorage> main;
  std::shared_ptr<mv::Branch> branch;
  uint64_t fork_ts{0};
  ms::PropertyId property;
  ms::EdgeTypeId edge_type;
  std::vector<ms::Gid> gids;
};

// state.range(0): main's post-fork rewrites of each vertex; state.range(1): 1 if every vertex has an overlay already.
void BM_SetProperty(benchmark::State &state) {
  Fixture fixture{state.range(0)};
  if (state.range(1) != 0) fixture.Warm();
  auto ctx = fixture.branch->core()->Access(fixture.branch, ms::WRITE);
  size_t i = 0;
  for (auto _ : state) {
    auto v = ctx->ResolveVertex(fixture.gids[i++], ms::View::NEW);
    auto written = ctx->SetProperty(*v, fixture.property, ms::PropertyValue{2});
    benchmark::DoNotOptimize(written);
  }
}

void BM_VertexForWrite(benchmark::State &state) {
  Fixture fixture{state.range(0)};
  if (state.range(1) != 0) fixture.Warm();
  auto ctx = fixture.branch->core()->Access(fixture.branch, ms::WRITE);
  size_t i = 0;
  for (auto _ : state) {
    auto v = ctx->VertexForWrite(fixture.gids[i++]);
    benchmark::DoNotOptimize(v);
  }
}

void BM_CreateEdge(benchmark::State &state) {
  Fixture fixture{state.range(0)};
  if (state.range(1) != 0) fixture.Warm();
  auto ctx = fixture.branch->core()->Access(fixture.branch, ms::WRITE);
  size_t i = 0;
  for (auto _ : state) {
    auto from = ctx->VertexForWrite(fixture.gids[i]);
    auto to = ctx->VertexForWrite(fixture.gids[(i + 1) % fixture.gids.size()]);
    ++i;
    auto edge = ctx->CreateEdge(&*from, &*to, fixture.edge_type);
    benchmark::DoNotOptimize(edge);
  }
}

void Args(benchmark::internal::Benchmark *bench) {
  bench->ArgNames({"history", "warm"})
      ->ArgsProduct({{0, 8}, {0, 1}})
      ->Iterations(kVertices - 1)
      ->Repetitions(5)
      ->ReportAggregatesOnly(true)
      ->Unit(benchmark::kNanosecond);
}

BENCHMARK(BM_SetProperty)->Apply(Args);
BENCHMARK(BM_VertexForWrite)->Apply(Args);
BENCHMARK(BM_CreateEdge)->Apply(Args);

}  // namespace

BENCHMARK_MAIN();
