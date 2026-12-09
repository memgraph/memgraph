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

// Expanding one hub vertex with kEdges base OUT edges, per edge: BM_BranchOutEdges runs the sequence of
// VertexAccessor::BranchEdges (src/query/vertex_accessor.cpp) on a branch forked from main; BM_MainOutEdges expands the
// same hub on main, as the reference.
//   main   0: properties_on_edges (heavy edges)   1: no properties on edges   2: light edges
//   state  0: no overlay on the hub   1: label-only overlay   2: one base edge deleted
//          3: kDeletes base edges deleted, ascending gid order   4: the same edges deleted in random order
//   cold   1: the caches are flushed before each timed expansion   0: warm
// Timed per iteration: the expansion and one pass over every surviving edge triple; the context is not.

#include <benchmark/benchmark.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <memory>
#include <numeric>
#include <optional>
#include <random>
#include <vector>

#include "memory/db_arena.hpp"
#include "storage/v2/edge_accessor.hpp"
#include "storage/v2/expanded_edges.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/vertex_accessor.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "utils/logging.hpp"
#include "versioning/branch_engine.hpp"
#include "versioning_core_from_fork.hpp"

namespace {

namespace ms = memgraph::storage;
namespace mv = memgraph::versioning;

constexpr int64_t kEdges = 1'000'000;
constexpr int64_t kDestinations = 1000;
constexpr int64_t kEdgesPerTransaction = 100'000;
constexpr size_t kDeletes = 1000;
constexpr size_t kEvictBytes = size_t{512} << 20;

ms::Config MakeConfig(int64_t main_kind) {
  ms::Config config;
  config.gc = {.type = ms::Config::Gc::Type::NONE};
  config.salient.items.properties_on_edges = main_kind != 1;
  // The storage asserts that light edges need properties on edges.
  config.salient.items.storage_light_edge = main_kind == 2;
  return config;
}

struct Fixture {
  Fixture(int64_t main_kind, bool fork) : properties_on_edges(main_kind != 1) {
    pool = std::make_unique<memgraph::memory::ArenaPool>(&tracker);
    scope = std::make_unique<memgraph::memory::DbArenaScope>(pool.get());
    main = std::make_unique<ms::InMemoryStorage>(MakeConfig(main_kind),
                                                 std::nullopt,
                                                 std::make_unique<ms::PlanInvalidatorDefault>(),
                                                 memgraph::metrics::DatabaseMetricHandles{},
                                                 nullptr,
                                                 pool.get());
    auto const edge_type = main->NameToEdgeType("E");
    {
      auto acc = main->Access(ms::WRITE);
      hub = acc->CreateVertex().Gid();
      for (int64_t i = 0; i < kDestinations; ++i) dests.push_back(acc->CreateVertex().Gid());
      MG_ASSERT(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    }
    edges.reserve(kEdges);
    for (int64_t created = 0; created < kEdges; created += kEdgesPerTransaction) {
      auto acc = main->Access(ms::WRITE);
      auto hub_acc = acc->FindVertex(hub, ms::View::NEW);
      std::vector<ms::VertexAccessor> dest_accs;
      for (auto const gid : dests) dest_accs.push_back(*acc->FindVertex(gid, ms::View::NEW));
      for (int64_t i = created; i < created + kEdgesPerTransaction; ++i) {
        auto edge = acc->CreateEdge(&*hub_acc, &dest_accs[i % kDestinations], edge_type);
        MG_ASSERT(edge.has_value());
        edges.push_back(edge->Gid());
      }
      MG_ASSERT(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    }
    if (fork) {
      fork_ts = main->RegisterForkPin();
      auto built = memgraph::tests::versioning_core::CoreFromFork(*main, fork_ts, /*branch_id=*/0);
      MG_ASSERT(built.has_value());
      core = std::move(*built);
      forked = true;
    }
  }

  ~Fixture() {
    core.reset();
    if (forked) main->ReleaseForkPin(fork_ts);
    main.reset();
    scope.reset();
    pool.reset();
  }

  Fixture(const Fixture &) = delete;
  Fixture &operator=(const Fixture &) = delete;

  // Puts the hub in the given branch state, committed. The deleted edges are the same set for states 3 and 4.
  void ApplyState(int64_t branch_state) {
    if (branch_state == 0) return;
    auto ctx = core->Access(ms::WRITE);
    if (branch_state == 1) {
      auto v = ctx->ResolveVertex(hub, ms::View::NEW);
      MG_ASSERT(v && ctx->AddLabel(*v, main->NameToLabel("L")).has_value());
    } else {
      std::vector<size_t> order(edges.size());
      std::iota(order.begin(), order.end(), size_t{0});
      std::mt19937_64 rng{42};
      std::ranges::shuffle(order, rng);
      order.resize(branch_state == 2 ? 1 : kDeletes);
      if (branch_state == 3) std::ranges::sort(order);
      for (auto const index : order) {
        auto edge = ctx->ResolveEdge(edges[index], hub, ms::View::NEW);
        MG_ASSERT(edge && ctx->DeleteBaseEdge(*edge).has_value());
      }
    }
    MG_ASSERT(ctx->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  memgraph::utils::MemoryTracker tracker;
  std::unique_ptr<memgraph::memory::ArenaPool> pool;
  std::unique_ptr<memgraph::memory::DbArenaScope> scope;
  std::unique_ptr<ms::InMemoryStorage> main;
  std::shared_ptr<mv::BranchCore> core;
  uint64_t fork_ts{0};
  bool forked{false};
  bool properties_on_edges;
  ms::Gid hub;
  std::vector<ms::Gid> dests;
  std::vector<ms::Gid> edges;
};

void EvictCaches() {
  static std::vector<uint8_t> buffer(kEvictBytes);
  for (size_t i = 0; i < buffer.size(); i += 64) buffer[i] = static_cast<uint8_t>(buffer[i] + 1);
  benchmark::ClobberMemory();
}

// One pass over every surviving triple, reading the far vertex and the edge as a query would. Returns their count.
size_t Consume(ms::ExpandedEdges &edges, bool properties_on_edges) {
  size_t count = 0;
  uint64_t sum = 0;
  edges.Retain([&](ms::EdgeTriple const &triple) {
    auto const &[edge_type, far, edge] = triple;
    sum += far->gid.AsUint() + (properties_on_edges ? edge.ptr->gid.AsUint() : edge.gid.AsUint());
    ++count;
    return true;
  });
  benchmark::DoNotOptimize(sum);
  return count;
}

// `expand` returns the surviving edge count of one timed expansion.
template <typename Prepare, typename Expand>
void Run(benchmark::State &state, bool cold, Prepare prepare, Expand expand) {
  {
    auto warm = prepare();
    if (!cold) benchmark::DoNotOptimize(expand(warm));
  }
  double total_seconds = 0;
  size_t surviving = 0;
  for (auto _ : state) {
    auto ctx = prepare();
    if (cold) EvictCaches();
    auto const start = std::chrono::steady_clock::now();
    surviving = expand(ctx);
    auto const stop = std::chrono::steady_clock::now();
    auto const seconds = std::chrono::duration<double>(stop - start).count();
    state.SetIterationTime(seconds);
    total_seconds += seconds;
  }
  MG_ASSERT(surviving > 0);
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * surviving));
  state.counters["edges"] = static_cast<double>(surviving);
  state.counters["ns_per_edge"] = total_seconds * 1e9 / static_cast<double>(state.iterations() * surviving);
}

// range(0) main, range(1) state, range(2) cold.
void BM_BranchOutEdges(benchmark::State &state) {
  Fixture fixture{state.range(0), true};
  fixture.ApplyState(state.range(1));

  struct Reader {
    std::unique_ptr<mv::BranchContext> ctx;
    std::optional<ms::VertexAccessor> hub;
  };

  auto prepare = [&] {
    Reader reader{.ctx = fixture.core->Access(ms::READ)};
    reader.hub = reader.ctx->ResolveVertex(fixture.hub, ms::View::NEW);
    MG_ASSERT(reader.hub.has_value());
    return reader;
  };
  // The BranchEdges sequence for a base vertex expanded OUT with no edge-type or dest filter and no hops limit.
  // BranchEdges is not called: it takes the query layer's VertexAccessor.
  auto expand = [&](Reader &reader) -> size_t {
    auto const plan = reader.ctx->DirectExpansion(*reader.hub, ms::EdgeDirection::OUT, ms::View::NEW);
    MG_ASSERT(plan.has_value());
    auto expanded = reader.hub->OutEdges(plan->view);
    MG_ASSERT(expanded.has_value());
    if (!plan->deleted.empty() || !plan->natives.empty()) {
      int64_t expanded_count = 0;
      expanded->edges.Retain([&](ms::EdgeTriple const &triple) {
        auto const &[edge_type, far, edge] = triple;
        if (plan->deleted.Contains(edge)) return false;
        ++expanded_count;
        return true;
      });
      benchmark::DoNotOptimize(expanded_count);
    }
    return Consume(expanded->edges, fixture.properties_on_edges);
  };
  Run(state, state.range(2) != 0, prepare, expand);
}

void BM_MainOutEdges(benchmark::State &state) {
  Fixture fixture{state.range(0), false};

  struct Reader {
    std::unique_ptr<ms::Storage::Accessor> acc;
    std::optional<ms::VertexAccessor> hub;
  };

  auto prepare = [&] {
    Reader reader{.acc = fixture.main->Access(ms::READ)};
    reader.hub = reader.acc->FindVertex(fixture.hub, ms::View::OLD);
    MG_ASSERT(reader.hub.has_value());
    return reader;
  };
  auto expand = [&](Reader &reader) -> size_t {
    auto expanded = reader.hub->OutEdges(ms::View::OLD);
    MG_ASSERT(expanded.has_value());
    return Consume(expanded->edges, fixture.properties_on_edges);
  };
  Run(state, state.range(1) != 0, prepare, expand);
}

void Common(benchmark::internal::Benchmark *bench, int64_t cold) {
  bench->UseManualTime()
      ->Iterations(cold != 0 ? 10 : 20)
      ->Repetitions(3)
      ->ReportAggregatesOnly(true)
      ->Unit(benchmark::kMillisecond);
}

void BranchArgs(benchmark::internal::Benchmark *bench, int64_t cold) {
  bench->ArgNames({"main", "state", "cold"})->ArgsProduct({{0, 1, 2}, {0, 1, 2, 3, 4}, {cold}});
  Common(bench, cold);
}

void MainArgs(benchmark::internal::Benchmark *bench, int64_t cold) {
  bench->ArgNames({"main", "cold"})->ArgsProduct({{0, 1, 2}, {cold}});
  Common(bench, cold);
}

BENCHMARK(BM_BranchOutEdges)->Apply([](benchmark::internal::Benchmark *b) { BranchArgs(b, 0); });
BENCHMARK(BM_BranchOutEdges)->Apply([](benchmark::internal::Benchmark *b) { BranchArgs(b, 1); });
BENCHMARK(BM_MainOutEdges)->Apply([](benchmark::internal::Benchmark *b) { MainArgs(b, 0); });
BENCHMARK(BM_MainOutEdges)->Apply([](benchmark::internal::Benchmark *b) { MainArgs(b, 1); });

}  // namespace

BENCHMARK_MAIN();
