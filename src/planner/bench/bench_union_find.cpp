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

import memgraph.planner.core.union_find;

#include <memory>
#include <vector>

#include <benchmark/benchmark.h>

#include "bench_batched.hpp"

constexpr auto kRangeLow = 64;
constexpr auto kRangeHigh = 1024 * 4;

namespace {

using memgraph::planner::core::UnionFind;
using memgraph::planner::core::UnionFindContext;

void BM_UnionFind_MakeSet(benchmark::State &state) {
  UnionFind uf;
  for (auto _ : state) {  // NOLINT(clang-analyzer-deadcode.DeadStores)
    uf.Clear();
    for (int i = 0; i < state.range(0); ++i) {
      benchmark::DoNotOptimize(uf.MakeSet());
    }
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * state.range(0));
  state.SetComplexityN(state.range(0));
}

void BM_UnionFind_Find(benchmark::State &state) {
  UnionFind uf;
  std::vector<uint32_t> ids;

  ids.reserve(state.range(0));
  for (int i = 0; i < state.range(0); ++i) {
    ids.push_back(uf.MakeSet());
  }

  // Create some unions to make find work harder
  for (int i = 0; i < state.range(0) / 2; ++i) {
    uf.UnionSets(ids[i], ids[i + state.range(0) / 2]);
  }

  for (auto _ : state) {  // NOLINT(clang-analyzer-deadcode.DeadStores)
    for (auto id : ids) {
      benchmark::DoNotOptimize(uf.Find(id));
    }
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations() * ids.size()));
  state.SetComplexityN(state.range(0));
}

void BM_UnionFind_Find_OnAChain(benchmark::State &state) {
  UnionFind uf;
  std::vector<uint32_t> ids;

  ids.reserve(state.range(0));
  for (int i = 0; i < state.range(0); ++i) {
    ids.push_back(uf.MakeSet());
  }

  for (size_t i = 0; i < (state.range(0) - 1); ++i) {
    uf.UnionSets(ids[i], ids[i + 1]);
  }

  for (auto _ : state) {  // NOLINT(clang-analyzer-deadcode.DeadStores)
    // Benchmark find on the first element (should trigger path halving)
    for (int i = 0; i < 1000; ++i) {
      benchmark::DoNotOptimize(uf.Find(ids[0]));
    }
  }
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * 1000);
  state.SetComplexityN(state.range(0));
}

/// `n` singleton sets and their ids.
struct Singletons {
  UnionFind uf;
  std::vector<uint32_t> ids;

  explicit Singletons(int64_t n) {
    ids.reserve(n);
    for (int64_t i = 0; i < n; ++i) ids.push_back(uf.MakeSet());
  }
};

void BM_UnionFind_Union(benchmark::State &state) {
  auto const n = state.range(0);
  memgraph::planner::bench::TimeBatched(
      state,
      memgraph::planner::bench::BatchFor(n),
      [&] { return std::make_unique<Singletons>(n); },
      [](auto &input) {
        for (size_t i = 0; i + 1 < input->ids.size(); ++i) {
          benchmark::DoNotOptimize(input->uf.UnionSets(input->ids[i], input->ids[i + 1]));
        }
      });
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * n);
  state.SetComplexityN(n);
}

void BM_UnionFind_BulkUnion(benchmark::State &state) {
  UnionFindContext ctx;
  auto const size = state.range(0);
  memgraph::planner::bench::TimeBatched(
      state,
      memgraph::planner::bench::BatchFor(size),
      [&] { return std::make_unique<Singletons>(size); },
      [&](auto &input) {
        input->uf.UnionSets(input->ids, ctx);
        benchmark::DoNotOptimize(input->uf);
      });
  state.SetComplexityN(size);
  state.SetItemsProcessed(static_cast<int64_t>(state.iterations()) * size);
}

}  // namespace

BENCHMARK(BM_UnionFind_MakeSet)->Name("UnionFind/MakeSet")->Range(kRangeLow, kRangeHigh)->ArgName("n")->Complexity();
BENCHMARK(BM_UnionFind_Find)->Name("UnionFind/Find")->Range(kRangeLow, kRangeHigh)->ArgName("n")->Complexity();
BENCHMARK(BM_UnionFind_Find_OnAChain)
    ->Name("UnionFind/Find_OnAChain")
    ->Range(kRangeLow, kRangeHigh)
    ->ArgName("n")
    ->Complexity();
BENCHMARK(BM_UnionFind_Union)
    ->Name("UnionFind/Union")
    ->Range(kRangeLow, kRangeHigh)
    ->ArgName("n")
    ->Iterations(30)
    ->UseManualTime()
    ->Complexity();
BENCHMARK(BM_UnionFind_BulkUnion)
    ->Name("UnionFind/BulkUnion")
    ->Range(kRangeLow, kRangeHigh)
    ->ArgName("n")
    ->Iterations(30)
    ->UseManualTime()
    ->Complexity();
