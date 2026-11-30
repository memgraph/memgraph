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

#pragma once

#include <benchmark/benchmark.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <vector>

namespace memgraph::planner::bench {

/// Times `run` over inputs `make` builds, without pausing the timer per input:
/// each iteration builds a batch of inputs, reads the clock once before and
/// once after running all of them, and frees them untimed. Pausing and
/// resuming Google Benchmark's timer instead costs a few hundred nanoseconds
/// per input, more than the work in a small refresh or index update.
///
/// Register with `UseManualTime()`: each iteration reports the mean time of one
/// run over its batch. And with a fixed `Iterations(n)`: the reported time
/// excludes building the inputs, so a time budget would build far more of them
/// than it times.
template <typename Make, typename Run>
void TimeBatched(benchmark::State &state, std::size_t batch_size, Make &&make, Run &&run) {
  std::vector<std::invoke_result_t<Make &>> inputs;
  inputs.reserve(batch_size);
  for (auto _ : state) {
    for (std::size_t i = 0; i < batch_size; ++i) inputs.push_back(make());
    auto const start = std::chrono::steady_clock::now();
    for (auto &input : inputs) run(input);
    auto const elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - start);
    state.SetIterationTime(elapsed.count() / static_cast<double>(batch_size));
    inputs.clear();
  }
}

/// A batch big enough to amortise the two clock reads over small inputs, and
/// small enough that its inputs stay in cache until they run: a large input
/// gets a batch of its own, as Criterion's batched iteration gives the Rust
/// benchmarks. A batch of large inputs runs the first ones cold, after the
/// later ones have pushed them out, and times the cache, not the work.
constexpr auto BatchFor(std::int64_t elements) -> std::size_t {
  constexpr std::int64_t kBudget = 1 << 12;
  return static_cast<std::size_t>(std::clamp<std::int64_t>(kBudget / std::max<std::int64_t>(elements, 1), 1, 256));
}

}  // namespace memgraph::planner::bench
