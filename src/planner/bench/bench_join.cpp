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

#include "bench_rewrite.hpp"

using namespace memgraph::planner::bench;

// ============================================================================
// Join Strategies
// ============================================================================
//
// Compares join strategies for multi-pattern rules, each timed as one rewrite
// pass over a fresh graph (see TimeOnePass):
// - HashJoinShared: Patterns share variables, O(n) matches via hash-join
// - HashJoinWide: Few shared x values, O(n²/k) matches where k = unique x's
// - Cartesian: No shared variables, O(n²) matches (worst case)

static void BM_JoinHashShared(benchmark::State &state) {
  auto const num_nodes = state.range(0);
  auto const rules = TestRuleSet::Build(RuleMergeAddMul());
  TimeOnePass(state, BatchFor(2 * num_nodes), [&](TestEGraph &g) { BuildAddMulPairs(g, num_nodes); }, rules);
  state.SetItemsProcessed(state.iterations() * num_nodes);
}

BENCHMARK(BM_JoinHashShared)
    ->Name("Join/HashShared")
    ->Args({kSmall})
    ->Args({kMedium})
    ->Args({kLarge})
    ->Args({kXLarge})
    ->ArgNames({"nodes"})
    ->Iterations(30)
    ->UseManualTime()
    ->Unit(benchmark::kMicrosecond);

static void BM_JoinHashWide(benchmark::State &state) {
  auto const num_nodes = state.range(0);
  auto const num_unique_x = std::max(int64_t{1}, num_nodes / 10);
  auto const rules = TestRuleSet::Build(RuleWideJoin());
  TimeOnePass(
      state, BatchFor(2 * num_nodes), [&](TestEGraph &g) { BuildAddMulFewSharedX(g, num_nodes, num_unique_x); }, rules);
  auto const matches_per_x = num_nodes / num_unique_x;
  state.SetItemsProcessed(state.iterations() * matches_per_x * matches_per_x * num_unique_x);
}

BENCHMARK(BM_JoinHashWide)
    ->Name("Join/HashWide")
    ->Args({kSmall})
    ->Args({kMedium})
    ->Args({500})
    ->ArgNames({"nodes"})
    ->Iterations(30)
    ->UseManualTime()
    ->Unit(benchmark::kMicrosecond);

static void BM_JoinCartesian(benchmark::State &state) {
  auto const num_nodes = state.range(0);
  auto const rules = TestRuleSet::Build(RuleCartesian());
  TimeOnePass(state, BatchFor(2 * num_nodes), [&](TestEGraph &g) { BuildAddNegDisjoint(g, num_nodes); }, rules);
  state.SetItemsProcessed(state.iterations());
}

BENCHMARK(BM_JoinCartesian)
    ->Name("Join/Cartesian")
    ->Args({kSmall})
    ->Args({kMedium})
    ->Args({500})
    ->ArgNames({"nodes"})
    ->Iterations(30)
    ->UseManualTime()
    ->Unit(benchmark::kMicrosecond);
