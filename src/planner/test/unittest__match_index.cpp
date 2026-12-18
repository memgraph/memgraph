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

// Tests for the symbol index the VM iterates for root candidates: what the
// index contains, rather than how the matcher behaves.

#include <gtest/gtest.h>

#include <array>

#include <boost/unordered/unordered_flat_set.hpp>

#include <span>
#include <vector>

#include <algorithm>

#include "planner/pattern/vm/compiler.hpp"
#include "planner/pattern/vm/executor.hpp"
#include "test_egraph_fixture.hpp"
#include "test_support/patterns.hpp"

namespace memgraph::planner::core {

using namespace test;

namespace {

/// Every id the index reports for `sym`, in no particular order.
auto EntriesFor(TestMatcherIndex const &index, Op sym) -> std::vector<EClassId> {
  auto const ids = index.eclasses_for_symbol(sym);
  return {ids.begin(), ids.end()};
}

class MatchIndexTest : public EGraphTestBase {};

// Driven through the incremental update, the path saturation takes: a full
// rebuild comes out canonical whatever the index held before.
TEST_F(MatchIndexTest, MergedAwayIdIsNotReportedAfterIncrementalUpdate) {
  auto const f_a = node(Op::F, leaf(Op::A));
  auto const f_b = node(Op::F, leaf(Op::B));
  matcher.rebuild_index();  // in sync with the graph before the merge
  ASSERT_EQ(EntriesFor(matcher, Op::F).size(), 2U);

  auto const survivor = merge(f_a, f_b);
  egraph.rebuild(proc_ctx_);

  // The sequence a saturation pass runs.
  matcher.retire(egraph.retired_eclasses());
  auto const updated = std::array{survivor};
  matcher.rebuild_index(std::span<EClassId const>{updated});

  auto const entries = EntriesFor(matcher, Op::F);
  ASSERT_EQ(entries.size(), 1U);
  EXPECT_EQ(entries.front(), egraph.find(f_a));
}

// Retiring alone, as a pass does after merges that created nothing, keeps
// every symbol the merged classes held indexed under the class that remains.
// One of the two ids is absorbed, so this holds whichever survives.
TEST_F(MatchIndexTest, RetireKeepsTheAbsorbedClassSymbols) {
  auto const a = leaf(Op::A);
  auto const f_b = node(Op::F, leaf(Op::B));
  matcher.rebuild_index();

  merge(a, f_b);
  egraph.rebuild(proc_ctx_);
  matcher.retire(egraph.retired_eclasses());

  auto const merged = egraph.find(a);
  EXPECT_EQ(EntriesFor(matcher, Op::A), std::vector{merged});
  EXPECT_EQ(EntriesFor(matcher, Op::F), std::vector{merged});
}

// Several ids absorbed into one class leave that class indexed once.
TEST_F(MatchIndexTest, RetiringSeveralIdsOfOneClassIndexesItOnce) {
  auto const f_a = node(Op::F, leaf(Op::A));
  auto const f_b = node(Op::F, leaf(Op::B));
  auto const f_c = node(Op::F, leaf(Op::C));
  matcher.rebuild_index();

  merge(f_a, f_b);
  merge(f_b, f_c);
  egraph.rebuild(proc_ctx_);
  ASSERT_EQ(egraph.retired_eclasses().size(), 2U);
  matcher.retire(egraph.retired_eclasses());

  EXPECT_EQ(EntriesFor(matcher, Op::F), std::vector{egraph.find(f_a)});
}

// A symbol's list stays ascending when one update both gives an older class a
// symbol and brings in enough new symbols for the index to grow.
TEST_F(MatchIndexTest, ListsStayAscendingWhenAnUpdateAddsManySymbols) {
  // Merged once, so it keeps its id when the B e-node is merged in below.
  auto const older = merge(leaf(Op::A), leaf(Op::A, 1));
  auto const newer = leaf(Op::B);
  egraph.rebuild(proc_ctx_);
  matcher.rebuild_index();
  ASSERT_LT(egraph.find(older), newer);

  merge(older, leaf(Op::B, 1));
  auto updated = std::vector{egraph.find(older)};
  for (int symbol = 64; symbol < 128; ++symbol) updated.push_back(leaf(static_cast<Op>(symbol)));
  egraph.rebuild(proc_ctx_);
  matcher.retire(egraph.retired_eclasses());
  matcher.rebuild_index(updated);

  EXPECT_EQ(EntriesFor(matcher, Op::B), (std::vector{egraph.find(older), newer}));
}

// A merged class is one root candidate, which is what lets the symbol-rooted
// loop drop its duplicate suppression.
TEST_F(MatchIndexTest, MergedClassIsOneRootCandidate) {
  auto const a = leaf(Op::A);
  auto const b = leaf(Op::B);
  auto const f_a = node(Op::F, a);
  auto const f_b = node(Op::F, b);
  matcher.rebuild_index();

  auto const survivor = merge(f_a, f_b);
  egraph.rebuild(proc_ctx_);
  matcher.retire(egraph.retired_eclasses());
  auto const updated = std::array{survivor};
  matcher.rebuild_index(std::span<EClassId const>{updated});

  pattern::vm::PatternsCompiler<Op> compiler;
  auto const compiled = compiler.compile(std::array{TestPattern::build(Op::F, {pattern::dsl::Var{kVarX}})});

  pattern::EMatchContext ctx;
  std::vector<pattern::PatternMatch> matches;
  pattern::vm::VMExecutor<Op, NoAnalysis> executor{egraph};
  executor.execute(compiled, matcher, ctx.arena(), matches);

  pattern::MatchBindings bindings(compiled.var_slots(), ctx.arena());
  std::vector<EClassId> bound;
  for (auto const &match : matches) bound.push_back(bindings.match(match)[kVarX]);
  std::ranges::sort(bound);

  EXPECT_EQ(
      bound,
      (std::vector<EClassId>{std::min(egraph.find(a), egraph.find(b)), std::max(egraph.find(a), egraph.find(b))}));
}

}  // namespace
}  // namespace memgraph::planner::core
