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

// VMState unit tests: deduplication of yielded binding tuples.

#include <array>

#include <gtest/gtest.h>

#include "planner/pattern/vm/state.hpp"
#include "planner/pattern/vm/types.hpp"

namespace memgraph::planner::core {

using namespace pattern::vm;

namespace {

auto TwoSlotState() -> VMState {
  VMState state;
  state.reset({.num_eclass_regs = 1, .num_enode_regs = 1, .num_slots = 2});
  return state;
}

}  // namespace

TEST(PatternVM_State, BindingAlwaysSucceeds) {
  auto state = TwoSlotState();
  state.bind(0, EClassId{100});
  state.bind(0, EClassId{100});
  EXPECT_EQ(state.get(0), EClassId{100});
}

TEST(PatternVM_State, YieldsEachTupleOnce) {
  auto state = TwoSlotState();
  pattern::MatchArena arena;
  state.bind(0, EClassId{100});
  state.bind(1, EClassId{200});
  EXPECT_TRUE(state.yield_into(arena).has_value());
  EXPECT_FALSE(state.yield_into(arena).has_value());

  state.bind(1, EClassId{201});
  EXPECT_TRUE(state.yield_into(arena).has_value());
  state.bind(1, EClassId{200});
  EXPECT_FALSE(state.yield_into(arena).has_value());
}

// A reset gives up the arena along with the offsets into it, so the pool a
// rule reuses may be cleared between two executions. This is the order the
// engine runs them in.
TEST(PatternVM_State, ArenaMayBeClearedAcrossAReset) {
  auto state = TwoSlotState();
  pattern::MatchArena arena;
  state.bind(0, EClassId{100});
  state.bind(1, EClassId{200});
  ASSERT_TRUE(state.yield_into(arena).has_value());

  state.reset({.num_eclass_regs = 1, .num_enode_regs = 1, .num_slots = 2});
  arena.clear();

  state.bind(0, EClassId{100});
  state.bind(1, EClassId{200});
  auto const again = state.yield_into(arena);
  ASSERT_TRUE(again.has_value());
  EXPECT_EQ(arena.bindings(*again, 2)[1], EClassId{200});
}

#ifndef NDEBUG
// A yield reports an arena cleared while the set it indexes is non-empty.
TEST(PatternVM_State, ClearingTheArenaMidExecutionIsRejected) {
  auto state = TwoSlotState();
  pattern::MatchArena arena;
  state.bind(0, EClassId{100});
  state.bind(1, EClassId{200});
  ASSERT_TRUE(state.yield_into(arena).has_value());

  arena.clear();

  state.bind(1, EClassId{201});
  EXPECT_DEATH((void)state.yield_into(arena), "yielded set still held offsets");
}
#endif

TEST(PatternVM_State, TuplesCompareSlotBySlot) {
  auto state = TwoSlotState();
  pattern::MatchArena arena;
  state.bind(0, EClassId{100});
  state.bind(1, EClassId{200});
  EXPECT_TRUE(state.yield_into(arena).has_value());
  state.bind(0, EClassId{200});
  state.bind(1, EClassId{100});
  EXPECT_TRUE(state.yield_into(arena).has_value());
}

TEST(PatternVM_State, ARepeatedTupleLeavesTheArenaUnchanged) {
  auto state = TwoSlotState();
  pattern::MatchArena arena;
  state.bind(0, EClassId{100});
  state.bind(1, EClassId{200});
  ASSERT_TRUE(state.yield_into(arena).has_value());
  EXPECT_EQ(arena.size(), 2u);
  EXPECT_FALSE(state.yield_into(arena).has_value());
  EXPECT_EQ(arena.size(), 2u);
}

TEST(PatternVM_State, ResetForgetsYieldedTuples) {
  auto state = TwoSlotState();
  pattern::MatchArena arena;
  state.bind(0, EClassId{100});
  state.bind(1, EClassId{200});
  EXPECT_TRUE(state.yield_into(arena).has_value());
  state.reset({.num_eclass_regs = 1, .num_enode_regs = 1, .num_slots = 2});
  state.bind(0, EClassId{100});
  state.bind(1, EClassId{200});
  EXPECT_TRUE(state.yield_into(arena).has_value());
}

}  // namespace memgraph::planner::core
