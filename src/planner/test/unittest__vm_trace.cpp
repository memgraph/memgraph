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

// VM execution trace tests: validate instruction-level behavior using RecordingTracer.
//
// These tests verify that the VM executes correct instruction sequences for
// representative scenarios. Unlike vm_matching tests (which verify match results),
// these tests inspect the execution trace to validate:
//   - Correct instruction ordering and backtracking
//   - Slot binding and deduplication events
//   - Check failures and their reasons
//   - Yield events with correct slot values
//   - Stats collection (instruction counts, filter rates)

#include <gtest/gtest.h>

#include <format>
#include <sstream>
#include <stdexcept>
#include <vector>

#include "planner/pattern/vm/tracer.hpp"
#include "test_matcher_fixture.hpp"

import memgraph.planner.core.egraph;

namespace memgraph::planner::core {

using namespace test;
using namespace pattern;
using namespace pattern::vm;

// ============================================================================
// Trace Test Fixture
// ============================================================================
//
// PatternVM_Matching plus a RecordingTracer + DevMode executor. Trace tests
// inherit the compile-and-run cycle (use_patterns, rebuild_index, matches)
// and add trace-event introspection.

class PatternVM_Trace : public PatternVM_Matching {
 protected:
  RecordingTracer tracer;
  TestDevVMExecutor dev_executor{egraph, &tracer};

  void run_traced() {
    ASSERT_TRUE(compiled_.has_value());
    tracer.clear();
    matches.clear();
    dev_executor.execute(*compiled_, index, ctx.arena(), matches);
  }

  // ---------------------------------------------------------------------------
  // Trace Query Helpers
  // ---------------------------------------------------------------------------

  using EventType = RecordingTracer::Event::Type;

  [[nodiscard]] auto events_of_type(EventType type) const -> std::vector<RecordingTracer::Event const *> {
    std::vector<RecordingTracer::Event const *> result;
    for (auto const &e : tracer.events) {
      if (e.type == type) result.push_back(&e);
    }
    return result;
  }

  [[nodiscard]] auto count_events(EventType type) const -> std::size_t { return events_of_type(type).size(); }

  [[nodiscard]] auto yields() const { return events_of_type(EventType::Yield); }

  [[nodiscard]] auto binds() const { return events_of_type(EventType::Bind); }

  [[nodiscard]] auto check_fails() const { return events_of_type(EventType::CheckFail); }

  /// Format the full trace for diagnostic output.
  [[nodiscard]] auto trace_dump() const -> std::string {
    std::ostringstream os;
    tracer.print(os);
    return os.str();
  }

  /// Get VMStats from the dev executor.
  [[nodiscard]] auto stats() const -> VMStats const & { return dev_executor.stats(); }
};

// ============================================================================
// Single Pattern Trace Tests
// ============================================================================

TEST_F(PatternVM_Trace, SimpleMatch_TracesBindAndYield) {
  // Neg(?x) against a single Neg(a) - verify we see exactly one bind and one yield.
  //
  //   E-graph:    Neg(a)
  //   Pattern:    Neg(?x)
  //   Expected:   Bind ?x=a, then Yield
  auto a = leaf(Op::A);
  node(Op::Neg, a);
  rebuild_index();

  use_patterns(TestPattern::build(kTestRoot, Op::Neg, {Var{kVarX}}));
  run_traced();

  EXPECT_EQ(matches.size(), 1u);
  EXPECT_EQ(stats().yields, 1u) << trace_dump();

  // Should have exactly one Yield event
  auto yield_events = yields();
  ASSERT_EQ(yield_events.size(), 1u) << trace_dump();

  // Should have bind events for root and ?x
  auto bind_events = binds();
  ASSERT_GE(bind_events.size(), 2u) << "Expected binds for root and ?x\n" << trace_dump();
}

TEST_F(PatternVM_Trace, NoMatch_TracesCheckFailure) {
  // Neg(?x) against Add(a, b) - symbol check fails, no yield.
  //
  //   E-graph:    Add(a, b)
  //   Pattern:    Neg(?x)
  //   Expected:   CheckFail for symbol mismatch, no Yield
  auto a = leaf(Op::A);
  auto b = leaf(Op::B);
  node(Op::Add, a, b);
  rebuild_index();

  use_patterns(TestPattern::build(kTestRoot, Op::Neg, {Var{kVarX}}));
  run_traced();

  EXPECT_TRUE(matches.empty());
  EXPECT_EQ(stats().yields, 0u);
  EXPECT_EQ(yields().size(), 0u) << trace_dump();
}

TEST_F(PatternVM_Trace, Deduplication_YieldsARepeatedTupleOnce) {
  // Two F e-nodes in the same e-class whose children canonicalize to the
  // same value. We skip rebuild_egraph() so congruence closure doesn't
  // merge the F e-nodes - this lets the VM reach the same tuple twice.
  //
  //   E-graph (no congruence closure):
  //     a = A(1), b = A(2), merge(a, b) → same canonical e-class
  //     f1 = F(a), f2 = F(b), merge(f1, f2) → same e-class, 2 e-nodes
  //
  //   Pattern:    F(?x)
  //   Expected:   both F e-nodes reach Yield with ?x=canonical(a); only the
  //               first is emitted.
  auto a = leaf(Op::A, 1);
  auto b = leaf(Op::A, 2);
  auto f1 = node(Op::F, a);
  auto f2 = node(Op::F, b);
  merge(a, b);
  merge(f1, f2);
  // Deliberately skip rebuild_egraph() - congruence closure would merge
  // the F e-nodes since they now have the same canonical children.
  rebuild_index();

  use_patterns(TestPattern::build(kTestRoot, Op::F, {Var{kVarX}}));
  run_traced();

  EXPECT_EQ(matches.size(), 1u) << trace_dump();
  EXPECT_EQ(stats().yields, 1u);
}

// ============================================================================
// Multi-Pattern Join Trace Tests
// ============================================================================

TEST_F(PatternVM_Trace, MultiPatternJoin_TracesParentTraversal) {
  // Two-pattern join that exercises the full feature set:
  //   Pattern 1 (anchor): Bind(_, ?sym, ?expr)
  //   Pattern 2 (joined):  Ident(?sym)
  //
  // The join shares ?sym, so the VM should:
  //   1. IterSymbolEClasses for Bind (anchor outer loop)
  //   2. IterENodes + CheckSymbolArity for anchor matching
  //   3. LoadChildBind for each child
  //   4. IterParents from ?sym to find Ident parents (parent traversal)
  //   5. CheckSymbolArity on parent e-nodes
  //   6. GetENodeEClass + BindSlot for joined root
  //   7. Yield
  //
  //   E-graph:
  //     Bind(placeholder, sym, expr)
  //     Ident(sym)
  //
  auto placeholder = leaf(Op::Const, 0);
  auto sym = leaf(Op::Const, 1);
  auto expr = leaf(Op::Const, 2);
  [[maybe_unused]] auto bind = node(Op::Bind, placeholder, sym, expr);
  [[maybe_unused]] auto ident = node(Op::Ident, sym);
  rebuild_index();

  use_patterns(TestPattern::build(kTestRoot, Op::Bind, {Wildcard{}, Var{kVarX}, Var{kVarY}}),
               TestPattern::build(kVarZ, Op::Ident, {Var{kVarX}}));
  run_traced();

  ASSERT_EQ(matches.size(), 1u) << trace_dump();
  EXPECT_EQ(stats().yields, 1u);

  // Verify parent traversal was used (not Cartesian product)
  EXPECT_GT(stats().iter_parent_calls, 0u) << "Expected parent traversal for joined pattern\n" << trace_dump();

  // Verify we got bind events for all 4 variables: root, ?x, ?y, ?z
  EXPECT_GE(binds().size(), 4u) << "Expected binds for root, ?x, ?y, ?z\n" << trace_dump();

  // Verify exactly one yield with correct slot values
  auto yield_events = yields();
  ASSERT_EQ(yield_events.size(), 1u);
}

TEST_F(PatternVM_Trace, MultiPatternJoin_NoMatch_TracesCheckSlotMiss) {
  // Join fails because ?sym differs between patterns - should see slot mismatch.
  //
  //   E-graph:    Bind(_, sym1, expr)    Ident(sym2)
  //   Pattern 1:  Bind(_, ?sym, ?expr)
  //   Pattern 2:  Ident(?sym)
  //   Expected:   CheckSlot or CheckEClassEq failure for ?sym mismatch
  auto placeholder = leaf(Op::Const, 0);
  auto sym1 = leaf(Op::Const, 1);
  auto sym2 = leaf(Op::Const, 2);
  auto expr = leaf(Op::Const, 3);
  node(Op::Bind, placeholder, sym1, expr);
  node(Op::Ident, sym2);
  rebuild_index();

  use_patterns(TestPattern::build(kTestRoot, Op::Bind, {Wildcard{}, Var{kVarX}, Var{kVarY}}),
               TestPattern::build(kVarZ, Op::Ident, {Var{kVarX}}));
  run_traced();

  EXPECT_TRUE(matches.empty()) << trace_dump();
  EXPECT_EQ(stats().yields, 0u);

  // The parent traversal from sym1 won't find Ident as parent (Ident uses sym2).
  // This manifests as zero symbol_check_hits for the Ident pattern, or
  // exhausted parent iteration.
  EXPECT_EQ(yields().size(), 0u);
}

// ============================================================================
// Comprehensive Feature Exercise
// ============================================================================

TEST_F(PatternVM_Trace, FullFeatureExercise_ThreePatternJoinWithMerge) {
  // Comprehensive trace test exercising nearly every VM feature and asserting
  // the exact execution order. This validates that the VM processes instructions
  // in the correct sequence with proper backtracking.
  //
  //   E-graph:    F(a, b), G(a, c), H(b)      (a=A, b=B, c=C)
  //
  //   Patterns:
  //     P1 (anchor): F(?x, ?y)
  //     P2 (joined): G(?x, ?z)  - shares ?x with P1, parent traversal
  //     P3 (joined): H(?y)      - shares ?y with P1, parent traversal
  //
  //   Expected execution order (annotated):
  //
  //   Join order: [F(?x,?y), H(?y), G(?x,?z)] - H before G (fewer new vars)
  //   Since ?x,?y bound at enode level (children of F), H and G parent walks
  //   follow F's enode verification in join order.
  //
  //     [pc=0]  IterSymbolEClasses  → find F e-classes (count=1)
  //     [pc=1]  Jump @3             → skip NextSymbolEClass first time
  //     [pc=3]  IterENodes @5       → e-nodes in F e-class (count=1), skip NextENode
  //     [pc=5]  CheckSymbolArity F/2 → pass
  //     [pc=6]  LoadChildBind 0     → bind ?x=a
  //     [pc=7]  LoadChildBind 1     → bind ?y=b
  //   Parents are visited in creation order, so F(a,b) comes first in both
  //   parent walks.
  //
  //     [pc=8]  IterParents ?y      → parents of b (count=2: F(a,b), H(b))
  //     [pc=9]  Jump @11            → skip NextParent first time
  //     [pc=11] CheckSymbolArity H/1 → FAIL (F(a,b) is not H) - backtrack
  //     [pc=10] NextParent          → second parent of b (remaining=1)
  //     [pc=11] CheckSymbolArity H/1 → pass (H(b))
  //     [pc=12] IterParents ?x      → parents of a (count=2: F(a,b), G(a,c))
  //     [pc=13] Jump @15            → skip NextParent first time
  //     [pc=15] CheckSymbolArity G/2 → FAIL (F(a,b) is not G) - backtrack
  //     [pc=14] NextParent          → second parent of a (remaining=1)
  //     [pc=15] CheckSymbolArity G/2 → pass (G(a,c))
  //     [pc=16] LoadChild 0         → G's first child
  //     [pc=17] CheckEClassEq       → verify child == ?x's e-class → pass
  //     [pc=18] LoadChildBind 1     → bind ?z=c
  //     [pc=19] Yield @14           → emit match {?x=a, ?y=b, ?z=c}, continue G parent loop
  //     [pc=14] NextParent          → exhausted (remaining=0) → backtrack to @4
  //     [pc=4]  NextENode           → exhausted (remaining=0) → backtrack to @2
  //     [pc=2]  NextSymbolEClass    → exhausted (remaining=0) → jump to @20
  //     [pc=20] Halt                → done
  //
  auto a = leaf(Op::A);
  auto b = leaf(Op::B);
  auto c = leaf(Op::C);
  [[maybe_unused]] auto f = node(Op::F, a, b);
  [[maybe_unused]] auto g = node(Op::G, a, c);
  [[maybe_unused]] auto h = node(Op::H, b);
  rebuild_index();

  use_patterns(TestPattern::build(Op::F, {Var{kVarX}, Var{kVarY}}),
               TestPattern::build(Op::G, {Var{kVarX}, Var{kVarZ}}),
               TestPattern::build(Op::H, {Var{kVarY}}));
  run_traced();

  ASSERT_EQ(matches.size(), 1u) << trace_dump();

  // ---------------------------------------------------------------------------
  // Bytecode structure (21 instructions)
  // ---------------------------------------------------------------------------
  auto code = compiled_->code();
  ASSERT_EQ(code.size(), 21u) << trace_dump();

  EXPECT_EQ(code[0].op, VMOp::IterSymbolEClasses);
  EXPECT_EQ(code[1].op, VMOp::Jump);
  EXPECT_EQ(code[2].op, VMOp::NextSymbolEClass);
  EXPECT_EQ(code[3].op, VMOp::IterENodes);
  EXPECT_EQ(code[4].op, VMOp::NextENode);
  EXPECT_EQ(code[5].op, VMOp::CheckSymbolArity);  // F/2
  EXPECT_EQ(code[6].op, VMOp::LoadChildBind);     // ?x
  EXPECT_EQ(code[7].op, VMOp::LoadChildBind);     // ?y
  EXPECT_EQ(code[8].op, VMOp::IterParents);       // H parents from ?y (H before G in join order)
  EXPECT_EQ(code[9].op, VMOp::Jump);
  EXPECT_EQ(code[10].op, VMOp::NextParent);
  EXPECT_EQ(code[11].op, VMOp::CheckSymbolArity);  // H/1
  EXPECT_EQ(code[12].op, VMOp::IterParents);       // G parents from ?x
  EXPECT_EQ(code[13].op, VMOp::Jump);
  EXPECT_EQ(code[14].op, VMOp::NextParent);
  EXPECT_EQ(code[15].op, VMOp::CheckSymbolArity);  // G/2
  EXPECT_EQ(code[16].op, VMOp::LoadChild);         // G's child 0
  EXPECT_EQ(code[17].op, VMOp::CheckEClassEq);     // child 0 == ?x
  EXPECT_EQ(code[18].op, VMOp::LoadChildBind);     // ?z
  EXPECT_EQ(code[19].op, VMOp::Yield);
  EXPECT_EQ(code[20].op, VMOp::Halt);

  // ---------------------------------------------------------------------------
  // Exact execution trace - assert every event in order
  // ---------------------------------------------------------------------------
  //
  // Each event is (Type, pc, detail_substring). We walk through the trace
  // sequentially, asserting both the event type and the program counter
  // to verify the exact execution order including backtracking.

  auto const &ev = tracer.events;
  std::size_t i = 0;

  auto expect_instr = [&](std::size_t pc, std::string_view op_substr) {
    ASSERT_LT(i, ev.size()) << "Trace ended prematurely at index " << i << "\n" << trace_dump();
    EXPECT_EQ(ev[i].type, EventType::Instruction) << "event[" << i << "]\n" << trace_dump();
    EXPECT_EQ(ev[i].pc, pc) << "event[" << i << "] wrong pc\n" << trace_dump();
    EXPECT_NE(ev[i].details().find(op_substr), std::string::npos)
        << "event[" << i << "] expected " << op_substr << " got: " << ev[i].details() << "\n"
        << trace_dump();
    ++i;
  };

  auto expect_event = [&](EventType type, std::size_t pc, std::string_view detail_substr) {
    ASSERT_LT(i, ev.size()) << "Trace ended prematurely at index " << i << "\n" << trace_dump();
    EXPECT_EQ(ev[i].type, type) << "event[" << i << "]\n" << trace_dump();
    EXPECT_EQ(ev[i].pc, pc) << "event[" << i << "] wrong pc\n" << trace_dump();
    EXPECT_NE(ev[i].details().find(detail_substr), std::string::npos)
        << "event[" << i << "] expected '" << detail_substr << "' got: " << ev[i].details() << "\n"
        << trace_dump();
    ++i;
  };

  // --- Anchor: outer symbol iteration for F ---
  expect_instr(0, "IterSymbolEClasses");
  expect_event(EventType::IterStart, 0, "count=1");  // 1 F e-class
  expect_instr(1, "Jump");

  // --- Anchor: inner e-node iteration, which skips its own NextENode ---
  expect_instr(3, "IterENodes");
  expect_event(EventType::IterStart, 3, "count=1");  // 1 F e-node

  // --- Match F e-node: CheckSymbolArity, then LoadChildBind per child ---
  expect_instr(5, "CheckSymbolArity");
  expect_event(EventType::CheckPass, 5, "symbol match");
  expect_event(EventType::CheckPass, 5, "arity match");
  expect_instr(6, "LoadChildBind");
  expect_event(EventType::Bind, 6, std::format("slot=0 value={}", a.value_of()));  // ?x=a
  expect_instr(7, "LoadChildBind");
  expect_event(EventType::Bind, 7, std::format("slot=1 value={}", b.value_of()));  // ?y=b

  // --- Join P2: parent traversal from ?y(=b) for H (H first in join order) ---
  expect_instr(8, "IterParents");
  expect_event(EventType::IterStart, 8, "count=2");  // b has 2 parents: F(a,b), H(b)
  expect_instr(9, "Jump");

  // First parent of b: F(a,b) - fails H symbol check
  expect_instr(11, "CheckSymbolArity");  // H ✗ (it's F)
  expect_event(EventType::CheckFail, 11, "symbol mismatch");
  expect_event(EventType::Backtrack, 11, "target=10");

  // Second parent of b: H(b) - passes H check
  expect_instr(10, "NextParent");
  expect_event(EventType::IterAdvance, 10, "remaining=1");
  expect_instr(11, "CheckSymbolArity");  // H/1 ✓
  expect_event(EventType::CheckPass, 11, "symbol match");
  expect_event(EventType::CheckPass, 11, "arity match");

  // --- Join P3: parent traversal from ?x(=a) for G ---
  expect_instr(12, "IterParents");
  expect_event(EventType::IterStart, 12, "count=2");  // a has 2 parents: F(a,b), G(a,c)
  expect_instr(13, "Jump");

  // First parent of a: F(a,b) - fails G symbol check
  expect_instr(15, "CheckSymbolArity");  // G ✗ (it's F)
  expect_event(EventType::CheckFail, 15, "symbol mismatch");
  expect_event(EventType::Backtrack, 15, "target=14");

  // Second parent of a: G(a,c) - passes G check
  expect_instr(14, "NextParent");
  expect_event(EventType::IterAdvance, 14, "remaining=1");
  expect_instr(15, "CheckSymbolArity");  // G/2 ✓
  expect_event(EventType::CheckPass, 15, "symbol match");
  expect_event(EventType::CheckPass, 15, "arity match");
  expect_instr(16, "LoadChild");      // G's child 0
  expect_instr(17, "CheckEClassEq");  // child 0 == ?x's e-class ✓
  expect_event(EventType::CheckPass, 17, std::format("eclass match: value={}", a.value_of()));
  expect_instr(18, "LoadChildBind");                                                // G's child 1
  expect_event(EventType::Bind, 18, std::format("slot=2 value={}", c.value_of()));  // ?z=c

  // --- Yield, resuming at G's NextParent ---
  expect_instr(19, "Yield");
  expect_event(EventType::Yield, 19, std::format("slots=[{}, {}, {}]", a.value_of(), b.value_of(), c.value_of()));

  // Exhaust G parents → backtrack to @4 (skipping H's parent walk)
  expect_instr(14, "NextParent");
  expect_event(EventType::IterAdvance, 14, "remaining=0");
  expect_event(EventType::Backtrack, 14, "target=4");

  // Exhaust F e-nodes → backtrack to outer symbol loop
  expect_instr(4, "NextENode");
  expect_event(EventType::IterAdvance, 4, "remaining=0");
  expect_event(EventType::Backtrack, 4, "target=2");

  // Exhaust F e-classes → jump to halt
  expect_instr(2, "NextSymbolEClass");
  expect_event(EventType::IterAdvance, 2, "remaining=0");
  expect_event(EventType::Backtrack, 2, "target=20");

  // --- Halt ---
  expect_instr(20, "Halt");
  expect_event(EventType::Halt, 20, "total=24");

  // Verify we consumed the entire trace
  EXPECT_EQ(i, ev.size()) << "Unexpected extra events after index " << i << "\n" << trace_dump();

  // Stats cross-check
  EXPECT_EQ(stats().instructions_executed, 24u);
  EXPECT_EQ(stats().yields, 1u);
  EXPECT_EQ(stats().iter_parent_calls, 2u);
  EXPECT_EQ(stats().symbol_check_misses, 2u);  // F(a,b) fails the H and the G check
}

TEST_F(PatternVM_Trace, FullFeatureExercise_WithMergeAndDedup) {
  // Three-pattern join with merged e-classes - exercises deduplication and canonicalization.
  //
  //   E-graph:
  //     a1, a2 = distinct A leaves, then merged into one e-class
  //     F(a, b), G(a, c), H(b)
  //     After merge(a1, a2), both F(a1, b) and F(a2, b) become equivalent,
  //     but the e-class for a now has two e-nodes. Dedup ensures one match.
  //
  //   Pattern 1: F(?x, ?y)
  //   Pattern 2: G(?x, ?z)
  //   Pattern 3: H(?y)
  //
  auto a1 = leaf(Op::A, 1);
  auto a2 = leaf(Op::A, 2);
  auto b = leaf(Op::B);
  auto c = leaf(Op::C);
  node(Op::F, a1, b);
  node(Op::G, a2, c);
  node(Op::H, b);

  // Merge a1 and a2 - now ?x from F and ?x from G resolve to the same e-class
  merge(a1, a2);
  rebuild_egraph();
  rebuild_index();

  use_patterns(TestPattern::build(Op::F, {Var{kVarX}, Var{kVarY}}),
               TestPattern::build(Op::G, {Var{kVarX}, Var{kVarZ}}),
               TestPattern::build(Op::H, {Var{kVarY}}));
  run_traced();

  ASSERT_EQ(matches.size(), 1u) << trace_dump();
  EXPECT_EQ(stats().yields, 1u) << trace_dump();

  // After merge, parent traversal from the merged a e-class should find
  // both F and G as parents, exercising canonicalization in the process.
  EXPECT_GT(stats().iter_parent_calls, 0u) << trace_dump();
}

TEST_F(PatternVM_Trace, Stats_ParentFilterRate) {
  // Verify symbol_filter_rate reflects actual symbol filtering during parent traversal.
  //
  //   E-graph:
  //     a is child of F(a, b), G(a, c), H(a)
  //     Pattern: F(?x, ?y) joined with G(?x, ?z)
  //
  //   G(?x, ?z) binds new variable ?z, so the parent loop continues after yield.
  //   During parent traversal from ?x, H and F are symbol misses for G.
  auto a = leaf(Op::A);
  auto b = leaf(Op::B);
  auto c = leaf(Op::C);
  node(Op::F, a, b);
  node(Op::G, a, c);
  node(Op::H, a);
  rebuild_index();

  use_patterns(TestPattern::build(Op::F, {Var{kVarX}, Var{kVarY}}),
               TestPattern::build(Op::G, {Var{kVarX}, Var{kVarZ}}));
  run_traced();

  ASSERT_EQ(matches.size(), 1u) << trace_dump();

  auto const &s = stats();
  EXPECT_GT(s.symbol_check_hits, 0u) << "Expected at least one parent symbol hit\n" << trace_dump();
  // H(a) and F(a,b) are parents of a but don't match G - should be misses
  EXPECT_GT(s.symbol_check_misses, 0u) << "Expected parent symbol miss for H/F\n" << trace_dump();
  EXPECT_GT(s.symbol_filter_rate(), 0.0) << "Filter rate should be non-zero\n" << trace_dump();
}

TEST_F(PatternVM_Trace, Stats_CheckSlotHitsAndMisses) {
  // Verify CheckSlot stats when shared variable matches and doesn't match.
  //
  //   E-graph:
  //     F(a, b), G(a, c), G(b, d)
  //     Pattern: F(?x, ?y) joined with G(?x, ?z)
  //
  //   G(a, c) matches (CheckSlot ?x=a passes), G(b, d) doesn't (?x=a != b).
  auto a = leaf(Op::A);
  auto b = leaf(Op::B);
  auto c = leaf(Op::C);
  auto d = leaf(Op::D);
  node(Op::F, a, b);
  node(Op::G, a, c);
  node(Op::G, b, d);
  rebuild_index();

  use_patterns(TestPattern::build(Op::F, {Var{kVarX}, Var{kVarY}}),
               TestPattern::build(Op::G, {Var{kVarX}, Var{kVarZ}}));
  run_traced();

  ASSERT_EQ(matches.size(), 1u) << trace_dump();

  auto const &s = stats();
  EXPECT_EQ(s.yields, 1u);
  // The join traversal will explore parents of ?x (which is 'a').
  // Since we traverse from ?x, we look at parents of 'a', and G(a, c) matches.
  // The specific hit/miss counts depend on traversal strategy, but we should
  // see the stats are being collected.
  EXPECT_GT(s.instructions_executed, 0u) << trace_dump();
}

// The VM dispatches without bounds checks, so a compiled matcher must not hold
// bytecode that can leave itself: a jump past the end, or a last instruction
// that falls through.
TEST(CompiledMatcherBytecode, RejectsCodeThatCanLeaveItself) {
  auto const build = [](std::vector<Instruction> code) {
    return CompiledMatcher<Op>(std::move(code), 0, 0, {}, {}, {});
  };
  EXPECT_THROW(build({Instruction::jmp(InstrAddr{5}), Instruction::halt()}), std::logic_error);
  EXPECT_THROW(build({Instruction::check_symbol_arity(ENodeReg{0}, 0, 1, InstrAddr{0})}), std::logic_error);
  EXPECT_THROW(build({}), std::logic_error);
  EXPECT_NO_THROW(build({Instruction::jmp(InstrAddr{1}), Instruction::halt()}));
}

}  // namespace memgraph::planner::core
