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

#include <algorithm>
#include <cassert>
#include <span>
#include <type_traits>
#include <vector>

#include <boost/unordered/unordered_flat_set.hpp>

#include "planner/pattern/match_index.hpp"
#include "planner/pattern/match_storage.hpp"
#include "planner/pattern/vm/compiled_matcher.hpp"
#include "planner/pattern/vm/root_restriction.hpp"
#include "planner/pattern/vm/tracer.hpp"

import memgraph.planner.core.egraph;

namespace memgraph::planner::core::pattern::vm {

// =============================================================================
// VMExecutor Contract Documentation
// =============================================================================
//
// VMExecutor interprets CompiledMatcher bytecode against an e-graph.
// It is the CONSUMER in the VM contract; PatternsCompiler is the PRODUCER.
//
// ## Contractual Expectations (what VMExecutor requires from PatternsCompiler)
//
// ### 1. Well-Formed Bytecode
//
//   - All jump targets are valid instruction indices
//   - Register indices don't exceed num_*_regs - 1
//   - Symbol indices don't exceed symbols.size() - 1
//   - Slot indices don't exceed num_slots - 1
//
// ### 2. Iteration Consistency
//
//   - IterX/NextX pairs use the same dst register
//   - Iteration state is managed per-register by VMState
//   - Exhausted iterators trigger backtrack via jump target
//
// ### 3. Canonical E-Class IDs
//
//   - Input candidates MUST be canonical (egraph.find(id) == id)
//   - VMExecutor canonicalizes via LoadChild and GetENodeEClass
//   - slots[] always contain canonical IDs after BindSlot
//
// ## Execution Model
//
// Execution proceeds as:
//   1. Set pc = 0
//   2. Fetch instruction at pc
//   3. Dispatch to handler based on opcode
//   4. Handler may: advance pc, jump to target, or halt
//   5. Repeat until Halt
//
// ## Deduplication Protocol
//
// Yield emits a binding tuple only the first time it is reached in one
// execution (VMState::yield_into), so each unique tuple is emitted exactly
// once however many paths reach it.
//
// =============================================================================

/// VM executor for pattern matching.
///
/// Executes compiled patterns against an e-graph, collecting matches.
/// This is the CONSUMER of the VM contract defined in instruction.hpp.
///
/// ## Contract Expectations
///
/// VMExecutor expects CompiledMatcher to satisfy:
///
/// 1. **Valid Bytecode**: All instructions are well-formed per VMOp semantics
/// 2. **Valid Targets**: Jump targets are in [0, code.size())
/// 3. **Valid Indices**: Register, symbol, slot indices within bounds
/// 4. **Paired Iterations**: IterX/NextX use matching dst registers
///
/// ## Execution Guarantees
///
/// VMExecutor provides:
///
/// 1. **Canonical Results**: All slot values are canonical e-class IDs
/// 2. **No Duplicates**: Each unique binding tuple yielded exactly once
/// 3. **Complete Enumeration**: All valid matches are found
/// 4. **Correct Backtracking**: Failed checks backtrack to correct loop
///
/// ## Usage
///
/// ```cpp
/// PatternsCompiler<Op> compiler;
/// auto compiled = compiler.compile(pattern);
/// if (!compiled) { /* pattern too complex */ }
///
/// VMExecutor<Op, Analysis> executor(egraph);
/// EMatchContext ctx;
/// std::vector<PatternMatch> matches;
/// executor.execute(*compiled, matcher, ctx, matches);
/// ```
///
/// @tparam Symbol The symbol type used in patterns
/// @tparam Analysis The e-graph analysis type
/// @tparam DevMode Enable stats collection and tracing (for debugging/profiling)
///
/// @see PatternsCompiler for bytecode generation
/// @see CompiledMatcher for the bytecode container
/// @see VMOp for opcode definitions
/// @see Instruction for bytecode format
template <typename Symbol, typename Analysis, bool DevMode = false>
class VMExecutor {
 public:
  using EGraphType = EGraph<Symbol, Analysis>;

  explicit VMExecutor(EGraphType const &egraph) : egraph_(&egraph) {}

  VMExecutor(EGraphType const &egraph, VMTracer *tracer)
    requires(DevMode)
      : egraph_(&egraph) {
    collector_.set_tracer(tracer);
  }

  /// Execute compiled pattern with automatic candidate lookup via MatcherIndex.
  ///
  /// The iteration strategy is encoded in the bytecode: symbol-rooted patterns
  /// use IterSymbolEClasses for index-based lookup, while variable/wildcard
  /// roots use IterAllEClasses.
  ///
  /// ## Contract
  ///
  /// @pre pattern was produced by PatternsCompiler (satisfies all bytecode contracts)
  /// @pre matcher's index is up-to-date with the e-graph
  /// @pre arena is valid for storing match bindings
  ///
  /// @post results contains all unique matches found
  /// @post Stale index entries (merged e-classes) are handled via canonicalization
  ///
  /// @param pattern The compiled bytecode to execute
  /// @param index MatcherIndex with symbol index for candidate lookup
  /// @param arena MatchArena for storing match bindings
  /// @param results Output vector for matches (appended, not cleared)
  /// @param roots A RootRestriction: MatchAll iterates every root-symbol
  /// candidate; RestrictTo prunes to that set. Sound only for patterns where
  /// RewriteRule::supports_active_root_restriction() holds (see there for why).
  void execute(CompiledMatcher<Symbol> const &pattern, MatcherIndex<Symbol, Analysis> &index, MatchArena &arena,
               std::vector<PatternMatch> &results, RootRestriction roots = RootRestriction::MatchAll());

  /// Get execution stats (only available when DevMode=true)
  [[nodiscard]] auto stats() const -> VMStats const &
    requires(DevMode)
  {
    return collector_.stats;
  }

  /// Set tracer for debugging (only available when DevMode=true)
  void set_tracer(VMTracer *tracer)
    requires(DevMode)
  {
    collector_.set_tracer(tracer);
  }

 private:
  void run_until_halt(MatchArena &arena, std::vector<PatternMatch> &results);

  // Instruction is 6 bytes - pass by value for efficiency (fits in register)
  [[gnu::always_inline]] void exec_load_child(Instruction instr) {
    auto const &enode = egraph_->get_enode(state_.enode_regs[instr.src]);
    // Future optimization: LOAD_CHILDREN instruction to batch get_enode calls
    state_.eclass_regs[instr.dst] = egraph_->find(enode.children()[instr.arg]);
  }

  [[gnu::always_inline]] void exec_get_enode_eclass(Instruction instr) {
    auto enode_id = state_.enode_regs[instr.src];
    state_.eclass_regs[instr.dst] = egraph_->find(enode_id);
  }

  [[gnu::always_inline]] void exec_iter_enodes(Instruction instr);

  /// Common helper for advancing span-based iterators (ENodesIter, AllEClassesIter)
  template <typename Iter, typename IdType>
  [[nodiscard]] [[gnu::always_inline]] auto advance_span_iter(Iter &iter, IdType &out_reg) -> bool;

  [[nodiscard]] [[gnu::always_inline]] auto exec_next_enode(Instruction instr) -> bool {
    return advance_span_iter(state_.get_enodes_iter(instr.dst), state_.enode_regs[instr.dst]);
  }

  [[nodiscard]] [[gnu::always_inline]] auto exec_iter_all_eclasses(Instruction instr) -> bool;

  [[nodiscard]] [[gnu::always_inline]] auto exec_next_eclass(Instruction instr) -> bool {
    return advance_span_iter(state_.get_eclasses_iter(instr.dst), state_.eclass_regs[instr.dst]);
  }

  [[nodiscard]] [[gnu::always_inline]] auto exec_iter_symbol_eclasses(Instruction instr) -> bool;

  /// Intersect the root-symbol candidates with the active set (see execute()'s
  /// `active`). Cold: only reached on an incremental pass with a sparse change.
  /// Returns the set to iterate (the original `set` when filtering would not pay).
  [[nodiscard]] [[gnu::noinline]] auto active_restricted_roots(Symbol sym, std::span<EClassId const> carriers)
      -> std::span<EClassId const>;

  [[nodiscard]] [[gnu::always_inline]] auto exec_next_symbol_eclass(Instruction instr) -> bool;

  [[nodiscard]] [[gnu::always_inline]] auto exec_iter_parents(Instruction instr) -> bool;

  /// Advance index-based parent iteration (for IterParents)
  [[nodiscard]] [[gnu::always_inline]] auto exec_next_parent(Instruction instr) -> bool;

  [[nodiscard]] [[gnu::always_inline]] auto exec_check_symbol(Instruction instr) -> bool;

  [[nodiscard]] [[gnu::always_inline]] auto exec_check_arity(Instruction instr) -> bool;

  [[nodiscard]] [[gnu::always_inline]] auto exec_bind_slot(Instruction instr) -> bool;

  [[nodiscard]] [[gnu::always_inline]] auto exec_check_slot(Instruction instr) -> bool;

  [[nodiscard]] [[gnu::always_inline]] auto exec_check_eclass_eq(Instruction instr) -> bool;

  [[gnu::always_inline]] void exec_yield(Instruction instr, MatchArena &arena, std::vector<PatternMatch> &results);

  [[gnu::always_inline]] void exec_mark_seen(Instruction instr) {
    state_.mark_seen(instr.arg);
    if constexpr (DevMode) {
      collector_.on_mark_seen(state_.pc, instr.arg, state_.slots[instr.arg]);
    }
  }

  EGraphType const *egraph_;
  MatcherIndex<Symbol, Analysis> const *matcher_index_{nullptr};  // For IterSymbolEClasses
  std::span<Instruction const> code_;
  std::span<Symbol const> symbols_;
  VMState state_;
  std::span<EClassId const> all_eclasses_;  // Span into e-graph's canonical e-class list (for IterAllEClasses)

  // Root iteration draws only from these when set (see execute()'s `active`).
  boost::unordered_flat_set<EClassId> const *active_root_set_{nullptr};
  // Scratch for the active-restricted roots (active intersect carriers of the
  // root symbol), kept as a member so the root iteration can reference it.
  std::vector<EClassId> root_candidates_;

  // Dev mode only: combined stats and tracing (zero overhead when DevMode=false)
  struct NoDevState {};

  [[no_unique_address]] std::conditional_t<DevMode, VMCollector, NoDevState> collector_;
};

template <typename Symbol, typename Analysis, bool DevMode>
void VMExecutor<Symbol, Analysis, DevMode>::execute(CompiledMatcher<Symbol> const &pattern,
                                                    MatcherIndex<Symbol, Analysis> &index, MatchArena &arena,
                                                    std::vector<PatternMatch> &results, RootRestriction roots) {
  // Pattern with no slots has nothing to bind - skip execution
  if (pattern.num_slots() == 0) return;

  // Store index for IterSymbolEClasses
  matcher_index_ = &index;
  // Collapse the typed restriction to the private nullptr = unrestricted form the
  // iteration machinery uses; a RestrictTo(empty) correctly restricts to nothing.
  active_root_set_ = roots.matches_all() ? nullptr : &roots.restricted_roots();

  state_.reset(pattern.state_config());
  if constexpr (DevMode) {
    collector_.reset();
  }
  code_ = pattern.code();
  symbols_ = pattern.symbols();
  // Dispatch trusts the bytecode to stay inside itself, so check that here,
  // once per execution rather than on every dispatch: each jump lands inside
  // the code, and the last instruction transfers control instead of falling
  // off the end.
  if (code_.empty() || (code_.back().op != VMOp::Halt && code_.back().op != VMOp::Jump) ||
      std::ranges::any_of(code_, [size = code_.size()](Instruction const &i) { return i.target >= size; }))
      [[unlikely]] {
    assert(false && "malformed bytecode");
    return;
  }

  // E-graph maintains canonical e-class list directly - used by IterAllEClasses
  all_eclasses_ = egraph_->canonical_eclass_ids();

  // Iteration is encoded in bytecode:
  // - Symbol roots emit IterSymbolEClasses as outer loop
  // - Variable/wildcard roots emit IterAllEClasses as outer loop
  state_.pc = 0;
  run_until_halt(arena, results);
  active_root_set_ = nullptr;  // undefined between calls; don't leave a stale pointer live
}

template <typename Symbol, typename Analysis, bool DevMode>
void VMExecutor<Symbol, Analysis, DevMode>::run_until_halt(MatchArena &arena, std::vector<PatternMatch> &results) {
  // Dispatch table - must match VMOp enum order exactly
  static constexpr void *dispatch_table[] = {
      &&op_LoadChild,
      &&op_GetENodeEClass,
      &&op_IterENodes,
      &&op_NextENode,
      &&op_IterAllEClasses,
      &&op_NextEClass,
      &&op_IterSymbolEClasses,
      &&op_NextSymbolEClass,
      &&op_IterParents,
      &&op_NextParent,
      &&op_CheckSymbol,
      &&op_CheckArity,
      &&op_BindSlot,
      &&op_CheckSlot,
      &&op_CheckEClassEq,
      &&op_MarkSeen,
      &&op_Jump,
      &&op_Yield,
      &&op_Halt,
  };

  // Cache current instruction - fetched once per dispatch, used by all handlers
  Instruction instr;

  // The program counter and the code base live in locals, which the compiler
  // keeps in registers. Kept in VMState, every dispatch stored pc and loaded it
  // back, and reloaded the code base, after each handler's stores. state_.pc is
  // written only when tracing, which reports it. No bounds check here:
  // execute() checks once that the bytecode cannot leave itself.
  Instruction const *const code = code_.data();
  std::size_t pc = state_.pc;

  // clang-format off
#define DISPATCH()                                                  \
  do {                                                              \
    assert(pc < code_.size() && "PC out of bounds: bytecode bug");  \
    instr = code[pc];                                               \
    if constexpr (DevMode) {                                        \
      state_.pc = pc;                                               \
      collector_.on_instruction(pc, instr);                         \
    }                                                               \
    goto *dispatch_table[static_cast<uint8_t>(instr.op)];           \
  } while (0)

#define NEXT() do { ++pc; DISPATCH(); } while (0)
#define JUMP(target) do { pc = (target); DISPATCH(); } while (0)
#define NEXT_OR_JUMP(condition)                                                    \
  do {                                                                             \
    if (condition) { NEXT(); } else {                                              \
      if constexpr (DevMode) { collector_.on_backtrack(state_.pc, instr.target); } \
      JUMP(instr.target);                                                          \
    }                                                                              \
  } while (0)
  // clang-format on

  DISPATCH();

op_LoadChild:
  exec_load_child(instr);
  NEXT();

op_GetENodeEClass:
  exec_get_enode_eclass(instr);
  NEXT();

op_IterENodes:
  exec_iter_enodes(instr);
  NEXT();

op_NextENode:
  NEXT_OR_JUMP(exec_next_enode(instr));

op_IterAllEClasses:
  NEXT_OR_JUMP(exec_iter_all_eclasses(instr));

op_NextEClass:
  NEXT_OR_JUMP(exec_next_eclass(instr));

op_IterSymbolEClasses:
  NEXT_OR_JUMP(exec_iter_symbol_eclasses(instr));

op_NextSymbolEClass:
  NEXT_OR_JUMP(exec_next_symbol_eclass(instr));

op_IterParents:
  NEXT_OR_JUMP(exec_iter_parents(instr));

op_NextParent:
  NEXT_OR_JUMP(exec_next_parent(instr));

op_CheckSymbol:
  NEXT_OR_JUMP(exec_check_symbol(instr));

op_CheckArity:
  NEXT_OR_JUMP(exec_check_arity(instr));

op_BindSlot:
  NEXT_OR_JUMP(exec_bind_slot(instr));

op_CheckSlot:
  NEXT_OR_JUMP(exec_check_slot(instr));

op_CheckEClassEq:
  NEXT_OR_JUMP(exec_check_eclass_eq(instr));

op_MarkSeen:
  exec_mark_seen(instr);
  NEXT();

op_Jump:
  JUMP(instr.target);

op_Yield:
  exec_yield(instr, arena, results);
  NEXT();

op_Halt:
  if constexpr (DevMode) {
    collector_.on_halt(state_.pc);
  }
  return;

#undef DISPATCH
#undef NEXT
#undef JUMP
#undef NEXT_OR_JUMP
}

template <typename Symbol, typename Analysis, bool DevMode>
void VMExecutor<Symbol, Analysis, DevMode>::exec_iter_enodes(Instruction instr) {
  auto eclass_id = state_.eclass_regs[instr.src];
  auto nodes = egraph_->eclass(eclass_id).nodes();

  if constexpr (DevMode) {
    collector_.on_iter_enode_start(state_.pc, nodes.size());
  }

  // Note: No empty check - e-classes always have at least one e-node
  state_.start_enode_iter(instr.dst, nodes);
  state_.enode_regs[instr.dst] = nodes[0];
}

template <typename Symbol, typename Analysis, bool DevMode>
template <typename Iter, typename IdType>
auto VMExecutor<Symbol, Analysis, DevMode>::advance_span_iter(Iter &iter, IdType &out_reg) -> bool {
  iter.advance();
  if (iter.exhausted()) {
    if constexpr (DevMode) {
      collector_.on_iter_advance(state_.pc, 0);
    }
    return false;
  }
  if constexpr (DevMode) {
    collector_.on_iter_advance(state_.pc, iter.remaining());
  }
  out_reg = iter.current();
  return true;
}

template <typename Symbol, typename Analysis, bool DevMode>
auto VMExecutor<Symbol, Analysis, DevMode>::exec_iter_all_eclasses(Instruction instr) -> bool {
  // E-graph maintains canonical e-class list - set in execute()
  if constexpr (DevMode) {
    collector_.on_iter_all_eclasses_start(state_.pc, all_eclasses_.size());
  }

  if (all_eclasses_.empty()) [[unlikely]] {
    return false;
  }

  state_.start_all_eclasses_iter(instr.dst, all_eclasses_);
  state_.eclass_regs[instr.dst] = all_eclasses_[0];
  return true;
}

template <typename Symbol, typename Analysis, bool DevMode>
auto VMExecutor<Symbol, Analysis, DevMode>::exec_iter_parents(Instruction instr) -> bool {
  auto eclass_id = state_.eclass_regs[instr.src];
  auto const &parents = egraph_->eclass(eclass_id).parents();

  if constexpr (DevMode) {
    collector_.on_iter_parent_start(state_.pc, parents.size());
  }

  if (parents.empty()) {
    return false;
  }

  state_.start_parent_iter(instr.dst, parents.ids());
  state_.enode_regs[instr.dst] = parents.ids().front();
  return true;
}

template <typename Symbol, typename Analysis, bool DevMode>
auto VMExecutor<Symbol, Analysis, DevMode>::exec_next_parent(Instruction instr) -> bool {
  auto &iter = state_.get_parents_iter(instr.dst);
  iter.advance();
  if (iter.exhausted()) {
    if constexpr (DevMode) {
      collector_.on_iter_advance(state_.pc, 0);
    }
    return false;
  }
  if constexpr (DevMode) {
    collector_.on_iter_advance(state_.pc, iter.remaining());
  }
  state_.enode_regs[instr.dst] = iter.current();
  return true;
}

template <typename Symbol, typename Analysis, bool DevMode>
auto VMExecutor<Symbol, Analysis, DevMode>::active_restricted_roots(Symbol sym, std::span<EClassId const> carriers)
    -> std::span<EClassId const> {
  // Intersect only when the active set is the smaller side (else the result is
  // most of the symbol's carriers anyway - match them directly). The caller
  // enables this only for root-entry patterns
  // (RewriteRule::supports_active_root_restriction), so `sym` is the pattern's
  // root symbol and a new match's root is always in the active set; this only
  // prunes, it never drops a match.
  if (carriers.empty() || active_root_set_->size() >= carriers.size()) return carriers;
  root_candidates_.clear();
  for (auto const active_id : *active_root_set_) {
    auto const canonical = egraph_->find(active_id);
    for (auto const enode_id : egraph_->eclass(canonical).nodes()) {
      if (egraph_->get_enode(enode_id).symbol() == sym) {
        root_candidates_.push_back(canonical);
        break;
      }
    }
  }
  // Ascending and distinct, as the index's own lists are.
  std::ranges::sort(root_candidates_);
  auto const [first, last] = std::ranges::unique(root_candidates_);
  root_candidates_.erase(first, last);
  return root_candidates_;
}

template <typename Symbol, typename Analysis, bool DevMode>
auto VMExecutor<Symbol, Analysis, DevMode>::exec_iter_symbol_eclasses(Instruction instr) -> bool {
  assert(matcher_index_ && "MatcherIndex must be set for IterSymbolEClasses");
  auto const sym = symbols_[instr.arg];
  auto carriers = matcher_index_->eclasses_for_symbol(sym);

  // When an active set is supplied, restrict the root candidates to it. This is
  // off the hot path (only incremental passes with a sparse change set it), so the
  // work lives in a cold, non-inlined helper - the common case leaves the
  // dispatch loop's code untouched.
  if (active_root_set_ != nullptr) [[unlikely]] {
    carriers = active_restricted_roots(sym, carriers);
  }

  if constexpr (DevMode) {
    collector_.on_iter_symbol_eclasses_start(state_.pc, carriers.size());
  }

  if (carriers.empty()) [[unlikely]] {
    return false;
  }

  state_.start_symbol_eclasses_iter(instr.dst, carriers);
  // Canonicalise: a merge earlier in this pass is not retired until it ends.
  state_.eclass_regs[instr.dst] = egraph_->find(state_.get_symbol_eclasses_iter(instr.dst).current());
  return true;
}

template <typename Symbol, typename Analysis, bool DevMode>
auto VMExecutor<Symbol, Analysis, DevMode>::exec_next_symbol_eclass(Instruction instr) -> bool {
  auto &iter = state_.get_symbol_eclasses_iter(instr.dst);
  iter.advance();
  if (iter.exhausted()) {
    if constexpr (DevMode) {
      collector_.on_iter_advance(state_.pc, 0);
    }
    return false;
  }
  if constexpr (DevMode) {
    collector_.on_iter_advance(state_.pc, iter.remaining());
  }
  state_.eclass_regs[instr.dst] = egraph_->find(iter.current());
  return true;
}

template <typename Symbol, typename Analysis, bool DevMode>
auto VMExecutor<Symbol, Analysis, DevMode>::exec_check_symbol(Instruction instr) -> bool {
  auto const &enode = egraph_->get_enode(state_.enode_regs[instr.src]);
  if (enode.symbol() != symbols_[instr.arg]) {
    if constexpr (DevMode) {
      collector_.on_check_symbol_miss(state_.pc, state_.enode_regs[instr.src], instr.arg);
    }
    return false;
  }
  if constexpr (DevMode) {
    collector_.on_check_symbol_hit(state_.pc, state_.enode_regs[instr.src], instr.arg);
  }
  return true;
}

template <typename Symbol, typename Analysis, bool DevMode>
auto VMExecutor<Symbol, Analysis, DevMode>::exec_check_arity(Instruction instr) -> bool {
  auto const &enode = egraph_->get_enode(state_.enode_regs[instr.src]);
  if (enode.arity() != instr.arg) {
    if constexpr (DevMode) {
      collector_.on_check_arity_fail(state_.pc, state_.enode_regs[instr.src], instr.arg, enode.arity());
    }
    return false;
  }
  if constexpr (DevMode) {
    collector_.on_check_arity_pass(state_.pc, state_.enode_regs[instr.src], instr.arg);
  }
  return true;
}

template <typename Symbol, typename Analysis, bool DevMode>
auto VMExecutor<Symbol, Analysis, DevMode>::exec_bind_slot(Instruction instr) -> bool {
  auto eclass = state_.eclass_regs[instr.src];
  bool is_new = state_.try_bind(instr.arg, eclass);
  if constexpr (DevMode) {
    if (is_new) {
      collector_.on_bind(state_.pc, instr.arg, eclass);
    } else {
      collector_.on_bind_duplicate(state_.pc, instr.arg, eclass);
    }
  }
  return is_new;
}

template <typename Symbol, typename Analysis, bool DevMode>
auto VMExecutor<Symbol, Analysis, DevMode>::exec_check_slot(Instruction instr) -> bool {
  // Both values are already canonical:
  // - slots[] was set by BindSlot from canonical eclass_regs
  // - eclass_regs[] was set by LoadChild which canonicalizes
  if (state_.slots[instr.arg] != state_.eclass_regs[instr.src]) {
    if constexpr (DevMode) {
      collector_.on_check_slot_miss(state_.pc, instr.arg, state_.slots[instr.arg], state_.eclass_regs[instr.src]);
    }
    return false;
  }
  if constexpr (DevMode) {
    collector_.on_check_slot_hit(state_.pc, instr.arg, state_.slots[instr.arg]);
  }
  return true;
}

template <typename Symbol, typename Analysis, bool DevMode>
auto VMExecutor<Symbol, Analysis, DevMode>::exec_check_eclass_eq(Instruction instr) -> bool {
  // Compare two e-class registers directly (both already canonical)
  if (state_.eclass_regs[instr.dst] != state_.eclass_regs[instr.src]) {
    if constexpr (DevMode) {
      collector_.on_check_eclass_eq_fail(state_.pc, state_.eclass_regs[instr.dst], state_.eclass_regs[instr.src]);
    }
    return false;
  }
  if constexpr (DevMode) {
    collector_.on_check_eclass_eq_pass(state_.pc, state_.eclass_regs[instr.dst]);
  }
  return true;
}

template <typename Symbol, typename Analysis, bool DevMode>
void VMExecutor<Symbol, Analysis, DevMode>::exec_yield(Instruction /*instr*/, MatchArena &arena,
                                                       std::vector<PatternMatch> &results) {
  auto const match = state_.yield_into(arena);
  if (!match) return;
  if constexpr (DevMode) {
    collector_.on_yield(state_.pc, state_.slots);
  }
  results.push_back(*match);
}

}  // namespace memgraph::planner::core::pattern::vm
