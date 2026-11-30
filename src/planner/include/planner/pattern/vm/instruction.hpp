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

#include <cstdint>
#include <string_view>

#include "planner/pattern/vm/types.hpp"

namespace memgraph::planner::core::pattern::vm {

// =============================================================================
// VM Bytecode Contract Documentation
// =============================================================================
//
// This file defines the bytecode instruction set for the pattern matching VM.
// Understanding the contracts between components is essential for correctness.
//
// ## Component Relationships
//
//   Pattern<Symbol>  ──compile──>  CompiledMatcher  ──execute──>  Matches
//        │                              │                            │
//        │                              │                            │
//   PatternsCompiler              VMExecutor::execute          PatternMatch[]
//   (compiler.hpp)                (executor.hpp)              (in MatchArena)
//
// ## Producer: PatternsCompiler (compiler.hpp)
//
// PatternsCompiler emits Instructions with these guarantees:
//
//   1. Register Allocation:
//      - eclass_regs[0..N] are allocated via alloc_eclass_reg()
//      - enode_regs[0..M] are allocated via alloc_enode_reg()
//      - CompiledMatcher reports num_eclass_regs and num_enode_regs
//
//   2. Jump Targets:
//      - All targets are valid instruction indices < code.size()
//      - 0xFFFF placeholders are patched to halt position before returning
//      - Backtrack targets point to NextX instructions (loop continuation)
//
//   3. Symbol Table:
//      - CheckSymbolArity.arg indexes into CompiledMatcher::symbols()
//      - Symbols are deduplicated by get_symbol_index()
//
//   4. Slot Binding:
//      - slots[i] correspond to pattern variables (see CompiledMatcher::var_slots())
//      - binding_order tracks the order slots are bound during execution
//      - slot_to_order[i] gives position of slot i in binding order (for clearing)
//
//   5. Iteration Pairing:
//      - IterENodes must be followed eventually by NextENode with same dst
//      - IterParents must be followed eventually by NextParent with same dst
//      - IterAllEClasses must be followed eventually by NextEClass with same dst
//
// ## Consumer: VMExecutor (executor.hpp)
//
// VMExecutor interprets Instructions with these expectations:
//
//   1. State Initialization:
//      - pc = 0
//      - slots and the set of yielded tuples cleared
//
//   2. Register Semantics:
//      - eclass_regs[dst]: written by LoadChild, LoadChildBind, GetENodeEClass, IterAllEClasses
//      - enode_regs[dst]: written by IterENodes, IterParents
//      - Both are indexed by uint8_t (max 256 registers)
//
//   3. Canonicalization:
//      - LoadChild canonicalizes child e-class IDs via egraph.find()
//      - GetENodeEClass canonicalizes via egraph.find()
//      - Candidates must be pre-canonicalized by caller
//      - slots[] always contain canonical IDs
//
//   4. Iteration Protocol:
//      - IterX: Initialize iterator, store first element, return success/fail
//      - NextX: Advance iterator, store element, return success/fail
//      - On failure (empty/exhausted): jump to target (backtrack)
//      - Iterators are stored in VMState indexed by dst register
//
//   5. Deduplication:
//      - Yield emits the binding tuple only the first time it is reached in
//        one execution; BindSlot always binds and MarkSeen does nothing
//
// ## Instruction Field Conventions
//
//   | Field  | Size | Usage                                           |
//   |--------|------|-------------------------------------------------|
//   | op     | 1B   | VMOp enum value                                 |
//   | dst    | 1B   | Destination register index                      |
//   | src    | 1B   | Source register index                           |
//   | arg    | 1B   | Symbol index, slot index, child index, or arity |
//   | target | 2B   | Jump target address (instruction index)         |
//   | aux    | 1B   | LoadChildBind's slot index                      |
//
// ## Opcode Categories
//
//   Navigation:   LoadChild, LoadChildBind, GetENodeEClass
//   Iteration:    IterENodes/NextENode, IterAllEClasses/NextEClass, IterParents/NextParent
//   Filtering:    CheckSymbolArity
//   Binding:      BindSlot, CheckSlot, CheckEClassEq, MarkSeen
//   Control:      Jump, Yield, Halt
//
// =============================================================================

/// VM opcodes for pattern matching.
///
/// @see PatternsCompiler for bytecode generation
/// @see VMExecutor for bytecode interpretation
/// @see CompiledMatcher for the compiled bytecode container
enum class VMOp : uint8_t {
  // ===== Navigation =====
  /// Load child e-class from current e-node: dst = enode[src].children[arg]
  LoadChild,
  /// LoadChild, then bind the loaded e-class: slots[slot] = dst. Never fails.
  LoadChildBind,
  /// Get e-class containing e-node in src register: dst = eclass_of(enode[src])
  GetENodeEClass,

  // ===== E-Node Iteration =====
  /// Begin iterating e-nodes in e-class[src], store first in dst, and continue
  /// at target, the loop body past the NextENode. Never fails: an e-class
  /// always has an e-node.
  IterENodes,
  /// Advance to next e-node in current iteration, store in dst
  /// If exhausted, pops state and jumps to target.
  NextENode,

  // ===== E-Class Iteration (for Cartesian product joins) =====
  /// Begin iterating ALL canonical e-classes in the e-graph
  /// Stores first e-class ID in dst. If empty, jumps to target.
  IterAllEClasses,
  /// Advance to next e-class, store in dst
  /// If exhausted, pops state and jumps to target.
  NextEClass,

  // ===== Symbol-Filtered E-Class Iteration =====
  /// Begin iterating e-classes containing a specific symbol (from MatcherIndex)
  /// arg = symbol index in symbols table. Stores first e-class ID in dst.
  /// If no e-classes have this symbol, jumps to target.
  IterSymbolEClasses,
  /// Advance symbol-filtered e-class iteration, store in dst
  /// If exhausted, jumps to target.
  NextSymbolEClass,

  // ===== Parent Traversal =====
  /// Begin iterating ALL parents of e-class[src] (index-based)
  /// Pushes iteration state. If empty, jumps to target.
  IterParents,
  /// Advance to next parent e-node (index-based, for IterParents), store in dst
  /// If exhausted, pops state and jumps to target.
  NextParent,

  // ===== Filtering =====
  /// If enode[src].symbol != symbols[arg] or enode[src].arity != dst, jump to target
  CheckSymbolArity,

  // ===== Binding =====
  /// Bind: slots[arg] = regs[src]. Never fails; target is kept for the
  /// bytecode's backtrack structure.
  BindSlot,
  /// Check consistency: if find(slots[arg]) != find(regs[src]), jump to target
  CheckSlot,
  /// Check two e-class registers are equal: if regs[dst] != regs[src], jump to target
  CheckEClassEq,
  /// No effect. Emitted on the exhaustion path of a loop that binds a slot,
  /// where pruning on explored values used to happen; that pruning lost matches.
  MarkSeen,

  // ===== Control =====
  /// Unconditional jump to target
  Jump,
  /// Emit current match (slots) to results, then continue at target
  Yield,
  /// Stop execution
  Halt,
};

/// Single VM instruction (8 bytes, so dispatch fetches one in a single load).
///
/// ## Field Semantics by Opcode
///
/// | Opcode            | dst              | src              | arg           | target           |
/// |-------------------|------------------|------------------|---------------|------------------|
/// | LoadChild         | eclass_reg out   | enode_reg in     | child index   | -                |
/// | LoadChildBind     | eclass_reg out   | enode_reg in     | child index   | - (aux: slot)    |
/// | GetENodeEClass    | eclass_reg out   | enode_reg in     | -             | -                |
/// | IterENodes        | enode_reg out    | eclass_reg in    | -             | loop body        |
/// | NextENode         | enode_reg out    | -                | -             | on_exhausted     |
/// | IterAllEClasses   | eclass_reg out   | -                | -             | on_empty         |
/// | NextEClass        | eclass_reg out   | -                | -             | on_exhausted     |
/// | IterSymbolEClasses| eclass_reg out   | -                | symbol_idx    | on_empty         |
/// | NextSymbolEClass  | eclass_reg out   | -                | -             | on_exhausted     |
/// | IterParents       | enode_reg out    | eclass_reg in    | -             | on_empty         |
/// | NextParent        | enode_reg out    | -                | -             | on_exhausted     |
/// | CheckSymbolArity  | arity            | enode_reg in     | symbol_idx    | on_mismatch      |
/// | BindSlot          | -                | eclass_reg in    | slot_idx      | on_duplicate     |
/// | CheckSlot         | -                | eclass_reg in    | slot_idx      | on_mismatch      |
/// | CheckEClassEq     | eclass_reg in    | eclass_reg in    | -             | on_mismatch      |
/// | MarkSeen          | -                | -                | slot_idx      | -                |
/// | Jump              | -                | -                | -             | destination      |
/// | Yield             | -                | -                | last_slot_idx | resume           |
/// | Halt              | -                | -                | -             | -                |
///
/// @invariant sizeof(Instruction) == 8, aligned to 8, so dispatch fetches one in a single load
/// @invariant All register indices < 256 (uint8_t)
/// @invariant target < code.size() after compilation (except during compilation)
///
/// @see VMOp for opcode semantics
/// @see PatternsCompiler::emit_* for instruction generation
/// @see VMExecutor::exec_* for instruction execution
struct alignas(8) Instruction {
  VMOp op;
  uint8_t dst = 0;      // Destination register index (eclass_reg or enode_reg depending on op)
  uint8_t src = 0;      // Source register index (eclass_reg or enode_reg depending on op)
  uint8_t arg = 0;      // Symbol index, slot index, child index, or arity (opcode-specific)
  uint16_t target = 0;  // Jump target for conditional/iteration ops (instruction index)
  uint8_t aux = 0;      // Second operand: LoadChildBind's slot index

  // Factory methods for cleaner construction with strong types
  using enum VMOp;  // C++20: allows unqualified access to VMOp enumerators

  static constexpr auto load_child(EClassReg dst, ENodeReg src, uint8_t child_idx) -> Instruction {
    return {.op = LoadChild, .dst = value_of(dst), .src = value_of(src), .arg = child_idx};
  }

  static constexpr auto get_enode_eclass(EClassReg dst, ENodeReg src) -> Instruction {
    return {.op = GetENodeEClass, .dst = value_of(dst), .src = value_of(src)};
  }

  static constexpr auto load_child_bind(EClassReg dst, ENodeReg src, uint8_t child_idx, SlotIdx slot_idx)
      -> Instruction {
    return {
        .op = LoadChildBind, .dst = value_of(dst), .src = value_of(src), .arg = child_idx, .aux = value_of(slot_idx)};
  }

  /// No on_empty target: an e-class always has an e-node, so target is the loop body.
  static constexpr auto iter_enodes(ENodeReg dst, EClassReg src, InstrAddr body) -> Instruction {
    return {.op = IterENodes, .dst = value_of(dst), .src = value_of(src), .target = value_of(body)};
  }

  static constexpr auto next_enode(ENodeReg dst, InstrAddr on_exhausted) -> Instruction {
    return {.op = NextENode, .dst = value_of(dst), .target = value_of(on_exhausted)};
  }

  static constexpr auto iter_all_eclasses(EClassReg dst, InstrAddr on_empty) -> Instruction {
    return {.op = IterAllEClasses, .dst = value_of(dst), .target = value_of(on_empty)};
  }

  static constexpr auto next_eclass(EClassReg dst, InstrAddr on_exhausted) -> Instruction {
    return {.op = NextEClass, .dst = value_of(dst), .target = value_of(on_exhausted)};
  }

  static constexpr auto iter_symbol_eclasses(EClassReg dst, uint8_t sym_idx, InstrAddr on_empty) -> Instruction {
    return {.op = IterSymbolEClasses, .dst = value_of(dst), .arg = sym_idx, .target = value_of(on_empty)};
  }

  static constexpr auto next_symbol_eclass(EClassReg dst, InstrAddr on_exhausted) -> Instruction {
    return {.op = NextSymbolEClass, .dst = value_of(dst), .target = value_of(on_exhausted)};
  }

  static constexpr auto iter_parents(ENodeReg dst, EClassReg src, InstrAddr on_empty) -> Instruction {
    return {.op = IterParents, .dst = value_of(dst), .src = value_of(src), .target = value_of(on_empty)};
  }

  static constexpr auto next_parent(ENodeReg dst, InstrAddr on_exhausted) -> Instruction {
    return {.op = NextParent, .dst = value_of(dst), .target = value_of(on_exhausted)};
  }

  static constexpr auto check_symbol_arity(ENodeReg src, uint8_t sym_idx, uint8_t arity, InstrAddr on_mismatch)
      -> Instruction {
    return {
        .op = CheckSymbolArity, .dst = arity, .src = value_of(src), .arg = sym_idx, .target = value_of(on_mismatch)};
  }

  static constexpr auto bind_slot(SlotIdx slot_idx, EClassReg src, InstrAddr on_duplicate) -> Instruction {
    return {.op = BindSlot, .src = value_of(src), .arg = value_of(slot_idx), .target = value_of(on_duplicate)};
  }

  static constexpr auto check_slot(SlotIdx slot_idx, EClassReg src, InstrAddr on_mismatch) -> Instruction {
    return {.op = CheckSlot, .src = value_of(src), .arg = value_of(slot_idx), .target = value_of(on_mismatch)};
  }

  static constexpr auto check_eclass_eq(EClassReg dst, EClassReg src, InstrAddr on_mismatch) -> Instruction {
    return {.op = CheckEClassEq, .dst = value_of(dst), .src = value_of(src), .target = value_of(on_mismatch)};
  }

  static constexpr auto mark_seen(SlotIdx slot_idx) -> Instruction {
    return {.op = MarkSeen, .arg = value_of(slot_idx)};
  }

  static constexpr auto jmp(InstrAddr target) -> Instruction { return {.op = Jump, .target = value_of(target)}; }

  /// Emits the match unless this execution already emitted the same tuple
  static constexpr auto yield(SlotIdx last_slot, InstrAddr resume) -> Instruction {
    return {.op = Yield, .arg = value_of(last_slot), .target = value_of(resume)};
  }

  static constexpr auto halt() -> Instruction { return {.op = Halt}; }

  /// Equality for testing compiled bytecode
  friend constexpr auto operator==(Instruction const &a, Instruction const &b) -> bool = default;
};

static_assert(sizeof(Instruction) == 8, "Instruction should be 8 bytes");
static_assert(alignof(Instruction) == 8, "Instruction should be 8 aligned");

/// Get human-readable name for opcode
[[nodiscard]] constexpr auto op_name(VMOp op) -> std::string_view {
  using enum VMOp;
  switch (op) {
    case LoadChild:
      return "LoadChild";
    case LoadChildBind:
      return "LoadChildBind";
    case GetENodeEClass:
      return "GetENodeEClass";
    case IterENodes:
      return "IterENodes";
    case NextENode:
      return "NextENode";
    case IterAllEClasses:
      return "IterAllEClasses";
    case NextEClass:
      return "NextEClass";
    case IterSymbolEClasses:
      return "IterSymbolEClasses";
    case NextSymbolEClass:
      return "NextSymbolEClass";
    case IterParents:
      return "IterParents";
    case NextParent:
      return "NextParent";
    case CheckSymbolArity:
      return "CheckSymbolArity";
    case BindSlot:
      return "BindSlot";
    case CheckSlot:
      return "CheckSlot";
    case CheckEClassEq:
      return "CheckEClassEq";
    case MarkSeen:
      return "MarkSeen";
    case Jump:
      return "Jump";
    case Yield:
      return "Yield";
    case Halt:
      return "Halt";
  }
  return "Unknown";
}

}  // namespace memgraph::planner::core::pattern::vm
