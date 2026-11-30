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
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <variant>
#include <vector>

#include <boost/container/small_vector.hpp>
#include <boost/unordered/unordered_flat_map.hpp>
#include <boost/unordered/unordered_flat_set.hpp>

#include "planner/pattern/pattern.hpp"
#include "planner/pattern/vm/compiled_matcher.hpp"
#include "planner/pattern/vm/instruction.hpp"
#include "planner/pattern/vm/types.hpp"
#include "utils/variant_helpers.hpp"

namespace memgraph::planner::core::pattern::vm {

/// Non-templated base class for PatternsCompiler.
///
/// Contains Symbol-independent state and helper methods for bytecode generation.
/// This reduces template instantiation overhead by moving common logic to a
/// single compilation unit.
///
/// @see PatternsCompiler for the full templated interface
class PatternsCompilerBase {
 protected:
  PatternsCompilerBase() = default;

  /// Reset all compiler state for a fresh compilation
  void reset();

  // ============================================================================
  // Symbol-independent types
  // ============================================================================

  /// Represents a step in the path from root toward the entry node.
  struct PathStep {
    PatternNodeId node_id;  // Symbol node ID
    std::size_t child_idx;  // Which child leads to next step (or to entry node)
  };

  /// How the entry node connects to prior patterns or binds a new variable.
  struct JoinVar {
    PatternVar var;  // Shared variable, enters via existing register
  };

  struct EclassBinding {
    PatternVar var;  // New variable bound at eclass level during iteration
  };

  using EntryBinding = std::variant<std::monostate, JoinVar, EclassBinding>;

  /// Entry decision for a pattern, computed once at planning time.
  /// Determines where to start walking and what Phase 1 binds.
  struct EntryDecision {
    PatternNodeId node;                  // Node to start walking from
    std::vector<PathStep> path_to_root;  // Path from entry UP to root (empty if entry IS root)
    EntryBinding binding;                // How this entry connects (join, new binding, or neither)
  };

  /// A pattern with its pre-computed entry decision (stable storage in EmitPlan).
  struct PatternEntry {
    std::size_t pattern_idx;
    EntryDecision entry;
  };

  /// A fragment: one emission unit from one pattern.
  struct Fragment {
    std::size_t pattern_idx;  // Index into EmitPlan::entries

    enum Kind : uint8_t { EclassIter, ParentWalk, EnodeVerify } kind;
  };

  /// Pre-computed emission plan: ordered fragments from all patterns.
  /// A joined entry's e-class fragments emit early, ahead of earlier entries' enode
  /// fragments; an entry with no join var waits until those are emitted.
  struct EmitPlan {
    std::vector<PatternEntry> entries;  // Per-pattern entry decisions (stable storage)
    std::vector<Fragment> fragments;    // Ordered for emission
  };

  /// Result of emitting eclass-level iteration + optional root binding.
  struct EClassSetup {
    EClassReg eclass_reg;
    InstrAddr exhaust;  // eclass-level exhaustion backtrack (MarkSeen if present, else loop)
  };

  /// Result of emitting symbol structure (iteration, checks, children).
  struct SymbolStructure {
    InstrAddr backtrack_addr;    // Deepest child backtrack (for exhaustive enum), or backtrack for leaf
    InstrAddr parent_traversal;  // Backtrack for joined parent traversal: loop_pos for non-leaf, backtrack for leaf
  };

  /// Per-pattern emission state, populated by EclassIter, consumed by ParentWalk/EnodeVerify.
  struct PatternState {
    EClassReg eclass_reg{};
    InstrAddr eclass_exhaust{};  // Eclass-level exhaustion backtrack (set by EclassIter)
  };

  // ============================================================================
  // Symbol-independent methods
  // ============================================================================

  /// Result of an iteration loop emission.
  struct IterLoopAddrs {
    InstrAddr exhaust;  ///< Where inner exhaustion backtracks (MarkSeen if present, else NextX)
    InstrAddr loop;     ///< NextX address (BindSlot failure backtracks here directly)
  };

  /// Emit iteration loop: IterX, Jump, [MarkSeen,] NextX, patch-jump.
  auto emit_iter_loop(Instruction iter_instr, Instruction next_instr, std::optional<SlotIdx> mark_slot = std::nullopt)
      -> IterLoopAddrs;

  /// Allocate an e-class register
  auto alloc_eclass_reg() -> EClassReg;

  /// Allocate an e-node register
  auto alloc_enode_reg() -> ENodeReg;

  /// Get slot index for a pattern variable
  [[nodiscard]] auto get_slot(PatternVar var) const -> SlotIdx;

  /// Emit an instruction and return its address
  auto emit(Instruction instr) -> InstrAddr;

  /// Get the address where the next instruction will be emitted
  [[nodiscard]] auto current_addr() const -> InstrAddr;

  /// Patch a jump target at the given address
  void patch_target(InstrAddr addr, InstrAddr target);

  /// Emit CheckSlot if the var is already bound in this matcher, else BindSlot.
  auto emit_var_binding(PatternVar var, EClassReg eclass_reg, InstrAddr backtrack) -> InstrAddr;
  /// Record `var`, not yet seen, as bound in `eclass_reg`; answers its slot.
  auto bind_new_var(PatternVar var, EClassReg eclass_reg) -> SlotIdx;

  /// Returns slot for MarkSeen if var is not the last unbound slot (Yield handles the last).
  [[nodiscard]] auto last_unbound_slot(PatternVar var) const -> std::optional<SlotIdx> {
    if (seen_vars_.size() + 1 == slot_map_.size()) return std::nullopt;
    return get_slot(var);
  }

  /// Emit IterAllEClasses loop + binding for an unbound variable root.
  auto emit_var_eclass_iter(PatternVar var, InstrAddr backtrack) -> EClassSetup;

  /// Pre-computed join plan: pattern indices ordered for joining.
  struct JoinPlan {
    std::vector<std::size_t> order;  // Pattern indices in join order
  };

  /// Compute join order from per-pattern variable sets.
  static auto compute_join_plan(std::span<boost::unordered_flat_set<PatternVar> const> pat_vars) -> JoinPlan;

  /// Per-entry metadata for fragment scheduling (Symbol-agnostic).
  struct FragmentInfo {
    boost::unordered_flat_set<PatternVar> eclass_vars;  // Vars bound at eclass level
    boost::unordered_flat_set<PatternVar> all_vars;     // Vars bound once every fragment is emitted
    bool has_parent_walk;
    bool has_enode_verify;
  };

  /// Schedule fragments from entries + per-entry metadata. Populates plan.fragments.
  static void schedule_fragments(EmitPlan &plan, std::span<FragmentInfo const> info);

  static constexpr InstrAddr kHaltPlaceholder{0xFFFF};

  std::vector<Instruction> code_;
  boost::unordered_flat_set<PatternVar> seen_vars_;
  VarSlotMap slot_map_;
  boost::unordered_flat_map<PatternVar, EClassReg> var_to_reg_;  // Maps vars to eclass registers
  std::vector<SlotIdx> binding_order_;                           // Order in which slots are bound
  uint8_t next_eclass_reg_{0};
  uint8_t next_enode_reg_{0};
};

// =============================================================================
// PatternsCompiler Contract Documentation
// =============================================================================
//
// PatternsCompiler transforms high-level Pattern<Symbol> into executable bytecode.
// It is the PRODUCER in the VM contract; VMExecutor is the CONSUMER.
//
// ## Contractual Guarantees (what PatternsCompiler promises to VMExecutor)
//
// ### 1. Register Allocation Contract
//
//   - eclass_regs[0..num_eclass_regs-1] are allocated sequentially
//   - enode_regs[0..num_enode_regs-1] are allocated sequentially
//   - No register index exceeds 255 (uint8_t limit)
//   - CompiledMatcher::num_eclass_regs() returns exact count needed
//   - CompiledMatcher::num_enode_regs() returns exact count needed
//
// ### 2. Jump Target Contract
//
//   - ALL jump targets are valid instruction indices in [0, code.size())
//   - 0xFFFF (kHaltPlaceholder) is used during compilation, patched before return
//   - Backtrack targets always point to NextX or earlier instructions
//   - No forward jumps beyond the Halt instruction
//
// ### 3. Symbol Table Contract
//
//   - CheckSymbolArity.arg is an index into CompiledMatcher::symbols()
//   - Symbol indices are in [0, symbols.size())
//   - Symbols are deduplicated (same symbol -> same index)
//   - symbols() returns the exact symbol table used by all CheckSymbolArity ops
//
// ### 4. Slot Binding Contract
//
//   - slots[i] maps to pattern variables per CompiledMatcher::var_slots()
//   - num_slots() equals the number of distinct variables across all patterns
//   - binding_order() returns the order slots are bound during execution
//   - slot_to_order() maps slot index to its position in binding_order (for clearing)
//   - BindSlot always uses slot indices in [0, num_slots())
//
// ### 5. Iteration Pairing Contract
//
//   - Every IterENodes(dst, ...) has a corresponding NextENode(dst, ...)
//   - Every IterParents(dst, ...) has a corresponding NextParent(dst, ...)
//   - Every IterAllEClasses(dst, ...) has a corresponding NextEClass(dst, ...)
//   - The dst register uniquely identifies the iteration state
//
// ### 6. Code Structure Contract
//
//   - Code begins with iteration setup for root pattern (if any)
//   - For patterns with bindings: ends with Yield, Jump(backtrack_addr), Halt
//   - For patterns without bindings (e.g., pure wildcard): just Halt
//   - Halt is always the last instruction
//
// ## Join Strategies
//
//   1. Parent Traversal: When patterns share a variable
//      - Finds the DEEPEST shared variable (deeper = fewer parent traversals)
//      - Walk upward through parent chain via IterParents
//      - O(parents^depth) per candidate, minimized by choosing deepest
//
//   2. Cartesian Product: When no shared variable
//      - IterAllEClasses × IterENodes
//      - O(eclasses × enodes) - expensive, used as last resort
//
// =============================================================================

/// Compiles patterns into VM bytecode for efficient e-graph matching.
///
/// Handles both single patterns and multi-pattern joins with automatic
/// join order computation based on shared variables.
///
/// For multi-pattern joins, uses parent traversal when a shared variable
/// allows efficient joining, otherwise falls back to Cartesian product.
///
/// ## Contract
///
/// PatternsCompiler guarantees that the produced CompiledMatcher satisfies all
/// contracts expected by VMExecutor. See instruction.hpp for the full contract
/// specification.
///
/// ## Example
///
/// Single pattern `Neg(Neg(?x))` compiles to:
/// ```
/// 0:  IterENodes r1, r0, @2           ; first e-node of the input e-class, continue at @2 (always ≥1)
/// 1:  NextENode r1, @halt              ; advance, or jump to halt
/// 2:  CheckSymbolArity r1, Neg, 1, @1  ; not Neg/1 -> try next
/// 3:  LoadChild r2, r1, 0              ; load child e-class
/// 4:  IterENodes r3, r2, @6            ; iterate inner Neg
/// ...
/// N:  Yield @backtrack_addr            ; emit, then try more combinations
/// halt:
/// N+1: Halt
/// ```
///
/// @tparam Symbol The symbol type used in patterns (e.g., Op enum)
///
/// @see VMOp for opcode definitions
/// @see Instruction for bytecode format
/// @see VMExecutor for bytecode execution
/// @see CompiledMatcher for the compiled bytecode container
template <typename Symbol>
class PatternsCompiler : protected PatternsCompilerBase {
 public:
  /// Compile multiple patterns into fused bytecode with automatic join order.
  /// Analyzes shared variables to determine optimal anchor and join order.
  /// Empty pattern set returns empty pattern (matches nothing).
  auto compile(std::span<Pattern<Symbol> const> patterns) -> CompiledMatcher<Symbol> {
    return compile_patterns(patterns);
  }

  template <typename... Patterns>
    requires(std::same_as<std::remove_cvref_t<Patterns>, Pattern<Symbol>> && ...)
  auto compile(Patterns &&...patterns) {
    auto pattern_array = std::array{std::forward<Patterns>(patterns)...};
    return compile(pattern_array);
  }

 private:
  // ============================================================================
  // Compilation
  // ============================================================================

  auto compile_patterns(std::span<Pattern<Symbol> const> patterns) -> CompiledMatcher<Symbol>;
  void reset();
  void build_slot_map(std::span<Pattern<Symbol> const> patterns);

  // ============================================================================
  // Planning (static, no codegen state)
  // ============================================================================

  /// Compute the full emission plan: join order, entry decisions, and hoisting tree.
  static auto compute_emit_plan(std::span<Pattern<Symbol> const> patterns) -> EmitPlan;

  /// Compute entry decision for a pattern given the set of already-bound variables.
  static auto compute_entry(Pattern<Symbol> const &pat, boost::unordered_flat_set<PatternVar> const &bound)
      -> EntryDecision;

  // ============================================================================
  // Emission: top-level
  // ============================================================================

  /// Emit all patterns according to the pre-computed emission plan.
  auto emit_patterns(std::span<Pattern<Symbol> const> patterns, EmitPlan const &plan) -> InstrAddr;

  /// Emit eclass iteration fragment: establish eclass register for this pattern.
  auto emit_eclass_iter_fragment(Pattern<Symbol> const &pattern, EntryDecision const &decision, InstrAddr backtrack,
                                 PatternState &ps) -> InstrAddr;

  /// Emit parent walk fragment: walk up from entry to root via IterParents chain.
  auto emit_parent_walk_fragment(Pattern<Symbol> const &pattern, EntryDecision const &decision,
                                 InstrAddr backtrack_addr, EClassReg eclass_reg, InstrAddr eclass_exhaust) -> InstrAddr;

  /// Emit enode verification fragment: IterENodes + CheckSymbolArity + children at entry node.
  auto emit_enode_verify_fragment(Pattern<Symbol> const &pattern, EntryDecision const &decision,
                                  InstrAddr backtrack_addr, EClassReg eclass_reg) -> InstrAddr;

  // ============================================================================
  // Emission: node-level
  // ============================================================================

  auto emit_node(Pattern<Symbol> const &pattern, PatternNodeId node_id, EClassReg eclass_reg, InstrAddr backtrack)
      -> InstrAddr;

  auto emit_symbol_node(Pattern<Symbol> const &pattern, PatternNodeId node_id, SymbolWithChildren<Symbol> const &sym,
                        EClassReg eclass_reg, InstrAddr backtrack,
                        std::optional<InstrAddr> bind_backtrack = std::nullopt) -> InstrAddr;

  auto emit_symbol_eclass_iter(SymbolWithChildren<Symbol> const &sym, std::optional<PatternVar> binding,
                               InstrAddr backtrack) -> EClassSetup;

  auto emit_symbol_structure(Pattern<Symbol> const &pattern, SymbolWithChildren<Symbol> const &sym,
                             EClassReg eclass_reg, InstrAddr backtrack) -> SymbolStructure;

  /// All LoadChild instructions are emitted before any nested iteration loops,
  /// ensuring sibling loads don't end up inside a child's IterENodes loop.
  auto emit_children(Pattern<Symbol> const &pattern, SymbolWithChildren<Symbol> const &sym, ENodeReg enode_reg,
                     InstrAddr backtrack, std::optional<std::size_t> skip_child_idx = std::nullopt) -> InstrAddr;

  // ============================================================================
  // Emission: utilities
  // ============================================================================

  auto get_symbol_index(Symbol const &sym) -> uint8_t;

  std::vector<Symbol> symbols_;  // Symbol table (Symbol-dependent)
};

template <typename Symbol>
auto PatternsCompiler<Symbol>::compile_patterns(std::span<Pattern<Symbol> const> patterns) -> CompiledMatcher<Symbol> {
  if (patterns.empty()) {
    return CompiledMatcher<Symbol>{};
  }

  // Filter out patterns that contribute no bindings or checks (e.g., pure wildcards,
  // symbols with only wildcard children). Such patterns cannot affect match results.
  auto effective = std::vector<Pattern<Symbol>>{};
  effective.reserve(patterns.size());
  std::ranges::copy_if(
      patterns, std::back_inserter(effective), [](auto const &pat) { return !pat.var_slots().empty(); });
  if (effective.empty()) {
    return CompiledMatcher<Symbol>{};
  }

  reset();

  // Build unified slot map
  build_slot_map(effective);

  // Compute emission plan (join order + hoisting tree)
  auto const plan = compute_emit_plan(effective);

  auto backtrack_addr = emit_patterns(effective, plan);

  // Emit yield and continue loop
  emit(Instruction::yield(binding_order_.back(), backtrack_addr));

  // Emit halt and patch placeholders
  auto halt_pos = emit(Instruction::halt());
  for (auto &instr : code_) {
    if (instr.target == value_of(kHaltPlaceholder)) instr.target = value_of(halt_pos);
  }

  return CompiledMatcher<Symbol>(std::move(code_),
                                 next_eclass_reg_,
                                 next_enode_reg_,
                                 std::move(symbols_),
                                 std::move(binding_order_),
                                 std::move(slot_map_));
}

template <typename Symbol>
void PatternsCompiler<Symbol>::reset() {
  PatternsCompilerBase::reset();
  symbols_.clear();
}

template <typename Symbol>
void PatternsCompiler<Symbol>::build_slot_map(std::span<Pattern<Symbol> const> patterns) {
  // For single patterns, use the pattern's existing slot assignments directly
  // to ensure consistency with MatcherIndex's variable ordering.
  // For multi-pattern joins, we need to merge slot maps carefully.
  if (patterns.size() == 1) {
    slot_map_ = patterns[0].var_slots();
  } else {
    // Validate: no PatternVar can have symbol bindings in multiple patterns
    // e.g., pattern1: ?x=A(), pattern2: ?x=B() is invalid
    boost::unordered_flat_set<PatternVar> vars_with_symbol_bindings;
    for (auto const &pattern : patterns) {
      for (auto const &[_, var] : pattern.bindings()) {
        if (vars_with_symbol_bindings.contains(var)) {
          throw std::invalid_argument("PatternVar cannot have symbol bindings in multiple patterns");
        }
        vars_with_symbol_bindings.insert(var);
      }
    }

    // Multi-pattern: assign slots sequentially, deduplicating shared variables.
    // Each pattern's variables go in its own slot order, so the numbering does
    // not depend on the slot map's iteration order.
    for (auto const &pattern : patterns) {
      auto vars = std::vector<std::pair<SlotIdx, PatternVar>>{};
      for (auto const &[var, slot] : pattern.var_slots()) vars.emplace_back(slot, var);
      std::ranges::sort(vars);
      for (auto const &[_, var] : vars) {
        if (!slot_map_.contains(var)) {
          slot_map_[var] = SlotIdx{static_cast<uint8_t>(slot_map_.size())};
        }
      }
    }
  }
}

// ============================================================================
// Planning
// ============================================================================

// ----------------------------------------------------------------------------
// Compute entry decision: unified search for a pattern's entry point.
//
// Determines where to start walking and what Phase 1 binds. A single tree
// walk using the bound-var set (no codegen state needed).
//
//   Priority 1: Deepest shared var → enters via existing register → no new binding
//   Priority 2: Deepest non-root symbol → IterSymbolEClasses → walk up via parents
//   Priority 3: Root fallback → depends on root node type
// ----------------------------------------------------------------------------

template <typename Symbol>
auto PatternsCompiler<Symbol>::compute_entry(Pattern<Symbol> const &pat,
                                             boost::unordered_flat_set<PatternVar> const &bound) -> EntryDecision {
  struct Candidate {
    std::size_t depth;
    PatternNodeId node;
    std::vector<PathStep> ancestors;
  };

  std::optional<Candidate> symbol;
  std::optional<std::pair<Candidate, PatternVar>> shared;

  auto search = [&](this auto &self, PatternNodeId node_id, std::vector<PathStep> &steps) -> void {
    auto try_shared = [&](PatternVar var) {
      if (bound.contains(var) && (!shared || steps.size() > shared->first.depth)) {
        shared = {{steps.size(), node_id, steps}, var};
      }
    };

    std::visit(utils::Overloaded{
                   [&](PatternVar const &var) { try_shared(var); },
                   [&](SymbolWithChildren<Symbol> const &sym) {
                     if (!symbol || steps.size() > symbol->depth) {
                       symbol = {steps.size(), node_id, steps};
                     }
                     if (auto binding = pat.binding_for(node_id)) {
                       try_shared(*binding);
                     }
                     for (std::size_t i = 0; i < sym.children.size(); ++i) {
                       steps.emplace_back(node_id, i);
                       self(sym.children[i], steps);
                       steps.pop_back();
                     }
                   },
                   [](Wildcard) {},
               },
               pat[node_id]);
  };

  std::vector<PathStep> steps;
  search(pat.root(), steps);

  // Priority 1: deepest shared var → enter via existing register, no new binding.
  if (shared) {
    auto &[cand, var] = *shared;
    return EntryDecision{cand.node, std::move(cand.ancestors), JoinVar{var}};
  }

  // Priority 2: deepest symbol → enter via IterSymbolEClasses, walk up via parents if non-root.
  if (symbol) {
    auto binding = pat.binding_for(symbol->node);
    return EntryDecision{symbol->node,
                         std::move(symbol->ancestors),
                         binding ? EntryBinding{EclassBinding{*binding}} : EntryBinding{std::monostate{}}};
  }

  // Fallback: root variable (patterns with no symbols).
  auto root_binding =
      std::visit(utils::Overloaded{
                     [&](PatternVar const &var) -> EntryBinding {
                       return bound.contains(var) ? EntryBinding{std::monostate{}} : EntryBinding{EclassBinding{var}};
                     },
                     [](auto const &) -> EntryBinding { return std::monostate{}; },
                 },
                 pat[pat.root()]);

  return EntryDecision{pat.root(), {}, root_binding};
}

template <typename Symbol>
auto PatternsCompiler<Symbol>::compute_emit_plan(std::span<Pattern<Symbol> const> patterns) -> EmitPlan {
  std::vector<boost::unordered_flat_set<PatternVar>> pat_vars(patterns.size());
  for (std::size_t i = 0; i < patterns.size(); ++i) {
    auto keys = patterns[i].var_slots() | std::views::keys;
    pat_vars[i].insert(keys.begin(), keys.end());
  }

  auto const join = compute_join_plan(pat_vars);

  // Step 1: Compute entry decisions in join order.
  auto bound = boost::unordered_flat_set<PatternVar>{};
  auto plan = EmitPlan{};
  plan.entries.reserve(join.order.size());

  for (auto idx : join.order) {
    auto entry = compute_entry(patterns[idx], bound);
    if (auto const *eb = std::get_if<EclassBinding>(&entry.binding)) {
      bound.insert(eb->var);
    }
    bound.insert(pat_vars[idx].begin(), pat_vars[idx].end());
    plan.entries.push_back({idx, std::move(entry)});
  }

  // Step 2: Build per-entry metadata for fragment scheduling.
  auto info = std::vector<FragmentInfo>(plan.entries.size());

  for (auto const &[i, pe] : plan.entries | std::views::enumerate) {
    auto const &pat = patterns[pe.pattern_idx];
    auto &fi = info[i];

    if (auto const *eb = std::get_if<EclassBinding>(&pe.entry.binding)) {
      fi.eclass_vars.insert(eb->var);
    }
    for (auto const &step : pe.entry.path_to_root) {
      if (auto binding = pat.binding_for(step.node_id)) {
        fi.eclass_vars.insert(*binding);
      }
    }
    fi.all_vars = pat_vars[pe.pattern_idx];
    fi.has_parent_walk = !pe.entry.path_to_root.empty();
    fi.has_enode_verify = std::holds_alternative<SymbolWithChildren<Symbol>>(pat[pe.entry.node]);
  }

  // Step 3: Schedule fragments (Symbol-agnostic greedy algorithm).
  schedule_fragments(plan, info);
  return plan;
}

// ============================================================================
// Emission: top-level
// ============================================================================

template <typename Symbol>
auto PatternsCompiler<Symbol>::emit_patterns(std::span<Pattern<Symbol> const> patterns, EmitPlan const &plan)
    -> InstrAddr {
  InstrAddr backtrack_addr = kHaltPlaceholder;

  // Per-pattern emission state: populated by EclassIter, consumed by ParentWalk/EnodeVerify.
  std::vector<PatternState> state(plan.entries.size());

  for (auto const &frag : plan.fragments) {
    auto const &pe = plan.entries[frag.pattern_idx];
    auto const &pat = patterns[pe.pattern_idx];
    auto &ps = state[frag.pattern_idx];

    switch (frag.kind) {
      case Fragment::EclassIter:
        backtrack_addr = emit_eclass_iter_fragment(pat, pe.entry, backtrack_addr, ps);
        break;
      case Fragment::ParentWalk:
        backtrack_addr = emit_parent_walk_fragment(pat, pe.entry, backtrack_addr, ps.eclass_reg, ps.eclass_exhaust);
        break;
      case Fragment::EnodeVerify:
        backtrack_addr = emit_enode_verify_fragment(pat, pe.entry, backtrack_addr, ps.eclass_reg);
        break;
    }
  }
  return backtrack_addr;
}

template <typename Symbol>
auto PatternsCompiler<Symbol>::emit_eclass_iter_fragment(Pattern<Symbol> const &pattern, EntryDecision const &decision,
                                                         InstrAddr backtrack, PatternState &ps) -> InstrAddr {
  // JoinVar: reuse existing register, no new iteration loop.
  if (auto const *jv = std::get_if<JoinVar>(&decision.binding)) {
    auto it = var_to_reg_.find(jv->var);
    if (it == var_to_reg_.end()) {
      throw std::logic_error("pattern compiler: a join was scheduled before its variable was bound");
    }
    ps = {.eclass_reg = it->second, .eclass_exhaust = backtrack};
    return backtrack;
  }

  // Determine the eclass iteration setup based on binding × node type.
  auto maybe_setup =
      std::visit(utils::Overloaded{
                     [&](EclassBinding const &eb, PatternVar const &) -> std::optional<EClassSetup> {
                       return emit_var_eclass_iter(eb.var, backtrack);
                     },
                     [&](EclassBinding const &eb, SymbolWithChildren<Symbol> const &sym) -> std::optional<EClassSetup> {
                       return emit_symbol_eclass_iter(sym, eb.var, backtrack);
                     },
                     [&](std::monostate, SymbolWithChildren<Symbol> const &sym) -> std::optional<EClassSetup> {
                       return emit_symbol_eclass_iter(sym, std::nullopt, backtrack);
                     },
                     [](auto const &, auto const &) -> std::optional<EClassSetup> { return std::nullopt; },
                 },
                 decision.binding,
                 pattern[decision.node]);

  if (maybe_setup) {
    ps = {.eclass_reg = maybe_setup->eclass_reg, .eclass_exhaust = maybe_setup->exhaust};
    return maybe_setup->exhaust;
  }
  return backtrack;  // Noop: wildcard or already-bound var
}

template <typename Symbol>
auto PatternsCompiler<Symbol>::emit_parent_walk_fragment(Pattern<Symbol> const &pattern, EntryDecision const &decision,
                                                         InstrAddr backtrack_addr, EClassReg eclass_reg,
                                                         InstrAddr eclass_exhaust) -> InstrAddr {
  auto const bindings_before = seen_vars_.size();
  EClassReg current_eclass_reg = eclass_reg;
  std::optional<EClassReg> verify_child_reg;

  for (auto const &[step_idx, step] : decision.path_to_root | std::views::reverse | std::views::enumerate) {
    auto const &step_sym = std::get<SymbolWithChildren<Symbol>>(pattern[step.node_id]);
    auto child_idx = step.child_idx;
    auto parent_reg = alloc_enode_reg();
    auto sym_idx = get_symbol_index(step_sym.sym);

    // Iterate parents of current e-class.
    auto loop_pos = emit_iter_loop(Instruction::iter_parents(parent_reg, current_eclass_reg, backtrack_addr),
                                   Instruction::next_parent(parent_reg, backtrack_addr))
                        .loop;

    // Check symbol and arity.
    emit(
        Instruction::check_symbol_arity(parent_reg, sym_idx, static_cast<uint8_t>(step_sym.children.size()), loop_pos));

    // Verify the shared variable is at the expected child index (only needed when arity > 1).
    if (step_sym.children.size() > 1) {
      if (!verify_child_reg) {
        verify_child_reg = alloc_eclass_reg();
      }
      emit(Instruction::load_child(*verify_child_reg, parent_reg, static_cast<uint8_t>(child_idx)));
      emit(Instruction::check_eclass_eq(*verify_child_reg, current_eclass_reg, loop_pos));
    }

    auto const binding = pattern.binding_for(step.node_id);
    auto const is_last_step = (step_idx + 1 == decision.path_to_root.size());
    auto const needs_eclass = binding.has_value() || !is_last_step;

    if (needs_eclass) {
      auto next_eclass_reg = alloc_eclass_reg();
      emit(Instruction::get_enode_eclass(next_eclass_reg, parent_reg));
      current_eclass_reg = next_eclass_reg;
    }

    // Bind before the siblings: their e-node loops open after this point, so
    // a failed binding may return to this step's NextParent without skipping
    // any of their alternatives.
    if (binding) {
      emit_var_binding(*binding, current_eclass_reg, loop_pos);
    }

    backtrack_addr = emit_children(pattern, step_sym, parent_reg, loop_pos, child_idx);
  }

  // If no new bindings were added during parent traversal, the output tuple
  // is fully determined before the parent chain. Multiple parent paths from the
  // same eclass would yield duplicates; skip them and advance to the next eclass.
  // For shared-var (JoinVar) entries, eclass_exhaust == backtrack, so this is a no-op.
  auto const has_new_bindings = (seen_vars_.size() != bindings_before);
  if (!has_new_bindings) {
    return eclass_exhaust;
  }

  return backtrack_addr;
}

template <typename Symbol>
auto PatternsCompiler<Symbol>::emit_enode_verify_fragment(Pattern<Symbol> const &pattern, EntryDecision const &decision,
                                                          InstrAddr backtrack_addr, EClassReg eclass_reg) -> InstrAddr {
  return std::visit(utils::Overloaded{
                        [&](SymbolWithChildren<Symbol> const &sym) {
                          auto const bindings_before = seen_vars_.size();
                          auto structure = emit_symbol_structure(pattern, sym, eclass_reg, backtrack_addr);
                          auto const has_new_bindings = (seen_vars_.size() != bindings_before);
                          // For root entries (no parent walk), always use backtrack_addr to enumerate
                          // all child combinations. For non-root entries with no new bindings, the
                          // verify is purely existential; use parent_traversal to skip duplicate
                          // tuples from equivalent enodes. When the subtree introduces new bindings,
                          // inner enode alternatives can produce distinct tuples, so use backtrack_addr.
                          if (decision.path_to_root.empty() || has_new_bindings) {
                            return structure.backtrack_addr;
                          }
                          return structure.parent_traversal;
                        },
                        [&](auto const &) { return backtrack_addr; },
                    },
                    pattern[decision.node]);
}

// ============================================================================
// Emission: node-level
// ============================================================================

template <typename Symbol>
auto PatternsCompiler<Symbol>::emit_node(Pattern<Symbol> const &pattern, PatternNodeId node_id, EClassReg eclass_reg,
                                         InstrAddr backtrack) -> InstrAddr {
  return std::visit(utils::Overloaded{
                        [&](Wildcard) { return backtrack; },
                        [&](PatternVar const &var) { return emit_var_binding(var, eclass_reg, backtrack); },
                        [&](SymbolWithChildren<Symbol> const &sym) {
                          return emit_symbol_node(pattern, node_id, sym, eclass_reg, backtrack);
                        },
                    },
                    pattern[node_id]);
}

template <typename Symbol>
auto PatternsCompiler<Symbol>::emit_symbol_node(Pattern<Symbol> const &pattern, PatternNodeId node_id,
                                                SymbolWithChildren<Symbol> const &sym, EClassReg eclass_reg,
                                                InstrAddr backtrack, std::optional<InstrAddr> bind_backtrack)
    -> InstrAddr {
  // Bind this node BEFORE iteration if it has a binding.
  // The e-class is the same for all e-nodes in the iteration, so we bind once.
  // BindSlot backtracks directly to outer NextX; inner exhaustion backtracks
  // through the MarkSeen trampoline (the original backtrack).
  if (auto binding = pattern.binding_for(node_id)) {
    emit_var_binding(*binding, eclass_reg, bind_backtrack.value_or(backtrack));
  }

  return emit_symbol_structure(pattern, sym, eclass_reg, backtrack).backtrack_addr;
}

template <typename Symbol>
auto PatternsCompiler<Symbol>::emit_symbol_eclass_iter(SymbolWithChildren<Symbol> const &sym,
                                                       std::optional<PatternVar> binding, InstrAddr backtrack)
    -> EClassSetup {
  auto sym_idx = get_symbol_index(sym.sym);
  auto eclass_reg = alloc_eclass_reg();
  // No mark: retirement leaves each live e-class named by one id, so the loop
  // cannot repeat a settled candidate. It can repeat one merged earlier in the
  // same pass, before retirement runs; Yield drops the repeated tuple, so that
  // costs a wasted traversal, not a duplicate match.
  auto [exhaust, loop] = emit_iter_loop(Instruction::iter_symbol_eclasses(eclass_reg, sym_idx, backtrack),
                                        Instruction::next_symbol_eclass(eclass_reg, backtrack),
                                        std::nullopt);

  if (binding) {
    emit_var_binding(*binding, eclass_reg, loop);
  }

  return {eclass_reg, exhaust};
}

template <typename Symbol>
auto PatternsCompiler<Symbol>::emit_symbol_structure(Pattern<Symbol> const &pattern,
                                                     SymbolWithChildren<Symbol> const &sym, EClassReg eclass_reg,
                                                     InstrAddr backtrack) -> SymbolStructure {
  auto sym_idx = get_symbol_index(sym.sym);
  auto enode_reg = alloc_enode_reg();

  auto loop_pos = emit_iter_loop(Instruction::iter_enodes(enode_reg, eclass_reg, InstrAddr{0}),
                                 Instruction::next_enode(enode_reg, backtrack))
                      .loop;

  emit(Instruction::check_symbol_arity(enode_reg, sym_idx, static_cast<uint8_t>(sym.children.size()), loop_pos));

  // For leaf symbols (no children), existence check is sufficient - after matching
  // one e-node, backtrack to parent instead of trying more e-nodes in this e-class.
  // This prevents duplicate matches when an e-class has multiple e-nodes with same symbol.
  if (sym.children.empty()) {
    return {backtrack, backtrack};
  }

  auto backtrack_addr = emit_children(pattern, sym, enode_reg, loop_pos);
  return {backtrack_addr, loop_pos};
}

template <typename Symbol>
auto PatternsCompiler<Symbol>::emit_children(Pattern<Symbol> const &pattern, SymbolWithChildren<Symbol> const &sym,
                                             ENodeReg enode_reg, InstrAddr backtrack,
                                             std::optional<std::size_t> skip_child_idx) -> InstrAddr {
  // Phase 1: LoadChild for all non-wildcard children. Non-nesting nodes
  // (PatternVar) are processed immediately via emit_node. Symbol children
  // are deferred to phase 2 so their IterENodes loops don't swallow siblings.
  struct DeferredChild {
    PatternNodeId node_id;
    EClassReg child_reg;
  };

  // Stack-allocated for typical arities (≤4 children). Heap fallback for larger.
  boost::container::small_vector<DeferredChild, 4> deferred;
  InstrAddr backtrack_addr = backtrack;
  for (std::size_t i = 0; i < sym.children.size(); ++i) {
    if (skip_child_idx && i == *skip_child_idx) continue;
    auto const child_id = sym.children[i];
    std::visit(utils::Overloaded{
                   [](Wildcard) {},  // No register needed for wildcards
                   [&](PatternVar const &var) {
                     // Non-nesting: LoadChild + process immediately at enode level.
                     auto child_reg = alloc_eclass_reg();
                     if (!seen_vars_.contains(var)) {
                       emit(Instruction::load_child_bind(
                           child_reg, enode_reg, static_cast<uint8_t>(i), bind_new_var(var, child_reg)));
                       return;
                     }
                     emit(Instruction::load_child(child_reg, enode_reg, static_cast<uint8_t>(i)));
                     backtrack_addr = emit_node(pattern, child_id, child_reg, backtrack_addr);
                   },
                   [&](SymbolWithChildren<Symbol> const &) {
                     // Nesting: LoadChild now, defer IterENodes to phase 2.
                     auto child_reg = alloc_eclass_reg();
                     emit(Instruction::load_child(child_reg, enode_reg, static_cast<uint8_t>(i)));
                     deferred.push_back({child_id, child_reg});
                   },
               },
               pattern[child_id]);
  }

  // Phase 2: Process deferred symbol children (creates nested IterENodes loops).
  for (auto const &[node_id, child_reg] : deferred) {
    backtrack_addr = emit_node(pattern, node_id, child_reg, backtrack_addr);
  }
  return backtrack_addr;
}

// ============================================================================
// Emission: utilities
// ============================================================================

template <typename Symbol>
auto PatternsCompiler<Symbol>::get_symbol_index(Symbol const &sym) -> uint8_t {
  // TODO: maybe a strong type (so we know uint8_t is in relation to symbols_)
  //       better name than `get_symbol_index`
  //       Not a linear search
  for (std::size_t i = 0; i < symbols_.size(); ++i) {
    if (symbols_[i] == sym) return static_cast<uint8_t>(i);
  }
  if (symbols_.size() > std::numeric_limits<uint8_t>::max()) [[unlikely]] {
    throw std::overflow_error("Pattern too complex: symbol table limit exceeded");
  }
  symbols_.push_back(sym);
  return static_cast<uint8_t>(symbols_.size() - 1);
}

}  // namespace memgraph::planner::core::pattern::vm
