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
#include <array>
#include <bit>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include <boost/container/small_vector.hpp>
#include <boost/container_hash/hash.hpp>
#include <boost/unordered/unordered_flat_set.hpp>

import memgraph.planner.core.eids;

#include <cassert>

#include "planner/pattern/match_storage.hpp"
#include "planner/pattern/vm/types.hpp"

namespace memgraph::planner::core::pattern::vm {

// === Specialized iteration state types ===
// Each type uses exhausted state as inactive indicator (no separate discriminator needed).
// The compiler statically knows which iteration type each register uses.

/// Span-based iterator (advances via subspan)
/// Empty span = inactive/exhausted
template <typename Id>
struct SpanIter {
  SpanIter() = default;

  explicit SpanIter(std::span<Id const> items) : it_(items.data()), end_(items.data() + items.size()) {}

  [[nodiscard]] auto exhausted() const -> bool { return it_ == end_; }

  [[nodiscard]] auto remaining() const -> std::size_t { return static_cast<std::size_t>(end_ - it_); }

  [[nodiscard]] auto current() const -> Id { return *it_; }

  /// One pointer bump: a span's advance rewrites both its pointer and its size.
  void advance() { ++it_; }

 private:
  Id const *it_ = nullptr;
  Id const *end_ = nullptr;
};

/// Iterating e-nodes in an e-class
using ENodesIter = SpanIter<ENodeId>;

/// Iterating all canonical e-classes
using AllEClassesIter = SpanIter<EClassId>;

/// Iterating parent e-nodes
using ParentsIter = SpanIter<ENodeId>;

/// Iterating e-classes by symbol, ascending by id
using SymbolEClassesIter = SpanIter<EClassId>;

/// Open-addressing hash set for deduplication (much better cache locality than std::unordered_set)
using FastEClassSet = boost::unordered_flat_set<EClassId>;

/// Configuration for VMState reset
struct VMStateConfig {
  std::size_t num_eclass_regs;
  std::size_t num_enode_regs;
  std::size_t num_slots;
};

/// Where the yielded set's matches live and how many bindings each holds.
struct TupleLayout {
  MatchArena const *arena = nullptr;
  std::size_t width = 0;
};

/// Hashes and compares interned matches by their bindings, which live in the
/// arena: the set of yielded matches stores only offsets. Reads the layout
/// through a pointer, so the set keeps its buckets when the layout changes.
struct InternedTuple {
  TupleLayout const *layout = nullptr;

  /// One multiply per binding, as FxHash does: every yield waits on this
  /// chain before it can probe the set, so it is kept short. The set mixes the
  /// result once more, since this hasher does not claim to avalanche.
  auto operator()(PatternMatch match) const -> std::size_t {
    std::uint64_t hash = 0;
    for (auto const id : layout->arena->bindings(match, layout->width)) {
      hash = (std::rotl(hash, 5) ^ id.value_of()) * 0x517cc1b727220a95ULL;
    }
    return static_cast<std::size_t>(hash);
  }

  auto operator()(PatternMatch a, PatternMatch b) const -> bool {
    auto const &arena = *layout->arena;
    return std::ranges::equal(arena.bindings(a, layout->width), arena.bindings(b, layout->width));
  }
};

/// Registers and iterator state, one entry per possible register number. An
/// instruction names a register with a uint8_t, so an index cannot fall
/// outside. Held in the state itself rather than in vectors: an access is an
/// offset from the state, where a vector first loads its data pointer, which
/// the handlers' own stores kept the compiler reloading.
template <typename T>
using RegisterFile = std::array<T, std::size_t{std::numeric_limits<std::uint8_t>::max()} + 1>;

/// VM execution state
struct VMState {
  // E-class registers (result of navigation)
  RegisterFile<EClassId> eclass_regs{};

  // E-node registers (current e-node in iteration)
  RegisterFile<ENodeId> enode_regs{};

  // Variable binding slots
  boost::container::small_vector<EClassId, 8> slots;

  /// The matches yielded so far in this execution. One tuple can be reached
  /// along several paths (different e-nodes, different wildcard or root
  /// choices), so a tuple is emitted only the first time it is reached.
  /// On the heap so its address, which the set's hasher holds, survives a move.
  std::unique_ptr<TupleLayout> layout = std::make_unique<TupleLayout>();
  boost::unordered_flat_set<PatternMatch, InternedTuple, InternedTuple> yielded{
      0, InternedTuple{layout.get()}, InternedTuple{layout.get()}};

  // Program counter
  std::size_t pc{0};

  // Iteration state: separate homogeneous vectors indexed by register
  // Each type uses exhausted state as inactive indicator (no explicit deactivation needed)
  // The compiler statically determines which type each register uses
  // When an iteration exhausts, its state is naturally inert; fresh iterations overwrite
  RegisterFile<ENodesIter> enodes_iters{};                   // E-node iterations
  RegisterFile<ParentsIter> parents_iters{};                 // Parent iterations
  RegisterFile<AllEClassesIter> eclasses_iters{};            // All e-classes iterations
  RegisterFile<SymbolEClassesIter> symbol_eclasses_iters{};  // Symbol-filtered e-class iterations

  /// Initialize state for execution
  void reset(VMStateConfig const &cfg);

  /// Start an e-node iteration on a register (uses span)
  void start_enode_iter(uint8_t reg, std::span<ENodeId const> nodes) { enodes_iters[reg] = ENodesIter{nodes}; }

  /// Start a parent iteration on a register
  void start_parent_iter(uint8_t reg, std::span<ENodeId const> parents) { parents_iters[reg] = ParentsIter{parents}; }

  /// Start an all-eclasses iteration on a register (uses span of e-class IDs)
  void start_all_eclasses_iter(uint8_t reg, std::span<EClassId const> eclasses) {
    eclasses_iters[reg] = AllEClassesIter{eclasses};
  }

  /// Get e-nodes iterator for a register
  [[nodiscard]] auto get_enodes_iter(uint8_t reg) -> ENodesIter & { return enodes_iters[reg]; }

  [[nodiscard]] auto get_enodes_iter(uint8_t reg) const -> ENodesIter const & { return enodes_iters[reg]; }

  /// Get parents iterator for a register
  [[nodiscard]] auto get_parents_iter(uint8_t reg) -> ParentsIter & { return parents_iters[reg]; }

  [[nodiscard]] auto get_parents_iter(uint8_t reg) const -> ParentsIter const & { return parents_iters[reg]; }

  /// Get all e-classes iterator for a register
  [[nodiscard]] auto get_eclasses_iter(uint8_t reg) -> AllEClassesIter & { return eclasses_iters[reg]; }

  [[nodiscard]] auto get_eclasses_iter(uint8_t reg) const -> AllEClassesIter const & { return eclasses_iters[reg]; }

  /// Start a symbol-filtered e-classes iteration on a register
  /// @pre set is non-empty (caller must check before calling)
  void start_symbol_eclasses_iter(uint8_t reg, std::span<EClassId const> eclasses) {
    assert(!eclasses.empty());
    symbol_eclasses_iters[reg] = SymbolEClassesIter{eclasses};
  }

  /// Get symbol-filtered e-classes iterator for a register
  [[nodiscard]] auto get_symbol_eclasses_iter(uint8_t reg) -> SymbolEClassesIter & {
    return symbol_eclasses_iters[reg];
  }

  [[nodiscard]] auto get_symbol_eclasses_iter(uint8_t reg) const -> SymbolEClassesIter const & {
    return symbol_eclasses_iters[reg];
  }

  /// Binds a slot. Never rejects a value: whether one was explored before
  /// depends on every enclosing loop, not only on the slots bound so far, so
  /// pruning on it loses matches.
  void bind(std::size_t slot, EClassId eclass) { slots[slot] = eclass; }

  /// Interns the current slots into `arena` and answers the match, unless
  /// this execution already yielded the same tuple: then nothing is kept.
  /// Inlined into the dispatch loop: it runs once per match, and as a call it
  /// saved and restored the loop's registers each time.
  [[nodiscard]] [[gnu::always_inline]] auto yield_into(MatchArena &arena) -> std::optional<PatternMatch> {
    if (layout->arena != &arena) [[unlikely]] {
      // Offsets into another arena resolve to nothing, so drop them before
      // anything hashes one. The set destroys its keys without consulting the
      // hasher, which is what makes dropping them safe.
      yielded.clear();
      layout->arena = &arena;
    }
    // Clearing the arena while the set still holds offsets leaves every key
    // naming a row past the end of the pool, and only the order of the
    // caller's calls keeps the two apart: the arena is cleared between
    // executions, where the reset has already emptied the set.
    assert((yielded.empty() || arena.size() != 0) &&
           "the match arena was cleared while the yielded set still held offsets into it");
    auto const match = arena.intern(slots);
    if (yielded.insert(match).second) return match;
    arena.discard_last(match, slots.size());
    return std::nullopt;
  }

  /// Get bound value
  [[nodiscard]] auto get(std::size_t slot) const -> EClassId { return slots[slot]; }
};

inline void VMState::reset(VMStateConfig const &cfg) {
  slots.assign(cfg.num_slots, EClassId{});
  pc = 0;

  assert(cfg.num_eclass_regs <= eclass_regs.size() && cfg.num_enode_regs <= enode_regs.size());

  // Clearing keeps the buckets, so a long pass pays for its capacity once.
  yielded.clear();
  layout->width = cfg.num_slots;
}

}  // namespace memgraph::planner::core::pattern::vm
