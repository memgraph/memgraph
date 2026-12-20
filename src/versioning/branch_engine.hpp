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
#include <expected>
#include <functional>
#include <memory>
#include <optional>
#include <string>

#include "memory/db_arena_fwd.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "versioning/branch_change_filter.hpp"
#include "versioning/branch_info.hpp"
#include "versioning/edge_overlay_index.hpp"
#include "versioning/overlay_index.hpp"

namespace memgraph::versioning {

// The branch storage's config: main's, with durability, auto-creation and per-commit extras switched off.
storage::Config BranchStorageConfig(const storage::Config &main_config);

// Shared per-branch state, one per live branch and shared by every session that has it checked out. Session writes live
// in the branch storage (MVCC) or in the lock-free filters here. The branch storage shares main's NameIdMapper, so
// names have one id on both sides. Changes to base objects are MVCC deltas on overlays owned by the overlay indexes,
// not entries of the branch storage's vertices_/edges_. Native gids come from main's counters (plain fetch_add); the
// branch's ForkPoint floors split the gid space: below = base object, at or above = native. Must not outlive the
// Database's storage.
class BranchCore {
 public:
  // Build fails if fork_ts is no longer pinned.
  struct BuildError {
    std::string message;
  };

  // Builds an empty, non-durable branch storage whose gid floors are `fork`'s, and mirrors main's enum definitions. The
  // branch storage has properties_on_edges and heavy edges whatever main's config says, so code that interprets an
  // EdgeRef read from main must consult MAIN's config (`main().config_`). `fork_ts` is the branch's runtime fork pin
  // (Branch::fork_ts()).
  static std::expected<std::unique_ptr<BranchCore>, BuildError> Build(storage::InMemoryStorage &main,
                                                                      const ForkPoint &fork, uint64_t fork_ts);

  BranchCore(const BranchCore &) = delete;
  BranchCore &operator=(const BranchCore &) = delete;
  BranchCore(BranchCore &&) = delete;
  BranchCore &operator=(BranchCore &&) = delete;
  ~BranchCore();

  storage::InMemoryStorage &branch_storage() { return *branch_storage_; }

  storage::InMemoryStorage &main() { return *main_; }

  // Per-kind change filters (branch_change_filter.hpp); lock-free, safe for concurrent sessions. The first Record
  // of a kind allocates its words and can throw std::bad_alloc, before the caller writes anything.
  BranchChangeFilters &change_filters() { return change_filters_; }

  const BranchChangeFilters &change_filters() const { return change_filters_; }

  OverlayIndex &overlay_index() { return overlay_index_; }

  EdgeOverlayIndex &edge_overlay_index() { return edge_overlay_index_; }

 private:
  BranchCore(storage::InMemoryStorage *main, const ForkPoint &fork,
             std::unique_ptr<storage::InMemoryStorage> branch_storage);

  // Emplaced by ~BranchCore and destroyed last: the overlays go back to main's arenas whichever thread drops the last
  // reference.
  std::optional<memory::DbArenaScope> teardown_scope_;
  storage::InMemoryStorage *main_;  // Not owned.
  std::unique_ptr<storage::InMemoryStorage> branch_storage_;

  BranchChangeFilters change_filters_;

  // Own the overlays the branch storage's deltas and indexes point at. Declared after branch_storage_ and
  // teardown_scope_, so destroyed before the scope and after the branch storage, which ~BranchCore resets first.
  OverlayIndex overlay_index_;
  EdgeOverlayIndex edge_overlay_index_;
};

}  // namespace memgraph::versioning
