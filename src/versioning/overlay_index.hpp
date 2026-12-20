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

#include <atomic>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <span>
#include <type_traits>

#include "storage/v2/id_types.hpp"
#include "storage/v2/vertex.hpp"
#include "utils/db_aware_allocator.hpp"
#include "utils/logging.hpp"
#include "utils/small_vector.hpp"
#include "versioning/gid_table.hpp"
#include "versioning/overlay_state.hpp"

namespace memgraph::versioning {

// Base edge overlays a vertex overlay has claimed, by direction; a self-loop is in both lists.
struct BaseClaims {
  using List = utils::small_vector<storage::Edge *, memory::DbAwareAllocator<storage::Edge *>>;

  List out;
  List in;
};

// Every Vertex* an OverlayIndex hands out points at the base of one of these.
struct BaseVertexOverlay : storage::Vertex {
  BaseVertexOverlay(storage::Gid gid, storage::Vertex *base_vertex) noexcept
      : storage::Vertex(gid, nullptr), base_vertex(base_vertex) {}

  // Main's vertex; alive while the branch's fork pin holds main's GC below fork_ts.
  storage::Vertex *base_vertex;

  ~BaseVertexOverlay() { memory::ArenaAwareDeleter<BaseClaims>{}(claims.load(std::memory_order_relaxed)); }

  // The only candidates for a base edge delete (ClaimBaseEdge), by direction. Release-published by the first claim; the
  // lists grow insert-only under `lock`. Null: none claimed, so main's adjacency is the answer; non-null may be empty.
  std::atomic<BaseClaims *> claims{nullptr};
};

static_assert(sizeof(BaseVertexOverlay) == 96, "the 96 B jemalloc class");

// A branch's base-vertex overlays keyed by base gid: delta-less heap Vertex overlays (outside the branch storage's
// vertices_) in a lock-free GidTable. An overlay means main's vertex has its branched bit set (callers set it first).
// Owns the overlays, so the owner must destroy the branch storage first (its deltas point at them).
class OverlayIndex : private GidTable<BaseVertexOverlay> {
 public:
  using BaseVertexOverlay = versioning::BaseVertexOverlay;
  using GidTable<BaseVertexOverlay>::Floor;

  // `gid_floor`: every overlay's gid is below it.
  explicit OverlayIndex(uint64_t gid_floor) : GidTable(gid_floor) {}

  struct Found {
    storage::Vertex *overlay{nullptr};
    storage::Vertex *base_vertex{nullptr};
  };

  Found Find(storage::Gid gid) const noexcept {
    auto *overlay = Lookup(gid);
    if (overlay == nullptr) return {};
    return {overlay, overlay->base_vertex};
  }

  // Returns the overlay for `gid` (below the floor), creating one if none exists. Only a creating call runs
  // `read_labels`, which must return the labels at the fork point (`base_vertex` is main's live vertex), before taking
  // the span and before publishing; later calls ignore both. Racing creators each build one; the first published
  // stands.
  // @throw utils::OutOfMemoryException, std::bad_alloc
  template <typename ReadLabels>
    requires std::convertible_to<std::invoke_result_t<ReadLabels>, std::span<const storage::LabelId>>
  storage::Vertex *GetOrCreate(storage::Gid gid, storage::Vertex *base_vertex, ReadLabels &&read_labels) {
    MG_ASSERT(gid.AsUint() < Floor(), "an overlay is only for a base vertex.");
    if (auto *found = Lookup(gid); found != nullptr) return found;
    auto overlay = memory::MakeDbAwareUnique<BaseVertexOverlay>(gid, base_vertex);
    overlay::CopyBaseLabels(overlay.get(), std::invoke(std::forward<ReadLabels>(read_labels)));
    auto *winner = Publish(gid, overlay.get());
    if (winner == overlay.get()) overlay.release();
    return winner;
  }

  // Calls `fn(overlay)` for every overlay in ascending gid order until it returns false. Concurrent creators may or may
  // not be visited. Returns true if every overlay was visited.
  template <std::predicate<storage::Vertex *> Fn>
  bool ForEachOverlay(Fn &&fn) const {
    return ForEach([&](BaseVertexOverlay *overlay) { return fn(static_cast<storage::Vertex *>(overlay)); });
  }
};

}  // namespace memgraph::versioning
