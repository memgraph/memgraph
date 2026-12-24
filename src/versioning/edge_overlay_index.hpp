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
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <utility>

#include "storage/v2/edge.hpp"
#include "storage/v2/edge_ref.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/vertex.hpp"
#include "utils/db_aware_allocator.hpp"
#include "utils/logging.hpp"
#include "versioning/gid_table.hpp"
#include "versioning/overlay_index.hpp"

namespace memgraph::versioning {

// Every Edge* an EdgeOverlayIndex hands out points at the base of one of these.
struct BaseEdgeOverlay : storage::Edge {
  BaseEdgeOverlay(storage::Gid gid, storage::EdgeRef base_edge) noexcept
      : storage::Edge(gid, nullptr), base_edge(base_edge) {}

  // As main holds it: a pointer, or a bare gid when main has no edge properties. Alive while the fork pin holds main's
  // GC below fork_ts.
  storage::EdgeRef base_edge;

  // This edge's entry sits in the from overlay's out_edges / the to overlay's in_edges (see ClaimBaseEdge). Written
  // under that vertex's lock, never cleared: a stock delete pops the entry, an abort restores it.
  std::atomic<bool> out_claimed{false};
  std::atomic<bool> in_claimed{false};
};

static_assert(sizeof(BaseEdgeOverlay) == 48, "the 48 B jemalloc class");

// A branch's base-edge overlays: delta-less heap Edges keyed by base edge gid, in a lock-free GidTable. Insert-only;
// owns the overlays, so declare it after the branch storage and the teardown arena scope (overlay delta chains point
// at these Edges).
class EdgeOverlayIndex : private GidTable<BaseEdgeOverlay> {
 public:
  using GidTable<BaseEdgeOverlay>::Floor;

  // `gid_floor`: every overlay's gid is below it (the fork's edge gid floor).
  explicit EdgeOverlayIndex(uint64_t gid_floor) : GidTable(gid_floor) {}

  // `overlay` must come from this index.
  static storage::EdgeRef BaseOf(const storage::Edge *overlay) noexcept {
    return static_cast<const BaseEdgeOverlay *>(overlay)->base_edge;
  }

  storage::Edge *Find(storage::Gid gid) const noexcept { return Lookup(gid); }

  // The base edge `gid`'s overlay was created for, as main holds it. Empty if there is no overlay.
  std::optional<storage::EdgeRef> FindBase(storage::Gid gid) const noexcept {
    const auto *overlay = Lookup(gid);
    if (overlay == nullptr) return std::nullopt;
    return overlay->base_edge;
  }

  // Returns the overlay for `gid` (below the floor), creating one if none exists; `base_edge` is recorded only by the
  // creating call. Racing creators each build one; the first published stands. A throw publishes nothing.
  // @throw utils::OutOfMemoryException, std::bad_alloc
  storage::Edge *GetOrCreate(storage::Gid gid, storage::EdgeRef base_edge) {
    MG_ASSERT(gid.AsUint() < Floor(), "an overlay is only for a base edge.");
    if (auto *found = Lookup(gid); found != nullptr) return found;
    auto candidate = memory::MakeDbAwareUnique<BaseEdgeOverlay>(gid, base_edge);
    auto *winner = Publish(gid, candidate.get());
    if (winner == candidate.get()) candidate.release();
    return winner;
  }
};

// Puts `edge_ov`'s entry into `from_ov`->out_edges and `to_ov`->in_edges, with no delta, so the stock delete of the
// overlay edge finds and pops it. Each side is claimed at most once (its flag), tested and set under that vertex's own
// lock, one lock at a time (never nested; a self-loop takes the lock once for both sides). A side whose overlay vertex
// is deleted is skipped with its flag unset: the stock delete treats that edge as a no-op there. No index lookup or
// publish happens under a lock, so the caller passes the overlays it created. A claiming side also lists the edge in
// its vertex overlay's `claims`, before the stock delete creates any delta. `edge_ov` MUST be a BaseEdgeOverlay. A
// throw leaves each side claimed or untouched; a later claim completes it.
// @throw utils::OutOfMemoryException, std::bad_alloc
inline void ClaimBaseEdge(BaseVertexOverlay *from_ov, BaseVertexOverlay *to_ov, storage::Edge *edge_ov,
                          storage::EdgeTypeId type) {
  auto *edge = static_cast<BaseEdgeOverlay *>(edge_ov);
  const storage::EdgeRef ref{edge_ov};
  // The caller holds `ov`'s lock. Makes room for one more claim before the adjacency entry goes in, so listing the
  // claim after it cannot throw: a claim is listed exactly when its entry is.
  const auto make_room = [](BaseVertexOverlay *ov, bool out) -> BaseClaims::List & {
    auto *claims = ov->claims.load(std::memory_order_relaxed);
    if (claims == nullptr) {
      claims = memory::MakeDbAwareUnique<BaseClaims>().release();
      ov->claims.store(claims, std::memory_order_release);
    }
    auto &list = out ? claims->out : claims->in;
    if (list.size() == list.capacity()) list.reserve(list.capacity() == 0 ? 1 : 2 * list.capacity());
    return list;
  };
  const auto claim_out = [&] {
    if (from_ov->deleted() || edge->out_claimed.load(std::memory_order_relaxed)) return;
    auto &claims = make_room(from_ov, true);
    from_ov->out_edges.emplace_back(type, to_ov, ref);
    claims.push_back(edge_ov);
    edge->out_claimed.store(true, std::memory_order_release);
  };
  const auto claim_in = [&] {
    if (to_ov->deleted() || edge->in_claimed.load(std::memory_order_relaxed)) return;
    auto &claims = make_room(to_ov, false);
    to_ov->in_edges.emplace_back(type, from_ov, ref);
    claims.push_back(edge_ov);
    edge->in_claimed.store(true, std::memory_order_release);
  };
  if (from_ov == to_ov) {
    const std::unique_lock guard{from_ov->lock};
    claim_out();
    claim_in();
    return;
  }
  {
    const std::unique_lock guard{from_ov->lock};
    claim_out();
  }
  {
    const std::unique_lock guard{to_ov->lock};
    claim_in();
  }
}

}  // namespace memgraph::versioning
