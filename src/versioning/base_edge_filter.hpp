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

#ifndef MG_ENTERPRISE
#error "versioning/base_edge_filter.hpp is enterprise-only"
#endif

#include "storage/v2/edge.hpp"
#include "storage/v2/edge_ref.hpp"
#include "storage/v2/transaction.hpp"
#include "storage/v2/view.hpp"
#include "versioning/edge_overlay_index.hpp"
#include "versioning/overlay_state.hpp"

namespace memgraph::versioning {

// Whether a base edge of one expansion is deleted on the branch at a view. Inactive (empty) when the expanded base
// vertex has no overlay, or one that never claimed a base edge (BaseVertexOverlay::claims is null): deleting a base
// edge creates both endpoints' overlays and claims it into them, so main's adjacency is then the answer.
// Otherwise each edge is looked up by gid in the edge overlay index, and the stock delta walk of its overlay decides.
// Holds the index and the transaction of the branch context that made it, so it must not outlive that call.
class BaseEdgeFilter {
 public:
  // Inactive: nothing is deleted.
  BaseEdgeFilter() = default;

  // `properties_on_edges`: main's config, which says whether an EdgeRef of its adjacency is a pointer or a bare gid.
  BaseEdgeFilter(const EdgeOverlayIndex &index, const storage::Transaction *transaction, storage::View view,
                 bool properties_on_edges) noexcept
      : index_(&index), transaction_(transaction), view_(view), properties_on_edges_(properties_on_edges) {}

  bool empty() const noexcept { return index_ == nullptr; }

  // `ref` is an EdgeRef of main's adjacency.
  bool Contains(storage::EdgeRef ref) const noexcept {
    if (index_ == nullptr) return false;
    const auto *const overlay = index_->Find(properties_on_edges_ ? ref.ptr->gid : ref.gid);
    return overlay != nullptr && overlay::IsDeleted(transaction_, overlay, view_);
  }

 private:
  const EdgeOverlayIndex *index_{nullptr};
  const storage::Transaction *transaction_{nullptr};
  storage::View view_{storage::View::NEW};
  bool properties_on_edges_{false};
};

}  // namespace memgraph::versioning
