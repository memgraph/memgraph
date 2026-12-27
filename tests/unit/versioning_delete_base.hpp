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

// Base-object deletes by gid or accessor through the one batch entry, BranchContext::DetachDelete, as the query layer
// and WAL replay delete. In namespace memgraph::versioning so that a call with a BranchContext finds them by ADL.
#pragma once

#include <expected>

#include "storage/v2/edge_accessor.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/result.hpp"
#include "versioning/branch_engine.hpp"

namespace memgraph::versioning {

// NONEXISTENT_OBJECT if the base state has no such vertex; false if the delete was a no-op (already deleted).
inline storage::Result<bool> DeleteBaseVertexOn(BranchContext &ctx, storage::Gid gid, bool detach) {
  auto base_vertex = ctx.FindBaseVertex(gid);
  if (!base_vertex) return std::unexpected(storage::Error::NONEXISTENT_OBJECT);
  auto deleted = ctx.DetachDelete({&*base_vertex}, {}, detach);
  if (!deleted) return std::unexpected(deleted.error());
  return deleted->has_value();
}

// False if the delete was a no-op (already deleted, or an endpoint is).
inline storage::Result<bool> DeleteBaseEdgeOn(BranchContext &ctx, const storage::EdgeAccessor &base_edge) {
  auto edge = base_edge;
  auto deleted = ctx.DetachDelete({}, {&edge}, /*detach=*/false);
  if (!deleted) return std::unexpected(deleted.error());
  return deleted->has_value();
}

}  // namespace memgraph::versioning
