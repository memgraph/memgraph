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
#include <memory>
#include <optional>

#include "storage/v2/inmemory/storage.hpp"
#include "versioning/branch_engine.hpp"

namespace memgraph::tests::versioning_core {

// A core for a branch forked from `main` at `fork_ts` (a pinned RegisterForkPin timestamp), taking the fork point from
// main's current counters as the registry does. For unit tests that have no registry; a session reaches a core through
// the registry. Each transaction on it is `core->Access(...)`.
inline std::expected<std::shared_ptr<memgraph::versioning::BranchCore>, memgraph::versioning::BranchCore::BuildError>
CoreFromFork(memgraph::storage::InMemoryStorage &main, uint64_t fork_ts,
             std::optional<uint64_t> branch_id = std::nullopt) {
  // Read after the fork pin, as AcquireForkPoint does (src/dbms/database.cpp).
  auto const vertex_gid_floor = main.vertex_id_.load(std::memory_order_acquire);
  auto const edge_gid_floor = main.edge_id_.load(std::memory_order_acquire);
  auto const counts = main.GetApproximateCounts();
  memgraph::versioning::ForkPoint const fork{.vertex_gid_floor = vertex_gid_floor,
                                             .edge_gid_floor = edge_gid_floor,
                                             .counts = {.vertices = counts.vertices, .edges = counts.edges}};
  return memgraph::versioning::BranchCore::Build(main, fork, fork_ts, branch_id);
}

}  // namespace memgraph::tests::versioning_core
