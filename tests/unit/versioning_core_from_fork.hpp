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
#include <filesystem>
#include <memory>
#include <utility>

#include "storage/v2/inmemory/storage.hpp"
#include "versioning/branch_engine.hpp"
#include "versioning/version_store.hpp"

namespace memgraph::tests::versioning_core {

// A Branch with a core, forked from `main` at `fork_ts` (a pinned RegisterForkPin timestamp), taking the fork point
// from main's current counters as the registry does. For unit tests that have no registry. The Branch does not release
// the pin: the test owns it. Each transaction on it is `branch->Access(...)`.
inline std::expected<std::shared_ptr<memgraph::versioning::Branch>, memgraph::versioning::BranchCore::BuildError>
BranchFromFork(memgraph::storage::InMemoryStorage &main, uint64_t fork_ts, uint64_t branch_id) {
  // Read after the fork pin, as AcquireForkPoint does (src/dbms/database.cpp).
  auto const vertex_gid_floor = main.vertex_id_.load(std::memory_order_acquire);
  auto const edge_gid_floor = main.edge_id_.load(std::memory_order_acquire);
  auto const counts = main.GetApproximateCounts();
  memgraph::versioning::ForkPoint const fork{.vertex_gid_floor = vertex_gid_floor,
                                             .edge_gid_floor = edge_gid_floor,
                                             .counts = {.vertices = counts.vertices, .edges = counts.edges}};
  auto guard = memgraph::storage::AcquireGuardOrThrow(&main, memgraph::storage::StorageAccessType::READ, std::nullopt);
  auto core =
      memgraph::versioning::BranchCore::Build(main, fork, fork_ts, branch_id, memgraph::storage::LentHold{guard});
  if (!core) return std::unexpected(std::move(core.error()));
  auto branch = std::make_shared<memgraph::versioning::Branch>(
      "test",
      memgraph::versioning::BranchInfo{.fork = fork},
      fork_ts,
      [](uint64_t) {},
      std::filesystem::path{},
      /*plan_cache_capacity=*/10);
  branch->AttachCore(std::move(*core));
  return branch;
}

}  // namespace memgraph::tests::versioning_core
