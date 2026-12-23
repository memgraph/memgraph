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

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "versioning/version_store.hpp"

namespace memgraph::versioning {

// `main_names` (a database's label names, or edge-type names if !labels) plus those the branch storage possibly holds:
// names on branch-created objects and labels written on base vertices. Deduplicated, main's order first. Metadata
// only, no graph scan.
std::vector<std::string> BranchNames(const Branch &branch, bool labels, std::vector<std::string> main_names);

// What SHOW STORAGE INFO reports of a branch in place of the database's own figures.
struct BranchStorageCounts {
  uint64_t vertices{0};
  uint64_t edges{0};
  uint64_t unreleased_deltas{0};
  double average_degree{0.0};
};

// The branch's counts: BranchCore::ApproximateCounts less the base vertices the branch deleted (committed deletes
// only; the planner's estimates, BranchContext::ApproximateVertexCount, keep them). The edge count is not corrected:
// the branch storage subtracts a base edge when its delete is applied, so an open transaction's deletes are already
// out of it, and a committed-only figure would need an engine counter that does not exist.
// The deleted-vertex correction opens a short READ accessor on the branch; `timeout` bounds the wait.
// @throw utils::BasicException if that accessor cannot be opened.
// Requires a branch with a core, owned by a shared_ptr.
BranchStorageCounts BranchStorageInfo(Branch &branch, std::optional<std::chrono::milliseconds> timeout);

}  // namespace memgraph::versioning
