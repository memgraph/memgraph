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

#include "versioning/branch_stats.hpp"

#include <algorithm>
#include <set>

#include "storage/v2/storage.hpp"
#include "utils/exceptions.hpp"
#include "utils/logging.hpp"
#include "versioning/branch_engine.hpp"

namespace memgraph::versioning {

std::vector<std::string> BranchNames(const Branch &branch, bool labels, std::vector<std::string> main_names) {
  auto *const core = branch.core();
  DMG_ASSERT(core != nullptr, "BranchNames: the branch has no core.");
  auto const &storage = core->branch_storage();
  std::set<std::string, std::less<>> seen(main_names.begin(), main_names.end());
  auto const add = [&](std::string const &name) {
    if (seen.insert(name).second) main_names.push_back(name);
  };
  if (labels) {
    for (auto const label : storage.ListAllPossiblyPresentVertexLabels()) add(storage.LabelToName(label));
  } else {
    for (auto const type : storage.ListAllPossiblyPresentEdgeTypes()) add(storage.EdgeTypeToName(type));
  }
  return main_names;
}

BranchStorageCounts BranchStorageInfo(Branch &branch, std::optional<std::chrono::milliseconds> timeout) {
  auto *const core = branch.core();
  DMG_ASSERT(core != nullptr, "BranchStorageInfo: the branch has no core.");
  auto const counts = core->ApproximateCounts();
  uint64_t deleted = 0;
  if (core->change_filters().MayHaveAnyVertexDeleted()) {
    try {
      deleted = branch.Access(storage::StorageAccessType::READ, std::nullopt, timeout)->DeletedBaseVertexCount();
    } catch (const std::exception &e) {
      throw utils::BasicException(
          "Cannot count the vertices branch '{}' deleted, so its vertex count is unavailable: {}",
          branch.name(),
          e.what());
    }
  }
  BranchStorageCounts result{.vertices = counts.vertices - std::min(counts.vertices, deleted),
                             .edges = counts.edges,
                             .unreleased_deltas = branch.UnreleasedDeltas()};
  if (result.vertices != 0) {
    result.average_degree = 2.0 * static_cast<double>(result.edges) / static_cast<double>(result.vertices);
  }
  return result;
}

}  // namespace memgraph::versioning
