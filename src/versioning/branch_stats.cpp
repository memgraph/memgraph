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

namespace {

template <typename Ids, typename ToName>
std::vector<std::string> MergeNames(std::vector<std::string> names, const Ids &ids, ToName &&to_name) {
  std::set<std::string, std::less<>> seen(names.begin(), names.end());
  for (auto const id : ids) {
    if (auto const &name = to_name(id); seen.insert(name).second) names.push_back(name);
  }
  return names;
}

}  // namespace

std::vector<std::string> BranchLabelNames(const Branch &branch, const storage::Storage &main,
                                          std::vector<std::string> main_names) {
  auto *const core = branch.core();
  DMG_ASSERT(core != nullptr, "BranchLabelNames: the branch has no core.");
  return MergeNames(std::move(main_names),
                    core->branch_storage().ListAllPossiblyPresentVertexLabels(),
                    [&main](auto const label) -> const std::string & { return main.LabelToName(label); });
}

std::vector<std::string> BranchEdgeTypeNames(const Branch &branch, const storage::Storage &main,
                                             std::vector<std::string> main_names) {
  auto *const core = branch.core();
  DMG_ASSERT(core != nullptr, "BranchEdgeTypeNames: the branch has no core.");
  return MergeNames(std::move(main_names),
                    core->branch_storage().ListAllPossiblyPresentEdgeTypes(),
                    [&main](auto const type) -> const std::string & { return main.EdgeTypeToName(type); });
}

BranchStorageCounts BranchStorageInfo(const std::shared_ptr<Branch> &branch,
                                      std::optional<std::chrono::milliseconds> timeout) {
  auto *const core = branch->core();
  DMG_ASSERT(core != nullptr, "BranchStorageInfo: the branch has no core.");
  auto const counts = core->ApproximateCounts();
  uint64_t deleted = 0;
  if (core->change_filters().MayHaveAnyVertexDeleted()) {
    try {
      deleted = core->Access(branch, storage::StorageAccessType::READ, std::nullopt, timeout)->DeletedBaseVertexCount();
    } catch (const std::exception &e) {
      throw utils::BasicException(
          "Cannot count the vertices branch '{}' deleted, so its vertex count is unavailable: {}",
          branch->name(),
          e.what());
    }
  }
  BranchStorageCounts result{.vertices = counts.vertices - std::min(counts.vertices, deleted),
                             .edges = counts.edges,
                             .unreleased_deltas = core->UnreleasedDeltas()};
  if (result.vertices != 0) {
    result.average_degree = 2.0 * static_cast<double>(result.edges) / static_cast<double>(result.vertices);
  }
  return result;
}

}  // namespace memgraph::versioning
