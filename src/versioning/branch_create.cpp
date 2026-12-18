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

#include "versioning/branch_create.hpp"

#include <memory>
#include <utility>

#include "storage/v2/inmemory/storage.hpp"
#include "versioning/branch_engine.hpp"
#include "versioning/gate.hpp"

namespace memgraph::versioning {

std::expected<BranchInfo, CreateBranchError> CreateBranchOnMain(VersionStore &version_store,
                                                                storage::InMemoryStorage &main, std::string name,
                                                                storage::LentHold main_hold) {
  using Kind = CreateBranchError::Kind;
  if (main.GetStorageMode() != storage::StorageMode::IN_MEMORY_TRANSACTIONAL) {
    return std::unexpected(
        CreateBranchError{Kind::kFailed, std::string{GateErrorMessage(GateError::kUnsupportedStorageMode)}});
  }
  if (main.IsBroken()) return std::unexpected(CreateBranchError{.kind = Kind::kBrokenMain, .message = {}});
  auto created = version_store.CreateBranch(
      std::move(name),
      [&main, main_hold](const BranchInfo &info,
                         uint64_t fork_ts) -> std::expected<std::unique_ptr<BranchCore>, std::string> {
        auto built = BranchCore::Build(main, info.fork, fork_ts, info.id, main_hold);
        if (!built) return std::unexpected(std::move(built.error().message));
        return std::move(*built);
      });
  if (!created) return std::unexpected(CreateBranchError{Kind::kFailed, std::move(created.error())});
  return *created;
}

}  // namespace memgraph::versioning
