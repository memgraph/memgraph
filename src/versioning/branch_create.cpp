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

#include <spdlog/spdlog.h>

#include "storage/v2/inmemory/storage.hpp"
#include "versioning/branch_engine.hpp"
#include "versioning/gate.hpp"
#include "versioning/refusals.hpp"

namespace memgraph::versioning {

std::expected<BranchInfo, std::string> CreateBranchOnMain(VersionStore &version_store, storage::InMemoryStorage &main,
                                                          std::string name, storage::LentHold main_hold) {
  if (main.GetStorageMode() != storage::StorageMode::IN_MEMORY_TRANSACTIONAL) {
    return std::unexpected(std::string{GateErrorMessage(GateError::kUnsupportedStorageMode)});
  }
  return version_store.CreateBranch(
      std::move(name),
      [&main, main_hold](const BranchInfo &info,
                         uint64_t fork_ts) -> std::expected<std::unique_ptr<BranchCore>, std::string> {
        auto built = BranchCore::Build(main, info.fork, fork_ts, info.id, main_hold);
        if (!built) return std::unexpected(std::move(built.error().message));
        return std::move(*built);
      });
}

std::expected<void, std::string> CreateBranch(VersionStore &version_store, storage::InMemoryStorage &main,
                                              std::string name, std::chrono::milliseconds timeout,
                                              const std::function<ReplicationFacts()> &replication) {
  if (replication().has_replicas) return std::unexpected(std::string{kCreateBranchWithReplicas});
  auto guard = storage::AcquireGuardOrThrow(&main, storage::StorageAccessType::READ, timeout);
  auto created = CreateBranchOnMain(version_store, main, name, storage::LentHold{guard});
  if (!created) return std::unexpected(std::move(created.error()));
  // A role change or REGISTER REPLICA that began before the branch registered has not been refused by the branch check,
  // and refuses under the repl_state write lock: whichever takes that lock second sees the other and backs off.
  const auto facts = replication();
  if (!facts.is_main || facts.has_replicas) {
    if (const auto undone = version_store.DropBranch(name); !undone) {
      spdlog::error("Could not undo branch '{}' after the replication state changed: {}", name, undone.error());
    }
    return std::unexpected(std::string{facts.is_main ? kCreateBranchWithReplicas : kBranchesRefusedOnReplica});
  }
  return {};
}

}  // namespace memgraph::versioning
