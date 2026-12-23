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
#include <expected>
#include <functional>
#include <string>

#include "storage/v2/storage.hpp"
#include "versioning/branch_info.hpp"
#include "versioning/version_store.hpp"

namespace memgraph::storage {
class InMemoryStorage;
}  // namespace memgraph::storage

namespace memgraph::versioning {

// Forks `name` from main's current state and registers it, building its core on `main_hold`: a main_lock_ READ hold the
// caller owns, which also keeps the storage mode checked here from changing. The hold is back with the caller on
// return. A failure is the user-facing message.
std::expected<BranchInfo, std::string> CreateBranchOnMain(VersionStore &version_store, storage::InMemoryStorage &main,
                                                          std::string name, storage::LentHold main_hold);

// What the instance's replication state says about branches, read under its lock on each call.
struct ReplicationFacts {
  bool is_main;
  bool has_replicas;
};

// The CREATE BRANCH statement: takes its own READ hold of main (throwing the storage's timeout exception when it cannot
// within `timeout`), lends it to the build, and backs the branch out if the instance became a replica or registered a
// replica meanwhile. A refusal is the user-facing message.
std::expected<void, std::string> CreateBranch(VersionStore &version_store, storage::InMemoryStorage &main,
                                              std::string name, std::chrono::milliseconds timeout,
                                              const std::function<ReplicationFacts()> &replication);

}  // namespace memgraph::versioning
