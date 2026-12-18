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

#include <expected>
#include <string>
#include <string_view>

#include "storage/v2/storage.hpp"
#include "versioning/branch_info.hpp"
#include "versioning/version_store.hpp"

namespace memgraph::storage {
class InMemoryStorage;
}  // namespace memgraph::storage

namespace memgraph::versioning {

struct CreateBranchError {
  // Main came up empty after a recovery failure; a branch forked from it would hide that.
  enum class Kind : uint8_t { kBrokenMain, kFailed };
  Kind kind;
  // The user-facing message of a kFailed.
  std::string message;
};

// Forks `name` from main's current state and registers it, building its core on `main_hold`: a main_lock_ READ hold the
// caller owns, which also keeps the storage mode checked here from changing. The hold is back with the caller on
// return.
std::expected<BranchInfo, CreateBranchError> CreateBranchOnMain(VersionStore &version_store,
                                                                storage::InMemoryStorage &main, std::string name,
                                                                storage::LentHold main_hold);

}  // namespace memgraph::versioning
