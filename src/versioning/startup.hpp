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

#ifdef MG_ENTERPRISE

#include <functional>
#include <memory>

#include "storage/v2/config.hpp"
#include "storage/v2/durability/durability.hpp"
#include "storage/v2/storage.hpp"
#include "versioning/branch_ledger.hpp"
#include "versioning/version_store.hpp"

namespace memgraph::versioning {

// Builds main's storage for the given config; `history_floor` bounds what it recovers (empty: everything).
using CreateMain = std::function<std::unique_ptr<storage::Storage>(storage::Config, storage::durability::HistoryFloor)>;

struct OpenedMain {
  std::unique_ptr<storage::Storage> storage;
  std::unique_ptr<VersionStore> version_store;
};

// Builds the in-memory main hosting `ledger`'s branches; an empty ledger is just `create_main(config, {})`. Recovers to
// the oldest fork and replays the rest under a fork pin per branch. If unlicensed or that recovery fails, main recovers
// alone with its retention floor at the oldest fork and every branch is unavailable; so is one forked past what main
// recovered. Throws if the ledger is unreadable. `create_main` runs once or twice; constructor-time only.
// Unlicensed at startup means unavailable until a licensed restart, unlike a license lost at runtime (read-only).
// `plan_cache_capacity` is each branch's plan cache size.
OpenedMain OpenMainWithBranches(const storage::Config &config, BranchLedger ledger, bool licensed,
                                const CreateMain &create_main, size_t plan_cache_capacity);

}  // namespace memgraph::versioning

#endif
