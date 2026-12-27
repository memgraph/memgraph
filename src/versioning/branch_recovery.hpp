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
#include <span>
#include <string>

#include "storage/v2/inmemory/storagefwd.hpp"

namespace memgraph::versioning {

class Branch;
class VersionStore;

// Replays the WAL in `wal_dir` into the freshly built core of `branch`: base-object records go through the write
// resolver, native ones are applied at their recorded gids. Unreadable or empty files are skipped; a seq-num gap, a CRC
// failure or a record that does not apply (including one for a base object main lacks) fails; no file is modified.
[[nodiscard]] std::expected<void, std::string> ReplayBranchWal(const std::shared_ptr<Branch> &branch,
                                                               const std::filesystem::path &wal_dir);

// Startup only, after the VersionStore is built and before the database serves: builds each available branch's core
// with its WAL replayed, then raises main's id counters to at least the gids each branch holds. A branch that cannot be
// recovered (a replay error, or a missing branch or WAL directory) is marked unavailable and the start goes on. A
// failed replay raises main from the gids it got through; a branch that never got a core only to its fork floors. If
// such a branch comes back later, its natives can share gids with objects main created meanwhile (ids are not unique
// across main and a branch; harmless in v1 as branch reads never consult main above the floor, revisit before any
// diff/merge). Throws only std::bad_alloc.
void RecoverBranches(VersionStore &store, storage::InMemoryStorage &main);

}  // namespace memgraph::versioning
