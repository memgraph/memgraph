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

namespace memgraph::storage::durability {
struct WalDurabilityInfo;
}  // namespace memgraph::storage::durability

namespace memgraph::versioning {

class BranchCore;
class VersionStore;

// Replays the branch WAL `files` (as GetWalFiles lists them in the branch's WAL directory, which skips an unreadable
// file or one with no whole transaction) into `core`, just built from the branch's ForkPoint with no session yet, once
// main is recovered to the fork point. Base-object records go through the BranchContext write resolver as the live
// write did; a base object main no longer has is an error. Native objects keep their recorded gids, and the branch
// storage's id counters end past them. Afterwards the branch-storage clock is past every replayed commit and WAL
// numbering continues. Chained as main's recovery does: an unfinalized file with some whole transactions is replayed to
// the last one, and a seq-num gap, a CRC failure or an inapplicable record is an error. No file is renamed, deleted or
// written. Never throws.
[[nodiscard]] std::expected<void, std::string> ReplayBranchWal(
    std::shared_ptr<BranchCore> core, std::span<const storage::durability::WalDurabilityInfo> files);

// Startup only, after the VersionStore is constructed and before the database serves: replays every available branch
// that has WAL files into a core the store keeps, then raises main's id counters to at least the gids each branch
// holds. A branch that cannot be recovered (a missing file, a replay error) is marked unavailable
// (VersionStore::MarkUnavailable) and the start goes on; main is never changed by a failing branch. A missing branch or
// WAL directory is such a failure (CREATE BRANCH makes both); a branch with no WAL file has nothing to replay. Never
// throws.
void RecoverBranches(VersionStore &store, storage::InMemoryStorage &main);

}  // namespace memgraph::versioning
