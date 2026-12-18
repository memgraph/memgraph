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
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "versioning/gate.hpp"
#include "versioning/version_store.hpp"

namespace memgraph::storage {
class Storage;
}  // namespace memgraph::storage

namespace memgraph::versioning {

inline constexpr std::string_view kBranchesRefusedOnReplica =
    "Graph Versioning branches are not supported with replication in v1: branch operations are refused on a REPLICA. "
    "Run them on the MAIN instance.";

// The checks every branch statement makes before it touches the registry: the gate for `op` (only kCreate needs a
// license), then that the instance is not a REPLICA, then that the database has a registry. A failure is the
// user-facing message.
std::expected<VersionStore *, std::string> RequireBranches(GateOperation op, const GateState &gate, bool is_replica,
                                                           VersionStore *version_store);

// One row of SHOW BRANCH(ES). Main has no fork, so its fork-derived fields are empty.
struct BranchRow {
  std::string name;
  std::optional<std::string> created_at;
  int64_t sessions{0};
  bool current{false};
  std::optional<int64_t> fork_timestamp;
  std::optional<int64_t> age_seconds;
  // Whether this branch's fork pin is the oldest one: it holds main's GC horizon back.
  std::optional<bool> holds_back_main_gc;
  int64_t main_unreleased_deltas{0};
  std::optional<int64_t> unreleased_deltas;
  // "unavailable" for a branch whose files could not be recovered at startup, with the cause in `status_reason`.
  std::string status{"available"};
  std::optional<std::string> status_reason;
};

// Rows for `only` (one branch; "main" or a registered name), or for main and every branch in creation order.
// `sessions` counts sessions per branch id (0 is main); `current` is the caller's own branch in this database, empty
// when the caller is in another one. A failure is the user-facing message.
std::expected<std::vector<BranchRow>, std::string> ShowBranches(const VersionStore &version_store,
                                                                const storage::Storage &main,
                                                                std::optional<std::string_view> only,
                                                                const std::map<uint64_t, size_t> &sessions,
                                                                std::optional<std::string_view> current);

}  // namespace memgraph::versioning
