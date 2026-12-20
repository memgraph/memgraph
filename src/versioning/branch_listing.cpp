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

#include "versioning/branch_listing.hpp"

#include <algorithm>
#include <chrono>

#include "storage/v2/storage.hpp"
#include "utils/temporal.hpp"
#include "versioning/branch_info.hpp"
#include "versioning/refusals.hpp"

namespace memgraph::versioning {

std::expected<VersionStore *, std::string> RequireBranches(GateOperation op, const GateState &gate, bool is_replica,
                                                           VersionStore *version_store) {
  if (const auto checked = CheckVersioningGate(op, gate); !checked) {
    return std::unexpected(std::string(GateErrorMessage(checked.error())));
  }
  if (is_replica) {
    return std::unexpected(std::string{kBranchesRefusedOnReplica});
  }
  if (version_store == nullptr) {
    return std::unexpected(std::string{
        "Graph versioning is not available for this database: it did not start in IN_MEMORY_TRANSACTIONAL storage "
        "mode."});
  }
  return version_store;
}

namespace {
struct MainGc {
  std::optional<uint64_t> oldest_pinned_fork_ts;
  int64_t unreleased_deltas;
};

BranchRow MainRow(const MainGc &gc, bool current) {
  return {.name = std::string{kMainBranchName}, .current = current, .main_unreleased_deltas = gc.unreleased_deltas};
}

BranchRow ForkedRow(const VersionStore::Listing &listing, const MainGc &gc, bool current) {
  const auto created_at_us = static_cast<int64_t>(listing.info.created_at_us);
  const auto now_us =
      std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch())
          .count();
  return {.name = listing.name,
          .created_at = utils::LocalDateTime(created_at_us).ToStringWTZ(),
          .current = current,
          .fork_timestamp = static_cast<int64_t>(listing.fork_ts),
          .age_seconds = std::max<int64_t>(0, (now_us - created_at_us) / 1'000'000),
          .holds_back_main_gc = gc.oldest_pinned_fork_ts == listing.fork_ts,
          .main_unreleased_deltas = gc.unreleased_deltas,
          .unreleased_deltas = static_cast<int64_t>(listing.unreleased_deltas),
          .status = listing.unavailable_reason ? "unavailable" : "available",
          .status_reason = listing.unavailable_reason};
}
}  // namespace

std::expected<std::vector<BranchRow>, std::string> ShowBranches(const VersionStore &version_store,
                                                                const storage::Storage &main,
                                                                std::optional<std::string_view> only,
                                                                std::optional<std::string_view> current) {
  // One List() is one store lock: the rows and the oldest pin come from the same set of branches.
  const auto listings = version_store.List();
  MainGc gc{.unreleased_deltas = static_cast<int64_t>(main.metric_handles_.unreleased_delta_objects.Value())};
  for (const auto &listing : listings) {
    if (listing.unavailable_reason) continue;
    gc.oldest_pinned_fork_ts =
        gc.oldest_pinned_fork_ts ? std::min(*gc.oldest_pinned_fork_ts, listing.fork_ts) : listing.fork_ts;
  }
  std::vector<BranchRow> rows;
  const auto add_main = [&] { rows.push_back(MainRow(gc, current == kMainBranchName)); };
  const auto add_forked = [&](const VersionStore::Listing &listing) {
    rows.push_back(ForkedRow(listing, gc, current == listing.name));
  };

  if (!only) {
    add_main();
    for (const auto &listing : listings) add_forked(listing);
  } else if (*only == kMainBranchName) {
    add_main();
  } else if (const auto it = std::ranges::find(listings, *only, &VersionStore::Listing::name); it != listings.end()) {
    add_forked(*it);
  } else {
    return std::unexpected("Branch '" + std::string{*only} + "' does not exist.");
  }
  return rows;
}

}  // namespace memgraph::versioning
