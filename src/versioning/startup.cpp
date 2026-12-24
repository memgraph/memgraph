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

#ifdef MG_ENTERPRISE

#include "versioning/startup.hpp"

#include <algorithm>
#include <exception>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <vector>

#include <fmt/format.h>
#include <spdlog/spdlog.h>

#include "storage/v2/durability/retention_floor.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "utils/exceptions.hpp"
#include "utils/logging.hpp"
#include "versioning/branch_info.hpp"
#include "versioning/branch_recovery.hpp"
#include "versioning/history_replay.hpp"

namespace memgraph::versioning {

namespace {

// Ordering comes from engine_lock_: commit ts mint and fork pin mint both run under it, so main_durable_ts read before
// the pin may miss a commit in flight at the pin, and the gid counters read after it cover every commit below the fork.
// The counts are only a sizing hint.
ForkPoint AcquireForkPoint(storage::InMemoryStorage &main) {
  const auto main_durable_ts = main.LastDurableTimestamp();
  const auto durable_fork_ts = main.RegisterBranchForkPin();
  const auto vertex_gid_floor = main.vertex_id_.load(std::memory_order_acquire);
  const auto edge_gid_floor = main.edge_id_.load(std::memory_order_acquire);
  const auto counts = main.GetApproximateCounts();
  return {.durable_fork_ts = durable_fork_ts,
          .main_durable_ts = main_durable_ts,
          .vertex_gid_floor = vertex_gid_floor,
          .edge_gid_floor = edge_gid_floor,
          .counts = {.vertices = counts.vertices, .edges = counts.edges}};
}

// Recovers main up to `floor` into `main` and replays the branches' history on it, returning one fork pin per branch.
// A failed bounded recovery must throw, not come back as a broken storage. On failure `main` may hold a partial
// storage.
std::expected<std::vector<uint64_t>, std::string> RecoverToForks(const storage::Config &config,
                                                                 std::span<const LedgerBranch> branches,
                                                                 storage::durability::HistoryFloor history_floor,
                                                                 const CreateMain &create_main,
                                                                 std::unique_ptr<storage::Storage> &main) {
  try {
    auto bounded_config = config;
    bounded_config.durability.allow_recovery_failure = false;
    main = create_main(std::move(bounded_config), history_floor);
    auto &recovered = static_cast<storage::InMemoryStorage &>(*main);
    const auto fork_ts = branches | std::views::transform([](const auto &b) { return b.info.fork.durable_fork_ts; }) |
                         std::ranges::to<std::vector>();
    const auto tail = recovered.TakeRecoveryTail();
    auto pins = ReplayHistoryTail(recovered, tail, fork_ts);
    if (!pins) return std::unexpected(std::move(pins.error()));
    return std::move(*pins);
  } catch (const std::exception &e) {
    return std::unexpected(fmt::format("recovery up to the oldest fork point failed: {}", e.what()));
  } catch (...) {
    return std::unexpected("recovery up to the oldest fork point failed");
  }
}

std::optional<std::string> UnavailableReason(const LedgerBranch &branch, const std::optional<std::string> &main_reason,
                                             uint64_t last_durable_ts) {
  if (main_reason) return main_reason;
  if (branch.info.fork.main_durable_ts > last_durable_ts) {
    return fmt::format("main recovered only up to durable timestamp {}, but the branch forked from {}",
                       last_durable_ts,
                       branch.info.fork.main_durable_ts);
  }
  return std::nullopt;
}

// Fallback: recovers main in full with the retention floor below the oldest fork, so the files the branches need are
// kept, and bumps the clock past the newest fork. The branches are unavailable and hold no pin.
std::vector<std::optional<uint64_t>> RecoverMainAlone(const storage::Config &config,
                                                      std::span<const LedgerBranch> branches,
                                                      const CreateMain &create_main,
                                                      std::unique_ptr<storage::Storage> &main) {
  // A storage left behind by a failed bounded recovery must not write an exit snapshot over the files it recovered
  // from.
  if (main) {
    main->config_.durability.snapshot_on_exit = false;
    main.reset();
  }
  const auto floor = storage::durability::RecoverableBelow(branches.front().info.fork.durable_fork_ts);
  main = create_main(config, {.floor = floor});
  // Later commits must not land inside a recorded fork's base, or a restart recovering the branch would include them.
  static_cast<storage::InMemoryStorage &>(*main).BumpClockPastDurable(branches.back().info.fork.durable_fork_ts);
  return std::vector<std::optional<uint64_t>>(branches.size());
}

// Recovers main into `main` up to the oldest fork and replays the rest under a fork pin per branch. If that fails, or
// the server is unlicensed, RecoverMainAlone runs instead and every branch is unavailable.
std::vector<VersionStore::RestoredBranch> RecoverMainAndBranches(const storage::Config &config,
                                                                 std::span<const LedgerBranch> branches, bool licensed,
                                                                 const CreateMain &create_main,
                                                                 std::unique_ptr<storage::Storage> &main) {
  std::optional<std::string> main_reason;
  std::vector<std::optional<uint64_t>> pins;
  if (!licensed) {
    spdlog::warn(
        "Graph Versioning: database '{}': no valid enterprise license at startup, its {} branch(es) are unavailable. "
        "Restart with a valid license to recover them.",
        config.salient.name.str(),
        branches.size());
    pins = RecoverMainAlone(config, branches, create_main, main);
    main_reason = "no valid enterprise license at startup; restart with a valid license to recover it";
  } else if (auto recovered = RecoverToForks(
                 config,
                 branches,
                 {.floor = storage::durability::RecoverableBelow(branches.front().info.fork.durable_fork_ts),
                  .recover_only_to_floor = true},
                 create_main,
                 main)) {
    pins.assign(recovered->begin(), recovered->end());
  } else {
    spdlog::warn("Graph Versioning: database '{}': {}.", config.salient.name.str(), recovered.error());
    pins = RecoverMainAlone(config, branches, create_main, main);
    main_reason = fmt::format("main cannot be recovered up to the branch's fork point: {}", recovered.error());
  }

  const auto last_durable_ts = static_cast<storage::InMemoryStorage &>(*main).LastDurableTimestamp();
  std::vector<VersionStore::RestoredBranch> restored;
  restored.reserve(branches.size());
  for (size_t i = 0; i < branches.size(); ++i) {
    auto unavailable = UnavailableReason(branches[i], main_reason, last_durable_ts);
    if (unavailable && licensed) {
      spdlog::warn("Graph Versioning: branch '{}' of database '{}' is unavailable: {}.",
                   branches[i].name,
                   config.salient.name.str(),
                   *unavailable);
    }
    restored.push_back({.branch = branches[i], .runtime_pin = pins[i], .unavailable = std::move(unavailable)});
  }
  return restored;
}

}  // namespace

OpenedMain OpenMainWithBranches(const storage::Config &config, BranchLedger ledger, bool licensed,
                                const CreateMain &create_main, size_t plan_cache_capacity) {
  const auto read = ledger.Read();
  if (!read) {
    throw utils::BasicException(
        "Database '{}' ({}) cannot start: {}. The branch ledger is stored in the DBMS durability store "
        "(databases/.durability); restore it from a backup.",
        config.salient.name.str(),
        std::string{config.salient.uuid},
        read.error());
  }

  OpenedMain opened;
  std::vector<VersionStore::RestoredBranch> restored;
  if (read->branches.empty()) {
    opened.storage = create_main(config, {});
  } else {
    restored = RecoverMainAndBranches(config, read->branches, licensed, create_main, opened.storage);
  }

  auto &main = static_cast<storage::InMemoryStorage &>(*opened.storage);
  opened.version_store = std::make_unique<VersionStore>([&main] { return AcquireForkPoint(main); },
                                                        [&main](uint64_t fork_ts) { main.ReleaseForkPin(fork_ts); },
                                                        [&main](uint64_t floor) { main.SetRetentionFloor(floor); },
                                                        std::move(ledger),
                                                        config.durability.storage_directory / kBranchesDirectory,
                                                        read->next_branch_id,
                                                        restored,
                                                        plan_cache_capacity);
  // Main's id counters must pass the branches' gids before main's first write.
  RecoverBranches(*opened.version_store, main);
  return opened;
}

}  // namespace memgraph::versioning

#endif
