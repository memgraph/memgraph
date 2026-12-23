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

#include "versioning/version_store.hpp"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <mutex>
#include <shared_mutex>
#include <system_error>
#include <utility>

#include <fmt/format.h>
#include <spdlog/spdlog.h>

#include "memory/db_arena.hpp"
#include "metrics/prometheus_metrics.hpp"
#include "storage/v2/durability/paths.hpp"
#include "storage/v2/durability/retention_floor.hpp"
#include "utils/logging.hpp"
#include "versioning/branch_engine.hpp"

namespace memgraph::versioning {

namespace {
std::string DescribeUnavailableBranch(std::string_view name, std::string_view reason,
                                      const std::filesystem::path &directory) {
  while (reason.ends_with('.')) reason.remove_suffix(1);
  return fmt::format(
      "Branch '{0}' is unavailable: {1}. Its files were left as they are in '{2}'. To bring it back, restore them from "
      "a backup and restart Memgraph; to remove the branch and its files, run DROP BRANCH '{0}'.",
      name,
      reason,
      directory.string());
}

// A lost or restored ledger reuses ids, so `directory` may already exist: set it aside under `.old/`, never delete what
// this call did not create. Then creates the WAL directory: a recovery finding it missing knows the files are gone.
std::expected<void, std::string> PrepareBranchDirectory(const std::filesystem::path &directory) {
  namespace fs = std::filesystem;
  std::error_code ec;
  const auto status = fs::symlink_status(directory, ec);
  if (status.type() == fs::file_type::not_found) {
    ec.clear();
  } else if (ec) {
    return std::unexpected(fmt::format("Cannot inspect '{}': {}", directory.string(), ec.message()));
  } else {
    const auto old_root = directory.parent_path() / ".old";
    fs::create_directories(old_root, ec);
    if (ec) return std::unexpected(fmt::format("Cannot create '{}': {}", old_root.string(), ec.message()));
    const auto seconds =
        std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    const auto stem = fmt::format("{}-{}", directory.filename().string(), seconds);
    auto target = old_root / stem;
    for (int n = 1; fs::exists(fs::symlink_status(target, ec)); ++n) target = old_root / fmt::format("{}.{}", stem, n);
    fs::rename(directory, target, ec);
    if (ec) {
      return std::unexpected(
          fmt::format("Cannot move '{}' aside to '{}': {}", directory.string(), target.string(), ec.message()));
    }
    spdlog::warn("Graph Versioning: found an unexpected directory at '{}'; moved it to '{}'",
                 directory.string(),
                 target.string());
  }
  const auto wal = BranchWalDirectory(directory);
  fs::create_directories(wal, ec);
  if (ec) {
    const auto message = fmt::format("Cannot create '{}': {}", wal.string(), ec.message());
    fs::remove_all(directory, ec);
    return std::unexpected(message);
  }
  return {};
}

// Warns about every entry of `root` that is neither `.old` nor the directory of a restored branch. Never touches any.
void WarnAboutUnownedDirectories(const std::filesystem::path &root,
                                 std::span<const VersionStore::RestoredBranch> restored) {
  namespace fs = std::filesystem;
  std::error_code ec;
  fs::directory_iterator it{root, ec};
  if (ec == std::errc::no_such_file_or_directory) return;
  const fs::directory_iterator end;
  for (; !ec && it != end; it.increment(ec)) {
    const auto name = it->path().filename().string();
    if (name == ".old") continue;
    if (std::ranges::any_of(restored, [&](const auto &r) { return name == std::to_string(r.branch.info.id); }))
      continue;
    spdlog::warn("Graph Versioning: found an entry with no branch at '{}'; it is ignored and left as is",
                 it->path().string());
  }
  if (ec) spdlog::warn("Graph Versioning: cannot list '{}': {}", root.string(), ec.message());
}
}  // namespace

Branch::Branch(std::string name, BranchInfo info, std::optional<uint64_t> fork_pin,
               std::function<void(uint64_t)> release_pin, std::filesystem::path directory, size_t plan_cache_capacity)
    : name_{std::move(name)},
      info_{info},
      directory_{std::move(directory)},
      release_pin_{std::move(release_pin)},
      fork_pin_{fork_pin},
      pin_held_{fork_pin.has_value()},
      plan_cache_{std::make_unique<query::PlanCacheLRU>(plan_cache_capacity)} {}

uint64_t Branch::fork_ts() const {
  DMG_ASSERT(fork_pin_, "an unavailable branch holds no fork pin");
  return *fork_pin_;
}

void Branch::SetUnavailable(std::string reason) {
  unavailable_reason_ = std::move(reason);
  ReleasePin_();
  fork_pin_.reset();
}

void Branch::ReleasePin_() {
  if (!pin_held_.exchange(false, std::memory_order_acq_rel)) return;
  try {
    release_pin_(*fork_pin_);
  } catch (const std::exception &e) {
    spdlog::error("Graph Versioning: releasing fork pin {} failed: {}", *fork_pin_, e.what());
  } catch (...) {
    spdlog::error("Graph Versioning: releasing fork pin {} failed", *fork_pin_);
  }
}

std::unique_ptr<BranchCore> Branch::AttachCore(std::unique_ptr<BranchCore> core) {
  core_.swap(core);
  return core;
}

std::unique_ptr<BranchContext> Branch::Access(storage::StorageAccessType type,
                                              std::optional<storage::IsolationLevel> isolation,
                                              std::optional<std::chrono::milliseconds> timeout) {
  DMG_ASSERT(core_, "Branch::Access: the branch has no core.");
  return core_->Access(shared_from_this(), type, isolation, timeout);
}

Branch::~Branch() {
  // Separate blocks: a throwing teardown must not skip the next one, nor the pin release.
  try {
    // The plans were allocated from main's arenas, whichever thread drops the last reference.
    std::optional<memory::DbArenaScope> db_arena_scope;
    if (core_) db_arena_scope.emplace(core_->main().DbArenaPool());
    plan_cache_.reset();
  } catch (const std::exception &e) {
    spdlog::error("Graph Versioning: tearing down the plan cache of branch '{}' failed: {}", name_, e.what());
  } catch (...) {
    spdlog::error("Graph Versioning: tearing down the plan cache of branch '{}' failed", name_);
  }
  try {
    core_.reset();
  } catch (const std::exception &e) {
    spdlog::error("Graph Versioning: tearing down the core of branch '{}' failed: {}", name_, e.what());
  } catch (...) {
    spdlog::error("Graph Versioning: tearing down the core of branch '{}' failed", name_);
  }
  ReleasePin_();
  if (dropped() && !directory_.empty()) {
    try {
      std::error_code ec;
      std::filesystem::remove_all(directory_, ec);
      if (ec) {
        spdlog::warn("Graph Versioning: cannot remove branch directory {}: {}", directory_.string(), ec.message());
      }
    } catch (...) {
      spdlog::error("Graph Versioning: removing the directory of branch '{}' failed", name_);
    }
  }
}

uint64_t Branch::UnreleasedDeltas() const { return core_ ? core_->UnreleasedDeltas() : 0; }

VersionStore::VersionStore(std::function<ForkPoint()> acquire_pin, std::function<void(uint64_t)> release_pin,
                           std::function<void(uint64_t)> set_retention_floor, BranchLedger ledger,
                           std::filesystem::path branches_root, uint64_t next_branch_id,
                           std::span<const RestoredBranch> restored, size_t plan_cache_capacity)
    : acquire_pin_{std::move(acquire_pin)},
      release_pin_{std::move(release_pin)},
      set_retention_floor_{std::move(set_retention_floor)},
      ledger_{std::move(ledger)},
      branches_root_{std::move(branches_root)},
      next_branch_id_{next_branch_id},
      plan_cache_capacity_{plan_cache_capacity} {
  DMG_ASSERT(acquire_pin_ && release_pin_ && set_retention_floor_, "VersionStore callbacks are required");
  DMG_ASSERT(!branches_root_.empty(), "VersionStore needs a branches directory");
  DMG_ASSERT(next_branch_id_ >= 2, "branch id 1 is main; the first branch is 2");
  for (const auto &[ledger_branch, runtime_pin, unavailable] : restored) {
    const auto &[name, info] = ledger_branch;
    auto branch = std::make_shared<Branch>(
        name, info, runtime_pin, release_pin_, branches_root_ / std::to_string(info.id), plan_cache_capacity_);
    if (unavailable) branch->SetUnavailable(*unavailable);
    branches_.try_emplace(name, std::move(branch));
  }
  WarnAboutUnownedDirectories(branches_root_, restored);
  memgraph::metrics::Metrics().global.versioning_active_branches->Increment(static_cast<double>(branches_.size()));
  PublishRetentionFloor_();
}

VersionStore::~VersionStore() {
  memgraph::metrics::Metrics().global.versioning_active_branches->Decrement(static_cast<double>(branches_.size()));
}

void VersionStore::PublishRetentionFloor_() const {
  uint64_t floor = storage::durability::kNoRetentionFloor;
  for (const auto &[_, branch] : branches_) {
    floor = std::min(floor, storage::durability::RecoverableBelow(branch->info().fork.durable_fork_ts));
  }
  set_retention_floor_(floor);
}

LedgerContents VersionStore::CreateSnapshot_() const {
  LedgerContents out;
  out.next_branch_id = next_branch_id_;
  out.branches.reserve(branches_.size());
  for (const auto &[name, branch] : branches_) out.branches.push_back({.name = name, .info = branch->info()});
  std::ranges::sort(out.branches, std::less{}, [](const auto &b) { return b.info.id; });
  return out;
}

std::expected<void, std::string> VersionStore::PersistLedger_() {
  try {
    if (auto res = ledger_.Write(CreateSnapshot_()); !res) {
      spdlog::error("Graph Versioning: {}", res.error());
      return std::unexpected(fmt::format("Cannot persist the branch registry: {}", res.error()));
    }
  } catch (const std::exception &e) {
    spdlog::error("Graph Versioning: ledger write threw: {}", e.what());
    return std::unexpected(fmt::format("Cannot persist the branch registry: {}", e.what()));
  }
  return {};
}

void VersionStore::MarkUnavailable(uint64_t id, std::string reason) {
  const std::unique_lock guard{mutex_};
  const auto it = std::ranges::find(branches_, id, [](const auto &entry) { return entry.second->info().id; });
  if (it != branches_.end()) it->second->SetUnavailable(std::move(reason));
}

void VersionStore::SetCore(uint64_t id, std::unique_ptr<BranchCore> core) {
  // Declared before the lock so a replaced core is torn down after unlock.
  std::unique_ptr<BranchCore> replaced;
  const std::unique_lock guard{mutex_};
  const auto it = std::ranges::find(branches_, id, [](const auto &entry) { return entry.second->info().id; });
  if (it == branches_.end()) return;
  replaced = it->second->AttachCore(std::move(core));
}

std::expected<BranchInfo, std::string> VersionStore::CreateBranch(std::string name, CoreFactory build_core) {
  const std::unique_lock guard{mutex_};
  if (branches_.contains(name)) return std::unexpected(fmt::format("Branch '{}' already exists.", name));

  const auto directory = branches_root_ / std::to_string(next_branch_id_);
  if (auto prepared = PrepareBranchDirectory(directory); !prepared) {
    return std::unexpected(std::move(prepared.error()));
  }
  const auto remove_created_directory = [&] {
    std::error_code ec;
    std::filesystem::remove_all(directory, ec);
  };

  BranchInfo info{.id = next_branch_id_};
  // Set while the pin is held but no Branch owns it yet.
  std::optional<uint64_t> unowned_pin;
  std::shared_ptr<Branch> branch;
  // Destroys the branch (its core, then its pin) before removing the directory it created.
  const auto discard_branch = [&] {
    branch.reset();
    if (unowned_pin) release_pin_(*unowned_pin);
    remove_created_directory();
    PublishRetentionFloor_();
  };
  std::optional<std::string> build_error;
  try {
    const auto fork = acquire_pin_();
    unowned_pin = fork.durable_fork_ts;
    info.fork = fork;
    info.created_at_us = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch())
            .count());
    branch = std::make_shared<Branch>(name, info, fork.durable_fork_ts, release_pin_, directory, plan_cache_capacity_);
    unowned_pin.reset();
    if (build_core) {
      if (auto built = build_core(info, branch->fork_ts())) {
        branch->AttachCore(std::move(*built));
      } else {
        build_error = std::move(built.error());
      }
    }
    if (!build_error) branches_.try_emplace(name, branch);
  } catch (...) {
    // A throw here must not replace the one in flight.
    try {
      discard_branch();
    } catch (...) {
      spdlog::error("Graph Versioning: cleaning up the failed create of branch '{}' failed", name);
    }
    throw;
  }
  if (build_error) {
    discard_branch();
    return std::unexpected(std::move(*build_error));
  }
  ++next_branch_id_;
  if (auto written = PersistLedger_(); !written) {
    branches_.erase(branches_.find(name));
    --next_branch_id_;
    discard_branch();
    return std::unexpected(std::move(written.error()));
  }

  auto &global = memgraph::metrics::Metrics().global;
  global.versioning_branches_created->Increment();
  global.versioning_active_branches->Increment();
  return info;
}

std::expected<Dropped, std::string> VersionStore::DropBranch(std::string_view name) {
  // Declared before the lock: if the store held the last reference, the branch is destroyed after unlock.
  std::shared_ptr<Branch> doomed;
  const std::unique_lock guard{mutex_};
  const auto it = branches_.find(name);
  if (it == branches_.end()) return Dropped{.result = DropResult::kNotFound};

  // A node, so a failed ledger write can reinsert it without allocating.
  auto node = branches_.extract(it);
  doomed = node.mapped();
  if (auto written = PersistLedger_(); !written) {
    branches_.insert(std::move(node));
    return std::unexpected(std::move(written.error()));
  }

  doomed->dropped_.store(true, std::memory_order_release);
  // A session may keep the handle for a long time; its own pin must not hold main's GC horizon meanwhile. Transactions
  // already open on it hold their own references.
  doomed->ReleasePin_();
  auto &global = memgraph::metrics::Metrics().global;
  global.versioning_branches_dropped->Increment();
  global.versioning_active_branches->Decrement();
  PublishRetentionFloor_();
  return Dropped{.result = DropResult::kDropped, .id = doomed->info().id};
}

VersionStore::Listing VersionStore::Describe_(const std::string &name, const Branch &branch) {
  return {.name = name,
          .info = branch.info(),
          .fork_ts = branch.unavailable_reason() ? branch.info().fork.durable_fork_ts : branch.fork_ts(),
          .unavailable_reason = branch.unavailable_reason(),
          .unreleased_deltas = branch.UnreleasedDeltas()};
}

std::optional<VersionStore::Listing> VersionStore::Get(std::string_view name) const {
  const std::shared_lock guard{mutex_};
  const auto it = branches_.find(name);
  if (it == branches_.end()) return std::nullopt;
  return Describe_(it->first, *it->second);
}

std::vector<VersionStore::Listing> VersionStore::List() const {
  std::vector<Listing> result;
  {
    const std::shared_lock guard{mutex_};
    result.reserve(branches_.size());
    for (const auto &[name, branch] : branches_) result.push_back(Describe_(name, *branch));
  }
  std::ranges::sort(result, std::less{}, [](const auto &l) { return l.info.id; });
  return result;
}

bool VersionStore::Exists(std::string_view name) const {
  const std::shared_lock guard{mutex_};
  return branches_.contains(name);
}

bool VersionStore::Empty() const {
  const std::shared_lock guard{mutex_};
  return branches_.empty();
}

std::expected<std::shared_ptr<Branch>, std::string> VersionStore::Checkout(std::string_view name) {
  const std::shared_lock guard{mutex_};
  const auto it = branches_.find(name);
  if (it == branches_.end()) return std::unexpected(fmt::format("Branch '{}' does not exist.", name));
  const Branch &branch = *it->second;
  if (const auto &reason = branch.unavailable_reason()) {
    return std::unexpected(DescribeUnavailableBranch(name, *reason, branch.directory_));
  }
  return it->second;
}

}  // namespace memgraph::versioning
