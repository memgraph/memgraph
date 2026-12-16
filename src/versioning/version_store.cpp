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

#include <fmt/format.h>
#include <spdlog/spdlog.h>

#include "metrics/prometheus_metrics.hpp"
#include "storage/v2/durability/paths.hpp"
#include "storage/v2/durability/retention_floor.hpp"
#include "utils/logging.hpp"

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
  const auto wal = directory / storage::durability::kWalDirectory;
  fs::create_directories(wal, ec);
  if (ec) {
    const auto message = fmt::format("Cannot create '{}': {}", wal.string(), ec.message());
    fs::remove_all(directory, ec);
    return std::unexpected(message);
  }
  return {};
}
}  // namespace

void ForkPinGuard::Release() noexcept {
  if (!release_) return;
  const auto release = std::exchange(release_, nullptr);
  try {
    release(ts_);
  } catch (const std::exception &e) {
    spdlog::error("Graph Versioning: releasing fork pin {} failed: {}", ts_, e.what());
  } catch (...) {
    spdlog::error("Graph Versioning: releasing fork pin {} failed", ts_);
  }
}

Branch::Branch(std::string name, BranchInfo info, ForkPinGuard pin, std::filesystem::path directory,
               std::shared_ptr<std::atomic<size_t>> live_branches)
    : name_{std::move(name)},
      info_{info},
      directory_{std::move(directory)},
      pin_{std::move(pin)},
      live_branches_{std::move(live_branches)} {
  live_branches_->fetch_add(1, std::memory_order_relaxed);
}

Branch::~Branch() {
  pin_.Release();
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
  live_branches_->fetch_sub(1, std::memory_order_release);
}

VersionStore::VersionStore(std::function<ForkPoint()> acquire_pin, std::function<void(uint64_t)> release_pin,
                           std::function<void(uint64_t)> set_retention_floor, BranchLedger ledger,
                           std::filesystem::path branches_root, uint64_t next_branch_id,
                           std::span<const RestoredBranch> restored)
    : acquire_pin_{std::move(acquire_pin)},
      release_pin_{std::move(release_pin)},
      set_retention_floor_{std::move(set_retention_floor)},
      ledger_{std::move(ledger)},
      branches_root_{std::move(branches_root)},
      next_branch_id_{next_branch_id} {
  DMG_ASSERT(acquire_pin_ && release_pin_ && set_retention_floor_, "VersionStore callbacks are required");
  DMG_ASSERT(!branches_root_.empty(), "VersionStore needs a branches directory");
  DMG_ASSERT(next_branch_id_ >= 2, "branch id 1 is main; the first branch is 2");
  for (const auto &[ledger_branch, runtime_pin] : restored) {
    const auto &[name, info] = ledger_branch;
    branches_.try_emplace(name,
                          std::make_shared<Branch>(name,
                                                   info,
                                                   ForkPinGuard{runtime_pin, release_pin_},
                                                   branches_root_ / std::to_string(info.id),
                                                   live_branches_));
  }
  memgraph::metrics::Metrics().global.versioning_active_branches->Increment(static_cast<double>(branches_.size()));
  PublishRetentionFloor_();
}

BranchCheckout::BranchCheckout(std::shared_ptr<Branch> branch) : branch_{std::move(branch)} {
  // Relaxed: the shared lock held by Checkout orders this against DropBranch's exclusive-lock check of the count.
  branch_->sessions_.fetch_add(1, std::memory_order_relaxed);
  memgraph::metrics::Metrics().global.versioning_active_sessions->Increment();
}

void BranchCheckout::reset() {
  if (!branch_) return;
  branch_->sessions_.fetch_sub(1, std::memory_order_release);
  memgraph::metrics::Metrics().global.versioning_active_sessions->Decrement();
  branch_.reset();
}

VersionStore::~VersionStore() {
  const auto registered = branches_.size();
  branches_.clear();
  DMG_ASSERT(live_branches_->load(std::memory_order_acquire) == 0, "VersionStore destroyed with live checkouts");
  memgraph::metrics::Metrics().global.versioning_active_branches->Decrement(static_cast<double>(registered));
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

std::expected<BranchInfo, std::string> VersionStore::CreateBranch(std::string name) {
  // Declared before the lock so a failed create's ~Branch (which releases the pin) runs after unlock.
  std::shared_ptr<Branch> branch;
  ForkPinGuard pin;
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

  // Copied before the pin exists, so no throw can separate acquiring it from guarding it.
  auto release = release_pin_;
  BranchInfo info{.id = next_branch_id_};
  try {
    const auto fork = acquire_pin_();
    pin = ForkPinGuard{fork.durable_fork_ts, std::move(release)};
    info.fork = fork;
    info.created_at_us = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch())
            .count());
    branch = std::make_shared<Branch>(name, info, std::move(pin), directory, live_branches_);
    branches_.try_emplace(name, branch);
  } catch (...) {
    // A throw here must not replace the one in flight.
    try {
      branch.reset();
      pin.Release();
      remove_created_directory();
      PublishRetentionFloor_();
    } catch (...) {
      spdlog::error("Graph Versioning: cleaning up the failed create of branch '{}' failed", name);
    }
    throw;
  }
  ++next_branch_id_;
  if (auto written = PersistLedger_(); !written) {
    branches_.erase(branches_.find(name));
    --next_branch_id_;
    remove_created_directory();
    PublishRetentionFloor_();
    return std::unexpected(std::move(written.error()));
  }

  auto &global = memgraph::metrics::Metrics().global;
  global.versioning_branches_created->Increment();
  global.versioning_active_branches->Increment();
  return info;
}

std::expected<DropResult, std::string> VersionStore::DropBranch(std::string_view name, bool force) {
  // Declared before the lock: the last owner is destroyed after unlock, removing the directory.
  std::shared_ptr<Branch> doomed;
  const std::unique_lock guard{mutex_};
  const auto it = branches_.find(name);
  if (it == branches_.end()) return DropResult::kNotFound;
  if (!force && it->second->sessions_.load(std::memory_order_acquire) > 0) return DropResult::kInUse;

  // A node, so a failed ledger write can reinsert it without allocating.
  auto node = branches_.extract(it);
  doomed = node.mapped();
  if (auto written = PersistLedger_(); !written) {
    branches_.insert(std::move(node));
    return std::unexpected(std::move(written.error()));
  }

  doomed->dropped_.store(true, std::memory_order_release);
  auto &global = memgraph::metrics::Metrics().global;
  global.versioning_branches_dropped->Increment();
  global.versioning_active_branches->Decrement();
  PublishRetentionFloor_();
  return DropResult::kDropped;
}

VersionStore::Listing VersionStore::Describe_(const std::string &name, const Branch &branch) {
  return {.name = name,
          .info = branch.info(),
          .fork_ts = branch.fork_ts(),
          .unavailable_reason = branch.unavailable_reason(),
          .sessions = branch.sessions_.load(std::memory_order_relaxed)};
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

std::expected<BranchCheckout, std::string> VersionStore::Checkout(std::string_view name) {
  const std::shared_lock guard{mutex_};
  const auto it = branches_.find(name);
  if (it == branches_.end()) return std::unexpected(fmt::format("Branch '{}' does not exist.", name));
  Branch &branch = *it->second;
  if (const auto &reason = branch.unavailable_reason()) {
    return std::unexpected(DescribeUnavailableBranch(name, *reason, branch.directory_));
  }
  return BranchCheckout{it->second};
}

}  // namespace memgraph::versioning
