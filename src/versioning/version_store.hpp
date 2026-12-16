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

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "versioning/branch_info.hpp"
#include "versioning/branch_ledger.hpp"

namespace memgraph::versioning {

enum class DropResult : uint8_t { kDropped, kNotFound, kInUse };

// Holds one runtime MVCC fork pin and releases it exactly once, on destruction or Release().
class ForkPinGuard {
 public:
  ForkPinGuard() = default;

  ForkPinGuard(uint64_t ts, std::function<void(uint64_t)> release) : release_{std::move(release)}, ts_{ts} {}

  ForkPinGuard(const ForkPinGuard &) = delete;
  ForkPinGuard &operator=(const ForkPinGuard &) = delete;

  ForkPinGuard(ForkPinGuard &&other) noexcept
      : release_{std::exchange(other.release_, nullptr)}, ts_{std::exchange(other.ts_, 0)} {}

  ForkPinGuard &operator=(ForkPinGuard &&other) noexcept {
    if (this != &other) {
      Release();
      release_ = std::exchange(other.release_, nullptr);
      ts_ = std::exchange(other.ts_, 0);
    }
    return *this;
  }

  ~ForkPinGuard() { Release(); }

  // Idempotent. A throwing callback is logged, never propagated.
  void Release() noexcept;

  uint64_t ts() const { return ts_; }

 private:
  std::function<void(uint64_t)> release_;
  uint64_t ts_{0};
};

// A registered branch and the resources it owns: fork pin, directory, session count. Shared by the VersionStore and
// every checkout; the last owner destroys it, releasing the pin and, if the branch was dropped, removing its directory.
class Branch {
 public:
  // `live_branches` is incremented for the branch's lifetime so the store can check nothing outlives it.
  Branch(std::string name, BranchInfo info, ForkPinGuard pin, std::filesystem::path directory,
         std::shared_ptr<std::atomic<size_t>> live_branches);

  Branch(const Branch &) = delete;
  Branch &operator=(const Branch &) = delete;
  Branch(Branch &&) = delete;
  Branch &operator=(Branch &&) = delete;
  ~Branch();

  const std::string &name() const { return name_; }

  const BranchInfo &info() const { return info_; }

  // The runtime MVCC pin registered in this process; drives visibility and GC. Equals info().fork.durable_fork_ts only
  // for a branch created in this process.
  uint64_t fork_ts() const { return pin_.ts(); }

  // Why startup recovery could not restore the branch's files; runtime only, never persisted. Such a branch keeps its
  // pin, retention and ledger entry but cannot be used; DROP BRANCH removes it.
  const std::optional<std::string> &unavailable_reason() const { return unavailable_reason_; }

  bool dropped() const { return dropped_.load(std::memory_order_acquire); }

 private:
  friend class VersionStore;
  friend class BranchCheckout;

  // Startup only, before the branch is shared.
  void SetUnavailable(std::string reason) { unavailable_reason_ = std::move(reason); }

  std::string name_;
  BranchInfo info_;
  std::optional<std::string> unavailable_reason_;
  std::filesystem::path directory_;
  ForkPinGuard pin_;
  std::shared_ptr<std::atomic<size_t>> live_branches_;
  std::atomic<bool> dropped_{false};
  // Checkouts held. Incremented under VersionStore::mutex_ (shared); compared against zero under it exclusively.
  std::atomic<size_t> sessions_{0};
};

// A session's hold on a branch: the branch stays alive, even if force-dropped, until the handle is destroyed.
class BranchCheckout {
 public:
  BranchCheckout() = default;

  BranchCheckout(const BranchCheckout &) = delete;
  BranchCheckout &operator=(const BranchCheckout &) = delete;

  BranchCheckout(BranchCheckout &&other) noexcept = default;

  BranchCheckout &operator=(BranchCheckout &&other) noexcept {
    if (this != &other) {
      reset();
      branch_ = std::move(other.branch_);
    }
    return *this;
  }

  ~BranchCheckout() { reset(); }

  void reset();

  Branch *get() const { return branch_.get(); }

  Branch *operator->() const { return branch_.get(); }

  Branch &operator*() const { return *branch_; }

  explicit operator bool() const { return branch_ != nullptr; }

 private:
  friend class VersionStore;

  explicit BranchCheckout(std::shared_ptr<Branch> branch);

  std::shared_ptr<Branch> branch_;
};

// Per-Database registry of branches, persisted to a BranchLedger. Fork pins and the retention floor are injected
// callbacks (bound to InMemoryStorage by Database) so tests need no storage engine.
// Validates structure only: callers MUST run ValidateBranchName and gate/privilege checks first.
class VersionStore {
 public:
  struct Listing {
    std::string name;
    BranchInfo info;
    uint64_t fork_ts;
    std::optional<std::string> unavailable_reason;
    size_t sessions;
  };

  // A branch loaded from the ledger with the runtime pin the caller registered for it on the rebuilt history.
  struct RestoredBranch {
    LedgerBranch branch;
    uint64_t runtime_pin;
  };

  // The callbacks must stay bound to the owning storage for the store's lifetime. `set_retention_floor`
  // (kNoRetentionFloor when no branch exists) runs under the store's mutex, so no callback may call back in.
  // `restored` are installed without a ledger write and the store owns each `runtime_pin`. `next_branch_id` is >= 2.
  VersionStore(std::function<ForkPoint()> acquire_pin, std::function<void(uint64_t)> release_pin,
               std::function<void(uint64_t)> set_retention_floor, BranchLedger ledger,
               std::filesystem::path branches_root, uint64_t next_branch_id, std::span<const RestoredBranch> restored);

  VersionStore(const VersionStore &) = delete;
  VersionStore &operator=(const VersionStore &) = delete;
  VersionStore(VersionStore &&) = delete;
  VersionStore &operator=(VersionStore &&) = delete;
  // Releases the registry's branches and withdraws them from the process-wide active gauge. All checkouts must be
  // released.
  ~VersionStore();

  // Startup only, after construction. Sets the branch `id` aside: it stays registered (pin, retention, ledger entry)
  // but cannot be checked out, with `reason` shown to its user; DROP BRANCH removes it. Unknown `id`: no-op.
  void MarkUnavailable(uint64_t id, std::string reason);

  // Creates `name` forked from main. `name` must be new. Moves any directory found under the new id to
  // `<branches>/.old/` and makes one holding an empty `wal/`. On success holds the fork pin; on failure (including a
  // directory or ledger write failure) returns a user-facing message and changes no state (no pin held).
  std::expected<BranchInfo, std::string> CreateBranch(std::string name);

  // Drops `name`: kInUse while a session holds it unless `force`. Forced, sessions keep working on the dropped branch
  // until they let go. The pin and directory go with the last checkout. A ledger write failure drops nothing; a crash
  // before directory removal leaves it behind, its id never reused.
  std::expected<DropResult, std::string> DropBranch(std::string_view name, bool force = false);

  std::optional<Listing> Get(std::string_view name) const;

  // Ordered by ascending branch id (creation order).
  std::vector<Listing> List() const;

  bool Exists(std::string_view name) const;

  // True iff no branches exist (`main` is not counted). Gates storage-global destructive ops.
  bool Empty() const;

  // Attaches a session to `name`; any number may. The session leaves by destroying the handle, which must happen before
  // the store is destroyed. Refuses unknown and unavailable branches.
  std::expected<BranchCheckout, std::string> Checkout(std::string_view name);

 private:
  using BranchMap = std::map<std::string, std::shared_ptr<Branch>, std::less<>>;

  // Internal helpers: call with mutex_ held.
  // Writes the registry as the maps now hold it. Any failure, including a throw, is returned as an error so the caller
  // can revert its map change.
  std::expected<void, std::string> PersistLedger_();
  LedgerContents CreateSnapshot_() const;
  void PublishRetentionFloor_() const;
  static Listing Describe_(const std::string &name, const Branch &branch);

  std::function<ForkPoint()> acquire_pin_;
  std::function<void(uint64_t)> release_pin_;
  std::function<void(uint64_t)> set_retention_floor_;
  BranchLedger ledger_;
  // One directory per branch id.
  std::filesystem::path branches_root_;

  // Branches alive anywhere, registered or held by a checkout.
  std::shared_ptr<std::atomic<size_t>> live_branches_{std::make_shared<std::atomic<size_t>>(0)};

  // The only lock; held across the ledger write and the callbacks, never across Branch destruction. Shared for
  // checkout/reads, exclusive for anything that changes the registry.
  mutable std::shared_mutex mutex_;
  BranchMap branches_;
  uint64_t next_branch_id_{2};
};

}  // namespace memgraph::versioning
