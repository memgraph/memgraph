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
#include <chrono>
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

#include "query/plan_cache.hpp"
#include "storage/v2/access_type.hpp"
#include "storage/v2/isolation_level.hpp"
#include "versioning/branch_info.hpp"
#include "versioning/branch_ledger.hpp"

namespace memgraph::versioning {

class BranchCore;
class BranchContext;

// Builds a new branch's core from its info (id and fork point) and runtime pin; the message of a failure is shown to
// the user.
using CoreFactory =
    std::function<std::expected<std::unique_ptr<BranchCore>, std::string>(const BranchInfo &info, uint64_t fork_ts)>;

enum class DropResult : uint8_t { kDropped, kNotFound };

// What DropBranch did; `id` is the dropped branch's, since the name can be re-created under a new id at once.
struct Dropped {
  DropResult result;
  uint64_t id{0};

  friend bool operator==(Dropped const &dropped, DropResult result) { return dropped.result == result; }
};

// A registered branch and the resources it owns: fork pin, directory and core. Shared by the VersionStore and every
// holder (Checkout); the last owner destroys it, tearing down the core, releasing the pin and, if the branch was
// dropped, removing its directory.
class Branch : public std::enable_shared_from_this<Branch> {
 public:
  // `fork_pin` is the runtime MVCC pin, released through `release_pin` on destruction or once the branch becomes
  // unavailable; nullopt when none is held. `plan_cache_capacity` bounds the branch's plan cache.
  Branch(std::string name, BranchInfo info, std::optional<uint64_t> fork_pin, std::function<void(uint64_t)> release_pin,
         std::filesystem::path directory, size_t plan_cache_capacity);

  Branch(const Branch &) = delete;
  Branch &operator=(const Branch &) = delete;
  Branch(Branch &&) = delete;
  Branch &operator=(Branch &&) = delete;
  ~Branch();

  const std::string &name() const { return name_; }

  const BranchInfo &info() const { return info_; }

  // The runtime MVCC pin registered in this process; drives visibility and GC. Equals info().fork.durable_fork_ts only
  // for a branch created in this process. Only for an available branch: an unavailable one holds no pin.
  uint64_t fork_ts() const;

  // Why startup recovery could not restore the branch's files; runtime only, never persisted. Such a branch holds no
  // pin but keeps its retention and ledger entry, and cannot be used; DROP BRANCH removes it.
  const std::optional<std::string> &unavailable_reason() const { return unavailable_reason_; }

  // True once DropBranch removed the branch from the store and released its fork pin. Holders' open transactions keep
  // working; a new Access is refused.
  bool dropped() const { return dropped_.load(std::memory_order_acquire); }

  // Null iff the branch has no core: unavailable, or created without a CoreFactory. Immutable once the branch is
  // published (CreateBranch; SetCore at startup, before sessions), so readers need no lock.
  BranchCore *core() const { return core_.get(); }

  // The branch storage's unreleased deltas; 0 without a core.
  uint64_t UnreleasedDeltas() const;

  // The branch's directory; its WAL is in BranchWalDirectory(directory()).
  const std::filesystem::path &directory() const { return directory_; }

  // Makes `core` this branch's core and returns the one it replaces. Only before the branch is shared.
  std::unique_ptr<BranchCore> AttachCore(std::unique_ptr<BranchCore> core);

  // The single entry point for a transaction on this branch; the branch is kept alive for the life of the returned
  // BranchContext. Opens main at fork_ts() first, then the branch storage's accessor of `type` (lock order: main READ
  // -> branch storage); `isolation` defaults to main's current level. `timeout` is one deadline for both waits.
  // Requires a core and shared ownership of the branch.
  // @throw storage::InvalidOperationException if the branch was dropped or fork_ts is no longer pinned, or the access
  // type's timeout exception.
  std::unique_ptr<BranchContext> Access(storage::StorageAccessType type,
                                        std::optional<storage::IsolationLevel> isolation = std::nullopt,
                                        std::optional<std::chrono::milliseconds> timeout = std::nullopt);

  // Plans of the transactions on this branch, apart from main's: a plan is shaped by the accessor it was built
  // against. No invalidator: the branch storage's index set is the mirrored fork set, fixed for the branch's life.
  query::PlanCacheLRU *plan_cache() const { return plan_cache_.get(); }

 private:
  friend class VersionStore;

  // Startup only, before the branch is shared. Releases the fork pin.
  void SetUnavailable(std::string reason);

  // Releases the fork pin once (DropBranch, or the destructor if never dropped); a throw is logged.
  void ReleasePin_();

  std::string name_;
  BranchInfo info_;
  std::optional<std::string> unavailable_reason_;
  std::filesystem::path directory_;
  std::function<void(uint64_t)> release_pin_;
  // The pin's timestamp; immutable once the branch is shared (cleared only by SetUnavailable at startup).
  std::optional<uint64_t> fork_pin_;
  // Whether the pin is still registered in main; cleared by the first ReleasePin_ (DropBranch or destruction).
  std::atomic<bool> pin_held_{false};
  // Set by DropBranch under the store's exclusive lock; read by the destructor and by holders checking they are on a
  // dropped branch.
  std::atomic<bool> dropped_{false};
  std::unique_ptr<BranchCore> core_;
  // Declared after the core and reset before it (see ~Branch): its plans were allocated from main's arenas.
  std::unique_ptr<query::PlanCacheLRU> plan_cache_;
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
    // See Branch::UnreleasedDeltas.
    uint64_t unreleased_deltas;
  };

  // A branch loaded from the ledger with the pin registered for it on the rebuilt history (nullopt: none).
  // `unavailable` is why main could not be rebuilt; the branch is then installed as MarkUnavailable would.
  struct RestoredBranch {
    LedgerBranch branch;
    std::optional<uint64_t> runtime_pin;
    std::optional<std::string> unavailable{};
  };

  // The callbacks must stay bound to the owning storage for the store's lifetime. `set_retention_floor`
  // (kNoRetentionFloor when no branch exists) runs under the store's mutex, so no callback may call back in.
  // `restored` are installed without a ledger write and the store owns each `runtime_pin`. `next_branch_id` is >= 2.
  // `plan_cache_capacity` is each branch's plan cache size.
  // Warns about every entry of `branches_root` that is not a restored branch's directory or `.old`; leaves it as is.
  VersionStore(std::function<ForkPoint()> acquire_pin, std::function<void(uint64_t)> release_pin,
               std::function<void(uint64_t)> set_retention_floor, BranchLedger ledger,
               std::filesystem::path branches_root, uint64_t next_branch_id, std::span<const RestoredBranch> restored,
               size_t plan_cache_capacity);

  VersionStore(const VersionStore &) = delete;
  VersionStore &operator=(const VersionStore &) = delete;
  VersionStore(VersionStore &&) = delete;
  VersionStore &operator=(VersionStore &&) = delete;
  // Withdraws this store's branches from the process-wide active gauge. Branches handed out by Checkout must not
  // outlive the storage their pin release calls into.
  ~VersionStore();

  // Startup only, after construction. Sets the branch `id` aside and releases its pin: it stays registered (retention,
  // ledger entry) but cannot be checked out, with `reason` shown to its user; DROP BRANCH removes it. Unknown `id`:
  // no-op.
  void MarkUnavailable(uint64_t id, std::string reason);

  // Startup only, before sessions: makes `core` the core of branch `id`; null clears it, which the caller does when
  // replaying the branch fails. Unknown `id`: no-op.
  void SetCore(uint64_t id, std::unique_ptr<BranchCore> core);

  // Creates `name` forked from main. `name` must be new. Moves any directory found under the new id to
  // `<branches>/.old/` and makes one holding an empty `wal/`. On success holds the fork pin; on failure (including a
  // directory, core build or ledger write failure) returns a user-facing message and changes no state (no pin held).
  // `build_core` runs under the store's lock, before the branch is registered or persisted, so a branch is never
  // visible without its core; it must not call back into the store. Empty: the branch has no core.
  std::expected<BranchInfo, std::string> CreateBranch(std::string name, CoreFactory build_core = {});

  // Drops `name` at once, whoever holds it, and releases its fork pin. Transactions already open on it keep working
  // (each holds its own pin reference); the directory goes with the last holder. A ledger write failure drops nothing;
  // a crash before directory removal leaves it behind, its id never reused.
  std::expected<Dropped, std::string> DropBranch(std::string_view name);

  std::optional<Listing> Get(std::string_view name) const;

  // Ordered by ascending branch id (creation order).
  std::vector<Listing> List() const;

  bool Exists(std::string_view name) const;

  // True iff no branches exist (`main` is not counted). Gates storage-global destructive ops.
  bool Empty() const;

  // Hands out `name`; any number of holders. A holder must let go before the store is destroyed. Refuses unknown and
  // unavailable branches.
  std::expected<std::shared_ptr<Branch>, std::string> Checkout(std::string_view name);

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

  // The only lock; held across the ledger write and the callbacks, never across Branch destruction. Shared for
  // checkout/reads, exclusive for anything that changes the registry.
  mutable std::shared_mutex mutex_;
  BranchMap branches_;
  uint64_t next_branch_id_{2};
  size_t plan_cache_capacity_;
};

}  // namespace memgraph::versioning
