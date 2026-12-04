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

#include "storage/v2/inmemory/replication/recovery.hpp"
#include <algorithm>
#include <cstdint>
#include "storage/v2/durability/durability.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/replication/recovery.hpp"
#include "storage/v2/transaction_constants.hpp"
#include "utils/on_scope_exit.hpp"

namespace memgraph::storage {

template <>
prometheus::Histogram *RpcInfo<replication::WalFilesRpc>::histogram(
    metrics::ReplicaMetricHandles const &replica_metrics) {
  return replica_metrics.wal_files_rpc_seconds.get();
}

template <>
void RpcInfo<replication::WalFilesRpc>::ObserveThroughput(std::string const &instance_name,
                                                          double const bytes_per_seconds) {
  metrics::Metrics().ObserveWalThroughput(instance_name, bytes_per_seconds);
}

template <>
prometheus::Histogram *RpcInfo<replication::CurrentWalRpc>::histogram(
    metrics::ReplicaMetricHandles const &replica_metrics) {
  return replica_metrics.current_wal_rpc_seconds.get();
}

template <>
void RpcInfo<replication::CurrentWalRpc>::ObserveThroughput(std::string const &instance_name,
                                                            double const bytes_per_second) {
  metrics::Metrics().ObserveWalThroughput(instance_name, bytes_per_second);
}

template <>
prometheus::Histogram *RpcInfo<replication::SnapshotRpc>::histogram(
    metrics::ReplicaMetricHandles const &replica_metrics) {
  return replica_metrics.snapshot_rpc_seconds.get();
}

template <>
void RpcInfo<replication::SnapshotRpc>::ObserveThroughput(std::string const &instance_name,
                                                          double const bytes_per_second) {
  metrics::Metrics().ObserveSnapshotThroughput(instance_name, bytes_per_second);
}

/// This method tries to find the optimal path for recovering a single replica.
/// Based on the last commit transferred to replica it tries to update the
/// replica using durability files - WALs and Snapshots. WAL files are much
/// smaller as they contain only the Deltas (changes) made during the
/// transactions while Snapshots contain all the data. For that reason we prefer
/// WALs as much as possible. As the WAL file that is currently being updated
/// can change during the process we ignore it as much as possible. Also, it
/// uses the transaction lock so locking it can be really expensive. After we
/// fetch the list of finalized WALs, we try to find the longest chain of
/// sequential WALs, starting from the latest one, that will update the recovery
/// with the all missed updates. If the WAL chain cannot be created, replica is
/// behind by a lot, so we use the regular recovery process, we send the latest
/// snapshot and all the necessary WAL files, starting from the newest WAL that
/// contains a timestamp before the snapshot. If we registered the existence of
/// the current WAL, we add the sequence number we read from it to the recovery
/// process. After all the other steps are finished, if the current WAL contains
/// the same sequence number, it's the same WAL we read while fetching the
/// recovery steps, so we can safely send it to the replica.
/// We assume that the property of preserving at least 1 WAL before the snapshot
/// is satisfied as we extract the timestamp information from it.
std::optional<std::vector<RecoveryStep>> GetRecoverySteps(uint64_t replica_commit,
                                                          utils::FileRetainer::FileLocker *file_locker,
                                                          const InMemoryStorage *main_storage) {
  std::vector<RecoveryStep> recovery_steps;
  auto locker_acc = file_locker->Access();

  // First check if we can recover using the current wal file only
  // otherwise save the seq_num of the current wal file
  // This lock is also necessary to force the missed transaction to finish.
  std::optional<uint64_t> current_wal_seq_num;
  std::optional<uint64_t> current_wal_timestamp;
  std::optional<uint64_t> current_wal_from_timestamp;
  uint64_t last_durable_timestamp{kTimestampInitialId};

  // Both locks together are what keeps the current WAL file from changing underneath: the engine lock
  // is no longer enough on its own, because a committer appends under commit_mutex_ alone.
  auto commit_serializer = main_storage->LockCommitMutexIfNarrowing();
  std::unique_lock transaction_guard(main_storage->engine_lock_);

  (void)locker_acc.AddPath(main_storage->recovery_.wal_directory_);  // Protect all WALs from being deleted
  // Read in finalized WAL files (excluding the current/active WAL)
  utils::OnScopeExit const
      release_wal_dir(  // Each individually used file will be locked, so at the end, the dir can be released
          [&locker_acc, &wal_dir = main_storage->recovery_.wal_directory_]() { (void)locker_acc.RemovePath(wal_dir); });

  if (main_storage->wal_file_) {
    current_wal_timestamp.emplace(main_storage->wal_file_->ToTimestamp());
    current_wal_from_timestamp.emplace(main_storage->wal_file_->FromTimestamp());
    current_wal_seq_num.emplace(main_storage->wal_file_->SequenceNumber());
    // No need to hold the lock since the current WAL is present
    transaction_guard.unlock();
    commit_serializer.reset();
  }

  // Get WAL files, ordered by timestamp, from oldest to newest
  auto const maybe_wal_files = durability::GetWalFiles(
      main_storage->recovery_.wal_directory_, std::string{main_storage->uuid()}, current_wal_seq_num);

  if (transaction_guard.owns_lock()) {
    transaction_guard.unlock();  // In case we didn't have a current wal file, we can unlock only now since there is no
                                 // guarantee what we'll see after we add the wal file
    commit_serializer.reset();
  }

  // Read in snapshot files
  (void)locker_acc.AddPath(main_storage->recovery_.snapshot_directory_);  // Protect all snapshots from being deleted
  utils::OnScopeExit const
      release_snapshot_dir(  // Each individually used file will be locked, so at the end, the dir can be released
          [&locker_acc, &snapshot_dir = main_storage->recovery_.snapshot_directory_]() {
            (void)locker_acc.RemovePath(snapshot_dir);
          });

  auto const latest_snapshot = GetLatestSnapshot(main_storage);

  auto const add_snapshot = [&]() -> bool {
    // Handle snapshot step
    if (const auto lock_success = locker_acc.AddPath(latest_snapshot->path); !lock_success.has_value()) {
      spdlog::error("Tried to lock a non-existent snapshot path while obtaining recovery steps.");
      return false;
    }
    recovery_steps.emplace_back(std::in_place_type_t<RecoverySnapshot>{}, latest_snapshot->path);
    last_durable_timestamp = std::max(last_durable_timestamp, latest_snapshot->durable_timestamp);
    return true;
  };

  // There is a WAL chain and the data is newer than what the replica has
  if (maybe_wal_files.has_value() && !maybe_wal_files->empty() &&
      maybe_wal_files->back().to_timestamp > replica_commit) {
    auto const &wal_files = *maybe_wal_files;
    auto wal_chain_info = GetWalChainInfo(wal_files, replica_commit);

    // A snapshot timestamp inside no WAL file's range means its data was never written to a WAL
    // (analytical-mode writes bypass it), so WAL-only recovery would silently skip it. The chain looks
    // intact because an analytical episode punches a timestamp hole without disturbing seq numbering.
    // The > replica_commit guard is load-bearing: a replica already past the snapshot would otherwise
    // enter the branch below with first_useful_wal pointing past the snapshot and trip its
    // "Broken data chain" assert.
    if (latest_snapshot && latest_snapshot->durable_timestamp > replica_commit &&
        !SnapshotTsCoveredByAnyWal(
            wal_files, current_wal_from_timestamp, current_wal_timestamp, latest_snapshot->durable_timestamp)) {
      spdlog::info(
          "Snapshot with durable timestamp {} is not covered by any WAL file; forcing snapshot-based recovery for a "
          "replica at {}.",
          latest_snapshot->durable_timestamp,
          replica_commit);
      wal_chain_info.covered_by_wals = false;
    }

    // Finished the WAL chain, but still missing some data
    if (!wal_chain_info.covered_by_wals) {
      const auto &wal = wal_files[wal_chain_info.first_useful_wal];

      if (!latest_snapshot) {
        if (wal.seq_num != 0) {
          spdlog::error("Replication steps incomplete; missing data. Wal seq num is: {}", wal.seq_num);
          return std::nullopt;
        }
      } else {
        // We might not need the snapshot if there is no additional information contained in it

        auto const snap_durable_ts = latest_snapshot->durable_timestamp;

        // This is the same check as the one in durability.cpp when instance is restarting. Search for
        // "You must have at least one WAL file that contains at least one
        // delta that was created before the snapshot file!";
        MG_ASSERT(wal.from_timestamp <= snap_durable_ts || wal.seq_num == 0, "Broken data chain.");

        if (snap_durable_ts > replica_commit) {
          // There is some data we need in the snapshot
          // If we failed to add snapshot, recovery cannot be done successfully
          if (!add_snapshot()) return std::nullopt;

          wal_chain_info.first_useful_wal =
              FirstWalAfterSnapshot(wal_files, snap_durable_ts, wal_chain_info.first_useful_wal);
        }
      }
    }

    if (std::cmp_less(wal_chain_info.first_useful_wal, wal_files.size())) {
      auto rw = GetRecoveryWalFiles(&locker_acc, wal_files, wal_chain_info.first_useful_wal);
      if (!rw) return std::nullopt;
      recovery_steps.emplace_back(std::in_place_type_t<RecoveryWals>{}, std::move(*rw));
    }

  } else if (latest_snapshot && latest_snapshot->durable_timestamp > replica_commit) {
    // The current WAL replaces the snapshot when it reaches back to the replica's next commit and holds the
    // snapshot's data. A replica at the initial timestamp still gets the snapshot, whose loading also archives the
    // replica's old durability files.
    auto const current_wal_covers_snapshot = SnapshotTsCoveredByAnyWal(
        {}, current_wal_from_timestamp, current_wal_timestamp, latest_snapshot->durable_timestamp);
    auto const current_wal_suffices = replica_commit != kTimestampInitialId && current_wal_from_timestamp &&
                                      *current_wal_from_timestamp <= replica_commit + 1 && current_wal_covers_snapshot;
    // If we failed to add snapshot, recovery cannot be done successfully
    if (!current_wal_suffices && !add_snapshot()) return std::nullopt;
  }

  // If we have a current wal file we need to use it
  if (last_durable_timestamp < current_wal_timestamp && current_wal_seq_num) {
    // NOTE: File not handled directly, so no need to lock it
    recovery_steps.emplace_back(RecoveryCurrentWal{*current_wal_seq_num});
  }

  return recovery_steps;
}

std::optional<durability::SnapshotDurabilityInfo> GetLatestSnapshot(const InMemoryStorage *main_storage) {
  auto const maybe_snapshot_files =
      durability::GetSnapshotFiles(main_storage->recovery_.snapshot_directory_, std::string{main_storage->uuid()});
  if (!maybe_snapshot_files.has_value() || maybe_snapshot_files->empty()) {
    return std::nullopt;
  }
  return maybe_snapshot_files->back();
}

auto GetWalChainInfo(std::vector<durability::WalDurabilityInfo> const &wal_files, uint64_t const replica_commit)
    -> WalChainInfo {
  // Precondition
  DMG_ASSERT(!wal_files.empty(), "Wal files must not be empty when invoking GetWalChainInfo");

  bool covered_by_wals{false};
  uint64_t prev_seq_num = wal_files.back().seq_num;
  int64_t first_useful_wal = std::ssize(wal_files) - 1;

  // Going from newest to oldest
  while (first_useful_wal >= 0) {
    const auto &wal = wal_files[first_useful_wal];
    // Protection of underflow
    if (prev_seq_num > wal.seq_num && prev_seq_num - wal.seq_num > 1) {
      // Broken chain, must have a snapshot that covers the missing commits
      // Useful chain start from the previous (newer) wal file
      ++first_useful_wal;
      break;
    }

    prev_seq_num = wal.seq_num;

    // Got to the oldest necessary WAL file
    if (wal.from_timestamp <= replica_commit + 1) {
      covered_by_wals = true;
      break;
    }

    first_useful_wal--;
  }

  // If first useful is -1, that means the first useful WAL is at position 0
  if (first_useful_wal == -1) first_useful_wal = 0;

  return {.covered_by_wals = covered_by_wals,
          .prev_seq_num = prev_seq_num,
          .first_useful_wal = static_cast<uint64_t>(first_useful_wal)};
}

// Finds first WAL file with to_timestamp larger than snapshot's durable timestamp
auto FirstWalAfterSnapshot(std::vector<durability::WalDurabilityInfo> const &wal_files, uint64_t const snap_durable_ts,
                           uint64_t first_useful_wal) -> uint64_t {
  auto const num_wal_files = wal_files.size();
  while (std::cmp_less(first_useful_wal, num_wal_files) &&
         std::cmp_less_equal(wal_files[first_useful_wal].to_timestamp, snap_durable_ts))
    ++first_useful_wal;
  return first_useful_wal;
}

auto SnapshotTsCoveredByAnyWal(std::vector<durability::WalDurabilityInfo> const &wal_files,
                               std::optional<uint64_t> const current_wal_from,
                               std::optional<uint64_t> const current_wal_to, uint64_t const snapshot_ts) -> bool {
  if (current_wal_from && current_wal_to && *current_wal_from <= snapshot_ts && snapshot_ts <= *current_wal_to) {
    return true;
  }
  return std::ranges::any_of(wal_files, [snapshot_ts](auto const &wal) {
    return wal.from_timestamp <= snapshot_ts && snapshot_ts <= wal.to_timestamp;
  });
}

auto GetRecoveryWalFiles(utils::FileRetainer::FileLockerAccessor *locker_acc,
                         std::vector<durability::WalDurabilityInfo> const &wal_files, uint64_t first_useful_wal)
    -> std::optional<RecoveryWals> {
  auto const num_wal_files = wal_files.size();
  DMG_ASSERT(num_wal_files > first_useful_wal, "Invalid first useful wal");
  RecoveryWals rw;
  rw.reserve(num_wal_files - first_useful_wal);
  for (; std::cmp_less(first_useful_wal, num_wal_files); ++first_useful_wal) {
    auto const &wal = wal_files[first_useful_wal];
    if (const auto lock_success = locker_acc->AddPath(wal.path); !lock_success.has_value()) {
      spdlog::error("Tried to lock a nonexistent WAL path.");
      return std::nullopt;
    }
    rw.emplace_back(wal.path);
  }
  return rw;
}

}  // namespace memgraph::storage
