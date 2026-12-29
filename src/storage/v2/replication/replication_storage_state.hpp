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
#include <utility>

#include "kvstore/kvstore.hpp"
#include "storage/v2/commit_args.hpp"
#include "storage/v2/transaction.hpp"
#include "storage/v2/transaction_constants.hpp"
#include "utils/exceptions.hpp"

/// REPLICATION ///
#include "replication/epoch.hpp"
#include "storage/v2/replication/enums.hpp"
#include "storage/v2/replication/replication_transaction.hpp"
#include "utils/synchronized.hpp"

namespace memgraph::storage {

class Storage;

class ReplicationStorageClient;
class ReplicaStream;

using EpochHistory = std::deque<std::pair<std::string, uint64_t>>;

// Max number of prior epochs retained in EpochHistory before the oldest is dropped (HOT path,
// SaveLatestHistory).
inline constexpr uint16_t kEpochHistoryRetention = 1000;

struct ReplicationStorageState {
  // Only MAIN can send
  auto StartPrepareCommitPhase(uint64_t durability_commit_timestamp, Storage *storage, CommitArgs const &commit_args)
      -> TransactionReplication;

  // Getters
  auto GetReplicaState(std::string_view name) const -> std::optional<replication::ReplicaState>;

  // History
  void SaveLatestHistory();

  // Records that WAL replay reached `ldt` in `epoch_id`, switching to that epoch if it is new. Callers are recovery
  // paths that run with no concurrent history reader (snapshots paused or not yet started).
  void RecordWalEpoch(const std::string &epoch_id, uint64_t ldt);

  void Reset();

  template <typename F>
  bool WithClient(std::string_view replica_name, F &&callback) {
    return replication_storage_clients_.WithReadLock(
        [replica_name, cb = std::forward<F>(callback)](auto const &clients) {
          for (const auto &client : clients) {
            if (client->Name() == replica_name) {
              cb(*client);
              return true;
            }
          }
          return false;
        });
  }

  // Questions:
  //    - storage durability <- databases/*name*/wal and snapshots (where this for epoch_id)
  //    - multi-tenant durability <- databases/.durability (there is a list of all active tenants)
  // History of the previous epoch ids.
  // Each value consists of the epoch id along the last commit belonging to that
  // epoch.
  EpochHistory history;

  mutable std::atomic<CommitTsInfo> commit_ts_info_{
      CommitTsInfo{.ldt_ = kTimestampInitialId, .num_committed_txns_ = 0}};

  // We create ReplicationClient using unique_ptr so we can move
  // newly created client into the vector.
  // We cannot move the client directly because it contains ThreadPool
  // which cannot be moved. Also, the move is necessary because
  // we don't want to create the client directly inside the vector
  // because that would require the lock on the list putting all
  // commits (they iterate list of clients) to halt.
  // This way we can initialize client in main thread which means
  // that we can immediately notify the user if the initialization
  // failed.
  using ReplicationStorageClientPtr = std::unique_ptr<ReplicationStorageClient>;
  using ReplicationStorageClientList = utils::Synchronized<std::vector<ReplicationStorageClientPtr>, utils::RWSpinLock>;

  ReplicationStorageClientList replication_storage_clients_;

  memgraph::replication::ReplicationEpoch epoch_;
};

}  // namespace memgraph::storage
