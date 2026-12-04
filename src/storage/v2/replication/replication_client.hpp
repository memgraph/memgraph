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

#include "metrics/metric_handles.hpp"
#include "metrics/prometheus_metrics.hpp"
#include "replication/replication_client.hpp"
#include "rpc/client.hpp"
#include "storage/v2/access_type.hpp"
#include "storage/v2/commit_ts_info.hpp"
#include "storage/v2/database_protector.hpp"
#include "storage/v2/replication/enums.hpp"
#include "storage/v2/replication/global.hpp"
#include "storage/v2/replication/rpc.hpp"
#include "storage/v2/replication/serialization.hpp"
#include "storage/v2/storage_error.hpp"
#include "utils/synchronized.hpp"
#include "utils/uuid.hpp"

#include <atomic>
#include <chrono>
#include <concepts>
#include <expected>
#include <future>
#include <memory>
#include <optional>
#include <string>

namespace memgraph::metrics {
struct ReplicationFailureCounters;
}  // namespace memgraph::metrics

namespace memgraph::memory {
class ArenaPool;
}  // namespace memgraph::memory

namespace memgraph::storage {

struct Delta;
struct Vertex;
struct Edge;
class Storage;
class ReplicationStorageClient;

// Handler used for transferring the current transaction.
// You need to acquire the RPC lock before creating ReplicaStream object
class ReplicaStream {
 public:
  explicit ReplicaStream(Storage *storage, rpc::Client::StreamHandler<replication::PrepareCommitRpc> stream);
  ReplicaStream(ReplicaStream const &) = delete;
  ReplicaStream &operator=(ReplicaStream const &) = delete;
  ReplicaStream(ReplicaStream &&) = default;
  ReplicaStream &operator=(ReplicaStream &&) = default;
  ~ReplicaStream() = default;

  /// @throw rpc::RpcFailedException
  void AppendDelta(const Delta &delta, Vertex *vertex, uint64_t final_commit_timestamp, Storage *storage);

  /// @throw rpc::RpcFailedException
  void AppendDelta(const Delta &delta, Edge *edge, uint64_t final_commit_timestamp, Storage *storage, Gid in_vertex_gid,
                   EdgeTypeId edge_type_id);

  /// @throw rpc::RpcFailedException
  void AppendTransactionStart(uint64_t final_commit_timestamp, bool commit, StorageAccessType access_type);

  /// @throw rpc::RpcFailedException
  void AppendTransactionEnd(uint64_t final_commit_timestamp);

  /// @throw rpc::RpcFailedException
  replication::PrepareCommitRes Finalize(metrics::HistogramHandle const &latency);

  bool IsDefunct() const { return stream_.IsDefunct(); }

  auto encoder() -> replication::Encoder { return replication::Encoder{stream_.GetBuilder()}; }

  auto GetStreamHandler() -> rpc::Client::StreamHandler<replication::PrepareCommitRpc> && { return std::move(stream_); }

 private:
  Storage *storage_;
  rpc::Client::StreamHandler<replication::PrepareCommitRpc> stream_;
};

class ReplicaStreamExecutor {
 public:
  explicit ReplicaStreamExecutor(std::optional<ReplicaStream> stream) : stream_(std::move(stream)) {}

  void operator()() const {}

 private:
  std::optional<ReplicaStream> stream_;
};

template <typename F>
concept InvocableWithStream = std::invocable<F, ReplicaStream &>;

class ReplicationStorageClient {
  friend class InMemoryCurrentWalHandler;
  friend class ReplicaStream;
  friend struct ::memgraph::replication::ReplicationClient;
  friend class TransactionReplication;

 public:
  explicit ReplicationStorageClient(::memgraph::replication::ReplicationClient &client, utils::UUID main_uuid);

  ReplicationStorageClient(ReplicationStorageClient const &) = delete;
  ReplicationStorageClient &operator=(ReplicationStorageClient const &) = delete;
  ReplicationStorageClient(ReplicationStorageClient &&) noexcept = delete;
  ReplicationStorageClient &operator=(ReplicationStorageClient &&) noexcept = delete;

  ~ReplicationStorageClient();

  auto Mode() const -> replication_coordination_glue::ReplicationMode { return client_.mode_; }

  bool TwoPhaseCommit() const {
    // SYNC replicas commit immediately when receiving deltas. ASYNC replicas don't receive transaction deltas and
    // recover from durability files instead. STRICT_SYNC uses two-phase commit.
    return client_.mode_ == replication_coordination_glue::ReplicationMode::STRICT_SYNC;
  }

  auto Name() const -> std::string const & { return client_.name_; }

  auto Endpoint() const -> io::network::Endpoint const & { return client_.rpc_client_.Endpoint(); }

  void AbortRpcClient() const { client_.rpc_client_.Shutdown(); }

  void SetMaybeBehind() const {
    replica_state_.WithLock([](auto &val) { val = replication::ReplicaState::MAYBE_BEHIND; });
  }

  void MarkForRecovery() {
    replica_state_.WithLock([](auto &state) {
      if (state != replication::ReplicaState::RECOVERY && state != replication::ReplicaState::DIVERGED_FROM_MAIN) {
        state = replication::ReplicaState::MAYBE_BEHIND;
      }
    });
  }

  auto State() const -> replication::ReplicaState { return *replica_state_.Lock(); }

  // Throws utils::TryLockException when the state is locked.
  auto TryState() const -> std::optional<replication::ReplicaState> {
    try {
      return *replica_state_.TryLock();
    } catch (utils::TryLockException const &) {
      return std::nullopt;
    }
  }

  auto GetTimestampInfo(Storage const *storage) const -> TimestampInfo;

  /**
   * @brief Check the replica state
   *
   * @param storage pointer to the storage associated with the client
   * @param protector gatekeeper access that protects the database; std::any to have separation between dbms and storage
   */
  void Start(Storage *storage, DatabaseProtector const &protector);

  /**
   * @brief Start a new transaction replication (open up a stream)
   *
   * @param storage pointer to the storage associated with the client
   * @param protector gatekeeper access that protects the database; std::any to have separation between dbms and storage
   * @param durability_commit_timestamp LDT with which this txn should be committed
   */
  auto StartTransactionReplication(Storage *storage, DatabaseProtector const &protector,
                                   uint64_t durability_commit_timestamp)
      -> std::expected<ReplicaStream, StartTxnReplicationError>;

  // Replication clients can be removed at any point
  // so to avoid any complexity of checking if the client was removed whenever
  // we want to send part of transaction and to avoid adding some GC logic this
  // function will run a callback if, after previously calling
  // StartTransactionReplication, stream is created.
  template <InvocableWithStream F>
  void IfStreamingTransaction(F &&callback, std::optional<ReplicaStream> &replica_stream) {
    // We can only check the state because it guarantees to be only
    // valid during a single transaction replication (if the assumption
    // that this and other transaction replication functions can only be
    // called from a one thread stands)
    if (State() != replication::ReplicaState::REPLICATING) {
      return;
    }
    if (!replica_stream || replica_stream->IsDefunct()) {
      replica_state_.WithLock([&replica_stream](auto &state) {
        replica_stream.reset();
        state = replication::ReplicaState::MAYBE_BEHIND;
      });
      LogRpcFailure();
      return;
    }
    try {
      callback(*replica_stream);  // failure state what if not streaming (std::nullopt)
    } catch (const rpc::RpcFailedException &) {
      // We don't need to reset replica stream here, as it is destroyed when object goes out of scope
      // in FinalizeTransactionReplication function
      replica_state_.WithLock([&replica_stream](auto &state) {
        replica_stream.reset();
        state = replication::ReplicaState::MAYBE_BEHIND;
      });
      LogRpcFailure();
    }
  }

  // Runs `task` on this client's background worker and returns its result through a future.
  // The single worker executes tasks in schedule order, which keeps per-replica transactions FIFO.
  template <std::invocable F>
  auto ScheduleTask(F task) const -> std::future<std::invoke_result_t<F>> {
    std::packaged_task<std::invoke_result_t<F>()> wrapped{std::move(task)};
    auto future = wrapped.get_future();
    client_.thread_pool_.AddTask(std::move(wrapped));
    return future;
  }

  [[nodiscard]] auto FinalizePrepareCommitPhase(std::optional<ReplicaStream> &replica_stream,
                                                uint64_t durability_commit_timestamp) const
      -> std::expected<void, io::network::ClientCommunicationError>;

  auto FinalizeTransactionReplication(DatabaseProtector const &protector,
                                      std::optional<ReplicaStream> &&replica_stream) const
      -> std::expected<void, io::network::ClientCommunicationError>;

  [[nodiscard]] bool SendFinalizeCommitRpc(bool decision, utils::UUID const &storage_uuid,
                                           uint64_t durability_commit_timestamp,
                                           std::optional<ReplicaStream> replica_stream) noexcept;

  /**
   * @brief Asynchronously try to check the replica state and start a recovery thread if necessary
   *
   * @param main_storage pointer to the storage associated with the client
   * @param protector gatekeeper access that protects the database; std::any to have separation between dbms and storage
   */
  void TryCheckReplicaStateAsync(Storage *main_storage, DatabaseProtector const &protector);

  /**
   * @brief Force reset a replica.
   * @param main_storage pointer to the storage associated with the client
   * @param protector gatekeeper access that protects the database; std::any to have separation between dbms and storage
   */
  void ForceRecoverReplica(Storage *main_storage, DatabaseProtector const &protector) const;

  auto GetNumCommittedTxns() const -> uint64_t;

 private:
  // What a queued recovery round does once it starts.
  enum class RecoveryKind : std::uint8_t {
    // Catch the replica up from its reported commit; skipped if the replica left RECOVERY while queued.
    INCREMENTAL,
    // Wipe the replica and recover from zero; skipped like INCREMENTAL. The next heartbeat re-detects a
    // branching point, so a skipped round is re-queued.
    RESET_IF_PENDING,
    // Wipe the replica and recover from zero even if the state was overwritten while queued. After RECOVER
    // SNAPSHOT the heartbeat cannot tell that the replica's base changed, so the round must not be skipped.
    RESET_ALWAYS,
  };

  /**
   * @brief Get necessary recovery steps and execute them.
   *
   * @param replica_last_commit_ts the commit up to which we should recover to
   * @param main_storage pointer to the storage associated with the client
   * @param kind whether the replica resets its storage on the 1st recovery step and whether a stale round is skipped
   */
  void RecoverReplica(uint64_t replica_last_commit_ts, Storage *main_storage, DatabaseProtector const &protector,
                      RecoveryKind kind = RecoveryKind::INCREMENTAL) const;

  /**
   * @brief Check replica state
   *
   * @param main_storage pointer to the storage associated with the client
   * @param protector gatekeeper access that protects the database; std::any to have separation between dbms and storage
   */
  void UpdateReplicaState(Storage *main_storage, DatabaseProtector const &protector);

  /**
   * @brief Forcefully reset storage to as it is when started from scratch.
   *
   */
  void LogRpcFailure() const;

  // True when an ASYNC replica may start another recovery round: the configured interval has passed since the
  // previous round ended, the interval is disabled, or no round has run yet.
  bool AsyncRecoveryIntervalElapsed() const;

  // Retires the RPC connection for a tenant that is being dropped: resets the stream so ~StreamHandler
  // does not leave the socket mid-read, aborts the RPC client to close the socket (framing correctness),
  // and marks the replica MAYBE_BEHIND. Each call site still returns its own std::unexpected.
  void RetireForSealedTenant(std::optional<ReplicaStream> &stream) const;

  /**
   * @brief Synchronously try to check the replica state and start a recovery thread if necessary
   *
   * @param main_storage pointer to the storage associated with the client
   * @param protector gatekeeper access that protects the database; std::any to have separation between dbms and storage
   */
  void TryCheckReplicaStateSync(Storage *main_storage, DatabaseProtector const &protector);

  ::memgraph::replication::ReplicationClient &client_;
  // The database's replication failure counters, holding this replica's series from Start until destruction.
  // A copy, because Storage destroys its metric handles before its replication clients.
  std::unique_ptr<metrics::ReplicationFailureCounters> failure_counters_;
  mutable utils::Synchronized<replication::ReplicaState, utils::SpinLock> replica_state_{
      replication::ReplicaState::MAYBE_BEHIND};
  mutable std::atomic<CommitTsInfo> commit_ts_info_;
  // When the last recovery round of this replica ended. ASYNC replicas are not recovered again before
  // replication_async_recovery_interval_sec has passed since then.
  mutable std::atomic<std::chrono::steady_clock::time_point> last_recovery_end_{};
  // Set while a state check queued by TryCheckReplicaStateAsync is pending or running. The frequent check
  // re-queues every MAYBE_BEHIND replica on each tick, so without this the single maintenance thread
  // accumulates duplicate checks faster than it can drain them across many databases.
  mutable std::atomic<bool> check_queued_{false};
  const utils::UUID main_uuid_;
  metrics::PrometheusMetrics::ReplicaDatabaseRegistration recovery_metrics_;
};

}  // namespace memgraph::storage
