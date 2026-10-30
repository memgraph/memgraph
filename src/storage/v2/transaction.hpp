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
#include <exception>
#include <memory>
#include <optional>
#include <unordered_map>

#include <boost/unordered/unordered_flat_set.hpp>
#include <vector>

#include <spdlog/spdlog.h>

#include "storage/v2/id_types.hpp"
#include "storage/v2/index_arming.hpp"
#include "storage/v2/indices/text_index_utils.hpp"
#include "storage/v2/property_write_targets.hpp"
#include "storage/v2/schema_info.hpp"
#ifdef MG_ENTERPRISE
#include "storage/v2/exceptions.hpp"
#endif
#include "utils/memory.hpp"
#include "utils/query_memory_tracker.hpp"
#include "utils/skip_list.hpp"

#include "delta_container.hpp"
#include "storage/v2/async_indexer.hpp"
#include "storage/v2/constraint_verification_info.hpp"
#include "storage/v2/constraints/active_constraints.hpp"
#include "storage/v2/edge.hpp"
#include "storage/v2/indices/active_indices.hpp"
#include "storage/v2/indices/point_index.hpp"
#include "storage/v2/indices/point_index_change_collector.hpp"
#include "storage/v2/isolation_level.hpp"
#include "storage/v2/metadata_delta.hpp"
#include "storage/v2/modified_edge.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/schema_info_types.hpp"
#include "storage/v2/storage_mode.hpp"
#include "storage/v2/vertex.hpp"
#include "storage/v2/vertex_info_cache.hpp"
#include "utils/pmr/list.hpp"

namespace rocksdb {
class Transaction;
}  // namespace rocksdb

#ifdef MG_ENTERPRISE
namespace memgraph::versioning {
class BranchContext;
}  // namespace memgraph::versioning
#endif

namespace memgraph::storage {

struct CommitCallbacks {
  using func_t = std::function<void(uint64_t)>;

  void Add(func_t callback) { callbacks_.emplace_back(std::move(callback)); }

  void RunAll(uint64_t commit_timestamp) {
    for (auto &callback : callbacks_) {
      callback(commit_timestamp);
    }
    callbacks_.clear();
  }

  std::vector<std::function<void(uint64_t)>> callbacks_;
};

/// Mirror of CommitCallbacks. Each site that adds a commit_callback typically
/// adds a paired abort_callback that undoes the same eager mutation; commit
/// runs commit_callbacks and discards abort_callbacks, abort the reverse.
struct AbortCallbacks {
  using func_t = std::function<void()>;

  void Add(func_t callback) { callbacks_.emplace_back(std::move(callback)); }

  // noexcept: a throwing callback here will std::terminate. In practice this
  // is fine — abort runs with the soft memory tracker disabled (no
  // OutOfMemoryExceptionEnabler in scope), so OOM can't fire from these
  // callbacks, and a true system bad_alloc means we're going down anyway.
  void RunAll() noexcept {
    for (auto &callback : callbacks_) {
      callback();
    }
    callbacks_.clear();
  }

  void Clear() noexcept { callbacks_.clear(); }

  std::vector<func_t> callbacks_;
};

struct AsyncIndexHelper {
  AsyncIndexHelper() = default;
  AsyncIndexHelper(Config const &config, ActiveIndices const &active_indices, uint64_t start_timestamp);

  // Perf: keep this code inlinable
  void Track(LabelId label) {
    if (label_index_ && !label_index_->existing_.contains(label)) {
      label_index_->requested_.insert(label);
      // optimisation: this prevent redundant insertions requested_
      label_index_->existing_.insert(label);
    }
  }

  // Perf: keep this code inlinable
  void Track(EdgeTypeId edge_type) {
    if (edgetype_index_ && !edgetype_index_->existing_.contains(edge_type)) {
      edgetype_index_->requested_.insert(edge_type);
      // optimisation: this prevent redundant insertions requested_
      edgetype_index_->existing_.insert(edge_type);
    }
  }

  void DispatchRequests(AsyncIndexer &async_indexer);

 private:
  using LabelSet = boost::unordered_flat_set<LabelId, std::hash<LabelId>>;
  using EdgeTypeSet = boost::unordered_flat_set<EdgeTypeId, std::hash<EdgeTypeId>>;

  struct LabelIndexInfo {
    LabelSet existing_;
    LabelSet requested_;
  };

  struct EdgeTypeIndexInfo {
    EdgeTypeSet existing_;
    EdgeTypeSet requested_;
  };

  std::optional<LabelIndexInfo> label_index_ = std::nullopt;
  std::optional<EdgeTypeIndexInfo> edgetype_index_ = std::nullopt;
};

struct Transaction {
  Transaction(uint64_t transaction_id, uint64_t start_timestamp, IsolationLevel isolation_level,
              StorageMode storage_mode, bool edge_import_mode_active, PointIndexContext point_index_ctx,
              ActiveIndicesPtr active_indices, ActiveConstraintsPtr active_constraints,
              AsyncIndexHelper async_index_helper = {}, std::optional<uint64_t> last_durable_ts = std::nullopt,
              uint64_t last_durable_num_committed_txns = 0, metrics::GaugeHandle unreleased_delta_gauge = {})
      : transaction_id(transaction_id),
        start_timestamp(start_timestamp),
        original_start_timestamp(start_timestamp),
        command_id(0),
        deltas(unreleased_delta_gauge),
        md_deltas(utils::NewDeleteResource()),
        has_serialization_error(false),
        isolation_level(isolation_level),
        storage_mode(storage_mode),
        edge_import_mode_active(edge_import_mode_active),
        active_constraints_{std::move(active_constraints)},
        // The parameter has been moved from by now, so these ids come from the member.
        constraint_verification_info{
            (active_constraints_ && !active_constraints_->empty())
                ? std::optional<
                      ConstraintVerificationInfo>{std::in_place,
                                                  ConstraintRelevance{
                                                      .unique_properties =
                                                          active_constraints_->unique_->ConstrainedProperties(),
                                                      .unique_labels =
                                                          active_constraints_->unique_->ConstrainedLabels(),
                                                      .existence_properties =
                                                          active_constraints_->existence_->ConstrainedProperties(),
                                                      .existence_labels =
                                                          active_constraints_->existence_->ConstrainedLabels()}}
                : std::nullopt},
        vertices_{(storage_mode == StorageMode::ON_DISK_TRANSACTIONAL)
                      ? std::optional<utils::SkipListDb<Vertex>>{std::in_place}
                      : std::nullopt},
        edges_{(storage_mode == StorageMode::ON_DISK_TRANSACTIONAL)
                   ? std::optional<utils::SkipListDb<Edge>>{std::in_place}
                   : std::nullopt},
        point_index_ctx_{std::move(point_index_ctx)},
        point_index_change_collector_{point_index_ctx_},
        query_memory_tracker_{},
        last_durable_ts_{last_durable_ts},
        last_durable_num_committed_txns_{last_durable_num_committed_txns},
        active_indices_{std::move(active_indices)},
        async_index_helper_(std::move(async_index_helper)) {}

  Transaction(Transaction &&other) noexcept = default;

  Transaction(const Transaction &) = delete;
  Transaction &operator=(const Transaction &) = delete;
  Transaction &operator=(Transaction &&other) = delete;

  ~Transaction() = default;

  bool IsDiskStorage() const { return storage_mode == StorageMode::ON_DISK_TRANSACTIONAL; }

  /// @throw std::bad_alloc if failed to create the `commit_info`
  void EnsureCommitInfoExists() {
    if (commit_info != nullptr) return;
#ifdef MG_ENTERPRISE
    // Chokepoint for every MVCC delta (mvcc.hpp); metadata deltas bypass it and are refused at their entry points.
    if (is_historical_) [[unlikely]] {
      throw WriteInHistoricalAccessorException();
    }
#endif
    commit_info = std::make_unique<CommitInfo>(transaction_id);
  }

  bool AddModifiedEdge(Gid gid, ModifiedEdgeInfo modified_edge) {
    return modified_edges_.emplace(gid, modified_edge).second;
  }

  bool RemoveModifiedEdge(const Gid &gid) { return modified_edges_.erase(gid) > 0U; }

  struct EdgeSetPropertyInfo {
    Gid in_vertex_gid = kInvalidGid;
    EdgeTypeId edge_type_id = kInvalidEdgeTypeId;
  };

  void RecordEdgeSetPropertyInfo(Gid edge_gid, Gid in_vertex_gid, EdgeTypeId edge_type_id) {
    edge_set_property_info_[edge_gid] = EdgeSetPropertyInfo{in_vertex_gid, edge_type_id};
  }

  EdgeSetPropertyInfo GetEdgeSetPropertyInfo(Gid edge_gid) const {
    auto it = edge_set_property_info_.find(edge_gid);
    if (it == edge_set_property_info_.end()) return {};
    return it->second;
  }

#ifdef MG_ENTERPRISE
  /// A branch's deletion of a base edge: the edge overlay's delete mark is the only write, so the WAL record of the
  /// deletion takes its endpoints and type from here.
  struct BaseEdgeDelete {
    Gid from_gid = kInvalidGid;
    Gid to_gid = kInvalidGid;
    EdgeTypeId edge_type_id = kInvalidEdgeTypeId;
  };

  void RecordBaseEdgeDelete(Gid edge_gid, BaseEdgeDelete info) { base_edge_deletes_[edge_gid] = info; }

  const BaseEdgeDelete *FindBaseEdgeDelete(Gid edge_gid) const {
    auto const it = base_edge_deletes_.find(edge_gid);
    return it == base_edge_deletes_.end() ? nullptr : &it->second;
  }

  void ClearBaseEdgeDeletes() { base_edge_deletes_.clear(); }
#endif

  void UpdateOnChangeLabel(LabelId label, Vertex *vertex) {
    point_index_change_collector_.UpdateOnChangeLabel(label, vertex);
    manyDeltasCache.Invalidate(vertex, label);
  }

  void UpdateOnSetProperty(PropertyId property, const PropertyValue &old_value, const PropertyValue &new_value,
                           Vertex *vertex) {
    point_index_change_collector_.UpdateOnSetProperty(property, old_value, new_value, vertex);
    manyDeltasCache.Invalidate(vertex, property);
  }

  void UpdateOnVertexDelete(Vertex *vertex) {
    point_index_change_collector_.UpdateOnVertexDelete(vertex);
    manyDeltasCache.Invalidate(vertex);
  }

  // Only sound when one thread reads the transaction: manyDeltasCache is a set of unsynchronised hash
  // maps. Only worth it when the transaction re-reads a vertex, since a single pass pays to fill a
  // cache it never reads back. A transaction can check neither, so it caches nothing until asked.
  // Disabling is permanent for the transaction. A later statement cannot establish that an earlier
  // one's workers have finished, and the protocol rule that keeps two statements from overlapping on
  // one transaction is not storage's to lean on, so a transaction read from several threads once is
  // never cached again.
  void EnableDeltaChainCache() { delta_chain_cache_enabled_ = !delta_chain_cache_withdrawn_; }

  void DisableDeltaChainCache() {
    delta_chain_cache_enabled_ = false;
    delta_chain_cache_withdrawn_ = true;
  }

  bool UseCache() const { return isolation_level == IsolationLevel::SNAPSHOT_ISOLATION && delta_chain_cache_enabled_; }

  // Shared by the read path and the write path, so neither can disagree with the other about what is
  // visible. An uncommitted delta carries its writer's transaction id here rather than a commit
  // stamp, which this reports as outside the snapshot, since ids are handed out above every
  // timestamp. Narrowing moves an SI transaction's boundary down to snapshot_ts, which is where the
  // test becomes inclusive.
  [[nodiscard]] bool CommittedBeforeSnapshot(uint64_t ts) const noexcept {
    return commit_lock_narrowing ? ts <= snapshot_ts : ts < start_timestamp;
  }

  // Exclusive bound for deferred delta reconstruction: in the snapshot iff ts < bound. Narrowing
  // passes snapshot_ts + 1 so this names the same set the inclusive test above does.
  [[nodiscard]] uint64_t SchemaReconstructionBound() const noexcept {
    return commit_lock_narrowing ? snapshot_ts + 1 : start_timestamp;
  }

  // The bound the snapshot writer hands to index and constraint listings, which admit an entry whose
  // own commit stamp is at or below it. Inclusive, where the bound above excludes its endpoint, so
  // narrowing passes snapshot_ts here and one more there. Adding one here instead would admit a
  // commit the snapshot must not carry, and WAL recovery would refuse the duplicate.
  [[nodiscard]] uint64_t SnapshotVisibilityBound() const noexcept {
    return commit_lock_narrowing ? snapshot_ts : start_timestamp;
  }

  uint64_t transaction_id{};
  uint64_t start_timestamp{};
  // Last-published MVCC ts frozen at BEGIN (<= start_timestamp); the SI visibility boundary when narrowing is ON.
  uint64_t snapshot_ts{};
  // True only for SI txns with commit-lock-narrowing ON; otherwise visibility is ts < start_timestamp.
  bool commit_lock_narrowing{false};
  // Set at construction; never reassigned. Stable across PeriodicCommit.
  uint64_t original_start_timestamp{};
#ifdef MG_ENTERPRISE
  // Non-owning; set only on a branch session's fork-reader and branch-storage transactions, so query accessors find the
  // branch through the transaction instead of carrying state.
  versioning::BranchContext *branch_ctx{nullptr};
  // Same context, only on the branch storage's transaction: only its edges can have a branch-storage overlay endpoint,
  // so To()/From() on any other branch edge skip translation.
  versioning::BranchContext *branch_storage_ctx{nullptr};
  // Read-only accessor at a pinned past fork_ts. fork_ts is not this transaction's own commit-log id (it may be
  // another transaction's start tick under narrowing, and is already finished otherwise), so finalization releases
  // the fork pin instead of MarkFinished(start_timestamp). MVCC writes throw in
  // EnsureCommitInfoExists; metadata writes are refused at their entry points (ThrowIfHistorical).
  bool is_historical_{false};
#endif
  // The `Transaction` object is stack allocated, but the `commit_info`
  // must be heap allocated because `Delta`s have a pointer to it, and that
  // pointer must stay valid after the `Transaction` is moved into
  // `commited_transactions_` list for GC.
  std::unique_ptr<CommitInfo> commit_info{};
  uint64_t command_id{};

  delta_container deltas;
  utils::pmr::list<MetadataDelta> md_deltas;
  bool has_serialization_error{};
  bool has_non_sequential_deltas{};
  // A property delta does not say whether it was on a vertex or an edge. That is known where the
  // delta is created, so it is recorded here rather than worked out later by following the delta
  // chain back to whatever it belongs to.
  PropertyWriteTargets wrote_properties_on{};
  // Which indexes this transaction's writes could have left something to sweep, filled by the write
  // path itself. Only analytical uses it: transactional arming is read off the deltas as the
  // collector unlinks them, and analytical produces no deltas to read. Empty, and allocation-free,
  // otherwise.
  IndexArming index_arming{};
  IsolationLevel isolation_level{};
  StorageMode storage_mode{};
  bool edge_import_mode_active{false};

  /// Concurrent safe constraints that existed at the beginning of the transaction
  /// Used for constraint validation during commit.
  ///
  /// Declared ahead of `constraint_verification_info`, which borrows the constrained id sets from
  /// this snapshot: the borrower is then initialised second and destroyed first.
  ActiveConstraintsPtr active_constraints_;

  // A cache which is consistent to the current transaction_id + command_id.
  // Used to speedup getting info about a vertex when there is a long delta
  // chain involved in rebuilding that info.
  mutable VertexInfoCache manyDeltasCache{};
  mutable std::optional<ConstraintVerificationInfo> constraint_verification_info{};

  // Store modified edges GID mapped to changed Delta and serialized edge key
  // Only for disk storage
  ModifiedEdgesMap modified_edges_{};
  std::unordered_map<Gid, EdgeSetPropertyInfo> edge_set_property_info_{};
#ifdef MG_ENTERPRISE
  std::unordered_map<Gid, BaseEdgeDelete> base_edge_deletes_{};
#endif
  rocksdb::Transaction *disk_transaction_{};
  /// Main storage
  std::optional<utils::SkipListDb<Vertex>> vertices_{};
  std::vector<std::unique_ptr<utils::SkipListDb<Vertex>>> index_storage_{};

  /// We need them because query context for indexed reading is cleared after the query is done not after the
  /// transaction is done
  std::vector<delta_container> index_deltas_storage_{};
  std::optional<utils::SkipListDb<Edge>> edges_{};
  std::map<std::string, std::pair<std::string, std::string>, std::less<>> edges_to_delete_{};
  std::map<std::string, std::string, std::less<>> vertices_to_delete_{};
  bool scanned_all_vertices_ = false;
  /// Hold point index relevant to this txn+command
  PointIndexContext point_index_ctx_;
  /// Tracks changes relevant to point index (used during Commit/AdvanceCommand)
  PointIndexChangeCollector point_index_change_collector_;
  /// Tracking schema changes done during the transaction
  LocalSchemaTracking schema_diff_;
  SchemaInfoPostProcess post_process_;

  /// Query memory tracker
  utils::QueryMemoryTracker query_memory_tracker_;

  /// Text index change tracking (batched apply on commit)
  TextIndexChangeCollector text_index_change_collector_;

  /// Text edge index change tracking (batched apply on commit)
  TextEdgeIndexChangeCollector text_edge_index_change_collector_;

  /// Pinned tantivy searcher cache for snapshot-consistent text index reads within this transaction
  mutable std::unique_ptr<TextSearchSession> text_search_session_;

  /// Last durable timestamp at the moment of transaction creation
  std::optional<uint64_t> last_durable_ts_;
  /// Number of committed txns paired with last_durable_ts_, captured from the same atomic load so a snapshot
  /// writes a mutually consistent (durable_timestamp, num_committed_txns) pair.
  uint64_t last_durable_num_committed_txns_{0};

  /// Concurrent safe indices that existed at the beginning of the transaction
  /// Used to insert new entries, and during planning to speed up scans
  ActiveIndicesPtr active_indices_;
  CommitCallbacks commit_callbacks_;
  /// Rollback hooks for eager DDL owner-side mutations. Runs on Abort(),
  /// cleared on successful commit (see commit_callbacks_.RunAll site).
  AbortCallbacks abort_callbacks_;

  /// Auto indexing infomation gathering
  AsyncIndexHelper async_index_helper_;

  bool delta_chain_cache_enabled_{false};
  bool delta_chain_cache_withdrawn_{false};
};

inline bool operator==(const Transaction &first, const Transaction &second) {
  return first.transaction_id == second.transaction_id;
}

inline bool operator<(const Transaction &first, const Transaction &second) {
  return first.transaction_id < second.transaction_id;
}

inline bool operator==(const Transaction &first, const uint64_t &second) { return first.transaction_id == second; }

inline bool operator<(const Transaction &first, const uint64_t &second) { return first.transaction_id < second; }

}  // namespace memgraph::storage
