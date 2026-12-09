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
#include <concepts>
#include <cstdint>
#include <deque>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <ranges>
#ifdef MG_ENTERPRISE
#include <limits>
#include <set>
#endif
#include <string_view>
#include <utility>
#include "memory/db_arena_fwd.hpp"
#include "replication_coordination_glue/role.hpp"
#include "storage/v2/batched_list.hpp"
#include "storage/v2/commit_log.hpp"
#include "storage/v2/edge_metadata_index.hpp"
#include "storage/v2/edge_ref.hpp"
#include "storage/v2/gc_status.hpp"
#include "storage/v2/index_arming.hpp"
#include "storage/v2/indices/label_index_stats.hpp"
#include "storage/v2/inmemory/edge_type_index.hpp"
#include "storage/v2/inmemory/label_index.hpp"
#include "storage/v2/inmemory/label_property_index.hpp"
#include "storage/v2/inmemory/light_edge_guard.hpp"
#include "storage/v2/inmemory/replication/recovery.hpp"
#include "storage/v2/inmemory/snapshot_info.hpp"
#include "storage/v2/inmemory/storagefwd.hpp"
#include "storage/v2/inmemory/wal_apply.hpp"
#include "storage/v2/replication/replication_client.hpp"
#include "storage/v2/replication/replication_transaction.hpp"
#include "storage/v2/schema_info.hpp"
#include "storage/v2/snapshot_progress.hpp"
#include "storage/v2/storage.hpp"
#include "storage/v2/storage_mode.hpp"
#include "storage/v2/ttl.hpp"

/// REPLICATION ///

#include "storage/v2/delta_container.hpp"
#include "storage/v2/indices/label_property_index.hpp"
#include "storage/v2/replication/replication_storage_state.hpp"
#include "storage/v2/replication/serialization.hpp"
#include "storage/v2/transaction.hpp"
#include "utils/observer.hpp"
#include "utils/resource_lock.hpp"
#include "utils/spin_lock.hpp"
#include "utils/synchronized.hpp"

import memgraph.utils.aws;

namespace memgraph::dbms {
class InMemoryReplicationHandlers;
}  // namespace memgraph::dbms

namespace memgraph::replication {
struct ReplicationHandler;
}  // namespace memgraph::replication

#ifdef MG_ENTERPRISE
namespace memgraph::versioning {
class BranchContext;
}  // namespace memgraph::versioning

#endif
namespace memgraph::storage {

using EdgeInfo = std::optional<std::tuple<EdgeRef, EdgeTypeId, Vertex *, Vertex *>>;

// The storage is based on this paper:
// https://db.in.tum.de/~muehlbau/papers/mvcc.pdf
// The paper implements a fully serializable storage, in our implementation we
// only implement snapshot isolation for transactions.

#ifdef MG_ENTERPRISE
// A branch storage only: gids below a floor are overlays (owned outside the engine's vertices_/edges_) that a
// collection pass unlinks the deltas of but never retires. 0 retains nothing, as on main.
struct RetainedGidFloors {
  uint64_t vertex{0};
  uint64_t edge{0};
};
#endif

class InMemoryStorage final : public Storage {
  friend struct memgraph::replication::ReplicationHandler;
  friend class memgraph::dbms::InMemoryReplicationHandlers;
  friend class ReplicationStorageClient;

  friend std::optional<std::vector<RecoveryStep>> GetRecoverySteps(uint64_t replica_commit,
                                                                   utils::FileRetainer::FileLocker *file_locker,
                                                                   const InMemoryStorage *main_storage);

  friend std::optional<durability::SnapshotDurabilityInfo> GetLatestSnapshot(const InMemoryStorage *main_storage);

  friend class InMemoryLabelIndex;
  friend class InMemoryLabelPropertyIndex;
  friend class InMemoryEdgeTypeIndex;
  friend class InMemoryEdgeTypePropertyIndex;
  friend class InMemoryEdgePropertyIndex;
  friend class InMemoryVertexPropertyIndex;
  friend class InMemoryUniqueConstraints;

 public:
  using free_mem_fn = std::function<void(utils::ResourceLockGuard, bool)>;

  /// Light-weight wrapper around DbAwareAllocator<Edge> for light-edge
  /// allocation and destruction. DbAwareAllocator is stateless (reads the
  /// thread-local arena at each call), so Create/Destroy are safe to call
  /// from any thread with an active DbArenaScope.
  struct LightEdgePool {
    // Throws (utils::OutOfMemoryException / std::bad_alloc) on allocation
    // failure, like the heavy edges_.insert path — never returns nullptr.
    static Edge *Create(Gid gid, Delta *delta);
    static void Destroy(Edge *p) noexcept;
  };

  enum class CreateSnapshotError : uint8_t {
    ReachedMaxNumTries,
    AbortSnapshot,
    AlreadyRunning,
    NothingNewToWrite,
    NoSpaceLeft,
    RenameFailed
  };

  static const char *CreateSnapshotErrorToString(CreateSnapshotError error) {
    switch (error) {
      using enum CreateSnapshotError;
      case ReachedMaxNumTries:
        return "Reached max number of tries";
      case AbortSnapshot:
        return "The current snapshot needs to be aborted";
      case AlreadyRunning:
        return "Another snapshot creation is already in progress";
      case NothingNewToWrite:
        return "Nothing has been written since the last snapshot";
      case NoSpaceLeft:
        return "Not enough disk space to write the snapshot";
      case RenameFailed:
        return "Couldn't rename the complete snapshot to its final name";
      default:
        return "Unknown error";
    }
  }
  enum class RecoverSnapshotError : uint8_t {
    DisabledForReplica,
    NonEmptyStorage,
    MissingFile,
    CopyFailure,
    BackupFailure,
    DownloadFailure,
    S3GetFailure,
    S3MissingAwsRegion,
    S3MissingAwsAccessKey,
    S3MissingAwsSecretKey,
    FailedOverwritingUUID
  };

  /// @throw std::system_error
  /// @throw std::bad_alloc
  explicit InMemoryStorage(Config config = Config(), std::optional<free_mem_fn> free_mem_fn_override = std::nullopt,
                           PlanInvalidatorPtr invalidator = std::make_unique<PlanInvalidatorDefault>(),
                           metrics::DatabaseMetricHandles metric_handles = {},
                           std::function<storage::DatabaseProtectorPtr()> database_protector_factory = nullptr,
                           memgraph::memory::ArenaPool *db_arena = nullptr,
                           utils::MemoryTracker *db_embedding_memory_tracker = nullptr,
                           std::shared_ptr<storage::NameIdMapper> shared_name_id_mapper = nullptr
#ifdef MG_ENTERPRISE
                           ,
                           durability::HistoryBounds history_bounds = {}, RetainedGidFloors retained_gid_floors = {}
#endif
  );

  InMemoryStorage(const InMemoryStorage &) = delete;
  InMemoryStorage(InMemoryStorage &&) = delete;
  InMemoryStorage &operator=(const InMemoryStorage &) = delete;
  InMemoryStorage &operator=(InMemoryStorage &&) = delete;

  ~InMemoryStorage() override;

  /// Identifies one edge to delete without holding an EdgeAccessor for it. These are exactly the fields a WAL
  /// edge-delete record carries, so a replica can ask for a deletion straight from what it decoded.
  struct EdgeDeleteSpec {
    Gid edge_gid;
    Gid from_gid;
    Gid to_gid;
    EdgeTypeId edge_type;
  };

#ifdef MG_ENTERPRISE
  // Owns exactly one fork-pin registration; adopts an already-registered pin, never registers one itself.
  class ForkPin {
   public:
    ForkPin() = default;

    ForkPin(InMemoryStorage *storage, uint64_t fork_ts, uint64_t reader_id)
        : storage_(storage), fork_ts_(fork_ts), reader_id_(reader_id) {}

    ForkPin(ForkPin &&other) noexcept
        : storage_(std::exchange(other.storage_, nullptr)),
          fork_ts_(std::exchange(other.fork_ts_, 0)),
          reader_id_(std::exchange(other.reader_id_, 0)) {}

    ForkPin &operator=(ForkPin &&other) noexcept {
      if (this != &other) {
        Release();
        storage_ = std::exchange(other.storage_, nullptr);
        fork_ts_ = std::exchange(other.fork_ts_, 0);
        reader_id_ = std::exchange(other.reader_id_, 0);
      }
      return *this;
    }

    ForkPin(const ForkPin &) = delete;
    ForkPin &operator=(const ForkPin &) = delete;

    ~ForkPin() { Release(); }

    // Idempotent: only the first call after construction or move-in releases.
    void Release();

    // The storage this pin was registered on; nullptr once released or moved-from.
    InMemoryStorage *storage() const noexcept { return storage_; }

   private:
    InMemoryStorage *storage_{nullptr};
    uint64_t fork_ts_{0};
    // Commit-log id minted with the self-pin and finished on Release: keeps OldestActive, hence GC's free bound, at or
    // below this reader while it may still walk delta chains. Never fork_ts_, which narrowing can share with a reader.
    uint64_t reader_id_{0};
  };
#endif

  class InMemoryAccessor : public Storage::Accessor {
   private:
    friend class InMemoryStorage;
#ifdef MG_ENTERPRISE
    friend class versioning::BranchContext;
#endif

    /// Takes ownership of a hold the caller acquired; see Accessor's constructor.
    explicit InMemoryAccessor(InMemoryStorage *storage, std::optional<IsolationLevel> override_isolation_level,
                              utils::ResourceLockGuard guard);
#ifdef MG_ENTERPRISE
    explicit InMemoryAccessor(HistoricalAccess tag, std::function<Transaction()> build_transaction, ForkPin fork_pin,
                              std::optional<std::chrono::milliseconds> timeout = std::nullopt);
#endif

    /// A borrower; see Storage::Accessor::BorrowHold.
    InMemoryAccessor(InMemoryStorage *storage, std::optional<IsolationLevel> override_isolation_level, LentHold hold);

    std::expected<void, ConstraintViolation> ExistenceConstraintsViolation() const;

    std::expected<void, ConstraintViolation> UniqueConstraintsViolation() const;

    void CheckForFastDiscardOfDeltas();

    // Hands this transaction's noted arming to the next collection cycle; see the definition.
    void PublishIndexArming();

#ifdef MG_ENTERPRISE
    // HistoricalAccess self-pin; released on commit or Abort, otherwise on destruction.
    ForkPin fork_pin_;
#endif

    std::optional<EdgeAccessor> CreateEdgeInternal(Vertex *from_vertex, Vertex *to_vertex, EdgeTypeId edge_type,
                                                   DeltaChainState from_state, DeltaChainState to_state,
                                                   storage::Gid gid,
                                                   std::optional<SchemaInfo::ModifyingAccessor> &schema_acc,
                                                   std::optional<utils::SkipListDb<Edge>::Accessor> &edge_acc);

    [[nodiscard]] auto HandleDurabilityAndReplicate(uint64_t durability_commit_timestamp,
                                                    TransactionReplication &replicating_txn,
                                                    CommitArgs const &commit_args) -> bool;

   public:
    InMemoryAccessor(const InMemoryAccessor &) = delete;
    InMemoryAccessor &operator=(const InMemoryAccessor &) = delete;
    InMemoryAccessor &operator=(InMemoryAccessor &&other) = delete;

    // NOTE: After the accessor is moved, all objects derived from it (accessors
    // and iterators) are *invalid*. You have to get all derived objects again.
    InMemoryAccessor(InMemoryAccessor &&other) noexcept;

    ~InMemoryAccessor() override;

   protected:
    void EndTransaction() override;

   public:
    /// @throw std::bad_alloc
    VertexAccessor CreateVertex() override;

    std::optional<VertexAccessor> FindVertex(Gid gid, View view) override;

    VerticesIterable Vertices(View view) override {
      auto *mem_storage = static_cast<InMemoryStorage *>(storage_);
      const auto max_gid = Gid::FromUint(mem_storage->vertex_id_.load(std::memory_order_acquire));
      return VerticesIterable(
          AllVerticesIterable(mem_storage->vertices_.access(), storage_, &transaction_, view, max_gid));
    }

    VerticesIterable Vertices(LabelId label, View view) override;

    VerticesIterable Vertices(LabelId label, std::span<storage::PropertyPath const> properties,
                              std::span<storage::PropertyValueRange const> property_ranges, View view,
                              IndexOrder order) override;

    VerticesChunkedIterable ChunkedVertices(View view, size_t num_chunks) override;
    VerticesChunkedIterable ChunkedVertices(LabelId label, View view, size_t num_chunks) override;
    VerticesChunkedIterable ChunkedVertices(LabelId label, std::span<storage::PropertyPath const> properties,
                                            std::span<storage::PropertyValueRange const> property_ranges, View view,
                                            size_t num_chunks, IndexOrder order) override;

    VerticesChunkedIterable ChunkedVertices(PropertyId property, View view, size_t num_chunks) override;

    VerticesChunkedIterable ChunkedVertices(PropertyId property, const PropertyValue &value, View view,
                                            size_t num_chunks) override;

    VerticesChunkedIterable ChunkedVertices(PropertyId property,
                                            const std::optional<utils::Bound<PropertyValue>> &lower_bound,
                                            const std::optional<utils::Bound<PropertyValue>> &upper_bound, View view,
                                            size_t num_chunks) override;

    VerticesIterable Vertices(PropertyId property, View view) override;

    VerticesIterable Vertices(PropertyId property, PropertyValue const &value, View view) override;

    VerticesIterable Vertices(PropertyId property, std::optional<utils::Bound<PropertyValue>> const &lower_bound,
                              std::optional<utils::Bound<PropertyValue>> const &upper_bound, View view) override;

    VerticesIterable Vertices(PropertyId property, PropertyValueRange const &range, View view) override;

    VerticesChunkedIterable ChunkedVertices(PropertyId property, PropertyValueRange const &range, View view,
                                            size_t num_chunks) override;

    std::optional<EdgeAccessor> FindEdge(Gid gid, View view) override;

    std::optional<EdgeAccessor> FindEdge(Gid edge_gid, Gid from_vertex_gid, View view) override;

    EdgesIterable Edges(EdgeTypeId edge_type, View view) override;

    EdgesIterable Edges(EdgeTypeId edge_type, PropertyId property, View view) override;

    EdgesIterable Edges(EdgeTypeId edge_type, PropertyId property, const PropertyValue &value, View view) override;

    EdgesIterable Edges(PropertyId property, View view) override;

    EdgesIterable Edges(PropertyId property, const PropertyValue &value, View view) override;

    EdgesIterable Edges(EdgeTypeId edge_type, PropertyId property, PropertyValueRange const &range, View view) override;

    EdgesIterable Edges(PropertyId property, PropertyValueRange const &range, View view) override;

    EdgesChunkedIterable ChunkedEdges(EdgeTypeId edge_type, PropertyId property, PropertyValueRange const &range,
                                      View view, size_t num_chunks) override;

    EdgesChunkedIterable ChunkedEdges(PropertyId property, PropertyValueRange const &range, View view,
                                      size_t num_chunks) override;

    EdgesChunkedIterable ChunkedEdges(EdgeTypeId edge_type, View view, size_t num_chunks) override;

    EdgesChunkedIterable ChunkedEdges(EdgeTypeId edge_type, PropertyId property, View view, size_t num_chunks) override;

    EdgesChunkedIterable ChunkedEdges(PropertyId property, View view, size_t num_chunks) override;

    EdgesChunkedIterable ChunkedEdges(PropertyId property, const PropertyValue &value, View view,
                                      size_t num_chunks) override;

    /// Return approximate number of all vertices in the database.
    /// Note that this is always an over-estimate and never an under-estimate.
    uint64_t ApproximateVertexCount() const override {
      auto *mem_storage = static_cast<InMemoryStorage *>(storage_);
      return mem_storage->vertices_.size();
    }

    /// Return approximate number of vertices with the given label.
    /// Note that this is always an over-estimate and never an under-estimate.
    uint64_t ApproximateVertexCount(LabelId label) const override {
      return transaction_.active_indices_->label_->ApproximateVertexCount(label);
    }

    /// Return approximate number of vertices with the given label and property.
    /// Note that this is always an over-estimate and never an under-estimate.
    uint64_t ApproximateVertexCount(LabelId label, std::span<PropertyPath const> properties) const override {
      return transaction_.active_indices_->label_properties_->ApproximateVertexCount(label, properties);
    }

    /// Return approximate number of vertices with the given label and the given
    /// value for the given property. Note that this is always an over-estimate
    /// and never an under-estimate.
    uint64_t ApproximateVertexCount(LabelId label, std::span<PropertyPath const> properties,
                                    std::span<PropertyValue const> values) const override {
      return transaction_.active_indices_->label_properties_->ApproximateVertexCount(label, properties, values);
    }

    /// Return approximate number of vertices with the given label and value for
    /// the given properties in the range defined by provided upper and lower
    /// bounds.
    uint64_t ApproximateVertexCount(LabelId label, std::span<PropertyPath const> properties,
                                    std::span<PropertyValueRange const> bounds) const override {
      return transaction_.active_indices_->label_properties_->ApproximateVertexCount(label, properties, bounds);
    }

    uint64_t ApproximateVertexCount(PropertyId property) const override {
      return transaction_.active_indices_->vertex_property_->ApproximateVertexCount(property);
    }

    uint64_t ApproximateVertexCount(PropertyId property, PropertyValue const &value) const override {
      return transaction_.active_indices_->vertex_property_->ApproximateVertexCount(property, value);
    }

    uint64_t ApproximateVertexCount(PropertyId property, std::optional<utils::Bound<PropertyValue>> const &lower,
                                    std::optional<utils::Bound<PropertyValue>> const &upper) const override {
      return transaction_.active_indices_->vertex_property_->ApproximateVertexCount(property, lower, upper);
    }

    uint64_t ApproximateEdgeCount() const override { return storage_->edge_count_.load(std::memory_order_acquire); }

    uint64_t ApproximateEdgeCount(EdgeTypeId edge_type) const override {
      return transaction_.active_indices_->edge_type_->ApproximateEdgeCount(edge_type);
    }

    uint64_t ApproximateEdgeCount(EdgeTypeId edge_type, PropertyId property) const override {
      return transaction_.active_indices_->edge_type_properties_->ApproximateEdgeCount(edge_type, property);
    }

    uint64_t ApproximateEdgeCount(EdgeTypeId edge_type, PropertyId property,
                                  const PropertyValue &value) const override {
      return transaction_.active_indices_->edge_type_properties_->ApproximateEdgeCount(edge_type, property, value);
    }

    uint64_t ApproximateEdgeCount(EdgeTypeId edge_type, PropertyId property,
                                  const std::optional<utils::Bound<PropertyValue>> &lower,
                                  const std::optional<utils::Bound<PropertyValue>> &upper) const override {
      return transaction_.active_indices_->edge_type_properties_->ApproximateEdgeCount(
          edge_type, property, lower, upper);
    }

    uint64_t ApproximateEdgeCount(PropertyId property) const override {
      return transaction_.active_indices_->edge_property_->ApproximateEdgeCount(property);
    }

    uint64_t ApproximateEdgeCount(PropertyId property, const PropertyValue &value) const override {
      return transaction_.active_indices_->edge_property_->ApproximateEdgeCount(property, value);
    }

    uint64_t ApproximateEdgeCount(PropertyId property, const std::optional<utils::Bound<PropertyValue>> &lower,
                                  const std::optional<utils::Bound<PropertyValue>> &upper) const override {
      return transaction_.active_indices_->edge_property_->ApproximateEdgeCount(property, lower, upper);
    }

    std::optional<uint64_t> ApproximateVerticesPointCount(LabelId label, PropertyId property) const override {
      return transaction_.active_indices_->point_->ApproximatePointCount(label, property);
    }

    std::optional<uint64_t> ApproximateVerticesVectorCount(std::string_view index_name) const override {
      return transaction_.active_indices_->vector_->ApproximateNodesVectorCount(index_name);
    }

    std::optional<uint64_t> ApproximateEdgesVectorCount(std::string_view index_name) const override {
      return transaction_.active_indices_->vector_edge_->ApproximateEdgesVectorCount(index_name);
    }

    std::optional<uint64_t> ApproximateVerticesTextCount(std::string_view index_name) const override {
      return transaction_.active_indices_->text_->ApproximateVerticesTextCount(index_name);
    }

    std::optional<uint64_t> ApproximateEdgesTextCount(std::string_view index_name) const override {
      return transaction_.active_indices_->text_edge_->ApproximateEdgesTextCount(index_name);
    }

    std::optional<storage::LabelIndexStats> GetIndexStats(const storage::LabelId &label) const override {
      return static_cast<InMemoryLabelIndex *>(storage_->indices_.label_index_.get())->GetIndexStats(label);
    }

    auto GetIndexStats(const storage::LabelId &label, std::span<storage::PropertyPath const> properties) const
        -> std::optional<storage::LabelPropertyIndexStats> override {
      return static_cast<InMemoryLabelPropertyIndex *>(storage_->indices_.label_property_index_.get())
          ->GetIndexStats(std::pair(label, properties));
    }

    void SetIndexStats(const storage::LabelId &label, const LabelIndexStats &stats) override;

    void SetIndexStats(const storage::LabelId &label, std::span<storage::PropertyPath const> properties,
                       const LabelPropertyIndexStats &stats) override;

    std::vector<std::pair<LabelId, std::vector<PropertyPath>>> DeleteLabelPropertyIndexStats(
        const storage::LabelId &label) override;

    bool DeleteLabelIndexStats(const storage::LabelId &label) override;

    Result<std::optional<std::pair<std::vector<VertexAccessor>, std::vector<EdgeAccessor>>>> DetachDelete(
        std::vector<VertexAccessor *> nodes, std::vector<EdgeAccessor *> edges, bool detach) override;

    /// @throw std::bad_alloc
    Result<EdgeAccessor> CreateEdge(VertexAccessor *from, VertexAccessor *to, EdgeTypeId edge_type) override;

    std::optional<EdgeAccessor> FindEdge(Gid gid, View view, EdgeTypeId edge_type, VertexAccessor *from_vertex,
                                         VertexAccessor *to_vertex) override;

    bool LabelIndexReady(LabelId label) const override {
#ifdef MG_ENTERPRISE
      return transaction_.is_historical_
                 ? transaction_.active_indices_->label_->IndexVisibleAt(label, transaction_.start_timestamp)
                 : transaction_.active_indices_->label_->IndexReady(label);
#else
      return transaction_.active_indices_->label_->IndexReady(label);
#endif
    }

    bool LabelPropertyIndexExists(LabelId label, std::span<PropertyPath const> properties) const override {
      return transaction_.active_indices_->label_properties_->IndexExists(label, properties);
    }

    bool LabelPropertyIndexReady(LabelId label, std::span<PropertyPath const> properties) const override {
#ifdef MG_ENTERPRISE
      return transaction_.is_historical_
                 ? transaction_.active_indices_->label_properties_->IndexVisibleAt(
                       label, properties, IndexOrder::ASC, transaction_.start_timestamp) ||
                       transaction_.active_indices_->label_properties_->IndexVisibleAt(
                           label, properties, IndexOrder::DESC, transaction_.start_timestamp)
                 : transaction_.active_indices_->label_properties_->IndexReady(label, properties);
#else
      return transaction_.active_indices_->label_properties_->IndexReady(label, properties);
#endif
    }

#ifdef MG_ENTERPRISE
    bool HistoricalLabelPropertyIndexReady(LabelId label, std::span<PropertyPath const> properties,
                                           IndexOrder order) const override {
      return transaction_.active_indices_->label_properties_->IndexVisibleAt(
          label, properties, order, transaction_.start_timestamp);
    }
#endif

    bool EdgeTypeIndexReady(EdgeTypeId edge_type) const override {
#ifdef MG_ENTERPRISE
      return transaction_.is_historical_
                 ? transaction_.active_indices_->edge_type_->IndexVisibleAt(edge_type, transaction_.start_timestamp)
                 : transaction_.active_indices_->edge_type_->IndexReady(edge_type);
#else
      return transaction_.active_indices_->edge_type_->IndexReady(edge_type);
#endif
    }

    bool EdgeTypePropertyIndexReady(EdgeTypeId edge_type, PropertyId property) const override {
#ifdef MG_ENTERPRISE
      return transaction_.is_historical_
                 ? transaction_.active_indices_->edge_type_properties_->IndexVisibleAt(
                       edge_type, property, transaction_.start_timestamp)
                 : transaction_.active_indices_->edge_type_properties_->IndexReady(edge_type, property);
#else
      return transaction_.active_indices_->edge_type_properties_->IndexReady(edge_type, property);
#endif
    }

    bool EdgePropertyIndexExists(PropertyId property) const override {
      return transaction_.active_indices_->edge_property_->IndexExists(property);
    }

    bool EdgePropertyIndexReady(PropertyId property) const override {
#ifdef MG_ENTERPRISE
      return transaction_.is_historical_
                 ? transaction_.active_indices_->edge_property_->IndexVisibleAt(property, transaction_.start_timestamp)
                 : transaction_.active_indices_->edge_property_->IndexReady(property);
#else
      return transaction_.active_indices_->edge_property_->IndexReady(property);
#endif
    }

    bool VertexPropertyIndexExists(PropertyId property) const override {
      return transaction_.active_indices_->vertex_property_->IndexExists(property);
    }

    bool VertexPropertyIndexReady(PropertyId property) const override {
#ifdef MG_ENTERPRISE
      return transaction_.is_historical_ ? transaction_.active_indices_->vertex_property_->IndexVisibleAt(
                                               property, transaction_.start_timestamp)
                                         : transaction_.active_indices_->vertex_property_->IndexReady(property);
#else
      return transaction_.active_indices_->vertex_property_->IndexReady(property);
#endif
    }

    bool PointIndexExists(LabelId label, PropertyId property) const override;

    IndicesInfo ListAllIndices() const override;

    ConstraintsInfo ListAllConstraints() const override;

    void DropAllIndexes() override;

    void DropAllConstraints() override;

    // Represents the 1st phase of 2PC protocol.
    // If there is only a single MG instance, this method serves as commit method. The method itself calls
    // finalize commit method which will bump ldt, update commit ts etc.
    // @throw std::bad_alloc
    // NOLINTNEXTLINE(google-default-arguments)
    std::expected<void, StorageManipulationError> PrepareForCommitPhase(CommitArgs commit_args) override;

    std::expected<void, StorageManipulationError> PeriodicCommit(CommitArgs commit_args,
                                                                 std::function<void()> const &after_commit) override;

    // `on_progress` is reported per delta undone. An interrupted 2PC leaves a transaction whose abort is
    // O(deltas), and on a replica that runs inside an RPC handler whose peer is timing it.
    void AbortAndResetCommitTs(ProgressCallback const &on_progress = {});

    // Queues this transaction's schema diff for deferred processing. Allocates, so it can throw.
    void QueueSchemaUpdate(uint64_t durability_commit_timestamp);

    // Flips the WAL commit-status flag from pending to committed, which only 2PC writes. Must run before
    // FinalizeWalFile seals the file, so the flag byte lands in the sealed segment. Seeks and flushes the
    // shared WAL encoder, so the caller must hold whichever lock serialises wal_file_ access: engine_lock_,
    // or commit_mutex_ when narrowing.
    void FinalizeWalCommitStatus();

    // Makes the transaction's writes visible. The caller must hold engine_lock_ for the whole body, and
    // passes its guard to say so: CheckForFastDiscardOfDeltas reads transaction_id_, which a BEGIN races.
    // Under commit-lock-narrowing the caller must also hold commit_mutex_, so that commits publish in
    // the order they minted.
    void PublishCommit(uint64_t durability_commit_timestamp, std::unique_lock<utils::SpinLock> const &engine_guard);

    // Completes a commit, and is the second phase when the transaction runs two-phase commit. A
    // STRICT_SYNC main calls the three steps separately instead, to hold the publish back until the
    // replicas have finalized.
    // NOTE: If there is a single instance, PrepareForCommitPhase will call this method, you shouldn't call this method
    // independently of PrepareForCommitPhase.
    void FinalizeCommitPhase(uint64_t durability_commit_timestamp,
                             std::unique_lock<utils::SpinLock> const &engine_guard);

    /// @throw std::bad_alloc
    void Abort() override;

    // Same as Abort(), reporting progress per delta undone. Non-virtual so the Accessor interface, and every
    // caller that aborts without a peer waiting on it, stays unchanged.
    void Abort(ProgressCallback const &on_progress);

    void FinalizeTransaction() override;

    // Bring base class convenience overloads into scope (they provide default neverCancel)
    using Storage::Accessor::CreateExistenceConstraint;
    using Storage::Accessor::CreateGlobalEdgeIndex;
    using Storage::Accessor::CreateGlobalVertexIndex;
    using Storage::Accessor::CreateIndex;
    using Storage::Accessor::CreatePointIndex;
    using Storage::Accessor::CreateTypeConstraint;
    using Storage::Accessor::CreateUniqueConstraint;
    using Storage::Accessor::CreateVectorEdgeIndex;
    using Storage::Accessor::CreateVectorIndex;
    using Storage::Accessor::DropVectorIndex;

    /// Create an index.
    /// Returns void if the index has been created.
    /// Returns `StorageIndexDefinitionError` if an error occures. Error can be:
    /// * `IndexDefinitionError`: the index already exists.
    /// @throw std::bad_alloc
    std::expected<void, StorageIndexDefinitionError> CreateIndex(LabelId label,
                                                                 CheckCancelFunction cancel_check) override;

    /// Create an index.
    /// Returns void if the index has been created.
    /// Returns `StorageIndexDefinitionError` if an error occures. Error can be:
    /// * `IndexDefinitionError`: the index already exists.
    /// @throw std::bad_alloc
    std::expected<void, StorageIndexDefinitionError> CreateIndex(LabelId label, PropertiesPaths properties,
                                                                 IndexOrder order,
                                                                 CheckCancelFunction cancel_check) override;

    /// Create an index.
    /// Returns void if the index has been created.
    /// Returns `StorageIndexDefinitionError` if an error occures. Error can be:
    /// * `IndexDefinitionError`: the index already exists.
    /// @throw std::bad_alloc
    std::expected<void, StorageIndexDefinitionError> CreateIndex(EdgeTypeId edge_type,
                                                                 CheckCancelFunction cancel_check) override;

    /// Create an index.
    /// Returns void if the index has been created.
    /// Returns `StorageIndexDefinitionError` if an error occures. Error can be:
    /// * `IndexDefinitionError`: the index already exists.
    /// @throw std::bad_alloc
    std::expected<void, StorageIndexDefinitionError> CreateIndex(EdgeTypeId edge_type, PropertyId property,
                                                                 CheckCancelFunction cancel_check) override;

    /// Create an index.
    /// Returns void if the index has been created.
    /// Returns `StorageIndexDefinitionError` if an error occures. Error can be:
    /// * `IndexDefinitionError`: the index already exists.
    /// @throw std::bad_alloc
    std::expected<void, StorageIndexDefinitionError> CreateGlobalEdgeIndex(PropertyId property,
                                                                           CheckCancelFunction cancel_check) override;

    std::expected<void, StorageIndexDefinitionError> CreateGlobalVertexIndex(PropertyId property,
                                                                             CheckCancelFunction cancel_check) override;

    /// Drop an existing index.
    /// Returns void if the index has been dropped.
    /// Returns `StorageIndexDefinitionError` if an error occures. Error can be:
    /// * `IndexDefinitionError`: the index does not exist and `absent` is AbsentIndex::kFails.
    std::expected<void, StorageIndexDefinitionError> DropIndex(LabelId label,
                                                               AbsentIndex absent = AbsentIndex::kFails) override;

    /// Drop an existing index.
    /// Returns void if the index has been dropped.
    /// Returns `StorageIndexDefinitionError` if an error occures. Error can be:
    /// * `IndexDefinitionError`: the index does not exist and `absent` is AbsentIndex::kFails.
    std::expected<void, StorageIndexDefinitionError> DropIndex(LabelId label,
                                                               std::vector<storage::PropertyPath> &&properties,
                                                               std::optional<IndexOrder> order = std::nullopt,
                                                               AbsentIndex absent = AbsentIndex::kFails) override;

    /// Drop an existing index.
    /// Returns void if the index has been dropped.
    /// Returns `StorageIndexDefinitionError` if an error occures. Error can be:
    /// * `IndexDefinitionError`: the index does not exist and `absent` is AbsentIndex::kFails.
    std::expected<void, StorageIndexDefinitionError> DropIndex(EdgeTypeId edge_type,
                                                               AbsentIndex absent = AbsentIndex::kFails) override;

    /// Drop an existing index.
    /// Returns void if the index has been dropped.
    /// Returns `StorageIndexDefinitionError` if an error occures. Error can be:
    /// * `IndexDefinitionError`: the index does not exist and `absent` is AbsentIndex::kFails.
    std::expected<void, StorageIndexDefinitionError> DropIndex(EdgeTypeId edge_type, PropertyId property,
                                                               AbsentIndex absent = AbsentIndex::kFails) override;

    /// Drop an existing index.
    /// Returns void if the index has been dropped.
    /// Returns `StorageIndexDefinitionError` if an error occures. Error can be:
    /// * `IndexDefinitionError`: the index does not exist and `absent` is AbsentIndex::kFails.
    std::expected<void, StorageIndexDefinitionError> DropGlobalEdgeIndex(
        PropertyId property, AbsentIndex absent = AbsentIndex::kFails) override;

    std::expected<void, StorageIndexDefinitionError> DropGlobalVertexIndex(
        PropertyId property, AbsentIndex absent = AbsentIndex::kFails) override;

    std::expected<void, StorageIndexDefinitionError> CreatePointIndex(storage::LabelId label,
                                                                      storage::PropertyId property,
                                                                      ProgressCallback const &on_progress) override;

    std::expected<void, StorageIndexDefinitionError> DropPointIndex(storage::LabelId label,
                                                                    storage::PropertyId property) override;

    std::expected<void, StorageIndexDefinitionError> CreateVectorIndex(VectorIndexSpec spec,
                                                                       ProgressCallback const &on_progress) override;

    utils::small_vector<uint64_t> GetVectorIndexIdsForVertex(Vertex *vertex, PropertyId property) override;

    utils::small_vector<float> GetVectorFromVectorIndex(Vertex *vertex, std::string_view index_name) const override;
    std::expected<void, StorageIndexDefinitionError> DropVectorIndex(std::string_view index_name,
                                                                     ProgressCallback const &on_progress) override;

    std::expected<void, StorageIndexDefinitionError> CreateVectorEdgeIndex(
        VectorEdgeIndexSpec spec, ProgressCallback const &on_progress) override;

    /// Returns void if the existence constraint has been created.
    /// Returns `StorageExistenceConstraintDefinitionError` if an error occures. Error can be:
    /// * `ConstraintViolation`: there is already a vertex existing that would break this new constraint.
    /// * `ConstraintDefinitionError`: the constraint already exists.
    /// @throw std::bad_alloc
    /// @throw std::length_error
    std::expected<void, StorageExistenceConstraintDefinitionError> CreateExistenceConstraint(
        LabelId label, PropertyId property, CheckCancelFunction cancel_check) override;

    /// Drop an existing existence constraint.
    /// Returns void if the existence constraint has been dropped.
    /// Returns `StorageExistenceConstraintDroppingError` if an error occures. Error can be:
    /// * `ConstraintDefinitionError`: the constraint did not exists.
    std::expected<void, StorageExistenceConstraintDroppingError> DropExistenceConstraint(LabelId label,
                                                                                         PropertyId property) override;

    /// Create an unique constraint.
    /// Returns `StorageUniqueConstraintDefinitionError` if an error occures. Error can be:
    /// * `ConstraintViolation`: there are already vertices violating the constraint.
    /// Returns `UniqueConstraints::CreationStatus` otherwise. Value can be:
    /// * `SUCCESS` if the constraint was successfully created,
    /// * `ALREADY_EXISTS` if the constraint already existed,
    /// * `EMPTY_PROPERTIES` if the property set is empty, or
    /// * `PROPERTIES_SIZE_LIMIT_EXCEEDED` if the property set exceeds the limit of maximum number of properties.
    /// @throw std::bad_alloc
    std::expected<UniqueConstraints::CreationStatus, StorageUniqueConstraintDefinitionError> CreateUniqueConstraint(
        LabelId label, const std::set<PropertyId> &properties, CheckCancelFunction cancel_check) override;

    /// Removes an existing unique constraint.
    /// Returns `StorageUniqueConstraintDroppingError` if an error occures. Error can be:
    /// Returns `UniqueConstraints::DeletionStatus` otherwise. Value can be:
    /// * `SUCCESS` if constraint was successfully removed,
    /// * `NOT_FOUND` if the specified constraint was not found,
    /// * `EMPTY_PROPERTIES` if the property set is empty, or
    /// * `PROPERTIES_SIZE_LIMIT_EXCEEDED` if the property set exceeds the limit of maximum number of properties.
    UniqueConstraints::DeletionStatus DropUniqueConstraint(LabelId label,
                                                           const std::set<PropertyId> &properties) override;

    /// Create type constraint,
    /// Returns error result if already exists, or if constraint is already violated
    std::expected<void, StorageExistenceConstraintDefinitionError> CreateTypeConstraint(
        LabelId label, PropertyId property, TypeConstraintKind kind, CheckCancelFunction cancel_check) override;

    /// Drop type constraint,
    /// Returns error result if constraint does not exist.
    std::expected<void, StorageExistenceConstraintDroppingError> DropTypeConstraint(LabelId label, PropertyId property,
                                                                                    TypeConstraintKind kind) override;

    void DropGraph() override;

    /// View is not needed because a new rtree gets created for each transaction and it is always
    /// using the latest version
    auto PointVertices(LabelId label, PropertyId property, CoordinateReferenceSystem crs,
                       PropertyValue const &point_value, PropertyValue const &boundary_value,
                       PointDistanceCondition condition) -> PointIterable override;

    /// View is not needed because a new rtree gets created for each transaction and it is always
    /// using the latest version
    auto PointVertices(LabelId label, PropertyId property, CoordinateReferenceSystem crs,
                       PropertyValue const &bottom_left, PropertyValue const &top_right, WithinBBoxCondition condition)
        -> PointIterable override;

    std::vector<std::tuple<VertexAccessor, double, double>> VectorIndexSearchOnNodes(
        const std::string &index_name, uint64_t number_of_results, const std::vector<float> &vector) override;

    std::vector<std::tuple<EdgeAccessor, double, double>> VectorIndexSearchOnEdges(
        const std::string &index_name, uint64_t number_of_results, const std::vector<float> &vector) override;

    std::vector<VectorIndexInfo> ListAllVectorIndices() const override;

    std::vector<VectorEdgeIndexInfo> ListAllVectorEdgeIndices() const override;

#ifdef MG_ENTERPRISE
    // TTL management methods
    void StartTtl(TTLReplicationArgs repl_args = {}) override {
      ThrowIfHistorical();
      DMG_ASSERT(type() == UNIQUE, "TTL operations require unique access to the storage!");
      if (!storage_->ttl_.Config()) throw ttl::TtlException("TTL not configured!");
      // Only MAIN should be running the TTL worker, it does write operations which only MAIN should be doing
      if (repl_args.is_main) {
        storage_->ttl_.Resume();
      } else {
        storage_->ttl_.SetWanted(true);
      }
      transaction_.md_deltas.emplace_back(
          MetadataDelta::ttl_operation, durability::TtlOperationType::ENABLE, std::nullopt, std::nullopt, false);
    }

    void StopTtl() override {
      ThrowIfHistorical();
      DMG_ASSERT(type() == UNIQUE, "TTL operations require unique access to the storage!");
      storage_->ttl_.Pause();
      transaction_.md_deltas.emplace_back(
          MetadataDelta::ttl_operation, durability::TtlOperationType::STOP, std::nullopt, std::nullopt, false);
    }

    void ConfigureTtl(const storage::ttl::TtlInfo &ttl_info, TTLReplicationArgs repl_args = {}) override {
      ThrowIfHistorical();
      DMG_ASSERT(type() == UNIQUE, "TTL operations require unique access to the storage!");
      auto ttl_label = NameToLabel("TTL");
      auto ttl_property = NameToProperty("ttl");

      auto &ttl = storage_->ttl_;

      // If TTL is not enabled, create required indices and enable TTL
      if (!ttl.Enabled()) {
        if (repl_args.is_main) {
          // Only if MAIN, do we proactivly make indexes
          // REPLICA will recieve deltas from MAIN that will create the indexes
          if (GetPinnedStorageMode() == StorageMode::IN_MEMORY_TRANSACTIONAL) {
            // Use non-blocking async indexer
            auto *mem_storage = static_cast<InMemoryStorage *>(storage_);
            // Async index creation -> happens in separate transaction
            mem_storage->async_indexer_.Enqueue(ttl_label, std::vector<storage::PropertyPath>{{ ttl_property }});
            if (ttl_info.should_run_edge_ttl) {
              mem_storage->async_indexer_.Enqueue(ttl_property);
            }
          } else {
            // Create index with unique access in same transaction
            (void)CreateIndex(ttl_label, std::vector<storage::PropertyPath>{{ ttl_property }});
            // Create edge index if needed based on TTL configuration
            if (ttl_info.should_run_edge_ttl) {
              (void)CreateGlobalEdgeIndex(ttl_property);
            }
          }
        }
        ttl.Enable();
      }

      // Configure TTL
      if (!ttl.Running()) ttl.Configure(ttl_info.should_run_edge_ttl);
      ttl.SetInterval(ttl_info.period, ttl_info.start_time);
      transaction_.md_deltas.emplace_back(MetadataDelta::ttl_operation,
                                          durability::TtlOperationType::CONFIGURE,
                                          ttl_info.period,
                                          ttl_info.start_time,
                                          ttl_info.should_run_edge_ttl);
    }

    void DisableTtl(TTLReplicationArgs repl_args = {}) override {
      ThrowIfHistorical();
      DMG_ASSERT(type() == UNIQUE, "TTL operations require unique access to the storage!");
      auto ttl_label = NameToLabel("TTL");
      auto ttl_property = NameToProperty("ttl");
      auto &ttl = storage_->ttl_;
      if (repl_args.is_main) {
        // Only if MAIN, do we proactivly drop indexes
        // REPLICA will recieve deltas from MAIN that will drop the indexes
        // Drop indices (silently fail if index already dropped )
        (void)DropIndex(ttl_label, std::vector<storage::PropertyPath>{{ ttl_property }});
        // Check if edge TTL was enabled and drop edge index if needed (silently fail if index already dropped)
        if (ttl.Config().should_run_edge_ttl) {
          (void)DropGlobalEdgeIndex(ttl_property);
        }
      }

      ttl.Disable();

      transaction_.md_deltas.emplace_back(
          MetadataDelta::ttl_operation, durability::TtlOperationType::DISABLE, std::nullopt, std::nullopt, false);
    }

    storage::ttl::TtlInfo GetTtlConfig() const override { return storage_->ttl_.Config(); }
#endif

    void DowngradeToReadIfValid();

#ifdef MG_ENTERPRISE
    /// Finds out-edge `edge_gid` by scanning the adjacency of `from`, for versioning overlays that live in neither
    /// vertices_ nor edges_ and so are invisible to FindEdge. Returns nullopt if absent or properties_on_edges is off.
    std::optional<EdgeAccessor> FindEdgeFrom(Gid edge_gid, const VertexAccessor &from, View view);
#endif

   protected:
    // TODO Better naming
    /// @throw std::bad_alloc
    std::optional<VertexAccessor> CreateVertexEx(storage::Gid gid);
    /// @throw std::bad_alloc
    Result<EdgeAccessor> CreateEdgeEx(VertexAccessor *from, VertexAccessor *to, EdgeTypeId edge_type, storage::Gid gid);

    /// Deletes edges identified only by gid, in one DetachDelete, and returns how many were deleted.
    ///
    /// Each edge is resolved by the cheapest route this storage config allows, so a caller holding nothing but
    /// decoded WAL data never pays for the adjacency scan and accessor vector that FindEdge would build:
    ///   - properties off: no Edge object exists, the EdgeRef is the gid itself, so nothing is looked up;
    ///   - heavy edges:    the edges_ skip list is keyed by gid;
    ///   - light edges:    only adjacency can produce the Edge*, so each edge is resolved from whichever of its
    ///                     two endpoints has the shorter list, with edges picking the same vertex sharing a pass.
    /// @throw std::bad_alloc
    Result<size_t> DeleteEdgesEx(std::span<EdgeDeleteSpec const> edges);

    /// During commit, in some cases you do not need to hand over deltas to GC
    /// in those cases this method is a light weight way to unlink and discard our deltas
    void FastDiscardOfDeltas(std::unique_lock<std::mutex> gc_guard);
    void GCRapidDeltaCleanup(BatchedList<Edge *> &current_deleted_edges, BatchedList<Gid> &current_deleted_vertices,
                             IndexArming &arming);
    SalientConfig::Items config_;

    // Bookkeeping
    durability::WalTxnDataPos wal_txn_positions_;
    bool needs_wal_update_{false};
  };

  using Storage::Access;
  std::unique_ptr<Accessor> Access(StorageAccessType rw_type, std::optional<IsolationLevel> override_isolation_level,
                                   std::optional<std::chrono::milliseconds> timeout) override;
  using Storage::UniqueAccess;
  std::unique_ptr<Accessor> UniqueAccess(std::optional<IsolationLevel> override_isolation_level,
                                         std::optional<std::chrono::milliseconds> timeout) override;
  using Storage::ReadOnlyAccess;
  std::unique_ptr<Accessor> ReadOnlyAccess(std::optional<IsolationLevel> override_isolation_level,
                                           std::optional<std::chrono::milliseconds> timeout) override;

  /// Acquires an accessor in mode `rw_type` if `main_lock_` admits it right now, returning nullptr
  /// if it does not. Never blocks, never throws, and creates no transaction when it fails.
  ///
  /// Admission, not just "is it free": a waiting UNIQUE gates the shared modes, so this reports
  /// failure while one is pending even though nobody holds the lock. That yields to the waiter
  /// rather than jumping ahead of it.
  ///
  /// One probe, so it grants no priority of its own: a caller looping on this is an ordinary
  /// contender each time and can be starved by a stream of compatible holders. A caller that needs
  /// to be preferred while it retries holds a UniquePendingScope or ReadOnlyPendingScope across the
  /// whole loop.
  std::unique_ptr<Accessor> TryAccess(StorageAccessType rw_type,
                                      std::optional<IsolationLevel> override_isolation_level = {});

  void FreeMemory(utils::ResourceLockGuard main_guard, bool periodic) override;

 private:
  std::unique_ptr<Accessor> AccessOnHold(LentHold hold,
                                         std::optional<IsolationLevel> override_isolation_level) override;

 public:
#ifdef MG_ENTERPRISE
  // Pins GC at the fork point (what a BEGIN now would see: commits below it) and returns it.
  // Takes engine_lock_ (then version_fork_pin_lock_): never call with engine_lock_ held.
  uint64_t RegisterForkPin();

  // RegisterForkPin that also lowers the retention floor to `fork_ts - 1`, inside RegisterForkPin's engine_lock_
  // section; a snapshot's retention pass reads it after its transaction starts.
  uint64_t RegisterBranchForkPin();

  // Call exactly once per RegisterForkPin pin (a HistoricalAccess self-pin is owned by its accessor's ForkPin);
  // an unregistered fork_ts MG_ASSERTs.
  // Removes one instance of the multiset key, not all equal ones.
  void ReleaseForkPin(uint64_t fork_ts);

  // Min of version_fork_pins_ (kNoForkPin when empty); written under the lock so readers skip it.
  static constexpr uint64_t kNoForkPin = std::numeric_limits<uint64_t>::max();

  // Oldest live fork pin, or kNoForkPin if none; the bound GC's unlink horizon and fast-discard clamp to.
  uint64_t OldestForkPin() const;

  RetainedGidFloors retained_gid_floors() const {
    return {.vertex = retained_vertex_floor_, .edge = retained_edge_floor_};
  }

  struct ApproximateCounts {
    uint64_t vertices;
    uint64_t edges;
  };

  // What Accessor::ApproximateVertexCount and ApproximateEdgeCount return, read without a transaction.
  ApproximateCounts GetApproximateCounts() const {
    return {.vertices = vertices_.size(), .edges = edge_count_.load(std::memory_order_acquire)};
  }

  enum class HistoricalAccessError : uint8_t {
    // `fork_ts` is not a live pin: never registered, or already released.
    ForkTimestampNotPinned,
    // Only IN_MEMORY_TRANSACTIONAL keeps the MVCC history a past snapshot is rebuilt from.
    StorageModeNotTransactional,
  };

  // Read-only accessor at `fork_ts` (must be a live pin, else ForkTimestampNotPinned); self-pins it until finalize and
  // holds a commit-log id until then, so GC frees nothing the reader may still walk.
  // SNAPSHOT_ISOLATION only; writes throw WriteInHistoricalAccessorException. Label/edge/property indexes are used only
  // if committed by fork_ts; point/text/vector indexes are not used.
  // Waiting for the shared lock throws SharedAccessTimeout on expiry; no timeout blocks indefinitely.
  std::expected<std::unique_ptr<Storage::Accessor>, HistoricalAccessError> HistoricalAccess(
      uint64_t fork_ts, std::optional<std::chrono::milliseconds> timeout = std::nullopt);
#endif

  utils::FileRetainer::FileLockerAccessor::ret_type IsPathLocked();
  utils::FileRetainer::FileLockerAccessor::ret_type LockPath();
  utils::FileRetainer::FileLockerAccessor::ret_type UnlockPath();

  std::expected<std::filesystem::path, InMemoryStorage::CreateSnapshotError> CreateSnapshot(
      bool force = false, std::string_view trigger = "periodic");

  std::expected<void, InMemoryStorage::RecoverSnapshotError> RecoverSnapshot(
      std::filesystem::path uri, bool force, memgraph::replication_coordination_glue::ReplicationRole replication_role,
      std::optional<utils::S3Config> s3_config = std::nullopt);

  std::vector<SnapshotFileInfo> ShowSnapshots();

  std::optional<SnapshotFileInfo> ShowNextSnapshot();

  SnapshotProgressView GetSnapshotProgress() const {
    return {.phase = snapshot_progress_.phase.load(std::memory_order_acquire),
            .items_done = snapshot_progress_.items_done.load(std::memory_order_acquire),
            .items_total = snapshot_progress_.items_total.load(std::memory_order_acquire),
            .start_time_us = snapshot_progress_.start_time_us.load(std::memory_order_acquire),
            .start_steady_ms = snapshot_progress_.start_steady_ms.load(std::memory_order_acquire)};
  }

  // Coherent read: nullopt unless a snapshot is running. Checks the flag after
  // reading the fields so a snapshot ending mid-read reads as not-running, never
  // a torn row.
  std::optional<SnapshotProgressView> TryGetSnapshotProgress() const {
    SnapshotProgressView progress = GetSnapshotProgress();
    if (!snapshot_running_.load(std::memory_order_acquire)) return std::nullopt;
    return progress;
  }

  std::optional<GcRunInfoView> TryGetGcRunInfo() const { return gc_progress_.TryGetRunInfo(); }

  void CreateSnapshotHandler(
      std::function<std::expected<void, InMemoryStorage::CreateSnapshotError>(std::string_view)> cb);

  // The schedule in effect can change while the storage is built, after its configuration was copied.
  void RefreshSnapshotSchedule();

  Transaction CreateTransaction(IsolationLevel isolation_level, StorageMode storage_mode) override;

#ifdef MG_ENTERPRISE
 private:
  // Only called via `build_transaction`, i.e. with the accessor's `guard_` already held.
  Transaction CreateHistoricalTransaction(uint64_t fork_ts);

 public:
  // `under_unique_access` runs once the UNIQUE hold is taken, before anything changes; it may throw to refuse.
  void SetStorageMode(StorageMode storage_mode, const std::function<void()> &under_unique_access = {});
#else
  void SetStorageMode(StorageMode storage_mode);
#endif

  const durability::Recovery &GetRecovery() const noexcept { return recovery_; }

  auto GetAsyncIndexer() -> AsyncIndexer & { return async_indexer_; }

  bool IsAsyncIndexerIdle() const override { return async_indexer_.IsIdle(); }

  bool HasAsyncIndexerStopped() const override { return async_indexer_.HasThreadStopped(); }

  void StopAllBackgroundTasks() override {
    async_indexer_.Shutdown();
    Storage::StopAllBackgroundTasks();
  }

  std::unordered_map<LabelId, uint64_t> GetLabelCounts() const override {
    auto locked = label_counts_.Lock();
    return std::unordered_map<LabelId, uint64_t>(locked->begin(), locked->end());
  }

  void UpdateLabelCount(LabelId label, int64_t change) override;

  // Wipe all storage state. Caller must hold main_lock_ exclusively.
  // Tearing down a large vertex/edge set takes minutes and reports nothing on its own, so `on_progress` lets a caller
  // that owes liveness to somebody else (an RPC handler under a peer timeout) observe that this is still advancing.
  void Clear(std::function<void()> const &on_progress = {});

  // How many objects the stores still hold, including ones already deleted but not yet collected.
  // Lets a test see when an object actually leaves storage, as opposed to when it stops being
  // visible to queries.
  [[nodiscard]] uint64_t EdgeStoreSize() const { return edges_.size(); }

  [[nodiscard]] uint64_t VertexStoreSize() const { return vertices_.size(); }

#ifdef MG_ENTERPRISE
  /// Whether an edge object with this gid is stored, one deleted but not yet collected included. Heavy edges only.
  [[nodiscard]] bool HoldsEdgeObject(Gid gid) const { return edges_.access().contains(gid); }

  /// Files left out of the recovered state by `HistoryBounds::recover_only_to_floor`. Moves them out: the
  /// second call, and any call without a bound, returns nullopt.
  [[nodiscard]] std::optional<durability::RecoveryTail> TakeRecoveryTail() { return std::exchange(recovery_tail_, {}); }
#endif

#ifdef MG_ENTERPRISE
  /// While alive, no snapshot runs: new periodic ticks are paused and an in-flight snapshot is asked to abort and
  /// waited out (unbounded), since holding `snapshot_lock_` also blocks any that is about to start. A snapshot taken
  /// mid-replay would capture a half-replayed state. Restores the runner to the state it had at construction (it may
  /// already be paused, e.g. analytical mode, and Scheduler's pause is a flag, not a counter, so this is not nestable).
  class PauseSnapshotsScope {
   public:
    explicit PauseSnapshotsScope(InMemoryStorage &storage)
        : storage_{storage}, was_paused_{storage.snapshot_runner_.IsPaused()} {
      storage_.snapshot_runner_.Pause();
      snapshot_guard_ = std::unique_lock{storage_.snapshot_lock_, std::try_to_lock};
      if (!snapshot_guard_.owns_lock()) {
        // One-shot flag: set only on contention, or it would abort the next snapshot.
        storage_.abort_snapshot_.store(true, std::memory_order_release);
        snapshot_guard_.lock();
        // The holder may not have been a snapshot, or finished before seeing the flag; do not leak it past the scope.
        storage_.abort_snapshot_.store(false, std::memory_order_release);
      }
    }

    ~PauseSnapshotsScope() {
      snapshot_guard_.unlock();
      if (!was_paused_) storage_.snapshot_runner_.Resume();
    }

    PauseSnapshotsScope(PauseSnapshotsScope const &) = delete;
    PauseSnapshotsScope &operator=(PauseSnapshotsScope const &) = delete;
    PauseSnapshotsScope(PauseSnapshotsScope &&) = delete;
    PauseSnapshotsScope &operator=(PauseSnapshotsScope &&) = delete;

   private:
    InMemoryStorage &storage_;
    std::unique_lock<utils::ResourceLock> snapshot_guard_;
    bool was_paused_;
  };

  /// Moves the transaction clock to at least max(last durable timestamp + 1, `min_next`); replayed commits take local
  /// MVCC ids but record main's durable timestamps, so the clock can trail them. Requires no transaction in flight.
  /// Mirrors the clock move on promotion in replication_handler.cpp (MarkFinishedInRange +
  /// SetTimestampQuiescent(ldt + 1)).
  void BumpClockPastDurable(uint64_t min_next = 0);

  /// Continues the WAL file numbering at `seq_num`, as main's recovery does after the last file it read. Only for a
  /// storage that replays existing WAL files itself (versioning branch recovery) before anything commits or reads it,
  /// so it takes no lock.
  void SetNextWalSeqNum(uint64_t seq_num);
#endif

  // The highest fully-published commit timestamp; under the experiment this is what a snapshot
  // isolation reader freezes as its own boundary at BEGIN.
  [[nodiscard]] uint64_t LastCommittedMvccTimestamp() const {
    return last_committed_mvcc_ts_.load(std::memory_order_acquire);
  }

  // Engaged only under commit-lock-narrowing. Lock order: see Storage::commit_mutex_ (before engine_lock_).
  [[nodiscard]] std::optional<std::unique_lock<std::mutex>> LockCommitMutexIfNarrowing() const {
    if (!config_.experimental_commit_lock_narrowing) return std::nullopt;
    return std::unique_lock{commit_mutex_};
  }

  // Applies one transaction's deltas read from `decoder` (a replication stream or a WAL file, see
  // WalApplyOptions::mode). The count of consumed deltas also includes skipped (already applied) ones.
  // Returns nullopt if applying a delta failed.
  std::optional<SingleTxnDeltasProcessingResult> ApplyWalTransaction(durability::BaseDecoder *decoder, uint64_t version,
                                                                     const WalApplyOptions &options);

 private:
  /// @throw std::system_error
  /// @throw std::bad_alloc
  void CollectGarbage(utils::ResourceLockGuard main_guard, bool periodic);

  // Single-threaded recovery/Clear only: keeps the read-snapshot watermark (everything below
  // timestamp_ is published) in step with timestamp_.
  void SetTimestampQuiescent(uint64_t next_timestamp);

  // Objects leave storage only through these, and only from a collection pass. An index entry
  // holds a raw pointer that nothing keeps alive, so an object may be retired only once that same
  // pass has removed every index entry naming it.
  template <std::ranges::input_range TRange>
    requires std::same_as<std::ranges::range_value_t<TRange>, Gid>
  void RetireVertices(TRange &&gids) {
    auto acc = vertices_.access();
    for (auto const gid : gids) {
      MG_ASSERT(acc.remove(gid), "Invalid database state!");
    }
  }

  template <std::ranges::input_range TRange>
    requires std::same_as<std::ranges::range_value_t<TRange>, Gid>
  void RetireEdges(TRange &&gids) {
    auto acc = edges_.access();
    for (auto const gid : gids) {
      MG_ASSERT(acc.remove(gid), "Invalid database state!");
    }
  }

  // Light edges are not skip-list nodes, so retiring one hands it to the graveyard drain. The
  // epoch is read here, as the retirement happens: it is what orders a reader that opened earlier
  // ahead of the drain that frees these.
  void RetireLightEdges(BatchedList<Edge *> &&edges) {
    auto const guard_epoch = light_edge_iterable_tracker_.CurrentEpoch();
    // The move is constant time however many edges are being retired, so the lock is held briefly.
    light_edge_graveyard_.WithLock([&](auto &graveyard) { graveyard.emplace_back(guard_epoch, std::move(edges)); });
  }

  bool InitializeWalFile(std::string_view epoch_id);
  void FinalizeWalFile();

  // Archives every durability file superseded by `keep_snapshot` into a `.old` sub-directory of its own
  // directory, or deletes it when --storage-backup-dir-enabled=false. Leaves `keep_snapshot` as the only
  // snapshot and the WAL directory empty. Returns whether the WAL directory really did end up empty:
  // restarting the WAL sequence numbering is only safe once no pre-existing file can collide with it.
  bool ArchiveSupersededDurabilityFiles(std::filesystem::path const &keep_snapshot);

  StorageInfo GetBaseInfo() override;
  StorageInfo GetInfo() override;

  uint64_t GetCommitTimestamp();

  void PrepareForNewEpoch() override;

  EdgeInfo FindEdge(Gid edge_gid);

  EdgeInfo FindEdge(Gid edge_gid, Gid from_vertex_gid);

  // Light-edge find helpers (gated by salient.items.storage_light_edge). The
  // heavy path remains FindHeavyEdge (== prior FindEdge(Gid) body).
  EdgeInfo FindLightEdgeFromMetadata(Gid edge_gid);
  EdgeInfo FindLightEdgeByScan(Gid edge_gid);
  EdgeInfo FindHeavyEdge(Gid edge_gid);

  // Light-edge teardown (frees pool-allocated Edge* still live in vertex
  // adjacency). Gated at every call site by salient.items.storage_light_edge.
  // noexcept: body only calls LightEdgePool::Destroy (noexcept), SpinLock acquire
  // (noexcept via MG_ASSERT), std::list::swap (noexcept), and clear(); the
  // vertices_.access() ctor calls SkipList::gc_.AllocateId() which is a plain
  // atomic fetch_add — no heap allocation, no throw.
  void ClearLightEdges(std::function<void()> const &on_progress = {}) noexcept;
  // Free deleted light Edge* referenced ONLY by un-GC'd RECREATE_OBJECT deltas in
  // committed_transactions_/waiting_gc_deltas_ at teardown (GC never unlinked them
  // because an older txn was active at delete time). noexcept: the walk only reads
  // lock-free delta prev pointers and calls the noexcept LightEdgePool::Destroy; no
  // allocation. Disjoint from adjacency/deleted_edges_/graveyard by construction,
  // so each edge is freed exactly once. Gated by the caller on
  // salient.items.storage_light_edge.
  void HarvestDeltaChainOnlyLightEdges() noexcept;
  // Drain the light-edge graveyard: free each queued deleted Edge* once its
  // guard_epoch watermark confirms every reader that existed before the delete has
  // released its epoch. Called from FreeMemory after edges_.run_gc(); early-returns
  // when the storage_light_edge flag is off.
  void DrainLightEdgeGraveyard();

  // Database-owned arena pool for per-thread arena management.
  // Database must outlive Storage; Database member declaration order guarantees that.
  memgraph::memory::ArenaPool *db_arena_{nullptr};

  // Main object storage — DbAwareAllocator routes node allocations through the
  // current DB TLS scope, while long-lived DB work establishes that scope at
  // the appropriate execution boundary.
  utils::SkipListDb<Vertex> vertices_;

  // Graveyard for deleted light edges. Deleted light Edge* are pushed here ONLY
  // at CollectGarbage time (after metadata + vector-index entries are already
  // removed). The commit (FastDiscard) and abort light arms route deleted Edge*
  // through deleted_edges_ so the guard_epoch watermark is snapped only after all
  // concurrent readers are ordered; the drain then frees each entry once its
  // guard_epoch confirms every pre-existing reader has released its epoch.
  struct LightEdgeGraveyardEntry {
    uint64_t guard_epoch{0};
    // Moved in under the light_edge_graveyard_ lock, so the transfer must not be an O(batch) copy.
    BatchedList<Edge *> edges;
  };

  // Returns a pin that keeps edge-index iterables' underlying Edge memory alive
  // for the lifetime of the iterable. Heavy mode pins the edges_ skip-list
  // ConstAccessor (the first alternative of the EdgePin variant). Light mode
  // acquires an epoch from light_edge_iterable_tracker_ so the graveyard drain
  // can determine when it is safe to free deleted Edge objects.
  [[nodiscard]] EdgePin MakeEdgePin() const {
    if (config_.salient.items.storage_light_edge) [[unlikely]] {
      return LightEdgeIterableGuard{&light_edge_iterable_tracker_};
    }
    return edges_.access();
  }

  // Keeps vertices_ objects alive for the accessor's lifetime. Vertices are always
  // heavy, so (unlike MakeEdgePin) there is no light-mode variant.
  [[nodiscard]] auto MakeVertexPin() const { return vertices_.access(); }

  utils::SkipListDb<Edge> edges_;
  // Present iff salient.items.enable_edges_metadata && salient.items.properties_on_edges.
  std::optional<EdgeMetadataIndex> edges_metadata_index_;

  // Epoch tracker for light-edge edge-index iterables. Readers (edge-index
  // iterables) Acquire an epoch ID via MakeEdgePin()->LightEdgeIterableGuard;
  // the graveyard drain frees a deleted light Edge* only once IsSafeToFree(guard_epoch)
  // confirms every reader that existed before the delete has Released. mutable
  // because MakeEdgePin() const calls Acquire() (mutating) on it.
  mutable utils::EpochTracker light_edge_iterable_tracker_;

  // Durability
  durability::Recovery recovery_;

  std::filesystem::path lock_file_path_;
  std::unique_ptr<utils::OutputFile> lock_file_handle_ = std::make_unique<utils::OutputFile>();

  utils::Scheduler snapshot_runner_;
  utils::ResourceLock snapshot_lock_;
  std::atomic_bool snapshot_running_{false};
  std::atomic_bool abort_snapshot_{false};
  SnapshotProgress snapshot_progress_;

  std::shared_ptr<utils::Observer<utils::SchedulerInterval>> snapshot_periodic_observer_;

  // Sequence number used to keep track of the chain of WALs.
  uint64_t wal_seq_num_{0};

  memory::ArenaAwareUniquePtr<durability::WalFile> wal_file_;
  uint64_t wal_unsynced_transactions_{0};

#ifdef MG_ENTERPRISE
  std::optional<durability::RecoveryTail> recovery_tail_;
#endif

  utils::FileRetainer file_retainer_;

  // Global locker that is used for clients file locking
  utils::FileRetainer::FileLocker global_locker_;

  // TODO: This isn't really a commit log, it doesn't even care if a
  // transaction commited or aborted. We could probably combine this with
  // `timestamp_` in a sensible unit, something like TransactionClock or
  // whatever.
  std::optional<CommitLog> commit_log_;

  utils::Scheduler gc_runner_;
  std::mutex gc_lock_;

  // GC run-state for SHOW TRANSACTIONS; see GcProgress.
  GcProgress gc_progress_;

  struct GCDeltas {
    GCDeltas(uint64_t mark_timestamp, delta_container deltas, std::unique_ptr<CommitInfo> commit_info,
             uint64_t transaction_id, PropertyWriteTargets wrote_properties_on)
        : mark_timestamp_{mark_timestamp},
          deltas_{std::move(deltas)},
          commit_info_{std::move(commit_info)},
          unlinkable_timestamp_{commit_info_ ? commit_info_->timestamp.load(std::memory_order_acquire) : 0},
          transaction_id_{transaction_id},
          wrote_properties_on_{wrote_properties_on} {}

    GCDeltas(GCDeltas &&) = default;
    GCDeltas &operator=(GCDeltas &&) = default;

    uint64_t mark_timestamp_{};                   //!< a timestamp no active transaction currently has
    delta_container deltas_;                      //!< the deltas that need cleaning
    std::unique_ptr<CommitInfo> commit_info_{};   //!< the commit info the deltas are pointing at
    uint64_t unlinkable_timestamp_{};             //!< earliest timestamp when these deltas can be safely unlinked
    uint64_t transaction_id_{};                   //!< the transaction ID that created these deltas
    PropertyWriteTargets wrote_properties_on_{};  //!< what this transaction set properties on
  };

  utils::Synchronized<std::list<GCDeltas, memory::DbAwareAllocator<GCDeltas>>, utils::SpinLock>
      committed_transactions_{};

  // Non-sequential delta chains waiting for all contributors to commit
  utils::Synchronized<std::list<GCDeltas, memory::DbAwareAllocator<GCDeltas>>, utils::SpinLock> waiting_gc_deltas_{};

  // Ownership of unlinked deltas is transferred to garbage_undo_buffers once transaction is committed/aborted
  utils::Synchronized<std::list<GCDeltas, memory::DbAwareAllocator<GCDeltas>>, utils::SpinLock> garbage_undo_buffers_{};

  // Vertices that are logically deleted but still have to be removed from
  // indices before removing them from the main storage.
  utils::Synchronized<BatchedList<Gid>, utils::SpinLock> deleted_vertices_;

  // Edges that are logically deleted and wait to be removed from the main
  // storage. A std::list (not vector) so the under-lock handover is an O(1)
  // splice: the FastDiscard/Abort critical sections must not do O(batch) work
  // while holding this SpinLock. The GC consume side runs off the lock.
  utils::Synchronized<BatchedList<Edge *>, utils::SpinLock> deleted_edges_;

#ifdef MG_ENTERPRISE
  // The ctor's retained_gid_floors, fixed before the GC thread starts. A deleted object below a floor is an overlay:
  // the collection pass unlinks its deltas but never retires it. A floor of 0 retains nothing.
  const uint64_t retained_vertex_floor_;
  const uint64_t retained_edge_floor_;
#endif

  // Deleted light edges awaiting deferred free (see DrainLightEdgeGraveyard).
  utils::Synchronized<std::list<LightEdgeGraveyardEntry, memory::DbAwareAllocator<LightEdgeGraveyardEntry>>,
                      utils::SpinLock>
      light_edge_graveyard_;

  // What writes whose deltas were discarded outside a collection cycle could have left stale in
  // the indexes, for the next cycle to act on. Has its own lock rather than using the collection
  // lock: the code publishing here happens to hold that one today, but is not required to.
  utils::Synchronized<IndexArming, utils::SpinLock> pending_index_arming_;

  // Where a collection cycle takes the above, by swapping this empty one in rather than moving,
  // so that both keep the memory they have already allocated: writers publish into the one above
  // while holding a spin lock on the commit path, and must not allocate there. Only ever touched
  // by a collection cycle, which the collection lock serializes.
  IndexArming claimed_index_arming_;

  // What the deltas a cycle unlinks say about the indexes, merged into the above once the walk
  // is done. Held here rather than built on the stack for the same reason: reset keeps the words
  // it has grown, so a cycle does not pay to grow them again. Serialized the same way.
  IndexArming cycle_index_arming_;

  // Flags to inform CollectGarbage that it needs to do the more expensive full scans
  std::atomic<bool> gc_full_scan_vertices_delete_ = false;
  std::atomic<bool> gc_full_scan_edges_delete_ = false;

  // EXPERIMENTAL (commit-lock-narrowing). A commit C mints commit_ts and publishes at end_ts = timestamp_;
  // commit_mutex_ serializes committers, so every id in (commit_ts, end_ts) began in that window (start above C,
  // snapshot below it). Only windows with such a txn are recorded (FIFO, disjoint); GC holds its horizon at commit_ts
  // while one is live. Guarded by engine_lock_ (Clear(): main_lock_ UNIQUE).
  struct CommitWindow {
    uint64_t commit_ts;
    uint64_t end_ts;
  };

  std::deque<CommitWindow> commit_windows_;

  free_mem_fn free_memory_func_;

  // Moved the create snapshot to a user defined handler so we can remove the global replication state from the storage
  std::function<void(std::string_view)> create_snapshot_handler{};

  // Snapshot digest is the minimal meta info of a snapshot
  // Used to figure out if the current snapshot should be written or not
  struct SnapshotDigest {
    memgraph::replication::ReplicationEpoch epoch_;
    memgraph::storage::EpochHistory history_;
    memgraph::utils::UUID storage_uuid_;
    uint64_t last_durable_ts_;

    friend bool operator==(SnapshotDigest const &, SnapshotDigest const &) = default;
  };

  std::optional<SnapshotDigest> last_snapshot_digest_;

  AsyncIndexer async_indexer_;

  mutable utils::Synchronized<std::unordered_map<LabelId, uint64_t, std::hash<LabelId>, std::equal_to<LabelId>,
                                                 memory::DbAwareAllocator<std::pair<const LabelId, uint64_t>>>,
                              utils::SpinLock>
      label_counts_;

  struct SchemaUpdateData {
    LocalSchemaTracking schema_diff;
    SchemaInfoPostProcess post_process;
    // Exclusive bound for deferred delta reconstruction (Transaction::SchemaReconstructionBound), captured at
    // commit so ProcessTransaction rebuilds the pre-state the committing transaction saw.
    uint64_t snapshot_bound;
    // The local mint, which is what identifies this transaction's own deltas. Not the durable
    // timestamp, for the reason GetState gives.
    uint64_t local_commit_ts;
    bool property_on_edges;

    SchemaUpdateData(LocalSchemaTracking diff, SchemaInfoPostProcess post_proc, uint64_t bound, uint64_t local_commit,
                     bool prop_on_edges)
        : schema_diff(std::move(diff)),
          post_process(std::move(post_proc)),
          snapshot_bound(bound),
          local_commit_ts(local_commit),
          property_on_edges(prop_on_edges) {}
  };

  // Keyed on the durable commit timestamp, which orders the queue on a replica as well, since a
  // replica applies transactions in its main's order.
  std::map<uint64_t, SchemaUpdateData, std::less<uint64_t>,
           memory::DbAwareAllocator<std::pair<const uint64_t, SchemaUpdateData>>>
      pending_schema_updates_;
  std::mutex schema_queue_mutex_;
  uint64_t last_processed_commit_ts_{0};

  void ProcessPendingSchemaUpdates(uint64_t up_to_commit_ts);

#ifdef MG_ENTERPRISE
  // Mints the fork timestamp (commits with ts < fork_ts are visible to the fork); caller holds engine_lock_. It
  // always consumes a timestamp (marked finished in the commit log); with narrowing the returned bound is instead the
  // published watermark + 1.
  uint64_t MintForkTsLocked();
  uint64_t RegisterForkPinImpl(bool lower_retention_floor);

  // Live fork pins (branches, historical readers) as a multiset: they may share a fork_ts. GC's unlink horizon clamps
  // to the oldest; what it unlinked is freed only once no commit-log reader, historical readers included, predates it.
  // Lock order: engine_lock_ then version_fork_pin_lock_ (see RegisterForkPin).
  utils::SpinLock version_fork_pin_lock_;
  std::multiset<uint64_t> version_fork_pins_;
  std::atomic<uint64_t> oldest_fork_pin_{kNoForkPin};
#endif
};

class ReplicationAccessor final : public InMemoryStorage::InMemoryAccessor {
 public:
  ReplicationAccessor(ReplicationAccessor &&other) = default;
  ReplicationAccessor &operator=(ReplicationAccessor &&other) = delete;

  ReplicationAccessor(ReplicationAccessor const &) = delete;
  ReplicationAccessor &operator=(ReplicationAccessor const &) = delete;
  ~ReplicationAccessor() override = default;

  /// @throw std::bad_alloc
  std::optional<VertexAccessor> CreateVertexEx(storage::Gid gid) { return InMemoryAccessor::CreateVertexEx(gid); }

  /// @throw std::bad_alloc
  Result<EdgeAccessor> CreateEdgeEx(VertexAccessor *from, VertexAccessor *to, EdgeTypeId edge_type, storage::Gid gid) {
    return InMemoryAccessor::CreateEdgeEx(from, to, edge_type, gid);
  }

  /// @throw std::bad_alloc
  Result<size_t> DeleteEdgesEx(std::span<InMemoryStorage::EdgeDeleteSpec const> edges) {
    return InMemoryAccessor::DeleteEdgesEx(edges);
  }

  auto GetCommitTimestamp() -> std::optional<uint64_t> & { return commit_timestamp_; }

  void ResetCommitTimestamp() { commit_timestamp_.reset(); }

  const Transaction &GetTransaction() const { return transaction_; }

  Transaction &GetTransaction() { return transaction_; }
};

static_assert(std::is_move_constructible_v<ReplicationAccessor>, "Replication accessor isn't move constructible");

struct SingleTxnDeltasProcessingResult {
  std::unique_ptr<ReplicationAccessor> commit_acc;
  uint64_t current_delta_idx;
  uint64_t num_txns_committed;
};

}  // namespace memgraph::storage
