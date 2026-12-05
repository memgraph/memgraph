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

#include <mutex>
#include <shared_mutex>
#include <tuple>

#include <nlohmann/json.hpp>

#include "flags/general.hpp"
#include "spdlog/spdlog.h"

#include "flags/experimental.hpp"
#include "metrics/prometheus_metrics.hpp"
#include "storage/v2/async_indexer.hpp"
#include "storage/v2/disk/name_id_mapper.hpp"
#include "storage/v2/edge_ref.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/indices/text_index_utils.hpp"
#include "storage/v2/schema_info_glue.hpp"
#include "storage/v2/storage.hpp"
#include "storage/v2/transaction.hpp"
#include "storage/v2/ttl.hpp"
#include "storage/v2/vertex.hpp"
#include "storage/v2/vertex_accessor.hpp"
#include "storage/v2/view.hpp"
#include "utils/atomic_memory_block.hpp"
#include "utils/logging.hpp"
#include "utils/memory_tracker.hpp"
#include "utils/resource_lock.hpp"
#include "utils/small_vector.hpp"
#include "utils/variant_helpers.hpp"

#include "storage/v2/exceptions.hpp"

namespace memgraph::storage {
class InMemoryStorage;

namespace {
[[noreturn]] void ThrowAccessTimeout(StorageAccessType rw_type) {
  switch (rw_type) {
    using enum StorageAccessType;
    case UNIQUE:
      throw UniqueAccessTimeout{};
    case READ_ONLY:
      throw ReadOnlyAccessTimeout{};
    case WRITE:
    case READ:
      throw SharedAccessTimeout{};
    case NO_ACCESS:
      // Unreachable: the caller maps rw_type through ToGuardType first, which rejects NO_ACCESS.
      // Present so the switch stays exhaustive and every path out of this [[noreturn]] diverges.
      LOG_FATAL("NO_ACCESS names the absence of a hold; there is nothing to time out acquiring");
  }
}

}  // namespace

utils::ResourceLockGuard AcquireGuardOrThrow(Storage *storage, StorageAccessType rw_type,
                                             std::optional<std::chrono::milliseconds> timeout) {
  utils::ResourceLockGuard guard(storage->main_lock_, ToGuardType(rw_type), std::defer_lock);
  if (!timeout) {
    guard.lock();
  } else if (!guard.try_lock_for(*timeout)) {
    ThrowAccessTimeout(rw_type);
  }
  return guard;
}

Storage::Storage(Config config, StorageMode storage_mode, PlanInvalidatorPtr invalidator,
                 metrics::DatabaseMetricHandles metric_handles, memory::ArenaPool *db_arena_pool,
                 utils::MemoryTracker *db_embedding_memory_tracker,
                 std::function<std::unique_ptr<DatabaseProtector>()> database_protector_factory)
    : name_id_mapper_(std::invoke([config, storage_mode]() -> std::unique_ptr<NameIdMapper> {
        if (storage_mode == StorageMode::ON_DISK_TRANSACTIONAL) {
          return std::make_unique<DiskNameIdMapper>(config.disk.name_id_mapper_directory,
                                                    config.disk.id_name_mapper_directory);
        }
        return std::make_unique<NameIdMapper>();
      })),
      config_(config),
      isolation_level_(config.transaction.isolation_level),
      storage_mode_(storage_mode),
      db_arena_pool_(db_arena_pool),
      metric_handles_{metric_handles},
      indices_(config, storage_mode, db_embedding_memory_tracker, metric_handles_.active_label_indices,
               metric_handles_.active_label_property_indices, metric_handles_.active_edge_type_indices,
               metric_handles_.active_edge_type_property_indices, metric_handles_.active_edge_property_indices,
               metric_handles_.active_vertex_property_indices),
      constraints_(config, storage_mode, metric_handles_),
      invalidator_{std::move(invalidator)},
      database_protector_factory_{database_protector_factory ? std::move(database_protector_factory)
                                                             : []() -> std::unique_ptr<DatabaseProtector> {
        // Default safe factory for a storage built without one (storage-level tests): a dummy protector
        // that is never null and never sealed. A dbms::Database never reaches this default: it always passes
        // its own factory, which returns nullptr until the Database is bound to a Gatekeeper.
        struct DefaultDatabaseProtector : DatabaseProtector {
          auto clone() const -> DatabaseProtectorPtr override { return std::make_unique<DefaultDatabaseProtector>(); }
          bool sealed() const override { return false; }
        };
        return std::make_unique<DefaultDatabaseProtector>();
      }} {
  spdlog::info("Created database with {} storage mode.", StorageModeToString(storage_mode));
}

std::unique_ptr<Accessor> Storage::Access(StorageAccessType rw_type) {
  return Access(rw_type, std::nullopt, std::nullopt);
}

std::unique_ptr<Accessor> Storage::UniqueAccess(std::optional<IsolationLevel> override_isolation_level) {
  return UniqueAccess(override_isolation_level, std::nullopt);
}

std::unique_ptr<Accessor> Storage::UniqueAccess() { return UniqueAccess({}, std::nullopt); }

std::unique_ptr<Accessor> Storage::ReadOnlyAccess(std::optional<IsolationLevel> override_isolation_level) {
  return ReadOnlyAccess(override_isolation_level, std::nullopt);
}

std::unique_ptr<Accessor> Storage::ReadOnlyAccess() { return ReadOnlyAccess({}, std::nullopt); }

Storage::Accessor::Accessor(Storage *storage, std::optional<IsolationLevel> override_isolation_level,
                            utils::ResourceLockGuard guard)
    : storage_(storage),
      // The hold is taken before the transaction is created, so a freshly created transaction can
      // never dangle in an active state during an exclusive operation.
      guard_(std::move(guard)),
      // Both reads are under guard_, already constructed above, so the hold pins them.
      transaction_(storage->CreateTransaction(override_isolation_level.value_or(storage->isolation_level_),
                                              storage->storage_mode_)),
      is_transaction_active_(true),
      original_access_type_(ToAccessType(guard_.type())) {
  DMG_ASSERT(guard_.owns_lock() && guard_.mutex() == std::addressof(storage_->main_lock_),
             "an accessor's guard must be a held guard on its own storage's main_lock_");
}

Storage::Accessor::Accessor(Storage *storage, std::optional<IsolationLevel> override_isolation_level, LentHold hold)
    : storage_(storage),
      // The lender still owns the hold these reads happen under; guard_ stays empty until TakeHold().
      transaction_(storage->CreateTransaction(override_isolation_level.value_or(storage->isolation_level_),
                                              storage->storage_mode_)),
      is_transaction_active_(true),
      original_access_type_(ToAccessType(hold.guard.type())) {
  DMG_ASSERT(hold.guard.owns_lock() && hold.guard.mutex() == std::addressof(storage_->main_lock_),
             "a borrower must be built on a held guard on its own storage's main_lock_");
}

void Storage::Accessor::TakeHold(LentHold hold) noexcept { guard_ = std::move(hold.guard); }

Storage::Accessor::Accessor(Accessor &&other) noexcept
    : storage_(other.storage_),
      guard_(std::move(other.guard_)),
      transaction_(std::move(other.transaction_)),
      commit_timestamp_(other.commit_timestamp_),
      is_transaction_active_(other.is_transaction_active_),
      original_access_type_(other.original_access_type_) {
  // Don't allow the other accessor to abort our transaction in destructor.
  other.is_transaction_active_ = false;
  other.commit_timestamp_.reset();
}

auto Accessor::BorrowHold(std::optional<IsolationLevel> override_isolation_level) -> BorrowedAccessor {
  DMG_ASSERT(guard_.owns_lock(), "only a held guard can be borrowed");
  auto borrower = [&] {
    // Creating the transaction takes a start timestamp before it allocates, and a throw after that leaves the
    // timestamp unfinished, which keeps garbage collection from passing it.
    utils::MemoryTracker::OutOfMemoryExceptionBlocker const oom_blocker;
    return storage_->AccessOnHold(LentHold{guard_}, override_isolation_level);
  }();
  return BorrowedAccessor{borrower.release(), ReturnHold{this}};
}

void Accessor::ReturnHold::operator()(Accessor *borrower) const {
  // Runs from a destructor, where a throw terminates, and ending the transaction allocates.
  utils::MemoryTracker::OutOfMemoryExceptionBlocker const oom_blocker;
  borrower->EndTransaction();
  lender->guard_ = borrower->ReleaseGuard();
  delete borrower;
}

IsolationLevel Storage::GetIsolationLevel() const noexcept { return isolation_level_; }

std::expected<void, Storage::SetIsolationLevelError> Storage::SetIsolationLevel(IsolationLevel isolation_level) {
  auto const main_guard = std::unique_lock{main_lock_};
  isolation_level_ = isolation_level;
  return {};
}

std::vector<EdgeTypeId> Storage::ListAllPossiblyPresentEdgeTypes() const { return stored_edge_types_.vectorize(); }

std::vector<LabelId> Storage::ListAllPossiblyPresentVertexLabels() const { return stored_node_labels_.vectorize(); }

StorageMode Storage::Accessor::GetPinnedStorageMode() const noexcept { return transaction_.storage_mode; }

bool Storage::Accessor::HasVectorIndices() const {
  return !storage_->indices_.vector_index_.Empty() || !storage_->indices_.vector_edge_index_.Empty();
}

std::optional<uint64_t> Storage::Accessor::GetStartTimestamp() const {
  if (is_transaction_active_) {
    return transaction_.original_start_timestamp;
  }
  return {};
}

utils::QueryMemoryTracker &Storage::Accessor::GetTransactionMemoryTracker() {
  return transaction_.query_memory_tracker_;
}

void Storage::Accessor::AdvanceCommand() {
  ++transaction_.command_id;
  // What the newer view answered a moment ago is what the older view answers now: both name the
  // deltas below this command, so those entries stand. Nothing can ask for the ones below it.
  transaction_.manyDeltasCache.RetireBelow(transaction_.command_id);
  transaction_.point_index_ctx_.AdvanceCommand(transaction_.point_index_change_collector_);
}

Result<std::optional<VertexAccessor>> Storage::Accessor::DeleteVertex(VertexAccessor *vertex) {
  /// NOTE: Checking whether the vertex can be deleted must be done by loading edges from disk.
  /// Loading edges is done through VertexAccessor so we do it here.
  if (transaction_.storage_mode == StorageMode::ON_DISK_TRANSACTIONAL) {
    auto out_edges_res = vertex->OutEdges(View::OLD);
    auto in_edges_res = vertex->InEdges(View::OLD);
    if (!out_edges_res && out_edges_res.error() != Error::NONEXISTENT_OBJECT) {
      return std::unexpected{out_edges_res.error()};
    }
    if (out_edges_res.has_value() && !out_edges_res->edges.empty()) {
      return std::unexpected{Error::VERTEX_HAS_EDGES};
    }
    if (!in_edges_res && in_edges_res.error() != Error::NONEXISTENT_OBJECT) {
      return std::unexpected{in_edges_res.error()};
    }
    if (in_edges_res.has_value() && !in_edges_res->edges.empty()) {
      return std::unexpected{Error::VERTEX_HAS_EDGES};
    }
  }
  auto res = DetachDelete({vertex}, {}, false);

  if (!res) {
    return std::unexpected{res.error()};
  }

  const auto &value = res.value();
  if (!value) {
    return std::optional<VertexAccessor>{};
  }

  const auto &[vertices, edges] = *value;

  MG_ASSERT(vertices.size() <= 1, "The number of deleted vertices is not less or equal to 1!");
  MG_ASSERT(edges.empty(), "Deleting a vertex without detaching should not have resulted in deleting any edges!");

  if (vertices.empty()) {
    return std::optional<VertexAccessor>{};
  }

  return std::make_optional<VertexAccessor>(vertices[0]);
}

Result<std::optional<std::pair<VertexAccessor, std::vector<EdgeAccessor>>>> Storage::Accessor::DetachDeleteVertex(
    VertexAccessor *vertex) {
  using ReturnType = std::pair<VertexAccessor, std::vector<EdgeAccessor>>;
  if (transaction_.storage_mode == StorageMode::ON_DISK_TRANSACTIONAL) {
    auto out_edges_res = vertex->OutEdges(View::OLD);
    auto in_edges_res = vertex->InEdges(View::OLD);
    if (!out_edges_res && out_edges_res.error() != Error::NONEXISTENT_OBJECT) {
      return std::unexpected{out_edges_res.error()};
    }
    if (!in_edges_res && in_edges_res.error() != Error::NONEXISTENT_OBJECT) {
      return std::unexpected{in_edges_res.error()};
    }
  }

  auto res = DetachDelete({vertex}, {}, true);

  if (!res) {
    return std::unexpected{res.error()};
  }

  auto &value = res.value();
  if (!value) {
    return std::optional<ReturnType>{};
  }

  auto &[vertices, edges] = *value;

  MG_ASSERT(vertices.size() <= 1, "The number of detach deleted vertices is not less or equal to 1!");

  return std::make_optional<ReturnType>(vertices[0], std::move(edges));
}

Result<std::optional<EdgeAccessor>> Storage::Accessor::DeleteEdge(EdgeAccessor *edge) {
  auto res = DetachDelete({}, {edge}, false);

  if (!res) {
    return std::unexpected{res.error()};
  }

  const auto &value = res.value();
  if (!value) {
    return std::optional<EdgeAccessor>{};
  }

  const auto &[vertices, edges] = *value;

  MG_ASSERT(vertices.empty(), "Deleting an edge should not have deleted a vertex!");
  MG_ASSERT(edges.size() <= 1, "Deleted edges need to be less or equal to 1!");

  if (edges.empty()) {
    return std::optional<EdgeAccessor>{};
  }

  return std::make_optional<EdgeAccessor>(edges[0]);
}

Result<std::optional<std::pair<std::vector<VertexAccessor>, std::vector<EdgeAccessor>>>>
Storage::Accessor::DetachDelete(std::vector<VertexAccessor *> nodes, std::vector<EdgeAccessor *> edges, bool detach) {
  using ReturnType = std::pair<std::vector<VertexAccessor>, std::vector<EdgeAccessor>>;
  if (transaction_.storage_mode == StorageMode::ON_DISK_TRANSACTIONAL) {
    for (const auto *vertex : nodes) {
      /// TODO: (andi) Extract into a separate function.
      auto out_edges_res = vertex->OutEdges(View::OLD);
      auto in_edges_res = vertex->InEdges(View::OLD);
      if (!out_edges_res && out_edges_res.error() != Error::NONEXISTENT_OBJECT) {
        return std::unexpected{out_edges_res.error()};
      }
      if (!in_edges_res && in_edges_res.error() != Error::NONEXISTENT_OBJECT) {
        return std::unexpected{in_edges_res.error()};
      }
    }
  }

  // Getting the schema accessor here, so we are protected from any label changes during deletion
  auto schema_acc = SchemaInfoAccessor(storage_, &transaction_);

  // 1. Gather nodes which are not deleted yet in the system
  auto maybe_nodes_to_delete = PrepareDeletableNodes(nodes);
  if (!maybe_nodes_to_delete) {
    return std::unexpected{maybe_nodes_to_delete.error()};
  }
  const auto &nodes_to_delete = *maybe_nodes_to_delete.value();

  // 2. Gather edges and corresponding node on the other end of the edge for the deletable nodes
  EdgeInfoForDeletion edge_deletion_info = PrepareDeletableEdges(nodes_to_delete, edges, detach);

  // Detach nodes which need to be deleted
  std::unordered_set<Gid> deleted_edge_ids;
  std::vector<EdgeAccessor> deleted_edges;
  if (detach) {
    auto maybe_cleared_edges = ClearEdgesOnVertices(nodes_to_delete, deleted_edge_ids, schema_acc);
    if (!maybe_cleared_edges) {
      return std::unexpected{maybe_cleared_edges.error()};
    }

    deleted_edges = *maybe_cleared_edges.value();
  }

  // Detach nodes on the other end, which don't need deletion, by passing once through their vectors
  auto maybe_remaining_edges = DetachRemainingEdges(std::move(edge_deletion_info), deleted_edge_ids, schema_acc);
  if (!maybe_remaining_edges) {
    return std::unexpected{maybe_remaining_edges.error()};
  }
  const std::vector<EdgeAccessor> remaining_edges = *maybe_remaining_edges.value();
  deleted_edges.insert(deleted_edges.end(), remaining_edges.begin(), remaining_edges.end());

  auto const maybe_deleted_vertices = TryDeleteVertices(nodes_to_delete, schema_acc);
  if (!maybe_deleted_vertices) {
    return std::unexpected{maybe_deleted_vertices.error()};
  }

  // Cleanup text indices
  for (auto *node : nodes_to_delete) {
    transaction_.active_indices_->text_->RemoveNode(node, transaction_);
  }
  if (FLAGS_storage_properties_on_edges) {
    for (const auto &edge : deleted_edges) {
      transaction_.active_indices_->text_edge_->RemoveEdge(
          edge.edge_.ptr, edge.from_vertex_, edge.to_vertex_, edge.edge_type_, transaction_);
    }
  }

  auto deleted_vertices = maybe_deleted_vertices.value();
  return std::make_optional<ReturnType>(std::move(deleted_vertices), std::move(deleted_edges));
}

Result<std::optional<std::unordered_set<Vertex *>>> Storage::Accessor::PrepareDeletableNodes(
    const std::vector<VertexAccessor *> &vertices) {
  // Some of the vertices could be already deleted in the system so we need to check
  std::unordered_set<Vertex *> nodes_to_delete{};
  for (const auto &vertex : vertices) {
    MG_ASSERT(vertex->transaction_ == &transaction_,
              "VertexAccessor must be from the same transaction as the storage "
              "accessor when deleting a vertex!");
    auto *vertex_ptr = vertex->vertex_;
    /// TODO: (andi) This is overhead for disk storage, we should not lock the vertex here
    {
      auto vertex_lock = std::unique_lock{vertex_ptr->lock};

      if (!PrepareForWrite(&transaction_, vertex_ptr)) return std::unexpected{Error::SERIALIZATION_ERROR};

      if (vertex_ptr->deleted()) {
        continue;
      }
    }

    nodes_to_delete.insert(vertex_ptr);
  }

  return std::make_optional<std::unordered_set<Vertex *>>(nodes_to_delete);
}

EdgeInfoForDeletion Storage::Accessor::PrepareDeletableEdges(const std::unordered_set<Vertex *> &vertices,
                                                             const std::vector<EdgeAccessor *> &edges,
                                                             bool detach) noexcept {
  std::unordered_map<Vertex *, size_t> partial_src_vertices;
  std::unordered_map<Vertex *, size_t> partial_dest_vertices;
  boost::unordered_flat_set<EdgeRef> src_edges;
  boost::unordered_flat_set<EdgeRef> dest_edges;

  // Counting only edges seen for the first time keeps each vertex's count exact: an edge has one vertex per
  // direction, so it is counted once for each end even when it reaches here twice.
  auto add_partial_delete = [](auto &partial_delete_vertices, auto &edges, Vertex *vertex, EdgeRef edge) {
    if (edges.insert(edge).second) ++partial_delete_vertices[vertex];
  };

  auto try_adding_partial_delete_vertices = [&vertices, &add_partial_delete](
                                                auto &partial_delete_vertices, auto &edges, auto &item) {
    // For the nodes on the other end of the edge, they might not get deleted in the system but only cut out
    // of the edge. Therefore, information is gathered in this step to account for every vertices' in and out
    // edges and what must be deleted
    const auto &[edge_type, opposing_vertex, edge] = item;
    if (!vertices.contains(opposing_vertex)) {
      add_partial_delete(partial_delete_vertices, edges, opposing_vertex, edge);
    }
  };

  // add nodes which need to be detached on the other end of the edge
  if (detach) {
    for (auto *vertex_ptr : vertices) {
      // TODO: This local/run-time objects are tracked as if they were long-lived storage objects.
      // Ideally we move away from the TLS query tracker used for query limit and have everything
      // go through the db memory trackers. That means we need to pipe in a run-time allocator here.
      utils::small_vector<EdgeTriple, memory::DbAwareAllocator<EdgeTriple>> in_edges;
      utils::small_vector<EdgeTriple, memory::DbAwareAllocator<EdgeTriple>> out_edges;

      {
        auto vertex_lock = std::shared_lock{vertex_ptr->lock};
        in_edges = vertex_ptr->in_edges;
        out_edges = vertex_ptr->out_edges;
      }

      for (auto const &item : in_edges) {
        try_adding_partial_delete_vertices(partial_src_vertices, src_edges, item);
      }
      for (auto const &item : out_edges) {
        try_adding_partial_delete_vertices(partial_dest_vertices, dest_edges, item);
      }
    }
  }

  // deleted() reads the same word as delta(), which CreateAndLinkDelta writes under the object
  // lock, so it has to be read under that lock too. One endpoint at a time: holding both would
  // need gid ordering to avoid a cycle (see FindEdges) and a self-loop case, and buys nothing.
  // The pair is not a snapshot either way, since the authoritative check is PrepareForWrite under
  // the same lock further down; this only skips work that is already pointless.
  auto const is_deleted = [](Vertex *vertex) {
    auto guard = std::shared_lock{vertex->lock};
    return vertex->deleted();
  };

  // also add edges which we want to delete from the query
  for (const auto &edge_accessor : edges) {
    if (is_deleted(edge_accessor->from_vertex_) || is_deleted(edge_accessor->to_vertex_)) {
      continue;
    }
    add_partial_delete(partial_src_vertices, src_edges, edge_accessor->from_vertex_, edge_accessor->edge_);
    add_partial_delete(partial_dest_vertices, dest_edges, edge_accessor->to_vertex_, edge_accessor->edge_);
  }

  return EdgeInfoForDeletion{.partial_src_edges = std::move(src_edges),
                             .partial_dest_edges = std::move(dest_edges),
                             .partial_src_vertices = std::move(partial_src_vertices),
                             .partial_dest_vertices = std::move(partial_dest_vertices)};
}

Result<std::optional<std::vector<EdgeAccessor>>> Storage::Accessor::ClearEdgesOnVertices(
    const std::unordered_set<Vertex *> &vertices, std::unordered_set<Gid> &deleted_edge_ids,
    std::optional<SchemaInfo::ModifyingAccessor> &schema_acc) {
  // We want to gather all edges that we delete in this step so that we can proceed with
  // further deletion
  using ReturnType = std::vector<EdgeAccessor>;
  std::vector<EdgeAccessor> deleted_edges{};

  auto clear_edges = [this, &deleted_edges, &deleted_edge_ids, &schema_acc](
                         auto *vertex_ptr,
                         auto *attached_edges_to_vertex,
                         auto deletion_delta,
                         auto reverse_vertex_order) -> Result<std::optional<ReturnType>> {
    // This has to be called before any object gets locked
    auto vertex_lock = std::unique_lock{vertex_ptr->lock};
    while (!attached_edges_to_vertex->empty()) {
      // get the information about the last edge in the vertex collection
      auto const &[edge_type, opposing_vertex, edge_ref] = *attached_edges_to_vertex->rbegin();

      /// TODO: (andi) Again here, no need to lock the edge if using on disk storage.
      std::unique_lock<utils::RWSpinLock> guard;
      if (storage_->config_.salient.items.properties_on_edges) {
        auto edge_ptr = edge_ref.ptr;
        guard = std::unique_lock{edge_ptr->lock};

        if (!PrepareForWrite(&transaction_, edge_ptr)) return std::unexpected{Error::SERIALIZATION_ERROR};
      }

      if (!PrepareForWrite(&transaction_, vertex_ptr)) return std::unexpected{Error::SERIALIZATION_ERROR};
      MG_ASSERT(!vertex_ptr->deleted(), "Invalid database state!");

      // MarkEdgeAsDeleted allocates additional memory
      // and CreateAndLinkDelta needs memory
      utils::AtomicMemoryBlock([&attached_edges_to_vertex,
                                &deleted_edge_ids,
                                &reverse_vertex_order,
                                &vertex_ptr,
                                &deleted_edges,
                                deletion_delta = deletion_delta,
                                edge_type = edge_type,
                                opposing_vertex = opposing_vertex,
                                edge_ref = edge_ref,
                                &schema_acc,
                                this]() {
        attached_edges_to_vertex->pop_back();
        if (this->storage_->config_.salient.items.properties_on_edges) {
          auto *edge_ptr = edge_ref.ptr;
          MarkEdgeAsDeleted(edge_ptr);
        }

        auto const edge_gid = storage_->config_.salient.items.properties_on_edges ? edge_ref.ptr->gid : edge_ref.gid;
        auto const [_, was_inserted] = deleted_edge_ids.insert(edge_gid);
        bool const edge_cleared_from_both_directions = !was_inserted;
        auto *from_vertex = reverse_vertex_order ? vertex_ptr : opposing_vertex;
        auto *to_vertex = reverse_vertex_order ? opposing_vertex : vertex_ptr;
        if (edge_cleared_from_both_directions) {
          deleted_edges.emplace_back(edge_ref, edge_type, from_vertex, to_vertex, storage_, &transaction_, true);
        }
        CreateAndLinkDelta(&transaction_, vertex_ptr, deletion_delta, edge_type, opposing_vertex, edge_ref);
        if (schema_acc && edge_cleared_from_both_directions) {
          // All 3 objects have been modified, no need to lock while in TRANSACTIONAL
          // ANALYTICAL is protected with the accessor. Multi-threaded deletion in UB; Labels and edge properties are
          // unique acc.
          std::visit(utils::Overloaded{[&](SchemaInfo::VertexModifyingAccessor &acc) {
                                         acc.DeleteEdge(from_vertex, to_vertex, edge_type, edge_ref);
                                       },
                                       [](auto & /* unused */) { DMG_ASSERT(false, "Using the wrong accessor"); }},
                     *schema_acc);
        }
      });
    }

    return std::make_optional<ReturnType>();
  };

  // delete the in and out edges from the nodes we want to delete
  // no need to lock here, we are just passing the pointer of the in and out edges collections
  for (auto *vertex_ptr : vertices) {
    auto maybe_error = clear_edges(vertex_ptr, &vertex_ptr->in_edges, Delta::AddInEdgeTag(), false);
    if (!maybe_error) {
      return maybe_error;
    }

    maybe_error = clear_edges(vertex_ptr, &vertex_ptr->out_edges, Delta::AddOutEdgeTag(), true);
    if (!maybe_error) {
      return maybe_error;
    }
  }

  return std::make_optional<ReturnType>(deleted_edges);
}

Result<std::optional<std::vector<EdgeAccessor>>> Storage::Accessor::DetachRemainingEdges(
    EdgeInfoForDeletion info, std::unordered_set<Gid> &partially_detached_edge_ids,
    std::optional<SchemaInfo::ModifyingAccessor> &schema_acc) {
  using ReturnType = std::vector<EdgeAccessor>;
  std::vector<EdgeAccessor> deleted_edges{};

  auto clear_edges_on_other_direction = [this, &deleted_edges, &partially_detached_edge_ids, &schema_acc](
                                            auto *vertex_ptr,
                                            size_t const edges_to_erase,
                                            auto *edges_attached_to_vertex,
                                            auto const &set_for_erasure,
                                            auto deletion_delta,
                                            auto reverse_vertex_order) -> Result<std::optional<ReturnType>> {
    auto vertex_lock = std::unique_lock{vertex_ptr->lock};

    if (!PrepareForWrite(&transaction_, vertex_ptr)) return std::unexpected{Error::SERIALIZATION_ERROR};
    MG_ASSERT(!vertex_ptr->deleted(), "Invalid database state!");

    // Move the edges to erase to the back. The scan runs from the back, where new edges are appended, and stops as
    // soon as every edge this vertex is known to lose has been found, so a recently created edge on a dense
    // vertex is found without walking the rest of its adjacency. Entries between the scan position and the erase
    // block are kept, so swapping a match into the block keeps that invariant.
    auto erase_begin = edges_attached_to_vertex->size();
    auto remaining = edges_to_erase;
    for (auto i = edges_attached_to_vertex->size(); remaining > 0 && i-- > 0;) {
      auto const &[edge_type, opposing_vertex, edge_ref] = (*edges_attached_to_vertex)[i];
      if (!set_for_erasure.contains(edge_ref)) continue;
      --erase_begin;
      std::swap((*edges_attached_to_vertex)[i], (*edges_attached_to_vertex)[erase_begin]);
      --remaining;
    }

    // Process edges one-by-one to ensure MVCC checks happen with locks held. Each edge leaves the vector in the
    // same step that creates its delta, so failing part-way (e.g. on a serialization error) leaves the vector and
    // the delta chain consistent: abort restores exactly the edges that were removed.
    while (edges_attached_to_vertex->size() > erase_begin) {
      auto const &[edge_type, opposing_vertex, edge_ref] = edges_attached_to_vertex->back();

      std::unique_lock<utils::RWSpinLock> guard;
      if (storage_->config_.salient.items.properties_on_edges) {
        auto edge_ptr = edge_ref.ptr;
        guard = std::unique_lock{edge_ptr->lock};
        if (!PrepareForWrite(&transaction_, edge_ptr)) return std::unexpected{Error::SERIALIZATION_ERROR};
      }

      utils::AtomicMemoryBlock([&, edge_type = edge_type, opposing_vertex = opposing_vertex, edge_ref = edge_ref]() {
        edges_attached_to_vertex->pop_back();
        if (storage_->config_.salient.items.properties_on_edges) {
          auto edge_ptr = edge_ref.ptr;
          // this can happen only if we marked edges for deletion with no nodes,
          // so the method detaching nodes will not do anything
          MarkEdgeAsDeleted(edge_ptr);
        }

        CreateAndLinkDelta(&transaction_, vertex_ptr, deletion_delta, edge_type, opposing_vertex, edge_ref);

        auto const edge_gid = storage_->config_.salient.items.properties_on_edges ? edge_ref.ptr->gid : edge_ref.gid;
        auto const [_, was_inserted] = partially_detached_edge_ids.insert(edge_gid);
        bool const edge_cleared_from_both_directions = !was_inserted;
        auto *from_vertex = reverse_vertex_order ? opposing_vertex : vertex_ptr;
        auto *to_vertex = reverse_vertex_order ? vertex_ptr : opposing_vertex;
        if (edge_cleared_from_both_directions) {
          deleted_edges.emplace_back(edge_ref, edge_type, from_vertex, to_vertex, storage_, &transaction_, true);
        }

        // This will get called from both ends; execute only if possible to lock
        if (schema_acc && edge_cleared_from_both_directions) {
          // All 3 objects have been modified, no need to lock while in TRANSACTIONAL
          // Analytical is protected with the accessor. Multi-threaded deletion in UB.
          std::visit(utils::Overloaded{[&](SchemaInfo::VertexModifyingAccessor &acc) {
                                         acc.DeleteEdge(from_vertex, to_vertex, edge_type, edge_ref);
                                       },
                                       [](auto & /* unused */) { DMG_ASSERT(false, "Using the wrong accessor"); }},
                     *schema_acc);
        }
      });
    }

    return std::make_optional<ReturnType>();
  };

  // remove edges from vertex collections which we aggregated for just detaching
  for (auto const &[vertex_ptr, edges_to_erase] : info.partial_src_vertices) {
    auto maybe_error = clear_edges_on_other_direction(
        vertex_ptr, edges_to_erase, &vertex_ptr->out_edges, info.partial_src_edges, Delta::AddOutEdgeTag(), false);
    if (!maybe_error) {
      return maybe_error;
    }
  }
  for (auto const &[vertex_ptr, edges_to_erase] : info.partial_dest_vertices) {
    auto maybe_error = clear_edges_on_other_direction(
        vertex_ptr, edges_to_erase, &vertex_ptr->in_edges, info.partial_dest_edges, Delta::AddInEdgeTag(), true);
    if (!maybe_error) {
      return maybe_error;
    }
  }

  return std::make_optional<ReturnType>(deleted_edges);
}

Result<std::vector<VertexAccessor>> Storage::Accessor::TryDeleteVertices(
    const std::unordered_set<Vertex *> &vertices, std::optional<SchemaInfo::ModifyingAccessor> &schema_acc) {
  std::vector<VertexAccessor> deleted_vertices;
  deleted_vertices.reserve(vertices.size());

  for (auto *vertex_ptr : vertices) {
    auto vertex_lock = std::unique_lock{vertex_ptr->lock};

    if (!PrepareForWrite(&transaction_, vertex_ptr)) return std::unexpected{Error::SERIALIZATION_ERROR};

    MG_ASSERT(!vertex_ptr->deleted(), "Invalid database state!");

    if (!vertex_ptr->in_edges.empty() || !vertex_ptr->out_edges.empty()) {
      return std::unexpected{Error::VERTEX_HAS_EDGES};
    }

    CreateAndLinkDelta(&transaction_, vertex_ptr, Delta::RecreateObjectTag());
    if (schema_acc) {
      std::visit(utils::Overloaded{[&](SchemaInfo::VertexModifyingAccessor &acc) { acc.DeleteVertex(vertex_ptr); },
                                   [](auto & /* unused */) { DMG_ASSERT(false, "Using the wrong accessor"); }},
                 *schema_acc);
    }

    vertex_ptr->SetDeleted(true);
    transaction_.UpdateOnVertexDelete(vertex_ptr);

    deleted_vertices.emplace_back(vertex_ptr, storage_, &transaction_, true);
  }

  return deleted_vertices;
}

void Storage::Accessor::MarkEdgeAsDeleted(Edge *edge) {
  if (!edge->deleted()) {
    // NOTE Schema handles this via vertex deltas; add schema info collector here if that evert changes
    CreateAndLinkDelta(&transaction_, edge, Delta::RecreateObjectTag());
    edge->SetDeleted(true);
    storage_->edge_count_.fetch_sub(1, std::memory_order_acq_rel);
  }
}

std::expected<void, storage::StorageIndexDefinitionError> Storage::Accessor::CreateTextIndex(
    const TextIndexSpec &text_index_info, ProgressCallback const &on_progress) {
  MG_ASSERT(type() == UNIQUE, "Creating a text index requires unique access to storage!");

  // Check for name conflicts with existing text edge indexes
  if (storage_->indices_.text_edge_index_.IndexExists(text_index_info.index_name)) {
    return std::unexpected{storage::StorageIndexDefinitionError{IndexDefinitionError{}}};
  }

  try {
    storage_->indices_.text_index_.CreateIndex(
        text_index_info, Vertices(View::NEW), storage_->name_id_mapper_.get(), on_progress);
  } catch (const TextSearchException &e) {
    return std::unexpected{storage::StorageIndexDefinitionError{IndexDefinitionError{}}};
  }

  // Defer publication to commit time so concurrent readers don't observe a
  // create that gets rolled back.
  auto updater = storage_->indices_.MakeUpdater();
  auto &text_index = storage_->indices_.text_index_;
  auto &metric_handles = storage_->metric_handles_;
  transaction_.commit_callbacks_.Add([&text_index, updater, &metric_handles](uint64_t /*commit_ts*/) {
    text_index.PublishActiveIndices(updater);
    metric_handles.active_text_indices.Increment();
  });
  auto const index_name = text_index_info.index_name;
  transaction_.abort_callbacks_.Add([&text_index, index_name]() {
    if (!text_index.IndexExists(index_name)) return;
    auto evicted = text_index.DropIndex(index_name);
    // Our aborted create owns the on-disk tantivy directory it just made; flip
    // deferred_drop so ~TextIndexData unlinks it when the last ref here drops.
    if (evicted) evicted->deferred_drop = true;
  });
  transaction_.md_deltas.emplace_back(MetadataDelta::text_index_create, text_index_info);
  return {};
}

std::expected<void, storage::StorageIndexDefinitionError> Storage::Accessor::CreateTextEdgeIndex(
    const TextEdgeIndexSpec &text_edge_index_info, ProgressCallback const &on_progress) {
  MG_ASSERT(type() == UNIQUE, "Creating a text edge index requires unique access to storage!");

  // Check for name conflicts with existing text node indexes
  if (storage_->indices_.text_index_.IndexExists(text_edge_index_info.index_name)) {
    return std::unexpected{storage::StorageIndexDefinitionError{IndexDefinitionError{}}};
  }

  try {
    storage_->indices_.text_edge_index_.CreateIndex(
        text_edge_index_info, Vertices(View::NEW), storage_->name_id_mapper_.get(), on_progress);
  } catch (const TextSearchException &e) {
    return std::unexpected{storage::StorageIndexDefinitionError{IndexDefinitionError{}}};
  }

  // Defer publication to commit time. See CreateTextIndex above.
  auto updater = storage_->indices_.MakeUpdater();
  auto &text_edge_index = storage_->indices_.text_edge_index_;
  auto &metric_handles = storage_->metric_handles_;
  transaction_.commit_callbacks_.Add([&text_edge_index, updater, &metric_handles](uint64_t /*commit_ts*/) {
    text_edge_index.PublishActiveIndices(updater);
    metric_handles.active_text_edge_indices.Increment();
  });
  auto const edge_index_name = text_edge_index_info.index_name;
  transaction_.abort_callbacks_.Add([&text_edge_index, edge_index_name]() {
    if (!text_edge_index.IndexExists(edge_index_name)) return;
    auto evicted = text_edge_index.DropIndex(edge_index_name);
    if (evicted) evicted->deferred_drop = true;
  });
  transaction_.md_deltas.emplace_back(MetadataDelta::text_edge_index_create, text_edge_index_info);
  return {};
}

std::expected<void, storage::StorageIndexDefinitionError> Storage::Accessor::DropTextIndex(
    const std::string &index_name) {
  MG_ASSERT(type() == UNIQUE, "Dropping a text index requires unique access to storage!");
  auto updater = storage_->indices_.MakeUpdater();
  auto &metric_handles = storage_->metric_handles_;
  if (storage_->indices_.text_index_.IndexExists(index_name)) {
    auto evicted = storage_->indices_.text_index_.DropIndex(index_name);
    auto &text_index = storage_->indices_.text_index_;
    auto shared_evicted = std::shared_ptr<TextIndexData>(std::move(evicted));
    transaction_.commit_callbacks_.Add(
        [&text_index, updater, shared_evicted, &metric_handles](uint64_t /*commit_ts*/) mutable {
          shared_evicted->deferred_drop = true;
          text_index.PublishActiveIndices(updater);
          metric_handles.active_text_indices.Decrement();
        });
    transaction_.abort_callbacks_.Add([&text_index, index_name, shared_evicted]() mutable {
      text_index.RestoreIndex(index_name, std::move(shared_evicted));
    });
  } else if (storage_->indices_.text_edge_index_.IndexExists(index_name)) {
    auto evicted = storage_->indices_.text_edge_index_.DropIndex(index_name);
    auto &text_edge_index = storage_->indices_.text_edge_index_;
    auto shared_evicted = std::shared_ptr<TextEdgeIndexData>(std::move(evicted));
    transaction_.commit_callbacks_.Add(
        [&text_edge_index, updater, shared_evicted, &metric_handles](uint64_t /*commit_ts*/) mutable {
          shared_evicted->deferred_drop = true;
          text_edge_index.PublishActiveIndices(updater);
          metric_handles.active_text_edge_indices.Decrement();
        });
    transaction_.abort_callbacks_.Add([&text_edge_index, index_name, shared_evicted]() mutable {
      text_edge_index.RestoreIndex(index_name, std::move(shared_evicted));
    });
  } else {
    return std::unexpected{storage::StorageIndexDefinitionError{IndexDefinitionError{}}};
  }
  transaction_.md_deltas.emplace_back(MetadataDelta::text_index_drop, index_name);
  return {};
}

nlohmann::json ToJson(const StorageInfo &info) {
  nlohmann::json res;

  res["edges"] = info.edge_count;
  res["vertices"] = info.vertex_count;
  res["memory"] = info.memory_res;
  res["disk"] = info.disk_usage;
  res["label_indices"] = info.label_indices;
  res["label_prop_indices"] = info.label_property_indices;
  res["text_indices"] = info.text_indices;
  res["vector_indices"] = info.vector_indices;
  res["vector_edge_indices"] = info.vector_edge_indices;
  res["existence_constraints"] = info.existence_constraints;
  res["unique_constraints"] = info.unique_constraints;
  res["type_constraints"] = info.type_constraints;
  res["storage_mode"] = storage::StorageModeToString(info.storage_mode);
  res["isolation_level"] = storage::IsolationLevelToString(info.isolation_level);
  res["durability"] = {{"snapshot_enabled", info.durability_snapshot_enabled},
                       {"WAL_enabled", info.durability_wal_enabled}};
  res["property_store_compression_enabled"] = info.property_store_compression_enabled;
  res["property_store_compression_level"] = utils::CompressionLevelToString(info.property_store_compression_level);
  res["schema_vertex_count"] = info.schema_vertex_count;
  res["schema_edge_count"] = info.schema_edge_count;
  return res;
}

}  // namespace memgraph::storage
