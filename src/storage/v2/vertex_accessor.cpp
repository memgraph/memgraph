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

#include "storage/v2/vertex_accessor.hpp"
#include <algorithm>
#include <range/v3/all.hpp>
#include <ranges>
#include "storage/v2/constraints/constraint_violation.hpp"
#include "storage/v2/constraints/type_constraints_kind.hpp"
#include "storage/v2/disk/storage.hpp"
#include "storage/v2/edge.hpp"
#include "storage/v2/edge_accessor.hpp"
#include "storage/v2/edge_direction.hpp"
#include "storage/v2/exceptions.hpp"
#include "storage/v2/hops_limit.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/indexed_property_decoder.hpp"
#include "storage/v2/indices/ordered_property_paths.hpp"
#include "storage/v2/mvcc.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/schema_info.hpp"
#include "storage/v2/schema_info_glue.hpp"
#include "storage/v2/storage.hpp"
#include "storage/v2/transaction.hpp"
#include "storage/v2/vertex_info_cache.hpp"
#include "storage/v2/vertex_info_helpers.hpp"
#include "storage/v2/view.hpp"
#include "utils/atomic_memory_block.hpp"
#include "utils/logging.hpp"
#include "utils/memory_tracker.hpp"
#include "utils/small_vector.hpp"
#include "utils/variant_helpers.hpp"

namespace r = ranges;
namespace rv = r::views;

namespace memgraph::storage {

/// An expansion is read more than once, by a traversal that reaches the same vertex again, and it
/// is asked how many edges it found without being walked to count them.
static_assert(std::ranges::forward_range<ExpandedEdges>);
static_assert(std::ranges::sized_range<ExpandedEdges>);

namespace {
const std::vector<EdgeTypeId> kNoEdgeTypes;

struct EdgeReplayScan {
  std::size_t n_applied{0};
  bool replays_edges{false};
};

// What the replay for (transaction, delta, coordinate) will do: how many deltas it applies, and whether any is an
// edge delta of direction `dir`.
template <EdgeDirection dir>
EdgeReplayScan ScanEdgeReplay(Transaction const *transaction, Delta const *delta, BeforeCommand coordinate) {
  bool replays = false;
  auto const n_applied = ApplyDeltasForRead(transaction, delta, coordinate, [&replays](const Delta &d) {
    if constexpr (dir == EdgeDirection::IN) {
      replays |= d.action == Delta::Action::ADD_IN_EDGE || d.action == Delta::Action::REMOVE_IN_EDGE;
    } else {
      replays |= d.action == Delta::Action::ADD_OUT_EDGE || d.action == Delta::Action::REMOVE_OUT_EDGE;
    }
  });
  return {n_applied, replays};
}

void HandleTypeConstraintViolation(Storage const *storage, ConstraintViolation const &violation) {
  throw TypeConstraintViolationException("IS TYPED {} violation on {}({})",
                                         TypeConstraintKindToString(*violation.constraint_kind),
                                         storage->LabelToName(violation.label),
                                         storage->PropertyToName(*violation.properties.begin()));
}

std::optional<PropertyValue> TryConvertToVectorIndexProperty(Storage *storage, Vertex *vertex, PropertyId property,
                                                             const PropertyValue &value) {
  // An older main sends [] as a tag with no vector; store it as the plain list it stands for.
  if (value.IsVectorIndexId() && value.ValueVectorIndexList().empty()) return PropertyValue(std::vector<double>{});
  if (!value.IsAnyList() || value.IsVectorIndexId()) return std::nullopt;
  // An empty list has no vector to index; keep it as a plain list so the vertex leaves the index.
  if (value.ListSize() == 0) return std::nullopt;
  auto vector_index_ids = storage->indices_.vector_index_.GetVectorIndexIdsForVertex(vertex, property);
  if (vector_index_ids.empty()) return std::nullopt;
  return PropertyValue(
      PropertyValue::VectorIndexIdData{.ids = std::move(vector_index_ids), .vector = ListToVector(value)});
}

// Manages lock lifetime based on whether vertex currently has uncommitted
// non-sequential deltas. Any transaction that has created non-sequential deltas may
// abort and have to remove deltas from the middle of the delta chain. When a
// vertex has these uncommitted non-sequential deltas in its chain, this read lock
// must be held both when we read the `vertex.delta` AND continue to be held
// whilst we walk the delta chain. For vertices with no uncommitted non-sequential
// deltas, this uses the shorter lock duration of just reading `vertex.delta`
// under lock.
class VertexReadLock {
 public:
  explicit VertexReadLock(memgraph::storage::Vertex const *vertex)
      : vertex_{vertex}, lock_{vertex->lock, std::defer_lock} {}

  class SnapshotGuard {
   public:
    explicit SnapshotGuard(VertexReadLock *manager, bool has_uncommitted_non_sequential_deltas)
        : manager_{manager}, has_uncommitted_non_sequential_deltas_{has_uncommitted_non_sequential_deltas} {}

    ~SnapshotGuard() {
      if (!has_uncommitted_non_sequential_deltas_) {
        manager_->lock_.unlock();
      }
    }

    SnapshotGuard(SnapshotGuard const &) = delete;
    SnapshotGuard(SnapshotGuard &&) = delete;
    SnapshotGuard &operator=(SnapshotGuard const &) = delete;
    SnapshotGuard &operator=(SnapshotGuard &&) = delete;

   private:
    VertexReadLock *manager_;
    bool has_uncommitted_non_sequential_deltas_;
  };

  // `AcquireLock` can be called at most once per `VertexReadLock` instance.
  // Calling it again on a `VertexReadLock` for which you've already acquired
  // the lock could result in deadlock.
  SnapshotGuard AcquireLock() {
    lock_.lock();
    return SnapshotGuard{this, vertex_->has_uncommitted_non_sequential_deltas()};
  }

 private:
  memgraph::storage::Vertex const *vertex_;
  std::shared_lock<memgraph::utils::RWSpinLock> lock_;
};

}  // namespace

namespace detail {
std::pair<bool, bool> IsVisible(Vertex const *vertex, Transaction const *transaction, BeforeCommand coordinate) {
  bool exists = true;
  bool deleted = false;
  Delta *delta = nullptr;
  VertexReadLock read_lock(vertex);
  {
    auto const guard = read_lock.AcquireLock();
    deleted = vertex->deleted();
    delta = vertex->delta();
  }

  // Checking cache has a cost, only do it if we have any deltas
  // if we have no deltas then what we already have from the vertex is correct.
  if (delta && transaction->isolation_level != IsolationLevel::READ_UNCOMMITTED) {
    // IsolationLevel::READ_COMMITTED would be tricky to propagate invalidation to
    // so for now only cache for IsolationLevel::SNAPSHOT_ISOLATION
    auto const useCache = transaction->UseCache();

    if (useCache) {
      auto const &cache = transaction->manyDeltasCache;
      auto existsRes = cache.GetExists(coordinate, vertex);
      auto deletedRes = cache.GetDeleted(coordinate, vertex);
      if (existsRes && deletedRes) return {*existsRes, *deletedRes};
    }

    auto const n_processed = ApplyDeltasForRead(transaction, delta, coordinate, [&](const Delta &delta) {
      // clang-format off
      DeltaDispatch(delta, utils::ChainedOverloaded{
          Deleted_ActionMethod(deleted),
          Exists_ActionMethod(exists)
      });
      // clang-format on
    });

    if (useCache && n_processed >= FLAGS_delta_chain_cache_threshold) {
      auto &cache = transaction->manyDeltasCache;
      cache.StoreExists(coordinate, vertex, exists);
      cache.StoreDeleted(coordinate, vertex, deleted);
    }
  }

  return {exists, deleted};
}
}  // namespace detail

std::optional<VertexAccessor> VertexAccessor::Create(Vertex *vertex, Storage *storage, Transaction *transaction,
                                                     BeforeCommand coordinate) {
  if (const auto [exists, deleted] = detail::IsVisible(vertex, transaction, coordinate); !exists || deleted) {
    return std::nullopt;
  }

  return VertexAccessor{vertex, storage, transaction};
}

bool VertexAccessor::IsVisible(const Vertex *vertex, const Transaction *transaction, BeforeCommand coordinate) {
  const auto [exists, deleted] = detail::IsVisible(vertex, transaction, coordinate);
  return exists && !deleted;
}

bool VertexAccessor::IsVisible(BeforeCommand coordinate) const {
  const auto [exists, deleted] = detail::IsVisible(vertex_, transaction_, coordinate);
  return exists && (for_deleted_ || !deleted);
}

Result<bool> VertexAccessor::AddLabel(LabelId label) {
  if (transaction_->edge_import_mode_active) {
    throw WriteVertexOperationInEdgeImportModeException();
  }
  utils::MemoryTracker::OutOfMemoryExceptionEnabler oom_exception;
  // This has to be called before any object gets locked
  // 1. do a optimistic shared lock
  // 2. lock vertex and check
  // 3. if unique lock is needed unlock both the vertex and accessor
  // 4. take unique access and re-lock vertex
  std::optional<SchemaInfo::ModifyingAccessor> schema_acc;
  if (auto schema_shared_acc = SchemaInfoAccessor(storage_, transaction_); schema_shared_acc) {
    schema_acc = std::move(*schema_shared_acc);
  }
  auto guard = std::unique_lock{vertex_->lock};

  if (!PrepareForWrite(transaction_, vertex_)) return std::unexpected{Error::SERIALIZATION_ERROR};
  if (vertex_->deleted()) return std::unexpected{Error::DELETED_OBJECT};

  // Now that the vertex is locked, we can check if it has any edges and if it does, we can upgrade the accessor
  if (schema_acc) {
    if (!vertex_->in_edges.empty() || !vertex_->out_edges.empty()) {
      guard.unlock();
      schema_acc.reset();
      std::visit(utils::Overloaded{[&schema_acc](auto in) { schema_acc = std::move(in); }},
                 *SchemaInfoUniqueAccessor(storage_, transaction_));
      guard.lock();
      // Need to re-check for serialization errors
      if (!PrepareForWrite(transaction_, vertex_)) return std::unexpected{Error::SERIALIZATION_ERROR};
      if (vertex_->deleted()) return std::unexpected{Error::DELETED_OBJECT};
    }
  }

  if (std::ranges::contains(vertex_->labels, label)) return false;

  utils::AtomicMemoryBlock([transaction = transaction_, vertex = vertex_, &label]() {
    CreateAndLinkDelta(transaction, vertex, Delta::RemoveLabelTag(), label);
    vertex->labels.push_back(label);
  });

  storage_->UpdateLabelCount(label, 1);

  if (!transaction_->active_constraints_->type_->empty()) {
    if (auto validation_result = transaction_->active_constraints_->type_->Validate(*vertex_, label);
        !validation_result.has_value()) {
      HandleTypeConstraintViolation(storage_, validation_result.error());
    }
  }

  if (storage_->config_.salient.items.enable_schema_metadata) {
    storage_->stored_node_labels_.try_insert(label);
  }

  transaction_->async_index_helper_.Track(label);

  /// TODO: some by pointers, some by reference => not good, make it better
  transaction_->active_constraints_->unique_->UpdateOnAddLabel(label, *vertex_, transaction_->start_timestamp);
  if (transaction_->constraint_verification_info)
    transaction_->constraint_verification_info->AddedLabel(label, vertex_);
  storage_->indices_.UpdateOnAddLabel(label, vertex_, *transaction_, storage_->name_id_mapper_.get());
  transaction_->UpdateOnChangeLabel(label, vertex_);

  // NOTE Has to be called at the end because it needs to be able to release the vertex lock (in case edges need to be
  // updated)
  if (schema_acc) {
    std::visit(utils::Overloaded(
                   [&, guard = std::move(guard)](SchemaInfo::TransactionalEdgeModifyingAccessor &acc) mutable {
                     acc.AddLabel(vertex_, label, std::move(guard));
                   },
                   [&](auto &acc) mutable { acc.AddLabel(vertex_, label); }),
               *schema_acc);
  }
  return true;
}

// TODO: move to after update and change naming to vertex after update
Result<bool> VertexAccessor::RemoveLabel(LabelId label) {
  if (transaction_->edge_import_mode_active) {
    throw WriteVertexOperationInEdgeImportModeException();
  }
  // This has to be called before any object gets locked
  // 1. do an optimistic shared lock
  // 2. lock vertex and check
  // 3. if unique lock is needed unlock both the vertex and accessor
  // 4. take unique access and re-lock vertex
  std::optional<SchemaInfo::ModifyingAccessor> schema_acc;
  if (auto schema_shared_acc = SchemaInfoAccessor(storage_, transaction_); schema_shared_acc) {
    schema_acc = std::move(*schema_shared_acc);
  }
  auto guard = std::unique_lock{vertex_->lock};

  if (!PrepareForWrite(transaction_, vertex_)) return std::unexpected{Error::SERIALIZATION_ERROR};
  if (vertex_->deleted()) return std::unexpected{Error::DELETED_OBJECT};

  // Now that the vertex is locked, we can check if it has any edges and if it does, we can upgrade the accessor
  if (schema_acc) {
    if (!vertex_->in_edges.empty() || !vertex_->out_edges.empty()) {
      guard.unlock();
      schema_acc.reset();
      std::visit(utils::Overloaded{[&schema_acc](auto in) { schema_acc = std::move(in); }},
                 *SchemaInfoUniqueAccessor(storage_, transaction_));
      guard.lock();
      // Need to re-check for serialization errors
      if (!PrepareForWrite(transaction_, vertex_)) return std::unexpected{Error::SERIALIZATION_ERROR};
      if (vertex_->deleted()) return std::unexpected{Error::DELETED_OBJECT};
    }
  }

  auto it = r::find(vertex_->labels, label);
  if (it == vertex_->labels.end()) return false;

  utils::AtomicMemoryBlock([transaction = transaction_, vertex = vertex_, &label, &it]() {
    CreateAndLinkDelta(transaction, vertex, Delta::AddLabelTag(), label);
    *it = vertex->labels.back();
    vertex->labels.pop_back();
  });

  storage_->UpdateLabelCount(label, -1);

  /// TODO: some by pointers, some by reference => not good, make it better
  transaction_->active_constraints_->unique_->UpdateOnRemoveLabel(label, *vertex_, transaction_->start_timestamp);
  storage_->indices_.UpdateOnRemoveLabel(label, vertex_, *transaction_, storage_->name_id_mapper_.get());
  transaction_->UpdateOnChangeLabel(label, vertex_);

  // NOTE Has to be called at the end because it needs to be able to release the vertex lock (in case edges need to be
  // updated)
  if (schema_acc) {
    std::visit(utils::Overloaded(
                   [&, guard = std::move(guard)](SchemaInfo::TransactionalEdgeModifyingAccessor &acc) mutable {
                     acc.RemoveLabel(vertex_, label, std::move(guard));
                   },
                   [&](auto &acc) { acc.RemoveLabel(vertex_, label); }),
               *schema_acc);
  }
  return true;
}

Result<bool> VertexAccessor::HasLabel(LabelId label, BeforeCommand coordinate) const {
  bool exists = true;
  bool deleted = false;
  bool has_label = false;
  Delta *delta = nullptr;
  VertexReadLock read_lock{vertex_};
  {
    auto const guard = read_lock.AcquireLock();
    deleted = vertex_->deleted();
    has_label = std::ranges::contains(vertex_->labels, label);
    delta = vertex_->delta();
  }

  // Checking cache has a cost, only do it if we have any deltas
  // if we have no deltas then what we already have from the vertex is correct.
  if (delta && transaction_->isolation_level != IsolationLevel::READ_UNCOMMITTED) {
    // IsolationLevel::READ_COMMITTED would be tricky to propagate invalidation to
    // so for now only cache for IsolationLevel::SNAPSHOT_ISOLATION
    auto const useCache = transaction_->UseCache();
    if (useCache) {
      auto const &cache = transaction_->manyDeltasCache;
      if (auto resError = HasError(coordinate, cache, vertex_, for_deleted_); resError)
        return std::unexpected{*resError};
      if (auto resLabel = cache.GetHasLabel(coordinate, vertex_, label); resLabel) return {resLabel.value()};
    }

    auto const n_processed = ApplyDeltasForRead(transaction_, delta, coordinate, [&, label](const Delta &delta) {
      // clang-format off
      DeltaDispatch(delta, utils::ChainedOverloaded{
        Deleted_ActionMethod(deleted),
        Exists_ActionMethod(exists),
        HasLabel_ActionMethod(has_label, label)
      });
      // clang-format on
    });

    if (useCache && n_processed >= FLAGS_delta_chain_cache_threshold) {
      auto &cache = transaction_->manyDeltasCache;
      cache.StoreExists(coordinate, vertex_, exists);
      cache.StoreDeleted(coordinate, vertex_, deleted);
      cache.StoreHasLabel(coordinate, vertex_, label, has_label);
    }
  }

  if (!exists) return std::unexpected{Error::NONEXISTENT_OBJECT};
  if (!for_deleted_ && deleted) return std::unexpected{Error::DELETED_OBJECT};
  return has_label;
}

Result<bool> VertexAccessor::HasAnyLabel(BeforeCommand coordinate) const {
  bool deleted = false;
  bool has_any_label = false;
  Delta const *delta = nullptr;
  VertexReadLock read_lock{vertex_};
  {
    auto const guard = read_lock.AcquireLock();
    deleted = vertex_->deleted();
    has_any_label = !vertex_->labels.empty();
    delta = vertex_->delta();
  }

  // A delta adds or removes one named label, so which labels survive it decides whether any does: there is
  // no answer short of the set itself.
  if (delta && transaction_->isolation_level != IsolationLevel::READ_UNCOMMITTED) {
    auto labels = Labels(coordinate);
    if (!labels) return std::unexpected{labels.error()};
    return !labels->empty();
  }

  if (!for_deleted_ && deleted) return std::unexpected{Error::DELETED_OBJECT};
  return has_any_label;
}

Result<VertexKey> VertexAccessor::Labels(BeforeCommand coordinate) const {
  bool exists = true;
  bool deleted = false;
  VertexKey labels;
  Delta *delta = nullptr;
  VertexReadLock read_lock{vertex_};
  {
    auto const guard = read_lock.AcquireLock();
    deleted = vertex_->deleted();
    labels = vertex_->labels;
    delta = vertex_->delta();
  }

  // Checking cache has a cost, only do it if we have any deltas
  // if we have no deltas then what we already have from the vertex is correct.
  if (delta && transaction_->isolation_level != IsolationLevel::READ_UNCOMMITTED) {
    // IsolationLevel::READ_COMMITTED would be tricky to propagate invalidation to
    // so for now only cache for IsolationLevel::SNAPSHOT_ISOLATION
    auto const useCache = transaction_->UseCache();
    if (useCache) {
      auto const &cache = transaction_->manyDeltasCache;
      if (auto resError = HasError(coordinate, cache, vertex_, for_deleted_); resError)
        return std::unexpected{*resError};
      if (auto resLabels = cache.GetLabels(coordinate, vertex_); resLabels) return {*resLabels};
    }

    auto const n_processed = ApplyDeltasForRead(transaction_, delta, coordinate, [&](const Delta &delta) {
      // clang-format off
      DeltaDispatch(delta, utils::ChainedOverloaded{
        Deleted_ActionMethod(deleted),
        Exists_ActionMethod(exists),
        Labels_ActionMethod(labels)
      });
      // clang-format on
    });

    if (useCache && n_processed >= FLAGS_delta_chain_cache_threshold) {
      auto &cache = transaction_->manyDeltasCache;
      cache.StoreExists(coordinate, vertex_, exists);
      cache.StoreDeleted(coordinate, vertex_, deleted);
      cache.StoreLabels(coordinate, vertex_, labels);
    }
  }

  if (!exists) return std::unexpected{Error::NONEXISTENT_OBJECT};
  if (!for_deleted_ && deleted) return std::unexpected{Error::DELETED_OBJECT};
  return std::move(labels);
}

Result<PropertyValue> VertexAccessor::SetProperty(PropertyId property, const PropertyValue &value) const {
  if (transaction_->edge_import_mode_active) {
    throw WriteVertexOperationInEdgeImportModeException();
  }

  utils::MemoryTracker::OutOfMemoryExceptionEnabler oom_exception;

  // Use converted value for vector index when applicable; otherwise use the input as-is.
  std::optional<PropertyValue> converted;
  if (!storage_->indices_.vector_index_.Empty()) {
    converted = TryConvertToVectorIndexProperty(storage_, vertex_, property, value);
  }
  const auto &new_value = converted.value_or(value);

  // This has to be called before any object gets locked
  auto schema_acc = SchemaInfoAccessor(storage_, transaction_);
  auto guard = std::unique_lock{vertex_->lock};

  if (!PrepareForWrite(transaction_, vertex_)) return std::unexpected{Error::SERIALIZATION_ERROR};

  if (vertex_->deleted()) return std::unexpected{Error::DELETED_OBJECT};

  PropertyValue old_value;
  const bool skip_duplicate_write = !storage_->config_.salient.items.delta_on_identical_property_update;
  auto const set_property_impl = [this,
                                  transaction = transaction_,
                                  vertex = vertex_,
                                  &new_value,
                                  &property,
                                  &old_value,
                                  skip_duplicate_write,
                                  &schema_acc]() {
    old_value = vertex->properties.GetProperty(
        property,
        IndexedPropertyDecoder<Vertex>{
            .indices = &storage_->indices_, .name_id_mapper = storage_->name_id_mapper_.get(), .entity = vertex_});
    // We could skip setting the value if the previous one is the same to the new
    // one. This would save some memory as a delta would not be created as well as
    // avoid copying the value. The reason we are not doing that is because the
    // current code always follows the logical pattern of "create a delta" and
    // "modify in-place". Additionally, the created delta will make other
    // transactions get a SERIALIZATION_ERROR.
    if (skip_duplicate_write && old_value == new_value) return true;
    CreateAndLinkDelta(transaction, vertex, Delta::SetPropertyTag(), property, old_value);
    vertex->properties.SetProperty(property, new_value);
    if (schema_acc) {
      std::visit(
          utils::Overloaded{[vertex,
                             property,
                             new_type = ExtendedPropertyType{new_value},
                             old_type = ExtendedPropertyType{old_value}](SchemaInfo::VertexModifyingAccessor &acc) {
                              acc.SetProperty(vertex, property, new_type, old_type);
                            },
                            [](auto & /* unused */) { DMG_ASSERT(false, "Using the wrong accessor"); }},
          *schema_acc);
    }

    if (!transaction_->active_constraints_->type_->empty()) {
      if (auto validation_result = transaction_->active_constraints_->type_->Validate(*vertex_, property, new_value);
          !validation_result.has_value()) {
        HandleTypeConstraintViolation(storage_, validation_result.error());
      }
    }

    return false;
  };

  auto early_exit = utils::AtomicMemoryBlock(set_property_impl);
  if (early_exit) {
    return std::move(old_value);
  }

  if (transaction_->constraint_verification_info) {
    if (!new_value.IsNull()) {
      transaction_->constraint_verification_info->AddedProperty(property, vertex_);
    } else {
      transaction_->constraint_verification_info->RemovedProperty(property, vertex_);
    }
  }
  storage_->indices_.UpdateOnSetProperty(property, old_value, new_value, vertex_, *transaction_);
  transaction_->UpdateOnSetProperty(property, old_value, new_value, vertex_);

  return std::move(old_value);
}

Result<bool> VertexAccessor::InitProperties(std::map<storage::PropertyId, storage::PropertyValue> &properties) const {
  if (transaction_->edge_import_mode_active) {
    throw WriteVertexOperationInEdgeImportModeException();
  }

  utils::MemoryTracker::OutOfMemoryExceptionEnabler oom_exception;

  if (!storage_->indices_.vector_index_.Empty()) {
    for (auto &[property_id, property_value] : properties) {
      if (auto converted = TryConvertToVectorIndexProperty(storage_, vertex_, property_id, property_value)) {
        property_value = std::move(*converted);
      }
    }
  }

  // This has to be called before any object gets locked
  auto schema_acc = SchemaInfoAccessor(storage_, transaction_);
  auto guard = std::unique_lock{vertex_->lock};

  if (!PrepareForWrite(transaction_, vertex_)) return std::unexpected{Error::SERIALIZATION_ERROR};

  if (vertex_->deleted()) return std::unexpected{Error::DELETED_OBJECT};
  bool result{false};
  utils::AtomicMemoryBlock(
      [&result, &properties, storage = storage_, transaction = transaction_, vertex = vertex_, &schema_acc]() {
        if (!vertex->properties.InitProperties(properties)) {
          result = false;
          return;
        }
        for (const auto &[property, new_value] : properties) {
          CreateAndLinkDelta(transaction, vertex, Delta::SetPropertyTag(), property, PropertyValue());
          // TODO: defer until once all properties have been set, to make fewer entries ?
          storage->indices_.UpdateOnSetProperty(property, PropertyValue{}, new_value, vertex, *transaction);
          transaction->UpdateOnSetProperty(property, PropertyValue{}, new_value, vertex);
          if (transaction->constraint_verification_info) {
            if (!new_value.IsNull()) {
              transaction->constraint_verification_info->AddedProperty(property, vertex);
            } else {
              transaction->constraint_verification_info->RemovedProperty(property, vertex);
            }
          }
          if (schema_acc) {
            std::visit(
                utils::Overloaded{[vertex = vertex, property = property, new_type = ExtendedPropertyType{new_value}](
                                      SchemaInfo::VertexModifyingAccessor &acc) {
                                    acc.SetProperty(vertex, property, new_type, ExtendedPropertyType{});
                                  },
                                  [](auto & /* unused */) { DMG_ASSERT(false, "Using the wrong accessor"); }},
                *schema_acc);
          }
        }
        // TODO If not performant enough there is also InitProperty()
        if (!transaction->active_constraints_->type_->empty()) {
          for (auto const &[property_id, property_value] : properties) {
            if (auto validation_result =
                    transaction->active_constraints_->type_->Validate(*vertex, property_id, property_value);
                !validation_result.has_value()) {
              HandleTypeConstraintViolation(storage, validation_result.error());
            }
          }
        }
        result = true;
      });

  return result;
}

Result<std::vector<std::tuple<PropertyId, PropertyValue, PropertyValue>>> VertexAccessor::UpdateProperties(
    std::map<storage::PropertyId, storage::PropertyValue> &properties) const {
  if (transaction_->edge_import_mode_active) {
    throw WriteVertexOperationInEdgeImportModeException();
  }

  utils::MemoryTracker::OutOfMemoryExceptionEnabler oom_exception;

  // If there is a vector index, we might need to convert list type properties to vector index property value types.
  if (!storage_->indices_.vector_index_.Empty()) {
    r::for_each(properties, [&](auto &pair) {
      if (auto converted = TryConvertToVectorIndexProperty(storage_, vertex_, pair.first, pair.second)) {
        pair.second = std::move(*converted);
      }
    });
  }

  // This has to be called before any object gets locked
  auto schema_acc = SchemaInfoAccessor(storage_, transaction_);
  auto guard = std::unique_lock{vertex_->lock};

  if (!PrepareForWrite(transaction_, vertex_)) return std::unexpected{Error::SERIALIZATION_ERROR};

  if (vertex_->deleted()) return std::unexpected{Error::DELETED_OBJECT};

  const bool skip_duplicate_update = !storage_->config_.salient.items.delta_on_identical_property_update;
  using ReturnType = decltype(vertex_->properties.UpdateProperties(properties));
  std::optional<ReturnType> id_old_new_change;
  utils::AtomicMemoryBlock([storage = storage_,
                            transaction = transaction_,
                            vertex = vertex_,
                            &properties,
                            &id_old_new_change,
                            skip_duplicate_update,
                            &schema_acc]() {
    // Decoded old values: undo must restore the floats, which live only in the vector index.
    id_old_new_change.emplace(vertex->properties.UpdateProperties(
        properties,
        IndexedPropertyDecoder<Vertex>{
            .indices = &storage->indices_, .name_id_mapper = storage->name_id_mapper_.get(), .entity = vertex}));
    if (!id_old_new_change) {
      return;
    }
    for (auto &[id, old_value, new_value] : *id_old_new_change) {
      if (skip_duplicate_update && old_value == new_value) continue;
      CreateAndLinkDelta(transaction, vertex, Delta::SetPropertyTag(), id, old_value);
      storage->indices_.UpdateOnSetProperty(id, old_value, new_value, vertex, *transaction);
      transaction->UpdateOnSetProperty(id, old_value, new_value, vertex);
      if (transaction->constraint_verification_info) {
        if (!new_value.IsNull()) {
          transaction->constraint_verification_info->AddedProperty(id, vertex);
        } else {
          transaction->constraint_verification_info->RemovedProperty(id, vertex);
        }
      }
      if (schema_acc) {
        std::visit(utils::Overloaded{
                       [&](SchemaInfo::VertexModifyingAccessor &acc) {
                         acc.SetProperty(vertex, id, ExtendedPropertyType{new_value}, ExtendedPropertyType{old_value});
                       },
                       [](auto & /* unused */) { DMG_ASSERT(false, "Using the wrong accessor"); }},
                   *schema_acc);
      }
      // Validate type constraint using already-extracted value (avoids re-reading property store)
      if (!transaction->active_constraints_->type_->empty()) {
        if (auto validation_result = transaction->active_constraints_->type_->Validate(*vertex, id, new_value);
            !validation_result.has_value()) {
          HandleTypeConstraintViolation(storage, validation_result.error());
        }
      }
    }
  });

  return std::move(id_old_new_change).value_or(ReturnType{});
}

Result<std::map<PropertyId, PropertyValue>> VertexAccessor::ClearProperties() {
  if (transaction_->edge_import_mode_active) {
    throw WriteVertexOperationInEdgeImportModeException();
  }
  // This has to be called before any object gets locked
  auto schema_acc = SchemaInfoAccessor(storage_, transaction_);
  auto guard = std::unique_lock{vertex_->lock};

  if (!PrepareForWrite(transaction_, vertex_)) return std::unexpected{Error::SERIALIZATION_ERROR};

  if (vertex_->deleted()) return std::unexpected{Error::DELETED_OBJECT};

  using ReturnType = decltype(vertex_->properties.Properties());
  std::optional<ReturnType> properties;
  utils::AtomicMemoryBlock(
      [storage = storage_, transaction = transaction_, vertex = vertex_, &properties, &schema_acc]() {
        properties.emplace(vertex->properties.Properties(IndexedPropertyDecoder<Vertex>{
            .indices = &storage->indices_, .name_id_mapper = storage->name_id_mapper_.get(), .entity = vertex}));
        if (!properties) {
          return;
        }
        auto new_value = PropertyValue();
        for (const auto &[property, old_value] : *properties) {
          CreateAndLinkDelta(transaction, vertex, Delta::SetPropertyTag(), property, old_value);
          storage->indices_.UpdateOnSetProperty(property, old_value, new_value, vertex, *transaction);
          transaction->UpdateOnSetProperty(property, old_value, new_value, vertex);
          if (transaction->constraint_verification_info) {
            transaction->constraint_verification_info->RemovedProperty(property, vertex);
          }
          if (schema_acc) {
            std::visit(utils::Overloaded{
                           [&](SchemaInfo::VertexModifyingAccessor &acc) {
                             acc.SetProperty(vertex, property, ExtendedPropertyType{}, ExtendedPropertyType{old_value});
                           },
                           [](auto & /* unused */) { DMG_ASSERT(false, "Using the wrong accessor"); }},
                       *schema_acc);
          }
        }
        vertex->properties.ClearProperties();
      });

  return std::move(properties).value_or(ReturnType{});
}

template <bool kCompact, typename OnLocked>
Result<PropertyValue> VertexAccessor::GetPropertyImpl(PropertyId property, BeforeCommand coordinate,
                                                      OnLocked &&on_locked) const {
  constexpr bool kHook = !std::is_null_pointer_v<std::remove_cvref_t<OnLocked>>;
  static_assert(kCompact || !kHook);
  bool exists = true;
  bool deleted = false;
  Delta *delta = nullptr;
  VertexReadLock read_lock{vertex_};
  auto value = [&]() -> PropertyValue {
    auto const guard = read_lock.AcquireLock();
    deleted = vertex_->deleted();
    delta = vertex_->delta();
    if constexpr (kCompact) {
      auto raw = vertex_->properties.GetProperty(property);
      if constexpr (kHook) on_locked(raw);
      return raw;
    } else {
      auto prop_value = vertex_->properties.GetProperty(
          property,
          IndexedPropertyDecoder<Vertex>{
              .indices = &storage_->indices_, .name_id_mapper = storage_->name_id_mapper_.get(), .entity = vertex_});
      return prop_value;
    }
  }();

  // Checking cache has a cost, only do it if we have any deltas
  // if we have no deltas then what we already have from the vertex is correct.
  if (delta && transaction_->isolation_level != IsolationLevel::READ_UNCOMMITTED) [[unlikely]] {
    // IsolationLevel::READ_COMMITTED would be tricky to propagate invalidation to
    // so for now only cache for IsolationLevel::SNAPSHOT_ISOLATION
    auto const useCache = transaction_->UseCache();
    if (useCache) {
      auto const &cache = transaction_->manyDeltasCache;
      if (auto resError = HasError(coordinate, cache, vertex_, for_deleted_); resError)
        return std::unexpected{*resError};
      if (auto resProperty = cache.GetProperty(coordinate, vertex_, property); resProperty) return {*resProperty};
    }

    auto const n_processed =
        ApplyDeltasForRead(transaction_, delta, coordinate, [&exists, &deleted, &value, property](const Delta &delta) {
          // clang-format off
          DeltaDispatch(delta, utils::ChainedOverloaded{
            Deleted_ActionMethod(deleted),
            Exists_ActionMethod(exists),
            PropertyValue_ActionMethod(value, property)
          });
          // clang-format on
        });

    if (useCache && n_processed >= FLAGS_delta_chain_cache_threshold) {
      auto &cache = transaction_->manyDeltasCache;
      cache.StoreExists(coordinate, vertex_, exists);
      cache.StoreDeleted(coordinate, vertex_, deleted);
      // Embeddings are not cached: it would pin O(dim) floats per vertex for the whole transaction.
      if (!(kCompact && value.IsVectorIndexId())) cache.StoreProperty(coordinate, vertex_, property, value);
    }
  }

  if (!exists) return std::unexpected{Error::NONEXISTENT_OBJECT};
  if (!for_deleted_ && deleted) return std::unexpected{Error::DELETED_OBJECT};
  return std::move(value);
}

Result<PropertyValue> VertexAccessor::GetProperty(PropertyId property, View view) const {
  return GetPropertyImpl<false>(property, CoordinateOf(transaction_, view), nullptr);
}

Result<PropertyValue> VertexAccessor::GetProperty(PropertyId property, BeforeCommand coordinate) const {
  return GetPropertyImpl<false>(property, coordinate, nullptr);
}

Result<PropertyValue> VertexAccessor::GetPropertyCompact(PropertyId property, View view) const {
  return GetPropertyImpl<true>(property, CoordinateOf(transaction_, view), nullptr);
}

bool VertexAccessor::GetVectorInto(PropertyId property, View view, std::vector<float> &out) const {
  // Only the live ref (empty list) may read the index, which is correct only for the live value; delta refs carry
  // their own floats. The index is read speculatively under the vertex lock and kept only if the live ref survives.
  bool live_read_ok = false;
  const auto maybe_value =
      GetPropertyImpl<true>(property, CoordinateOf(transaction_, view), [&](const PropertyValue &raw) {
        if (!raw.IsVectorIndexId() || !raw.ValueVectorIndexList().empty()) return;
        const auto &ids = raw.ValueVectorIndexIds();
        if (ids.empty()) return;
        live_read_ok = storage_->indices_.vector_index_.GetVectorInto(vertex_, ids[0], out);
      });
  if (!maybe_value) return false;
  if (maybe_value->IsVectorIndexId()) {
    if (const auto &floats = maybe_value->ValueVectorIndexList(); !floats.empty()) {
      out.assign(floats.begin(), floats.end());
      return true;
    }
    return !maybe_value->ValueVectorIndexIds().empty() && live_read_ok;
  }
  // Left the index (e.g. label removal) and was rewritten to a plain numeric list.
  if (!maybe_value->IsAnyList()) return false;
  const auto floats = TryListToVector(*maybe_value);
  if (!floats) return false;
  out.assign(floats->begin(), floats->end());
  return true;
}

Result<uint64_t> VertexAccessor::GetPropertySize(PropertyId property, View view) const {
  {
    auto guard = std::shared_lock{vertex_->lock};
    Delta *delta = vertex_->delta();
    if (!delta) {
      return vertex_->properties.PropertySize(property);
    }
  }

  auto property_result = this->GetProperty(property, view);
  if (!property_result) {
    return std::unexpected{property_result.error()};
  }

  auto property_store = storage::PropertyStore();
  property_store.SetProperty(property, *property_result);

  return property_store.PropertySize(property);
};

template <bool kCompact>
Result<std::map<PropertyId, PropertyValue>> VertexAccessor::PropertiesImpl(BeforeCommand coordinate) const {
  bool exists = true;
  bool deleted = false;
  std::map<PropertyId, PropertyValue> properties;
  Delta *delta = nullptr;
  VertexReadLock read_lock{vertex_};
  {
    auto const guard = read_lock.AcquireLock();
    deleted = vertex_->deleted();
    if constexpr (kCompact) {
      properties = vertex_->properties.Properties();
    } else {
      properties = vertex_->properties.Properties(IndexedPropertyDecoder<Vertex>{
          .indices = &storage_->indices_, .name_id_mapper = storage_->name_id_mapper_.get(), .entity = vertex_});
    }
    delta = vertex_->delta();
  }

  // Checking cache has a cost, only do it if we have any deltas
  // if we have no deltas then what we already have from the vertex is correct.
  if (delta && transaction_->isolation_level != IsolationLevel::READ_UNCOMMITTED) {
    // IsolationLevel::READ_COMMITTED would be tricky to propagate invalidation to
    // so for now only cache for IsolationLevel::SNAPSHOT_ISOLATION
    auto const useCache = transaction_->UseCache();
    if (useCache) {
      auto const &cache = transaction_->manyDeltasCache;
      if (auto resError = HasError(coordinate, cache, vertex_, for_deleted_); resError)
        return std::unexpected{*resError};
      if (auto resProperties = cache.GetProperties(coordinate, vertex_); resProperties) return {*resProperties};
    }

    auto const n_processed =
        ApplyDeltasForRead(transaction_, delta, coordinate, [&exists, &deleted, &properties](const Delta &delta) {
          // clang-format off
          DeltaDispatch(delta, utils::ChainedOverloaded{
            Deleted_ActionMethod(deleted),
            Exists_ActionMethod(exists),
            Properties_ActionMethod(properties)
          });
          // clang-format on
        });

    if (useCache && n_processed >= FLAGS_delta_chain_cache_threshold) {
      auto &cache = transaction_->manyDeltasCache;
      cache.StoreExists(coordinate, vertex_, exists);
      cache.StoreDeleted(coordinate, vertex_, deleted);
      if constexpr (kCompact) {
        // A cached entry fixes one mode (floats vs. index ids) and would hand the wrong form to a read in the other.
        const bool has_embedding =
            std::ranges::any_of(properties, [](const auto &kv) { return kv.second.IsVectorIndexId(); });
        if (!has_embedding) cache.StoreProperties(coordinate, vertex_, properties);
      } else {
        cache.StoreProperties(coordinate, vertex_, properties);
      }
    }
  }

  if (!exists) return std::unexpected{Error::NONEXISTENT_OBJECT};
  if (!for_deleted_ && deleted) return std::unexpected{Error::DELETED_OBJECT};
  return std::move(properties);
}

// The view spellings name one of the two coordinates adjacent to the transaction's command. Every
// read below resolves the view once and then works only in coordinates.
std::optional<VertexAccessor> VertexAccessor::Create(Vertex *vertex, Storage *storage, Transaction *transaction,
                                                     View view) {
  return Create(vertex, storage, transaction, CoordinateOf(transaction, view));
}

bool VertexAccessor::IsVisible(const Vertex *vertex, const Transaction *transaction, View view) {
  return IsVisible(vertex, transaction, CoordinateOf(transaction, view));
}

bool VertexAccessor::IsVisible(View view) const { return IsVisible(CoordinateOf(transaction_, view)); }

Result<bool> VertexAccessor::HasLabel(LabelId label, View view) const {
  return HasLabel(label, CoordinateOf(transaction_, view));
}

Result<bool> VertexAccessor::HasAnyLabel(View view) const { return HasAnyLabel(CoordinateOf(transaction_, view)); }

Result<VertexKey> VertexAccessor::Labels(View view) const { return Labels(CoordinateOf(transaction_, view)); }

Result<size_t> VertexAccessor::InDegree(View view) const { return InDegree(CoordinateOf(transaction_, view)); }

Result<size_t> VertexAccessor::OutDegree(View view) const { return OutDegree(CoordinateOf(transaction_, view)); }

Result<std::map<PropertyId, PropertyValue>> VertexAccessor::Properties(View view) const {
  return Properties(CoordinateOf(transaction_, view));
}

Result<std::map<PropertyId, PropertyValue>> VertexAccessor::Properties(BeforeCommand coordinate) const {
  return PropertiesImpl<false>(coordinate);
}

Result<std::map<PropertyId, PropertyValue>> VertexAccessor::PropertiesCompact(View view) const {
  return PropertiesImpl<true>(CoordinateOf(transaction_, view));
}

std::vector<PropertyId> VertexAccessor::VectorIndexedProperties(std::span<LabelId const> labels) const {
  return transaction_->active_indices_->vector_->IndexedProperties(labels);
}

template <EmbeddingRead kEmbeddings>
Result<void> VertexAccessor::ReadPropertyValues(OrderedPropertyPaths const &ordered_properties,
                                                std::span<PropertyValue> out, BeforeCommand coordinate) const {
  MG_ASSERT(out.size() == ordered_properties.size(), "One value slot per property is required");
  MG_ASSERT(std::ranges::all_of(ordered_properties.paths(), [](PropertyPath const &path) { return path.size() == 1; }),
            "Replaying a property delta over a set of paths handles only single-property paths");
  auto const paths = ordered_properties.paths();
  bool exists = true;
  bool deleted = false;
  Delta *delta = nullptr;
  VertexReadLock read_lock{vertex_};
  {
    auto const guard = read_lock.AcquireLock();
    deleted = vertex_->deleted();
    vertex_->properties.ExtractPropertyValuesMissingAsNull(ordered_properties, out);
    // Reading one property at a time decodes, so reading a set of them has to as well. The index is
    // read here, under the lock, because only the live value may be read from it: a value a delta
    // carries below brings its own floats.
    if constexpr (kEmbeddings == EmbeddingRead::Value) {
      auto const decoder = IndexedPropertyDecoder<Vertex>{
          .indices = &storage_->indices_, .name_id_mapper = storage_->name_id_mapper_.get(), .entity = vertex_};
      for (auto &value : out) decoder.DecodeProperty(value);
    }
    delta = vertex_->delta();
  }

  // Checking cache has a cost, only do it if we have any deltas
  // if we have no deltas then what we already have from the vertex is correct.
  if (delta && transaction_->isolation_level != IsolationLevel::READ_UNCOMMITTED) {
    auto const useCache = transaction_->UseCache();
    if (useCache) {
      auto const &cache = transaction_->manyDeltasCache;
      if (auto resError = HasError(coordinate, cache, vertex_, for_deleted_); resError)
        return std::unexpected{*resError};
    }

    auto const n_processed =
        ApplyDeltasForRead(transaction_, delta, coordinate, [&exists, &deleted, paths, out](const Delta &delta) {
          // clang-format off
          DeltaDispatch(delta, utils::ChainedOverloaded{
            Deleted_ActionMethod(deleted),
            Exists_ActionMethod(exists),
            PropertyValues_ActionMethod(paths, out)
          });
          // clang-format on
        });

    if (useCache && n_processed >= FLAGS_delta_chain_cache_threshold) {
      auto &cache = transaction_->manyDeltasCache;
      cache.StoreExists(coordinate, vertex_, exists);
      cache.StoreDeleted(coordinate, vertex_, deleted);
    }
  }

  if (!exists) return std::unexpected{Error::NONEXISTENT_OBJECT};
  if (!for_deleted_ && deleted) return std::unexpected{Error::DELETED_OBJECT};
  return {};
}

// Two ways to treat an embedding and no others, so callers in other translation units get both from
// here rather than the body.
template <EmbeddingRead kEmbeddings>
Result<void> VertexAccessor::ReadPropertyValues(OrderedPropertyPaths const &ordered_properties,
                                                std::span<PropertyValue> out, View view) const {
  return ReadPropertyValues<kEmbeddings>(ordered_properties, out, CoordinateOf(transaction_, view));
}

template Result<void> VertexAccessor::ReadPropertyValues<EmbeddingRead::Value>(OrderedPropertyPaths const &,
                                                                               std::span<PropertyValue>, View) const;
template Result<void> VertexAccessor::ReadPropertyValues<EmbeddingRead::Reference>(OrderedPropertyPaths const &,
                                                                                   std::span<PropertyValue>,
                                                                                   View) const;

template Result<void> VertexAccessor::ReadPropertyValues<EmbeddingRead::Value>(OrderedPropertyPaths const &,
                                                                               std::span<PropertyValue>,
                                                                               BeforeCommand) const;
template Result<void> VertexAccessor::ReadPropertyValues<EmbeddingRead::Reference>(OrderedPropertyPaths const &,
                                                                                   std::span<PropertyValue>,
                                                                                   BeforeCommand) const;

auto VertexAccessor::BuildResultOutEdges(edge_store const &out_edges) const {
  auto ret = std::vector<EdgeAccessor>{};
  ret.reserve(out_edges.size());
  for (const auto &[edge_type, to_vertex, edge] : out_edges) {
    ret.emplace_back(edge, edge_type, vertex_, to_vertex, storage_, transaction_);
  }
  return ret;
};

auto VertexAccessor::BuildResultInEdges(edge_store const &out_edges) const {
  auto ret = std::vector<EdgeAccessor>{};
  ret.reserve(out_edges.size());
  for (const auto &[edge_type, from_vertex, edge] : out_edges) {
    ret.emplace_back(edge, edge_type, from_vertex, vertex_, storage_, transaction_);
  }
  return ret;
};

auto VertexAccessor::BuildResultWithDisk(edge_store const &in_memory_edges, std::vector<EdgeAccessor> const &disk_edges,
                                         View view, const std::string &mode) const {
  /// TODO: (andi) Better mode handling
  auto ret = std::invoke([this, &mode, &in_memory_edges]() {
    if (mode == "OUT") {
      return BuildResultOutEdges(in_memory_edges);
    }
    return BuildResultInEdges(in_memory_edges);
  });
  /// TODO: (andi) Maybe this check can be done in build_result without damaging anything else.
  std::erase_if(ret, [transaction = this->transaction_, view](const EdgeAccessor &edge_acc) {
    return !edge_acc.IsVisible(view) || !edge_acc.FromVertex().IsVisible(view) ||
           !edge_acc.ToVertex().IsVisible(view) || transaction->edges_to_delete_.contains(edge_acc.Gid().ToString());
  });
  std::unordered_set<storage::Gid> in_mem_edges_set;
  in_mem_edges_set.reserve(ret.size());
  for (const auto &in_mem_edge_acc : ret) {
    in_mem_edges_set.insert(in_mem_edge_acc.Gid());
  }

  for (const auto &disk_edge_acc : disk_edges) {
    auto const edge_gid_str = disk_edge_acc.Gid().ToString();
    if (in_mem_edges_set.contains(disk_edge_acc.Gid()) ||
        (view == View::NEW && transaction_->edges_to_delete_.contains(edge_gid_str))) {
      continue;
    }
    ret.emplace_back(disk_edge_acc);
  }
  return ret;
};

Result<EdgesVertexAccessorResult> VertexAccessor::InEdges(View view, const std::vector<EdgeTypeId> &edge_types,
                                                          const VertexAccessor *destination,
                                                          HopsLimit *hops_limit) const {
  DMG_ASSERT(!destination || destination->transaction_ == transaction_, "Invalid accessor!");

  std::vector<EdgeAccessor> disk_edges{};

  /// TODO: (andi) I think that here should be another check:
  /// in memory storage should be checked only if something exists before loading from the disk.
  if (transaction_->IsDiskStorage()) [[unlikely]] {
    auto *disk_storage = static_cast<DiskStorage *>(storage_);
    const auto [exists, deleted] = detail::IsVisible(vertex_, transaction_, CoordinateOf(transaction_, view));
    if (!exists) return std::unexpected{Error::NONEXISTENT_OBJECT};
    if (deleted) return std::unexpected{Error::DELETED_OBJECT};
    bool const edges_modified_in_tx = !vertex_->in_edges.empty();

    disk_edges = disk_storage->InEdges(this, edge_types, destination, transaction_, view, hops_limit);
    if (view == View::OLD && !edges_modified_in_tx) {
      // Counted before the move, because the move leaves nothing to count.
      auto const expanded_count = static_cast<int64_t>(disk_edges.size());
      return EdgesVertexAccessorResult{.edges = ExpandedEdges{std::move(disk_edges)}, .expanded_count = expanded_count};
    }
  }

  auto const *destination_vertex = destination ? destination->vertex_ : nullptr;

  bool exists = true;
  bool deleted = false;
  auto in_edges = edge_store{};
  Delta *delta = nullptr;
  bool defer_hops = false;
  auto const coordinate = CoordinateOf(transaction_, view);
  std::size_t replayed_n = 0;
  // The full replayed list, when the many-deltas cache already holds it.
  Edges const *cached_full = nullptr;
  int64_t expanded_count = 0;
  bool const hops_used = hops_limit && hops_limit->IsUsed();
  VertexReadLock read_lock{vertex_};
  {
    auto const guard = read_lock.AcquireLock();
    deleted = vertex_->deleted();
    delta = vertex_->delta();
    if (hops_used) {
      // The hop charge counts edges before the filter, so only the full list reproduces it: look up and
      // store under the unfiltered key. The replay mutates the list, so the charge and the filter must come
      // after it, and the cache must not see a budget-cut list. Copy the full list only if the replay will touch
      // it or it is worth caching.
      auto const cacheable = delta && transaction_->UseCache();
      if (cacheable) {
        if (auto const hit = transaction_->manyDeltasCache.GetInEdges(
                CoordinateOf(transaction_, view), vertex_, nullptr, kNoEdgeTypes);
            hit)
          cached_full = &hit->get();
      }
      if (!cached_full) {
        auto const scan = ScanEdgeReplay<EdgeDirection::IN>(transaction_, delta, CoordinateOf(transaction_, view));
        defer_hops = scan.replays_edges || (cacheable && scan.n_applied >= FLAGS_delta_chain_cache_threshold);
      }
    }
    if (defer_hops) {
      in_edges = vertex_->in_edges;
    } else if (cached_full) {
      // Nothing to read from the live list; the cached one is projected below.
    } else if (edge_types.empty() && !destination) {
      expanded_count = HandleExpansionsWithoutEdgeTypes(in_edges, vertex_->in_edges, hops_limit);
    } else {
      expanded_count = HandleExpansionsWithEdgeTypes(in_edges, vertex_->in_edges, edge_types, destination, hops_limit);
    }
  }

  // Checking cache has a cost, only do it if we have any deltas
  // if we have no deltas then what we already have from the vertex is correct.
  if (delta && transaction_->isolation_level != IsolationLevel::READ_UNCOMMITTED) {
    // IsolationLevel::READ_COMMITTED would be tricky to propagate invalidation to
    // so for now only cache for IsolationLevel::SNAPSHOT_ISOLATION
    auto const useCache = transaction_->UseCache();
    if (useCache) {
      auto const &cache = transaction_->manyDeltasCache;
      if (auto resError = HasError(coordinate, cache, vertex_, for_deleted_); resError)
        return std::unexpected{*resError};
      if (cached_full) {
        // The entry is the full list, so charging the budget over it counts what the live list would have.
        // Its replay, which would have set these, is skipped.
        deleted = cache.GetDeleted(coordinate, vertex_).value_or(false);
        if (edge_types.empty() && !destination) {
          expanded_count = HandleExpansionsWithoutEdgeTypes(in_edges, *cached_full, hops_limit);
        } else {
          expanded_count = HandleExpansionsWithEdgeTypes(in_edges, *cached_full, edge_types, destination, hops_limit);
        }
      } else if (!hops_used) {
        if (auto resInEdges = cache.GetInEdges(coordinate, vertex_, destination_vertex, edge_types); resInEdges)
          return EdgesVertexAccessorResult{
              .edges = ExpandedEdges{*resInEdges, vertex_, storage_, transaction_, EdgeDirection::IN},
              .expanded_count = expanded_count};
      }
    }

    std::size_t n_processed = 0;
    if (!cached_full) {
      auto const &replay_types = defer_hops ? kNoEdgeTypes : edge_types;
      auto const *replay_dst = defer_hops ? nullptr : destination_vertex;
      n_processed = ApplyDeltasForRead(
          transaction_, delta, view, [&exists, &deleted, &in_edges, &replay_types, &replay_dst](const Delta &delta) {
            // clang-format off
            DeltaDispatch(delta, utils::ChainedOverloaded{
              Deleted_ActionMethod(deleted),
              Exists_ActionMethod(exists),
              Edges_ActionMethod<EdgeDirection::IN>(in_edges, replay_types, replay_dst)
            });
            // clang-format on
          });
    }

    if (useCache && !cached_full && n_processed >= FLAGS_delta_chain_cache_threshold) {
      auto &cache = transaction_->manyDeltasCache;
      cache.StoreExists(coordinate, vertex_, exists);
      cache.StoreDeleted(coordinate, vertex_, deleted);
      if (!defer_hops) cache.StoreInEdges(coordinate, vertex_, destination_vertex, edge_types, in_edges);
    }
    replayed_n = n_processed;
  }

  if (!exists) [[unlikely]]
    return std::unexpected{Error::NONEXISTENT_OBJECT};
  if (deleted) [[unlikely]]
    return std::unexpected{Error::DELETED_OBJECT};

  if (defer_hops) {
    edge_store projected;
    if (edge_types.empty() && !destination) {
      expanded_count = HandleExpansionsWithoutEdgeTypes(projected, in_edges, hops_limit);
    } else {
      expanded_count = HandleExpansionsWithEdgeTypes(projected, in_edges, edge_types, destination, hops_limit);
    }
    if (transaction_->UseCache() && replayed_n >= FLAGS_delta_chain_cache_threshold) {
      transaction_->manyDeltasCache.StoreInEdges(
          CoordinateOf(transaction_, view), vertex_, nullptr, {}, std::move(in_edges));
    }
    in_edges = std::move(projected);
  }

  if (transaction_->IsDiskStorage()) [[unlikely]] {
    return EdgesVertexAccessorResult{.edges = ExpandedEdges{BuildResultWithDisk(in_edges, disk_edges, view, "IN")},
                                     .expanded_count = expanded_count};
  }

  return EdgesVertexAccessorResult{
      .edges = ExpandedEdges{std::move(in_edges), vertex_, storage_, transaction_, EdgeDirection::IN},
      .expanded_count = expanded_count};
}

Result<EdgesVertexAccessorResult> VertexAccessor::OutEdges(View view, const std::vector<EdgeTypeId> &edge_types,
                                                           const VertexAccessor *destination,
                                                           HopsLimit *hops_limit) const {
  DMG_ASSERT(!destination || destination->transaction_ == transaction_, "Invalid accessor!");

  /// TODO: (andi) I think that here should be another check:
  /// in memory storage should be checked only if something exists before loading from the disk.
  std::vector<EdgeAccessor> disk_edges{};
  if (transaction_->IsDiskStorage()) [[unlikely]] {
    auto *disk_storage = static_cast<DiskStorage *>(storage_);
    const auto [exists, deleted] = detail::IsVisible(vertex_, transaction_, CoordinateOf(transaction_, view));
    if (!exists) return std::unexpected{Error::NONEXISTENT_OBJECT};
    if (deleted) return std::unexpected{Error::DELETED_OBJECT};
    bool edges_modified_in_tx = !vertex_->out_edges.empty();

    disk_edges = disk_storage->OutEdges(this, edge_types, destination, transaction_, view, hops_limit);

    if (view == View::OLD && !edges_modified_in_tx) {
      // Counted before the move, because the move leaves nothing to count.
      auto const expanded_count = static_cast<int64_t>(disk_edges.size());
      return EdgesVertexAccessorResult{.edges = ExpandedEdges{std::move(disk_edges)}, .expanded_count = expanded_count};
    }
  }

  auto const *dst_vertex = destination ? destination->vertex_ : nullptr;

  bool exists = true;
  bool deleted = false;
  auto out_edges = edge_store{};
  Delta *delta = nullptr;
  auto const coordinate = CoordinateOf(transaction_, view);
  bool defer_hops = false;
  std::size_t replayed_n = 0;
  // The full replayed list, when the many-deltas cache already holds it.
  Edges const *cached_full = nullptr;
  int64_t expanded_count = 0;
  bool const hops_used = hops_limit && hops_limit->IsUsed();
  VertexReadLock read_lock{vertex_};
  {
    auto const guard = read_lock.AcquireLock();
    deleted = vertex_->deleted();
    delta = vertex_->delta();
    if (hops_used) {
      // The hop charge counts edges before the filter, so only the full list reproduces it: look up and
      // store under the unfiltered key. The replay mutates the list, so the charge and the filter must come
      // after it, and the cache must not see a budget-cut list. Copy the full list only if the replay will touch
      // it or it is worth caching.
      auto const cacheable = delta && transaction_->UseCache();
      if (cacheable) {
        if (auto const hit = transaction_->manyDeltasCache.GetOutEdges(
                CoordinateOf(transaction_, view), vertex_, nullptr, kNoEdgeTypes);
            hit)
          cached_full = &hit->get();
      }
      if (!cached_full) {
        auto const scan = ScanEdgeReplay<EdgeDirection::OUT>(transaction_, delta, CoordinateOf(transaction_, view));
        defer_hops = scan.replays_edges || (cacheable && scan.n_applied >= FLAGS_delta_chain_cache_threshold);
      }
    }
    if (defer_hops) {
      out_edges = vertex_->out_edges;
    } else if (cached_full) {
      // Nothing to read from the live list; the cached one is projected below.
    } else if (edge_types.empty() && !destination) {
      expanded_count = HandleExpansionsWithoutEdgeTypes(out_edges, vertex_->out_edges, hops_limit);
    } else {
      expanded_count =
          HandleExpansionsWithEdgeTypes(out_edges, vertex_->out_edges, edge_types, destination, hops_limit);
    }
  }

  // Checking cache has a cost, only do it if we have any deltas
  // if we have no deltas then what we already have from the vertex is correct.
  if (delta && transaction_->isolation_level != IsolationLevel::READ_UNCOMMITTED) {
    // IsolationLevel::READ_COMMITTED would be tricky to propagate invalidation to
    // so for now only cache for IsolationLevel::SNAPSHOT_ISOLATION
    auto const useCache = transaction_->UseCache();
    if (useCache) {
      auto const &cache = transaction_->manyDeltasCache;
      if (auto resError = HasError(coordinate, cache, vertex_, for_deleted_); resError)
        return std::unexpected{*resError};
      if (cached_full) {
        // The entry is the full list, so charging the budget over it counts what the live list would have.
        // Its replay, which would have set these, is skipped.
        deleted = cache.GetDeleted(coordinate, vertex_).value_or(false);
        if (edge_types.empty() && !destination) {
          expanded_count = HandleExpansionsWithoutEdgeTypes(out_edges, *cached_full, hops_limit);
        } else {
          expanded_count = HandleExpansionsWithEdgeTypes(out_edges, *cached_full, edge_types, destination, hops_limit);
        }
      } else if (!hops_used) {
        if (auto resOutEdges = cache.GetOutEdges(coordinate, vertex_, dst_vertex, edge_types); resOutEdges)
          return EdgesVertexAccessorResult{
              .edges = ExpandedEdges{*resOutEdges, vertex_, storage_, transaction_, EdgeDirection::OUT},
              .expanded_count = expanded_count};
      }
    }

    std::size_t n_processed = 0;
    if (!cached_full) {
      auto const &replay_types = defer_hops ? kNoEdgeTypes : edge_types;
      auto const *replay_dst = defer_hops ? nullptr : dst_vertex;
      n_processed = ApplyDeltasForRead(
          transaction_, delta, view, [&exists, &deleted, &out_edges, &replay_types, &replay_dst](const Delta &delta) {
            // clang-format off
            DeltaDispatch(delta, utils::ChainedOverloaded{
              Deleted_ActionMethod(deleted),
              Exists_ActionMethod(exists),
              Edges_ActionMethod<EdgeDirection::OUT>(out_edges, replay_types, replay_dst)
            });
            // clang-format on
          });
    }

    if (useCache && !cached_full && n_processed >= FLAGS_delta_chain_cache_threshold) {
      auto &cache = transaction_->manyDeltasCache;
      cache.StoreExists(coordinate, vertex_, exists);
      cache.StoreDeleted(coordinate, vertex_, deleted);
      if (!defer_hops) cache.StoreOutEdges(coordinate, vertex_, dst_vertex, edge_types, out_edges);
    }
    replayed_n = n_processed;
  }

  if (!exists) [[unlikely]]
    return std::unexpected{Error::NONEXISTENT_OBJECT};
  if (deleted) [[unlikely]]
    return std::unexpected{Error::DELETED_OBJECT};

  if (defer_hops) {
    edge_store projected;
    if (edge_types.empty() && !destination) {
      expanded_count = HandleExpansionsWithoutEdgeTypes(projected, out_edges, hops_limit);
    } else {
      expanded_count = HandleExpansionsWithEdgeTypes(projected, out_edges, edge_types, destination, hops_limit);
    }
    if (transaction_->UseCache() && replayed_n >= FLAGS_delta_chain_cache_threshold) {
      transaction_->manyDeltasCache.StoreOutEdges(
          CoordinateOf(transaction_, view), vertex_, nullptr, {}, std::move(out_edges));
    }
    out_edges = std::move(projected);
  }

  if (transaction_->IsDiskStorage()) [[unlikely]] {
    return EdgesVertexAccessorResult{.edges = ExpandedEdges{BuildResultWithDisk(out_edges, disk_edges, view, "OUT")},
                                     .expanded_count = expanded_count};
  }
  /// InMemoryStorage
  return EdgesVertexAccessorResult{
      .edges = ExpandedEdges{std::move(out_edges), vertex_, storage_, transaction_, EdgeDirection::OUT},
      .expanded_count = expanded_count};
}

Result<size_t> VertexAccessor::InDegree(BeforeCommand coordinate) const {
  std::vector<EdgeAccessor> disk_edges{};
  if (transaction_->IsDiskStorage()) {
    auto res = InEdges(ViewOf(transaction_, coordinate));
    if (res) {
      return res->edges.size();
    }
    return std::unexpected{res.error()};
  }

  bool exists = true;
  bool deleted = false;
  size_t degree = 0;
  Delta *delta = nullptr;
  VertexReadLock read_lock{vertex_};
  {
    auto const guard = read_lock.AcquireLock();
    deleted = vertex_->deleted();
    degree = vertex_->in_edges.size();
    delta = vertex_->delta();
  }

  // Checking cache has a cost, only do it if we have any deltas
  // if we have no deltas then what we already have from the vertex is correct.
  if (delta && transaction_->isolation_level != IsolationLevel::READ_UNCOMMITTED) {
    // IsolationLevel::READ_COMMITTED would be tricky to propagate invalidation to
    // so for now only cache for IsolationLevel::SNAPSHOT_ISOLATION
    auto const useCache = transaction_->UseCache();
    if (useCache) {
      auto const &cache = transaction_->manyDeltasCache;
      if (auto resError = HasError(coordinate, cache, vertex_, for_deleted_); resError)
        return std::unexpected{*resError};
      if (auto resInDegree = cache.GetInDegree(coordinate, vertex_); resInDegree) return {*resInDegree};
    }

    auto const n_processed =
        ApplyDeltasForRead(transaction_, delta, coordinate, [&exists, &deleted, &degree](const Delta &delta) {
          // clang-format off
          DeltaDispatch(delta, utils::ChainedOverloaded{
            Deleted_ActionMethod(deleted),
            Exists_ActionMethod(exists),
            Degree_ActionMethod<EdgeDirection::IN>(degree)
          });
          // clang-format on
        });

    if (useCache && n_processed >= FLAGS_delta_chain_cache_threshold) {
      auto &cache = transaction_->manyDeltasCache;
      cache.StoreExists(coordinate, vertex_, exists);
      cache.StoreDeleted(coordinate, vertex_, deleted);
      cache.StoreInDegree(coordinate, vertex_, degree);
    }
  }

  if (!exists) return std::unexpected{Error::NONEXISTENT_OBJECT};
  if (!for_deleted_ && deleted) return std::unexpected{Error::DELETED_OBJECT};
  return degree;
}

Result<size_t> VertexAccessor::OutDegree(BeforeCommand coordinate) const {
  if (transaction_->IsDiskStorage()) {
    auto res = OutEdges(ViewOf(transaction_, coordinate));
    if (res) {
      return res->edges.size();
    }
    return std::unexpected{res.error()};
  }

  bool exists = true;
  bool deleted = false;
  size_t degree = 0;
  Delta *delta = nullptr;
  VertexReadLock read_lock{vertex_};
  {
    auto const guard = read_lock.AcquireLock();
    deleted = vertex_->deleted();
    degree = vertex_->out_edges.size();
    delta = vertex_->delta();
  }

  // Checking cache has a cost, only do it if we have any deltas
  // if we have no deltas then what we already have from the vertex is correct.
  if (delta && transaction_->isolation_level != IsolationLevel::READ_UNCOMMITTED) {
    // IsolationLevel::READ_COMMITTED would be tricky to propagate invalidation to
    // so for now only cache for IsolationLevel::SNAPSHOT_ISOLATION
    auto const useCache = transaction_->UseCache();
    if (useCache) {
      auto const &cache = transaction_->manyDeltasCache;
      if (auto resError = HasError(coordinate, cache, vertex_, for_deleted_); resError)
        return std::unexpected{*resError};
      if (auto resOutDegree = cache.GetOutDegree(coordinate, vertex_); resOutDegree) return {*resOutDegree};
    }

    auto const n_processed =
        ApplyDeltasForRead(transaction_, delta, coordinate, [&exists, &deleted, &degree](const Delta &delta) {
          // clang-format off
          DeltaDispatch(delta, utils::ChainedOverloaded{
            Deleted_ActionMethod(deleted),
            Exists_ActionMethod(exists),
            Degree_ActionMethod<EdgeDirection::OUT>(degree)
          });
          // clang-format on
        });

    if (useCache && n_processed >= FLAGS_delta_chain_cache_threshold) {
      auto &cache = transaction_->manyDeltasCache;
      cache.StoreExists(coordinate, vertex_, exists);
      cache.StoreDeleted(coordinate, vertex_, deleted);
      cache.StoreOutDegree(coordinate, vertex_, degree);
    }
  }

  if (!exists) return std::unexpected{Error::NONEXISTENT_OBJECT};
  if (!for_deleted_ && deleted) return std::unexpected{Error::DELETED_OBJECT};
  return degree;
}

int64_t VertexAccessor::HandleExpansionsWithoutEdgeTypes(edge_store &result_edges, const edge_store &edges,
                                                         HopsLimit *hops_limit) {
  if (edges.empty()) return 0;

  uint64_t expanded_count = 0;
  if (hops_limit && hops_limit->IsUsed()) {
    expanded_count = hops_limit->IncrementHopsCount(edges.size());
    if (expanded_count > 0) {
      std::copy_n(edges.begin(), expanded_count, std::back_inserter(result_edges));
    }
  } else {
    expanded_count = edges.size();
    result_edges = edges;
  }
  return static_cast<int64_t>(expanded_count);
}

int64_t VertexAccessor::HandleExpansionsWithEdgeTypes(edge_store &result_edges, const edge_store &edges,
                                                      const std::vector<EdgeTypeId> &edge_types,
                                                      const VertexAccessor *destination, HopsLimit *hops_limit) {
  if (edges.empty()) return 0;

  // Growing a doubling at a time reallocates and copies a high-degree list repeatedly, each new
  // buffer being pages the kernel has to fault in. Reserving the whole edge list costs an
  // over-allocation where the filter is selective and saves all of that where it is not, which is
  // the case whenever a query names the only edge type its vertices have.
  result_edges.reserve(edges.size());

  uint64_t expanded_count = 0;
  for (const auto &[edge_type, vertex, edge] : edges) {
    if (hops_limit && hops_limit->IsUsed()) {
      auto available_hops = hops_limit->IncrementHopsCount();
      if (available_hops <= 0) break;
    }
    expanded_count++;
    if (destination && vertex != destination->vertex_) continue;
    if (!edge_types.empty() && !std::ranges::contains(edge_types, edge_type)) continue;
    result_edges.emplace_back(edge_type, vertex, edge);
  }

  // The reservation is for the whole edge list, and this is the result rather than a working
  // buffer, so a filter that kept few would leave room for the rest of them held for as long as
  // the expansion. Shrinking declines where the room left over is small, so the case the
  // reservation is for keeps it.
  result_edges.shrink_to_fit();

  return static_cast<int64_t>(expanded_count);
}
}  // namespace memgraph::storage
