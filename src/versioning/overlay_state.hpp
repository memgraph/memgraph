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

#ifndef MG_ENTERPRISE
#error "versioning/overlay_state.hpp is enterprise-only"
#endif

#include <concepts>
#include <cstdint>
#include <expected>
#include <map>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <type_traits>

#include <boost/container/small_vector.hpp>

#include "storage/v2/config.hpp"
#include "storage/v2/delta.hpp"
#include "storage/v2/edge.hpp"
#include "storage/v2/edge_info_helpers.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/mvcc.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/result.hpp"
#include "storage/v2/storage.hpp"
#include "storage/v2/storage_mode.hpp"
#include "storage/v2/transaction.hpp"
#include "storage/v2/vertex.hpp"
#include "storage/v2/vertex_accessor.hpp"
#include "storage/v2/view.hpp"
#include "utils/atomic_memory_block.hpp"
#include "utils/logging.hpp"
#include "utils/memory_tracker.hpp"

// An overlay is a sparse stock Vertex or Edge in a branch storage holding only the branch's difference to the
// base object, so the branch storage's own MVCC versions, aborts and collects it. Creation is delta-less and shared by
// all branch transactions.
//
// STOCK: labels (CopyBaseLabels copies the full base label set, so AddLabel/RemoveLabel apply), vertex delete and edge
// delete (stock DetachDelete). A base edge's delete is the stock delete of its edge overlay between the endpoints'
// overlays, once ClaimBaseEdge has put it into their adjacency, so a detach of an overlay vertex deletes its native
// edges and its claimed base edges alike.
//
// OVERLAY-SPECIFIC: only WriteProperties, because a key is absent (the base's value stands), an explicit null (the
// base's value is removed) or a value. Stock erases a null and its abort restores a plain Null, so WriteProperties sets
// kExplicitNullBeforeImage as the before-image of an overwritten explicit null. Stock readers see a plain Null; abort
// and the branch's overlay reader read it as an explicit null.
namespace memgraph::versioning::overlay {

// Takes no lock and records no delta, so it must run before the overlay is published. Label counts are not updated: the
// branch storage leaves Config::track_label_counts off.
// @throw utils::OutOfMemoryException
inline void CopyBaseLabels(storage::Vertex *overlay, std::span<const storage::LabelId> base_labels) {
  DMG_ASSERT(overlay->labels.empty() && overlay->delta() == nullptr, "labels are copied once, onto a fresh overlay");
  overlay->labels.reserve(base_labels.size());
  for (auto const label : base_labels) overlay->labels.push_back(label);
}

// Whether `transaction` may write the vertex overlay: the stock conflict check, without writing.
inline bool CanWrite(storage::Transaction *transaction, storage::Vertex *overlay) {
  auto const guard = std::unique_lock{overlay->lock};
  return storage::PrepareForWrite(transaction, overlay);
}

inline bool IsDeleted(const storage::Transaction *transaction, const storage::Vertex *overlay, storage::View view) {
  return !storage::VertexAccessor::IsVisible(overlay, transaction, view);
}

inline bool IsDeleted(const storage::Transaction *transaction, const storage::Edge *overlay, storage::View view) {
  bool deleted = false;
  const storage::Delta *delta = nullptr;
  {
    auto const guard = std::shared_lock{overlay->lock};
    deleted = overlay->deleted();
    delta = overlay->delta();
  }
  storage::ApplyDeltasForRead(transaction, delta, view, [&deleted](const storage::Delta &d) {
    if (d.action == storage::Delta::Action::RECREATE_OBJECT) deleted = false;
  });
  return deleted;
}

namespace detail {

inline bool NoConstraints(const storage::Transaction &transaction) {
  return !transaction.active_constraints_ || transaction.active_constraints_->empty();
}

}  // namespace detail

// The overlay's entry for each key of a WriteProperties batch before the write, in batch order: nullopt where it held
// none (the base's value stands), a Null for an explicit null.
using OldEntries = boost::container::small_vector<std::optional<storage::PropertyValue>, 4>;

namespace detail {

// Sets `key` on a locked overlay whose SET_PROPERTY delta the caller has just linked; a null value stores an explicit
// null. Stock erases a null and its abort restores a plain Null, so an overwritten explicit null gets
// kExplicitNullBeforeImage as its before-image.
template <typename Object>
void SetOverlayProperty(Object *overlay, const std::optional<storage::PropertyValue> &old, storage::PropertyId key,
                        const storage::PropertyValue &value) {
  if (old && old->IsNull()) overlay->delta()->property.value = &storage::kExplicitNullBeforeImage;
  if (value.IsNull()) {
    overlay->properties.SetExplicitNull(key);
  } else {
    overlay->properties.SetProperty(key, value);
  }
}

// `writes` as given, or, when it is a callable, what it returns for the locked overlay's own entries (an explicit null
// as a Null): for a write decided by the state it overwrites, under the same lock.
template <typename Writes, typename Object>
decltype(auto) WritesOf(const Writes &writes, const Object &overlay) {
  if constexpr (std::invocable<const Writes &, std::map<storage::PropertyId, storage::PropertyValue>>) {
    return writes(overlay.properties.Properties());
  } else {
    return (writes);
  }
}

}  // namespace detail

// Writes every (key, value) of `writes` to a vertex overlay as stock UpdateProperties writes a vertex: one lock, one
// conflict and delete check, then every delta and index update in one block; an empty `writes` only checks. `writes`
// may be a callable of the overlay's own entries (detail::WritesOf), run after the check. Keeps stock index upkeep but
// skips schema-info and constraint upkeep. SERIALIZATION_ERROR on a conflicting writer, DELETED_OBJECT on a
// marked-deleted overlay. Past the check this transaction holds the overlay, so the old entries are its own view.
// @throw utils::OutOfMemoryException
template <typename Writes>
storage::Result<OldEntries> WriteProperties(storage::Transaction *transaction, storage::Storage &engine,
                                            storage::Vertex *overlay, const Writes &writes) {
  utils::MemoryTracker::OutOfMemoryExceptionEnabler oom_exception;
  DMG_ASSERT(transaction->storage_mode == storage::StorageMode::IN_MEMORY_TRANSACTIONAL, "overlays need MVCC deltas");
  DMG_ASSERT(engine.indices_.vector_index_.Empty() && detail::NoConstraints(*transaction),
             "overlay writes skip the vector conversion and constraint checks, which the branch storage must not have");
  auto guard = std::unique_lock{overlay->lock};
  if (!storage::PrepareForWrite(transaction, overlay)) return std::unexpected{storage::Error::SERIALIZATION_ERROR};
  if (overlay->deleted()) return std::unexpected{storage::Error::DELETED_OBJECT};
  decltype(auto) batch = detail::WritesOf(writes, *overlay);
  OldEntries old;
  utils::AtomicMemoryBlock([&] {
    for (auto const &[key, value] : batch) {
      auto const &entry = old.emplace_back(overlay->properties.FindProperty(key));
      auto const before = entry.value_or(storage::PropertyValue{});
      storage::CreateAndLinkDelta(transaction, overlay, storage::Delta::SetPropertyTag(), key, before);
      detail::SetOverlayProperty(overlay, entry, key, value);
      engine.indices_.UpdateOnSetProperty(key, before, value, overlay, *transaction);
      transaction->UpdateOnSetProperty(key, before, value, overlay);
    }
  });
  return old;
}

// As above for an edge overlay. `from`, `to` and `type` are the overlay's endpoints and real edge type in the branch
// storage; the deltas record `from` as their out vertex, which abort reads.
// @throw utils::OutOfMemoryException
template <typename Writes>
storage::Result<OldEntries> WriteProperties(storage::Transaction *transaction, storage::Storage &engine,
                                            storage::Edge *overlay, storage::Vertex *from, storage::Vertex *to,
                                            storage::EdgeTypeId type, const Writes &writes) {
  utils::MemoryTracker::OutOfMemoryExceptionEnabler oom_exception;
  DMG_ASSERT(transaction->storage_mode == storage::StorageMode::IN_MEMORY_TRANSACTIONAL, "overlays need MVCC deltas");
  DMG_ASSERT(engine.indices_.vector_edge_index_.Empty() && detail::NoConstraints(*transaction),
             "overlay writes skip the vector conversion and constraint checks, which the branch storage must not have");
  DMG_ASSERT(from && to, "an edge overlay write needs its endpoints");
  auto guard = std::unique_lock{overlay->lock};
  if (!storage::PrepareForWrite(transaction, overlay)) return std::unexpected{storage::Error::SERIALIZATION_ERROR};
  if (overlay->deleted()) return std::unexpected{storage::Error::DELETED_OBJECT};
  decltype(auto) batch = detail::WritesOf(writes, *overlay);
  OldEntries old;
  utils::AtomicMemoryBlock([&] {
    for (auto const &[key, value] : batch) {
      auto const &entry = old.emplace_back(overlay->properties.FindProperty(key));
      storage::CreateAndLinkDelta(
          transaction, overlay, storage::Delta::SetPropertyTag(), from, key, entry.value_or(storage::PropertyValue{}));
      // Stock CreateAndLinkDeltaForEdgeSetProperty (file-local in edge_accessor.cpp) records the edge once per write,
      // after its delta: once per batch here, at its first key.
      bool const first_key = old.size() == 1;
      if (first_key &&
          engine.config_.durability.snapshot_wal_mode ==
              storage::Config::Durability::SnapshotWalMode::PERIODIC_SNAPSHOT_WITH_WAL &&
          transaction->commit_info &&
          !storage::EdgeWasCreatedThisTransaction(
              overlay, transaction->commit_info->timestamp.load(std::memory_order_acquire))) {
        transaction->RecordEdgeSetPropertyInfo(overlay->gid, to->gid, type);
      }
      detail::SetOverlayProperty(overlay, entry, key, value);
      engine.indices_.UpdateOnSetProperty(type, key, value, from, to, overlay, *transaction);
    }
  });
  return old;
}

}  // namespace memgraph::versioning::overlay
