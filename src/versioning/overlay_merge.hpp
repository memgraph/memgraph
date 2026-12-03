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

#include <cstdint>
#include <expected>
#include <map>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <type_traits>

#include "storage/v2/delta.hpp"
#include "storage/v2/edge.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/mvcc.hpp"
#include "storage/v2/property_store.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/result.hpp"
#include "storage/v2/transaction.hpp"
#include "storage/v2/vertex.hpp"
#include "storage/v2/view.hpp"
#include "versioning/overlay_state.hpp"

// How a branch reads the properties of a base object: the overlay's state of a key, merged over the object as of the
// fork (read at View::OLD). Per key the overlay holds nothing (the base's value stands), an explicit null (the base's
// value is removed) or a value (see overlay_state.hpp).
//
// The stock property readers cannot serve an overlay at an older snapshot: they turn the explicit-null before-image
// into plain Null, which reads as an absent key, so the base's value would reappear. These readers walk the overlay's
// deltas themselves and read kExplicitNullBeforeImage as an explicit null. Each is one lock-protected copy of the
// stored state plus one delta walk, so a read is a whole snapshot of what it asks for. The same walk tracks whether the
// overlay is deleted at `view` (DELETE_OBJECT, RECREATE_OBJECT), so a read of a deleted overlay is DELETED_OBJECT
// without a second lock.
namespace memgraph::versioning::overlay {

namespace detail {

template <typename Overlay>
concept OverlayObject = std::is_same_v<Overlay, storage::Vertex> || std::is_same_v<Overlay, storage::Edge>;

// The key's state before a SET_PROPERTY delta's write: absent, an explicit null, or the old value.
inline std::optional<storage::PropertyValue> ValueBeforeWrite(const storage::Delta &delta) {
  if (storage::IsExplicitNullBeforeImage(delta.property.value)) return storage::PropertyValue{};
  if (delta.property.value->IsNull()) return std::nullopt;
  return storage::PropertyValue(*delta.property.value);
}

// Whether an overlay is deleted at a view: its flag as read under the lock, then undone by the deltas the view skips.
class DeletedAtView {
 public:
  explicit DeletedAtView(bool deleted) : deleted_{deleted} {}

  void Apply(const storage::Delta &delta) {
    switch (delta.action) {
      case storage::Delta::Action::DELETE_OBJECT:
      case storage::Delta::Action::DELETE_DESERIALIZED_OBJECT:
        exists_ = false;
        break;
      case storage::Delta::Action::RECREATE_OBJECT:
        deleted_ = false;
        break;
      default:
        break;
    }
  }

  bool operator()() const { return !exists_ || deleted_; }

 private:
  bool exists_{true};
  bool deleted_;
};

}  // namespace detail

// The overlay's state of `key` at `view` of `transaction`: nullopt when the overlay holds no entry, a Null value for an
// explicit null, otherwise the value. DELETED_OBJECT when the overlay is deleted at `view`.
template <detail::OverlayObject Overlay>
storage::Result<std::optional<storage::PropertyValue>> ReadProperty(const storage::Transaction *transaction,
                                                                    const Overlay &overlay, storage::PropertyId key,
                                                                    storage::View view) {
  std::optional<storage::PropertyValue> state;
  const storage::Delta *delta = nullptr;
  bool deleted = false;
  {
    auto const guard = std::shared_lock{overlay.lock};
    deleted = overlay.deleted();
    state = overlay.properties.FindProperty(key);
    delta = overlay.delta();
  }
  detail::DeletedAtView deleted_at_view{deleted};
  storage::ApplyDeltasForRead(transaction, delta, view, [&](const storage::Delta &d) {
    deleted_at_view.Apply(d);
    if (d.action == storage::Delta::Action::SET_PROPERTY && d.property.key == key) state = detail::ValueBeforeWrite(d);
  });
  if (deleted_at_view()) return std::unexpected{storage::Error::DELETED_OBJECT};
  return state;
}

// Every key the overlay holds an entry for at `view`; an explicit null is a Null entry. DELETED_OBJECT when the overlay
// is deleted at `view`.
template <detail::OverlayObject Overlay>
storage::Result<std::map<storage::PropertyId, storage::PropertyValue>> ReadProperties(
    const storage::Transaction *transaction, const Overlay &overlay, storage::View view) {
  std::map<storage::PropertyId, storage::PropertyValue> state;
  const storage::Delta *delta = nullptr;
  bool deleted = false;
  {
    auto const guard = std::shared_lock{overlay.lock};
    deleted = overlay.deleted();
    state = overlay.properties.Properties();
    delta = overlay.delta();
  }
  detail::DeletedAtView deleted_at_view{deleted};
  storage::ApplyDeltasForRead(transaction, delta, view, [&](const storage::Delta &d) {
    deleted_at_view.Apply(d);
    if (d.action != storage::Delta::Action::SET_PROPERTY) return;
    if (auto before = detail::ValueBeforeWrite(d)) {
      state.insert_or_assign(d.property.key, std::move(*before));
    } else {
      state.erase(d.property.key);
    }
  });
  if (deleted_at_view()) return std::unexpected{storage::Error::DELETED_OBJECT};
  return state;
}

// The encoded size of the overlay's entry for `key` at `view`, as PropertyStore::PropertySize counts it: nullopt when
// the overlay holds no entry, 0 for an explicit null. The stored entry is sized in place unless a delta the view
// undoes rewrote the key, when the value before that write is sized instead. DELETED_OBJECT when the overlay is
// deleted at `view`.
template <detail::OverlayObject Overlay>
storage::Result<std::optional<uint64_t>> ReadPropertySize(const storage::Transaction *transaction,
                                                          const Overlay &overlay, storage::PropertyId key,
                                                          storage::View view) {
  uint32_t stored_size = 0;
  bool stored_null = false;
  const storage::Delta *delta = nullptr;
  bool deleted = false;
  {
    auto const guard = std::shared_lock{overlay.lock};
    deleted = overlay.deleted();
    stored_size = overlay.properties.PropertySize(key);
    stored_null = stored_size != 0 && overlay.properties.GetExtendedPropertyType(key).type ==
                                          storage::PropertyValueType::Null;
    delta = overlay.delta();
  }
  detail::DeletedAtView deleted_at_view{deleted};
  bool rewritten = false;
  std::optional<storage::PropertyValue> before;
  storage::ApplyDeltasForRead(transaction, delta, view, [&](const storage::Delta &d) {
    deleted_at_view.Apply(d);
    if (d.action == storage::Delta::Action::SET_PROPERTY && d.property.key == key) {
      rewritten = true;
      before = detail::ValueBeforeWrite(d);
    }
  });
  if (deleted_at_view()) return std::unexpected{storage::Error::DELETED_OBJECT};
  if (!rewritten) {
    if (stored_size == 0) return std::nullopt;
    return stored_null ? uint64_t{0} : uint64_t{stored_size};
  }
  if (!before) return std::nullopt;
  if (before->IsNull()) return uint64_t{0};
  storage::PropertyStore store;
  store.SetProperty(key, *before);
  return uint64_t{store.PropertySize(key)};
}

// `base` (the base object's properties) with the overlay's entries over them: values win, explicit nulls remove.
inline std::map<storage::PropertyId, storage::PropertyValue> MergePropertyMaps(
    const std::map<storage::PropertyId, storage::PropertyValue> &overlay_properties,
    std::map<storage::PropertyId, storage::PropertyValue> base) {
  for (auto const &[pid, value] : overlay_properties) {
    if (value.IsNull()) {
      base.erase(pid);
    } else {
      base.insert_or_assign(pid, value);
    }
  }
  return base;
}

// MergePropertyMaps over the base object's properties at the fork.
template <typename BaseObject>
storage::Result<std::map<storage::PropertyId, storage::PropertyValue>> MergeProperties(
    const std::map<storage::PropertyId, storage::PropertyValue> &overlay_properties, const BaseObject &base) {
  auto merged = base.Properties(storage::View::OLD);
  if (!merged) return merged;
  return MergePropertyMaps(overlay_properties, *std::move(merged));
}

// MergeProperties for one key: `own` is ReadProperty's result, and an overlay entry (a value, or an explicit null that
// reads as Null) wins over the base's value.
template <typename BaseObject>
storage::Result<storage::PropertyValue> MergeProperty(const std::optional<storage::PropertyValue> &own,
                                                      const BaseObject &base, storage::PropertyId key) {
  if (own) return *own;
  return base.GetProperty(key, storage::View::OLD);
}

// MergeProperty for the encoded size: `own` is ReadPropertySize's result, and the base's size stands without an entry.
template <typename BaseObject>
storage::Result<uint64_t> MergePropertySize(const std::optional<uint64_t> &own, const BaseObject &base,
                                            storage::PropertyId key) {
  if (own) return *own;
  return base.GetPropertySize(key, storage::View::OLD);
}

}  // namespace memgraph::versioning::overlay
