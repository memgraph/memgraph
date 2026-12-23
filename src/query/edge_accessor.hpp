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
#include <span>

#include "storage/v2/edge_accessor.hpp"
#ifdef MG_ENTERPRISE
#include "storage/v2/transaction.hpp"

namespace memgraph::versioning {
class BranchContext;
}  // namespace memgraph::versioning
#endif

namespace memgraph::query {

class VertexAccessor;

class EdgeAccessor final {
 public:
  storage::EdgeAccessor impl_;

  explicit EdgeAccessor(storage::EdgeAccessor impl) : impl_(std::move(impl)) {}

  bool IsDeleted() const {
#ifdef MG_ENTERPRISE
    if (branch_ctx() != nullptr) [[unlikely]]
      return BranchIsDeleted();
#endif
    return impl_.IsDeleted();
  }

  bool IsVisible(storage::View view) const { return impl_.IsVisible(view); }

  storage::EdgeTypeId EdgeType() const { return impl_.EdgeType(); }

  auto Properties(storage::View view) const {
#ifdef MG_ENTERPRISE
    if (branch_ctx() != nullptr) [[unlikely]]
      return BranchProperties(view);
#endif
    return impl_.Properties(view);
  }

  auto PropertiesCompact(storage::View view) const {
#ifdef MG_ENTERPRISE
    if (branch_ctx() != nullptr) [[unlikely]]
      return Properties(view);  // a branch read decodes every value: no compact form
#endif
    return impl_.PropertiesCompact(view);
  }

  storage::Result<storage::PropertyValue> GetProperty(storage::View view, storage::PropertyId key) const {
#ifdef MG_ENTERPRISE
    if (branch_ctx() != nullptr) [[unlikely]]
      return BranchGetProperty(view, key);
#endif
    return impl_.GetProperty(key, view);
  }

  storage::Result<storage::PropertyValue> GetPropertyCompact(storage::View view, storage::PropertyId key) const {
#ifdef MG_ENTERPRISE
    if (branch_ctx() != nullptr) [[unlikely]]
      return GetProperty(view, key);
#endif
    return impl_.GetPropertyCompact(key, view);
  }

  storage::Result<uint64_t> GetPropertySize(storage::PropertyId key, storage::View view) const {
#ifdef MG_ENTERPRISE
    if (branch_ctx() != nullptr) [[unlikely]]
      return BranchGetPropertySize(key, view);
#endif
    return impl_.GetPropertySize(key, view);
  }

  template <storage::EmbeddingRead kEmbeddings>
  storage::Result<void> ReadPropertyValues(storage::OrderedPropertyPaths const &ordered_properties,
                                           std::span<storage::PropertyValue> out, storage::View view) const {
#ifdef MG_ENTERPRISE
    // On a branch every slot holds a value, never an index reference.
    if (branch_ctx() != nullptr) [[unlikely]]
      return BranchReadPropertyValues(ordered_properties, out, view);
#endif
    return impl_.ReadPropertyValues<kEmbeddings>(ordered_properties, out, view);
  }

  // The Bolt encoder omits these when storage.omit_vector_index_properties_on_return is set.
  std::vector<storage::PropertyId> VectorIndexedProperties() const {
#ifdef MG_ENTERPRISE
    if (branch_ctx() != nullptr) [[unlikely]]
      return BranchVectorIndexedProperties();
#endif
    return impl_.VectorIndexedProperties();
  }

  storage::Result<storage::PropertyValue> SetProperty(storage::PropertyId key, const storage::PropertyValue &value) {
#ifdef MG_ENTERPRISE
    if (branch_ctx() != nullptr) [[unlikely]]
      return BranchSetProperty(key, value);
#endif
    return impl_.SetProperty(key, value);
  }

  storage::Result<bool> InitProperties(std::map<storage::PropertyId, storage::PropertyValue> &properties) {
#ifdef MG_ENTERPRISE
    if (branch_ctx() != nullptr) [[unlikely]]
      return BranchInitProperties(properties);
#endif
    return impl_.InitProperties(properties);
  }

  storage::Result<std::vector<std::tuple<storage::PropertyId, storage::PropertyValue, storage::PropertyValue>>>
  UpdateProperties(std::map<storage::PropertyId, storage::PropertyValue> &properties) const {
#ifdef MG_ENTERPRISE
    if (branch_ctx() != nullptr) [[unlikely]]
      return BranchUpdateProperties(properties);
#endif
    return impl_.UpdateProperties(properties);
  }

  storage::Result<storage::PropertyValue> RemoveProperty(storage::PropertyId key) {
    return SetProperty(key, storage::PropertyValue());
  }

  storage::Result<std::map<storage::PropertyId, storage::PropertyValue>> ClearProperties() {
#ifdef MG_ENTERPRISE
    if (branch_ctx() != nullptr) [[unlikely]]
      return BranchClearProperties();
#endif
    return impl_.ClearProperties();
  }

  VertexAccessor To() const;

  VertexAccessor From() const;

  /// When edge is deleted and you are accessing To vertex
  /// for_deleted_ flag will in this case be updated properly
  VertexAccessor DeletedEdgeToVertex() const;

  /// When edge is deleted and you are accessing From vertex
  /// for_deleted_ flag will in this case be updated properly
  VertexAccessor DeletedEdgeFromVertex() const;

  bool IsCycle() const;

  int64_t CypherId() const { return impl_.Gid().AsInt(); }

  storage::Gid Gid() const noexcept { return impl_.Gid(); }

  bool operator==(const EdgeAccessor &e) const noexcept { return impl_ == e.impl_; }

  bool operator!=(const EdgeAccessor &e) const noexcept { return !(*this == e); }
#ifdef MG_ENTERPRISE

 private:
  // Non-null iff impl_'s transaction is a branch session's. A base edge's impl_ is its main@fork_ts accessor.
  versioning::BranchContext *branch_ctx() const { return impl_.transaction_->branch_ctx; }

  // Branch reads (edge_accessor.cpp); require branch_ctx() != nullptr.
  bool BranchIsDeleted() const;
  storage::Result<std::map<storage::PropertyId, storage::PropertyValue>> BranchProperties(storage::View view) const;
  storage::Result<storage::PropertyValue> BranchGetProperty(storage::View view, storage::PropertyId key) const;
  storage::Result<uint64_t> BranchGetPropertySize(storage::PropertyId key, storage::View view) const;
  storage::Result<void> BranchReadPropertyValues(storage::OrderedPropertyPaths const &ordered_properties,
                                                 std::span<storage::PropertyValue> out, storage::View view) const;
  // A branch-native edge reads main's vector edge indexes: the branch storage mirrors none.
  std::vector<storage::PropertyId> BranchVectorIndexedProperties() const;

  // Branch writes: forwarders to the BranchContext write resolver.
  storage::Result<storage::PropertyValue> BranchSetProperty(storage::PropertyId key,
                                                            const storage::PropertyValue &value);
  storage::Result<bool> BranchInitProperties(std::map<storage::PropertyId, storage::PropertyValue> &properties);
  storage::Result<std::vector<std::tuple<storage::PropertyId, storage::PropertyValue, storage::PropertyValue>>>
  BranchUpdateProperties(std::map<storage::PropertyId, storage::PropertyValue> &properties) const;
  storage::Result<std::map<storage::PropertyId, storage::PropertyValue>> BranchClearProperties();
#endif
};

}  // namespace memgraph::query

namespace std {

template <>
struct hash<memgraph::query::EdgeAccessor> {
  size_t operator()(const memgraph::query::EdgeAccessor &e) const { return std::hash<decltype(e.impl_)>{}(e.impl_); }
};

}  // namespace std
