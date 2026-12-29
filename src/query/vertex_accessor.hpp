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
#include <type_traits>
#include <vector>

#include "query/expanded_edges.hpp"
#include "storage/v2/vertex_accessor.hpp"
#ifdef MG_ENTERPRISE
#include "storage/v2/transaction.hpp"

namespace memgraph::versioning {
class BranchContext;
}  // namespace memgraph::versioning
#endif

namespace memgraph::query {

class EdgeAccessor;

class VertexAccessor final {
 public:
  storage::VertexAccessor impl_;

  explicit VertexAccessor(storage::VertexAccessor impl) : impl_(impl) {}

  bool IsVisible(storage::View view) const { return impl_.IsVisible(view); }

  bool IsDeleted() const {
#ifdef MG_ENTERPRISE
    if (branch_ctx() != nullptr) [[unlikely]]
      return BranchIsDeleted();
#endif
    return impl_.vertex_->deleted();
  }

  auto Labels(storage::View view) const {
#ifdef MG_ENTERPRISE
    if (BranchedRead()) [[unlikely]]
      return BranchLabels(view);
#endif
    return impl_.Labels(view);
  }

  storage::Result<bool> AddLabel(storage::LabelId label) {
#ifdef MG_ENTERPRISE
    if (branch_ctx() != nullptr) [[unlikely]]
      return BranchAddLabel(label);
#endif
    return impl_.AddLabel(label);
  }

  storage::Result<bool> RemoveLabel(storage::LabelId label) {
#ifdef MG_ENTERPRISE
    if (branch_ctx() != nullptr) [[unlikely]]
      return BranchRemoveLabel(label);
#endif
    return impl_.RemoveLabel(label);
  }

  storage::Result<bool> HasLabel(storage::View view, storage::LabelId label) const {
#ifdef MG_ENTERPRISE
    if (BranchedRead()) [[unlikely]]
      return BranchHasLabel(view, label);
#endif
    return impl_.HasLabel(label, view);
  }

  storage::Result<bool> HasAnyLabel(storage::View view) const {
#ifdef MG_ENTERPRISE
    if (BranchedRead()) [[unlikely]]
      return BranchHasAnyLabel(view);
#endif
    return impl_.HasAnyLabel(view);
  }

  auto Properties(storage::View view) const {
#ifdef MG_ENTERPRISE
    if (BranchedRead()) [[unlikely]]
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
    if (BranchedRead()) [[unlikely]]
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
    if (BranchedRead()) [[unlikely]]
      return BranchGetPropertySize(key, view);
#endif
    return impl_.GetPropertySize(key, view);
  }

  template <storage::EmbeddingRead kEmbeddings>
  storage::Result<void> ReadPropertyValues(storage::OrderedPropertyPaths const &ordered_properties,
                                           std::span<storage::PropertyValue> out, storage::View view) const {
#ifdef MG_ENTERPRISE
    // On a branch every slot holds a value, never an index reference.
    if (branch_ctx() != nullptr) [[unlikely]] {
      return BranchedRead() ? BranchReadPropertyValues(ordered_properties, out, view)
                            : impl_.ReadPropertyValues<storage::EmbeddingRead::Value>(ordered_properties, out, view);
    }
#endif
    return impl_.ReadPropertyValues<kEmbeddings>(ordered_properties, out, view);
  }

  // The Bolt encoder omits these when storage.omit_vector_index_properties_on_return is set.
  std::vector<storage::PropertyId> VectorIndexedProperties(std::span<storage::LabelId const> labels) const {
#ifdef MG_ENTERPRISE
    if (branch_ctx() != nullptr) [[unlikely]]
      return BranchVectorIndexedProperties(labels);
#endif
    return impl_.VectorIndexedProperties(labels);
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

  /// The edges of this vertex, as a range that builds each accessor when it is looked at. See
  /// `ExpandedEdges`.
  ///
  /// The read itself is not deferred. The edges are read and the vertex's lock released before any
  /// of these returns, so what a concurrent writer can do to the result is what it could do to an
  /// array of accessors.
  storage::Result<ExpandedEdgesResult> InEdges(storage::View view, const std::vector<storage::EdgeTypeId> &edge_types,
                                               storage::HopsLimit *hops_limit = nullptr) const;

  storage::Result<ExpandedEdgesResult> InEdges(storage::View view, const std::vector<storage::EdgeTypeId> &edge_types,
                                               const VertexAccessor &dest,
                                               storage::HopsLimit *hops_limit = nullptr) const;

  storage::Result<ExpandedEdgesResult> OutEdges(storage::View view, const std::vector<storage::EdgeTypeId> &edge_types,
                                                storage::HopsLimit *hops_limit = nullptr) const;

  storage::Result<ExpandedEdgesResult> OutEdges(storage::View view, const std::vector<storage::EdgeTypeId> &edge_types,
                                                const VertexAccessor &dest,
                                                storage::HopsLimit *hops_limit = nullptr) const;

  storage::Result<ExpandedEdgesResult> InEdges(storage::View view) const;

  storage::Result<ExpandedEdgesResult> OutEdges(storage::View view) const;

  storage::Result<size_t> InDegree(storage::View view) const {
#ifdef MG_ENTERPRISE
    if (branch_ctx() != nullptr) [[unlikely]]
      return BranchDegree(storage::EdgeDirection::IN, view);
#endif
    return impl_.InDegree(view);
  }

  storage::Result<size_t> OutDegree(storage::View view) const {
#ifdef MG_ENTERPRISE
    if (branch_ctx() != nullptr) [[unlikely]]
      return BranchDegree(storage::EdgeDirection::OUT, view);
#endif
    return impl_.OutDegree(view);
  }

  int64_t CypherId() const { return impl_.Gid().AsInt(); }

  storage::Gid Gid() const noexcept { return impl_.Gid(); }

  bool operator==(const VertexAccessor &v) const noexcept {
    static_assert(noexcept(impl_ == v.impl_));
    return impl_ == v.impl_;
  }

  bool operator!=(const VertexAccessor &v) const noexcept { return !(*this == v); }
#ifdef MG_ENTERPRISE

 private:
  // Non-null iff impl_'s transaction is a branch session's; a base vertex's impl_ is its main@fork_ts accessor.
  versioning::BranchContext *branch_ctx() const { return impl_.transaction_->branch_ctx; }

  // Only a branched base vertex needs the branch engine; any other vertex of a branch session (unbranched base,
  // branch-storage native) reads as stock does.
  bool BranchedRead() const { return branch_ctx() != nullptr && impl_.vertex_->branched(); }

  // Out-of-line branch reads; reached only when branch_ctx() != nullptr.
  storage::Result<storage::VertexKey> BranchLabels(storage::View view) const;
  storage::Result<bool> BranchHasLabel(storage::View view, storage::LabelId label) const;
  storage::Result<bool> BranchHasAnyLabel(storage::View view) const;
  storage::Result<std::map<storage::PropertyId, storage::PropertyValue>> BranchProperties(storage::View view) const;
  storage::Result<storage::PropertyValue> BranchGetProperty(storage::View view, storage::PropertyId key) const;
  storage::Result<uint64_t> BranchGetPropertySize(storage::PropertyId key, storage::View view) const;
  storage::Result<void> BranchReadPropertyValues(storage::OrderedPropertyPaths const &ordered_properties,
                                                 std::span<storage::PropertyValue> out, storage::View view) const;
  storage::Result<size_t> BranchDegree(storage::EdgeDirection direction, storage::View view) const;
  // A branch-native vertex reads main's vector indexes: the branch storage mirrors none.
  std::vector<storage::PropertyId> BranchVectorIndexedProperties(std::span<storage::LabelId const> labels) const;

  // Branch writes: forwarders to the BranchContext, which writes a base vertex's overlay and a native vertex
  // directly. A write to a vertex the branch deleted fails with DELETED_OBJECT.
  storage::Result<bool> BranchAddLabel(storage::LabelId label);
  storage::Result<bool> BranchRemoveLabel(storage::LabelId label);
  storage::Result<storage::PropertyValue> BranchSetProperty(storage::PropertyId key,
                                                            const storage::PropertyValue &value);
  storage::Result<bool> BranchInitProperties(std::map<storage::PropertyId, storage::PropertyValue> &properties);
  storage::Result<std::vector<std::tuple<storage::PropertyId, storage::PropertyValue, storage::PropertyValue>>>
  BranchUpdateProperties(std::map<storage::PropertyId, storage::PropertyValue> &properties) const;
  storage::Result<std::map<storage::PropertyId, storage::PropertyValue>> BranchClearProperties();

  bool BranchIsDeleted() const;
#endif
};

static_assert(std::is_trivially_copyable<VertexAccessor>::value,
              "VertexAccessor must be trivially copyable to be used in hash tables");

#ifdef MG_ENTERPRISE
// The branch context is reached through the transaction, so the accessors stay the storage accessors' size.
static_assert(sizeof(VertexAccessor) == sizeof(storage::VertexAccessor));
static_assert(sizeof(EdgeAccessor) == sizeof(storage::EdgeAccessor));
static_assert(sizeof(ExpandedEdges) == sizeof(storage::ExpandedEdges));
#endif

}  // namespace memgraph::query

namespace std {
template <>
struct hash<memgraph::query::VertexAccessor> {
  size_t operator()(const memgraph::query::VertexAccessor &v) const { return std::hash<decltype(v.impl_)>{}(v.impl_); }
};

}  // namespace std
