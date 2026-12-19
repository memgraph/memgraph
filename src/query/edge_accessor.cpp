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

#include "query/edge_accessor.hpp"

#include "query/vertex_accessor.hpp"
#ifdef MG_ENTERPRISE
#include "versioning/branch_engine.hpp"
#include "versioning/branch_of.hpp"
#endif

namespace memgraph::query {

// On the branch storage an endpoint can be a branch-storage overlay, surfaced as its base vertex (BaseIdentity).
VertexAccessor EdgeAccessor::To() const {
#ifdef MG_ENTERPRISE
  if (auto *const branch = versioning::BranchOf(*impl_.transaction_)) [[unlikely]]
    return VertexAccessor(branch->BaseIdentity(impl_.ToVertex()));
#endif
  return VertexAccessor(impl_.ToVertex());
}

VertexAccessor EdgeAccessor::From() const {
#ifdef MG_ENTERPRISE
  if (auto *const branch = versioning::BranchOf(*impl_.transaction_)) [[unlikely]]
    return VertexAccessor(branch->BaseIdentity(impl_.FromVertex()));
#endif
  return VertexAccessor(impl_.FromVertex());
}

/// When edge is deleted and you are accessing To vertex
/// for_deleted_ flag will in this case be updated properly
VertexAccessor EdgeAccessor::DeletedEdgeToVertex() const {
#ifdef MG_ENTERPRISE
  if (auto *const branch = versioning::BranchOf(*impl_.transaction_)) [[unlikely]]
    return VertexAccessor(branch->BaseIdentity(impl_.DeletedEdgeToVertex()));
#endif
  return VertexAccessor(impl_.DeletedEdgeToVertex());
}

/// When edge is deleted and you are accessing From vertex
/// for_deleted_ flag will in this case be updated properly
VertexAccessor EdgeAccessor::DeletedEdgeFromVertex() const {
#ifdef MG_ENTERPRISE
  if (auto *const branch = versioning::BranchOf(*impl_.transaction_)) [[unlikely]]
    return VertexAccessor(branch->BaseIdentity(impl_.DeletedEdgeFromVertex()));
#endif
  return VertexAccessor(impl_.DeletedEdgeFromVertex());
}

bool EdgeAccessor::IsCycle() const { return To() == From(); }

#ifdef MG_ENTERPRISE
storage::Result<std::map<storage::PropertyId, storage::PropertyValue>> EdgeAccessor::BranchProperties(
    storage::View view) const {
  return branch_ctx()->Properties(impl_, view);
}

storage::Result<storage::PropertyValue> EdgeAccessor::BranchGetProperty(storage::View view,
                                                                        storage::PropertyId key) const {
  return branch_ctx()->GetProperty(impl_, key, view);
}

storage::Result<uint64_t> EdgeAccessor::BranchGetPropertySize(storage::PropertyId key, storage::View view) const {
  return branch_ctx()->GetPropertySize(impl_, key, view);
}

storage::Result<void> EdgeAccessor::BranchReadPropertyValues(storage::OrderedPropertyPaths const &ordered_properties,
                                                             std::span<storage::PropertyValue> out,
                                                             storage::View view) const {
  return branch_ctx()->ReadPropertyValues(impl_, ordered_properties, out, view);
}

std::vector<storage::PropertyId> EdgeAccessor::BranchVectorIndexedProperties() const {
  return branch_ctx()->VectorIndexedProperties(impl_);
}

storage::Result<storage::PropertyValue> EdgeAccessor::BranchSetProperty(storage::PropertyId key,
                                                                        const storage::PropertyValue &value) {
  return branch_ctx()->SetProperty(impl_, key, value);
}

storage::Result<bool> EdgeAccessor::BranchInitProperties(
    std::map<storage::PropertyId, storage::PropertyValue> &properties) {
  return branch_ctx()->InitProperties(impl_, properties);
}

storage::Result<std::vector<std::tuple<storage::PropertyId, storage::PropertyValue, storage::PropertyValue>>>
EdgeAccessor::BranchUpdateProperties(std::map<storage::PropertyId, storage::PropertyValue> &properties) const {
  return branch_ctx()->UpdateProperties(impl_, properties);
}

storage::Result<std::map<storage::PropertyId, storage::PropertyValue>> EdgeAccessor::BranchClearProperties() {
  return branch_ctx()->ClearProperties(impl_);
}

bool EdgeAccessor::BranchIsDeleted() const { return branch_ctx()->IsDeleted(impl_); }

#endif
}  // namespace memgraph::query
