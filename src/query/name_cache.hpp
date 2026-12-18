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

#include <string_view>

#include "query/context.hpp"
#include "query/db_accessor.hpp"
#include "storage/v2/id_types.hpp"
#include "utils/logging.hpp"

namespace memgraph::query {

/// Resolves the names one query uses, through its cache.
///
/// Carries the cache rather than the context it lives on, so a caller that only needs
/// to resolve a name does not have to be handed the whole execution context.
///
/// The cache is optional: constant folding evaluates expressions with no query behind
/// them, and resolves a name once rather than per row. A resolver built without one
/// goes to the mapper, which is where every name resolution went before the cache
/// existed. Holding that choice here keeps it out of the call sites.
///
/// A resolver built from a context with no accessor can resolve nothing, because the
/// mapper it would otherwise reach belongs to a storage that context never opened. A
/// graph-free query builds an evaluator and never asks it for a name, so reaching one
/// of these is a caller that skipped its own check for an accessor.
///
/// Everything is inline because resolving a name is a per-row operation, and an
/// out-of-line call costs more than the SkipList search the cache exists to avoid.
class NameResolver {
 public:
  NameResolver() = default;

  NameResolver(DbAccessor *dba, storage::NameLookupCache *cache) : dba_{dba}, cache_{cache} {}

  /// The cache itself, for handing to something that cannot take a resolver.
  [[nodiscard]] storage::NameLookupCache *Cache() const { return cache_; }

  /// Labels, properties and edge types share one id space in the mapper, so one cache
  /// answers all three.
  storage::PropertyId ToProperty(std::string_view name) const { return storage::PropertyId::FromUint(ToId(name)); }

  storage::LabelId ToLabel(std::string_view name) const { return storage::LabelId::FromUint(ToId(name)); }

  storage::EdgeTypeId ToEdgeType(std::string_view name) const { return storage::EdgeTypeId::FromUint(ToId(name)); }

  /// The name of an id, as a view of the mapper's own string.
  std::string_view LabelName(storage::LabelId label) const { return ToName(label.AsUint()); }

  std::string_view PropertyName(storage::PropertyId property) const { return ToName(property.AsUint()); }

  std::string_view EdgeTypeName(storage::EdgeTypeId edge_type) const { return ToName(edge_type.AsUint()); }

  /// The id of a name the mapper already holds, interning nothing.
  std::optional<storage::PropertyId> ToPropertyIfExists(std::string_view name) const {
    if (cache_ == nullptr) [[unlikely]] {
      MG_ASSERT(dba_ != nullptr, "Resolving a name needs a cache or an accessor");
      return dba_->NameToPropertyIfExists(name);
    }
    const auto id = cache_->NameToIdIfExists(name);
    if (!id.has_value()) return std::nullopt;
    return storage::PropertyId::FromUint(*id);
  }

 private:
  std::string_view ToName(uint64_t id) const {
    if (cache_ == nullptr) [[unlikely]] {
      MG_ASSERT(dba_ != nullptr, "Resolving a name needs a cache or an accessor");
      return dba_->GetStorageAccessor()->GetNameIdMapper()->IdToName(id);
    }
    return cache_->IdToName(id);
  }

  uint64_t ToId(std::string_view name) const {
    if (cache_ == nullptr) [[unlikely]] {
      MG_ASSERT(dba_ != nullptr, "Resolving a name needs a cache or an accessor");
      return dba_->GetStorageAccessor()->GetNameIdMapper()->NameToId(name);
    }
    return cache_->NameToId(name);
  }

  DbAccessor *dba_{nullptr};
  storage::NameLookupCache *cache_{nullptr};
};

/// Binds the query's cache once, here rather than on each lookup, because a context is
/// built before it has an accessor and a graph-free query never gets one.
///
/// A parallel branch runs on its own copy of the context, so no two threads reach one
/// cache. Anything callable from a thread the query did not create, such as the
/// procedure API, must not use this.
inline NameResolver ResolverOf(ExecutionContext const &context) {
  if (context.db_accessor == nullptr) [[unlikely]]
    return NameResolver{nullptr, nullptr};
  if (!context.name_cache) [[unlikely]] {
    context.name_cache.emplace(*context.db_accessor->GetStorageAccessor()->GetNameIdMapper());
  }
  return NameResolver{context.db_accessor, &*context.name_cache};
}

inline storage::PropertyId NameToProperty(ExecutionContext const &context, std::string_view name) {
  return ResolverOf(context).ToProperty(name);
}

inline storage::LabelId NameToLabel(ExecutionContext const &context, std::string_view name) {
  return ResolverOf(context).ToLabel(name);
}

inline storage::EdgeTypeId NameToEdgeType(ExecutionContext const &context, std::string_view name) {
  return ResolverOf(context).ToEdgeType(name);
}

inline std::string_view NameOf(ExecutionContext const &context, storage::LabelId label) {
  return ResolverOf(context).LabelName(label);
}

inline std::string_view NameOf(ExecutionContext const &context, storage::PropertyId property) {
  return ResolverOf(context).PropertyName(property);
}

inline std::string_view NameOf(ExecutionContext const &context, storage::EdgeTypeId edge_type) {
  return ResolverOf(context).EdgeTypeName(edge_type);
}

}  // namespace memgraph::query
