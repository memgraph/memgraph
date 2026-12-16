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

namespace memgraph::query {

/// Resolving a name is a per-row operation, so these stay inline: an out-of-line call
/// here costs more than the SkipList search the cache exists to avoid.
///
/// Labels, properties and edge types share one id space in the mapper, so one cache
/// answers all three.
inline storage::NameLookupCache &NameCacheOf(ExecutionContext const &context) {
  if (!context.name_cache) [[unlikely]] {
    context.name_cache.emplace(*context.db_accessor->GetStorageAccessor()->GetNameIdMapper());
  }
  return *context.name_cache;
}

inline storage::PropertyId NameToProperty(ExecutionContext const &context, std::string_view name) {
  return storage::PropertyId::FromUint(NameCacheOf(context).NameToId(name));
}

inline storage::LabelId NameToLabel(ExecutionContext const &context, std::string_view name) {
  return storage::LabelId::FromUint(NameCacheOf(context).NameToId(name));
}

inline storage::EdgeTypeId NameToEdgeType(ExecutionContext const &context, std::string_view name) {
  return storage::EdgeTypeId::FromUint(NameCacheOf(context).NameToId(name));
}

/// Resolves only a name the mapper already holds, and interns nothing.
inline std::optional<storage::PropertyId> NameToPropertyIfExists(ExecutionContext const &context,
                                                                 std::string_view name) {
  const auto id = NameCacheOf(context).NameToIdIfExists(name);
  if (!id.has_value()) return std::nullopt;
  return storage::PropertyId::FromUint(*id);
}

}  // namespace memgraph::query
