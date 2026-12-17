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
#include <functional>
#include <optional>
#include <string>
#include <string_view>

#include <boost/unordered/unordered_flat_map.hpp>

#include "storage/v2/name_id_mapper.hpp"

namespace memgraph::storage {

/// Remembers the ids of the names one unit of work resolves, so a name asked for
/// twice costs one SkipList search rather than two. One worker owns one cache and
/// no other thread touches it, so the lookup needs no atomics.
///
/// Bound to its mapper at construction, which is what lets an entry be kept with no
/// validity check: the same name has different ids in different databases, and a
/// cache cannot reach a mapper it was not built from. Scoped to work that finishes
/// while the mapper is alive, so it never outlives the ids it holds.
class NameLookupCache {
 public:
  explicit NameLookupCache(NameIdMapper &mapper) : mapper_{&mapper} {}

  /// A copy serves the same mapper but starts empty. Copying happens when a query
  /// hands a context to a parallel branch, and carrying the entries over would cost
  /// the whole table per branch to save the few names that branch goes on to use.
  NameLookupCache(const NameLookupCache &other) noexcept : mapper_{other.mapper_} {}

  NameLookupCache &operator=(const NameLookupCache &other) noexcept {
    if (this == &other) return *this;
    mapper_ = other.mapper_;
    ids_.clear();
    return *this;
  }

  NameLookupCache(NameLookupCache &&) = default;
  NameLookupCache &operator=(NameLookupCache &&) = default;
  ~NameLookupCache() = default;

  /// @throw std::bad_alloc if unable to insert a new mapping
  uint64_t NameToId(std::string_view name) {
    if (const auto it = ids_.find(name); it != ids_.end()) [[likely]] {
      return it->second;
    }
    const uint64_t id = mapper_->NameToId(name);
    ids_.emplace(name, id);
    return id;
  }

  /// The id of a name the mapper holds, or nullopt; inserts nothing into the mapper.
  /// An absent name is not remembered, since a later NameToId may insert it.
  std::optional<uint64_t> NameToIdIfExists(std::string_view name) {
    if (const auto it = ids_.find(name); it != ids_.end()) [[likely]] {
      return it->second;
    }
    const auto id = mapper_->NameToIdIfExists(name);
    if (id.has_value()) ids_.emplace(name, *id);
    return id;
  }

  /// The name of an id the mapper holds; asserts on an unknown id, as the mapper does.
  std::string_view IdToName(uint64_t id) { return mapper_->IdToName(id); }

 private:
  struct NameHash {
    using is_transparent = void;

    size_t operator()(std::string_view name) const { return std::hash<std::string_view>{}(name); }
  };

  // Heterogeneous, so looking a name up as anything string-like copies nothing.
  using Ids = boost::unordered_flat_map<std::string, uint64_t, NameHash, std::equal_to<>>;

  NameIdMapper *mapper_;
  Ids ids_;
};

}  // namespace memgraph::storage
