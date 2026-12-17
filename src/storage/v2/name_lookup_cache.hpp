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

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>

#include <boost/unordered/unordered_flat_map.hpp>

#include "storage/v2/name_id_mapper.hpp"

namespace memgraph::storage {

/// Remembers the ids and names one unit of work resolves, so a name or id asked for
/// twice costs one SkipList search rather than two. One worker owns one cache and
/// no other thread touches it, so the lookup needs no atomics.
///
/// Both maps hold views of the mapper's own strings, so a lookup copies no string.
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
    names_.clear();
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
    const auto [id, stored] = mapper_->NameToIdAndName(name);
    ids_.emplace(stored, id);
    return id;
  }

  /// The id of a name the mapper holds, or nullopt; inserts nothing into the mapper.
  /// An absent name is not remembered, since a later NameToId may insert it.
  std::optional<uint64_t> NameToIdIfExists(std::string_view name) {
    if (const auto it = ids_.find(name); it != ids_.end()) [[likely]] {
      return it->second;
    }
    const auto found = mapper_->NameToIdAndNameIfExists(name);
    if (!found.has_value()) return std::nullopt;
    ids_.emplace(found->second, found->first);
    return found->first;
  }

  /// The name of an id the mapper holds; asserts on an unknown id, as the mapper does.
  std::string_view IdToName(uint64_t id) {
    if (const auto it = names_.find(id); it != names_.end()) [[likely]] {
      return it->second;
    }
    const std::string_view name = mapper_->IdToName(id);
    names_.emplace(id, name);
    return name;
  }

 private:
  // Keys and names are views of the mapper's strings, never of the caller's.
  using Ids = boost::unordered_flat_map<std::string_view, uint64_t>;
  using Names = boost::unordered_flat_map<uint64_t, std::string_view>;

  NameIdMapper *mapper_;
  Ids ids_;
  Names names_;
};

/// Where a stored value's map keys get their names: the query's cache, or the mapper
/// itself for work with no query behind it.
class NameSource {
 public:
  NameSource(std::nullptr_t) {}  // NOLINT(google-explicit-constructor)

  NameSource(NameIdMapper *mapper) : mapper_{mapper} {}  // NOLINT(google-explicit-constructor)

  NameSource(NameLookupCache *cache) : cache_{cache} {}  // NOLINT(google-explicit-constructor)

  /// The cache when it is set, else the mapper.
  NameSource(NameLookupCache *cache, NameIdMapper *mapper) : cache_{cache}, mapper_{mapper} {}

  explicit operator bool() const { return cache_ != nullptr || mapper_ != nullptr; }

  std::string_view IdToName(uint64_t id) const {
    if (cache_ != nullptr) return cache_->IdToName(id);
    return mapper_->IdToName(id);
  }

 private:
  NameLookupCache *cache_{nullptr};
  NameIdMapper *mapper_{nullptr};
};

}  // namespace memgraph::storage
