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
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include "storage/v2/name_id_mapper.hpp"

namespace memgraph::storage {

/// Counts every lookup that reaches the mapper, so a test can tell a cached name from one
/// resolved again. Install it on a fresh storage, before any data.
class CountingNameIdMapper : public NameIdMapper {
 public:
  uint64_t NameToId(std::string_view name) override {
    ++name_to_id;
    return NameIdMapper::NameToId(name);
  }

  std::optional<uint64_t> NameToIdIfExists(std::string_view name) const override {
    ++name_to_id;
    return NameIdMapper::NameToIdIfExists(name);
  }

  std::pair<uint64_t, std::string_view> NameToIdAndName(std::string_view name) override {
    ++name_to_id;
    return NameIdMapper::NameToIdAndName(name);
  }

  std::optional<std::pair<uint64_t, std::string_view>> NameToIdAndNameIfExists(std::string_view name) const override {
    ++name_to_id;
    return NameIdMapper::NameToIdAndNameIfExists(name);
  }

  const std::string &IdToName(uint64_t id) override {
    ++id_to_name;
    return NameIdMapper::IdToName(id);
  }

  uint64_t Lookups() const { return name_to_id + id_to_name; }

  mutable uint64_t name_to_id{0};
  uint64_t id_to_name{0};
};

}  // namespace memgraph::storage
