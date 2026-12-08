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

#include <charconv>
#include <string>
#include <vector>

#include "kvstore/kvstore.hpp"
#include "storage/v2/disk_migration/durable_metadata.hpp"
#include "utils/file.hpp"
#include "utils/logging.hpp"
#include "utils/string.hpp"

namespace {
constexpr const char *kVertexCountDescr = "vertex_count";
constexpr const char *kEdgeCountDescr = "edge_count";
constexpr const char *kLabelIndexStr = "label_index";
constexpr const char *kLabelPropertyIndexStr = "label_property_index";
constexpr const char *kTextIndexStr = "text_index";
constexpr const char *kExistenceConstraintsStr = "existence_constraints";
constexpr const char *kUniqueConstraintsStr = "unique_constraints";
}  // namespace

namespace memgraph::storage {

DurableMetadata::DurableMetadata(const std::filesystem::path &durability_directory)
    : durability_kvstore_(kvstore::KVStore(durability_directory)) {
  MG_ASSERT(utils::DirExists(durability_directory), "Durability directory for saving disk metadata does not exist.");
}

DurableMetadata::DurableMetadata(DurableMetadata &&other) noexcept
    : durability_kvstore_(std::move(other.durability_kvstore_)) {}

std::optional<uint64_t> DurableMetadata::LoadVertexCountIfExists() const {
  return LoadPropertyIfExists(kVertexCountDescr);
}

std::optional<uint64_t> DurableMetadata::LoadEdgeCountIfExists() const { return LoadPropertyIfExists(kEdgeCountDescr); }

std::optional<uint64_t> DurableMetadata::LoadPropertyIfExists(const std::string &property) const {
  if (auto count = durability_kvstore_.Get(property); count.has_value()) {
    auto last_count = count.value();
    uint64_t count_to_return{0U};
    if (std::from_chars(last_count.data(), last_count.data() + last_count.size(), count_to_return).ec == std::errc()) {
      return count_to_return;
    }
  }
  return {};
}

std::optional<std::vector<std::string>> DurableMetadata::LoadLabelIndexInfoIfExists() const {
  return LoadInfoFromAuxiliaryStorages(kLabelIndexStr);
}

std::optional<std::vector<std::string>> DurableMetadata::LoadLabelPropertyIndexInfoIfExists() const {
  return LoadInfoFromAuxiliaryStorages(kLabelPropertyIndexStr);
}

std::optional<std::vector<std::string>> DurableMetadata::LoadTextIndexInfoIfExists() const {
  return LoadInfoFromAuxiliaryStorages(kTextIndexStr);
}

std::optional<std::vector<std::string>> DurableMetadata::LoadExistenceConstraintInfoIfExists() const {
  return LoadInfoFromAuxiliaryStorages(kExistenceConstraintsStr);
}

std::optional<std::vector<std::string>> DurableMetadata::LoadUniqueConstraintInfoIfExists() const {
  return LoadInfoFromAuxiliaryStorages(kUniqueConstraintsStr);
}

std::optional<std::vector<std::string>> DurableMetadata::LoadInfoFromAuxiliaryStorages(
    const std::string &property) const {
  if (auto maybe_props = durability_kvstore_.Get(property); maybe_props.has_value()) {
    return utils::Split(maybe_props.value(), "|");
  }
  return {};
}

}  // namespace memgraph::storage
