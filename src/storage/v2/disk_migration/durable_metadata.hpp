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
#include <filesystem>
#include <optional>
#include <string>
#include <vector>

#include "kvstore/kvstore.hpp"

namespace memgraph::storage {

class DurableMetadata {
 public:
  explicit DurableMetadata(const std::filesystem::path &durability_directory);

  DurableMetadata(const DurableMetadata &) = delete;
  DurableMetadata &operator=(const DurableMetadata &) = delete;
  DurableMetadata &operator=(DurableMetadata &&) = delete;

  DurableMetadata(DurableMetadata &&other) noexcept;

  ~DurableMetadata() = default;

  std::optional<uint64_t> LoadVertexCountIfExists() const;
  std::optional<uint64_t> LoadEdgeCountIfExists() const;
  std::optional<std::vector<std::string>> LoadLabelIndexInfoIfExists() const;
  std::optional<std::vector<std::string>> LoadLabelPropertyIndexInfoIfExists() const;
  std::optional<std::vector<std::string>> LoadTextIndexInfoIfExists() const;
  std::optional<std::vector<std::string>> LoadExistenceConstraintInfoIfExists() const;
  std::optional<std::vector<std::string>> LoadUniqueConstraintInfoIfExists() const;

 private:
  std::optional<uint64_t> LoadPropertyIfExists(const std::string &property) const;
  std::optional<std::vector<std::string>> LoadInfoFromAuxiliaryStorages(const std::string &property) const;

  kvstore::KVStore durability_kvstore_;
};

}  // namespace memgraph::storage
