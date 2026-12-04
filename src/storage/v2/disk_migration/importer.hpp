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
#include <string_view>

#include "storage/v2/config.hpp"

namespace memgraph::storage {
class InMemoryStorage;
}  // namespace memgraph::storage

// Reads a graph left behind by the withdrawn on-disk storage mode so it can be served from memory.
// Read-only: the RocksDB directories are never written to, and the caller archives them once the
// import succeeds.
namespace memgraph::storage::disk_migration {

struct ImportedGraph {
  uint64_t vertices{0};
  uint64_t edges{0};
};

/// Whether the directories named by `config` hold an on-disk graph at all.
bool HasOnDiskGraph(const Config &config);

/// Replays that graph into `storage`, preserving vertex and edge gids.
///
/// Labels, property keys and edge types are carried across by name: the ids baked into the on-disk
/// encoding were handed out by a mapper private to that database, and mean nothing to `storage`.
///
/// @throw utils::BasicException if the on-disk data cannot be read.
ImportedGraph Import(const Config &config, InMemoryStorage &storage);

/// Moves the imported RocksDB directories under `kArchiveDirectory` inside the data directory and
/// answers where they went.
///
/// They are kept rather than deleted: this is the operator's only copy of a format nothing can read
/// any more. Moving them also stops the next startup finding a graph it would import a second time.
///
/// @throw utils::BasicException if a directory cannot be moved.
std::filesystem::path Archive(const Config &config);

constexpr std::string_view kArchiveDirectory = "migrated_on_disk_storage";

}  // namespace memgraph::storage::disk_migration
