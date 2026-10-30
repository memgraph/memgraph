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
#include <expected>
#include <filesystem>
#include <string>

#include "replication/epoch.hpp"
#include "storage/v2/config.hpp"
#include "storage/v2/description_store.hpp"
#include "storage/v2/durability/metadata.hpp"
#include "storage/v2/edge.hpp"
#include "storage/v2/edge_metadata_index.hpp"
#include "storage/v2/enum_store.hpp"
#include "storage/v2/indices/indices.hpp"
#include "storage/v2/name_id_mapper.hpp"
#include "storage/v2/schema_info.hpp"
#include "storage/v2/snapshot_progress.hpp"
#include "storage/v2/transaction.hpp"
#include "storage/v2/ttl.hpp"
#include "storage/v2/vertex.hpp"
#include "utils/file_locker.hpp"
#include "utils/join_vector.hpp"
#include "utils/observer.hpp"
#include "utils/skip_list.hpp"

namespace memgraph::storage::durability {

/// Structure used to hold information about a snapshot.
struct SnapshotInfo {
  static constexpr uint64_t kInvalidOffset = 0u;

  uint64_t offset_edges;
  uint64_t offset_vertices;
  uint64_t offset_indices;
  uint64_t offset_edge_indices{kInvalidOffset};
  uint64_t offset_constraints;
  uint64_t offset_mapper;
  uint64_t offset_enums{kInvalidOffset};
  uint64_t offset_epoch_history;
  uint64_t offset_metadata;
  uint64_t offset_edge_batches{kInvalidOffset};
  uint64_t offset_vertex_batches{kInvalidOffset};
  uint64_t offset_ttl{kInvalidOffset};
  uint64_t offset_descriptions{kInvalidOffset};

  std::string uuid;
  std::string epoch_id;
  uint64_t start_timestamp;
  uint64_t durable_timestamp;
  uint64_t edges_count;
  uint64_t vertices_count;
  uint64_t num_committed_txns{0};
};

/// Structure used to hold information about the snapshot that has been
/// recovered.
struct RecoveredSnapshot {
  SnapshotInfo snapshot_info;
  RecoveryInfo recovery_info;
  RecoveredIndicesAndConstraints indices_constraints;
  // TODO: RecoveredTTL
};

/// Function used to read information about the snapshot file.
/// @throw RecoveryFailure
SnapshotInfo ReadSnapshotInfo(const std::filesystem::path &path);

bool OverwriteSnapshotUUID(std::filesystem::path const &path, utils::UUID const &uuid);

/// Function used to load the snapshot data into the storage.
/// @throw RecoveryFailure
RecoveredSnapshot LoadSnapshot(std::filesystem::path const &path, utils::SkipListDb<Vertex> *vertices,
                               utils::SkipListDb<Edge> *edges, EdgeMetadataIndex *edges_metadata,
                               std::deque<std::pair<std::string, uint64_t>> *epoch_history,
                               NameIdMapper *name_id_mapper, std::atomic<uint64_t> *edge_count, Config const &config,
                               memgraph::storage::EnumStore *enum_store,
                               memgraph::storage::SharedSchemaTracking *schema_info, memgraph::storage::ttl::TTL *ttl,
                               memgraph::storage::DescriptionStore *description_store,
                               ProgressCallback const &on_progress = {});

using OldSnapshotFiles = std::vector<std::pair<uint64_t, std::filesystem::path>>;

auto EnsureRetentionCountSnapshotsExist(const std::filesystem::path &snapshot_directory, const std::string &uuid,
                                        const std::string &current_snapshot_path, utils::FileRetainer *file_retainer,
                                        Storage *storage
#ifdef MG_ENTERPRISE
                                        ,
                                        std::optional<uint64_t> retention_floor
#endif
                                        ) -> OldSnapshotFiles;

#ifdef MG_ENTERPRISE
// With a `retention_floor`, the newest snapshot whose timestamp is at or below it is kept in addition to the
// retention count (and stays at the front of `old_snapshot_files`).
void DeleteOldSnapshotFiles(OldSnapshotFiles &old_snapshot_files, uint64_t snapshot_retention_count,
                            utils::FileRetainer *file_retainer, std::optional<uint64_t> retention_floor = std::nullopt);
#else
void DeleteOldSnapshotFiles(OldSnapshotFiles &old_snapshot_files, uint64_t snapshot_retention_count,
                            utils::FileRetainer *file_retainer);
#endif

void EnsureNecessaryWalFilesExist(const std::filesystem::path &wal_directory, const std::string &uuid,
                                  OldSnapshotFiles const &old_snapshot_files, const Transaction *const transaction,
                                  utils::FileRetainer *file_retainer
#ifdef MG_ENTERPRISE
                                  ,
                                  std::optional<uint64_t> retention_floor
#endif
);

/// Why `CreateSnapshot` didn't create a snapshot. Either way no partial snapshot is left behind.
enum class SnapshotCreationError : uint8_t {
  kAborted,       ///< Aborted, or a snapshot file couldn't be opened or written.
  kNoSpaceLeft,   ///< The disk ran out of space or quota.
  kRenameFailed,  ///< The complete snapshot couldn't be renamed from its temporary name to its final name.
};

std::expected<std::filesystem::path, SnapshotCreationError> CreateSnapshot(
    Storage *storage, Transaction *transaction, const std::filesystem::path &snapshot_directory,
    const std::filesystem::path &wal_directory, utils::SkipListDb<Vertex> *vertices, utils::SkipListDb<Edge> *edges,
    utils::UUID const &uuid, std::string epoch_id, std::deque<std::pair<std::string, uint64_t>> epoch_history,
    utils::FileRetainer *file_retainer, std::atomic_bool *abort_snapshot = nullptr,
    SnapshotProgress *progress = nullptr, std::string_view trigger = "periodic");

}  // namespace memgraph::storage::durability
