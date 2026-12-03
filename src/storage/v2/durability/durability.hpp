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

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>

#include "storage/v2/config.hpp"
#include "storage/v2/constraints/constraints.hpp"
#include "storage/v2/durability/metadata.hpp"
#include "storage/v2/durability/recovery_type.hpp"
#include "storage/v2/durability/retention_floor.hpp"
#include "storage/v2/durability/wal.hpp"
#include "storage/v2/edge.hpp"
#include "storage/v2/indices/indices.hpp"
#include "storage/v2/name_id_mapper.hpp"
#include "storage/v2/replication/replication_storage_state.hpp"
#include "storage/v2/schema_info.hpp"
#include "storage/v2/vertex.hpp"
#include "utils/skip_list.hpp"

namespace memgraph::storage {
class EdgeMetadataIndex;
}

namespace memgraph::storage::durability {

/// Verifies that the owner of the storage directory is the same user that
/// started the current process. On mismatch, fails startup with an actionable
/// message and `utils::ExitCode::StorageDirectoryOwnerMismatch`.
void VerifyStorageDirectoryOwnerAndProcessUserOrDie(const std::filesystem::path &storage_directory);

// Used to capture the snapshot's data related to durability
struct SnapshotDurabilityInfo {
  explicit SnapshotDurabilityInfo(std::filesystem::path path, std::string uuid, uint64_t const durable_timestamp)
      : path(std::move(path)), uuid(std::move(uuid)), durable_timestamp(durable_timestamp) {}

  std::filesystem::path path;
  std::string uuid;
  uint64_t durable_timestamp;

  auto operator<=>(const SnapshotDurabilityInfo &) const = default;
};

/// Get list of snapshot files with their UUID.
/// @param snapshot_directory Directory containing the Snapshot files.
/// @param uuid UUID of the Snapshot files. If not empty, fetch only Snapshot
/// file with the specified UUID. Otherwise, fetch only Snapshot files in the
/// snapshot_directory.
/// @return List of snapshot files defined with its path and UUID.
std::optional<std::vector<SnapshotDurabilityInfo>> GetSnapshotFiles(const std::filesystem::path &snapshot_directory,
                                                                    std::string_view uuid = "");

/// Deletes snapshot files that were still being written when the process stopped. Must run before any snapshot can be
/// created in `snapshot_directory`, while holding the data directory lock.
void DeleteInterruptedSnapshotFiles(const std::filesystem::path &snapshot_directory);

/// Used to capture a WAL's data related to durability
struct WalDurabilityInfo {
  explicit WalDurabilityInfo(const uint64_t seq_num, const uint64_t from_timestamp, const uint64_t to_timestamp,
                             std::string uuid, std::string epoch_id, std::filesystem::path path)
      : seq_num(seq_num),
        from_timestamp(from_timestamp),
        to_timestamp(to_timestamp),
        uuid(std::move(uuid)),
        epoch_id(std::move(epoch_id)),
        path(std::move(path)) {}

  uint64_t seq_num;
  uint64_t from_timestamp;
  uint64_t to_timestamp;
  std::string uuid;
  std::string epoch_id;
  std::filesystem::path path;

  auto operator<=>(const WalDurabilityInfo &) const = default;
};

/// Get list of WAL files ordered by the sequence number
/// @param wal_directory Directory containing the WAL files.
/// @param uuid UUID of the WAL files. If not empty, fetch only WAL files
/// with the specified UUID. Otherwise, fetch all WAL files in the
/// wal_directory.
/// @param current_seq_num Sequence number of the WAL file which is currently
/// being written. If specified, load only finalized WAL files, i.e. WAL files
/// with seq_num < current_seq_num.
/// @return List of WAL files. Each WAL file is defined with its sequence
/// number, from timestamp, to timestamp and path.
std::optional<std::vector<WalDurabilityInfo>> GetWalFiles(const std::filesystem::path &wal_directory,
                                                          std::string_view uuid = "",
                                                          std::optional<size_t> current_seq_num = {});

/// Checks that WAL file `seq_num`, taken in sequence order, follows `previous_seq_num` (none for the first file)
/// without a gap.
/// @throw RecoveryFailure
void CheckWalSeqNumFollows(std::optional<uint64_t> previous_seq_num, uint64_t seq_num);

bool ValidateDurabilityFile(std::filesystem::directory_entry const &dir_entry);

// Rebuild every piece of derived state from the recovered adjacency
// (vertices + edges). This is the single seam called by every recovery
// route - snapshot load, WAL replay, replica snapshot RPC - so anything
// that is a pure function of the final adjacency (indices, constraints,
// edge-metadata index, ...) belongs here, never inlined into a single
// version loader.
/// @throw RecoveryFailure
void RecoverDerivedState(utils::SkipListDb<Vertex> *vertices, utils::SkipListDb<Edge> *edges,
                         NameIdMapper *name_id_mapper, Indices *indices, Constraints *constraints, Config const &config,
                         RecoveryInfo const &recovery_info, memory::ArenaPool *db_arena_pool,
                         RecoveredIndicesAndConstraints &indices_constraints, EdgeMetadataIndex *edges_metadata,
                         bool properties_on_edges, ProgressCallback const &on_progress = {});

std::optional<ParallelizedSchemaCreationInfo> GetParallelExecInfo(const RecoveryInfo &recovery_info,
                                                                  const Config &config,
                                                                  memory::ArenaPool *db_arena_pool);

#ifdef MG_ENTERPRISE
/// Filled by Recovery::RecoverData when given a recovery bound: what was left out of the recovered state.
struct RecoveryTail {
  /// WAL files, in sequence order, with a delta above the bound. The first may straddle it; replay must skip deltas
  /// already recovered.
  std::vector<std::filesystem::path> wal_files;
  /// Durable timestamp of the newest data recovered (at most the bound).
  uint64_t reached_timestamp{0};
};

/// Per-start history limits for one storage, computed from the branch ledger rather than configured.
struct HistoryBounds {
  /// Keep main recoverable to this durable timestamp.
  uint64_t floor{kNoRetentionFloor};
  /// This start also stops recovery at `floor` and hands back the rest via InMemoryStorage::TakeRecoveryTail.
  bool recover_only_to_floor{false};
};
#endif

struct Recovery {
 public:
  /// Recovers data either from a snapshot and/or WAL files.
  /// With `recovery_history_bound` (branch recovery), recovers the state as of that durable timestamp: the newest
  /// snapshot not past it (else the WAL chain from sequence 0), replaying only transactions up to it. `tail` receives
  /// the rest.
  /// @throw RecoveryFailure
  /// @throw std::bad_alloc
  std::optional<RecoveryInfo> RecoverData(
      utils::UUID &uuid, ReplicationStorageState &repl_storage_state, utils::SkipListDb<Vertex> *vertices,
      utils::SkipListDb<Edge> *edges, EdgeMetadataIndex *edges_metadata, std::atomic<uint64_t> *edge_count,
      NameIdMapper *name_id_mapper, Indices *indices, Constraints *constraints, Config const &config,
      memory::ArenaPool *db_arena_pool, uint64_t *wal_seq_num, EnumStore *enum_store, SharedSchemaTracking *schema_info,
      std::function<std::optional<std::tuple<EdgeRef, EdgeTypeId, Vertex *, Vertex *>>(Gid)> find_edge,
      std::string const &db_name, memgraph::storage::ttl::TTL *ttl,
#ifdef MG_ENTERPRISE
      memgraph::storage::DescriptionStore *description_store,
      std::optional<uint64_t> recovery_history_bound = std::nullopt, RecoveryTail *tail = nullptr);
#else
      memgraph::storage::DescriptionStore *description_store);
#endif

  const std::filesystem::path snapshot_directory_;
  const std::filesystem::path wal_directory_;
};

}  // namespace memgraph::storage::durability
