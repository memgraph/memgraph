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

#include <spdlog/spdlog.h>
#include <sys/stat.h>
#include <unistd.h>
#include <range/v3/all.hpp>

#include <cerrno>
#include <cstring>

#include <fmt/format.h>

#include <algorithm>
#include <optional>
#include <ranges>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "flags/experimental.hpp"
#include "replication/epoch.hpp"
#include "storage/v2/durability/durability.hpp"
#include "storage/v2/durability/metadata.hpp"
#include "storage/v2/durability/paths.hpp"
#include "storage/v2/durability/snapshot.hpp"
#include "storage/v2/durability/wal.hpp"
#include "storage/v2/edge.hpp"
#include "storage/v2/edge_metadata_index.hpp"
#include "storage/v2/indices/active_indices_updater.hpp"
#include "storage/v2/inmemory/edge_property_index.hpp"
#include "storage/v2/inmemory/edge_type_index.hpp"
#include "storage/v2/inmemory/edge_type_property_index.hpp"
#include "storage/v2/inmemory/label_index.hpp"
#include "storage/v2/inmemory/label_property_index.hpp"
#include "storage/v2/inmemory/unique_constraints.hpp"
#include "storage/v2/inmemory/vertex_property_index.hpp"
#include "storage/v2/name_id_mapper.hpp"
#include "utils/exit_codes.hpp"
#include "utils/file_owner.hpp"
#include "utils/logging.hpp"
#include "utils/memory_tracker.hpp"
#include "utils/message.hpp"
#include "utils/startup_failure.hpp"

#include "fmt/format.h"

namespace r = ranges;

struct PropertyPathFormatter {
  std::span<memgraph::storage::PropertyPath const> data;
  memgraph::storage::NameIdMapper *name_mapper;
};

template <>
class fmt::formatter<PropertyPathFormatter> {
 public:
  constexpr auto parse(format_parse_context &ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const PropertyPathFormatter &wrapper, FormatContext &ctx) const {
    auto out = ctx.out();
    bool first_path = true;

    for (auto const &path : wrapper.data) {
      if (!first_path) out = fmt::format_to(out, ", ");
      first_path = false;

      bool first_id = true;
      for (auto const &prop_id : path) {
        if (!first_id) out = fmt::format_to(out, ".");
        first_id = false;
        out = fmt::format_to(out, "{}", wrapper.name_mapper->IdToName(prop_id.AsUint()));
      }
    }
    return out;
  }
};

namespace memgraph::storage::durability {

void VerifyStorageDirectoryOwnerAndProcessUserOrDie(const std::filesystem::path &storage_directory) {
  // Get the process user ID.
  auto process_euid = geteuid();

  // Get the data directory owner ID.
  struct stat statbuf;
  auto ret = stat(storage_directory.c_str(), &statbuf);
  if (ret != 0 && errno == ENOENT) {
    // The directory doesn't currently exist.
    return;
  }
  MG_ASSERT(ret == 0, "Couldn't get stat for '{}' because of: {} ({})", storage_directory, strerror(errno), errno);
  auto directory_owner = statbuf.st_uid;

  auto fact = utils::OwnerMismatchFact(storage_directory, process_euid, directory_owner);
  if (!fact) return;

  // The storage layer writes throughout the data directory, so ownership is
  // required (not just write access): the advice is the strict variant.
  utils::FailStartup(
      utils::ExitCode::StorageDirectoryOwnerMismatch,
      fmt::format("{} Please start the process as user {}!", *fact, utils::UsernameFor(directory_owner)));
}

bool ValidateDurabilityFile(std::filesystem::directory_entry const &dir_entry) {
  auto const &path = dir_entry.path();
  if (!dir_entry.is_regular_file()) {
    spdlog::trace("{} is not a regular file", path);
    return false;
  }

  if (!utils::HasReadAccess(path)) {
    spdlog::warn("Skipping durability file '{}' because it is not readable, check file ownership and read permissions!",
                 path);
    return false;
  }

  return true;
}

std::optional<std::vector<SnapshotDurabilityInfo>> GetSnapshotFiles(const std::filesystem::path &snapshot_directory,
                                                                    const std::string_view uuid) {
  std::vector<SnapshotDurabilityInfo> snapshot_files;
  if (!utils::DirExists(snapshot_directory)) {
    spdlog::error("Snapshot directory {} doesn't exist", snapshot_directory);
    return snapshot_files;
  }

  std::error_code error_code;
  for (const auto &item : std::filesystem::directory_iterator(snapshot_directory, error_code)) {
    if (!ValidateDurabilityFile(item) || IsSnapshotTmpFile(item.path())) continue;

    try {
      auto info = ReadSnapshotInfo(item.path());
      if (uuid.empty() || info.uuid == uuid) {
        snapshot_files.emplace_back(item.path(), std::move(info.uuid), info.durable_timestamp);
      } else {
        spdlog::warn("Skipping snapshot file '{}' because UUIDs does not match!", item.path());
      }
    } catch (const RecoveryFailure &e) {
      spdlog::error("Couldn't read snapshot info in GetSnapshotFiles for file {}: {}", e.what(), item.path());
    }
  }
  if (error_code) {
    spdlog::error("Couldn't recover data because an error occurred: {}!", error_code.message());
    return std::nullopt;
  }

  std::ranges::sort(snapshot_files);
  return snapshot_files;
}

void DeleteInterruptedSnapshotFiles(const std::filesystem::path &snapshot_directory) {
  if (!utils::DirExists(snapshot_directory)) return;
  std::error_code error_code;
  for (const auto &item : std::filesystem::directory_iterator(snapshot_directory, error_code)) {
    if (!item.is_regular_file() || !IsSnapshotTmpFile(item.path())) continue;
    spdlog::warn("Deleting interrupted snapshot file {}", item.path());
    std::error_code remove_error_code;
    std::filesystem::remove(item.path(), remove_error_code);
    if (remove_error_code) {
      spdlog::warn("Couldn't delete interrupted snapshot file {}: {}", item.path(), remove_error_code.message());
    }
  }
  if (error_code) {
    spdlog::warn("Couldn't list snapshot directory {} to delete interrupted snapshot files: {}",
                 snapshot_directory,
                 error_code.message());
  }
}

std::optional<std::vector<WalDurabilityInfo>> GetWalFiles(const std::filesystem::path &wal_directory,
                                                          const std::string_view uuid,
                                                          const std::optional<size_t> current_seq_num) {
  std::vector<WalDurabilityInfo> wal_files;
  if (!utils::DirExists(wal_directory)) {
    spdlog::error("WAL directory {} doesn't exist", wal_directory);
    return wal_files;
  }

  // There could be multiple "current" WAL files, the "_current" tag just means that the previous session didn't
  // finalize. We cannot skip based on name, will be able to skip based on invalid data or sequence number, so the
  // actual current wal will be skipped

  std::error_code error_code;

  for (const auto &item : std::filesystem::directory_iterator(wal_directory, error_code)) {
    if (!ValidateDurabilityFile(item)) continue;

    try {
      auto header = ReadWalHeader(item.path());
      if ((!uuid.empty() && header.uuid != uuid) || (current_seq_num && header.seq_num >= *current_seq_num)) {
        spdlog::trace("Wal file {} won't be used. UUID: {}. Header UUID: {}. Current seq num: {}. Header seq num: {}.",
                      item.path(),
                      uuid,
                      header.uuid,
                      current_seq_num,
                      header.seq_num);
        continue;
      }

      // A file holding no complete transaction has no timestamps to offer, and ReadWalContents throwing for it is
      // how it gets dropped here.
      auto info = ReadWalContents(item.path(), std::move(header));

      spdlog::trace(
          "Read wal file {} with following info: storage_uuid: {}, epoch id: {}, from timestamp {}, to_timestamp "
          "{}, "
          "sequence "
          "number {}.",
          item.path(),
          info.uuid,
          info.epoch_id,
          info.from_timestamp,
          info.to_timestamp,
          info.seq_num);
      wal_files.emplace_back(info.seq_num,
                             info.from_timestamp,
                             info.to_timestamp,
                             std::move(info.uuid),
                             std::move(info.epoch_id),
                             item.path());
      spdlog::trace("Wal file {} will be used.", item.path());
    } catch (const RecoveryFailure &e) {
      spdlog::warn("Failed to read WAL file {}. Error: {}", item.path(), e.what());
    }
  }

  if (error_code) {
    spdlog::error("Couldn't recover data because an error occurred: {}!", error_code.message());
    return std::nullopt;
  }
  std::ranges::sort(wal_files);
  return wal_files;
}

// Function used to recover all discovered indices and constraints. The
// indices and constraints must be recovered after the data recovery is done
// to ensure that the indices and constraints are consistent at the end of the
// recovery process.

namespace {
void RecoverExistenceConstraints(const RecoveredIndicesAndConstraints::ConstraintsMetadata &, Constraints *,
                                 utils::SkipListDb<Vertex> *, NameIdMapper *,
                                 const std::optional<ParallelizedSchemaCreationInfo> &, ProgressCallback const &);
void RecoverUniqueConstraints(const RecoveredIndicesAndConstraints::ConstraintsMetadata &, Constraints *,
                              utils::SkipListDb<Vertex> *, NameIdMapper *,
                              const std::optional<ParallelizedSchemaCreationInfo> &, ProgressCallback const &);
void RecoverTypeConstraints(const RecoveredIndicesAndConstraints::ConstraintsMetadata &, Constraints *,
                            utils::SkipListDb<Vertex> *, const std::optional<ParallelizedSchemaCreationInfo> &,
                            ProgressCallback const &);

void RecoverConstraints(const RecoveredIndicesAndConstraints::ConstraintsMetadata &constraints_metadata,
                        Constraints *constraints, utils::SkipListDb<Vertex> *vertices, NameIdMapper *name_id_mapper,
                        const std::optional<ParallelizedSchemaCreationInfo> &parallel_exec_info,
                        ProgressCallback const &on_progress) {
  RecoverExistenceConstraints(
      constraints_metadata, constraints, vertices, name_id_mapper, parallel_exec_info, on_progress);
  RecoverUniqueConstraints(
      constraints_metadata, constraints, vertices, name_id_mapper, parallel_exec_info, on_progress);
  RecoverTypeConstraints(constraints_metadata, constraints, vertices, parallel_exec_info, on_progress);

  // Publish recovered constraints to active_constraints_
  auto updater = constraints->MakeUpdater();
  updater(constraints->existence_constraints_->GetActiveConstraints());
  updater(constraints->unique_constraints_->GetActiveConstraints());
  updater(constraints->type_constraints_->GetActiveConstraints());
}

void RecoverIndicesAndStats(RecoveredIndicesAndConstraints::IndicesMetadata &indices_metadata, Indices *indices,
                            utils::SkipListDb<Vertex> *vertices, NameIdMapper *name_id_mapper, bool properties_on_edges,
                            const std::optional<ParallelizedSchemaCreationInfo> &parallel_exec_info,
                            ProgressCallback const &on_progress) {
  auto *mem_label_index = static_cast<InMemoryLabelIndex *>(indices->label_index_.get());
  auto updater = indices->MakeUpdater();
  // Recover label indices.
  {
    spdlog::info("Recreating {} label indices from metadata.", indices_metadata.label.size());
    for (const auto &item : indices_metadata.label) {
      if (!mem_label_index->CreateIndexOnePass(item, vertices->access(), parallel_exec_info, updater, on_progress)) {
        throw RecoveryFailure("The label index must be created here!");
      }
      spdlog::info("Index on :{} is recreated from metadata", name_id_mapper->IdToName(item.AsUint()));
    }
    spdlog::info("Label indices are recreated.");
  }
  // Recover label indices statistics.
  {
    spdlog::info("Recreating {} label index statistics from metadata.", indices_metadata.label_stats.size());
    for (const auto &item : indices_metadata.label_stats) {
      mem_label_index->SetIndexStats(item.first, item.second);
      spdlog::info("Statistics for index on :{} are recreated from metadata",
                   name_id_mapper->IdToName(item.first.AsUint()));
    }
    spdlog::info("Label indices statistics are recreated.");
  }

  // Vector idx on nodes — must run before label+property, global vertex property, text, and point
  // rebuilds: it rewrites the stored property (member tags, demoted non-members) from untrusted recovered tags.
  {
    spdlog::info("Recreating {} vector indices.", indices_metadata.vector_indices.size());
    auto vertices_acc = vertices->access();
    indices->vector_index_.RecoverAllVectorIndices(indices_metadata.vector_indices,
                                                   indices_metadata.vertex_vectors,
                                                   vertices_acc,
                                                   name_id_mapper,
                                                   updater,
                                                   on_progress);
    spdlog::info("Vector indices are recreated.");
  }

  // Recover label+property indices.
  auto *mem_label_property_index = static_cast<InMemoryLabelPropertyIndex *>(indices->label_property_index_.get());
  {
    spdlog::info("Recreating {} label+property indices from metadata.", indices_metadata.label_properties.size());
    for (auto const &[label, properties] : indices_metadata.label_properties) {
      if (!mem_label_property_index->CreateIndexOnePass(
              label, properties, vertices->access(), parallel_exec_info, updater, name_id_mapper, on_progress))
        throw RecoveryFailure("The label+property index must be created here!");
      spdlog::info("Index on :{}({}) is recreated from metadata",
                   name_id_mapper->IdToName(label.AsUint()),
                   PropertyPathFormatter{properties, name_id_mapper});
    }
    spdlog::info("Label+property indices are recreated.");
  }

  // Recover DESC label+property indices.
  {
    spdlog::info("Recreating {} DESC label+property indices from metadata.",
                 indices_metadata.label_properties_desc.size());
    for (auto const &[label, properties] : indices_metadata.label_properties_desc) {
      if (!mem_label_property_index->CreateIndexOnePass(label,
                                                        properties,
                                                        vertices->access(),
                                                        parallel_exec_info,
                                                        updater,
                                                        name_id_mapper,
                                                        on_progress,
                                                        IndexOrder::DESC))
        throw RecoveryFailure("The DESC label+property index must be created here!");
      spdlog::info("DESC index on :{}({}) is recreated from metadata",
                   name_id_mapper->IdToName(label.AsUint()),
                   PropertyPathFormatter{.data = properties, .name_mapper = name_id_mapper});
    }
    spdlog::info("DESC label+property indices are recreated.");
  }

  // Recover label+property indices statistics.
  {
    spdlog::info("Recreating {} label+property indices statistics from metadata.",
                 indices_metadata.label_property_stats.size());
    for (const auto &[label, entry] : indices_metadata.label_property_stats) {
      auto const &[properties, stats] = entry;
      mem_label_property_index->SetIndexStats(label, properties, stats);
      spdlog::info("Statistics for index on :{}({}) are recreated from metadata",
                   name_id_mapper->IdToName(label.AsUint()),
                   PropertyPathFormatter(properties, name_id_mapper));
    }
    spdlog::info("Label+property indices statistics are recreated.");
  }

  // Vector idx on edges — must run before edge-type+property and global edge property rebuilds so
  // they see the final VectorIndexIdData form, not the intermediate plain-list.
  {
    spdlog::info("Recreating {} vector edge indices.", indices_metadata.vector_edge_indices.size());
    auto vertices_acc = vertices->access();
    indices->vector_edge_index_.RecoverAllVectorEdgeIndices(indices_metadata.vector_edge_indices,
                                                            indices_metadata.edge_vectors,
                                                            vertices_acc,
                                                            name_id_mapper,
                                                            updater,
                                                            on_progress);
    spdlog::info("Vector edge indices are recreated.");
  }

  // Recover edge-type indices.
  {
    spdlog::info("Recreating {} edge-type indices from metadata.", indices_metadata.edge.size());
    auto *mem_edge_type_index = static_cast<InMemoryEdgeTypeIndex *>(indices->edge_type_index_.get());
    MG_ASSERT(indices_metadata.edge.empty() || properties_on_edges,
              "Trying to recover edge type indices while properties on edges are disabled.");

    for (const auto &item : indices_metadata.edge) {
      // TODO: parallel execution
      if (!mem_edge_type_index->CreateIndexOnePass(item, vertices->access(), updater, on_progress)) {
        throw RecoveryFailure("The edge-type index must be created here!");
      }
      spdlog::info("Index on :{} is recreated from metadata", name_id_mapper->IdToName(item.AsUint()));
    }
    spdlog::info("Edge-type indices are recreated.");
  }

  // Recover edge-type + property indices.
  spdlog::info("Recreating {} edge-type indices from metadata.", indices_metadata.edge_type_property.size());
  MG_ASSERT(indices_metadata.edge_type_property.empty() || properties_on_edges,
            "Trying to recover edge type+property indices while properties on edges are disabled.");
  auto *mem_edge_type_property_index =
      static_cast<InMemoryEdgeTypePropertyIndex *>(indices->edge_type_property_index_.get());
  for (const auto &item : indices_metadata.edge_type_property) {
    // TODO: parallel execution
    if (!mem_edge_type_property_index->CreateIndexOnePass(
            item.first, item.second, vertices->access(), updater, on_progress)) {
      throw RecoveryFailure("The edge-type property index must be created here!");
    }
    spdlog::info("Index on :{} + {} is recreated from metadata",
                 name_id_mapper->IdToName(item.first.AsUint()),
                 name_id_mapper->IdToName(item.second.AsUint()));
  }
  spdlog::info("Edge-type + property indices are recreated.");

  // Recover global edge property indices.
  spdlog::info("Recreating {} global edge property indices from metadata.", indices_metadata.edge_property.size());
  MG_ASSERT(indices_metadata.edge_property.empty() || properties_on_edges,
            "Trying to recover global edge property indices while properties on edges are disabled.");
  auto *mem_edge_property_index = static_cast<InMemoryEdgePropertyIndex *>(indices->edge_property_index_.get());
  for (const auto &property : indices_metadata.edge_property) {
    // TODO: parallel execution
    if (!mem_edge_property_index->CreateIndexOnePass(property, vertices->access(), updater, on_progress)) {
      throw RecoveryFailure("The global edge property index must be created here!");
    }
    spdlog::info("Edge index on property {} is recreated from metadata", name_id_mapper->IdToName(property.AsUint()));
  }
  spdlog::info("Global edge property indices are recreated.");

  // Recover global vertex property indices.
  spdlog::info("Recreating {} global vertex property indices from metadata.", indices_metadata.vertex_property.size());
  auto *mem_vertex_property_index = static_cast<InMemoryVertexPropertyIndex *>(indices->vertex_property_index_.get());
  for (const auto &property : indices_metadata.vertex_property) {
    if (!mem_vertex_property_index->CreateIndexOnePass(
            property, vertices->access(), parallel_exec_info, updater, on_progress)) {
      throw RecoveryFailure("The global vertex property index must be created here!");
    }
    spdlog::info("Vertex index on property {} is recreated from metadata", name_id_mapper->IdToName(property.AsUint()));
  }
  spdlog::info("Global vertex property indices are recreated.");

  // Text idx
  auto recover_text_indices = [&](auto &text_index,
                                  const auto &index_metadata,
                                  std::string_view index_type,
                                  std::string_view plural_type,
                                  auto id_extractor) {
    spdlog::info("Recreating {} {} from metadata.", index_metadata.size(), plural_type);
    for (const auto &index_info : index_metadata) {
      try {
        // TODO: parallel execution
        text_index.RecoverIndex(index_info, vertices->access(), name_id_mapper, updater, on_progress);
      } catch (...) {
        throw RecoveryFailure(fmt::format("The {} must be created here!", index_type).c_str());
      }
      spdlog::info("{} {} on :{} is recreated from metadata",
                   index_type,
                   index_info.index_name,
                   name_id_mapper->IdToName(id_extractor(index_info).AsUint()));
    }
    spdlog::info("{} are recreated.", plural_type);
  };
  recover_text_indices(
      indices->text_index_, indices_metadata.text_indices, "Text index", "Text indices", [](const auto &info) {
        return info.label;
      });
  recover_text_indices(indices->text_edge_index_,
                       indices_metadata.text_edge_indices,
                       "Text edge index",
                       "Text edge indices",
                       [](const auto &info) { return info.edge_type; });

  // Point idx
  {
    spdlog::info("Recreating {} point indices statistics from metadata.", indices_metadata.point_label_property.size());
    for (const auto &[label, property] : indices_metadata.point_label_property) {
      // TODO: parallel execution
      if (!indices->point_index_.CreatePointIndex(label, property, vertices->access(), on_progress)) {
        throw RecoveryFailure("The point index must be created here!");
      }
      indices->point_index_.PublishActiveIndices(updater);
      spdlog::info("Point index on :{}({}) is recreated from metadata",
                   name_id_mapper->IdToName(label.AsUint()),
                   name_id_mapper->IdToName(property.AsUint()));
    }
    spdlog::info("Point indices are recreated.");
  }
  spdlog::info("Indices are recreated.");
}

void RecoverExistenceConstraints(const RecoveredIndicesAndConstraints::ConstraintsMetadata &constraints_metadata,
                                 Constraints *constraints, utils::SkipListDb<Vertex> *vertices,
                                 NameIdMapper *name_id_mapper,
                                 const std::optional<ParallelizedSchemaCreationInfo> &parallel_exec_info,
                                 ProgressCallback const &on_progress) {
  spdlog::info("Recreating {} existence constraints from metadata.", constraints_metadata.existence.size());
  for (const auto &[label, property] : constraints_metadata.existence) {
    // Register creates the constraint entry in the map
    if (!constraints->existence_constraints_->RegisterConstraint(label, property)) {
      throw RecoveryFailure("The existence constraint already exists!");
    }

    if (auto validation_result = ExistenceConstraints::ValidateVerticesOnConstraint(
            vertices->access(), label, property, parallel_exec_info, on_progress);
        !validation_result.has_value()) [[unlikely]] {
      (void)constraints->existence_constraints_->DropConstraint(label, property);
      throw RecoveryFailure("The existence constraint failed because it couldn't be validated!");
    }

    // Use kTimestampInitialId to make constraint visible to all transactions during recovery
    constraints->existence_constraints_->PublishConstraint(label, property, kTimestampInitialId);
    spdlog::info("Existence constraint on :{}({}) is recreated from metadata",
                 name_id_mapper->IdToName(label.AsUint()),
                 name_id_mapper->IdToName(property.AsUint()));
  }
  spdlog::info("Existence constraints are recreated from metadata.");
}

void RecoverUniqueConstraints(const RecoveredIndicesAndConstraints::ConstraintsMetadata &constraints_metadata,
                              Constraints *constraints, utils::SkipListDb<Vertex> *vertices,
                              NameIdMapper *name_id_mapper,
                              const std::optional<ParallelizedSchemaCreationInfo> &parallel_exec_info,
                              ProgressCallback const &on_progress) {
  spdlog::info("Recreating {} unique constraints from metadata.", constraints_metadata.unique.size());

  for (const auto &[label, properties] : constraints_metadata.unique) {
    auto *mem_unique_constraints = static_cast<InMemoryUniqueConstraints *>(constraints->unique_constraints_.get());
    auto ret = mem_unique_constraints->CreateConstraint(
        label, properties, vertices->access(), parallel_exec_info, on_progress);
    if (!ret || ret.value() != UniqueConstraints::CreationStatus::SUCCESS)
      throw RecoveryFailure("The unique constraint must be created here!");

    // Use kTimestampInitialId to make constraint visible to all transactions during recovery
    mem_unique_constraints->PublishConstraint(label, properties, kTimestampInitialId);

    std::vector<std::string> property_names;
    property_names.reserve(properties.size());
    for (const auto &prop : properties) {
      property_names.emplace_back(name_id_mapper->IdToName(prop.AsUint()));
    }
    const auto property_names_joined = utils::Join(property_names, ",");
    spdlog::info("Unique constraint on :{}({}) is recreated from metadata",
                 name_id_mapper->IdToName(label.AsUint()),
                 property_names_joined);
  }
  spdlog::info("Unique constraints are recreated from metadata.");
  spdlog::info("Constraints are recreated from metadata.");
}

void RecoverTypeConstraints(const RecoveredIndicesAndConstraints::ConstraintsMetadata &constraints_metadata,
                            Constraints *constraints, utils::SkipListDb<Vertex> *vertices,
                            const std::optional<ParallelizedSchemaCreationInfo> & /**/,
                            ProgressCallback const &on_progress) {
  // TODO: parallel recovery
  spdlog::info("Recreating {} type constraints from metadata.", constraints_metadata.type.size());
  for (const auto &[label, property, type] : constraints_metadata.type) {
    if (!constraints->type_constraints_->RegisterConstraint(label, property, type)) {
      throw RecoveryFailure("Failed to register type constraint!");
    }
  }

  if (auto validation_result = constraints->type_constraints_->ValidateAllVertices(vertices->access(), on_progress);
      !validation_result.has_value()) {
    throw RecoveryFailure("Type constraint recovery failed because they couldn't be validated!");
  }

  for (const auto &[label, property, type] : constraints_metadata.type) {
    // Use kTimestampInitialId to make constraint visible to all transactions during recovery
    constraints->type_constraints_->PublishConstraint(label, property, type, kTimestampInitialId);
  }

  spdlog::info("Type constraints are recreated from metadata.");
}
}  // namespace

void RecoverDerivedState(utils::SkipListDb<Vertex> *vertices, [[maybe_unused]] utils::SkipListDb<Edge> *edges,
                         NameIdMapper *name_id_mapper, Indices *indices, Constraints *constraints, Config const &config,
                         RecoveryInfo const &recovery_info, memory::ArenaPool *db_arena_pool,
                         RecoveredIndicesAndConstraints &indices_constraints, EdgeMetadataIndex *edges_metadata,
                         bool properties_on_edges, ProgressCallback const &on_progress) {
  // Rebuild the edge metadata index from the fully recovered adjacency before any
  // other derived structure observes it.
  if (edges_metadata) {
    edges_metadata->RebuildFrom(*vertices, GetParallelExecInfo(recovery_info, config, db_arena_pool), on_progress);
    if (config.salient.items.storage_light_edge) {
      // Light edges live only in the vertex adjacency (pool-allocated); the edges_
      // skiplist is intentionally empty after recovery. RebuildFrom derives metadata
      // directly from the adjacency, so its count is correct by construction.
      if (edges->size() != 0) {
        throw RecoveryFailure("Edge skiplist must be empty after light-edge recovery!");
      }
    } else if (edges_metadata->size() != edges->size()) {
      // Every recovered edge must have an edge - metadata entry;
      //  fail at recovery rather
      //  than later in GC or via lookups.
      throw RecoveryFailure("Edge metadata count does not match edge count after recovery!");
    }
  }

  RecoverIndicesAndStats(indices_constraints.indices,
                         indices,
                         vertices,
                         name_id_mapper,
                         properties_on_edges,
                         GetParallelExecInfo(recovery_info, config, db_arena_pool),
                         on_progress);
  RecoverConstraints(indices_constraints.constraints,
                     constraints,
                     vertices,
                     name_id_mapper,
                     GetParallelExecInfo(recovery_info, config, db_arena_pool),
                     on_progress);
}

std::optional<ParallelizedSchemaCreationInfo> GetParallelExecInfo(const RecoveryInfo &recovery_info,
                                                                  const Config &config,
                                                                  memory::ArenaPool *db_arena_pool) {
  return (config.durability.allow_parallel_schema_creation && recovery_info.vertex_batches.size() > 1)
             ? std::make_optional(
                   ParallelizedSchemaCreationInfo{.vertex_recovery_info = recovery_info.vertex_batches,
                                                  .thread_count = config.durability.recovery_thread_count,
                                                  .arena_pool = db_arena_pool})
             : std::nullopt;
}

void RecordWalEpoch(ReplicationStorageState &repl_storage_state, std::string const &epoch_id, uint64_t ldt,
                    std::string const &db_name) {
  auto &epoch_history = repl_storage_state.history;
  if (!epoch_history.empty() && epoch_history.back().first == epoch_id) {
    epoch_history.back().second = ldt;
    spdlog::trace("WAL file continuation from the epoch perspective. Updates epoch {} to ldt {}.", epoch_id, ldt);
  } else {
    epoch_history.emplace_back(epoch_id, ldt);
    repl_storage_state.epoch_.SetEpoch(epoch_id);
    spdlog::trace("Set epoch to {} for db {} with ldt {}", epoch_id, db_name, ldt);
  }
}

std::optional<RecoveryInfo> Recovery::RecoverData(
    utils::UUID &uuid, ReplicationStorageState &repl_storage_state, utils::SkipListDb<Vertex> *vertices,
    utils::SkipListDb<Edge> *edges, EdgeMetadataIndex *edges_metadata, std::atomic<uint64_t> *edge_count,
    NameIdMapper *name_id_mapper, Indices *indices, Constraints *constraints, Config const &config,
    memory::ArenaPool *db_arena_pool, uint64_t *wal_seq_num, EnumStore *enum_store, SharedSchemaTracking *schema_info,
    std::function<std::optional<std::tuple<EdgeRef, EdgeTypeId, Vertex *, Vertex *>>(Gid)> find_edge,
    std::string const &db_name, memgraph::storage::ttl::TTL *ttl, memgraph::storage::DescriptionStore *description_store
#ifdef MG_ENTERPRISE
    ,
    const std::optional<uint64_t> max_delta_timestamp, RecoveryTail *const tail
#endif
) {
  utils::MemoryTracker::OutOfMemoryExceptionEnabler oom_exception;
  spdlog::info(
      "Recovering persisted data using snapshot ({}) and WAL directory ({}).", snapshot_directory_, wal_directory_);
  if (!utils::DirExists(snapshot_directory_) && !utils::DirExists(wal_directory_)) {
    spdlog::warn(utils::MessageWithLink("Snapshot or WAL directory don't exist, there is nothing to recover.",
                                        "https://memgr.ph/durability"));
    return std::nullopt;
  }

  auto *const epoch_history = &repl_storage_state.history;

  auto const maybe_snapshot_files = GetSnapshotFiles(snapshot_directory_);
  if (!maybe_snapshot_files.has_value()) {
    throw RecoveryFailure("Couldn't recover data because of the failure to read snapshot files");
  }
  auto const &snapshot_files = *maybe_snapshot_files;

  RecoveryInfo recovery_info;
  RecoveredIndicesAndConstraints indices_constraints;
  std::optional<uint64_t> snapshot_durable_timestamp;
  std::vector<WalDurabilityInfo> wal_files;
  if (!snapshot_files.empty()) {
    spdlog::info("Try recovering from snapshot directory {}.", snapshot_directory_);

    // UUID used for durability is the UUID of the last snapshot file.
    uuid.set(snapshot_files.back().uuid);
    auto const last_snapshot_uuid_str = std::string{uuid};

    spdlog::trace("UUID of the last snapshot file: {}", last_snapshot_uuid_str);
    std::optional<RecoveredSnapshot> recovered_snapshot;
#ifdef MG_ENTERPRISE
    // An ELIGIBLE snapshot was tried and failed: that is fatal even with a bound (the bound only
    // permits skipping snapshots that are newer than it, never corrupt ones).
    bool eligible_snapshot_attempted{false};
#endif

    for (const auto &snapshot_file : std::ranges::reverse_view(snapshot_files)) {
      auto const &path = snapshot_file.path;
      auto const &file_uuid = snapshot_file.uuid;
      if (file_uuid != last_snapshot_uuid_str) {
        spdlog::warn("The snapshot file {} isn't related to the latest snapshot file!", path);
        continue;
      }
#ifdef MG_ENTERPRISE
      // Snapshots above the bound are skipped, not failed: recovery up to the bound may continue
      // from the WAL alone.
      const bool snapshot_is_eligible = !max_delta_timestamp || snapshot_file.durable_timestamp <= *max_delta_timestamp;
      if (!snapshot_is_eligible) {
        spdlog::info("Snapshot {} is past the recovery bound ({} > {}).",
                     path,
                     snapshot_file.durable_timestamp,
                     *max_delta_timestamp);
        continue;
      }
      eligible_snapshot_attempted = true;
#endif
      spdlog::info("Starting snapshot recovery from {}.", path);
      try {
        recovered_snapshot = LoadSnapshot(path,
                                          vertices,
                                          edges,
                                          edges_metadata,
                                          epoch_history,
                                          name_id_mapper,
                                          edge_count,
                                          config,
                                          enum_store,
                                          schema_info,
                                          ttl,
                                          description_store);
        spdlog::info("Snapshot recovery successful!");
        break;
      } catch (const RecoveryFailure &e) {
        spdlog::warn("Couldn't recover snapshot from {} because of: {}.", path, e.what());
      }
    }
#ifdef MG_ENTERPRISE
    if (!recovered_snapshot && eligible_snapshot_attempted) {
      throw RecoveryFailure(
          "Couldn't recover using any of the specified snapshots! Please inspect them and restart the database. The "
          "database is now in the broken state.");
    }
    if (recovered_snapshot) {
      recovery_info = recovered_snapshot->recovery_info;
      indices_constraints = std::move(recovered_snapshot->indices_constraints);
      snapshot_durable_timestamp = recovered_snapshot->snapshot_info.durable_timestamp;
      spdlog::trace("Recovered epoch {} for db {}", recovered_snapshot->snapshot_info.epoch_id, db_name);
      repl_storage_state.epoch_.SetEpoch(std::move(recovered_snapshot->snapshot_info.epoch_id));
      recovery_info.last_durable_timestamp = *snapshot_durable_timestamp;
    } else {
      // Only reachable with a bound: every snapshot is newer than it, so the state is rebuilt from the WAL alone.
      spdlog::info("No snapshot at or below the recovery bound, recovering from WAL files only.");
    }
#else
    if (!recovered_snapshot) {
      throw RecoveryFailure(
          "Couldn't recover using any of the specified snapshots! Please inspect them and restart the database. The "
          "database is now in the broken state.");
    }
    recovery_info = recovered_snapshot->recovery_info;
    indices_constraints = std::move(recovered_snapshot->indices_constraints);
    snapshot_durable_timestamp = recovered_snapshot->snapshot_info.durable_timestamp;
    spdlog::trace("Recovered epoch {} for db {}", recovered_snapshot->snapshot_info.epoch_id, db_name);
    repl_storage_state.epoch_.SetEpoch(std::move(recovered_snapshot->snapshot_info.epoch_id));
    recovery_info.last_durable_timestamp = *snapshot_durable_timestamp;
#endif

    auto maybe_wal_files = GetWalFiles(wal_directory_, std::string{uuid});
    if (!maybe_wal_files.has_value()) {
      throw RecoveryFailure("Couldn't recover data because of the failure to read wal files");
    }
    wal_files = std::move(*maybe_wal_files);
#ifdef MG_ENTERPRISE
    if (!snapshot_durable_timestamp && wal_files.empty()) {
      throw RecoveryFailure("No snapshot at or below the recovery bound and no WAL files to recover from!");
    }
#endif
  } else {
    // UUID couldn't be recovered from the snapshot; recovering it from WALs
    spdlog::info("No snapshot file was found, collecting information from WAL directory {}.", wal_directory_);
    if (!utils::DirExists(wal_directory_)) return std::nullopt;

    // The UUID isn't known yet, so every file in the directory is collected and the unrelated ones dropped below.
    auto maybe_wal_files = GetWalFiles(wal_directory_);
    if (!maybe_wal_files.has_value()) {
      throw RecoveryFailure("Couldn't recover data because of the failure to read wal files");
    }
    wal_files = std::move(*maybe_wal_files);

    if (wal_files.empty()) {
      spdlog::warn(utils::MessageWithLink("No snapshot or WAL file found.", "https://memgr.ph/durability"));
      return std::nullopt;
    }

    // The UUID and the epoch id used for durability are the ones of the most recently created WAL file. WAL file
    // names are prefixed with a zero-padded microsecond timestamp, so the greatest path is the newest file.
    // Sequence numbers can't be used to find it because they restart from 0 whenever the storage UUID changes.
    auto const &newest_wal_file = *std::ranges::max_element(wal_files, {}, &WalDurabilityInfo::path);
    uuid.set(newest_wal_file.uuid);
    repl_storage_state.epoch_.SetEpoch(newest_wal_file.epoch_id);
    spdlog::trace("UUID of the last WAL file: {}. Epoch id from the last WAL file: {}.",
                  std::string{uuid},
                  repl_storage_state.epoch_.id());

    std::erase_if(wal_files, [uuid_str = std::string{uuid}](auto const &wal_file) {
      if (wal_file.uuid == uuid_str) return false;
      spdlog::trace(
          "Wal file {} won't be used. Wanted UUID: {}. File UUID: {}.", wal_file.path, uuid_str, wal_file.uuid);
      return true;
    });
  }

  if (!wal_files.empty()) {
    spdlog::info("Checking WAL files.");
    r::for_each(wal_files,
                [](auto &&wal_file) { spdlog::trace("Wal file: {}. Seq num: {}.", wal_file.path, wal_file.seq_num); });
    {
      const auto &first_wal = wal_files[0];
      spdlog::trace("Checking 1st wal file: {}.", first_wal.path);
      if (first_wal.seq_num != 0) {
        spdlog::trace("1st wal file {} has sequence number {} which is != 0.", first_wal.path, first_wal.seq_num);
        // We don't have all WAL files. We need to see whether we need them all.
        if (!snapshot_durable_timestamp) {
          // We didn't recover from a snapshot, and we must have all WAL files
          // starting from the first one (seq_num == 0) to be able to recover
          // data from them.
          throw RecoveryFailure("There are missing prefix WAL files and data can't be recovered without them!");
        } else if (first_wal.from_timestamp > *snapshot_durable_timestamp) {
          // We recovered from a snapshot and we must have at least one WAL file
          // that has at least one delta that was created before the snapshot in order to
          // verify that nothing is missing from the beginning of the WAL chain.
          throw RecoveryFailure(
              "You must have at least one WAL file that contains at least one delta that was created before the "
              "snapshot file!");
        }
      }
    }
    std::optional<uint64_t> previous_seq_num;
    auto last_loaded_timestamp = snapshot_durable_timestamp;
    spdlog::info("Trying to load WAL files.");

    for (const auto &wal_file : wal_files) {
      if (previous_seq_num && (wal_file.seq_num - *previous_seq_num) > 1) {
        throw RecoveryFailure("You are missing a WAL file with the sequence number {}!", *previous_seq_num + 1);
      }
      previous_seq_num = wal_file.seq_num;

#ifdef MG_ENTERPRISE
      // A file reaching past the bound is BOTH partially consumed below (deltas above the bound are
      // skipped, framing/CRC still verified) and recorded in the tail: the first tail file may
      // contain deltas already applied here, so tail replay must resume from the recovered durable
      // timestamp. Files starting past the bound belong to the tail only.
      if (max_delta_timestamp && wal_file.to_timestamp > *max_delta_timestamp && tail) {
        tail->wal_files.push_back(wal_file.path);
      }
      if (max_delta_timestamp && wal_file.from_timestamp > *max_delta_timestamp) continue;
#endif

      try {
        auto info = LoadWal(wal_file.path,
                            &indices_constraints,
                            last_loaded_timestamp,
                            vertices,
                            edges,
                            name_id_mapper,
                            edge_count,
                            config.salient.items,
                            enum_store,
                            schema_info,
                            find_edge,
                            ttl,
#ifdef MG_ENTERPRISE
                            description_store,
                            max_delta_timestamp);
#else
                            description_store);
#endif
        // Update recovery info data only if WAL file was used and its deltas loaded

        bool wal_contains_changes{false};
        if (info) {
          recovery_info.next_vertex_id = std::max(recovery_info.next_vertex_id, info->next_vertex_id);
          recovery_info.next_edge_id = std::max(recovery_info.next_edge_id, info->next_edge_id);
          recovery_info.next_timestamp = std::max(recovery_info.next_timestamp, info->next_timestamp);
          // WAL file is interesting only if it has a new (different) ldt
          wal_contains_changes = recovery_info.last_durable_timestamp != info->last_durable_timestamp;
          recovery_info.last_durable_timestamp = info->last_durable_timestamp;
          last_loaded_timestamp.emplace(info->last_durable_timestamp);
          spdlog::trace("Set ldt to {} after loading from WAL", info->last_durable_timestamp);
          recovery_info.num_committed_txns += info->num_committed_txns;
        }

        if (wal_contains_changes)
          RecordWalEpoch(repl_storage_state, wal_file.epoch_id, *last_loaded_timestamp, db_name);

      } catch (const RecoveryFailure &e) {
        throw RecoveryFailure("Couldn't recover WAL deltas from {} because of: {}", wal_file.path.string(), e.what());
      }
    }
    // The sequence number needs to be recovered even though `LoadWal` didn't
    // load any deltas from that file.
    *wal_seq_num = *previous_seq_num + 1;

    spdlog::info("All necessary WAL files are loaded successfully.");

    // Regenerate the vertex batches
    // TODO edges?
    size_t pos = 0;
    size_t batched = 0;
    recovery_info.vertex_batches.clear();
    auto v_acc = vertices->access();
    const auto size = v_acc.size();
    for (auto v_itr = v_acc.begin(); v_itr != v_acc.end(); ++v_itr, ++pos) {
      if (pos == batched) {
        const auto left = size - pos;
        if (left <= config.durability.items_per_batch) {
          recovery_info.vertex_batches.emplace_back(v_itr->gid, left);
          break;
        }
        recovery_info.vertex_batches.emplace_back(v_itr->gid, config.durability.items_per_batch);
        batched += config.durability.items_per_batch;
      }
    }
  }

  // Apply meta structures now after all graph data has been loaded
  RecoverDerivedState(vertices,
                      edges,
                      name_id_mapper,
                      indices,
                      constraints,
                      config,
                      recovery_info,
                      db_arena_pool,
                      indices_constraints,
                      edges_metadata,
                      config.salient.items.properties_on_edges);

  spdlog::trace("Epoch id: {}. Last durable commit timestamp: {}.",
                std::string(repl_storage_state.epoch_.id()),
                repl_storage_state.commit_ts_info_.load(std::memory_order_acquire).ldt_);

  spdlog::trace("History with its epochs and attached commit timestamps.");
  r::for_each(repl_storage_state.history, [](auto &&history) {
    spdlog::trace("Epoch id: {}. Commit timestamp: {}.", std::string(history.first), history.second);
  });
#ifdef MG_ENTERPRISE
  if (tail) tail->reached_timestamp = recovery_info.last_durable_timestamp;
#endif
  return recovery_info;
}

}  // namespace memgraph::storage::durability
