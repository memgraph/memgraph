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
#include <string_view>

namespace memgraph::storage {
class InMemoryStorage;
}  // namespace memgraph::storage

// Reads a graph left behind by the withdrawn on-disk storage mode so it can be served from memory.
//
// Nothing here writes to that graph, but reading it opens the RocksDB directories the way that
// mode did, and RocksDB recovers as it opens: the write-ahead log is folded into the table files
// and the manifest is rewritten. What is archived afterwards is the database RocksDB recovered,
// not the bytes that were there. An operator who wants those copies the directories first.
//
// Every function here takes a directory holding the on-disk layout. The on-disk mode kept its
// directories directly inside the data directory under fixed names, so they are derived rather than
// configured, and no caller can point a migration at data the database does not own.
//
// A migration either happened or it did not, and a startup interrupted anywhere resolves to one of
// those. Three pieces of durable state decide which, and a caller reads all three:
//
//   * the RocksDB directories sitting in the data directory: a migration is waiting to start;
//   * the marker inside the archive: a migration started and has not been seen to finish;
//   * whether the storage recovered a graph: the import's single transaction either committed or
//     it did not, and nothing in between is durable.
//
// The marker is what makes the last of those readable. Without it a recovered graph is ambiguous,
// because the on-disk mode wrote no snapshots or WAL and a data directory can still hold some from
// an earlier in-memory life of it.
namespace memgraph::storage::disk_migration {

struct ImportedGraph {
  uint64_t vertices{0};
  uint64_t edges{0};
};

/// What the on-disk mode last recorded holding, read without opening the graph.
///
/// Answers nothing for a database whose metadata is unreadable or predates the counters, so a
/// caller cannot treat a missing answer as an empty graph.
struct RecordedSize {
  std::optional<uint64_t> vertices;
  std::optional<uint64_t> edges;
};

[[nodiscard]] RecordedSize ReadRecordedSize(const std::filesystem::path &source_directory) noexcept;

/// Whether `data_directory` holds an on-disk graph at all.
[[nodiscard]] bool HasOnDiskGraph(const std::filesystem::path &data_directory);

/// Whether a migration of `data_directory` started and was not seen through.
[[nodiscard]] bool MigrationUnderway(const std::filesystem::path &data_directory);

/// Records that one is about to start, before anything is moved or written.
///
/// @throw utils::BasicException if the marker cannot be written, which is refused rather than
/// risked: a migration nothing can tell was interrupted is the one outcome with no way back.
void BeginMigration(const std::filesystem::path &data_directory);

/// Records that one finished, and is the step that makes it so.
///
/// @throw utils::BasicException if that cannot be recorded. A migration whose completion went
/// unrecorded reads as one still owed, and every later startup then defines the schema again over
/// whatever the operator has since changed.
void EndMigration(const std::filesystem::path &data_directory);

/// Refuses a storage that already holds a graph of its own, which cannot be migrated into.
///
/// Separate from the import so a caller can ask before it records a migration as started: a
/// migration marked and then refused reads, next time, as one that imported the graph already
/// there and did not get to record it.
///
/// @throw utils::BasicException naming what the storage holds.
void RefuseAStorageThatAlreadyHoldsAGraph(const std::filesystem::path &source_directory, InMemoryStorage &storage);

/// Replays the graph under `source_directory` into `storage`, preserving vertex and edge gids.
///
/// Labels, property keys and edge types are carried across by name: the ids baked into the on-disk
/// encoding were handed out by a mapper private to that database, and mean nothing to `storage`.
///
/// Refuses a storage that already holds a graph, so the two are never merged.
///
/// @throw utils::BasicException if the on-disk data cannot be read.
ImportedGraph ImportGraph(const std::filesystem::path &source_directory, InMemoryStorage &storage);

/// Recreates the indexes and constraints recorded under `source_directory`.
///
/// Separate from the graph because the two commit separately, so a migration interrupted between
/// them resumes at this step alone. A definition already present is left as it is, which is what a
/// resumed migration finds for each one it got through before being interrupted.
///
/// Runs after the graph so a constraint is validated once against the finished data.
///
/// @throw utils::BasicException if a definition is recorded but cannot be recreated.
void ImportSchema(const std::filesystem::path &source_directory, InMemoryStorage &storage);

/// Moves the RocksDB directories under `kArchiveDirectory` inside the data directory and answers
/// where they went.
///
/// They are kept rather than deleted: this is the operator's only copy of a format nothing can read
/// any more. Moving them also stops a later startup finding a graph it would import a second time.
///
/// @throw utils::BasicException if a directory cannot be moved.
std::filesystem::path Archive(const std::filesystem::path &data_directory);

/// Moves them back out of `archive_directory`, undoing an `Archive` whose import then failed.
///
/// Reports rather than throws: it runs while an import failure is already being reported, and the
/// import's own error is the one the operator needs.
void Restore(const std::filesystem::path &archive_directory, const std::filesystem::path &data_directory) noexcept;

constexpr std::string_view kArchiveDirectory = "migrated_on_disk_storage";

/// Inside the archive rather than beside it, so that everything a migration leaves in the data
/// directory is the one directory callers already leave out of what the database owns.
constexpr std::string_view kIncompleteMarker = ".incomplete";

/// Completion is recorded by writing this, not by removing `kIncompleteMarker`: a removal that
/// fails leaves a finished migration looking owed, and there is nothing left to say otherwise.
/// With both present the migration is done, which is what an interruption between the two steps
/// leaves behind.
constexpr std::string_view kCompletedMarker = ".migrated";

}  // namespace memgraph::storage::disk_migration
