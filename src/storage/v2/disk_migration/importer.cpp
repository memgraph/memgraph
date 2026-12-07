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

#include "storage/v2/disk_migration/importer.hpp"

#include <rocksdb/options.h>
#include <rocksdb/utilities/transaction_db.h>

#include <limits>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <vector>

#include "kvstore/kvstore.hpp"
#include "storage/v2/commit_args.hpp"
#include "storage/v2/database_protector.hpp"
#include "storage/v2/disk_migration/durable_metadata.hpp"
#include "storage/v2/disk_migration/rocksdb_serialization.hpp"
#include "storage/v2/disk_migration/rocksdb_storage.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/indices/property_path.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/property_store.hpp"
#include "storage/v2/view.hpp"
#include "utils/exceptions.hpp"
#include "utils/file.hpp"
#include "utils/logging.hpp"
#include "utils/string.hpp"

namespace memgraph::storage::disk_migration {

namespace {

/// The directories the on-disk storage mode kept, all directly inside a database's data directory.
class OnDiskDirectories {
 public:
  explicit OnDiskDirectories(std::filesystem::path data_directory) : root_{std::move(data_directory)} {}

  auto MainStorage() const -> std::filesystem::path { return root_ / kMainStorage; }

  auto Wal() const -> std::filesystem::path { return root_ / kWal; }

  auto Durability() const -> std::filesystem::path { return root_ / kDurability; }

  auto IdNameMapper() const -> std::filesystem::path { return root_ / kIdNameMapper; }

  /// Every directory the mode owned. The migration reads four of them and archives all eight,
  /// because leaving any behind would leave the operator half a database.
  auto All() const -> std::vector<std::filesystem::path> {
    return {MainStorage(),
            root_ / kLabelIndex,
            root_ / kLabelPropertyIndex,
            root_ / kUniqueConstraints,
            root_ / kNameIdMapper,
            IdNameMapper(),
            Durability(),
            Wal()};
  }

 private:
  static constexpr std::string_view kMainStorage = "rocksdb_main_storage";
  static constexpr std::string_view kLabelIndex = "rocksdb_label_index";
  static constexpr std::string_view kLabelPropertyIndex = "rocksdb_label_property_index";
  static constexpr std::string_view kUniqueConstraints = "rocksdb_unique_constraints";
  static constexpr std::string_view kNameIdMapper = "rocksdb_name_id_mapper";
  static constexpr std::string_view kIdNameMapper = "rocksdb_id_name_mapper";
  static constexpr std::string_view kDurability = "rocksdb_durability";
  static constexpr std::string_view kWal = "rocksdb_wal";

  std::filesystem::path root_;
};

constexpr const char *kVertexHandle = "vertex";
constexpr const char *kEdgeHandle = "edge";
constexpr const char *kDefaultHandle = "default";
constexpr const char *kOutEdgesHandle = "out_edges";
constexpr const char *kInEdgesHandle = "in_edges";

// Nothing replicates during a migration, and the storage being filled is not yet reachable by any
// session, so there is no database for a protector to hold open.
struct NoOpProtector : DatabaseProtector {
  auto clone() const -> DatabaseProtectorPtr override { return std::make_unique<NoOpProtector>(); }

  bool sealed() const override { return false; }
};

/// The names behind the ids the on-disk encoding stores, read from the mapper that database kept.
class PersistedNames {
 public:
  explicit PersistedNames(const std::filesystem::path &id_to_name_directory) : store_{id_to_name_directory} {}

  std::string operator[](std::string_view id) const {
    auto name = TryGet(id);
    if (!name) {
      throw utils::BasicException(
          "Cannot migrate the on-disk database: its name mapping has no entry for id '{}'. The data directory is "
          "incomplete.",
          id);
    }
    return *std::move(name);
  }

  std::optional<std::string> TryGet(std::string_view id) const { return store_.Get(id); }

 private:
  kvstore::KVStore store_;
};

/// Opens the on-disk database the way the storage mode itself did.
///
/// The timestamp comparator and point-in-time WAL recovery are both load-bearing: without the
/// comparator every read misses, and without the recovery mode writes that never left the WAL are
/// lost. Both are reproduced here rather than approximated with a read-only open, which would have
/// to replay the WAL itself to be trusted. Nothing here writes to the database, but opening it
/// this way lets RocksDB recover it as it always does, which rewrites the directory.
class OnDiskDatabase {
 public:
  explicit OnDiskDatabase(const OnDiskDirectories &directories) : main_storage_{directories.MainStorage()} {
    kvstore_.options_.create_if_missing = false;
    kvstore_.options_.comparator = new ComparatorWithU64TsImpl();
    kvstore_.options_.compression = rocksdb::kNoCompression;
    kvstore_.options_.wal_recovery_mode = rocksdb::WALRecoveryMode::kPointInTimeRecovery;
    kvstore_.options_.wal_dir = directories.Wal();
    kvstore_.options_.wal_compression = rocksdb::kNoCompression;

    std::vector<rocksdb::ColumnFamilyDescriptor> families;
    for (const auto *name : {kVertexHandle, kEdgeHandle, kDefaultHandle, kOutEdgesHandle, kInEdgesHandle}) {
      families.emplace_back(name, kvstore_.options_);
    }

    const auto status = rocksdb::TransactionDB::Open(
        kvstore_.options_, rocksdb::TransactionDBOptions(), main_storage_, families, &handles_, &kvstore_.db_);
    if (!status.ok()) {
      throw utils::BasicException(
          "Cannot migrate the on-disk database at '{}': {}", main_storage_.string(), status.ToString());
    }
  }

  OnDiskDatabase(const OnDiskDatabase &) = delete;
  OnDiskDatabase &operator=(const OnDiskDatabase &) = delete;
  OnDiskDatabase(OnDiskDatabase &&) = delete;
  OnDiskDatabase &operator=(OnDiskDatabase &&) = delete;

  ~OnDiskDatabase() {
    for (auto *handle : handles_) {
      kvstore_.db_->DestroyColumnFamilyHandle(handle);
    }
  }

  /// Iterates one column family at a timestamp above every committed write, so the newest version
  /// of every key is visited exactly once.
  template <typename Visitor>
  void ForEach(size_t family, Visitor &&visit) const {
    const std::string read_ts = utils::StringTimestamp(std::numeric_limits<uint64_t>::max());
    const rocksdb::Slice ts{read_ts};
    rocksdb::ReadOptions read_opts;
    read_opts.timestamp = &ts;

    auto it = std::unique_ptr<rocksdb::Iterator>(kvstore_.db_->NewIterator(read_opts, handles_[family]));
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      visit(it->key().ToString(), it->value().ToString());
    }
    // An iterator reports a read that failed by going invalid, the same way it reports reaching the
    // end, and tells the two apart only through its status. Taking the end for granted would import
    // however much was read before the failure and record that as the whole graph.
    if (const auto status = it->status(); !status.ok()) {
      throw utils::BasicException("Cannot migrate the on-disk database at '{}': reading it stopped partway: {}",
                                  main_storage_.string(),
                                  status.ToString());
    }
  }

  static constexpr size_t kVertices = 0;
  static constexpr size_t kEdges = 1;

 private:
  std::filesystem::path main_storage_;
  RocksDBStorage kvstore_;
  std::vector<rocksdb::ColumnFamilyHandle *> handles_;
};

/// The property buffer of a serialized edge, which is everything after the third delimiter.
///
/// The on-disk reader took the next delimited field instead. A property buffer is binary and a
/// string value holding a '|' puts that byte inside it, so that read truncated the buffer and
/// decoded a corrupt value from the remains. The bytes were always written whole, so slicing from
/// the third delimiter to the end recovers the value the user stored.
std::string_view EdgePropertyBuffer(std::string_view value) {
  size_t pos = 0;
  for (int field = 0; field < 3; ++field) {
    pos = value.find('|', pos);
    if (pos == std::string_view::npos) return {};
    ++pos;
  }
  return value.substr(pos);
}

/// Recreates the indexes and constraints the on-disk database recorded.
void ImportSchemaFrom(const OnDiskDirectories &directories, InMemoryStorage &storage, const PersistedNames &names) {
  const DurableMetadata metadata{directories.Durability()};

  const auto in_own_transaction = [&storage](auto &&define) {
    auto accessor = storage.UniqueAccess();
    define(*accessor);
    if (!accessor->PrepareForCommitPhase(CommitArgs::make_main(std::make_unique<NoOpProtector>())).has_value()) {
      throw utils::BasicException("Cannot migrate the on-disk database: a schema definition failed to commit.");
    }
  };

  // What a resumed migration finds for every definition it got through before it was interrupted.
  // An index says so itself; a constraint reports it as any other definition failure, so those are
  // looked up instead of being told apart from the error.
  const auto index_accepted = [](auto &&result) {
    return result.has_value() || std::holds_alternative<IndexDefinitionAlreadyExistsError>(result.error());
  };

  const auto fail = [](std::string_view what) {
    throw utils::BasicException("Cannot migrate the on-disk database: failed to recreate {}.", what);
  };

  for (const auto &label : metadata.LoadLabelIndexInfoIfExists().value_or(std::vector<std::string>{})) {
    in_own_transaction([&](Storage::Accessor &acc) {
      if (!index_accepted(acc.CreateIndex(acc.NameToLabel(names[label])))) fail("a label index");
    });
  }

  // Stored as "<label id>,<property id>", but the on-disk mode wrote this entry by reading the
  // wrong member of a union: the property of a label-property index was taken from storage holding
  // a vector of property paths, so the recorded id is the low bytes of a heap pointer. The real
  // property was never written down, which leaves these index definitions unrecoverable. The data
  // they indexed is unaffected, so each one is reported and skipped rather than failing the
  // migration over derived state the operator can rebuild with one statement.
  for (const auto &entry : metadata.LoadLabelPropertyIndexInfoIfExists().value_or(std::vector<std::string>{})) {
    const auto parts = utils::Split(entry, ",");
    const auto label = parts.size() == 2 ? names.TryGet(parts[0]) : std::nullopt;
    const auto property = parts.size() == 2 ? names.TryGet(parts[1]) : std::nullopt;
    if (!label || !property) {
      spdlog::warn(
          "Migrating the on-disk database: dropping a label-property index, whose definition the on-disk storage mode "
          "did not record (entry '{}'){}. Recreate it with CREATE INDEX ON :Label(property).",
          entry,
          label ? fmt::format(" on label '{}'", *label) : "");
      continue;
    }
    in_own_transaction([&](Storage::Accessor &acc) {
      if (!index_accepted(acc.CreateIndex(acc.NameToLabel(*label), {PropertyPath{acc.NameToProperty(*property)}}))) {
        fail("a label-property index");
      }
    });
  }

  // Stored as "<name>,<label id>,<property id>,..." for however many properties the index spans.
  // Dropping one never removed its entry, because the removal matched the whole entry against the
  // index name alone, so what is recorded is every text index the database ever had. Recreating
  // them would bring back the dropped ones, and an index over a licensed feature is not something
  // to recreate on the operator's behalf regardless, so each is reported and left out.
  for (const auto &entry : metadata.LoadTextIndexInfoIfExists().value_or(std::vector<std::string>{})) {
    const auto parts = utils::Split(entry, ",");
    const auto label = parts.size() >= 3 ? names.TryGet(parts[1]) : std::nullopt;
    if (!label) {
      spdlog::warn("Migrating the on-disk database: dropping a text index the on-disk storage mode recorded as '{}'.",
                   entry);
      continue;
    }
    std::vector<std::string> properties;
    for (const auto &property : std::span{parts}.subspan(2)) {
      properties.push_back(names.TryGet(property).value_or(property));
    }
    spdlog::warn(
        "Migrating the on-disk database: dropping the text index '{}'. Recreate it with CREATE TEXT INDEX {} ON "
        ":{}({}), if it is one you still want: the on-disk mode did not record text indexes being dropped, so this "
        "may be one that was.",
        parts[0],
        parts[0],
        *label,
        utils::Join(properties, ", "));
  }

  for (const auto &entry : metadata.LoadExistenceConstraintInfoIfExists().value_or(std::vector<std::string>{})) {
    const auto parts = utils::Split(entry, ",");
    in_own_transaction([&](Storage::Accessor &acc) {
      const auto label = acc.NameToLabel(names[parts.at(0)]);
      const auto property = acc.NameToProperty(names[parts.at(1)]);
      const auto present = acc.ListAllConstraints().existence;
      if (std::ranges::contains(present, std::pair{label, property})) return;
      if (!acc.CreateExistenceConstraint(label, property).has_value()) fail("an existence constraint");
    });
  }

  // Stored as "<label id>,<property id>,..." for however many properties the constraint spans.
  for (const auto &entry : metadata.LoadUniqueConstraintInfoIfExists().value_or(std::vector<std::string>{})) {
    const auto parts = utils::Split(entry, ",");
    in_own_transaction([&](Storage::Accessor &acc) {
      std::set<PropertyId> properties;
      for (const auto &property : std::span{parts}.subspan(1)) {
        properties.insert(acc.NameToProperty(names[property]));
      }
      const auto label = acc.NameToLabel(names[parts.at(0)]);
      const auto present = acc.ListAllConstraints().unique;
      if (std::ranges::contains(present, std::pair{label, properties})) return;
      if (!acc.CreateUniqueConstraint(label, properties).has_value()) fail("a unique constraint");
    });
  }
}

}  // namespace

bool HasOnDiskGraph(const std::filesystem::path &data_directory) {
  return utils::DirExists(OnDiskDirectories{data_directory}.MainStorage());
}

RecordedSize ReadRecordedSize(const std::filesystem::path &source_directory) noexcept {
  try {
    // Reading opens a store that creates what it cannot find, and this runs before the directories
    // are archived. Creating one here would leave something in the way of the directory that is
    // about to be moved into its place.
    const auto durability = OnDiskDirectories{source_directory}.Durability();
    if (!utils::DirExists(durability)) return {};
    const DurableMetadata metadata{durability};
    return {.vertices = metadata.LoadVertexCountIfExists(), .edges = metadata.LoadEdgeCountIfExists()};
  } catch (...) {
    // Read to tell the operator how much there is before the attempt. Not knowing is a worse
    // message, never a reason to refuse the migration.
    return {};
  }
}

bool MigrationUnderway(const std::filesystem::path &data_directory) {
  // Asked of every database that opens, so a directory it cannot read answers no rather than
  // stopping the database from opening. A migration that was underway is found on a later startup
  // once whatever made the directory unreadable is dealt with.
  std::error_code ignored;
  const auto archive = data_directory / kArchiveDirectory;
  return std::filesystem::exists(archive / kIncompleteMarker, ignored) &&
         !std::filesystem::exists(archive / kCompletedMarker, ignored);
}

namespace {

/// Writes a marker, checking every step. One that was not written, or was written and left in the
/// page cache, records nothing a crash will find, and a migration nothing can tell the state of is
/// the one outcome with no way back.
void WriteMarker(const std::filesystem::path &marker, std::string_view text, std::string_view refusal) {
  const auto refuse = [&](std::string_view step) {
    throw utils::BasicException("{}: cannot {} '{}'.", refusal, step, marker.string());
  };

  utils::OutputFile file;
  // Checked before anything is written: writing to a file that was never opened asserts, which
  // would take the process down in place of the refusal this reports.
  if (!file.Open(marker, utils::OutputFile::Mode::OVERWRITE_EXISTING).has_value()) refuse("create");
  if (!file.Write(text).has_value()) refuse("write");
  if (!file.Sync().has_value()) refuse("flush");
  file.Close();
}

}  // namespace

void BeginMigration(const std::filesystem::path &data_directory) {
  const auto archive = data_directory / kArchiveDirectory;
  std::error_code error;
  std::filesystem::create_directories(archive, error);
  if (error) {
    throw utils::BasicException(
        "Cannot start migrating the on-disk database: cannot create '{}': {}", archive.string(), error.message());
  }

  // An earlier migration of this data directory recorded itself finished here. Left in place, it
  // would say this one finished too, the moment this one is interrupted.
  const auto completed = archive / kCompletedMarker;
  std::filesystem::remove(completed, error);
  if (error) {
    throw utils::BasicException(
        "Cannot start migrating the on-disk database: cannot remove '{}': {}", completed.string(), error.message());
  }

  WriteMarker(archive / kIncompleteMarker,
              "A migration out of the withdrawn on-disk storage mode is underway. While this file is here with no "
              "'.migrated' beside it, the directories here hold the only copy of that data, and the database will "
              "resume the migration when it next starts.\n",
              "Cannot start migrating the on-disk database");
}

void EndMigration(const std::filesystem::path &data_directory) {
  const auto archive = data_directory / kArchiveDirectory;
  // Finishing is recorded by writing this rather than by removing the other, and in that order: a
  // removal that fails leaves a finished migration looking owed, with nothing left to say
  // otherwise, and every later startup then defines the schema again over whatever the operator
  // has changed since.
  WriteMarker(archive / kCompletedMarker,
              "The migration out of the withdrawn on-disk storage mode finished. The directories here are what that "
              "mode left behind, kept because nothing reads the format any more. The database does not read them "
              "again.\n",
              "Cannot record the on-disk migration as finished");

  const auto marker = archive / kIncompleteMarker;
  std::error_code error;
  std::filesystem::remove(marker, error);
  if (error) {
    // Completion is recorded beside it, so removing this one only tidies up.
    spdlog::warn("Cannot remove '{}': {}. Remove it by hand.", marker.string(), error.message());
  }
}

std::filesystem::path Archive(const std::filesystem::path &data_directory) {
  const auto archive = data_directory / kArchiveDirectory;
  std::error_code error;
  std::filesystem::create_directories(archive, error);
  if (error) {
    throw utils::BasicException(
        "Cannot archive the migrated on-disk database at '{}': {}", archive.string(), error.message());
  }

  for (const auto &directory : OnDiskDirectories{data_directory}.All()) {
    if (!utils::DirExists(directory)) continue;
    std::filesystem::rename(directory, archive / directory.filename(), error);
    if (error) {
      throw utils::BasicException("Cannot archive the on-disk directory '{}': {}", directory.string(), error.message());
    }
  }
  return archive;
}

void Restore(const std::filesystem::path &archive_directory, const std::filesystem::path &data_directory) noexcept {
  for (const auto &archived : OnDiskDirectories{archive_directory}.All()) {
    if (!utils::DirExists(archived)) continue;
    std::error_code error;
    std::filesystem::rename(archived, data_directory / archived.filename(), error);
    if (error) {
      spdlog::error(
          "Cannot move the on-disk directory '{}' back to '{}': {}. Move it by hand before restarting, or "
          "the data it holds will not be migrated.",
          archived.string(),
          data_directory.string(),
          error.message());
    }
  }
}

void RefuseAStorageThatAlreadyHoldsAGraph(const std::filesystem::path &source_directory, InMemoryStorage &storage) {
  // The gids come from the on-disk graph, so a target that already holds one would be merged with
  // it, and only a gid that happens to be taken would say so. The on-disk mode wrote no snapshots
  // or WAL of its own, so a target holding a graph means the data directory also carries in-memory
  // durability from an earlier life, and which of the two the operator wants is not ours to guess.
  auto accessor = storage.Access(READ);
  const auto vertices = accessor->ApproximateVertexCount();
  const auto edges = accessor->ApproximateEdgeCount();
  if (vertices == 0 && edges == 0) return;

  throw utils::BasicException(
      "Cannot migrate the on-disk database at '{}': the database already holds {} vertices and {} edges recovered "
      "from its own snapshots or WAL, and merging the two would invent a graph that never existed. Move either the "
      "on-disk directories or the snapshot and WAL directories aside, then restart.",
      source_directory.string(),
      vertices,
      edges);
}

ImportedGraph ImportGraph(const std::filesystem::path &source_directory, InMemoryStorage &storage) {
  ImportedGraph imported;

  RefuseAStorageThatAlreadyHoldsAGraph(source_directory, storage);

  auto accessor = storage.UniqueAccess();
  // CreateVertexEx is how replication applies a graph whose gids were chosen elsewhere; it is
  // exposed on this accessor alone. The cast matches how the replication handlers reach it.
  auto *acc = static_cast<ReplicationAccessor *>(accessor.get());

  const OnDiskDirectories directories{source_directory};
  const OnDiskDatabase on_disk{directories};
  const PersistedNames names{directories.IdNameMapper()};

  const auto property_of = [&](PropertyId stored) { return acc->NameToProperty(names[stored.ToString()]); };

  // A value carries ids of its own: a map keys its entries by property ids, and a list can hold
  // maps. Those ids mean what the on-disk mapper said they meant, so one stored as it was found
  // keys its entry by whatever name the receiving mapper has given that number.
  const auto remap = [&property_of](this auto const &self, const PropertyValue &value) -> PropertyValue {
    if (value.IsList()) {
      PropertyValue::list_t list;
      list.reserve(value.ValueList().size());
      for (const auto &element : value.ValueList()) list.push_back(self(element));
      return PropertyValue{std::move(list)};
    }
    if (value.IsMap()) {
      PropertyValue::map_t map;
      map.reserve(value.ValueMap().size());
      for (const auto &[key, element] : value.ValueMap()) map.emplace(property_of(key), self(element));
      return PropertyValue{std::move(map)};
    }
    return value;
  };

  const auto set_properties = [&](auto &element, std::string_view buffer) {
    for (const auto &[property_id, value] : PropertyStore::CreateFromBuffer(buffer).Properties()) {
      if (!element.SetProperty(property_of(property_id), remap(value)).has_value()) {
        throw utils::BasicException("Cannot migrate the on-disk database: failed to set a property.");
      }
    }
  };

  on_disk.ForEach(OnDiskDatabase::kVertices, [&](const std::string &key, const std::string &value) {
    auto vertex = acc->CreateVertexEx(Gid::FromString(utils::ExtractGidFromKey(key)));
    if (!vertex) {
      throw utils::BasicException("Cannot migrate the on-disk database: a vertex gid repeats.");
    }

    const auto serialized_labels = utils::FindPartOfStringView(key, '|', 1);
    if (utils::SerializedVertexHasLabels(serialized_labels)) {
      for (const auto &label_id : utils::Split(serialized_labels, ",")) {
        if (!vertex->AddLabel(acc->NameToLabel(names[label_id])).has_value()) {
          throw utils::BasicException("Cannot migrate the on-disk database: failed to add a vertex label.");
        }
      }
    }
    set_properties(*vertex, value);
    ++imported.vertices;
  });

  // Edges come second so both endpoints already exist. The stored value names them, so the
  // connectivity column families never need decoding.
  on_disk.ForEach(OnDiskDatabase::kEdges, [&](const std::string &key, const std::string &value) {
    const auto find = [&](Gid gid) {
      auto vertex = acc->FindVertex(gid, View::NEW);
      if (!vertex) {
        throw utils::BasicException(
            "Cannot migrate the on-disk database: edge {} refers to vertex {}, which it does not hold.",
            key,
            gid.ToString());
      }
      return *vertex;
    };

    auto from = find(utils::ExtractSrcVertexGidFromEdgeValue(value));
    auto to = find(utils::ExtractDstVertexGidFromEdgeValue(value));
    const auto edge_type = acc->NameToEdgeType(names[utils::ExtractEdgeTypeIdFromEdgeValue(value).ToString()]);

    auto edge = acc->CreateEdgeEx(&from, &to, edge_type, Gid::FromString(key));
    if (!edge.has_value()) {
      throw utils::BasicException("Cannot migrate the on-disk database: failed to create edge {}.", key);
    }
    set_properties(*edge, EdgePropertyBuffer(value));
    ++imported.edges;
  });

  if (!accessor->PrepareForCommitPhase(CommitArgs::make_main(std::make_unique<NoOpProtector>())).has_value()) {
    throw utils::BasicException("Cannot migrate the on-disk database: the import transaction failed to commit.");
  }
  accessor.reset();

  return imported;
}

void ImportSchema(const std::filesystem::path &source_directory, InMemoryStorage &storage) {
  const OnDiskDirectories directories{source_directory};
  ImportSchemaFrom(directories, storage, PersistedNames{directories.IdNameMapper()});
}

}  // namespace memgraph::storage::disk_migration
