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
/// to replay the WAL itself to be trusted. Nothing is written back.
class OnDiskDatabase {
 public:
  explicit OnDiskDatabase(const Config &config) {
    kvstore_.options_.create_if_missing = false;
    kvstore_.options_.comparator = new ComparatorWithU64TsImpl();
    kvstore_.options_.compression = rocksdb::kNoCompression;
    kvstore_.options_.wal_recovery_mode = rocksdb::WALRecoveryMode::kPointInTimeRecovery;
    kvstore_.options_.wal_dir = config.disk.wal_directory;
    kvstore_.options_.wal_compression = rocksdb::kNoCompression;

    std::vector<rocksdb::ColumnFamilyDescriptor> families;
    for (const auto *name : {kVertexHandle, kEdgeHandle, kDefaultHandle, kOutEdgesHandle, kInEdgesHandle}) {
      families.emplace_back(name, kvstore_.options_);
    }

    const auto status = rocksdb::TransactionDB::Open(kvstore_.options_,
                                                     rocksdb::TransactionDBOptions(),
                                                     config.disk.main_storage_directory,
                                                     families,
                                                     &handles_,
                                                     &kvstore_.db_);
    if (!status.ok()) {
      throw utils::BasicException("Cannot migrate the on-disk database at '{}': {}",
                                  config.disk.main_storage_directory.string(),
                                  status.ToString());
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
    rocksdb::Slice ts{read_ts};
    rocksdb::ReadOptions read_opts;
    read_opts.timestamp = &ts;

    auto it = std::unique_ptr<rocksdb::Iterator>(kvstore_.db_->NewIterator(read_opts, handles_[family]));
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      visit(it->key().ToString(), it->value().ToString());
    }
  }

  static constexpr size_t kVertices = 0;
  static constexpr size_t kEdges = 1;

 private:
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
///
/// Each one needs its own unique-access transaction, and all of them run after the data so the
/// constraints are validated once against the finished graph rather than row by row.
void ImportSchema(const Config &config, InMemoryStorage &storage, const PersistedNames &names) {
  const DurableMetadata metadata{config};

  const auto in_own_transaction = [&storage](auto &&define) {
    auto accessor = storage.UniqueAccess();
    define(*accessor);
    if (!accessor->PrepareForCommitPhase(CommitArgs::make_main(std::make_unique<NoOpProtector>())).has_value()) {
      throw utils::BasicException("Cannot migrate the on-disk database: a schema definition failed to commit.");
    }
  };

  const auto fail = [](std::string_view what) {
    throw utils::BasicException("Cannot migrate the on-disk database: failed to recreate {}.", what);
  };

  for (const auto &label : metadata.LoadLabelIndexInfoIfExists().value_or(std::vector<std::string>{})) {
    in_own_transaction([&](Storage::Accessor &acc) {
      if (!acc.CreateIndex(acc.NameToLabel(names[label])).has_value()) fail("a label index");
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
      if (!acc.CreateIndex(acc.NameToLabel(*label), {PropertyPath{acc.NameToProperty(*property)}}).has_value()) {
        fail("a label-property index");
      }
    });
  }

  for (const auto &entry : metadata.LoadExistenceConstraintInfoIfExists().value_or(std::vector<std::string>{})) {
    const auto parts = utils::Split(entry, ",");
    in_own_transaction([&](Storage::Accessor &acc) {
      if (!acc.CreateExistenceConstraint(acc.NameToLabel(names[parts.at(0)]), acc.NameToProperty(names[parts.at(1)]))
               .has_value()) {
        fail("an existence constraint");
      }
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
      if (!acc.CreateUniqueConstraint(acc.NameToLabel(names[parts.at(0)]), properties).has_value()) {
        fail("a unique constraint");
      }
    });
  }
}

}  // namespace

bool HasOnDiskGraph(const Config &config) {
  const auto &directory = config.disk.main_storage_directory;
  if (!utils::DirExists(directory)) return false;

  // Only a directory inside this database's own data directory is its data. The on-disk paths
  // default to locations relative to the working directory, so a config that set a data directory
  // without re-rooting them still names whatever that working directory holds, which belongs to no
  // database. Migrating it would move another process's files and import a graph nobody asked for.
  const auto root = std::filesystem::weakly_canonical(std::filesystem::absolute(config.durability.storage_directory));
  const auto relative =
      std::filesystem::relative(std::filesystem::weakly_canonical(std::filesystem::absolute(directory)), root);
  return !relative.empty() && relative.native()[0] != '.';
}

std::filesystem::path Archive(const Config &config) {
  const auto archive = config.durability.storage_directory / kArchiveDirectory;
  std::error_code error;
  std::filesystem::create_directories(archive, error);
  if (error) {
    throw utils::BasicException(
        "Cannot archive the migrated on-disk database at '{}': {}", archive.string(), error.message());
  }

  for (const auto &directory : {config.disk.main_storage_directory,
                                config.disk.label_index_directory,
                                config.disk.label_property_index_directory,
                                config.disk.unique_constraints_directory,
                                config.disk.name_id_mapper_directory,
                                config.disk.id_name_mapper_directory,
                                config.disk.durability_directory,
                                config.disk.wal_directory}) {
    if (!utils::DirExists(directory)) continue;
    std::filesystem::rename(directory, archive / directory.filename(), error);
    if (error) {
      throw utils::BasicException(
          "Cannot archive the migrated on-disk directory '{}': {}", directory.string(), error.message());
    }
  }
  return archive;
}

ImportedGraph Import(const Config &config, InMemoryStorage &storage) {
  const OnDiskDatabase on_disk{config};
  const PersistedNames names{config.disk.id_name_mapper_directory};

  ImportedGraph imported;

  auto accessor = storage.UniqueAccess();
  // CreateVertexEx is how replication applies a graph whose gids were chosen elsewhere; it is
  // exposed on this accessor alone. The cast matches how the replication handlers reach it.
  auto *acc = static_cast<ReplicationAccessor *>(accessor.get());

  const auto set_properties = [&](auto &element, std::string_view buffer) {
    for (const auto &[property_id, value] : PropertyStore::CreateFromBuffer(buffer).Properties()) {
      const auto property = acc->NameToProperty(names[property_id.ToString()]);
      if (!element.SetProperty(property, value).has_value()) {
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

  ImportSchema(config, storage, names);
  return imported;
}

}  // namespace memgraph::storage::disk_migration
