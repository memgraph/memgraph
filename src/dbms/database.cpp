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

#include "dbms/database.hpp"

#include <functional>
#include <memory>

#include "spdlog/spdlog.h"

#include "dbms/database_info.hpp"
#include "dbms/database_protector.hpp"
#include "dbms/inmemory/replication_handlers.hpp"
#include "dbms/inmemory/storage_helper.hpp"
#include "flags/coord_flag_env_handler.hpp"
#include "flags/general.hpp"
#include "license/license.hpp"
#include "memory/db_arena.hpp"
#include "metrics/prometheus_metrics.hpp"
#include "query/stream/streams.hpp"
#include "query/trigger.hpp"
#include "storage/v2/database_protector.hpp"
#include "storage/v2/disk_migration/importer.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/storage.hpp"
#include "storage/v2/storage_mode.hpp"
#include "storage/v2/ttl.hpp"
#include "utils/exceptions.hpp"
#include "utils/logging.hpp"
#include "versioning/gate.hpp"
#ifdef MG_ENTERPRISE
#include "versioning/branch_ledger.hpp"
#include "versioning/startup.hpp"
#include "versioning/version_store.hpp"
#endif

template struct memgraph::utils::Gatekeeper<memgraph::dbms::Database>;

namespace memgraph::dbms {

struct PlanInvalidatorForDatabase : storage::PlanInvalidator {
  explicit PlanInvalidatorForDatabase(query::PlanCacheLRU &planCache) : plan_cache(planCache) {}

  auto invalidate_for_timestamp_wrapper(std::function<bool(uint64_t)> func) -> std::function<bool(uint64_t)> override {
    return [&plan_cache = plan_cache, func = std::move(func)](uint64_t timestamp) {
      return plan_cache.WithLock([&](query::PlanCache_t &cache) {
        auto do_reset = func(timestamp);
        if (do_reset) {
          cache.reset();
        }
        return do_reset;
      });
    };
  }

  bool invalidate_now(std::function<bool()> func) override {
    return plan_cache.WithLock([&](query::PlanCache_t &cache) {
      auto do_reset = func();
      if (do_reset) {
        cache.reset();
      }
      return do_reset;
    });
  }

 private:
  // Storage and Plan cache exist in Database
  // NOLINTNEXTLINE(cppcoreguidelines-avoid-const-or-ref-data-members)
  query::PlanCacheLRU &plan_cache;
};

Database::~Database() {
  // Every teardown path (drop, suspend, drop-recreate, process exit) destroys via this destructor, and
  // the cached 2PC accessor is storage-level, not gatekeeper-counted -- this is the one choke point
  // that reaches it. Safe: the body runs before storage_ is destroyed.
  //
  // Must not call any utils::Gatekeeper method here -- finish_suspend() holds GKInternals::mutex_
  // across ~Database (gatekeeper.hpp:394), so re-entry would self-deadlock.
  try {
    // GatekeeperGuard clears arena TLS around Database destruction; re-establish it so Abort()'s
    // delta walk allocates against this tenant's arena, not stale TLS.
    const memory::DbArenaScope db_arena_scope{this};
    InMemoryReplicationHandlers::AbortTwoPCForTenant(uuid());
  } catch (const std::exception &e) {
    // spdlog can throw; swallow it so it can't escape this implicitly-noexcept destructor (mirrors ~Gatekeeper).
    try {
      spdlog::error(
          "Database::~Database: failed to abort cached 2PC for tenant {}: {} -- prepared transaction stays pinned in "
          "the commit log.",
          std::string{uuid()},
          e.what());
    } catch (...) {  // NOLINT(bugprone-empty-catch)
    }
  } catch (...) {
    try {
      spdlog::error(
          "Database::~Database: failed to abort cached 2PC for tenant {} (unknown exception) -- prepared transaction "
          "stays pinned in the commit log.",
          std::string{uuid()});
    } catch (...) {  // NOLINT(bugprone-empty-catch)
    }
  }
}

std::unique_ptr<storage::Accessor> Database::Access(storage::StorageAccessType rw_type,
                                                    std::optional<storage::IsolationLevel> override_isolation_level,
                                                    std::optional<std::chrono::milliseconds> timeout) {
  return storage_->Access(rw_type, override_isolation_level, timeout);
}

std::unique_ptr<storage::Accessor> Database::UniqueAccess(
    std::optional<storage::IsolationLevel> override_isolation_level, std::optional<std::chrono::milliseconds> timeout) {
  return storage_->UniqueAccess(override_isolation_level, timeout);
}

std::unique_ptr<storage::Accessor> Database::ReadOnlyAccess(
    std::optional<storage::IsolationLevel> override_isolation_level, std::optional<std::chrono::milliseconds> timeout) {
  return storage_->ReadOnlyAccess(override_isolation_level, timeout);
}

std::string Database::name() const { return storage_->name(); }

utils::SafeString::ConstSafeWrapper Database::name_view() const { return storage_->name_view(); }

void Database::Rename(std::string_view new_name) {
  storage_->config_.salient.name = new_name;
  metrics_.Rename(new_name);
}

const utils::UUID &Database::uuid() const { return storage_->uuid(); }

const storage::Config &Database::config() const { return storage_->config_; }

storage::StorageMode Database::GetStorageMode() const noexcept { return storage_->GetStorageMode(); }

storage::ttl::TTL &Database::ttl() { return storage_->ttl_; }

memory::ArenaPool &Database::Arena() noexcept { return *db_arena_; }

memory::ArenaPool &Database::Arena() const noexcept { return *db_arena_; }

namespace {

// A coordinator reports no per-database metrics under OpenMetrics, and some databases ask not to be
// measured at all; both hold an empty registration, which releases nothing.
auto RegisterMetrics(storage::Config const &config) -> metrics::PrometheusMetrics::Registration {
  if (!config.register_metrics) return {};
  if (FLAGS_metrics_format == "OpenMetrics" && flags::CoordinationSetupInstance().IsCoordinator()) return {};
  return metrics::Metrics().AddDatabase(config.salient.uuid, config.salient.name.str());
}

}  // namespace

Database::Database(storage::Config config, [[maybe_unused]] kvstore::KVStore *durability, std::filesystem::path rel_dir)
    : metrics_(RegisterMetrics(config)),
      rel_dir_(std::move(rel_dir)),
      db_arena_(std::make_unique<memory::ArenaPool>(&db_memory_tracker_)),
      after_commit_trigger_pool_{1,
                                 // After-commit triggers run on a dedicated DB worker.
                                 // Keep a DB arena scope alive for the full worker lifetime.
                                 [this]() -> utils::ThreadPool::TaskSignature {
                                   auto db_arena_scope = std::make_unique<memory::DbArenaScope>(this);
                                   return [db_arena_scope = std::move(db_arena_scope)]() mutable {
                                     db_arena_scope.reset();
                                   };
                                 }},
      streams_(
          std::make_unique<query::stream::Streams>(config.durability.storage_directory / "streams", db_arena_.get())),
      plan_cache_{FLAGS_query_plan_cache_max_size} {
  // Route all constructor-body allocations (storage init, recovery, index structures) to this DB's arena.
  const memory::DbArenaScope db_arena_scope{this};

  // Postpone creation after the scope has been created
  trigger_store_ = std::make_unique<query::TriggerStore>(config.durability.storage_directory / "triggers");
  auto database_protector_factory = [this]() -> storage::DatabaseProtectorPtr {
    if (auto db_acc = gatekeeper_ref_.load(std::memory_order_acquire).access()) {
      return std::make_unique<DatabaseProtector>(*std::move(db_acc));
    }
    return nullptr;
  };

  // Bound the per-DB cap by the global --memory-limit; SetHardLimit(0) falls back to it.
  if (auto global_max = utils::total_memory_tracker.MaximumHardLimit(); global_max > 0) {
    db_total_memory_tracker_.SetMaximumHardLimit(global_max);
    db_total_memory_tracker_.SetHardLimit(0);
  }

  {
    // A data directory written by the withdrawn on-disk mode is carried into memory. The import
    // has to be durable for the archived directory to be safe to leave behind, so such a database
    // is served transactionally whatever it was configured as. Every other database keeps its
    // configured mode: a withdrawn mode read back from a durability file has already been mapped
    // to the transactional one on the way in.
    namespace migration = storage::disk_migration;
    const auto data_directory = config.durability.storage_directory;
    const auto archive = data_directory / migration::kArchiveDirectory;
    const bool waiting = migration::HasOnDiskGraph(data_directory);
    const bool underway = migration::MigrationUnderway(data_directory);
    const bool anything_to_migrate = waiting || underway;

    // Both refusals leave the directories where they are, so a startup that allows the migration
    // still finds them. Durability is what makes archiving the originals safe, and an instance
    // that does not read its own durability back would hold the graph for one run and come up
    // empty after it, with nothing looking at the archive again.
    const auto refusal = [&config]() -> std::string_view {
      if (!FLAGS_storage_migrate_from_on_disk) return "--storage-migrate-from-on-disk is false";
      if (!config.durability.recover_on_startup) {
        return "--data-recovery-on-startup is false, and a graph read into memory under it would not survive a restart";
      }
      return {};
    }();
    const bool migrate = anything_to_migrate && refusal.empty();

    if (migrate) {
      config.salient.storage_mode = memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL;
    }

    if (!versioning::Enabled(config)) {
      storage_ = dbms::CreateInMemoryStorage(std::move(config),
                                             std::make_unique<PlanInvalidatorForDatabase>(plan_cache_),
                                             metrics_.handles(),
                                             database_protector_factory,
                                             db_arena_.get(),
                                             &db_embedding_memory_tracker_);
    }
#ifdef MG_ENTERPRISE
    else {
      DMG_ASSERT(config.salient.storage_mode == storage::StorageMode::IN_MEMORY_TRANSACTIONAL,
                 "ValidateStartupConfig admits versioning only for in-memory transactional storage");
      DMG_ASSERT(durability != nullptr && !rel_dir_.empty(), "Graph Versioning requires the DBMS durability store");
      const versioning::CreateMain create_main = [&](storage::Config main_config,
                                                     storage::durability::HistoryFloor history_floor) {
        return dbms::CreateInMemoryStorage(std::move(main_config),
                                           std::make_unique<PlanInvalidatorForDatabase>(plan_cache_),
                                           metrics_.handles(),
                                           database_protector_factory,
                                           db_arena_.get(),
                                           &db_embedding_memory_tracker_,
                                           history_floor);
      };
      auto opened = versioning::OpenMainWithBranches(config,
                                                     versioning::BranchLedger{*durability, rel_dir_},
                                                     license::global_license_checker.IsEnterpriseValidFast(),
                                                     create_main,
                                                     static_cast<size_t>(FLAGS_query_plan_cache_max_size));
      storage_ = std::move(opened.storage);
      version_store_ = std::move(opened.version_store);
    }
#endif

    if (underway && !migrate) {
      // The escape hatch out of a migration that keeps failing, so it has to leave the migration
      // exactly as it found it. What the database serves here is whatever that migration had
      // committed, which can be its graph without the indexes and constraints that go with it.
      spdlog::warn(
          "Database '{}' is coming up in the middle of a migration out of the on-disk storage mode, which is not "
          "being finished because {}. What it holds is whatever that migration committed, which may be a graph "
          "without the indexes and constraints the on-disk database had. The on-disk files are at '{}', and the "
          "first startup that allows the migration finishes it.",
          storage_->name(),
          refusal,
          (data_directory / migration::kArchiveDirectory).string());
    } else if (anything_to_migrate && !migrate) {
      spdlog::warn(
          "Database '{}' holds data written by the on-disk storage mode, which has been removed, and is coming up "
          "without it because {}. The files are untouched at '{}' and will be read in on the first startup that "
          "allows it.",
          storage_->name(),
          refusal,
          data_directory.string());
    } else if (migrate) {
      auto &in_memory = static_cast<storage::InMemoryStorage &>(*storage_);
      // Reported before the attempt, so an import that the memory limit stops has already said how
      // much there was to read.
      const auto recorded = migration::ReadRecordedSize(waiting ? data_directory : archive);
      spdlog::info(
          "Database '{}' is reading in a graph the on-disk storage mode left behind, recorded as holding {} "
          "vertices and {} edges.",
          in_memory.name(),
          recorded.vertices ? std::to_string(*recorded.vertices) : "an unrecorded number of",
          recorded.edges ? std::to_string(*recorded.edges) : "an unrecorded number of");

      // A graph already here with no migration underway is the one case that cannot be resolved:
      // the on-disk mode wrote no snapshots or WAL, so it was recovered from durability belonging
      // to an earlier in-memory life of this directory, and the two must not be merged. Refused
      // before anything is recorded or moved, because a migration marked as started and then
      // refused reads, next time, as one that imported this graph and did not get to say so.
      if (!underway) migration::RefuseAStorageThatAlreadyHoldsAGraph(data_directory, in_memory);

      // With a migration underway, a graph here is the one its import committed, and what is left
      // to do is the schema.
      const bool imported_already = underway && in_memory.Access(storage::READ)->ApproximateVertexCount() != 0;

      if (!underway) migration::BeginMigration(data_directory);
      // Archived whatever is still sitting in the data directory, which is the whole of it on a
      // first attempt and whatever an interrupted one did not get to. Gating this on the one
      // directory detection looks at would skip the rest after an interrupted archive, and the
      // import would then read a database missing the directories its schema was recorded in.
      migration::Archive(data_directory);

      storage::disk_migration::ImportedGraph imported;
      try {
        // The graph and the schema commit separately, so each is skipped only once it is there: the
        // graph when a previous attempt committed it, a definition when a previous attempt made it.
        if (!imported_already) imported = migration::ImportGraph(archive, in_memory);
        migration::ImportSchema(archive, in_memory);
        // Durable before the marker says the migration is done, whatever this database's durability
        // settings would otherwise have written and whenever they would have written it.
        if (!in_memory.CreateSnapshot(true, "on-disk migration").has_value()) {
          throw utils::BasicException(
              "Cannot migrate the on-disk database: the imported graph could not be made durable.");
        }
      } catch (...) {
        // The directories go back so a retry finds them. The marker stays: it is the only record
        // that a graph found here next time is one this migration put there, and clearing it would
        // leave a committed graph indistinguishable from one the data directory already had.
        migration::Restore(archive, data_directory);
        throw;
      }

      migration::EndMigration(data_directory);

      if (imported_already) {
        spdlog::warn(
            "Database '{}' finished a migration out of the on-disk storage mode that an earlier startup had read in "
            "but not recorded as done. The graph was already there. The files that mode wrote are kept at '{}', as "
            "RocksDB recovered them when they were read, and are not read again.",
            in_memory.name(),
            archive.string());
      } else {
        spdlog::warn(
            "Database '{}' held data written by the on-disk storage mode, which has been removed. Its {} vertices and "
            "{} edges now live in memory and are served as IN_MEMORY_TRANSACTIONAL. The files that mode wrote are "
            "kept at '{}', as RocksDB recovered them when they were read, and are not read again.",
            in_memory.name(),
            imported.vertices,
            imported.edges,
            archive.string());
      }
    }
  }

  // Recovery adopts the uuid of the snapshot or WAL it recovered from, which need not be the one the
  // registration was made under.
  metrics_.Rebind(storage_->uuid());
}

DatabaseInfo Database::GetInfo() const {
  DatabaseInfo info;
  info.storage_info = storage_->GetInfo();
  info.triggers = trigger_store_->GetTriggerInfo().size();
  info.streams = streams_->GetStreamInfo().size();
  info.db_memory_tracked = DbMemoryUsage();
  info.db_peak_memory_tracked = DbPeakMemoryUsage();
  info.db_storage_memory_tracked = DbStorageMemoryUsage();
  info.db_embedding_memory_tracked = DbEmbeddingMemoryUsage();
  info.db_query_memory_tracked = DbQueryMemoryUsage();
  return info;
}

void Database::AddTask(utils::ThreadPool::TaskSignature new_task) {
  if (!after_commit_trigger_pool_.AddTask(std::move(new_task))) {
    spdlog::warn(
        "Database '{}': could not schedule an after commit trigger because the database's background tasks are "
        "already shut down (database is being dropped or the process is shutting down); the trigger will not run.",
        name());
  }
}

void Database::StopAllBackgroundTasks() {
  streams()->Shutdown();
  // Signal any in-flight after-commit trigger to abort, so the pool join below cannot block on a
  // long-running trigger that holds an accessor pinning this database.
  after_commit_trigger_status_.store(query::TransactionStatus::TERMINATED, std::memory_order_release);
  auto const discarded = thread_pool()->ShutDown();
  if (discarded != 0) {
    spdlog::warn(
        "Database '{}': shutting down background tasks discarded {} queued after commit trigger execution(s); "
        "these triggers will not run.",
        name(),
        discarded);
  }
  storage_->StopAllBackgroundTasks();
}

}  // namespace memgraph::dbms

// DbArenaScope constructor implementation (Database* variant) - defined here
// to avoid circular include between db_arena.cpp and database.hpp
namespace memgraph::memory {
DbArenaScope::DbArenaScope(const memgraph::dbms::Database *db) : DbArenaScope(db != nullptr ? &db->Arena() : nullptr) {}
}  // namespace memgraph::memory
