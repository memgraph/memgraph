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
#include <chrono>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>

#include "memory/db_arena_fwd.hpp"
#include "metrics/prometheus_metrics.hpp"
#include "query/context.hpp"
#include "query/plan_cache.hpp"
#include "storage/v2/access_type.hpp"
#include "storage/v2/config.hpp"
#include "storage/v2/isolation_level.hpp"
#include "storage/v2/storage_mode.hpp"
#include "utils/gatekeeper.hpp"
#include "utils/safe_string.hpp"
#include "utils/thread_pool.hpp"
#include "utils/uuid.hpp"

namespace memgraph::storage {
class Storage;
class Accessor;

namespace ttl {
class TTL;
}  // namespace ttl
}  // namespace memgraph::storage

namespace memgraph::query {
struct TriggerStore;

namespace stream {
class Streams;
}  // namespace stream
}  // namespace memgraph::query

namespace memgraph::metrics {
struct DatabaseMetricHandles;
}  // namespace memgraph::metrics

#ifdef MG_ENTERPRISE
namespace memgraph::versioning {
class VersionStore;
}  // namespace memgraph::versioning
#endif

namespace memgraph::kvstore {
class KVStore;
}

namespace memgraph::dbms {

struct DatabaseInfo;

/**
 * @brief Class containing everything associated with a single Database
 *
 */
class Database {
 public:
  /**
   * @brief Construct a new Database object
   *
   * @param config storage configuration
   */
  /// `durability` is the DBMS durability KVStore holding the branch ledger (enterprise only), keyed by `rel_dir`, the
  /// database's directory relative to the DBMS root; the store must outlive the Database. Both may be left out only
  /// with Graph Versioning off: with it on, a null store or an empty `rel_dir` asserts.
  explicit Database(storage::Config config, kvstore::KVStore *durability = nullptr, std::filesystem::path rel_dir = {});
  ~Database();

  /**
   * @brief Returns the raw storage pointer.
   * @note Ideally everybody would be using an accessor
   * TODO: Remove
   *
   * @return storage::Storage*
   */
  storage::Storage *storage() { return storage_.get(); }

  storage::Storage const *storage() const { return storage_.get(); }

  /**
   * @brief Storage's Accessor
   *
   * @param override_isolation_level
   * @return std::unique_ptr<storage::Accessor>
   */
  std::unique_ptr<storage::Accessor> Access(storage::StorageAccessType rw_type = storage::StorageAccessType::WRITE,
                                            std::optional<storage::IsolationLevel> override_isolation_level = {},
                                            std::optional<std::chrono::milliseconds> timeout = std::nullopt);

  std::unique_ptr<storage::Accessor> UniqueAccess(std::optional<storage::IsolationLevel> override_isolation_level = {},
                                                  std::optional<std::chrono::milliseconds> timeout = std::nullopt);

  std::unique_ptr<storage::Accessor> ReadOnlyAccess(
      std::optional<storage::IsolationLevel> override_isolation_level = {},
      std::optional<std::chrono::milliseconds> timeout = std::nullopt);

  /**
   * @brief Unique storage identified (name)
   *
   * @return std::string
   */
  std::string name() const;

  utils::SafeString::ConstSafeWrapper name_view() const;

  void Rename(std::string_view new_name);

  // Opt-in customization point utils::GatekeeperLabelFor<Database> detects via SFINAE (see
  // gatekeeper.hpp) so ~Gatekeeper's stall warning can name the tenant — looks unused otherwise.
  std::string gatekeeper_label() const { return name(); }

  // Opt-in customization point utils::Gatekeeper<Database> calls once this database is in place. The
  // handle stays valid across rename and gatekeeper moves, so background workers pin this database by it.
  void BindGatekeeper(utils::Gatekeeper<Database>::Ref ref) { gatekeeper_ref_.store(ref, std::memory_order_release); }

  /**
   * @brief Unique storage identified (uuid)
   *
   * @return const utils::UUID&
   */
  const utils::UUID &uuid() const;

  /// The directory relative to the DBMS root that the database was built with; keys its branch ledger.
  const std::filesystem::path &rel_dir() const { return rel_dir_; }

  /**
   * @brief Returns the storage configuration
   *
   * @return const storage::Config&
   */
  const storage::Config &config() const;

  /**
   * @brief Get the storage mode
   *
   * @return storage::StorageMode
   */
  storage::StorageMode GetStorageMode() const noexcept;

  /**
   * @brief Get the storage info
   *
   * @param force_directory Use the configured directory, do not try to decipher the multi-db version
   * @return DatabaseInfo
   */
  DatabaseInfo GetInfo() const;

  /**
   * @brief Returns the raw TriggerStore pointer
   *
   * @return query::TriggerStore*
   */
  query::TriggerStore *trigger_store() { return trigger_store_.get(); }

  /**
   * @brief Returns the raw Streams pointer
   *
   * @return query::stream::Streams*
   */
  query::stream::Streams *streams() { return streams_.get(); }

#ifdef MG_ENTERPRISE
  /// Branch registry; null unless versioning is enabled and the database is IN_MEMORY_TRANSACTIONAL.
  versioning::VersionStore *version_store() { return version_store_.get(); }
#endif

  /**
   * @brief Returns the raw ThreadPool pointer (used for after commit triggers)
   *
   * @return utils::ThreadPool*
   */
  utils::ThreadPool *thread_pool() { return &after_commit_trigger_pool_; }

  // See after_commit_trigger_status_.
  std::atomic<query::TransactionStatus> *after_commit_trigger_status() { return &after_commit_trigger_status_; }

  // See after_commit_triggers_mutex_.
  std::timed_mutex &after_commit_triggers_mutex() { return after_commit_triggers_mutex_; }

  /**
   * @brief Add task to the after commit trigger thread pool.
   *
   * A task scheduled after StopAllBackgroundTasks() is dropped and logged, not run.
   *
   * @param new_task
   */
  void AddTask(utils::ThreadPool::TaskSignature new_task);

  query::PlanCacheLRU *plan_cache() { return &plan_cache_; }

  storage::ttl::TTL &ttl();

  /**
   * @brief Useful when trying to gracefully destroy Database.
   *
   * Tasks might have an accessor to the database, and so, might forbid it from being destroyed.
   * Call this function before attempting to destroy a database object.
   * This does not affect stream's, trigger's or ttl's durable data. We will restore to the state prior to shutdown.
   *
   */
  void StopAllBackgroundTasks();

  /// Returns the database arena pool for per-thread arena management
  memory::ArenaPool &Arena() noexcept;
  memory::ArenaPool &Arena() const noexcept;

  /// Total memory tracked for this database (storage + embeddings + query).
  /// This is the sum of all per-DB trackers and represents the tenant enforcement total.
  /// Note: Allocations from unpinned query threads may not be fully captured.
  int64_t DbMemoryUsage() const noexcept { return db_total_memory_tracker_.Amount(); }

  /// Peak of total memory tracked for this database.
  int64_t DbPeakMemoryUsage() const noexcept { return db_total_memory_tracker_.Peak(); }

  /// Storage memory only (vertices, edges, indices). Tracked via per-DB arena hooks.
  int64_t DbStorageMemoryUsage() const noexcept { return db_memory_tracker_.Amount(); }

  /// Vector index (embedding) memory only. Tracked via per-DB arena hooks.
  int64_t DbEmbeddingMemoryUsage() const noexcept { return db_embedding_memory_tracker_.Amount(); }

  /// Query execution (PMR) memory only. Tracked via TrackingMemoryResource.
  int64_t DbQueryMemoryUsage() const noexcept { return db_query_memory_tracker_.Amount(); }

  utils::MemoryTracker *DbQueryMemoryTracker() noexcept { return &db_query_memory_tracker_; }

  void SetTenantMemoryLimit(int64_t bytes) { db_total_memory_tracker_.SetHardLimit(bytes); }

  int64_t TenantMemoryLimit() const noexcept { return db_total_memory_tracker_.HardLimit(); }

  // RAII guard used by utils::Gatekeeper<Database> to ensure construction and
  // destruction of Database happen with a clean arena TLS state, preventing
  // cross-DB arena pool collisions and tcache mis-attribution.
  struct GatekeeperGuard {
    memory::DbArenaTlsState prev_;

    GatekeeperGuard() noexcept : prev_(std::exchange(memory::tls_db_arena_state, {})) {}

    GatekeeperGuard(const GatekeeperGuard &) noexcept = delete;
    GatekeeperGuard &operator=(const GatekeeperGuard &) noexcept = delete;
    GatekeeperGuard(GatekeeperGuard &&) noexcept = delete;
    GatekeeperGuard &operator=(GatekeeperGuard &&) noexcept = delete;

    ~GatekeeperGuard() noexcept { memory::tls_db_arena_state = prev_; }
  };

  metrics::DatabaseMetricHandles const *metric_handles() const { return &metrics_.handles(); }

  metrics::DatabaseMetricHandles *metric_handles() { return &metrics_.handles(); }

 private:
  // Declared first so it is released last: the storage's garbage collector writes to these metrics
  // until it is joined, which happens while the storage is being destroyed.
  metrics::PrometheusMetrics::Registration metrics_;

  std::filesystem::path rel_dir_;  //!< directory relative to the DBMS root, as stored in the durable entry

  // Enforcement-only: caps total per-DB memory (tenant profile limit).
  // No parent — does not roll up to any global. Per-DB domain trackers list this
  // as their second parent so every allocation is counted here AND in the domain global.
  utils::MemoryTracker db_total_memory_tracker_;
  // Domain trackers: parent1 = global domain aggregator (for AI_PLATFORM license limits),
  //                  parent2 = db_total_memory_tracker_ (for tenant limit enforcement).
  utils::MemoryTracker db_memory_tracker_{&utils::graph_memory_tracker, &db_total_memory_tracker_};
  utils::MemoryTracker db_embedding_memory_tracker_{&utils::vector_index_memory_tracker, &db_total_memory_tracker_};
  // Query memory tracker: only enforces tenant limits. Domain aggregation happens via
  // extent hooks on the default arena (global_graph_arena_hooks → graph_memory_tracker).
  // Avoids double-counting: if this had graph_memory_tracker as parent, we'd count each
  // query PMR byte twice (once via TrackingMemoryResource::Alloc, once via arena hooks).
  utils::MemoryTracker db_query_memory_tracker_{&db_total_memory_tracker_};
  std::unique_ptr<memory::ArenaPool> db_arena_;  //!< Per-DB jemalloc arena pool with tracking hooks

  // Declared before storage_ so it outlives the storage's TTL and async-indexer threads, which read it.
  std::atomic<utils::Gatekeeper<Database>::Ref> gatekeeper_ref_{};
  std::unique_ptr<storage::Storage> storage_;           //!< Underlying storage
  std::unique_ptr<query::TriggerStore> trigger_store_;  //!< Triggers associated with the storage
#ifdef MG_ENTERPRISE
  // Declared after storage_ so it is destroyed first: its GC-pin callbacks capture a raw InMemoryStorage*
  // and its BranchCores reference storage_.
  std::unique_ptr<versioning::VersionStore> version_store_;
#endif
  // One-way latch: transitions ACTIVE → TERMINATED exactly once (during force-drop teardown) and is
  // never reset. After-commit triggers run on after_commit_trigger_pool_ outside the interpreter's
  // transaction registry, so they cannot be aborted through the normal transaction-status path; this
  // atomic is the cooperative abort signal. StopAllBackgroundTasks() stores TERMINATED here BEFORE
  // joining the pool, so a running trigger observes the transition via StoppingContext::MustAbort()
  // and exits promptly.
  // Declaration order matters: members destruct in reverse declaration order, so declaring this
  // BEFORE after_commit_trigger_pool_ guarantees the atomic outlives the pool's worker-thread join
  // at destruction — mirroring the store-before-join guarantee provided at runtime.
  std::atomic<query::TransactionStatus> after_commit_trigger_status_{query::TransactionStatus::ACTIVE};
  // Held for each run of the AFTER COMMIT triggers, so the database runs them one transaction at a time. The pool
  // has a single worker, but a batch of a periodic commit runs its triggers on the query's own thread. Declared
  // before the pool so it outlives the worker.
  std::timed_mutex after_commit_triggers_mutex_;
  utils::ThreadPool after_commit_trigger_pool_{1};   //!< Thread pool for after commit triggers
  std::unique_ptr<query::stream::Streams> streams_;  //!< Streams associated with the storage
  query::PlanCacheLRU plan_cache_;                   //!< Plan cache associated with the storage
};

}  // namespace memgraph::dbms
extern template struct memgraph::utils::Gatekeeper<memgraph::dbms::Database>;
