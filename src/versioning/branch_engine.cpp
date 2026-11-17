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

#include "versioning/branch_engine.hpp"

#include <fmt/format.h>

#include <string_view>
#include <utility>

#include "memory/db_arena.hpp"
#include "utils/atomic_utils.hpp"
#include "utils/exceptions.hpp"
#include "utils/logging.hpp"
#include "utils/scheduler.hpp"
#include "utils/uuid.hpp"

namespace memgraph::versioning {

namespace {

// Mirrors rather than shares main's EnumStore (separate Storage instances, separate locks); in-order registration
// reproduces the positional enum ids (RegisterEnum: id = insertion position).
void MirrorMainEnumsIntoBranchStorage(storage::InMemoryStorage &branch_storage, const storage::EnumStore &main_enums) {
  auto registered = main_enums.AllRegistered();

  // One UniqueAccess for all enums: unlike CreateIndex, CreateEnum does not downgrade the access.
  auto unique_acc = branch_storage.UniqueAccess();
  for (const auto &[type_str, value_strs] : registered) {
    auto created = unique_acc->CreateEnum(type_str, value_strs);
    MG_ASSERT(created.has_value(),
              "BranchCore::Build: mirroring main's enum '{}' onto a freshly-built, otherwise-empty "
              "branch storage failed -- should be impossible.",
              type_str);
  }
  auto protector = branch_storage.make_database_protector();
  MG_ASSERT(protector != nullptr,
            "BranchCore::Build: failed to obtain a database protector for the freshly-built branch "
            "storage while mirroring main's enum definitions -- should be impossible (a null "
            "database_protector_factory_ always resolves to a non-null DefaultDatabaseProtector, storage.cpp).");
  auto commit_res = unique_acc->PrepareForCommitPhase(storage::CommitArgs::make_main(std::move(protector)));
  MG_ASSERT(commit_res.has_value(), "BranchCore::Build: enum-definition mirror commit failed.");
}

std::string HistoricalOpenFailure(storage::InMemoryStorage::HistoricalAccessError error, uint64_t fork_ts,
                                  std::string_view what) {
  using Error = storage::InMemoryStorage::HistoricalAccessError;
  switch (error) {
    case Error::ForkTimestampNotPinned:
      return fmt::format("{}: its fork point (timestamp {}) is no longer retained.", what, fork_ts);
    case Error::StorageModeNotTransactional:
      return fmt::format("{}: graph versioning requires IN_MEMORY_TRANSACTIONAL storage mode.", what);
  }
  std::unreachable();
}

}  // namespace

storage::Config BranchStorageConfig(const storage::Config &main_config, storage::StorageMode live_mode) {
  storage::Config config = main_config;
  // main_config keeps the mode main started in; SET STORAGE MODE changes only the live one, and a stale analytical
  // mode would build a branch storage without MVCC deltas.
  config.salient.storage_mode = live_mode;
  // Fresh UUID so no registry aliases main; the NAME stays main's, read live via ReportNameOf, because main can be
  // renamed.
  config.salient.uuid = utils::UUID{};
  // The branch storage's indexes mirror main's at the fork; an auto-created one would be built under read-only access
  // that blocks branch writers, and its metadata delta is not one a branch WAL can replay.
  config.salient.items.enable_label_index_auto_creation = false;
  config.salient.items.enable_edge_type_index_auto_creation = false;
  // SHOW SCHEMA INFO reads main's tracker, never the branch storage's.
  config.salient.items.enable_schema_info = false;
  // Base-edge overlays are Edge objects, so the branch storage keeps properties on edges whatever main has.
  config.salient.items.properties_on_edges = true;
  // Overlays and native edges are all heavy, so teardown frees nothing by hand.
  config.salient.items.storage_light_edge = false;
  // Narrowing is unbenched on the branch storage, so branch commits keep the full commit lock.
  config.experimental_commit_lock_narrowing = false;
  // config.gc stays main's: the branch storage needs its own GC or committed branch deltas are never freed while
  // another transaction is active. The branch storage is never durable: no WAL, snapshot or recovery (a recovery
  // failure would Clear() the shared mapper).
  config.durability.snapshot_wal_mode = storage::Config::Durability::SnapshotWalMode::DISABLED;
  config.durability.snapshot_interval = utils::SchedulerInterval{};
  config.durability.recover_on_startup = false;
  config.durability.snapshot_on_exit = false;
  // Unique per build so the branch storage never aliases main's directory (disk usage, file-retainer locks).
  config.durability.storage_directory =
      config.durability.storage_directory / "versioning_branch_storage" / utils::GenerateUUID();
  config.durability.root_data_directory = config.durability.storage_directory;
  return config;
}

std::expected<std::shared_ptr<BranchCore>, BranchCore::BuildError> BranchCore::Build(
    storage::InMemoryStorage &main, uint64_t fork_ts, std::optional<RecordedFloors> recorded) {
  const memory::DbArenaScope db_arena_scope{main.DbArenaPool()};

  // Pinned first so an unpinned fork fails before the branch storage is built; the accessor's shared hold also keeps
  // CREATE ENUM (UNIQUE) out while the enum store is mirrored below.
  auto hist_exp = main.HistoricalAccess(fork_ts);
  if (!hist_exp.has_value()) {
    return std::unexpected(
        BuildError{.message = HistoricalOpenFailure(hist_exp.error(), fork_ts, "Cannot open the branch")});
  }
  std::unique_ptr<storage::Storage::Accessor> historical = std::move(*hist_exp);

  const storage::Config config = BranchStorageConfig(main.config_, main.GetStorageMode());
  // Only the unreleased-delta gauge is shared, so branch memory shows up under the tenant.
  metrics::DatabaseMetricHandles metric_handles{};
  metric_handles.unreleased_delta_objects = main.metric_handles_.unreleased_delta_objects;
  auto branch_storage = std::make_unique<storage::InMemoryStorage>(config,
                                                                   std::nullopt,
                                                                   std::make_unique<storage::PlanInvalidatorDefault>(),
                                                                   metric_handles,
                                                                   nullptr,
                                                                   main.DbArenaPool(),
                                                                   nullptr,
                                                                   storage::durability::HistoryBounds{},
                                                                   main.GetSharedNameIdMapper());
  branch_storage->ReportNameOf(main);

  // Done before the core is visible to any session, so the branch storage never needs UNIQUE access afterwards.
  MirrorMainEnumsIntoBranchStorage(*branch_storage, historical->GetEnumStoreShared());

  // Read after the fork pin: gids visible at fork_ts are below the floors, every later allocation is at or above.
  return std::shared_ptr<BranchCore>(
      new BranchCore(&main,
                     fork_ts,
                     std::move(branch_storage),
                     recorded ? recorded->vertex_gid_floor : main.vertex_id_.load(std::memory_order_acquire),
                     recorded ? recorded->edge_gid_floor : main.edge_id_.load(std::memory_order_acquire)));
}

BranchCore::BranchCore(storage::InMemoryStorage *main, uint64_t fork_ts,
                       std::unique_ptr<storage::InMemoryStorage> branch_storage, uint64_t vertex_gid_floor,
                       uint64_t edge_gid_floor)
    : main_(main),
      fork_ts_(fork_ts),
      vertex_gid_floor_(vertex_gid_floor),
      edge_gid_floor_(edge_gid_floor),
      vertex_gid_ceiling_(vertex_gid_floor),
      edge_gid_ceiling_(edge_gid_floor),
      branch_storage_(std::move(branch_storage)) {
  // Overlays keep base gids and the branch storage's index scans skip entries at or above its own counters, so the
  // counters start at the floors; native gids come from main's counters and raise these again by fetch_max.
  atomic_fetch_max_explicit(&branch_storage_->vertex_id_, vertex_gid_floor_, std::memory_order_acq_rel);
  atomic_fetch_max_explicit(&branch_storage_->edge_id_, edge_gid_floor_, std::memory_order_acq_rel);
}

void BranchCore::ReserveNativeGid(GidKind kind, uint64_t gid) {
  auto &known = kind == GidKind::kVertex ? vertex_gid_ceiling_ : edge_gid_ceiling_;
  if (gid < known.load(std::memory_order_acquire)) [[likely]]
    return;
  if (!gid_reserver_) return;
  const auto ceiling = gid_reserver_(kind, gid + 1);
  if (!ceiling) throw utils::BasicException("{}", ceiling.error());
  atomic_fetch_max_explicit(&known, *ceiling, std::memory_order_release);
}

// Reset first: the branch storage's deltas and indexes point at overlays owned by the overlay indexes.
BranchCore::~BranchCore() {
  teardown_scope_.emplace(main_->DbArenaPool());
  branch_storage_.reset();
}

}  // namespace memgraph::versioning
