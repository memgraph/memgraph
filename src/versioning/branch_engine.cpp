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
#include <boost/container/small_vector.hpp>

#include <algorithm>
#include <chrono>
#include <concepts>
#include <map>
#include <mutex>
#include <ranges>
#include <shared_mutex>
#include <span>
#include <string_view>
#include <tuple>
#include <unordered_set>
#include <utility>
#include <vector>

#include "memory/db_arena.hpp"
#include "metrics/metric_handles.hpp"
#include "storage/v2/exceptions.hpp"
#include "storage/v2/indices/active_indices.hpp"
#include "storage/v2/mvcc.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/transaction.hpp"
#include "utils/atomic_utils.hpp"
#include "utils/exceptions.hpp"
#include "utils/logging.hpp"
#include "utils/scheduler.hpp"
#include "utils/uuid.hpp"
#include "versioning/overlay_merge.hpp"
#include "versioning/overlay_state.hpp"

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
  auto commit_res =
      unique_acc->PrepareForCommitPhase(storage::CommitArgs::make_main(std::move(protector)).without_wal());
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

// Mirrors main's index definitions (not contents) so the planner picks index scans on the branch. The branch storage's
// indexes hold the branch-native objects and the overlays of changed base objects.
void MirrorMainIndexDefinitionsIntoBranchStorage(storage::InMemoryStorage &branch_storage,
                                                 const storage::IndicesInfo &main_indices) {
  // One accessor per index: CreateIndex downgrades READ_ONLY access to READ.
  auto const mirror = [&branch_storage](auto &&create) {
    auto acc = branch_storage.ReadOnlyAccess();
    auto const created = create(*acc);
    MG_ASSERT(created.has_value(),
              "BranchCore::Build: mirroring one of main's indexes onto the empty branch storage failed.");
    auto protector = branch_storage.make_database_protector();
    MG_ASSERT(protector != nullptr, "BranchCore::Build: no database protector for the branch storage.");
    auto const committed =
        acc->PrepareForCommitPhase(storage::CommitArgs::make_main(std::move(protector)).without_wal());
    MG_ASSERT(committed.has_value(), "BranchCore::Build: index-definition mirror commit failed.");
  };
  for (const auto &label : main_indices.label) {
    mirror([&](storage::Storage::Accessor &acc) { return acc.CreateIndex(label); });
  }
  for (const auto &entry : main_indices.label_properties) {
    mirror(
        [&](storage::Storage::Accessor &acc) { return acc.CreateIndex(entry.label, entry.properties, entry.order); });
  }
  for (const auto &property : main_indices.vertex_property) {
    mirror([&](storage::Storage::Accessor &acc) { return acc.CreateGlobalVertexIndex(property); });
  }
  for (const auto &edge_type : main_indices.edge_type) {
    mirror([&](storage::Storage::Accessor &acc) { return acc.CreateIndex(edge_type); });
  }
  for (const auto &[edge_type, property] : main_indices.edge_type_property) {
    mirror([&](storage::Storage::Accessor &acc) { return acc.CreateIndex(edge_type, property); });
  }
  for (const auto &property : main_indices.edge_property) {
    mirror([&](storage::Storage::Accessor &acc) { return acc.CreateGlobalEdgeIndex(property); });
  }
}

}  // namespace

storage::Config BranchStorageConfig(const storage::Config &main_config) {
  storage::Config config = main_config;
  // main's config_ mode can be stale after SET STORAGE MODE; Build opens HistoricalAccess first, which guarantees main
  // is transactional.
  config.salient.storage_mode = storage::StorageMode::IN_MEMORY_TRANSACTIONAL;
  // The branch storage's identity in WAL headers must not equal main's. The name only labels this storage's logs.
  config.salient.uuid = utils::UUID{};
  config.salient.name = fmt::format("{}@branch", main_config.salient.name.str());
  // The branch storage's indexes mirror main's at the fork; an auto-created one would be built under read-only access
  // that blocks branch writers, and its metadata delta is not one a branch WAL can replay.
  config.salient.items.enable_label_index_auto_creation = false;
  config.salient.items.enable_edge_type_index_auto_creation = false;
  // SHOW SCHEMA INFO reads main's tracker, never the branch storage's.
  config.salient.items.enable_schema_info = false;
  // Base-edge overlays are Edge objects, so the branch storage keeps properties on edges whatever main has.
  config.salient.items.properties_on_edges = true;
  // Overlays and native edges are Edge objects in edges_; FindEdge and GC branch on light edges.
  config.salient.items.storage_light_edge = false;
  // Main's telemetry label counts are not the branch storage's.
  config.track_label_counts = false;
  // delta_on_identical_property_update is inherited from main on purpose (native writes; overlay writes always add a
  // delta).
  config.experimental_commit_lock_narrowing = false;
  // config.gc stays main's: the branch storage needs its own GC or committed branch deltas are never freed while
  // another transaction is active. No snapshot or recovery (a recovery failure would Clear() the shared mapper); Build
  // enables the WAL.
  config.durability.snapshot_wal_mode = storage::Config::Durability::SnapshotWalMode::DISABLED;
  config.durability.snapshot_interval = utils::SchedulerInterval{};
  config.durability.recover_on_startup = false;
  config.durability.snapshot_on_exit = false;
  // Unique per build; keeps main's disk-usage report off the branch storage (retainer locks are per storage).
  config.durability.storage_directory =
      config.durability.storage_directory / "versioning_branch_storage" / utils::GenerateUUID();
  return config;
}

std::expected<std::unique_ptr<BranchCore>, BranchCore::BuildError> BranchCore::Build(
    storage::InMemoryStorage &main, const ForkPoint &fork, uint64_t fork_ts, uint64_t branch_id,
    std::optional<storage::LentHold> main_hold) {
  const memory::DbArenaScope db_arena_scope{main.DbArenaPool()};

  // Pinned first so an unpinned fork fails before the branch storage is built; the accessor's shared hold also keeps
  // CREATE ENUM (UNIQUE) out while the enum store is mirrored below.
  std::unique_ptr<storage::Storage::Accessor> owned;
  storage::Storage::Accessor::GuardBorrowedAccessor borrowed{nullptr, {}};
  const storage::Storage::Accessor *historical = nullptr;
  if (main_hold) {
    auto hist_exp = main.HistoricalAccess(fork_ts, *main_hold);
    if (!hist_exp.has_value()) {
      return std::unexpected(
          BuildError{.message = HistoricalOpenFailure(hist_exp.error(), fork_ts, "Cannot open the branch")});
    }
    borrowed = std::move(*hist_exp);
    historical = borrowed.get();
  } else {
    auto hist_exp = main.HistoricalAccess(fork_ts);
    if (!hist_exp.has_value()) {
      return std::unexpected(
          BuildError{.message = HistoricalOpenFailure(hist_exp.error(), fork_ts, "Cannot open the branch")});
    }
    owned = std::move(*hist_exp);
    historical = owned.get();
  }

  storage::Config config = BranchStorageConfig(main.config_);
  MG_ASSERT(main.config_.durability.snapshot_wal_mode ==
                storage::Config::Durability::SnapshotWalMode::PERIODIC_SNAPSHOT_WITH_WAL,
            "A branch needs a main with WAL durability.");
  // The branch's own WAL is what the replay reads after a restart: never moved aside.
  config.durability.keep_existing_files = true;
  config.durability.snapshot_wal_mode = storage::Config::Durability::SnapshotWalMode::PERIODIC_SNAPSHOT_WITH_WAL;
  config.durability.storage_directory =
      main.config_.durability.storage_directory / kBranchesDirectory / std::to_string(branch_id);
  config.durability.root_data_directory = config.durability.storage_directory;
  // The branch counts its own deltas, apart from main's gauge.
  auto delta_gauge = std::make_unique<prometheus::Gauge>();
  metrics::DatabaseMetricHandles metric_handles{};
  metric_handles.unreleased_delta_objects = {delta_gauge.get()};
  auto branch_storage = std::make_unique<storage::InMemoryStorage>(
      config,
      std::nullopt,
      std::make_unique<storage::PlanInvalidatorDefault>(),
      metric_handles,
      nullptr,
      main.DbArenaPool(),
      nullptr,
      main.GetSharedNameIdMapper(),
      storage::durability::HistoryFloor{},
      storage::RetainedGidFloors{.vertex = fork.vertex_gid_floor, .edge = fork.edge_gid_floor});

  // Done before the core is visible to any session, so the branch storage never needs UNIQUE access afterwards. Mirror
  // commits are rebuilt on every build, so they stay out of the branch WAL.
  const auto main_indices = historical->ListAllIndices();
  MirrorMainIndexDefinitionsIntoBranchStorage(*branch_storage, main_indices);
  MirrorMainEnumsIntoBranchStorage(*branch_storage, historical->GetEnumStoreShared());

  auto core =
      std::unique_ptr<BranchCore>(new BranchCore(&main, fork, std::move(delta_gauge), std::move(branch_storage)));
  core->key_parts_ = IndexKeyParts{main_indices.label_properties};
  return core;
}

BranchCore::BranchCore(storage::InMemoryStorage *main, const ForkPoint &fork,
                       std::unique_ptr<prometheus::Gauge> delta_gauge,
                       std::unique_ptr<storage::InMemoryStorage> branch_storage)
    : main_(main),
      delta_gauge_(std::move(delta_gauge)),
      branch_storage_(std::move(branch_storage)),
      fork_counts_(fork.counts),
      change_filters_(fork.counts.vertices),
      overlay_index_(fork.vertex_gid_floor),
      edge_overlay_index_(fork.edge_gid_floor) {
  static_cast<storage::InMemoryLabelPropertyIndex &>(*branch_storage_->indices_.label_property_index_)
      .SetKeyBloom(&lookup_key_bloom_);
}

ObjectCounts BranchCore::ApproximateCounts() const {
  const auto native = branch_storage_->GetApproximateCounts();
  // The branch storage's edge count is stock's: a base edge's delete decrements it although the branch storage never
  // counted the edge, so the raw value wraps below zero. Main's edge count drops when an edge is deleted, not when the
  // delete commits, so a delete open at the fork can also leave the sum below zero.
  const int64_t edges = static_cast<int64_t>(fork_counts_.edges) + static_cast<int64_t>(native.edges);
  return {.vertices = fork_counts_.vertices + native.vertices,
          .edges = static_cast<uint64_t>(std::max<int64_t>(edges, 0))};
}

// Reset first: the branch storage's deltas and indexes point at overlays owned by the overlay indexes.
BranchCore::~BranchCore() {
  teardown_scope_.emplace(main_->DbArenaPool());
  branch_storage_.reset();
}

std::unique_ptr<BranchContext> BranchCore::Access(std::shared_ptr<Branch> branch, storage::StorageAccessType type,
                                                  std::optional<storage::IsolationLevel> isolation,
                                                  std::optional<std::chrono::milliseconds> timeout) {
  DMG_ASSERT(branch && branch->core() == this, "BranchCore::Access: the branch does not own this core.");
  // One deadline for both waits, so a branch transaction waits no longer than a main one would.
  const auto deadline = timeout ? std::optional{std::chrono::steady_clock::now() + *timeout} : std::nullopt;
  auto historical = main_->HistoricalAccess(branch->fork_ts(), timeout);
  if (!historical) {
    throw storage::InvalidOperationException(
        HistoricalOpenFailure(historical.error(), branch->fork_ts(), "The branch is no longer available"));
  }
  auto remaining = timeout;
  if (deadline) {
    remaining =
        std::max(std::chrono::milliseconds{0},
                 std::chrono::duration_cast<std::chrono::milliseconds>(*deadline - std::chrono::steady_clock::now()));
  }
  auto guard = storage::AcquireGuardOrThrow(branch_storage_.get(), type, remaining);
  return std::unique_ptr<BranchContext>(new BranchContext{
      std::move(branch), std::move(*historical), isolation.value_or(main_->GetIsolationLevel()), std::move(guard)});
}

BranchContext::BranchContext(std::shared_ptr<Branch> branch, HistoricalAccessor historical,
                             storage::IsolationLevel isolation, utils::ResourceLockGuard guard)
    : CoreLifetime(std::move(branch)),
      InMemoryAccessor(&core().branch_storage(), isolation, std::move(guard)),
      historical_(std::move(historical)) {
  DMG_ASSERT(historical_ != nullptr, "BranchContext: the historical accessor is null.");
  transaction_.branch_ctx = this;
  transaction_.branch_storage_ctx = this;
  historical_->GetTransaction()->branch_ctx = this;
}

// ---- Overlays

storage::VertexAccessor BranchContext::OverlayAccessor(storage::Vertex *overlay) {
  return storage::VertexAccessor{overlay, &branch_storage(), &transaction_};
}

std::optional<storage::VertexAccessor> BranchContext::ReadOverlay(storage::Gid gid) {
  auto *overlay = overlays().Find(gid).overlay;
  if (overlay == nullptr) return std::nullopt;
  return OverlayAccessor(overlay);
}

// The one delete check of a base vertex overlay. A clear filter proves no delete was ever recorded for the gid.
bool BranchContext::Deleted(storage::Vertex *overlay, storage::View view) {
  return core().change_filters().MayHaveVertexDeleted(overlay->gid) && overlay::IsDeleted(&transaction_, overlay, view);
}

bool BranchContext::Deleted(storage::Edge *overlay, storage::View view) {
  return overlay::IsDeleted(&transaction_, overlay, view);
}

template <typename MayHaveChange>
std::optional<storage::VertexAccessor> BranchContext::OverlayForRead(const storage::VertexAccessor &vertex,
                                                                     MayHaveChange &&may_have_change) {
  DMG_ASSERT(!IsOverlay(vertex), "an overlay reached a branch read");
  if (InBranchStorage(vertex) || !vertex.vertex_->branched()) return std::nullopt;
  auto const gid = vertex.Gid();
  DMG_ASSERT(IsBaseVertexGid(gid), "a branched vertex is a base vertex.");
  if (!may_have_change(gid) && !core().change_filters().MayHaveVertexDeleted(gid)) return std::nullopt;
  return ReadOverlay(gid);
}

// A clear branched bit proves the branch has no overlay of the base edge. With main's properties_on_edges off the hint
// is always false and the reads answer as main does.
storage::Edge *BranchContext::OverlayForRead(const storage::EdgeAccessor &edge) {
  DMG_ASSERT(!IsOverlay(edge), "an overlay reached a branch read");
  if (InBranchStorage(edge) || !edge.MaybeBranchedHint()) return nullptr;
  return edge_overlays().Find(edge.Gid());
}

// ---- Lookups

std::optional<storage::VertexAccessor> BranchContext::FindBaseVertex(storage::Gid gid) {
  if (!IsBaseVertexGid(gid)) return std::nullopt;
  // The overlay index is probed first, lock-free: an overlay names its base vertex, pinned for the branch's life and
  // visible at the fork, so a vertex the branch touched needs no walk of main's history after the fork.
  if (auto *const base_vertex = overlays().Find(gid).base_vertex) return BaseVertexAccessor(base_vertex);
  return historical().FindVertex(gid, storage::View::OLD);
}

storage::VertexAccessor BranchContext::BaseVertexAccessor(storage::Vertex *base_vertex) {
  DMG_ASSERT(base_vertex != nullptr, "a base vertex pointer comes from an overlay.");
  return storage::VertexAccessor{base_vertex, &main(), historical_->GetTransaction()};
}

storage::VertexAccessor BranchContext::BaseIdentity(const storage::VertexAccessor &vertex) {
  if (!IsOverlay(vertex)) return vertex;
  // Every branch-storage vertex below the gid floor is one of the overlay index's, which names its base vertex: pinned
  // for the branch's life and visible at the fork, so there is no lookup and no visibility read.
  auto *const base_vertex = static_cast<OverlayIndex::BaseVertexOverlay const *>(vertex.vertex_)->base_vertex;
  DMG_ASSERT(base_vertex == overlays().Find(vertex.Gid()).base_vertex,
             "an overlay's base vertex is pinned for the branch's life.");
  return BaseVertexAccessor(base_vertex);
}

std::optional<storage::EdgeAccessor> BranchContext::FindBaseEdge(storage::Gid edge_gid, storage::Gid from_gid) {
  // `from_gid` can be caller-supplied (a procedure's edge lookup), so a native one is a miss.
  if (!IsBaseEdgeGid(edge_gid) || !IsBaseVertexGid(from_gid)) return std::nullopt;
  // Not FindEdge or FindEdgeFrom: both scan live adjacency, which lost edges main deleted since the fork; the walk at
  // View::OLD applies main's deltas.
  auto const from = FindBaseVertex(from_gid);
  if (!from) return std::nullopt;
  auto out = from->OutEdges(storage::View::OLD);
  if (!out) return std::nullopt;
  auto const found = std::ranges::find_if(out->edges, [&](const auto &edge) { return edge.Gid() == edge_gid; });
  if (found == out->edges.end()) return std::nullopt;
  return *found;
}

std::optional<storage::EdgeAccessor> BranchContext::BaseEdgeOf(const storage::EdgeAccessor &overlay) {
  auto const base_edge = edge_overlays().FindBase(overlay.Gid());
  DMG_ASSERT(base_edge.has_value(), "a base-candidate branch-storage edge is not an edge overlay");
  if (!base_edge) return std::nullopt;
  // The overlay's endpoints are the endpoint overlays; the base edge names the base vertices.
  auto *const from = overlays().Find(overlay.from_vertex_->gid).base_vertex;
  auto *const to = overlays().Find(overlay.to_vertex_->gid).base_vertex;
  if (from == nullptr || to == nullptr) return std::nullopt;
  return storage::EdgeAccessor{*base_edge, overlay.EdgeType(), from, to, &main(), historical_->GetTransaction()};
}

std::optional<storage::VertexAccessor> BranchContext::ResolveVertex(storage::Gid gid, storage::View view) {
  if (!IsBaseVertexGid(gid)) {
    // A native gid never resolves to an overlay (overlays carry base gids).
    auto native = InMemoryAccessor::FindVertex(gid, view);
    DMG_ASSERT(!native || !IsOverlay(*native), "a native gid resolved to an overlay.");
    return native;
  }
  auto base_vertex = FindBaseVertex(gid);
  if (!base_vertex || IsBaseVertexDeleted(*base_vertex, view)) return std::nullopt;
  return base_vertex;
}

std::optional<storage::EdgeAccessor> BranchContext::ResolveEdge(storage::Gid edge_gid, storage::Gid from_gid,
                                                                storage::View view) {
  if (!IsBaseEdgeGid(edge_gid)) return FindCreatedEdge(edge_gid, from_gid, view);
  auto edge = FindBaseEdge(edge_gid, from_gid);
  if (!edge || IsBaseEdgeDeleted(*edge, view)) return std::nullopt;
  return edge;
}

std::optional<storage::EdgeAccessor> BranchContext::ResolveEdge(storage::Gid edge_gid, storage::View view) {
  if (!IsBaseEdgeGid(edge_gid)) return FindCreatedEdge(edge_gid, view);
  auto edge = historical().FindEdge(edge_gid, storage::View::OLD);
  if (!edge || IsBaseEdgeDeleted(*edge, view)) return std::nullopt;
  return edge;
}

template <typename Hist, typename Own>
uint64_t BranchContext::KeyedCount(bool edges, bool ready, Hist &&hist, Own &&own) const {
  if (!ready) {
    const auto counts = core().ApproximateCounts();
    return edges ? counts.edges : counts.vertices;
  }
  return hist() + own();
}

uint64_t BranchContext::DeletedBaseVertexCount() {
  uint64_t deleted = 0;
  if (!core().change_filters().MayHaveAnyVertexDeleted()) return deleted;
  overlays().ForEachOverlay([&](storage::Vertex *overlay) {
    deleted += Deleted(overlay, storage::View::OLD);
    return true;
  });
  return deleted;
}

uint64_t BranchContext::ApproximateVertexCount() const { return core().ApproximateCounts().vertices; }

uint64_t BranchContext::ApproximateVertexCount(storage::LabelId label) const {
  return KeyedCount(
      false,
      historical_->LabelIndexReady(label) && LabelIndexReady(label),
      [&] { return historical_->ApproximateVertexCount(label); },
      [&] { return InMemoryAccessor::ApproximateVertexCount(label); });
}

uint64_t BranchContext::ApproximateVertexCount(storage::LabelId label,
                                               std::span<storage::PropertyPath const> properties) const {
  return KeyedCount(
      false,
      historical_->LabelPropertyIndexReady(label, properties) && LabelPropertyIndexReady(label, properties),
      [&] { return historical_->ApproximateVertexCount(label, properties); },
      [&] { return InMemoryAccessor::ApproximateVertexCount(label, properties); });
}

uint64_t BranchContext::ApproximateVertexCount(storage::LabelId label,
                                               std::span<storage::PropertyPath const> properties,
                                               std::span<storage::PropertyValue const> values) const {
  const bool historical_ready = historical_->LabelPropertyIndexReady(label, properties);
  // All values null asks for the average group size, which does not add up: main's at the fork stands for the branch's.
  if (historical_ready && std::ranges::all_of(values, [](auto const &value) { return value.IsNull(); })) {
    return historical_->ApproximateVertexCount(label, properties, values);
  }
  return KeyedCount(
      false,
      historical_ready && LabelPropertyIndexReady(label, properties),
      [&] { return historical_->ApproximateVertexCount(label, properties, values); },
      [&] { return InMemoryAccessor::ApproximateVertexCount(label, properties, values); });
}

uint64_t BranchContext::ApproximateVertexCount(storage::LabelId label,
                                               std::span<storage::PropertyPath const> properties,
                                               std::span<storage::PropertyValueRange const> bounds) const {
  return KeyedCount(
      false,
      historical_->LabelPropertyIndexReady(label, properties) && LabelPropertyIndexReady(label, properties),
      [&] { return historical_->ApproximateVertexCount(label, properties, bounds); },
      [&] { return InMemoryAccessor::ApproximateVertexCount(label, properties, bounds); });
}

uint64_t BranchContext::ApproximateVertexCount(storage::PropertyId property) const {
  return KeyedCount(
      false,
      historical_->VertexPropertyIndexReady(property) && VertexPropertyIndexReady(property),
      [&] { return historical_->ApproximateVertexCount(property); },
      [&] { return InMemoryAccessor::ApproximateVertexCount(property); });
}

uint64_t BranchContext::ApproximateVertexCount(storage::PropertyId property,
                                               storage::PropertyValue const &value) const {
  return KeyedCount(
      false,
      historical_->VertexPropertyIndexReady(property) && VertexPropertyIndexReady(property),
      [&] { return historical_->ApproximateVertexCount(property, value); },
      [&] { return InMemoryAccessor::ApproximateVertexCount(property, value); });
}

uint64_t BranchContext::ApproximateVertexCount(storage::PropertyId property,
                                               std::optional<utils::Bound<storage::PropertyValue>> const &lower,
                                               std::optional<utils::Bound<storage::PropertyValue>> const &upper) const {
  return KeyedCount(
      false,
      historical_->VertexPropertyIndexReady(property) && VertexPropertyIndexReady(property),
      [&] { return historical_->ApproximateVertexCount(property, lower, upper); },
      [&] { return InMemoryAccessor::ApproximateVertexCount(property, lower, upper); });
}

uint64_t BranchContext::ApproximateEdgeCount() const { return core().ApproximateCounts().edges; }

uint64_t BranchContext::ApproximateEdgeCount(storage::EdgeTypeId edge_type) const {
  return KeyedCount(
      true,
      historical_->EdgeTypeIndexReady(edge_type) && EdgeTypeIndexReady(edge_type),
      [&] { return historical_->ApproximateEdgeCount(edge_type); },
      [&] { return InMemoryAccessor::ApproximateEdgeCount(edge_type); });
}

uint64_t BranchContext::ApproximateEdgeCount(storage::EdgeTypeId edge_type, storage::PropertyId property) const {
  return KeyedCount(
      true,
      historical_->EdgeTypePropertyIndexReady(edge_type, property) && EdgeTypePropertyIndexReady(edge_type, property),
      [&] { return historical_->ApproximateEdgeCount(edge_type, property); },
      [&] { return InMemoryAccessor::ApproximateEdgeCount(edge_type, property); });
}

uint64_t BranchContext::ApproximateEdgeCount(storage::EdgeTypeId edge_type, storage::PropertyId property,
                                             storage::PropertyValue const &value) const {
  return KeyedCount(
      true,
      historical_->EdgeTypePropertyIndexReady(edge_type, property) && EdgeTypePropertyIndexReady(edge_type, property),
      [&] { return historical_->ApproximateEdgeCount(edge_type, property, value); },
      [&] { return InMemoryAccessor::ApproximateEdgeCount(edge_type, property, value); });
}

uint64_t BranchContext::ApproximateEdgeCount(storage::EdgeTypeId edge_type, storage::PropertyId property,
                                             std::optional<utils::Bound<storage::PropertyValue>> const &lower,
                                             std::optional<utils::Bound<storage::PropertyValue>> const &upper) const {
  return KeyedCount(
      true,
      historical_->EdgeTypePropertyIndexReady(edge_type, property) && EdgeTypePropertyIndexReady(edge_type, property),
      [&] { return historical_->ApproximateEdgeCount(edge_type, property, lower, upper); },
      [&] { return InMemoryAccessor::ApproximateEdgeCount(edge_type, property, lower, upper); });
}

uint64_t BranchContext::ApproximateEdgeCount(storage::PropertyId property) const {
  return KeyedCount(
      true,
      historical_->EdgePropertyIndexReady(property) && EdgePropertyIndexReady(property),
      [&] { return historical_->ApproximateEdgeCount(property); },
      [&] { return InMemoryAccessor::ApproximateEdgeCount(property); });
}

uint64_t BranchContext::ApproximateEdgeCount(storage::PropertyId property, storage::PropertyValue const &value) const {
  return KeyedCount(
      true,
      historical_->EdgePropertyIndexReady(property) && EdgePropertyIndexReady(property),
      [&] { return historical_->ApproximateEdgeCount(property, value); },
      [&] { return InMemoryAccessor::ApproximateEdgeCount(property, value); });
}

uint64_t BranchContext::ApproximateEdgeCount(storage::PropertyId property,
                                             std::optional<utils::Bound<storage::PropertyValue>> const &lower,
                                             std::optional<utils::Bound<storage::PropertyValue>> const &upper) const {
  return KeyedCount(
      true,
      historical_->EdgePropertyIndexReady(property) && EdgePropertyIndexReady(property),
      [&] { return historical_->ApproximateEdgeCount(property, lower, upper); },
      [&] { return InMemoryAccessor::ApproximateEdgeCount(property, lower, upper); });
}

std::optional<storage::LabelIndexStats> BranchContext::GetIndexStats(const storage::LabelId &label) const {
  return historical_->GetIndexStats(label);
}

std::optional<storage::LabelPropertyIndexStats> BranchContext::GetIndexStats(
    const storage::LabelId &label, std::span<storage::PropertyPath const> properties) const {
  return historical_->GetIndexStats(label, properties);
}

std::optional<storage::EdgeAccessor> BranchContext::FindCreatedEdge(storage::Gid edge_gid, storage::View view) {
  if (IsBaseEdgeGid(edge_gid)) return std::nullopt;
  // A native gid never resolves to an overlay (overlays carry base gids).
  if (auto found = InMemoryAccessor::FindEdge(edge_gid, view)) {
    DMG_ASSERT(!IsOverlay(*found), "FindCreatedEdge resolved to an edge overlay.");
    return found;
  }
  // FindEdge finds an edge through the from-vertices in the branch storage's skip list, and an overlay is in none; a
  // native edge off one is found from the overlay's own adjacency.
  std::optional<storage::EdgeAccessor> found;
  overlays().ForEachOverlay([&](storage::Vertex *overlay) {
    found = FindEdgeFrom(edge_gid, OverlayAccessor(overlay), view);
    return !found;
  });
  DMG_ASSERT(!found || !IsOverlay(*found), "FindCreatedEdge resolved to an edge overlay.");
  return found;
}

std::optional<storage::EdgeAccessor> BranchContext::FindCreatedEdge(storage::Gid edge_gid, storage::Gid from_gid,
                                                                    storage::View view) {
  if (IsBaseEdgeGid(edge_gid)) return std::nullopt;
  if (!IsBaseVertexGid(from_gid)) {
    // Stock FindEdge ignores from_gid with edge metadata on and throws with it off and from_gid absent.
    auto const from = InMemoryAccessor::FindVertex(from_gid, view);
    if (!from) return std::nullopt;
    auto found = InMemoryAccessor::FindEdge(edge_gid, from_gid, view);
    return found && found->FromVertex().Gid() == from_gid ? found : std::nullopt;
  }
  // A native edge off a base vertex hangs on its overlay.
  auto const overlay = ReadOverlay(from_gid);
  return overlay ? FindEdgeFrom(edge_gid, *overlay, view) : std::nullopt;
}

// ---- Deletion

// The delete is MVCC state of the overlay, not of the base vertex, so the base accessor cannot answer it; Deleted is
// the stock VertexAccessor::IsVisible delta walk on the overlay at `view` of the branch transaction. Cheapest check
// first: the branched bit, then the per-gid filter, then the overlay lookup. A committed delete is ordered before the
// reader by commit/start timestamps and an in-flight one is invisible to it, so the unordered bit read cannot hide a
// delete the reader should see.
bool BranchContext::IsBaseVertexDeleted(const storage::VertexAccessor &base_vertex, storage::View view) {
  if (!base_vertex.vertex_->branched()) return false;
  auto const gid = base_vertex.Gid();
  DMG_ASSERT(IsBaseVertexGid(gid), "a branched vertex is a base vertex.");
  if (!core().change_filters().MayHaveVertexDeleted(gid)) return false;
  auto *overlay = overlays().Find(gid).overlay;
  return overlay != nullptr && Deleted(overlay, view);
}

// The edge overlay is looked up by gid, lock-free. The delete is MVCC state of the edge overlay as of `view`.
bool BranchContext::IsBaseEdgeDeleted(const storage::EdgeAccessor &base_edge, storage::View view) {
  auto const gid = base_edge.Gid();
  if (!IsBaseEdgeGid(gid)) return false;
  auto *const overlay = edge_overlays().Find(gid);
  return overlay != nullptr && Deleted(overlay, view);
}

// ---- Vertex reads

// An overlay holds the base vertex's full label set from its creation, so its labels are read as stock reads them; a
// marked-deleted overlay reads DELETED_OBJECT. Properties are merged key by key (overlay_merge.hpp).

storage::Result<storage::VertexKey> BranchContext::Labels(const storage::VertexAccessor &vertex, storage::View view) {
  auto const overlay =
      OverlayForRead(vertex, [&](storage::Gid gid) { return core().change_filters().MayHaveLabelChange(gid); });
  return overlay ? overlay->Labels(view) : vertex.Labels(view);
}

storage::Result<bool> BranchContext::HasLabel(const storage::VertexAccessor &vertex, storage::LabelId label,
                                              storage::View view) {
  auto const overlay =
      OverlayForRead(vertex, [&](storage::Gid gid) { return core().change_filters().MayHaveLabelChange(gid); });
  return overlay ? overlay->HasLabel(label, view) : vertex.HasLabel(label, view);
}

storage::Result<bool> BranchContext::HasAnyLabel(const storage::VertexAccessor &vertex, storage::View view) {
  auto const overlay =
      OverlayForRead(vertex, [&](storage::Gid gid) { return core().change_filters().MayHaveLabelChange(gid); });
  return overlay ? overlay->HasAnyLabel(view) : vertex.HasAnyLabel(view);
}

storage::Result<std::map<storage::PropertyId, storage::PropertyValue>> BranchContext::Properties(
    const storage::VertexAccessor &vertex, storage::View view) {
  auto const overlay =
      OverlayForRead(vertex, [&](storage::Gid gid) { return core().change_filters().MayHavePropertyChange(gid); });
  if (!overlay) return vertex.Properties(view);
  auto own = overlay::ReadProperties(overlay->transaction_, *overlay->vertex_, view);
  if (!own) return std::unexpected{own.error()};
  return overlay::MergeProperties(*own, vertex);
}

storage::Result<storage::PropertyValue> BranchContext::GetProperty(const storage::VertexAccessor &vertex,
                                                                   storage::PropertyId key, storage::View view) {
  auto const overlay = OverlayForRead(
      vertex, [&](storage::Gid gid) { return core().change_filters().MayHavePropertyFieldChange(gid, key); });
  if (!overlay) return vertex.GetProperty(key, view);
  auto own = overlay::ReadProperty(overlay->transaction_, *overlay->vertex_, key, view);
  if (!own) return std::unexpected{own.error()};
  return overlay::MergeProperty(*own, vertex, key);
}

storage::Result<uint64_t> BranchContext::GetPropertySize(const storage::VertexAccessor &vertex, storage::PropertyId key,
                                                         storage::View view) {
  auto const overlay = OverlayForRead(
      vertex, [&](storage::Gid gid) { return core().change_filters().MayHavePropertyFieldChange(gid, key); });
  if (!overlay) return vertex.GetPropertySize(key, view);
  auto own = overlay::ReadPropertySize(overlay->transaction_, *overlay->vertex_, key, view);
  if (!own) return std::unexpected{own.error()};
  return overlay::MergePropertySize(*own, vertex, key);
}

namespace {

template <typename Record>
storage::Result<void> ReadEachProperty(BranchContext &ctx, const Record &record,
                                       const storage::OrderedPropertyPaths &ordered_properties,
                                       std::span<storage::PropertyValue> out, storage::View view) {
  MG_ASSERT(out.size() == ordered_properties.size(), "One value slot per property is required");
  auto const paths = ordered_properties.paths();
  for (std::size_t slot = 0; slot != paths.size(); ++slot) {
    MG_ASSERT(paths[slot].size() == 1, "A branch reads a set of paths only for single-property paths");
    auto value = ctx.GetProperty(record, paths[slot][0], view);
    if (!value) return std::unexpected(value.error());
    out[slot] = std::move(*value);
  }
  return {};
}

}  // namespace

storage::Result<void> BranchContext::ReadPropertyValues(const storage::VertexAccessor &vertex,
                                                        const storage::OrderedPropertyPaths &ordered_properties,
                                                        std::span<storage::PropertyValue> out, storage::View view) {
  return ReadEachProperty(*this, vertex, ordered_properties, out, view);
}

// ---- Edge reads

storage::Result<std::map<storage::PropertyId, storage::PropertyValue>> BranchContext::Properties(
    const storage::EdgeAccessor &edge, storage::View view) {
  // Ahead of the delete check: main answers so for a deleted edge too.
  if (PropertyWritesDisabled(edge)) return std::map<storage::PropertyId, storage::PropertyValue>{};
  auto *const overlay = OverlayForRead(edge);
  if (overlay == nullptr) return edge.Properties(view);
  auto own = overlay::ReadProperties(&transaction_, *overlay, view);
  if (!own) return std::unexpected{own.error()};
  return overlay::MergeProperties(*own, edge);
}

storage::Result<storage::PropertyValue> BranchContext::GetProperty(const storage::EdgeAccessor &edge,
                                                                   storage::PropertyId key, storage::View view) {
  if (PropertyWritesDisabled(edge)) return storage::PropertyValue{};
  auto *const overlay = OverlayForRead(edge);
  if (overlay == nullptr) return edge.GetProperty(key, view);
  auto own = overlay::ReadProperty(&transaction_, *overlay, key, view);
  if (!own) return std::unexpected{own.error()};
  return overlay::MergeProperty(*own, edge, key);
}

storage::Result<uint64_t> BranchContext::GetPropertySize(const storage::EdgeAccessor &edge, storage::PropertyId key,
                                                         storage::View view) {
  if (PropertyWritesDisabled(edge)) return uint64_t{0};
  auto *const overlay = OverlayForRead(edge);
  if (overlay == nullptr) return edge.GetPropertySize(key, view);
  auto own = overlay::ReadPropertySize(&transaction_, *overlay, key, view);
  if (!own) return std::unexpected{own.error()};
  return overlay::MergePropertySize(*own, edge, key);
}

storage::Result<void> BranchContext::ReadPropertyValues(const storage::EdgeAccessor &edge,
                                                        const storage::OrderedPropertyPaths &ordered_properties,
                                                        std::span<storage::PropertyValue> out, storage::View view) {
  return ReadEachProperty(*this, edge, ordered_properties, out, view);
}

// ---- Vertex writes

namespace {

using PropertyMap = std::map<storage::PropertyId, storage::PropertyValue>;
using PropertyChange = std::tuple<storage::PropertyId, storage::PropertyValue, storage::PropertyValue>;

// Main's `branched()` bit is a monotonic hint, so marking an object the branch then does not change is safe.
template <typename MainObject>
void MarkBranched(MainObject *main_object) {
  if (main_object->branched()) return;
  auto guard = std::unique_lock{main_object->lock};
  main_object->SetBranched();
}

// The stock index insert reads the overlay's own labels and properties. An overlay has the base's labels but holds only
// the properties the branch changed, so a write moving one part of a mirrored key first copies the base's other
// properties as delta-free base state: no read changes, and abort, GC and the WAL never see it. A property the overlay
// holds, or holds as an explicit null, is never overwritten.
using WantedProperties = boost::container::small_vector<storage::PropertyId, 4>;

void AddDistinct(WantedProperties &ids, storage::PropertyId id) {
  if (!std::ranges::contains(ids, id)) ids.push_back(id);
}

// The other properties of the keys `property` belongs to. Removing one part of a key moves it only while the key keeps
// another part, so a removal skips the keys of a single property.
WantedProperties PropertiesAroundProperty(const IndexKeyParts &parts, storage::PropertyId property, bool removal) {
  WantedProperties around;
  parts.ForEachKeyOfProperty(property, [&](const IndexKeyParts::Key &key) {
    if (removal && key.properties.size() == 1) return;
    for (auto const other : key.properties) {
      if (other != property) AddDistinct(around, other);
    }
  });
  return around;
}

WantedProperties PropertiesAroundLabel(const IndexKeyParts &parts, storage::LabelId label) {
  WantedProperties around;
  parts.ForEachKeyOfLabel(label, [&](const IndexKeyParts::Key &key) {
    for (auto const property : key.properties) AddDistinct(around, property);
  });
  return around;
}

// Copies onto `overlay` the base's value of each `wanted` property it does not hold. Only key parts of mirrored
// label+property indexes are wanted (a nested-path index wants its whole root property), and the copy carries no delta:
// it equals the base value. So the overlay's raw property store is not a record of branch changes; those come from the
// deltas and change filters. Checks for a conflict first, as
// the write it precedes would, so an overlay another transaction holds fails here and nothing is copied.
std::optional<storage::Error> CopyKeyProperties(storage::Transaction *transaction,
                                                const storage::VertexAccessor &base_vertex, storage::Vertex &overlay,
                                                WantedProperties wanted) {
  {
    auto guard = std::shared_lock{overlay.lock};
    wanted.erase(std::ranges::remove_if(
                     wanted, [&](storage::PropertyId property) { return overlay.properties.HasProperty(property); })
                     .begin(),
                 wanted.end());
  }
  if (wanted.empty()) return std::nullopt;

  boost::container::small_vector<std::pair<storage::PropertyId, storage::PropertyValue>, 4> properties;
  for (auto const property : wanted) {
    auto value = base_vertex.GetProperty(property, storage::View::OLD);
    if (!value) return value.error();
    if (!value->IsNull()) properties.emplace_back(property, std::move(*value));
  }
  if (properties.empty()) return std::nullopt;

  auto guard = std::unique_lock{overlay.lock};
  if (!storage::PrepareForWrite(transaction, &overlay)) return storage::Error::SERIALIZATION_ERROR;
  utils::AtomicMemoryBlock([&] {
    // Asked again under the lock: a writer may have decided the property since the check above.
    for (auto const &[property, value] : properties) {
      if (!overlay.properties.HasProperty(property)) overlay.properties.SetProperty(property, value);
    }
  });
  return std::nullopt;
}

}  // namespace

storage::VertexAccessor BranchContext::GetOrCreateOverlay(const storage::VertexAccessor &base_vertex) {
  // Before the overlay exists, and so before any write of it (reads gate on this bit).
  MarkBranched(base_vertex.vertex_);
  // The overlay index keeps main's Vertex* for the base vertex. It stays valid because the fork id stays unfinished in
  // main's commit log while the branch lives, so main's GC never frees a vertex visible at fork_ts.
  return OverlayAccessor(overlays().GetOrCreate(base_vertex.Gid(), base_vertex.vertex_, [&] {
    // The base's labels, not main's live ones: main may have changed them since fork_ts. A resolved base vertex is
    // visible in the frozen fork snapshot, so the read cannot fail.
    auto labels = base_vertex.Labels(storage::View::OLD);
    MG_ASSERT(labels.has_value(), "reading a resolved base vertex's labels at the fork failed.");
    return *std::move(labels);
  }));
}

storage::Result<storage::VertexAccessor> BranchContext::VertexForWrite(storage::Gid gid) {
  if (!IsBaseVertexGid(gid)) {
    // A native gid not visible now: deleted on the branch, or never created.
    if (auto native = InMemoryAccessor::FindVertex(gid, storage::View::NEW)) return *native;
    return std::unexpected(storage::Error::DELETED_OBJECT);
  }
  auto base_vertex = FindBaseVertex(gid);
  if (!base_vertex) return std::unexpected(storage::Error::NONEXISTENT_OBJECT);
  return GetOrCreateOverlay(*base_vertex);
}

storage::VertexAccessor BranchContext::CreateVertex() {
  // Plain fetch_add on main's counter, no reservation; CreateVertexEx raises the branch storage's own counter past the
  // gid before inserting, so the branch storage's index iterators see the new vertex.
  auto const gid = storage::Gid::FromUint(main().vertex_id_.fetch_add(1, std::memory_order_acq_rel));
  auto created = CreateVertexEx(gid);
  MG_ASSERT(
      created.has_value(), "BranchContext::CreateVertex: gid {} already exists in the branch storage.", gid.AsUint());
  return *created;
}

BranchContext::EdgeOverlay BranchContext::GetOrCreateOverlay(const storage::EdgeAccessor &base_edge) {
  // Before the overlay exists, and so before any write of it (property reads gate on this bit). Without
  // properties_on_edges main's base edge is a bare gid with no object to mark, and reads look the overlay up.
  if (main().config_.salient.items.properties_on_edges) MarkBranched(base_edge.edge_.ptr);
  // Publish order of the three is free: ClaimBaseEdge runs after this returns, so a claimed edge always has its
  // overlay.
  auto *const edge = edge_overlays().GetOrCreate(base_edge.Gid(), base_edge.edge_);
  auto *const from = static_cast<BaseVertexOverlay *>(GetOrCreateOverlay(base_edge.FromVertex()).vertex_);
  auto *const to = static_cast<BaseVertexOverlay *>(GetOrCreateOverlay(base_edge.ToVertex()).vertex_);
  return EdgeOverlay{.edge = edge, .from = from, .to = to, .type = base_edge.EdgeType()};
}

storage::Result<storage::EdgeAccessor> BranchContext::CreateEdge(storage::VertexAccessor *from,
                                                                 storage::VertexAccessor *to,
                                                                 storage::EdgeTypeId edge_type) {
  auto from_vertex = VertexForWrite(*from);
  auto to_vertex = VertexForWrite(*to);
  auto const gid = storage::Gid::FromUint(main().edge_id_.fetch_add(1, std::memory_order_acq_rel));
  return CreateEdgeAt(gid, from_vertex, to_vertex, edge_type);
}

storage::Result<storage::EdgeAccessor> BranchContext::CreateEdgeAt(storage::Gid gid, storage::VertexAccessor &from,
                                                                   storage::VertexAccessor &to,
                                                                   storage::EdgeTypeId edge_type) {
  // CreateEdgeEx raises the branch storage's own counter past the gid by fetch_max, so concurrent creators are safe.
  return CreateEdgeEx(&from, &to, edge_type, gid);
}

storage::Result<bool> BranchContext::AddLabel(storage::VertexAccessor &vertex, storage::LabelId label) {
  DMG_ASSERT(!IsOverlay(vertex), "an overlay reached a branch write");
  if (InBranchStorage(vertex)) return vertex.AddLabel(label);
  auto overlay = GetOrCreateOverlay(vertex);
  core().change_filters().RecordLabelChange(vertex.Gid());
  core().change_filters().RecordLabelTouched(label);
  if (!core().key_parts().empty()) {
    // The stock insert of a new label reads the overlay's own properties: give it the keys' other parts first.
    auto *const overlay_vertex = overlay.vertex_;
    bool held;
    {
      auto guard = std::shared_lock{overlay_vertex->lock};
      held = std::ranges::contains(overlay_vertex->labels, label);
    }
    if (!held) {
      if (auto error = CopyKeyProperties(
              &transaction_, vertex, *overlay_vertex, PropertiesAroundLabel(core().key_parts(), label))) {
        return std::unexpected(*error);
      }
    }
  }
  return overlay.AddLabel(label);
}

storage::Result<bool> BranchContext::RemoveLabel(storage::VertexAccessor &vertex, storage::LabelId label) {
  DMG_ASSERT(!IsOverlay(vertex), "an overlay reached a branch write");
  if (InBranchStorage(vertex)) return vertex.RemoveLabel(label);
  auto overlay = GetOrCreateOverlay(vertex);
  core().change_filters().RecordLabelChange(vertex.Gid());
  core().change_filters().RecordLabelTouched(label);
  return overlay.RemoveLabel(label);
}

template <typename Writes>
storage::Result<overlay::OldEntries> BranchContext::WriteProperties(const storage::VertexAccessor &base,
                                                                    const storage::VertexAccessor &overlay,
                                                                    const Writes &writes) {
  // Writes planned under the lock (InitPropertiesAt, ClearPropertiesAt) copy nothing: an Init writes only where no
  // property is left and a Clear removes every one, so neither leaves a key with a base part to copy.
  if constexpr (!std::invocable<const Writes &, PropertyMap>) {
    if (!core().key_parts().empty()) {
      WantedProperties around;
      for (auto const &[key, value] : writes) {
        auto parts = PropertiesAroundProperty(core().key_parts(), key, value.IsNull());
        if (parts.empty()) continue;
        if (value.IsNull()) {
          // Removing a value nobody holds moves no key.
          auto prior = overlay::ReadProperty(&transaction_, *overlay.vertex_, key, storage::View::NEW);
          if (!prior) return std::unexpected(prior.error());
          auto merged = OldValue(base, key, *std::move(prior));
          if (!merged) return std::unexpected(merged.error());
          if (merged->IsNull()) continue;
        }
        for (auto const other : parts) AddDistinct(around, other);
      }
      // A key this write sets is not copied: the write decides it.
      around.erase(std::ranges::remove_if(around,
                                          [&](storage::PropertyId property) {
                                            return std::ranges::any_of(
                                                writes, [&](auto const &write) { return write.first == property; });
                                          })
                       .begin(),
                   around.end());
      if (!around.empty()) {
        if (auto error = CopyKeyProperties(&transaction_, base, *overlay.vertex_, std::move(around))) {
          return std::unexpected(*error);
        }
      }
    }
  }
  return overlay::WriteProperties(&transaction_, branch_storage(), overlay.vertex_, writes);
}

template <typename Writes>
storage::Result<overlay::OldEntries> BranchContext::WriteProperties(const storage::EdgeAccessor & /*base*/,
                                                                    const EdgeOverlay &overlay, const Writes &writes) {
  return overlay::WriteProperties(
      &transaction_, branch_storage(), overlay.edge, overlay.from, overlay.to, overlay.type, writes);
}

template <typename Object>
storage::Result<storage::PropertyValue> BranchContext::OldValue(const Object &base, storage::PropertyId key,
                                                                std::optional<storage::PropertyValue> entry) {
  // Reading the base walks main's history of the object after the fork; a key the overlay holds needs none of it.
  if (entry) return *std::move(entry);
  return base.GetProperty(key, storage::View::OLD);
}

template <typename Object>
storage::Result<storage::PropertyValue> BranchContext::SetPropertyAt(Object &object, storage::PropertyId key,
                                                                     const storage::PropertyValue &value) {
  DMG_ASSERT(!IsOverlay(object), "an overlay reached a branch write");
  if (PropertyWritesDisabled(object)) return std::unexpected(storage::Error::PROPERTIES_DISABLED);
  if (InBranchStorage(object)) return object.SetProperty(key, value);
  auto const overlay = GetOrCreateOverlay(object);
  RecordPropertyWrites(object, std::array{key});
  std::array<std::pair<storage::PropertyId, const storage::PropertyValue &>, 1> const writes{{{key, value}}};
  auto old = WriteProperties(object, overlay, writes);
  if (!old) return std::unexpected(old.error());
  return OldValue(object, key, std::move(old->front()));
}

// Init and Clear decide what to write from the merged properties, so they plan it under the overlay's lock, after its
// conflict and delete check, as stock reads and writes the vertex under one lock. The base's properties are read
// first: they are fixed at the fork, and main's lock is never taken under an overlay's.
template <typename Object>
storage::Result<bool> BranchContext::InitPropertiesAt(Object &object, PropertyMap &properties) {
  DMG_ASSERT(!IsOverlay(object), "an overlay reached a branch write");
  if (PropertyWritesDisabled(object)) return std::unexpected(storage::Error::PROPERTIES_DISABLED);
  if (InBranchStorage(object)) return object.InitProperties(properties);
  auto const overlay = GetOrCreateOverlay(object);
  auto base = object.Properties(storage::View::OLD);
  if (!base) return std::unexpected(base.error());
  RecordPropertyWrites(object, std::views::keys(properties));
  bool initialised = false;
  auto written = WriteProperties(object, overlay, [&](const PropertyMap &own) {
    if (!overlay::MergePropertyMaps(own, *base).empty()) return PropertyMap{};
    initialised = true;
    return properties;
  });
  if (!written) return std::unexpected(written.error());
  return initialised;
}

template <typename Object>
storage::Result<std::vector<PropertyChange>> BranchContext::UpdatePropertiesAt(Object &object,
                                                                               PropertyMap &properties) {
  DMG_ASSERT(!IsOverlay(object), "an overlay reached a branch write");
  if (PropertyWritesDisabled(object)) return std::unexpected(storage::Error::PROPERTIES_DISABLED);
  if (InBranchStorage(object)) return object.UpdateProperties(properties);
  auto const overlay = GetOrCreateOverlay(object);
  // One walk of main's history: the old values and the returned map both come from this read.
  auto base = object.Properties(storage::View::OLD);
  if (!base) return std::unexpected(base.error());
  RecordPropertyWrites(object, std::views::keys(properties));
  auto old = WriteProperties(object, overlay, properties);
  if (!old) return std::unexpected(old.error());
  std::vector<PropertyChange> changes;
  changes.reserve(properties.size());
  auto entry = old->begin();
  for (auto const &[key, value] : properties) {
    auto prior = std::move(*entry++);
    if (!prior) {
      auto const in_base = base->find(key);
      prior = in_base == base->end() ? storage::PropertyValue{} : in_base->second;
    }
    changes.emplace_back(key, *std::move(prior), value);
  }
  // As storage's UpdateProperties: the properties the update left alone come back in the caller's map.
  auto own = [&] {
    if constexpr (requires { overlay.edge; }) {
      return overlay::ReadProperties(&transaction_, *overlay.edge, storage::View::NEW);
    } else {
      return overlay::ReadProperties(&transaction_, *overlay.vertex_, storage::View::NEW);
    }
  }();
  if (!own) return std::unexpected(own.error());
  properties.merge(overlay::MergePropertyMaps(*own, *std::move(base)));
  return changes;
}

template <typename Object>
storage::Result<PropertyMap> BranchContext::ClearPropertiesAt(Object &object) {
  DMG_ASSERT(!IsOverlay(object), "an overlay reached a branch write");
  if (PropertyWritesDisabled(object)) return std::unexpected(storage::Error::PROPERTIES_DISABLED);
  if (InBranchStorage(object)) return object.ClearProperties();
  auto const overlay = GetOrCreateOverlay(object);
  auto base = object.Properties(storage::View::OLD);
  if (!base) return std::unexpected(base.error());
  // A key the overlay holds was recorded when it was written, so the base's keys are the ones left to record.
  RecordPropertyWrites(object, std::views::keys(*base));
  PropertyMap cleared;
  auto written = WriteProperties(object, overlay, [&](const PropertyMap &own) {
    cleared = overlay::MergePropertyMaps(own, *base);
    PropertyMap removals;
    for (auto const &entry : cleared) removals.emplace(entry.first, storage::PropertyValue{});
    return removals;
  });
  if (!written) return std::unexpected(written.error());
  return cleared;
}

storage::Result<storage::PropertyValue> BranchContext::SetProperty(storage::VertexAccessor &vertex,
                                                                   storage::PropertyId key,
                                                                   const storage::PropertyValue &value) {
  return SetPropertyAt(vertex, key, value);
}

storage::Result<bool> BranchContext::InitProperties(storage::VertexAccessor &vertex, PropertyMap &properties) {
  return InitPropertiesAt(vertex, properties);
}

storage::Result<std::vector<PropertyChange>> BranchContext::UpdateProperties(const storage::VertexAccessor &vertex,
                                                                             PropertyMap &properties) {
  return UpdatePropertiesAt(vertex, properties);
}

storage::Result<PropertyMap> BranchContext::ClearProperties(storage::VertexAccessor &vertex) {
  return ClearPropertiesAt(vertex);
}

storage::Result<storage::PropertyValue> BranchContext::SetProperty(storage::EdgeAccessor &edge, storage::PropertyId key,
                                                                   const storage::PropertyValue &value) {
  return SetPropertyAt(edge, key, value);
}

storage::Result<bool> BranchContext::InitProperties(storage::EdgeAccessor &edge, PropertyMap &properties) {
  return InitPropertiesAt(edge, properties);
}

storage::Result<std::vector<PropertyChange>> BranchContext::UpdateProperties(const storage::EdgeAccessor &edge,
                                                                             PropertyMap &properties) {
  return UpdatePropertiesAt(edge, properties);
}

storage::Result<PropertyMap> BranchContext::ClearProperties(storage::EdgeAccessor &edge) {
  return ClearPropertiesAt(edge);
}

storage::Result<bool> BranchContext::DeleteBaseEdge(const storage::EdgeAccessor &base_edge) {
  DMG_ASSERT(!InBranchStorage(base_edge), "a native edge is deleted by the branch storage.");
  auto const overlay = GetOrCreateOverlay(base_edge);
  DMG_ASSERT(overlay.from != nullptr && overlay.to != nullptr, "a base-edge delete creates both endpoints' overlays.");
  // The claim puts the edge into both endpoints' adjacency without a delta, which the stock delete pops with its own.
  ClaimBaseEdge(overlay.from, overlay.to, overlay.edge, overlay.type);
  storage::EdgeAccessor edge{
      storage::EdgeRef{overlay.edge}, overlay.type, overlay.from, overlay.to, &branch_storage(), &transaction_};
  // As stock: the conflict checks on both endpoints and the edge come before the already-deleted one, so a delete this
  // transaction cannot build on is a SERIALIZATION_ERROR and one it can (its own, or committed before it began) a
  // no-op.
  auto deleted = InMemoryAccessor::DetachDelete({}, {&edge}, false);
  if (!deleted) return std::unexpected(deleted.error());
  bool const removed = deleted->has_value() && !(*deleted)->second.empty();
  DMG_ASSERT(!removed || (static_cast<BaseEdgeOverlay *>(overlay.edge)->out_claimed.load(std::memory_order_acquire) &&
                          static_cast<BaseEdgeOverlay *>(overlay.edge)->in_claimed.load(std::memory_order_acquire)),
             "a base-edge delete that took effect had the edge claimed at both endpoints.");
  return removed;
}

namespace {

storage::Result<storage::EdgesVertexAccessorResult> ExpandEdges(const storage::VertexAccessor &vertex,
                                                                storage::EdgeDirection direction, storage::View view) {
  return direction == storage::EdgeDirection::OUT ? vertex.OutEdges(view) : vertex.InEdges(view);
}

// ExpandEdges of a vertex the caller resolved as visible at `view`. Under RC/RU a delete committed since then makes the
// expansion fail, which reads as no edges.
storage::ExpandedEdges ExpandResolved(const storage::VertexAccessor &vertex, storage::EdgeDirection direction,
                                      storage::View view) {
  auto expanded = ExpandEdges(vertex, direction, view);
  if (!expanded) return {};
  return std::move(expanded->edges);
}

}  // namespace

std::vector<storage::EdgeAccessor> BranchContext::VisibleBaseEdges(const storage::VertexAccessor &base_vertex,
                                                                   bool first_only) {
  std::vector<storage::EdgeAccessor> visible;
  auto *const overlay = overlays().Find(base_vertex.Gid()).overlay;
  for (auto const direction : {storage::EdgeDirection::OUT, storage::EdgeDirection::IN}) {
    auto const deleted =
        overlay == nullptr ? DeletedBaseEdges{} : ExpandOverlay(overlay, direction, storage::View::NEW).deleted;
    // The accessor is a resolved base vertex, so it is visible and not deleted at the fork.
    for (auto const &edge : ExpandResolved(base_vertex, direction, storage::View::OLD)) {
      // A self-loop is in both lists; it was taken as an out-edge.
      if (direction == storage::EdgeDirection::IN && edge.IsCycle()) continue;
      if (deleted.Contains(edge.edge_)) continue;
      visible.push_back(edge);
      if (first_only) return visible;
    }
  }
  return visible;
}

bool BranchContext::CanWriteBaseVertex(storage::Gid gid) {
  auto *const overlay = overlays().Find(gid).overlay;
  return overlay == nullptr || overlay::CanWrite(&transaction_, overlay);
}

storage::Result<bool> BranchContext::DeleteBaseVertex(storage::Gid gid, bool detach) {
  auto base_vertex = FindBaseVertex(gid);
  if (!base_vertex) return std::unexpected(storage::Error::NONEXISTENT_OBJECT);
  // No deleted check first: as stock, the delete's own conflict check comes before it, and an already deleted vertex
  // is a no-op of the stock delete below. As stock DeleteVertex, a non-detach delete is refused before anything is
  // written, after the write check; the overlay's own native edges are the stock delete's to refuse.
  auto const edges = VisibleBaseEdges(*base_vertex, /*first_only=*/!detach);
  if (!detach && !edges.empty()) {
    if (!CanWriteBaseVertex(gid)) return std::unexpected(storage::Error::SERIALIZATION_ERROR);
    return std::unexpected(storage::Error::VERTEX_HAS_EDGES);
  }
  // Each edge is claimed at both endpoints (the other one's overlay is created here), so the one stock detach below
  // pops them with the native edges, and deletes the edges' overlays.
  for (auto const &edge : edges) {
    auto const overlay = GetOrCreateOverlay(edge);
    ClaimBaseEdge(overlay.from, overlay.to, overlay.edge, overlay.type);
  }
  // GetOrCreateOverlay sets the branched bit before RecordVertexDeleted publishes the any-deleted flag, and the delete
  // mark comes last: every read that can see it is gated on the filter.
  auto overlay = GetOrCreateOverlay(*base_vertex);
  core().change_filters().RecordVertexDeleted(gid);
  auto deleted = InMemoryAccessor::DetachDelete({&overlay}, {}, detach);
  if (!deleted) return std::unexpected(deleted.error());
  // Every listed edge is in the overlay's adjacency, so the stock detach deleted it or failed.
  DMG_ASSERT(std::ranges::all_of(
                 edges, [&](const storage::EdgeAccessor &edge) { return IsBaseEdgeDeleted(edge, storage::View::NEW); }),
             "a detached base vertex kept a visible base edge.");
  return deleted->has_value() && !(*deleted)->first.empty();
}

storage::VertexAccessor BranchContext::VertexForWrite(const storage::VertexAccessor &vertex) {
  if (InBranchStorage(vertex)) return vertex;
  return GetOrCreateOverlay(vertex);
}

// ---- Stock accessor entry point

storage::Result<std::optional<std::pair<std::vector<storage::VertexAccessor>, std::vector<storage::EdgeAccessor>>>>
BranchContext::DetachDelete(std::vector<storage::VertexAccessor *> nodes, std::vector<storage::EdgeAccessor *> edges,
                            bool detach) {
  using ReturnType = std::pair<std::vector<storage::VertexAccessor>, std::vector<storage::EdgeAccessor>>;
  constexpr auto kView = storage::View::NEW;

  for (auto const *node : nodes) {
    if (!InBranchStorage(*node) && !CanWriteBaseVertex(node->Gid())) {
      return std::unexpected{storage::Error::SERIALIZATION_ERROR};
    }
  }
  std::erase_if(nodes, [&](const storage::VertexAccessor *node) {
    return !InBranchStorage(*node) && IsBaseVertexDeleted(*node, kView);
  });

  // Dedups the explicit edges and seeds seen_edges, so a deleted vertex does not take them again below.
  std::unordered_set<storage::Gid> seen_edges;
  std::erase_if(edges, [&](const storage::EdgeAccessor *edge) { return !seen_edges.insert(edge->Gid()).second; });

  // The edges each base vertex loses with it, listed before any write: a plain DELETE fails like stock's while a
  // visible edge is left, and an edge between two deleted vertices is taken by the first one. A base vertex's
  // branch-created edges go to the stock delete with the other branch-storage objects.
  struct BaseNode {
    storage::VertexAccessor *node;
    std::vector<storage::EdgeAccessor> base_edges;
  };

  std::vector<BaseNode> base_nodes;
  std::vector<storage::EdgeAccessor> stock_edges;
  std::vector<storage::VertexAccessor *> stock_nodes;
  for (auto *edge : edges) {
    if (InBranchStorage(*edge)) stock_edges.push_back(*edge);
  }
  for (auto *node : nodes) {
    if (InBranchStorage(*node)) {
      stock_nodes.push_back(node);
      continue;
    }
    auto out = OutEdges(*node, kView);
    auto in = InEdges(*node, kView);
    // A delete committed since the check above (read committed) leaves nothing to do, as stock's skip of a deleted
    // vertex.
    if ((!out && out.error() == storage::Error::DELETED_OBJECT) ||
        (!in && in.error() == storage::Error::DELETED_OBJECT)) {
      continue;
    }
    if (!out) return std::unexpected{out.error()};
    if (!in) return std::unexpected{in.error()};
    auto &base_node = base_nodes.emplace_back(node);
    for (auto const *incident : {&*out, &*in}) {
      for (auto const &edge : *incident) {
        if (!seen_edges.insert(edge.Gid()).second) continue;
        if (!detach) return std::unexpected{storage::Error::VERTEX_HAS_EDGES};
        (InBranchStorage(edge) ? stock_edges : base_node.base_edges).push_back(edge);
      }
    }
  }

  ReturnType deleted;
  for (auto *edge : edges) {
    if (InBranchStorage(*edge)) continue;
    auto removed = DeleteBaseEdge(*edge);
    if (!removed) return std::unexpected{removed.error()};
    if (*removed) deleted.second.push_back(*edge);
  }

  if (!stock_nodes.empty() || !stock_edges.empty()) {
    std::vector<storage::EdgeAccessor *> stock_edge_ptrs;
    stock_edge_ptrs.reserve(stock_edges.size());
    for (auto &edge : stock_edges) stock_edge_ptrs.push_back(&edge);
    auto removed = InMemoryAccessor::DetachDelete(std::move(stock_nodes), std::move(stock_edge_ptrs), detach);
    if (!removed) return std::unexpected{removed.error()};
    if (*removed) {
      std::ranges::move((*removed)->first, std::back_inserter(deleted.first));
      std::ranges::move((*removed)->second, std::back_inserter(deleted.second));
    }
  }

  for (auto &[node, base_edges] : base_nodes) {
    auto removed = DeleteBaseVertex(node->Gid(), detach);
    if (!removed) return std::unexpected{removed.error()};
    if (!*removed) continue;
    deleted.first.push_back(*node);
    std::ranges::move(base_edges, std::back_inserter(deleted.second));
  }

  // Nothing deleted reads as stock's no-op, which the single-object wrappers (DetachDeleteVertex) expect.
  if (deleted.first.empty() && deleted.second.empty()) return std::optional<ReturnType>{};
  return std::make_optional<ReturnType>(std::move(deleted));
}

// ---- Adjacency

namespace {

storage::VertexAccessor FarEnd(const storage::EdgeAccessor &edge, storage::EdgeDirection direction) {
  return direction == storage::EdgeDirection::IN ? edge.FromVertex() : edge.ToVertex();
}

}  // namespace

storage::Result<storage::EdgesVertexAccessorResult> BranchContext::Expand(
    const storage::VertexAccessor &vertex, storage::EdgeDirection direction, storage::View view,
    const std::vector<storage::EdgeTypeId> &edge_types, const storage::VertexAccessor *destination,
    storage::HopsLimit *hops_limit) {
  DMG_ASSERT(!IsOverlay(vertex), "an overlay reached a branch read");
  auto const destination_gid = destination != nullptr ? destination->Gid() : storage::kInvalidGid;

  // Storage's expansion with the caller's types and hops. `destination` is filtered here by gid, not by storage (which
  // asserts it is of the same transaction); storage charges a hop before its destination test, so the count is the
  // same.
  auto const stock = [&](storage::View stock_view) -> storage::Result<storage::EdgesVertexAccessorResult> {
    auto expanded = direction == storage::EdgeDirection::OUT
                        ? vertex.OutEdges(stock_view, edge_types, nullptr, hops_limit)
                        : vertex.InEdges(stock_view, edge_types, nullptr, hops_limit);
    if (!expanded || destination == nullptr) return expanded;
    std::vector<storage::EdgeAccessor> kept;
    for (auto const &edge : expanded->edges) {
      if (FarEnd(edge, direction).Gid() == destination_gid) kept.push_back(edge);
    }
    return storage::EdgesVertexAccessorResult{.edges = storage::ExpandedEdges{std::move(kept)},
                                              .expanded_count = expanded->expanded_count};
  };

  if (InBranchStorage(vertex)) return stock(view);
  DMG_ASSERT(vertex.transaction_ == historical_->GetTransaction(), "a base vertex is of the historical transaction");
  // A base vertex without an overlay has no native edge, no deleted base edge and no delete of itself. An overlay
  // created after this lookup belongs to a transaction this reader cannot see.
  auto *const overlay = overlays().Find(vertex.Gid()).overlay;
  if (overlay == nullptr) return stock(storage::View::OLD);

  // No native edge hangs on a branch-deleted base vertex: its creation conflicts with the delete on the overlay.
  if (Deleted(overlay, view)) return std::unexpected(storage::Error::DELETED_OBJECT);
  auto const changes = ExpandOverlay(overlay, direction, view);
  if (changes.natives.empty() && changes.deleted.empty()) return stock(storage::View::OLD);

  // Candidates: the native edges, then the base's less the deleted ones (no hop).
  bool const charges_hops = hops_limit != nullptr && hops_limit->IsUsed();
  int64_t expanded_count = 0;
  std::vector<storage::EdgeAccessor> edges;
  auto const take = [&](const storage::EdgeAccessor &edge) {
    if (charges_hops && hops_limit->IncrementHopsCount() == 0) return false;
    ++expanded_count;
    if (destination != nullptr && FarEnd(edge, direction).Gid() != destination_gid) return true;
    if (!edge_types.empty() && !std::ranges::contains(edge_types, edge.EdgeType())) return true;
    edges.push_back(edge);
    return true;
  };
  bool open = std::ranges::all_of(changes.natives, take);
  if (open) {
    auto const base = ExpandResolved(vertex, direction, storage::View::OLD);
    if (edge_types.empty() && destination == nullptr && !charges_hops) {
      edges.reserve(changes.natives.size() + base.size());
    }
    for (auto const &edge : base) {
      if (changes.deleted.Contains(edge.edge_)) continue;
      if (!take(edge)) break;
    }
  }
  return storage::EdgesVertexAccessorResult{.edges = storage::ExpandedEdges{std::move(edges)},
                                            .expanded_count = expanded_count};
}

storage::Result<storage::ExpandedEdges> BranchContext::OutEdges(const storage::VertexAccessor &vertex,
                                                                storage::View view) {
  return Expand(vertex, storage::EdgeDirection::OUT, view).transform([](auto &&result) {
    return std::move(result.edges);
  });
}

storage::Result<storage::ExpandedEdges> BranchContext::InEdges(const storage::VertexAccessor &vertex,
                                                               storage::View view) {
  return Expand(vertex, storage::EdgeDirection::IN, view).transform([](auto &&result) {
    return std::move(result.edges);
  });
}

bool BranchContext::IsDeleted(const storage::VertexAccessor &vertex) {
  if (InBranchStorage(vertex)) return vertex.vertex_->deleted();
  return IsBaseVertexDeleted(vertex, storage::View::NEW);
}

bool BranchContext::IsDeleted(const storage::EdgeAccessor &edge) {
  if (PropertyWritesDisabled(edge)) return false;
  if (InBranchStorage(edge)) return edge.IsDeleted();
  return IsBaseEdgeDeleted(edge, storage::View::NEW);
}

BranchContext::OverlayExpansion BranchContext::ExpandOverlay(storage::Vertex *overlay, storage::EdgeDirection direction,
                                                             storage::View view) {
  DMG_ASSERT(branch_storage().config_.salient.items.properties_on_edges &&
                 !branch_storage().config_.salient.items.storage_light_edge,
             "the branch storage's edge refs are pointers to heavy edges.");
  auto const *const claims = static_cast<BaseVertexOverlay *>(overlay)->claims.load(std::memory_order_acquire);
  OverlayExpansion result;
  if (claims == nullptr) {
    // A first claim racing this read publishes `claims` after the load but puts its delta-less entry in the adjacency,
    // so drop base edges here too: the base expansion has them.
    for (auto const &edge : ExpandResolved(OverlayAccessor(overlay), direction, view)) {
      if (!IsBaseEdgeGid(edge.Gid())) result.natives.push_back(edge);
    }
    return result;
  }

  // Read, and the lock released, before the expansion, which takes it itself. A claim landing after the read is not
  // asked about and reads as not deleted.
  boost::container::small_vector<storage::Edge *, 8> claimed;
  {
    auto const guard = std::shared_lock{overlay->lock};
    auto const &list = direction == storage::EdgeDirection::OUT ? claims->out : claims->in;
    claimed.assign(list.begin(), list.end());
  }
  auto expanded = ExpandEdges(OverlayAccessor(overlay), direction, view);
  boost::container::small_vector<storage::Edge *, 8> alive;
  if (expanded) {
    // The expansion replays the overlay's deltas, so an entry a stock delete popped is back in it too: the claim's
    // entries are told apart by their gid, which is a base one.
    for (auto const &edge : expanded->edges) {
      if (!IsBaseEdgeGid(edge.Gid())) {
        result.natives.push_back(edge);
        continue;
      }
      alive.push_back(edge.edge_.ptr);
    }
    std::ranges::sort(alive);
  }
  for (auto *const candidate : claimed) {
    // A failed expansion is a deleted overlay vertex, whose detach may have skipped an edge: ask each one.
    bool const deleted =
        expanded ? !std::ranges::binary_search(alive, candidate) : overlay::IsDeleted(&transaction_, candidate, view);
    if (deleted) result.deleted.Add(EdgeOverlayIndex::BaseOf(candidate));
  }
  result.deleted.Seal();
  return result;
}

BranchContext::UnionVerticesIterable BranchContext::BranchVertices(storage::View view) {
  return {historical_->Vertices(storage::View::OLD), InMemoryAccessor::Vertices(view), this, view};
}

std::variant<storage::VerticesIterable, BranchContext::UnionVerticesIterable> BranchContext::ScanVertices(
    storage::View view) {
  // The branch storage's skiplist size counts uncommitted and un-GC'd vertices, so zero means none to merge.
  if (view == storage::View::OLD && !core().change_filters().MayHaveAnyVertexDeleted() &&
      InMemoryAccessor::ApproximateVertexCount() == 0) {
    return historical_->Vertices(storage::View::OLD);
  }
  return BranchVertices(view);
}

namespace {

template <typename Index, typename Key>
bool IndexListedAtFork(Index const &index, uint64_t start_timestamp, Key const &key) {
  return std::ranges::contains(index->ListIndices(start_timestamp), key);
}

}  // namespace

bool BranchContext::ForkLabelIndex(storage::LabelId label) const {
  auto const *transaction = historical_->GetTransaction();
  return IndexListedAtFork(transaction->active_indices_->label_, transaction->start_timestamp, label);
}

bool BranchContext::ForkLabelPropertyIndex(storage::LabelId label, std::span<storage::PropertyPath const> properties,
                                           storage::IndexOrder order) const {
  auto const *transaction = historical_->GetTransaction();
  return std::ranges::any_of(transaction->active_indices_->label_properties_->ListIndices(transaction->start_timestamp),
                             [&](const storage::LabelPropertyIndexEntry &entry) {
                               return entry.label == label && entry.order == order &&
                                      std::ranges::equal(entry.properties, properties);
                             });
}

bool BranchContext::ForkVertexPropertyIndex(storage::PropertyId property) const {
  auto const *transaction = historical_->GetTransaction();
  return IndexListedAtFork(transaction->active_indices_->vertex_property_, transaction->start_timestamp, property);
}

bool BranchContext::ForkEdgeTypeIndex(storage::EdgeTypeId edge_type) const {
  auto const *transaction = historical_->GetTransaction();
  return IndexListedAtFork(transaction->active_indices_->edge_type_, transaction->start_timestamp, edge_type);
}

bool BranchContext::ForkEdgeTypePropertyIndex(storage::EdgeTypeId edge_type, storage::PropertyId property) const {
  auto const *transaction = historical_->GetTransaction();
  return IndexListedAtFork(transaction->active_indices_->edge_type_properties_,
                           transaction->start_timestamp,
                           std::pair{edge_type, property});
}

bool BranchContext::ForkEdgePropertyIndex(storage::PropertyId property) const {
  auto const *transaction = historical_->GetTransaction();
  return IndexListedAtFork(transaction->active_indices_->edge_property_, transaction->start_timestamp, property);
}

uint64_t BranchContext::BranchStorageVertexCount() const { return InMemoryAccessor::ApproximateVertexCount(); }

uint64_t BranchContext::BranchStorageVertexCount(storage::LabelId label) const {
  return InMemoryAccessor::ApproximateVertexCount(label);
}

uint64_t BranchContext::BranchStorageVertexCount(storage::LabelId label,
                                                 std::span<storage::PropertyPath const> properties) const {
  return InMemoryAccessor::ApproximateVertexCount(label, properties);
}

uint64_t BranchContext::BranchStorageVertexCount(storage::PropertyId property) const {
  return InMemoryAccessor::ApproximateVertexCount(property);
}

BranchContext::UnionVerticesIterable::UnionVerticesIterable(storage::VerticesIterable hist_vertices,
                                                            storage::VerticesIterable branch_vertices,
                                                            BranchContext *ctx, storage::View view)
    : hist_vertices_(std::move(hist_vertices)), branch_vertices_(std::move(branch_vertices)), ctx_(ctx), view_(view) {}

BranchContext::UnionVerticesIterable::Iterator BranchContext::UnionVerticesIterable::begin() {
  return {hist_vertices_.begin(), hist_vertices_.end(), branch_vertices_.begin(), branch_vertices_.end(), ctx_, view_};
}

BranchContext::UnionVerticesIterable::Iterator::Iterator(storage::VerticesIterable::Iterator hist_it,
                                                         storage::VerticesIterable::Iterator hist_end,
                                                         storage::VerticesIterable::Iterator branch_it,
                                                         storage::VerticesIterable::Iterator branch_end,
                                                         BranchContext *ctx, storage::View view)
    : hist_it_(std::move(hist_it)),
      hist_end_(std::move(hist_end)),
      branch_it_(std::move(branch_it)),
      branch_end_(std::move(branch_end)),
      ctx_(ctx),
      view_(view) {
  SeekNext();
}

BranchContext::UnionVerticesIterable::Iterator &BranchContext::UnionVerticesIterable::Iterator::operator++() {
  SeekNext();
  return *this;
}

void BranchContext::UnionVerticesIterable::Iterator::SeekNext() {
  while (hist_it_.has_value() && !(*hist_it_ == *hist_end_)) {
    const storage::VertexAccessor base_vertex = **hist_it_;
    ++(*hist_it_);
    if (ctx_->IsBaseVertexDeleted(base_vertex, view_)) continue;
    current_ = base_vertex;
    done_ = false;
    return;
  }

  while (branch_it_.has_value() && !(*branch_it_ == *branch_end_)) {
    const storage::VertexAccessor native = **branch_it_;
    DMG_ASSERT(!ctx_->IsOverlay(native), "the branch storage's vertices_ holds only native vertices.");
    ++(*branch_it_);
    // The branch-storage iterator checked `native` when it stepped onto it, one emitted row ago: check again, as main's
    // scan checks the vertex it steps onto.
    if (view_ == storage::View::NEW && !native.IsVisible(view_)) continue;
    current_ = native;
    done_ = false;
    return;
  }

  current_.reset();
  done_ = true;
}

}  // namespace memgraph::versioning
