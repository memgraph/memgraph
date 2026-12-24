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
#include <iterator>
#include <map>
#include <mutex>
#include <optional>
#include <ranges>
#include <shared_mutex>
#include <span>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "memory/db_arena.hpp"
#include "metrics/metric_handles.hpp"
#include "storage/v2/exceptions.hpp"
#include "storage/v2/indices/active_indices.hpp"
#include "storage/v2/indices/vector_edge_index.hpp"
#include "storage/v2/indices/vector_index.hpp"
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

// Bumps an index epoch (`Bump`) on leaving a write that can add an entry to a branch storage index (`adds`), whether it
// returned or threw.
template <void (BranchCore::*Bump)() noexcept>
class IndexWrite {
 public:
  IndexWrite(BranchCore &core, bool adds) noexcept : core_(core), adds_(adds) {}

  IndexWrite(const IndexWrite &) = delete;
  IndexWrite &operator=(const IndexWrite &) = delete;

  ~IndexWrite() {
    if (adds_) (core_.*Bump)();
  }

 private:
  BranchCore &core_;
  bool adds_;
};

using VertexIndexWrite = IndexWrite<&BranchCore::BumpVertexIndexEpoch>;
using EdgeIndexWrite = IndexWrite<&BranchCore::BumpEdgeIndexEpoch>;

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
  // The branch storage mirrors only main's enums at this point (no indexes); an auto-created index would be built under
  // read-only access that blocks branch writers, and its metadata delta is not one a branch WAL can replay.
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

std::expected<std::unique_ptr<BranchCore>, BranchCore::BuildError> BranchCore::Build(storage::InMemoryStorage &main,
                                                                                     const ForkPoint &fork,
                                                                                     uint64_t fork_ts,
                                                                                     uint64_t branch_id,
                                                                                     storage::LentHold main_hold) {
  const memory::DbArenaScope db_arena_scope{main.DbArenaPool()};

  // Pinned first so an unpinned fork fails before the branch storage is built; the hold also keeps CREATE ENUM (UNIQUE)
  // out while the enum store is mirrored below.
  auto hist_exp = main.HistoricalAccess(fork_ts, main_hold);
  if (!hist_exp.has_value()) {
    return std::unexpected(
        BuildError{.message = HistoricalOpenFailure(hist_exp.error(), fork_ts, "Cannot open the branch")});
  }
  storage::Storage::Accessor::GuardBorrowedAccessor historical = std::move(*hist_exp);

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
  core->indexed_properties_ = main_indices.vertex_property;
  for (auto const &entry : main_indices.label_properties) {
    for (auto const &path : entry.properties) {
      if (!path.empty() && !std::ranges::contains(core->indexed_properties_, path.front())) {
        core->indexed_properties_.push_back(path.front());
      }
    }
  }
  core->indexed_edge_properties_ = main_indices.edge_property;
  for (auto const &entry : main_indices.edge_type_property) {
    if (!std::ranges::contains(core->indexed_edge_properties_, entry.second)) {
      core->indexed_edge_properties_.push_back(entry.second);
    }
  }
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
      edge_overlay_index_(fork.edge_gid_floor) {}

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
  if (branch->dropped()) throw storage::InvalidOperationException("The branch is no longer available: it was dropped.");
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

template <typename Ready, typename Count>
uint64_t BranchContext::KeyedCount(bool edges, Ready &&ready, Count &&count) const {
  const InMemoryAccessor &own = *this;
  if (!(ready(*historical_) && ready(own))) {
    const auto counts = core().ApproximateCounts();
    return edges ? counts.edges : counts.vertices;
  }
  return count(*historical_) + count(OwnCounts{own});
}

uint64_t BranchContext::DeletedBaseVertexCount() {
  uint64_t deleted = 0;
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
      [&](auto const &acc) { return acc.LabelIndexReady(label); },
      [&](auto const &acc) { return acc.ApproximateVertexCount(label); });
}

uint64_t BranchContext::ApproximateVertexCount(storage::LabelId label,
                                               std::span<storage::PropertyPath const> properties) const {
  return KeyedCount(
      false,
      [&](auto const &acc) { return acc.LabelPropertyIndexReady(label, properties); },
      [&](auto const &acc) { return acc.ApproximateVertexCount(label, properties); });
}

uint64_t BranchContext::ApproximateVertexCount(storage::LabelId label,
                                               std::span<storage::PropertyPath const> properties,
                                               std::span<storage::PropertyValue const> values) const {
  // All values null asks for the average group size, which does not add up: main's at the fork stands for the branch's.
  if (historical_->LabelPropertyIndexReady(label, properties) &&
      std::ranges::all_of(values, [](auto const &value) { return value.IsNull(); })) {
    return historical_->ApproximateVertexCount(label, properties, values);
  }
  return KeyedCount(
      false,
      [&](auto const &acc) { return acc.LabelPropertyIndexReady(label, properties); },
      [&](auto const &acc) { return acc.ApproximateVertexCount(label, properties, values); });
}

storage::IndexScanEstimate BranchContext::EstimateIndexScan(storage::LabelId label,
                                                            std::span<storage::PropertyPath const> properties,
                                                            std::span<storage::PropertyValueRange const> bounds) const {
  const InMemoryAccessor &own = *this;
  if (!(historical_->LabelPropertyIndexReady(label, properties) && own.LabelPropertyIndexReady(label, properties))) {
    const auto vertices = core().ApproximateCounts().vertices;
    return {.rows = vertices, .entries = vertices};
  }
  const auto base = historical_->EstimateIndexScan(label, properties, bounds);
  const auto branch = OwnCounts{own}.EstimateIndexScan(label, properties, bounds);
  return {.rows = base.rows + branch.rows,
          .entries = base.entries + branch.entries,
          .satisfiable = base.satisfiable && branch.satisfiable};
}

uint64_t BranchContext::ApproximateVertexCount(storage::PropertyId property) const {
  return KeyedCount(
      false,
      [&](auto const &acc) { return acc.VertexPropertyIndexReady(property); },
      [&](auto const &acc) { return acc.ApproximateVertexCount(property); });
}

uint64_t BranchContext::ApproximateVertexCount(storage::PropertyId property,
                                               storage::PropertyValue const &value) const {
  return KeyedCount(
      false,
      [&](auto const &acc) { return acc.VertexPropertyIndexReady(property); },
      [&](auto const &acc) { return acc.ApproximateVertexCount(property, value); });
}

uint64_t BranchContext::ApproximateVertexCount(storage::PropertyId property,
                                               std::optional<utils::Bound<storage::PropertyValue>> const &lower,
                                               std::optional<utils::Bound<storage::PropertyValue>> const &upper) const {
  return KeyedCount(
      false,
      [&](auto const &acc) { return acc.VertexPropertyIndexReady(property); },
      [&](auto const &acc) { return acc.ApproximateVertexCount(property, lower, upper); });
}

uint64_t BranchContext::ApproximateEdgeCount() const { return core().ApproximateCounts().edges; }

uint64_t BranchContext::ApproximateEdgeCount(storage::EdgeTypeId edge_type) const {
  return KeyedCount(
      true,
      [&](auto const &acc) { return acc.EdgeTypeIndexReady(edge_type); },
      [&](auto const &acc) { return acc.ApproximateEdgeCount(edge_type); });
}

uint64_t BranchContext::ApproximateEdgeCount(storage::EdgeTypeId edge_type, storage::PropertyId property) const {
  return KeyedCount(
      true,
      [&](auto const &acc) { return acc.EdgeTypePropertyIndexReady(edge_type, property); },
      [&](auto const &acc) { return acc.ApproximateEdgeCount(edge_type, property); });
}

uint64_t BranchContext::ApproximateEdgeCount(storage::EdgeTypeId edge_type, storage::PropertyId property,
                                             storage::PropertyValue const &value) const {
  return KeyedCount(
      true,
      [&](auto const &acc) { return acc.EdgeTypePropertyIndexReady(edge_type, property); },
      [&](auto const &acc) { return acc.ApproximateEdgeCount(edge_type, property, value); });
}

uint64_t BranchContext::ApproximateEdgeCount(storage::EdgeTypeId edge_type, storage::PropertyId property,
                                             std::optional<utils::Bound<storage::PropertyValue>> const &lower,
                                             std::optional<utils::Bound<storage::PropertyValue>> const &upper) const {
  return KeyedCount(
      true,
      [&](auto const &acc) { return acc.EdgeTypePropertyIndexReady(edge_type, property); },
      [&](auto const &acc) { return acc.ApproximateEdgeCount(edge_type, property, lower, upper); });
}

uint64_t BranchContext::ApproximateEdgeCount(storage::PropertyId property) const {
  return KeyedCount(
      true,
      [&](auto const &acc) { return acc.EdgePropertyIndexReady(property); },
      [&](auto const &acc) { return acc.ApproximateEdgeCount(property); });
}

uint64_t BranchContext::ApproximateEdgeCount(storage::PropertyId property, storage::PropertyValue const &value) const {
  return KeyedCount(
      true,
      [&](auto const &acc) { return acc.EdgePropertyIndexReady(property); },
      [&](auto const &acc) { return acc.ApproximateEdgeCount(property, value); });
}

uint64_t BranchContext::ApproximateEdgeCount(storage::PropertyId property,
                                             std::optional<utils::Bound<storage::PropertyValue>> const &lower,
                                             std::optional<utils::Bound<storage::PropertyValue>> const &upper) const {
  return KeyedCount(
      true,
      [&](auto const &acc) { return acc.EdgePropertyIndexReady(property); },
      [&](auto const &acc) { return acc.ApproximateEdgeCount(property, lower, upper); });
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

// An overlay's label set differs from the base's only in labels recorded by AddLabel/RemoveLabel, so a label the branch
// never touched answers from the base vertex (a deleted vertex still routes to the overlay).
storage::Result<bool> BranchContext::HasLabel(const storage::VertexAccessor &vertex, storage::LabelId label,
                                              storage::View view) {
  auto const overlay = OverlayForRead(vertex, [&](storage::Gid gid) {
    auto const &filters = core().change_filters();
    return filters.MayHaveLabelTouched(label) && filters.MayHaveLabelChange(gid);
  });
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

namespace {

storage::Result<storage::PropertyValue> ReadOverlayProperty(const storage::VertexAccessor &overlay,
                                                            const storage::VertexAccessor &vertex,
                                                            storage::PropertyId key, storage::View view) {
  auto own = overlay::ReadProperty(overlay.transaction_, *overlay.vertex_, key, view);
  if (!own) return std::unexpected{own.error()};
  return overlay::MergeProperty(*own, vertex, key);
}

}  // namespace

storage::Result<storage::PropertyValue> BranchContext::GetProperty(const storage::VertexAccessor &vertex,
                                                                   storage::PropertyId key, storage::View view) {
  auto const overlay = OverlayForRead(
      vertex, [&](storage::Gid gid) { return core().change_filters().MayHavePropertyFieldChange(gid, key); });
  if (!overlay) return vertex.GetProperty(key, view);
  return ReadOverlayProperty(*overlay, vertex, key, view);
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
  if (!ordered_properties.empty() && ordered_properties.every_path_names_one_property()) {
    auto const &filters = core().change_filters();
    auto const gid = vertex.Gid();
    auto const paths = ordered_properties.paths();
    auto const may_change = [&](auto const &path) { return filters.MayHavePropertyFieldChange(gid, path[0]); };
    if (!filters.MayHaveVertexDeleted(gid)) {
      auto const changed = static_cast<std::size_t>(std::ranges::count_if(paths, may_change));
      // No overlay can answer any key: the stock one-pass read is the per-key read.
      if (changed == 0) return vertex.ReadPropertyValues<storage::EmbeddingRead::Value>(ordered_properties, out, view);
      if (changed != paths.size()) {
        // Some keys are the branch's: one stock pass answers the rest, then each possibly-written slot is overwritten
        // from the overlay, as the per-key read would.
        auto const overlay = OverlayForRead(vertex, [&](storage::Gid) { return true; });
        if (!overlay) return vertex.ReadPropertyValues<storage::EmbeddingRead::Value>(ordered_properties, out, view);
        auto stock = vertex.ReadPropertyValues<storage::EmbeddingRead::Value>(ordered_properties, out, view);
        if (!stock) return stock;
        for (std::size_t slot = 0; slot != paths.size(); ++slot) {
          if (!may_change(paths[slot])) continue;
          auto value = ReadOverlayProperty(*overlay, vertex, paths[slot][0], view);
          if (!value) return std::unexpected(value.error());
          out[slot] = std::move(*value);
        }
        return {};
      }
    }
  }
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

std::vector<storage::PropertyId> BranchContext::VectorIndexedProperties(const storage::VertexAccessor &vertex,
                                                                        std::span<storage::LabelId const> labels) {
  if (!InBranchStorage(vertex)) return vertex.VectorIndexedProperties(labels);
  return historical().GetTransaction()->active_indices_->vector_->IndexedProperties(labels);
}

std::vector<storage::PropertyId> BranchContext::VectorIndexedProperties(const storage::EdgeAccessor &edge) {
  if (!InBranchStorage(edge)) return edge.VectorIndexedProperties();
  return historical().GetTransaction()->active_indices_->vector_edge_->IndexedProperties(edge.EdgeType());
}

storage::Result<void> BranchContext::ReadPropertyValues(const storage::EdgeAccessor &edge,
                                                        const storage::OrderedPropertyPaths &ordered_properties,
                                                        std::span<storage::PropertyValue> out, storage::View view) {
  return ReadEachProperty(*this, edge, ordered_properties, out, view);
}

// ---- Vertex writes

namespace {

using PropertyMap = std::map<storage::PropertyId, storage::PropertyValue>;

bool AnyIndexedKey(const BranchCore &core, const PropertyMap &properties) {
  return std::ranges::any_of(properties, [&](auto const &entry) { return core.IndexesVertexProperty(entry.first); });
}

bool AnyIndexedEdgeKey(const BranchCore &core, const PropertyMap &properties) {
  return std::ranges::any_of(properties, [&](auto const &entry) { return core.IndexesEdgeProperty(entry.first); });
}

using PropertyChange = std::tuple<storage::PropertyId, storage::PropertyValue, storage::PropertyValue>;

// Main's `branched()` bit is a monotonic hint, so marking an object the branch then does not change is safe.
template <typename MainObject>
void MarkBranched(MainObject *main_object) {
  if (main_object->branched()) return;
  auto guard = std::unique_lock{main_object->lock};
  main_object->SetBranched();
}

// The stock index insert reads the overlay's own properties, which hold only what the branch changed, so a write moving
// one part of a mirrored key first copies the base's other parts as delta-free base state (never over a held value).
using WantedProperties = boost::container::small_vector<storage::PropertyId, 4>;

void AddDistinct(WantedProperties &ids, storage::PropertyId id) {
  if (!std::ranges::contains(ids, id)) ids.push_back(id);
}

// The other properties of the keys `property` belongs to, for labels the vertex holds (AddLabel copies the rest). A
// removal skips single-property keys: it moves a key only while another part remains.
WantedProperties PropertiesAroundProperty(const IndexKeyParts &parts, storage::PropertyId property, bool removal,
                                          std::span<const storage::LabelId> held_labels) {
  WantedProperties around;
  parts.ForEachKeyOfProperty(property, [&](const IndexKeyParts::Key &key) {
    if (!std::ranges::contains(held_labels, key.label)) return;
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

// Copies the base's value of each `wanted` property the overlay does not hold. The copy carries no delta, so the
// overlay's raw property store is not a record of branch changes. On a write conflict nothing is copied.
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
  // A fresh vertex is in no index; the label and property writes that follow bump the epoch.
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
  auto const write = VertexIndexWrite{core(), core().key_parts().HasKeyOfLabel(label)};
  if (InBranchStorage(vertex)) return vertex.AddLabel(label);
  auto overlay = GetOrCreateOverlay(vertex);
  core().change_filters().RecordLabelChange(vertex.Gid(), label);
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
  core().change_filters().RecordLabelChange(vertex.Gid(), label);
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
      boost::container::small_vector<storage::LabelId, 8> held_labels;
      {
        auto guard = std::shared_lock{overlay.vertex_->lock};
        held_labels.assign(overlay.vertex_->labels.begin(), overlay.vertex_->labels.end());
      }
      for (auto const &[key, value] : writes) {
        auto parts = PropertiesAroundProperty(core().key_parts(), key, value.IsNull(), held_labels);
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
  auto const write = VertexIndexWrite{core(), core().IndexesVertexProperty(key)};
  return SetPropertyAt(vertex, key, value);
}

storage::Result<bool> BranchContext::InitProperties(storage::VertexAccessor &vertex, PropertyMap &properties) {
  auto const write = VertexIndexWrite{core(), AnyIndexedKey(core(), properties)};
  return InitPropertiesAt(vertex, properties);
}

storage::Result<std::vector<PropertyChange>> BranchContext::UpdateProperties(const storage::VertexAccessor &vertex,
                                                                             PropertyMap &properties) {
  auto const write = VertexIndexWrite{core(), AnyIndexedKey(core(), properties)};
  return UpdatePropertiesAt(vertex, properties);
}

storage::Result<PropertyMap> BranchContext::ClearProperties(storage::VertexAccessor &vertex) {
  // Each cleared key is written as a removal in turn, and a removal can add an entry of a composite key whose other
  // parts are still set, so any indexed property can matter.
  auto const write = VertexIndexWrite{core(), core().HasIndexedVertexProperties()};
  return ClearPropertiesAt(vertex);
}

storage::Result<storage::PropertyValue> BranchContext::SetProperty(storage::EdgeAccessor &edge, storage::PropertyId key,
                                                                   const storage::PropertyValue &value) {
  auto const write = EdgeIndexWrite{core(), core().IndexesEdgeProperty(key)};
  return SetPropertyAt(edge, key, value);
}

storage::Result<bool> BranchContext::InitProperties(storage::EdgeAccessor &edge, PropertyMap &properties) {
  auto const write = EdgeIndexWrite{core(), AnyIndexedEdgeKey(core(), properties)};
  return InitPropertiesAt(edge, properties);
}

storage::Result<std::vector<PropertyChange>> BranchContext::UpdateProperties(const storage::EdgeAccessor &edge,
                                                                             PropertyMap &properties) {
  auto const write = EdgeIndexWrite{core(), AnyIndexedEdgeKey(core(), properties)};
  return UpdatePropertiesAt(edge, properties);
}

storage::Result<PropertyMap> BranchContext::ClearProperties(storage::EdgeAccessor &edge) {
  auto const write = EdgeIndexWrite{core(), core().HasIndexedEdgeProperties()};
  return ClearPropertiesAt(edge);
}

storage::EdgeAccessor BranchContext::PrepareBaseEdgeDelete(const storage::EdgeAccessor &base_edge) {
  DMG_ASSERT(!InBranchStorage(base_edge), "a native edge is deleted by the branch storage.");
  auto const overlay = GetOrCreateOverlay(base_edge);
  DMG_ASSERT(overlay.from != nullptr && overlay.to != nullptr, "a base-edge delete creates both endpoints' overlays.");
  // The claim puts the edge into both endpoints' adjacency without a delta, which the stock delete pops with its own.
  ClaimBaseEdge(overlay.from, overlay.to, overlay.edge, overlay.type);
  return storage::EdgeAccessor{
      storage::EdgeRef{overlay.edge}, overlay.type, overlay.from, overlay.to, &branch_storage(), &transaction_};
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
                                                                   bool first_only,
                                                                   const std::unordered_set<storage::Gid> &skip) {
  std::vector<storage::EdgeAccessor> visible;
  auto *const overlay = overlays().Find(base_vertex.Gid()).overlay;
  for (auto const direction : {storage::EdgeDirection::OUT, storage::EdgeDirection::IN}) {
    auto const deleted =
        overlay == nullptr ? DeletedBaseEdges{} : ExpandOverlay(overlay, direction, storage::View::NEW).deleted;
    // The accessor is a resolved base vertex, so it is visible and not deleted at the fork.
    for (auto const &edge : ExpandResolved(base_vertex, direction, storage::View::OLD)) {
      // A self-loop is in both lists; it was taken as an out-edge.
      if (direction == storage::EdgeDirection::IN && edge.IsCycle()) continue;
      if (deleted.Contains(edge.edge_) || skip.contains(edge.Gid())) continue;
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

storage::Result<storage::VertexAccessor> BranchContext::PrepareBaseVertexDelete(
    const storage::VertexAccessor &base_vertex, bool detach, const std::unordered_set<storage::Gid> &explicit_edges,
    std::vector<storage::EdgeAccessor> &claimed) {
  auto edges = VisibleBaseEdges(base_vertex, /*first_only=*/!detach, explicit_edges);
  if (!detach && !edges.empty()) return std::unexpected(storage::Error::VERTEX_HAS_EDGES);
  // Each edge is claimed at both endpoints (the other one's overlay is created here), so the one stock detach pops
  // them with the native edges, and deletes the edges' overlays.
  for (auto const &edge : edges) {
    auto const overlay = GetOrCreateOverlay(edge);
    ClaimBaseEdge(overlay.from, overlay.to, overlay.edge, overlay.type);
  }
  std::ranges::move(edges, std::back_inserter(claimed));
  return GetOrCreateOverlay(base_vertex);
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

  // Nothing deleted reads as stock's no-op, which the single-object wrappers (DetachDeleteVertex) expect.
  auto const none_if_empty = [](std::optional<ReturnType> deleted) {
    if (deleted && deleted->first.empty() && deleted->second.empty()) return std::optional<ReturnType>{};
    return deleted;
  };

  if (std::ranges::all_of(nodes, [&](auto const *node) { return InBranchStorage(*node); }) &&
      std::ranges::all_of(edges, [&](auto const *edge) { return InBranchStorage(*edge); })) {
    auto stock = InMemoryAccessor::DetachDelete(std::move(nodes), std::move(edges), detach);
    if (!stock) return stock;
    return none_if_empty(std::move(*stock));
  }

  // Local copies, so the caller's accessors stay base ones; the stock call gets pointers into them.
  // A Delete buffer repeats a node per row: dedup here saves re-listing its edges per row (stock dedups anyway).
  std::unordered_set<storage::Gid> seen;
  std::vector<storage::VertexAccessor> local_nodes;
  local_nodes.reserve(nodes.size());
  for (auto const *node : nodes) {
    if (seen.insert(node->Gid()).second) local_nodes.push_back(*node);
  }
  std::unordered_set<storage::Gid> explicit_edges;
  std::vector<storage::EdgeAccessor> local_edges;
  local_edges.reserve(edges.size());
  for (auto const *edge : edges) {
    explicit_edges.insert(edge->Gid());
    local_edges.push_back(*edge);
  }

  for (auto const &node : local_nodes) {
    if (!InBranchStorage(node) && !CanWriteBaseVertex(node.Gid())) {
      return std::unexpected{storage::Error::SERIALIZATION_ERROR};
    }
  }

  // Overlay edges come back from stock; they map to the base edges the caller holds.
  std::unordered_map<storage::Gid, storage::EdgeAccessor> base_edges;
  for (auto &edge : local_edges) {
    if (InBranchStorage(edge)) continue;
    base_edges.emplace(edge.Gid(), edge);
    edge = PrepareBaseEdgeDelete(edge);
  }
  std::vector<storage::Gid> deleted_base_vertices;
  for (auto &node : local_nodes) {
    if (InBranchStorage(node)) continue;
    std::vector<storage::EdgeAccessor> claimed;
    auto overlay = PrepareBaseVertexDelete(node, detach, explicit_edges, claimed);
    if (!overlay) return std::unexpected{overlay.error()};
    for (auto &edge : claimed) base_edges.emplace(edge.Gid(), edge);
    deleted_base_vertices.push_back(node.Gid());
    node = *overlay;
  }
  // Only once no node is refused, and before the stock delete marks anything (the filter comes first).
  for (auto const gid : deleted_base_vertices) core().change_filters().RecordVertexDeleted(gid);

  std::vector<storage::VertexAccessor *> node_ptrs;
  std::vector<storage::EdgeAccessor *> edge_ptrs;
  node_ptrs.reserve(local_nodes.size());
  edge_ptrs.reserve(local_edges.size());
  for (auto &node : local_nodes) node_ptrs.push_back(&node);
  for (auto &edge : local_edges) edge_ptrs.push_back(&edge);
  auto stock = InMemoryAccessor::DetachDelete(std::move(node_ptrs), std::move(edge_ptrs), detach);
  if (!stock) return std::unexpected{stock.error()};
  if (!*stock) return std::nullopt;

  // Every edge claimed for a vertex's detach is in the overlay's adjacency, so the stock detach deleted it or failed.
  DMG_ASSERT(std::ranges::all_of(base_edges,
                                 [&](auto const &entry) {
                                   return explicit_edges.contains(entry.first) ||
                                          IsBaseEdgeDeleted(entry.second, storage::View::NEW);
                                 }),
             "a detached base vertex kept a visible base edge.");
  for (auto &vertex : (*stock)->first) vertex = BaseIdentity(vertex);
  for (auto &edge : (*stock)->second) {
    if (auto const it = base_edges.find(edge.Gid()); it != base_edges.end()) {
      DMG_ASSERT(
          [&] {
            auto *const overlay_edge = static_cast<BaseEdgeOverlay *>(GetOrCreateOverlay(it->second).edge);
            return overlay_edge->out_claimed.load(std::memory_order_acquire) &&
                   overlay_edge->in_claimed.load(std::memory_order_acquire);
          }(),
          "a base-edge delete that took effect had the edge claimed at both endpoints.");
      edge = it->second;
    }
  }
  return none_if_empty(std::move(*stock));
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
  if (!vertex.vertex_->branched()) return stock(storage::View::OLD);
  DMG_ASSERT(vertex.transaction_ == historical_->GetTransaction(), "a base vertex is of the historical transaction");
  // A base vertex without an overlay has no native edge, no deleted base edge and no delete of itself. An overlay
  // created after this lookup belongs to a transaction this reader cannot see.
  auto *const overlay = overlays().Find(vertex.Gid()).overlay;
  if (overlay == nullptr) return stock(storage::View::OLD);

  // No native edge hangs on a branch-deleted base vertex: its creation conflicts with the delete on the overlay.
  if (Deleted(overlay, view)) return std::unexpected(storage::Error::DELETED_OBJECT);
  auto const changes = ExpandOverlay(overlay, direction, view);
  if (changes.natives.empty() && changes.deleted.empty()) return stock(storage::View::OLD);

  // Candidates: the base's less the deleted ones (no hop), then the native edges. Matches main's order unless a base
  // edge of this vertex and direction was deleted (main's delete swaps with the last edge).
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
  auto const base = ExpandResolved(vertex, direction, storage::View::OLD);
  if (edge_types.empty() && destination == nullptr && !charges_hops) {
    edges.reserve(changes.natives.size() + base.size());
  }
  bool open = true;
  for (auto const &edge : base) {
    if (changes.deleted.Contains(edge.edge_)) continue;
    open = take(edge);
    if (!open) break;
  }
  for (auto const &edge : changes.natives) {
    if (!open) break;
    open = take(edge);
  }
  return storage::EdgesVertexAccessorResult{.edges = storage::ExpandedEdges{std::move(edges)},
                                            .expanded_count = expanded_count};
}

storage::Result<size_t> BranchContext::Degree(const storage::VertexAccessor &vertex, storage::EdgeDirection direction,
                                              storage::View view) {
  auto const stock = [&](storage::View stock_view) {
    return direction == storage::EdgeDirection::OUT ? vertex.OutDegree(stock_view) : vertex.InDegree(stock_view);
  };
  if (InBranchStorage(vertex)) return stock(view);
  if (!vertex.vertex_->branched()) return stock(storage::View::OLD);
  return Expand(vertex, direction, view).transform([](const auto &expanded) { return expanded.edges.size(); });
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
  OverlayExpansion result;
  // An entry a stock delete popped is back in the replayed adjacency, so its natives are told apart from claimed base
  // edges by gid. A failed expansion is a deleted overlay vertex: no native, and each claim is asked below.
  if (auto const expanded = ExpandEdges(OverlayAccessor(overlay), direction, view)) {
    for (auto const &edge : expanded->edges) {
      if (!IsBaseEdgeGid(edge.Gid())) result.natives.push_back(edge);
    }
  }

  // Read after the expansion, and the lock released before the deltas are asked: claims are insert-only, so this holds
  // every claim that committed before it, and a claim landing meanwhile reads by its own delta at `view`.
  auto const *const claims = static_cast<BaseVertexOverlay *>(overlay)->claims.load(std::memory_order_acquire);
  if (claims != nullptr) {
    boost::container::small_vector<storage::Edge *, 8> claimed;
    {
      auto const guard = std::shared_lock{overlay->lock};
      auto const &list = direction == storage::EdgeDirection::OUT ? claims->out : claims->in;
      claimed.assign(list.begin(), list.end());
    }
    for (auto *const candidate : claimed) {
      if (overlay::IsDeleted(&transaction_, candidate, view)) result.deleted.Add(EdgeOverlayIndex::BaseOf(candidate));
    }
  }
  result.deleted.Seal();
  return result;
}

bool BranchContext::ForkLabelIndex(storage::LabelId label) const {
  auto const *transaction = historical_->GetTransaction();
  return std::ranges::contains(transaction->active_indices_->label_->ListIndices(transaction->start_timestamp), label);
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
  return std::ranges::contains(
      transaction->active_indices_->vertex_property_->ListIndices(transaction->start_timestamp), property);
}

bool BranchContext::ForkEdgeTypeIndex(storage::EdgeTypeId edge_type) const {
  auto const *transaction = historical_->GetTransaction();
  return std::ranges::contains(transaction->active_indices_->edge_type_->ListIndices(transaction->start_timestamp),
                               edge_type);
}

bool BranchContext::ForkEdgeTypePropertyIndex(storage::EdgeTypeId edge_type, storage::PropertyId property) const {
  auto const *transaction = historical_->GetTransaction();
  return std::ranges::contains(
      transaction->active_indices_->edge_type_properties_->ListIndices(transaction->start_timestamp),
      std::pair{edge_type, property});
}

bool BranchContext::ForkEdgePropertyIndex(storage::PropertyId property) const {
  auto const *transaction = historical_->GetTransaction();
  return std::ranges::contains(transaction->active_indices_->edge_property_->ListIndices(transaction->start_timestamp),
                               property);
}

}  // namespace memgraph::versioning
