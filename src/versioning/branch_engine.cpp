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

#include <algorithm>
#include <chrono>
#include <string_view>
#include <utility>
#include <vector>

#include "memory/db_arena.hpp"
#include "metrics/metric_handles.hpp"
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
  // delta_on_identical_property_update is inherited from main on purpose.
  config.experimental_commit_lock_narrowing = false;
  // config.gc stays main's: the branch storage needs its own GC or committed branch deltas are never freed while
  // another transaction is active. The branch storage is never durable: no WAL, snapshot or recovery (a recovery
  // failure would Clear() the shared mapper).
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
                                                                                     uint64_t fork_ts) {
  const memory::DbArenaScope db_arena_scope{main.DbArenaPool()};

  // Pinned first so an unpinned fork fails before the branch storage is built; the accessor's shared hold also keeps
  // CREATE ENUM (UNIQUE) out while the enum store is mirrored below.
  auto hist_exp = main.HistoricalAccess(fork_ts);
  if (!hist_exp.has_value()) {
    return std::unexpected(
        BuildError{.message = HistoricalOpenFailure(hist_exp.error(), fork_ts, "Cannot open the branch")});
  }
  std::unique_ptr<storage::Storage::Accessor> historical = std::move(*hist_exp);

  const storage::Config config = BranchStorageConfig(main.config_);
  auto branch_storage = std::make_unique<storage::InMemoryStorage>(
      config,
      std::nullopt,
      std::make_unique<storage::PlanInvalidatorDefault>(),
      metrics::DatabaseMetricHandles{},
      nullptr,
      main.DbArenaPool(),
      nullptr,
      main.GetSharedNameIdMapper(),
      storage::durability::HistoryFloor{},
      storage::RetainedGidFloors{.vertex = fork.vertex_gid_floor, .edge = fork.edge_gid_floor});

  // Done before the core is visible to any session, so the branch storage never needs UNIQUE access afterwards.
  MirrorMainEnumsIntoBranchStorage(*branch_storage, historical->GetEnumStoreShared());

  return std::unique_ptr<BranchCore>(new BranchCore(&main, fork, std::move(branch_storage)));
}

BranchCore::BranchCore(storage::InMemoryStorage *main, const ForkPoint &fork,
                       std::unique_ptr<storage::InMemoryStorage> branch_storage)
    : main_(main),
      branch_storage_(std::move(branch_storage)),
      change_filters_(fork.counts.vertices),
      overlay_index_(fork.vertex_gid_floor),
      edge_overlay_index_(fork.edge_gid_floor) {}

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
    auto found = InMemoryAccessor::FindEdge(edge_gid, view);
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

// ---- Edge reads

storage::Result<std::map<storage::PropertyId, storage::PropertyValue>> BranchContext::Properties(
    const storage::EdgeAccessor &edge, storage::View view) {
  auto *const overlay = OverlayForRead(edge);
  if (overlay == nullptr) return edge.Properties(view);
  auto own = overlay::ReadProperties(&transaction_, *overlay, view);
  if (!own) return std::unexpected{own.error()};
  return overlay::MergeProperties(*own, edge);
}

storage::Result<storage::PropertyValue> BranchContext::GetProperty(const storage::EdgeAccessor &edge,
                                                                   storage::PropertyId key, storage::View view) {
  auto *const overlay = OverlayForRead(edge);
  if (overlay == nullptr) return edge.GetProperty(key, view);
  auto own = overlay::ReadProperty(&transaction_, *overlay, key, view);
  if (!own) return std::unexpected{own.error()};
  return overlay::MergeProperty(*own, edge, key);
}

storage::Result<uint64_t> BranchContext::GetPropertySize(const storage::EdgeAccessor &edge, storage::PropertyId key,
                                                         storage::View view) {
  auto *const overlay = OverlayForRead(edge);
  if (overlay == nullptr) return edge.GetPropertySize(key, view);
  auto own = overlay::ReadPropertySize(&transaction_, *overlay, key, view);
  if (!own) return std::unexpected{own.error()};
  return overlay::MergePropertySize(*own, edge, key);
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

// ---- Adjacency

storage::Result<storage::ExpandedEdges> BranchContext::VertexEdges(const storage::VertexAccessor &vertex,
                                                                   storage::EdgeDirection direction,
                                                                   storage::View view) {
  DMG_ASSERT(!IsOverlay(vertex), "an overlay reached a branch read");
  if (InBranchStorage(vertex)) {
    auto native = ExpandEdges(vertex, direction, view);
    if (!native) return std::unexpected(native.error());
    return std::move(native->edges);
  }
  return ResolveEdges(vertex, direction, view);
}

storage::Result<storage::ExpandedEdges> BranchContext::OutEdges(const storage::VertexAccessor &vertex,
                                                                storage::View view) {
  return VertexEdges(vertex, storage::EdgeDirection::OUT, view);
}

storage::Result<storage::ExpandedEdges> BranchContext::InEdges(const storage::VertexAccessor &vertex,
                                                               storage::View view) {
  return VertexEdges(vertex, storage::EdgeDirection::IN, view);
}

BaseEdgeFilter BranchContext::MakeBaseEdgeFilter(storage::Vertex *overlay, storage::View view) const {
  // Deleting a base edge creates both endpoints' overlays and claims it into them first, so without the vertex's
  // overlay, or with one that never claimed a base edge, there is no deleted edge at it.
  auto *const base_overlay = static_cast<BaseVertexOverlay *>(overlay);
  if (base_overlay == nullptr || base_overlay->claims.load(std::memory_order_acquire) == nullptr) return {};
  return BaseEdgeFilter{edge_overlays(), &transaction_, view, main().config_.salient.items.properties_on_edges};
}

// The base expansion keeps its stored form (accessors built when read) unless native edges join it: those come first,
// so the merge holds accessors.
storage::Result<storage::ExpandedEdges> BranchContext::ResolveEdges(const storage::VertexAccessor &base,
                                                                    storage::EdgeDirection direction,
                                                                    storage::View view) {
  DMG_ASSERT(base.transaction_ == historical_->GetTransaction(), "a base vertex is of the historical transaction");
  // A base vertex without an overlay expands as the base does. An overlay created after this lookup belongs to a
  // transaction this reader cannot see.
  auto *const overlay = overlays().Find(base.Gid()).overlay;
  if (overlay == nullptr) return ExpandResolved(base, direction, storage::View::OLD);

  // No native edge hangs on a branch-deleted base vertex: its creation conflicts with the delete on the overlay.
  if (Deleted(overlay, view)) return std::unexpected(storage::Error::DELETED_OBJECT);
  // A base edge claimed into the overlay's adjacency is the base expansion's to list, hidden or not by its delete.
  auto natives =
      ExpandResolved(OverlayAccessor(overlay), direction, view).Filtered([&](const storage::EdgeAccessor &edge) {
        return !IsBaseEdgeGid(edge.Gid());
      });

  auto base_edges = ExpandResolved(base, direction, storage::View::OLD);
  auto const deleted = MakeBaseEdgeFilter(overlay, view);
  if (!deleted.empty()) {
    base_edges = base_edges.Filtered([&](const storage::EdgeAccessor &edge) { return !deleted.Contains(edge.edge_); });
  }
  if (natives.empty()) return base_edges;

  std::vector<storage::EdgeAccessor> merged(natives.begin(), natives.end());
  merged.reserve(merged.size() + base_edges.size());
  merged.insert(merged.end(), base_edges.begin(), base_edges.end());
  return storage::ExpandedEdges{std::move(merged)};
}

BranchContext::UnionVerticesIterable BranchContext::BranchVertices(storage::View view) {
  return {historical_->Vertices(storage::View::OLD), InMemoryAccessor::Vertices(view), this, view};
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

  if (branch_it_.has_value() && !(*branch_it_ == *branch_end_)) {
    current_ = **branch_it_;
    DMG_ASSERT(!ctx_->IsOverlay(*current_), "the branch storage's vertices_ holds only native vertices.");
    ++(*branch_it_);
    done_ = false;
    return;
  }

  current_.reset();
  done_ = true;
}

}  // namespace memgraph::versioning
