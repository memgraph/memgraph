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
#include <array>
#include <iterator>
#include <string_view>
#include <utility>

#include "memory/db_arena.hpp"
#include "storage/v2/edge_ref.hpp"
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
  // Main's telemetry label counts are not the branch storage's.
  config.track_label_counts = false;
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

std::expected<std::shared_ptr<BranchCore>, BranchCore::BuildError> BranchCore::Build(storage::InMemoryStorage &main,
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

  const storage::Config config = BranchStorageConfig(main.config_, main.GetStorageMode());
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
      storage::durability::HistoryBounds{},
      storage::RetainedGidFloors{.vertex = fork.vertex_gid_floor, .edge = fork.edge_gid_floor});
  branch_storage->ReportNameOf(main);

  // Done before the core is visible to any session, so the branch storage never needs UNIQUE access afterwards.
  MirrorMainEnumsIntoBranchStorage(*branch_storage, historical->GetEnumStoreShared());

  return std::shared_ptr<BranchCore>(
      new BranchCore(&main, fork, fork_ts, std::move(delta_gauge), std::move(branch_storage)));
}

BranchCore::BranchCore(storage::InMemoryStorage *main, const ForkPoint &fork, uint64_t fork_ts,
                       std::unique_ptr<prometheus::Gauge> delta_gauge,
                       std::unique_ptr<storage::InMemoryStorage> branch_storage)
    : main_(main),
      fork_(fork),
      fork_ts_(fork_ts),
      delta_gauge_(std::move(delta_gauge)),
      branch_storage_(std::move(branch_storage)),
      change_filters_(fork.counts.vertices),
      overlay_index_(fork.vertex_gid_floor),
      edge_overlay_index_(fork.edge_gid_floor) {
  // Overlays keep base gids and the branch storage's index scans skip entries at or above its own counters, so the
  // counters start at the floors; native gids come from main's counters and raise these again by fetch_max.
  atomic_fetch_max_explicit(&branch_storage_->vertex_id_, fork_.vertex_gid_floor, std::memory_order_acq_rel);
  atomic_fetch_max_explicit(&branch_storage_->edge_id_, fork_.edge_gid_floor, std::memory_order_acq_rel);
}

// Reset first: the branch storage's deltas and indexes point at overlays owned by the overlay indexes.
BranchCore::~BranchCore() {
  teardown_scope_.emplace(main_->DbArenaPool());
  branch_storage_.reset();
}

std::unique_ptr<BranchContext> BranchCore::Access(storage::StorageAccessType type,
                                                  std::optional<storage::IsolationLevel> isolation,
                                                  std::optional<std::chrono::milliseconds> timeout) {
  auto historical = main_->HistoricalAccess(fork_ts_, timeout);
  if (!historical) {
    throw storage::InvalidOperationException(
        HistoricalOpenFailure(historical.error(), fork_ts_, "The branch is no longer available"));
  }
  auto guard = storage::AcquireGuardOrThrow(branch_storage_.get(), type, timeout);
  return std::unique_ptr<BranchContext>(new BranchContext{
      shared_from_this(), std::move(*historical), isolation.value_or(main_->GetIsolationLevel()), std::move(guard)});
}

BranchContext::BranchContext(std::shared_ptr<BranchCore> core, HistoricalAccessor historical,
                             storage::IsolationLevel isolation, utils::ResourceLockGuard guard)
    : CoreLifetime(std::move(core)),
      InMemoryAccessor(&core_->branch_storage(), isolation, std::move(guard)),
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
  return core_->MayHaveVertexDeleted(overlay->gid) && overlay::IsDeleted(&transaction_, overlay, view);
}

bool BranchContext::Deleted(storage::Edge *overlay, storage::View view) {
  return core_->MayHaveBaseEdgeDeleted(overlay->gid) && overlay::IsDeleted(&transaction_, overlay, view);
}

template <typename MayHaveChange>
std::optional<storage::VertexAccessor> BranchContext::OverlayForRead(const storage::VertexAccessor &vertex,
                                                                     MayHaveChange &&may_have_change) {
  DMG_ASSERT(!IsOverlay(vertex), "an overlay reached a branch read");
  if (InBranchStorage(vertex) || !vertex.vertex_->branched()) return std::nullopt;
  auto const gid = vertex.Gid();
  DMG_ASSERT(IsBaseVertexGid(gid), "a branched vertex is a base vertex.");
  if (!may_have_change(gid) && !core_->MayHaveVertexDeleted(gid)) return std::nullopt;
  return ReadOverlay(gid);
}

// A clear branched bit proves the branch wrote nothing to the base edge. With main's properties_on_edges off the hint
// is always false and the reads answer as main does.
template <typename MayHaveChange>
storage::Edge *BranchContext::OverlayForRead(const storage::EdgeAccessor &edge, MayHaveChange &&may_have_change) {
  DMG_ASSERT(!IsOverlay(edge), "an overlay reached a branch read");
  if (InBranchStorage(edge) || !edge.MaybeBranchedHint()) return nullptr;
  auto const gid = edge.Gid();
  if (!may_have_change(gid) && !core_->MayHaveBaseEdgeDeleted(gid)) return nullptr;
  return edge_overlays().Find(gid);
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
  if (!IsBaseVertexGid(from_gid)) return InMemoryAccessor::FindEdge(edge_gid, from_gid, view);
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
  if (!core_->MayHaveVertexDeleted(gid)) return false;
  auto *overlay = overlays().Find(gid).overlay;
  return overlay != nullptr && Deleted(overlay, view);
}

bool BranchContext::IsBaseEdgeDeleted(const storage::EdgeAccessor &base_edge, storage::View view) {
  auto const gid = base_edge.Gid();
  if (!IsBaseEdgeGid(gid)) return false;
  // The edge's bit is set by a delete only with properties_on_edges; without it the filter alone decides.
  if (main().config_.salient.items.properties_on_edges && !base_edge.MaybeBranchedHint()) return false;
  auto *const overlay = edge_overlays().Find(gid);
  return overlay != nullptr && Deleted(overlay, view);
}

// ---- Vertex reads

// An overlay holds the base vertex's full label set from its creation, so its labels are read as stock reads them; a
// marked-deleted overlay reads DELETED_OBJECT. Properties are merged key by key (overlay_merge.hpp).

storage::Result<storage::VertexKey> BranchContext::Labels(const storage::VertexAccessor &vertex, storage::View view) {
  auto const overlay = OverlayForRead(vertex, [&](storage::Gid gid) { return core_->MayHaveLabelChange(gid); });
  return overlay ? overlay->Labels(view) : vertex.Labels(view);
}

storage::Result<bool> BranchContext::HasLabel(const storage::VertexAccessor &vertex, storage::LabelId label,
                                              storage::View view) {
  auto const overlay = OverlayForRead(vertex, [&](storage::Gid gid) { return core_->MayHaveLabelChange(gid); });
  return overlay ? overlay->HasLabel(label, view) : vertex.HasLabel(label, view);
}

storage::Result<bool> BranchContext::HasAnyLabel(const storage::VertexAccessor &vertex, storage::View view) {
  auto const overlay = OverlayForRead(vertex, [&](storage::Gid gid) { return core_->MayHaveLabelChange(gid); });
  return overlay ? overlay->HasAnyLabel(view) : vertex.HasAnyLabel(view);
}

storage::Result<std::map<storage::PropertyId, storage::PropertyValue>> BranchContext::Properties(
    const storage::VertexAccessor &vertex, storage::View view) {
  auto const overlay = OverlayForRead(vertex, [&](storage::Gid gid) { return core_->MayHavePropertyChange(gid); });
  if (!overlay) return vertex.Properties(view);
  auto own = overlay::ReadProperties(overlay->transaction_, *overlay->vertex_, view);
  if (!own) return std::unexpected{own.error()};
  return overlay::MergeProperties(*own, vertex);
}

storage::Result<storage::PropertyValue> BranchContext::GetProperty(const storage::VertexAccessor &vertex,
                                                                   storage::PropertyId key, storage::View view) {
  auto const overlay =
      OverlayForRead(vertex, [&](storage::Gid gid) { return core_->MayHavePropertyFieldChange(gid, key); });
  if (!overlay) return vertex.GetProperty(key, view);
  auto own = overlay::ReadProperty(overlay->transaction_, *overlay->vertex_, key, view);
  if (!own) return std::unexpected{own.error()};
  return overlay::MergeProperty(*own, vertex, key);
}

storage::Result<uint64_t> BranchContext::GetPropertySize(const storage::VertexAccessor &vertex, storage::PropertyId key,
                                                         storage::View view) {
  auto const overlay =
      OverlayForRead(vertex, [&](storage::Gid gid) { return core_->MayHavePropertyFieldChange(gid, key); });
  if (!overlay) return vertex.GetPropertySize(key, view);
  auto own = overlay::ReadPropertySize(overlay->transaction_, *overlay->vertex_, key, view);
  if (!own) return std::unexpected{own.error()};
  return overlay::MergePropertySize(*own, vertex, key);
}

// ---- Edge reads

storage::Result<std::map<storage::PropertyId, storage::PropertyValue>> BranchContext::Properties(
    const storage::EdgeAccessor &edge, storage::View view) {
  auto *const overlay =
      OverlayForRead(edge, [&](storage::Gid gid) { return core_->MayHaveBaseEdgePropertyChange(gid); });
  if (overlay == nullptr) return edge.Properties(view);
  auto own = overlay::ReadProperties(&transaction_, *overlay, view);
  if (!own) return std::unexpected{own.error()};
  return overlay::MergeProperties(*own, edge);
}

storage::Result<storage::PropertyValue> BranchContext::GetProperty(const storage::EdgeAccessor &edge,
                                                                   storage::PropertyId key, storage::View view) {
  auto *const overlay =
      OverlayForRead(edge, [&](storage::Gid gid) { return core_->MayHaveBaseEdgePropertyFieldChange(gid, key); });
  if (overlay == nullptr) return edge.GetProperty(key, view);
  auto own = overlay::ReadProperty(&transaction_, *overlay, key, view);
  if (!own) return std::unexpected{own.error()};
  return overlay::MergeProperty(*own, edge, key);
}

storage::Result<uint64_t> BranchContext::GetPropertySize(const storage::EdgeAccessor &edge, storage::PropertyId key,
                                                         storage::View view) {
  auto *const overlay =
      OverlayForRead(edge, [&](storage::Gid gid) { return core_->MayHaveBaseEdgePropertyFieldChange(gid, key); });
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
  bool deleted = false;
  auto edges = ResolveEdges(vertex.Gid(), direction, view, &deleted, &vertex);
  if (deleted) return std::unexpected(storage::Error::DELETED_OBJECT);
  return edges;
}

storage::Result<storage::ExpandedEdges> BranchContext::OutEdges(const storage::VertexAccessor &vertex,
                                                                storage::View view) {
  return VertexEdges(vertex, storage::EdgeDirection::OUT, view);
}

storage::Result<storage::ExpandedEdges> BranchContext::InEdges(const storage::VertexAccessor &vertex,
                                                               storage::View view) {
  return VertexEdges(vertex, storage::EdgeDirection::IN, view);
}

DeletedBaseEdges BranchContext::ReadDeletedBaseEdges(std::span<storage::Edge *const> candidates, storage::View view) {
  DeletedBaseEdges deleted;
  if (candidates.empty()) return deleted;
  auto const *const transaction = &transaction_;
  for (auto *const candidate : candidates) {
    if (overlay::IsDeleted(transaction, candidate, view)) deleted.Add(EdgeOverlayIndex::BaseOf(candidate));
  }
  deleted.Seal();
  return deleted;
}

// The base expansion keeps its stored form (accessors built when read) unless native edges join it: those come first,
// so the merge holds accessors.
storage::ExpandedEdges BranchContext::ResolveEdges(storage::Gid vertex_gid, storage::EdgeDirection direction,
                                                   storage::View view, bool *vertex_deleted,
                                                   const storage::VertexAccessor *base_hint) {
  if (vertex_deleted != nullptr) *vertex_deleted = false;

  if (!IsBaseVertexGid(vertex_gid)) {
    auto native = InMemoryAccessor::FindVertex(vertex_gid, view);
    if (!native) return {};
    return ExpandResolved(*native, direction, view);
  }

  // An overlay or deletes entry can only exist after its vertex's branched bit is set; one created after this bit read
  // belongs to a transaction this reader cannot see.
  if (base_hint != nullptr && !InBranchStorage(*base_hint) && !base_hint->vertex_->branched()) {
    DMG_ASSERT(base_hint->transaction_ == historical_->GetTransaction(), "the base hint is not of the historical txn");
    return ExpandResolved(*base_hint, direction, storage::View::OLD);
  }

  // No native edge hangs on a branch-deleted base vertex: its creation conflicts with the delete on the overlay.
  auto const found = overlays().FindWithDeleteCandidates(vertex_gid, direction, true);
  storage::ExpandedEdges natives;
  if (found.overlay != nullptr) {
    if (Deleted(found.overlay, view)) {
      if (vertex_deleted != nullptr) *vertex_deleted = true;
      return {};
    }
    natives = ExpandResolved(OverlayAccessor(found.overlay), direction, view);
  }
  auto const deleted = ReadDeletedBaseEdges(found.candidates, view);

  auto const base_vertex = found.base_vertex != nullptr ? std::optional{BaseVertexAccessor(found.base_vertex)}
                                                        : historical().FindVertex(vertex_gid, storage::View::OLD);
  storage::ExpandedEdges base_edges;
  if (base_vertex) base_edges = ExpandResolved(*base_vertex, direction, storage::View::OLD);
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
