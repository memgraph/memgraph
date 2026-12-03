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
#include <cstdint>
#include <expected>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "memory/db_arena_fwd.hpp"
#include "metrics/metric_handles.hpp"
#include "storage/v2/commit_args.hpp"
#include "storage/v2/edge_accessor.hpp"
#include "storage/v2/edge_direction.hpp"
#include "storage/v2/expanded_edges.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/indices/ordered_property_paths.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/key_bloom.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/result.hpp"
#include "storage/v2/schema_info_types.hpp"
#include "storage/v2/vertex_accessor.hpp"
#include "storage/v2/vertices_iterable.hpp"
#include "storage/v2/view.hpp"
#include "utils/logging.hpp"
#include "utils/resource_lock.hpp"
#include "versioning/branch_change_filter.hpp"
#include "versioning/branch_info.hpp"
#include "versioning/deleted_base_edges.hpp"
#include "versioning/edge_overlay_index.hpp"
#include "versioning/index_key_parts.hpp"
#include "versioning/overlay_index.hpp"

namespace memgraph::versioning {

// The branch storage's config: main's, with durability, auto-creation and per-commit extras switched off.
// `live_mode` is main's current storage mode, which may differ from its startup config.
storage::Config BranchStorageConfig(const storage::Config &main_config, storage::StorageMode live_mode);

// Shared per-branch state, one per live branch and shared by every session that has it checked out. Session writes live
// in the branch storage (MVCC) or in the lock-free filters here. The branch storage shares main's NameIdMapper, so
// names have one id on both sides. Changes to base objects are MVCC deltas on overlays owned by the overlay indexes,
// not entries of the branch storage's vertices_/edges_. Native gids come from main's counters (plain fetch_add); the
// branch's ForkPoint floors split the gid space: below = base object, at or above = native. Must not outlive the
// Database's storage.
//
// Glossary:
//  - base object: a vertex or edge that existed on main at the fork point (gid below the ForkPoint floors), read
//    through main's historical accessor.
//  - overlay: the branch-local sparse copy in the branch storage holding only the branch's changes to a base object.
//  - native object: created on the branch, at or above the floors, living only in the branch storage.
class BranchContext;

class BranchCore : public std::enable_shared_from_this<BranchCore> {
 public:
  // Build fails if fork_ts is no longer pinned.
  struct BuildError {
    std::string message;
  };

  // Builds an empty branch storage whose gid floors are `fork`'s, and mirrors main's enum definitions. Durable only
  // with a `branch_id` and a WAL-enabled main: its WAL is then under <main storage dir>/branches/<branch_id>/wal/. The
  // engine has properties_on_edges and heavy edges whatever main's config says, so code that interprets an EdgeRef read
  // from main must consult MAIN's config (`main().config_`). `fork_ts` is the branch's runtime fork pin
  // (Branch::fork_ts()). `timeout` bounds the wait for main's READ guard (throws like main's accessors); a build under
  // an open transaction must pass it, or it can wait forever behind a queued UNIQUE. `branch_id` (0 if none) and `name`
  // identify the registered branch the core belongs to.
  static std::expected<std::shared_ptr<BranchCore>, BuildError> Build(
      storage::InMemoryStorage &main, const ForkPoint &fork, uint64_t fork_ts,
      std::optional<uint64_t> branch_id = std::nullopt, std::optional<std::chrono::milliseconds> timeout = std::nullopt,
      std::string name = {});

  BranchCore(const BranchCore &) = delete;
  BranchCore &operator=(const BranchCore &) = delete;
  BranchCore(BranchCore &&) = delete;
  BranchCore &operator=(BranchCore &&) = delete;
  ~BranchCore();

  // One transaction on this branch. Opens main at fork_ts first, then the branch storage's accessor of `type` (lock
  // order: main READ -> branch storage); `isolation` defaults to main's current level, not the one the branch storage
  // was built with. `timeout` bounds both waits: a transaction opened under an open one must pass it, or it can wait
  // forever behind a queued UNIQUE.
  // @throw storage::InvalidOperationException if fork_ts is no longer pinned, or the access type's timeout exception.
  std::unique_ptr<BranchContext> Access(storage::StorageAccessType type,
                                        std::optional<storage::IsolationLevel> isolation = std::nullopt,
                                        std::optional<std::chrono::milliseconds> timeout = std::nullopt);

  storage::InMemoryStorage &branch_storage() { return *branch_storage_; }

  storage::InMemoryStorage &main() { return *main_; }

  // The registered branch's id (0 for a core built without one) and name.
  uint64_t id() const { return id_; }

  const std::string &name() const { return name_; }

  // Deltas the branch storage holds that no GC has freed yet: the branch's own, never counted in main's gauge.
  uint64_t UnreleasedDeltas() const noexcept {
    return static_cast<uint64_t>(metrics::GaugeHandle{delta_gauge_.get()}.Value());
  }

  uint64_t fork_ts() const { return fork_ts_; }

  // Resolves text a user typed on a branch, on main's mapper (the branch storage's is the same one).
  storage::LabelId NameToLabel(std::string_view name) { return main_->NameToLabel(name); }

  storage::PropertyId NameToProperty(std::string_view name) { return main_->NameToProperty(name); }

  storage::EdgeTypeId NameToEdgeType(std::string_view name) { return main_->NameToEdgeType(name); }

  const ForkPoint &fork() const { return fork_; }

  // The parts of the label+property keys of the indexes the branch storage mirrors.
  const IndexKeyParts &key_parts() const noexcept { return key_parts_; }

  // Main's approximate counts at the fork (its uncollected deleted vertices and open transactions' objects included),
  // plus the branch storage's (branch-created objects), minus the base vertices and edges deleted by committed
  // branch transactions; never below zero. Independent of main's later writes.
  ObjectCounts ApproximateCounts() const;

  // The base vertices and edges deleted by the committed branch transactions so far.
  ObjectCounts BaseDeletes() const noexcept {
    return {.vertices = deleted_base_vertices_.load(std::memory_order_relaxed),
            .edges = deleted_base_edges_.load(std::memory_order_relaxed)};
  }

  // Adds what a committed branch transaction deleted.
  void AddBaseDeletes(ObjectCounts deleted) noexcept {
    deleted_base_vertices_.fetch_add(deleted.vertices, std::memory_order_relaxed);
    deleted_base_edges_.fetch_add(deleted.edges, std::memory_order_relaxed);
  }

  // Gids below are base objects, gids at or above are branch-native.
  uint64_t vertex_gid_floor() const { return fork_.vertex_gid_floor; }

  uint64_t edge_gid_floor() const { return fork_.edge_gid_floor; }

  // Per-kind change filters (branch_change_filter.hpp); lock-free, safe for concurrent sessions. The first Record
  // of a kind allocates its words and can throw std::bad_alloc, before the caller writes anything.
  void RecordLabelChange(storage::Gid gid) { change_filters_.RecordLabelChange(gid); }

  void RecordPropertyChange(storage::Gid gid) { change_filters_.RecordPropertyChange(gid); }

  void RecordEdgeChange(storage::Gid endpoint_gid, storage::EdgeDirection direction) {
    change_filters_.RecordEdgeChange(endpoint_gid, direction);
  }

  // Call the Record* before the overlay write; a rolled-back write leaves the bit set (superset, never a miss).
  void RecordVertexDeleted(storage::Gid gid) { change_filters_.RecordVertexDeleted(gid); }

  void RecordPropertyField(storage::Gid gid, storage::PropertyId pid) { change_filters_.RecordPropertyField(gid, pid); }

  void RecordBaseEdgeProperty(storage::Gid edge_gid, storage::PropertyId pid) {
    change_filters_.RecordBaseEdgeProperty(edge_gid, pid);
  }

  void RecordBaseEdgeDeleted(storage::Gid edge_gid) { change_filters_.RecordBaseEdgeDeleted(edge_gid); }

  bool MayHaveVertexDeleted(storage::Gid gid) const noexcept { return change_filters_.MayHaveVertexDeleted(gid); }

  storage::GidBloomProbe VertexChangeProbe() const noexcept { return change_filters_.VertexChangeProbe(); }

  storage::GidBloomProbe VertexDroppedProbe() const noexcept { return change_filters_.VertexDroppedProbe(); }

  bool MayHaveAnyVertexDeleted() const noexcept { return change_filters_.MayHaveAnyVertexDeleted(); }

  // Clear: the branch never added or removed the label on a base vertex.
  void RecordLabelTouched(storage::LabelId label) noexcept { change_filters_.RecordLabelTouched(label); }

  bool MayHaveLabelTouched(storage::LabelId label) const noexcept { return change_filters_.MayHaveLabelTouched(label); }

  // Clear: no property field `pid` was ever recorded on this branch.
  bool MayHavePropertyTouched(storage::PropertyId pid) const noexcept {
    return change_filters_.MayHavePropertyTouched(pid);
  }

  bool MayHavePropertyFieldChange(storage::Gid gid, storage::PropertyId pid) const noexcept {
    return change_filters_.MayHavePropertyFieldChange(gid, pid);
  }

  bool MayHaveLabelChange(storage::Gid gid) const noexcept { return change_filters_.MayHaveLabelChange(gid); }

  bool MayHavePropertyChange(storage::Gid gid) const noexcept { return change_filters_.MayHavePropertyChange(gid); }

  bool MayHaveEdgeChange(storage::Gid gid, storage::EdgeDirection direction) const noexcept {
    return change_filters_.MayHaveEdgeChange(gid, direction);
  }

  // Base-edge filters, keyed by edge gid.
  bool MayHaveBaseEdgePropertyChange(storage::Gid edge_gid) const noexcept {
    return change_filters_.MayHaveBaseEdgePropertyChange(edge_gid);
  }

  bool MayHaveBaseEdgePropertyFieldChange(storage::Gid edge_gid, storage::PropertyId pid) const noexcept {
    return change_filters_.MayHaveBaseEdgePropertyFieldChange(edge_gid, pid);
  }

  bool MayHaveBaseEdgeDeleted(storage::Gid edge_gid) const noexcept {
    return change_filters_.MayHaveBaseEdgeDeleted(edge_gid);
  }

  // False if no entry whose label+property key hashes to `key_hash` (storage::KeyHash) was ever inserted into the
  // branch storage's indexes: a lookup of that key then has nothing to find there.
  bool MayHaveBranchKey(uint64_t key_hash) const noexcept { return lookup_key_bloom_.MayContain(key_hash); }

  OverlayIndex &overlay_index() { return overlay_index_; }

  EdgeOverlayIndex &edge_overlay_index() { return edge_overlay_index_; }

 private:
  BranchCore(storage::InMemoryStorage *main, const ForkPoint &fork, uint64_t fork_ts,
             std::unique_ptr<prometheus::Gauge> delta_gauge, std::unique_ptr<storage::InMemoryStorage> branch_storage);

  // Emplaced by ~BranchCore and destroyed last: the overlays go back to main's arenas whichever thread drops the last
  // reference.
  std::optional<memory::DbArenaScope> teardown_scope_;
  storage::InMemoryStorage *main_;  // Not owned.
  ForkPoint fork_;
  uint64_t fork_ts_;
  // Set once by Build, before the core is shared.
  IndexKeyParts key_parts_;
  uint64_t id_{0};
  std::string name_;
  // The branch storage's unreleased-delta gauge, unregistered; declared before the engine so it outlives it.
  std::unique_ptr<prometheus::Gauge> delta_gauge_;
  std::unique_ptr<storage::InMemoryStorage> branch_storage_;

  std::atomic<uint64_t> deleted_base_vertices_{0};
  std::atomic<uint64_t> deleted_base_edges_{0};

  BranchChangeFilters change_filters_;

  // Fed by the branch storage's label+property indexes (SetKeyBloom, in the constructor); its 64 KiB are allocated on
  // the first entry.
  storage::KeyBloom lookup_key_bloom_{8192};

  // Own the overlays the branch storage's deltas and indexes point at. Declared after branch_storage_ and
  // teardown_scope_, so they are destroyed before the scope and after the engine, which ~BranchCore resets first.
  OverlayIndex overlay_index_;
  EdgeOverlayIndex edge_overlay_index_;
};

// Holds a branch's core for the life of a BranchContext. A base listed before the accessor so that ~InMemoryAccessor,
// which reads the branch storage, runs while the core is alive.
class CoreLifetime {
 protected:
  explicit CoreLifetime(std::shared_ptr<BranchCore> core) : core_(std::move(core)) {}

  std::shared_ptr<BranchCore> core_;
};

// One transaction on a branch: the branch storage's accessor, which owns the transaction and the branch storage's
// access guard, plus main's historical accessor. Reads are the base state (main at fork_ts, historical(), View::OLD)
// with the branch's overlays merged over it; none hands out an overlay as the object. A returned edge's endpoints are
// raw, though: a native edge on a base vertex names its overlay, which BaseIdentity maps to the base vertex. Holds
// main's READ storage guard until it is destroyed. Made by BranchCore::Access.
class BranchContext final : private CoreLifetime, public storage::InMemoryStorage::InMemoryAccessor {
 public:
  using HistoricalAccessor = std::unique_ptr<storage::Storage::Accessor>;

  BranchContext(const BranchContext &) = delete;
  BranchContext &operator=(const BranchContext &) = delete;
  BranchContext(BranchContext &&) = delete;
  BranchContext &operator=(BranchContext &&) = delete;
  ~BranchContext() override = default;

  const std::shared_ptr<BranchCore> &core() const { return core_; }

  storage::InMemoryStorage &main() const { return core_->main(); }

  // True when MAIN keeps no edge properties: writes are refused and reads answer as main does for every edge, deleted
  // or not.
  bool PropertyWritesDisabled(const storage::EdgeAccessor & /*edge*/) const {
    return !main().config_.salient.items.properties_on_edges;
  }

  storage::InMemoryStorage &branch_storage() const { return core_->branch_storage(); }

  uint64_t fork_ts() const { return core_->fork_ts(); }

  // Commits the branch transaction; once committed, the base vertices and edges deleted since the previous commit join
  // the core's counts. Also each batch of a periodic commit, which commits through this.
  std::expected<void, storage::StorageManipulationError> PrepareForCommitPhase(
      storage::CommitArgs commit_args) override;

  // Main's accessor at fork_ts, opened before the branch storage's and released before this transaction is destroyed.
  storage::Storage::Accessor &historical() {
    DMG_ASSERT(historical_ != nullptr, "BranchContext: the historical accessor is null.");
    return *historical_;
  }

  // Below the gid floor: maybe a base object, or main's post-fork one that main@fork_ts lacks. At or above: native.
  // The floor is main's next unallocated gid at the fork, so `<` is the base-candidate range.
  bool IsBaseVertexGid(storage::Gid gid) const { return gid.AsUint() < core_->vertex_gid_floor(); }

  bool IsBaseEdgeGid(storage::Gid gid) const { return gid.AsUint() < core_->edge_gid_floor(); }

  // Owned by the branch's own storage (a native object), not main's base object.
  bool InBranchStorage(const storage::VertexAccessor &vertex) const { return vertex.storage_ == &branch_storage(); }

  bool InBranchStorage(const storage::EdgeAccessor &edge) const { return edge.storage_ == &branch_storage(); }

  // ---- Reads of a vertex or edge accessor, as the branch sees it at `view`

  // `vertex` is a base vertex (historical()) or a native one; a base vertex the branch deleted is DELETED_OBJECT.
  storage::Result<storage::VertexKey> Labels(const storage::VertexAccessor &vertex, storage::View view);
  storage::Result<bool> HasLabel(const storage::VertexAccessor &vertex, storage::LabelId label, storage::View view);
  storage::Result<bool> HasAnyLabel(const storage::VertexAccessor &vertex, storage::View view);
  storage::Result<std::map<storage::PropertyId, storage::PropertyValue>> Properties(
      const storage::VertexAccessor &vertex, storage::View view);
  storage::Result<storage::PropertyValue> GetProperty(const storage::VertexAccessor &vertex, storage::PropertyId key,
                                                      storage::View view);
  storage::Result<uint64_t> GetPropertySize(const storage::VertexAccessor &vertex, storage::PropertyId key,
                                            storage::View view);
  // Storage's ReadPropertyValues as the branch sees the record: one slot per ordered path, each decided like
  // GetProperty (single-property paths only, as in storage).
  storage::Result<void> ReadPropertyValues(const storage::VertexAccessor &vertex,
                                           const storage::OrderedPropertyPaths &ordered_properties,
                                           std::span<storage::PropertyValue> out, storage::View view);

  // A base edge deleted on the branch is DELETED_OBJECT.
  storage::Result<std::map<storage::PropertyId, storage::PropertyValue>> Properties(const storage::EdgeAccessor &edge,
                                                                                    storage::View view);
  storage::Result<storage::PropertyValue> GetProperty(const storage::EdgeAccessor &edge, storage::PropertyId key,
                                                      storage::View view);
  storage::Result<uint64_t> GetPropertySize(const storage::EdgeAccessor &edge, storage::PropertyId key,
                                            storage::View view);
  storage::Result<void> ReadPropertyValues(const storage::EdgeAccessor &edge,
                                           const storage::OrderedPropertyPaths &ordered_properties,
                                           std::span<storage::PropertyValue> out, storage::View view);

  // Skips the overlay probe unless the vertex is branched and the filter says the branch may have deleted it.
  bool IsBaseVertexDeleted(const storage::VertexAccessor &base_vertex, storage::View view);

  // Deleted on the branch (a vertex delete deletes its edges first). False for a native edge.
  bool IsBaseEdgeDeleted(const storage::EdgeAccessor &base_edge, storage::View view);

  // ---- Writes of a vertex or edge accessor
  //
  // A native object takes the stock mutator; a base object is written through its overlay (created on first touch; a
  // vertex's holds the base's labels, an edge's comes with its endpoints' overlays). Labels are stock calls on the
  // overlay; property writes are one overlay::WriteProperties each (a removal stores an explicit null), all or nothing
  // as stock's. As stock, a conflicting writer is a SERIALIZATION_ERROR and a deleted object DELETED_OBJECT.
  storage::Result<bool> AddLabel(storage::VertexAccessor &vertex, storage::LabelId label);
  storage::Result<bool> RemoveLabel(storage::VertexAccessor &vertex, storage::LabelId label);
  storage::Result<storage::PropertyValue> SetProperty(storage::VertexAccessor &vertex, storage::PropertyId key,
                                                      const storage::PropertyValue &value);
  storage::Result<bool> InitProperties(storage::VertexAccessor &vertex,
                                       std::map<storage::PropertyId, storage::PropertyValue> &properties);
  // As storage's: the changes are (key, old, new), and the untouched old properties are merged into `properties`.
  storage::Result<std::vector<std::tuple<storage::PropertyId, storage::PropertyValue, storage::PropertyValue>>>
  UpdateProperties(const storage::VertexAccessor &vertex,
                   std::map<storage::PropertyId, storage::PropertyValue> &properties);
  storage::Result<std::map<storage::PropertyId, storage::PropertyValue>> ClearProperties(
      storage::VertexAccessor &vertex);

  // Marks base vertex `gid` deleted on the branch: false if already, NONEXISTENT_OBJECT if the base state has no such
  // vertex. Without `detach`, as stock DeleteVertex: VERTEX_HAS_EDGES if a visible base edge (before anything is
  // written) or a native edge (stock's refusal on the overlay) is attached. With `detach`, each visible base edge is
  // deleted first (DeleteBaseEdge), then the overlay by stock DetachDelete with its native edges.
  // SERIALIZATION_ERROR (poisoning the transaction) if the vertex or an edge is held by a transaction this one cannot
  // write over, as stock, before the already-deleted check. The vertex and the edges it deleted count at commit.
  storage::Result<bool> DeleteBaseVertex(storage::Gid gid, bool detach);

  // An edge's property writes are PROPERTIES_DISABLED when MAIN has no edge properties (the branch storage always has
  // them, so only main's config says).
  storage::Result<storage::PropertyValue> SetProperty(storage::EdgeAccessor &edge, storage::PropertyId key,
                                                      const storage::PropertyValue &value);
  storage::Result<bool> InitProperties(storage::EdgeAccessor &edge,
                                       std::map<storage::PropertyId, storage::PropertyValue> &properties);
  storage::Result<std::vector<std::tuple<storage::PropertyId, storage::PropertyValue, storage::PropertyValue>>>
  UpdateProperties(const storage::EdgeAccessor &edge,
                   std::map<storage::PropertyId, storage::PropertyValue> &properties);
  storage::Result<std::map<storage::PropertyId, storage::PropertyValue>> ClearProperties(storage::EdgeAccessor &edge);

  // Deletes base edge `base_edge` on the branch by marking its edge overlay deleted (created on first touch, listed at
  // both endpoints first): false if already deleted. No endpoint overlay is created or written and no labels are read,
  // so it conflicts with a concurrent write of the same edge and not with one of an endpoint or of another edge at it.
  // SERIALIZATION_ERROR (poisoning the transaction) if the edge is held by, or was deleted by, a transaction this one
  // cannot write over. Counts as deleted at commit.
  storage::Result<bool> DeleteBaseEdge(const storage::EdgeAccessor &base_edge);

  // The branch storage's object for `gid`: a native vertex, or the overlay of a base vertex (created on first touch,
  // branched bit set) to attach a native edge to; for callers that hold only the gid (WAL replay). Hand an overlay only
  // to branch writers. DELETED_OBJECT if the branch deleted a native vertex (a deleted base vertex's overlay is
  // returned and the edge write on it reports the delete), NONEXISTENT_OBJECT if the base state lacks it.
  storage::Result<storage::VertexAccessor> FindStorageVertex(storage::Gid gid);

  // Creates a branch-native vertex in the branch storage at a gid taken from main's counter; the branch storage's own
  // counter is raised past it.
  storage::VertexAccessor CreateVertex() override;

  // Creates a branch-created edge at a gid taken from main's counter between the branch-storage vertices of resolved
  // endpoints (a base vertex's overlay, created on first touch, or a branch-storage vertex). The stock refusals apply:
  // DELETED_OBJECT for a deleted endpoint, SERIALIZATION_ERROR (poisoning the transaction) against a writer of one.
  storage::Result<storage::EdgeAccessor> CreateEdge(storage::VertexAccessor *from, storage::VertexAccessor *to,
                                                    storage::EdgeTypeId edge_type) override;

  // CreateEdge at the gid a WAL record names (recovery), between branch-storage vertices (StorageVertex).
  storage::Result<storage::EdgeAccessor> CreateEdgeAt(storage::Gid gid, storage::VertexAccessor &from,
                                                      storage::VertexAccessor &to, storage::EdgeTypeId edge_type);

  // ---- Stock accessor entry point: DbAccessor calls it on a branch as on main.
  //
  // DetachDelete deletes branch-storage objects with the stock delete and base ones through their overlays
  // (DeleteBaseEdge, DeleteBaseVertex); an already deleted vertex is a no-op, and a plain delete of a vertex with a
  // visible edge fails before anything is written.
  storage::Result<std::optional<std::pair<std::vector<storage::VertexAccessor>, std::vector<storage::EdgeAccessor>>>>
  DetachDelete(std::vector<storage::VertexAccessor *> nodes, std::vector<storage::EdgeAccessor *> edges,
               bool detach) override;

  // A base gid resolves to the base accessor unless the branch deleted it, a native gid to the branch storage's vertex.
  std::optional<storage::VertexAccessor> ResolveVertex(storage::Gid gid, storage::View view);

  // A base gid resolves to the base edge unless deleted, a native gid to the branch storage's edge. Needs the FROM
  // vertex: an edge id names no endpoints and main has no fork-time index by edge id.
  std::optional<storage::EdgeAccessor> ResolveEdge(storage::Gid edge_gid, storage::Gid from_gid, storage::View view);

  // The edge `edge_gid` by id alone: a base gid through main's own lookup at the fork, at main's cost (nullopt if
  // deleted on the branch), a native gid through the branch storage; never an overlay. Finds only an edge main still
  // holds: a base edge main deleted since the fork needs the FROM-vertex overload.
  std::optional<storage::EdgeAccessor> ResolveEdge(storage::Gid edge_gid, storage::View view);

  // `vertex` as the query layer holds it: the base vertex when `vertex` is the branch-storage overlay of one (e.g. the
  // endpoint of a branch-native edge on a base vertex), else `vertex` itself.
  storage::VertexAccessor BaseIdentity(const storage::VertexAccessor &vertex);

  // Base-state vertex (View::OLD). Null for a native gid, or a candidate main lacks at fork_ts.
  std::optional<storage::VertexAccessor> FindBaseVertex(storage::Gid gid);

  // The base edge out of base vertex `from_gid`, found in its base-state out-adjacency: O(out-degree).
  std::optional<storage::EdgeAccessor> FindBaseEdge(storage::Gid edge_gid, storage::Gid from_gid);

  // The base edge `overlay` (an edge overlay) stands for, O(1) from the edge overlay index's creation-time record;
  // nullopt if an endpoint overlay has no base vertex.
  std::optional<storage::EdgeAccessor> BaseEdgeOf(const storage::EdgeAccessor &overlay);

  // Branch-storage-only lookup of a branch-native edge (on a native vertex or an overlay). Null for a base edge gid.
  std::optional<storage::EdgeAccessor> FindCreatedEdge(storage::Gid edge_gid, storage::View view);
  // Same, walking the FROM vertex's adjacency.
  std::optional<storage::EdgeAccessor> FindCreatedEdge(storage::Gid edge_gid, storage::Gid from_gid,
                                                       storage::View view);

  // See BranchCore::ApproximateCounts.
  int64_t VertexCount();
  int64_t EdgeCount();

  // Base vertices (minus branch-deleted ones), then native ones, in gid order.
  class UnionVerticesIterable {
   public:
    class Iterator {
     public:
      using difference_type = std::ptrdiff_t;
      using value_type = storage::VertexAccessor;

      Iterator() = default;
      Iterator(storage::VerticesIterable::Iterator hist_it, storage::VerticesIterable::Iterator hist_end,
               storage::VerticesIterable::Iterator branch_it, storage::VerticesIterable::Iterator branch_end,
               BranchContext *ctx, storage::View view);

      storage::VertexAccessor operator*() const { return *current_; }

      Iterator &operator++();

      // Only "reached end" is comparable.
      bool operator==(const Iterator &other) const { return done_ == other.done_; }

     private:
      void SeekNext();

      std::optional<storage::VerticesIterable::Iterator> hist_it_;
      std::optional<storage::VerticesIterable::Iterator> hist_end_;
      std::optional<storage::VerticesIterable::Iterator> branch_it_;
      std::optional<storage::VerticesIterable::Iterator> branch_end_;
      std::optional<storage::VertexAccessor> current_;
      BranchContext *ctx_{nullptr};
      storage::View view_{storage::View::NEW};
      bool done_{true};
    };

    Iterator begin();

    Iterator end() { return Iterator{}; }

   private:
    friend class BranchContext;

    UnionVerticesIterable(storage::VerticesIterable hist_vertices, storage::VerticesIterable branch_vertices,
                          BranchContext *ctx, storage::View view);

    storage::VerticesIterable hist_vertices_;
    storage::VerticesIterable branch_vertices_;
    BranchContext *ctx_;
    storage::View view_;
  };

  UnionVerticesIterable BranchVertices(storage::View view);

  // All the branch's edges of `vertex`, unfiltered. DELETED_OBJECT when the vertex is deleted at `view`.
  storage::Result<storage::ExpandedEdges> OutEdges(const storage::VertexAccessor &vertex, storage::View view);
  storage::Result<storage::ExpandedEdges> InEdges(const storage::VertexAccessor &vertex, storage::View view);
  storage::Result<storage::ExpandedEdges> VertexEdges(const storage::VertexAccessor &vertex,
                                                      storage::EdgeDirection direction, storage::View view);

  // Base edges (View::OLD) minus those the overlay deleted, plus native ones. A deleted base vertex yields none and
  // sets `*vertex_deleted`. `base_hint`, when given, is the held base accessor: a clear branched bit expands it
  // directly. By gid alone, a native vertex deleted in this transaction is not found: use OutEdges/InEdges with an
  // accessor.
  storage::ExpandedEdges ResolveEdges(storage::Gid vertex_gid, storage::EdgeDirection direction, storage::View view,
                                      bool *vertex_deleted = nullptr,
                                      const storage::VertexAccessor *base_hint = nullptr);

  // How to expand `vertex` through its own In/OutEdges: the `view` to call it with, the base edges the branch deleted
  // (the caller drops them without charging a hop), and branch-native edges on a base vertex, which come first.
  struct DirectExpansionPlan {
    storage::View view;
    DeletedBaseEdges deleted;
    storage::ExpandedEdges natives;
  };

  // Set when `vertex`'s branch adjacency is the accessor's own less `deleted`, after `natives`: a native vertex (at
  // `view`) or a live base vertex (always OLD); with both empty the storage call filters by edge type and charges hops
  // as on main. nullopt: a base vertex the branch deleted (the merged path reports DELETED_OBJECT) or a
  // non-branch-storage vertex whose gid is not a base candidate.
  std::optional<DirectExpansionPlan> DirectExpansion(const storage::VertexAccessor &vertex,
                                                     storage::EdgeDirection direction, storage::View view);

  bool MayHaveVertexDeleted(storage::Gid gid) const noexcept { return core_->MayHaveVertexDeleted(gid); }

  bool MayHaveAnyVertexDeleted() const noexcept { return core_->MayHaveAnyVertexDeleted(); }

  // Recovery only: the branch storage's creation at a recorded gid.
  using storage::InMemoryStorage::InMemoryAccessor::CreateVertexEx;

 private:
  friend class BranchCore;

  // `historical` is main's accessor at fork_ts, opened before `guard` was acquired on the branch storage. The
  // constructor is the only writer of `branch_ctx` and `branch_storage_ctx` on the branch transaction and of
  // `branch_ctx` on the historical one: query accessors find the branch through them.
  BranchContext(std::shared_ptr<BranchCore> core, HistoricalAccessor historical, storage::IsolationLevel isolation,
                utils::ResourceLockGuard guard);

  OverlayIndex &overlays() const { return core_->overlay_index(); }

  EdgeOverlayIndex &edge_overlays() const { return core_->edge_overlay_index(); }

  bool IsOverlay(const storage::VertexAccessor &vertex) const {
    return InBranchStorage(vertex) && IsBaseVertexGid(vertex.Gid());
  }

  bool IsOverlay(const storage::EdgeAccessor &edge) const { return InBranchStorage(edge) && IsBaseEdgeGid(edge.Gid()); }

  // Whether a property write on `object` is refused: an edge's is when MAIN keeps no edge properties (the branch
  // storage always does, so a native edge would take them), a vertex's never.
  bool PropertyWritesDisabled(const storage::VertexAccessor & /*vertex*/) const { return false; }

  // Not probed for visibility: an overlay is never created or deleted by a delta.
  storage::VertexAccessor OverlayAccessor(storage::Vertex *overlay);

  // Main's `base_vertex` (an overlay's, pinned for the branch's life and visible at the fork) as a base accessor on
  // this transaction's historical accessor; not probed for visibility.
  storage::VertexAccessor BaseVertexAccessor(storage::Vertex *base_vertex);

  // Marks main's base vertex branched and returns its overlay as a branch-transaction accessor, creating it on first
  // touch with the base's labels at fork_ts (read through the historical accessor, never from main's live vertex). A
  // delete is not checked: the write on the overlay reports it, as stock. @throw OutOfMemoryException with the overlay
  // already published (a retry finds it).
  storage::VertexAccessor GetOrCreateOverlay(const storage::VertexAccessor &base_vertex);

  // The branch-storage vertex an edge of `vertex` attaches to: `vertex` itself, or its overlay.
  storage::VertexAccessor StorageVertex(const storage::VertexAccessor &vertex);

  // A base edge's overlay with the branch-storage overlays of its endpoints: what overlay::WriteProperties takes.
  struct EdgeOverlay {
    storage::Edge *edge;
    storage::Vertex *from;
    storage::Vertex *to;
    storage::EdgeTypeId type;
  };

  // Sets main's Edge branched bit (when main has edge objects), then returns the edge's overlay, created on first
  // touch.
  storage::Edge *EdgeOverlayOf(const storage::EdgeAccessor &base_edge);

  // EdgeOverlayOf with its endpoints' overlays, each created on first touch, for a property write; a delete writes only
  // the edge overlay. @throw OutOfMemoryException with the overlays already published (a retry finds them).
  EdgeOverlay GetOrCreateOverlay(const storage::EdgeAccessor &base_edge);

  // The base edges a delete of `base_vertex` deletes: its base-state edges minus those whose edge overlay is marked
  // deleted, a self-loop once. SERIALIZATION_ERROR for a delete mark this transaction cannot build on (another
  // transaction's uncommitted one, or one committed after this one began), where stock's write of the endpoint
  // conflicts.
  storage::Result<std::vector<storage::EdgeAccessor>> VisibleBaseEdges(const storage::VertexAccessor &base_vertex);

  // Writes `writes` ((key, value) pairs, or a callable planning them, see overlay::WriteProperties) to the overlay of
  // `base`, a base vertex or edge, in one overlay::WriteProperties, after copying the base's other parts of any
  // mirrored index key a vertex write moves. Returns the overlay's old entries.
  template <typename Object, typename Overlay, typename Writes>
  storage::Result<overlay::OldEntries> WriteProperties(const Object &base, const Overlay &overlay,
                                                       const Writes &writes);

  // The merged value `key` had before a write: the overlay's old entry, else the base's.
  template <typename Object>
  storage::Result<storage::PropertyValue> OldValue(const Object &base, storage::PropertyId key,
                                                   std::optional<storage::PropertyValue> entry);

  // What a write of `keys` feeds the change filters, recorded before the overlay is written: a vertex's vertex-wide
  // filter and its per-key ones, a base edge's per-key ones.
  template <typename Keys>
  void RecordPropertyWrites(const storage::VertexAccessor &vertex, const Keys &keys) {
    if (std::ranges::empty(keys)) return;
    core_->RecordPropertyChange(vertex.Gid());
    for (auto const key : keys) core_->RecordPropertyField(vertex.Gid(), key);
  }

  template <typename Keys>
  void RecordPropertyWrites(const storage::EdgeAccessor &edge, const Keys &keys) {
    for (auto const key : keys) core_->RecordBaseEdgeProperty(edge.Gid(), key);
  }

  // Property writes shared by vertices and edges; `Object` is a base or native accessor (const where stock's is).
  template <typename Object>
  storage::Result<storage::PropertyValue> SetPropertyAt(Object &object, storage::PropertyId key,
                                                        const storage::PropertyValue &value);
  template <typename Object>
  storage::Result<bool> InitPropertiesAt(Object &object,
                                         std::map<storage::PropertyId, storage::PropertyValue> &properties);
  template <typename Object>
  storage::Result<std::vector<std::tuple<storage::PropertyId, storage::PropertyValue, storage::PropertyValue>>>
  UpdatePropertiesAt(Object &object, std::map<storage::PropertyId, storage::PropertyValue> &properties);
  template <typename Object>
  storage::Result<std::map<storage::PropertyId, storage::PropertyValue>> ClearPropertiesAt(Object &object);

  std::optional<storage::VertexAccessor> ReadOverlay(storage::Gid gid);

  // Whether the branch deleted the base vertex or edge `overlay` stands for, as of `view`.
  bool Deleted(storage::Vertex *overlay, storage::View view);
  bool Deleted(storage::Edge *overlay, storage::View view);

  // The overlay of `vertex` as an accessor of the branch transaction, or nullopt when the filters (`may_have_change`,
  // delete) say a read cannot differ from the base's.
  template <typename MayHaveChange>
  std::optional<storage::VertexAccessor> OverlayForRead(const storage::VertexAccessor &vertex,
                                                        MayHaveChange &&may_have_change);

  // The edge overlay of `edge` a read must consult, or null when the filters (`may_have_change`, delete) say it cannot
  // matter.
  template <typename MayHaveChange>
  storage::Edge *OverlayForRead(const storage::EdgeAccessor &edge, MayHaveChange &&may_have_change);

  // The base edges among `candidates` deleted at `view`: those whose edge overlay is deleted. A stale candidate (an
  // aborted or not-yet-visible delete) is not deleted. No index lock is held.
  DeletedBaseEdges ReadDeletedBaseEdges(std::span<storage::Edge *const> candidates, storage::View view);

  // Destroyed before the branch storage's accessor (a derived member goes before its base), so main's READ guard is
  // released first.
  HistoricalAccessor historical_;
  // How many base vertices and edges this transaction deleted since its last commit; published by
  // PrepareForCommitPhase.
  ObjectCounts base_delete_counts_;
};

}  // namespace memgraph::versioning
