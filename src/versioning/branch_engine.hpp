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
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include "memory/db_arena_fwd.hpp"
#include "storage/v2/edge_accessor.hpp"
#include "storage/v2/edge_direction.hpp"
#include "storage/v2/expanded_edges.hpp"
#include "storage/v2/hops_limit.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/indices/ordered_property_paths.hpp"
#include "storage/v2/inmemory/storage.hpp"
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
#include "versioning/version_store.hpp"

namespace memgraph::versioning {

// The branch storage's config: main's, with durability, auto-creation and per-commit extras switched off.
storage::Config BranchStorageConfig(const storage::Config &main_config);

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

class BranchCore {
 public:
  // Build fails if fork_ts is no longer pinned.
  struct BuildError {
    std::string message;
  };

  // Builds an empty durable branch storage (WAL under <main storage dir>/branches/<branch_id>/wal/, main must have a
  // WAL) with `fork`'s gid floors and main's enum definitions. It has properties_on_edges and heavy edges whatever
  // main's config says, so code that interprets an EdgeRef read from main must consult MAIN's config
  // (`main().config_`). `fork_ts` is the branch's runtime fork pin (Branch::fork_ts()).
  static std::expected<std::unique_ptr<BranchCore>, BuildError> Build(storage::InMemoryStorage &main,
                                                                      const ForkPoint &fork, uint64_t fork_ts,
                                                                      uint64_t branch_id);

  BranchCore(const BranchCore &) = delete;
  BranchCore &operator=(const BranchCore &) = delete;
  BranchCore(BranchCore &&) = delete;
  BranchCore &operator=(BranchCore &&) = delete;
  ~BranchCore();

  storage::InMemoryStorage &branch_storage() { return *branch_storage_; }

  storage::InMemoryStorage &main() { return *main_; }

  // Per-kind change filters (branch_change_filter.hpp); lock-free, safe for concurrent sessions. The first Record
  // of a kind allocates its words and can throw std::bad_alloc, before the caller writes anything.
  BranchChangeFilters &change_filters() { return change_filters_; }

  const BranchChangeFilters &change_filters() const { return change_filters_; }

  // The fork's counts (main's, uncollected deleted vertices and open transactions' objects included) plus the branch
  // storage's. A base vertex the branch deleted is not subtracted; a base edge it deleted is, through the branch
  // storage's signed edge count, so the edge sum is floored at zero.
  ObjectCounts ApproximateCounts() const;

  // The branch storage's vertex skip list is empty. Its size counts uncommitted and un-GC'd vertices, so true means
  // the branch has nothing to merge over the fork.
  bool HasNoVertices() const { return branch_storage_->GetApproximateCounts().vertices == 0; }

  // The parts of the label+property keys of the indexes the branch storage mirrors.
  const IndexKeyParts &key_parts() const noexcept { return key_parts_; }

  OverlayIndex &overlay_index() { return overlay_index_; }

  EdgeOverlayIndex &edge_overlay_index() { return edge_overlay_index_; }

 private:
  friend class Branch;

  BranchCore(storage::InMemoryStorage *main, const ForkPoint &fork,
             std::unique_ptr<storage::InMemoryStorage> branch_storage);

  // Branch::Access (the public entry point) documents the contract. `branch` owns this core and is kept alive for the
  // life of the returned BranchContext; `isolation` defaults to main's current level, not the one the branch storage
  // was built with; a transaction opened under an open one must pass the same `timeout`, or it can wait forever
  // behind a queued UNIQUE.
  std::unique_ptr<BranchContext> Access(std::shared_ptr<Branch> branch, storage::StorageAccessType type,
                                        std::optional<storage::IsolationLevel> isolation,
                                        std::optional<std::chrono::milliseconds> timeout);

  // Emplaced by ~BranchCore and destroyed last: the overlays go back to main's arenas whichever thread drops the last
  // reference.
  std::optional<memory::DbArenaScope> teardown_scope_;
  storage::InMemoryStorage *main_;  // Not owned.
  // Set once by Build, before the core is shared.
  IndexKeyParts key_parts_;
  std::unique_ptr<storage::InMemoryStorage> branch_storage_;
  ObjectCounts fork_counts_;

  BranchChangeFilters change_filters_;

  // Own the overlays the branch storage's deltas and indexes point at. Declared after branch_storage_ and
  // teardown_scope_, so destroyed before the scope and after the branch storage, which ~BranchCore resets first.
  OverlayIndex overlay_index_;
  EdgeOverlayIndex edge_overlay_index_;
};

// Keeps a BranchContext's Branch, and so its core, alive. A base listed before the accessor so that
// ~InMemoryAccessor, which reads the branch storage, runs while the core is alive.
class CoreLifetime {
 protected:
  explicit CoreLifetime(std::shared_ptr<Branch> branch) : branch_(std::move(branch)) {}

  std::shared_ptr<Branch> branch_;
};

// One transaction on a branch: the branch storage's accessor, which owns the transaction and the branch storage's
// access guard, plus main's historical accessor. Reads are the base state (main at fork_ts, historical(), View::OLD)
// with the branch's overlays merged over it; none hands out an overlay as the object. A returned edge's endpoints are
// raw, though: a native edge on a base vertex names its overlay, which BaseIdentity maps to the base vertex. Holds
// main's READ storage guard until it is destroyed. Made by Branch::Access.
//
// Ownership: the VersionStore owns a Branch while it is registered; a session holds it the way it holds its database
// (CurrentDB::branch_, released at its next query once dropped); this context holds it too (CoreLifetime), so the core
// outlives the transaction, and owns the branch-storage accessor (it is one) and the historical main accessor.
// CurrentDB::db_transactional_accessor_ owns the context.
class BranchContext final : private CoreLifetime, public storage::InMemoryStorage::InMemoryAccessor {
 public:
  using HistoricalAccessor = std::unique_ptr<storage::Storage::Accessor>;

  BranchContext(const BranchContext &) = delete;
  BranchContext &operator=(const BranchContext &) = delete;
  BranchContext(BranchContext &&) = delete;
  BranchContext &operator=(BranchContext &&) = delete;
  ~BranchContext() override = default;

  const std::shared_ptr<Branch> &branch() const { return branch_; }

  BranchCore &core() const { return *branch_->core(); }

  storage::InMemoryStorage &main() const { return core().main(); }

  storage::InMemoryStorage &branch_storage() const { return core().branch_storage(); }

  // Main's accessor at fork_ts, opened before the branch storage's and released before this transaction is destroyed.
  storage::Storage::Accessor &historical() {
    DMG_ASSERT(historical_ != nullptr, "BranchContext: the historical accessor is null.");
    return *historical_;
  }

  // Below the gid floor: maybe a base object, or main's post-fork one that main@fork_ts lacks. At or above: native.
  // The floor is main's next unallocated gid at the fork, so `<` is the base-candidate range.
  bool IsBaseVertexGid(storage::Gid gid) const { return gid.AsUint() < core().overlay_index().Floor(); }

  bool IsBaseEdgeGid(storage::Gid gid) const { return gid.AsUint() < core().edge_overlay_index().Floor(); }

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

  // Branch-storage objects use main-at-fork's vector indices; any other object falls through to storage.
  std::vector<storage::PropertyId> VectorIndexedProperties(const storage::VertexAccessor &vertex,
                                                           std::span<storage::LabelId const> labels);
  std::vector<storage::PropertyId> VectorIndexedProperties(const storage::EdgeAccessor &edge);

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

  // Deleted on the branch (a vertex delete deletes its edges first), at `view` of this transaction. False for a native
  // edge.
  bool IsBaseEdgeDeleted(const storage::EdgeAccessor &base_edge, storage::View view);

  // ---- Writes of a vertex or edge accessor
  //
  // A native object takes the stock mutator; a base object is written through its overlay (created on first touch; a
  // vertex's holds the base's labels, an edge's comes with its endpoints' overlays). Labels are stock calls on the
  // overlay; property writes are one overlay::WriteProperties each (a removal stores an explicit null), all or nothing
  // as stock's. As stock, a conflicting writer is a SERIALIZATION_ERROR and a deleted object DELETED_OBJECT. Property
  // writes keep stock index upkeep; the branch storage has no schema info, constraints or vector index, so
  // overlay::WriteProperties skips those, and always writes a delta even for an identical value.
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

  // Marks base vertex `gid` deleted on the branch (WAL replay's entry): false if already, NONEXISTENT_OBJECT if the
  // base state has no such vertex. PrepareBaseVertexDelete, then one stock DetachDelete of the overlay.
  // SERIALIZATION_ERROR (poisoning the transaction) if the vertex or an edge is held by a transaction this one cannot
  // write over, as stock, before the VERTEX_HAS_EDGES refusal and the already-deleted check.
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

  // Deletes base edge `base_edge` on the branch (WAL replay's entry): PrepareBaseEdgeDelete, then a stock DetachDelete
  // of it. False if already deleted or, as stock, if an endpoint is deleted. As on main, it conflicts with a concurrent
  // write of the edge or of either endpoint, so two deletes at one vertex conflict. SERIALIZATION_ERROR (poisoning the
  // transaction) if one is held by a transaction this one cannot write over. The edge count moves at execution, as
  // stock's.
  storage::Result<bool> DeleteBaseEdge(const storage::EdgeAccessor &base_edge);

  // The branch-storage vertex a write of `gid` goes to: a native vertex, or the overlay of a base vertex (created on
  // first touch); for callers that hold only the gid (WAL replay). An overlay may go to edge creation and deletes,
  // never to the label or property writers. DELETED_OBJECT if a native gid is not visible at View::NEW (deleted on the
  // branch, or never created; a deleted base vertex's overlay is returned), NONEXISTENT_OBJECT if the base lacks it.
  storage::Result<storage::VertexAccessor> VertexForWrite(storage::Gid gid);

  // Creates a branch-native vertex in the branch storage at a gid taken from main's counter; the branch storage's own
  // counter is raised past it.
  storage::VertexAccessor CreateVertex() override;

  // Creates a branch-created edge at a gid taken from main's counter between the branch-storage vertices of resolved
  // endpoints (a base vertex's overlay, created on first touch, or a branch-storage vertex). The stock refusals apply:
  // DELETED_OBJECT for a deleted endpoint, SERIALIZATION_ERROR (poisoning the transaction) against a writer of one.
  storage::Result<storage::EdgeAccessor> CreateEdge(storage::VertexAccessor *from, storage::VertexAccessor *to,
                                                    storage::EdgeTypeId edge_type) override;

  // CreateEdge at the gid a WAL record names (recovery), between branch-storage vertices (VertexForWrite).
  storage::Result<storage::EdgeAccessor> CreateEdgeAt(storage::Gid gid, storage::VertexAccessor &from,
                                                      storage::VertexAccessor &to, storage::EdgeTypeId edge_type);

  // ---- Stock accessor entry point: DbAccessor calls it on a branch as on main.
  //
  // DetachDelete prepares each base object's overlay (PrepareBaseEdgeDelete, PrepareBaseVertexDelete), then makes one
  // stock delete over branch-storage objects and overlays, and maps the result back to the base accessors. Every base
  // vertex's write check comes first (SERIALIZATION_ERROR); a plain delete of a vertex with a visible edge the call
  // does not list fails with VERTEX_HAS_EDGES before anything is deleted. Nothing deleted returns nullopt.
  storage::Result<std::optional<std::pair<std::vector<storage::VertexAccessor>, std::vector<storage::EdgeAccessor>>>>
  DetachDelete(std::vector<storage::VertexAccessor *> nodes, std::vector<storage::EdgeAccessor *> edges,
               bool detach) override;

  // A base gid resolves to the base accessor unless the branch deleted it, a native gid to the branch storage's vertex.
  std::optional<storage::VertexAccessor> ResolveVertex(storage::Gid gid, storage::View view);

  // A base gid resolves to the base edge unless deleted, a native gid to the branch storage's edge. Needs the FROM
  // vertex: an edge id names no endpoints and main has no fork-time index by edge id.
  std::optional<storage::EdgeAccessor> ResolveEdge(storage::Gid edge_gid, storage::Gid from_gid, storage::View view);

  // The edge by id alone: a base gid through main's own lookup at the fork (nullopt if deleted on the branch), a native
  // gid through the branch storage; never an overlay. Misses a base edge main deleted since the fork (BL-0246, #5482).
  std::optional<storage::EdgeAccessor> ResolveEdge(storage::Gid edge_gid, storage::View view);

  // `vertex` as the query layer holds it: the base vertex when `vertex` is the branch-storage overlay of one (e.g. the
  // endpoint of a branch-native edge on a base vertex), else `vertex` itself.
  storage::VertexAccessor BaseIdentity(const storage::VertexAccessor &vertex);

  // Base-state vertex (View::OLD). Null for a native gid, or a candidate main lacks at fork_ts.
  std::optional<storage::VertexAccessor> FindBaseVertex(storage::Gid gid);

  // The base edge out of base vertex `from_gid`, found in its base-state out-adjacency: O(out-degree).
  std::optional<storage::EdgeAccessor> FindBaseEdge(storage::Gid edge_gid, storage::Gid from_gid);

  // Branch-storage-only lookup of a branch-native edge (on a native vertex or an overlay). Null for a base edge gid.
  // Without a from vertex, a miss on the native vertices scans every overlay's out-edges.
  std::optional<storage::EdgeAccessor> FindCreatedEdge(storage::Gid edge_gid, storage::View view);
  // Same, walking the FROM vertex's adjacency.
  std::optional<storage::EdgeAccessor> FindCreatedEdge(storage::Gid edge_gid, storage::Gid from_gid,
                                                       storage::View view);

  // ---- Counts and stats, as the branch sees them. Unkeyed: the branch's whole count (BranchCore::ApproximateCounts).
  // Keyed: main at the fork plus the branch storage's own, so base objects the branch deleted or took out of the key
  // are not subtracted; where either side lacks the index, the whole count. Index stats are main's.
  uint64_t ApproximateVertexCount() const override;
  uint64_t ApproximateVertexCount(storage::LabelId label) const override;
  uint64_t ApproximateVertexCount(storage::LabelId label,
                                  std::span<storage::PropertyPath const> properties) const override;
  uint64_t ApproximateVertexCount(storage::LabelId label, std::span<storage::PropertyPath const> properties,
                                  std::span<storage::PropertyValue const> values) const override;
  uint64_t ApproximateVertexCount(storage::LabelId label, std::span<storage::PropertyPath const> properties,
                                  std::span<storage::PropertyValueRange const> bounds) const override;
  uint64_t ApproximateVertexCount(storage::PropertyId property) const override;
  uint64_t ApproximateVertexCount(storage::PropertyId property, storage::PropertyValue const &value) const override;
  uint64_t ApproximateVertexCount(storage::PropertyId property,
                                  std::optional<utils::Bound<storage::PropertyValue>> const &lower,
                                  std::optional<utils::Bound<storage::PropertyValue>> const &upper) const override;
  uint64_t ApproximateEdgeCount() const override;
  uint64_t ApproximateEdgeCount(storage::EdgeTypeId edge_type) const override;
  uint64_t ApproximateEdgeCount(storage::EdgeTypeId edge_type, storage::PropertyId property) const override;
  uint64_t ApproximateEdgeCount(storage::EdgeTypeId edge_type, storage::PropertyId property,
                                storage::PropertyValue const &value) const override;
  uint64_t ApproximateEdgeCount(storage::EdgeTypeId edge_type, storage::PropertyId property,
                                std::optional<utils::Bound<storage::PropertyValue>> const &lower,
                                std::optional<utils::Bound<storage::PropertyValue>> const &upper) const override;
  uint64_t ApproximateEdgeCount(storage::PropertyId property) const override;
  uint64_t ApproximateEdgeCount(storage::PropertyId property, storage::PropertyValue const &value) const override;
  uint64_t ApproximateEdgeCount(storage::PropertyId property,
                                std::optional<utils::Bound<storage::PropertyValue>> const &lower,
                                std::optional<utils::Bound<storage::PropertyValue>> const &upper) const override;
  std::optional<storage::LabelIndexStats> GetIndexStats(const storage::LabelId &label) const override;
  std::optional<storage::LabelPropertyIndexStats> GetIndexStats(
      const storage::LabelId &label, std::span<storage::PropertyPath const> properties) const override;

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
    BranchContext *ctx_;  // Borrowed from the BranchContext that made it; must not outlive it.
    storage::View view_;
  };

  UnionVerticesIterable BranchVertices(storage::View view);

  // The vertex scan: main's own stream at the fork when the union is exactly that (OLD, no base vertex deleted on the
  // branch, nothing in the branch storage; a NEW scan must see deletes made mid-iteration), else BranchVertices.
  std::variant<storage::VerticesIterable, UnionVerticesIterable> ScanVertices(storage::View view);

  // Whether main's index of this shape was committed by the fork and main still has it, so a scan of main at the fork
  // can use it (historical()'s own readiness is main's current state). Label+property: the given order only.
  bool ForkLabelIndex(storage::LabelId label) const;
  bool ForkLabelPropertyIndex(storage::LabelId label, std::span<storage::PropertyPath const> properties,
                              storage::IndexOrder order) const;
  bool ForkVertexPropertyIndex(storage::PropertyId property) const;

  // The branch storage's own index entries for a key, not main@fork's (the counts above add both): 0 means its index
  // has nothing for a scan to merge. Counts uncommitted and un-GC'd entries too.
  uint64_t BranchStorageVertexCount() const;
  uint64_t BranchStorageVertexCount(storage::LabelId label) const;
  uint64_t BranchStorageVertexCount(storage::LabelId label, std::span<storage::PropertyPath const> properties) const;
  uint64_t BranchStorageVertexCount(storage::PropertyId property) const;

  // The branch's edges of `vertex` as storage's In/OutEdges return them: `edge_types` and `destination` (compared by
  // gid) filter, `hops_limit` is charged per candidate edge before the filters, and branch-native edges on a base
  // vertex come first. `view` applies to branch-storage objects; a base vertex's edges are main@fork_ts's. A base edge
  // the branch deleted costs no hop and is not in `expanded_count`, which is storage's own unless the branch adds or
  // deletes edges of `vertex` in `direction`; then it counts the candidates charged. DELETED_OBJECT when the vertex is
  // deleted at `view`.
  storage::Result<storage::EdgesVertexAccessorResult> Expand(const storage::VertexAccessor &vertex,
                                                             storage::EdgeDirection direction, storage::View view,
                                                             const std::vector<storage::EdgeTypeId> &edge_types = {},
                                                             const storage::VertexAccessor *destination = nullptr,
                                                             storage::HopsLimit *hops_limit = nullptr);

  // The number of `vertex`'s edges, as Expand's edges would count: the merged expansion only for a branched base
  // vertex, else the storage's degree.
  storage::Result<size_t> Degree(const storage::VertexAccessor &vertex, storage::EdgeDirection direction,
                                 storage::View view);

  // All the branch's edges of `vertex`, unfiltered: Expand's edges.
  storage::Result<storage::ExpandedEdges> OutEdges(const storage::VertexAccessor &vertex, storage::View view);
  storage::Result<storage::ExpandedEdges> InEdges(const storage::VertexAccessor &vertex, storage::View view);

  // Deleted on the branch at NEW. An edge is never deleted when main keeps no edge properties, as main answers
  // (storage::EdgeAccessor::IsDeleted).
  bool IsDeleted(const storage::VertexAccessor &vertex);
  bool IsDeleted(const storage::EdgeAccessor &edge);

  // Recovery only: the branch storage's creation at a recorded gid.
  using storage::InMemoryStorage::InMemoryAccessor::CreateVertexEx;

 private:
  friend class BranchCore;

  // `historical` is main's accessor at fork_ts, opened before `guard` was acquired on the branch storage. The
  // constructor is the only writer of `branch_ctx` on the branch transaction: query accessors find the branch
  // through it.
  BranchContext(std::shared_ptr<Branch> branch, HistoricalAccessor historical, storage::IsolationLevel isolation,
                utils::ResourceLockGuard guard);

  OverlayIndex &overlays() const { return core().overlay_index(); }

  EdgeOverlayIndex &edge_overlays() const { return core().edge_overlay_index(); }

  bool IsOverlay(const storage::VertexAccessor &vertex) const {
    return InBranchStorage(vertex) && IsBaseVertexGid(vertex.Gid());
  }

  bool IsOverlay(const storage::EdgeAccessor &edge) const { return InBranchStorage(edge) && IsBaseEdgeGid(edge.Gid()); }

  // Whether a property write on `object` is refused: an edge's is when MAIN keeps no edge properties (the branch
  // storage always does, so a native edge would take them), a vertex's never.
  bool PropertyWritesDisabled(const storage::VertexAccessor & /*vertex*/) const { return false; }

  bool PropertyWritesDisabled(const storage::EdgeAccessor & /*edge*/) const {
    return !main().config_.salient.items.properties_on_edges;
  }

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
  storage::VertexAccessor VertexForWrite(const storage::VertexAccessor &vertex);

  // A base edge's overlay with the branch-storage overlays of its endpoints: what overlay::WriteProperties takes.
  struct EdgeOverlay {
    storage::Edge *edge;
    BaseVertexOverlay *from;
    BaseVertexOverlay *to;
    storage::EdgeTypeId type;
  };

  // The edge's overlay with its endpoints' overlays, each created on first touch, for a property write or a delete.
  // Every delete goes through here before ClaimBaseEdge, so only a claimed edge (BaseVertexOverlay::claims) can be
  // deleted, and a vertex with null claims has none (ExpandOverlay relies on it). @throw OutOfMemoryException with the
  // overlays already published (a retry finds them).
  EdgeOverlay GetOrCreateOverlay(const storage::EdgeAccessor &base_edge);

  // What a stock delete of base vertex `base_vertex` needs, returning the overlay it deletes in its place. Without
  // `detach`, VERTEX_HAS_EDGES (before any edge is claimed) if a visible base edge outside `explicit_edges` (gids the
  // same delete lists) is attached; a native edge is stock's refusal on the overlay. With `detach`, each visible base
  // edge is claimed (ClaimBaseEdge) at both endpoints, so the stock delete pops it with the native edges. `claimed`
  // gets those base edges. Does not record the delete in the change filters: the caller does, once no delete is refused
  // and before the stock delete.
  storage::Result<storage::VertexAccessor> PrepareBaseVertexDelete(
      const storage::VertexAccessor &base_vertex, bool detach, const std::unordered_set<storage::Gid> &explicit_edges,
      std::vector<storage::EdgeAccessor> &claimed);

  // The overlay edge a stock delete of base edge `base_edge` takes in its place: its edge overlay and both endpoints'
  // overlays are created on first touch, and the edge is claimed into the endpoints' adjacency (ClaimBaseEdge).
  storage::EdgeAccessor PrepareBaseEdgeDelete(const storage::EdgeAccessor &base_edge);

  // The base edges a delete of `base_vertex` deletes: its base-state edges minus those deleted at View::NEW, a
  // self-loop once, less the gids in `skip`. A delete this transaction cannot build on is the stock delete's to
  // refuse. `first_only` stops at the first one (a non-detach delete only needs to know whether there is any).
  std::vector<storage::EdgeAccessor> VisibleBaseEdges(const storage::VertexAccessor &base_vertex, bool first_only,
                                                      const std::unordered_set<storage::Gid> &skip = {});

  // Whether a delete of the base vertex `gid` may write it: false if its overlay is held by a transaction this one
  // cannot write over. No overlay is created: without one there is nothing to conflict with. Run before a refusal
  // with VERTEX_HAS_EDGES, as stock checks the write before it looks at the edges.
  bool CanWriteBaseVertex(storage::Gid gid);

  struct OverlayExpansion {
    // Its own edges, less the claimed base edges (ClaimBaseEdge) that sit in its adjacency next to them.
    std::vector<storage::EdgeAccessor> natives;
    DeletedBaseEdges deleted;
  };

  // The non-null `overlay`'s adjacency in `direction`; every read of it goes through here. Only claimed edges
  // (BaseVertexOverlay::claims) can be deleted: one is, at `view`, exactly when its overlay edge is.
  OverlayExpansion ExpandOverlay(storage::Vertex *overlay, storage::EdgeDirection direction, storage::View view);

  // Writes `writes` ((key, value) pairs, or a planning callable, see overlay::WriteProperties) to a base vertex's or
  // edge's overlay. The vertex one first copies the base's other parts of any mirrored index key the write moves.
  // Returns the overlay's old entries.
  template <typename Writes>
  storage::Result<overlay::OldEntries> WriteProperties(const storage::VertexAccessor &base,
                                                       const storage::VertexAccessor &overlay, const Writes &writes);
  template <typename Writes>
  storage::Result<overlay::OldEntries> WriteProperties(const storage::EdgeAccessor &base, const EdgeOverlay &overlay,
                                                       const Writes &writes);

  // The merged value `key` had before a write: the overlay's old entry, else the base's.
  template <typename Object>
  storage::Result<storage::PropertyValue> OldValue(const Object &base, storage::PropertyId key,
                                                   std::optional<storage::PropertyValue> entry);

  // What a write of `keys` feeds the change filters, recorded before the overlay is written: a vertex's vertex-wide
  // filter and its per-key ones. A base edge feeds none: its overlay is the record (the edge overlay lookup).
  template <typename Keys>
  void RecordPropertyWrites(const storage::VertexAccessor &vertex, const Keys &keys) {
    if (std::ranges::empty(keys)) return;
    core().change_filters().RecordPropertyChange(vertex.Gid());
    for (auto const key : keys) core().change_filters().RecordPropertyField(vertex.Gid(), key);
  }

  template <typename Keys>
  void RecordPropertyWrites(const storage::EdgeAccessor & /*edge*/, const Keys & /*keys*/) {}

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

  // The edge overlay of `edge` a read must consult, or null when the branch has none for it (a clear branched bit says
  // so without a lookup).
  storage::Edge *OverlayForRead(const storage::EdgeAccessor &edge);

  // Forwards the count calls to InMemoryAccessor's own implementations, which the overrides here would shadow.
  struct OwnCounts {
    const InMemoryAccessor &self;

    template <typename... Args>
    uint64_t ApproximateVertexCount(Args &&...args) const {
      return self.InMemoryAccessor::ApproximateVertexCount(std::forward<Args>(args)...);
    }

    template <typename... Args>
    uint64_t ApproximateEdgeCount(Args &&...args) const {
      return self.InMemoryAccessor::ApproximateEdgeCount(std::forward<Args>(args)...);
    }
  };

  // Keyed count helper: `count(main@fork) + count(own)` if `ready` holds on both, else the branch's whole count
  // (`edges` picks which). Both are generic over the accessor they are applied to.
  template <typename Ready, typename Count>
  uint64_t KeyedCount(bool edges, Ready &&ready, Count &&count) const;

  // Destroyed before the branch storage's accessor (a derived member goes before its base), so main's READ guard is
  // released first.
  HistoricalAccessor historical_;
};

}  // namespace memgraph::versioning
