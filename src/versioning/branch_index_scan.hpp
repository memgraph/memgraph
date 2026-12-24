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

#include <algorithm>
#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include <boost/container/small_vector.hpp>

#include "storage/v2/edge_accessor.hpp"
#include "storage/v2/edges_iterable.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/indices/label_property_index.hpp"
#include "storage/v2/storage.hpp"
#include "storage/v2/value_field.hpp"
#include "storage/v2/vertex.hpp"
#include "storage/v2/vertex_accessor.hpp"
#include "storage/v2/vertices_iterable.hpp"
#include "storage/v2/view.hpp"
#include "utils/bound.hpp"
#include "utils/logging.hpp"
#include "versioning/branch_change_filter.hpp"
#include "versioning/branch_engine.hpp"
#include "versioning/edge_overlay_index.hpp"

namespace memgraph::versioning {

template <typename Row>
class RowScan;

/// What differs between the rows of a branch index scan, vertices and edges.
template <typename Row>
struct RowTraits;

/// Whether a branch may have changed a base row's match or key: false is exact, true is not. The caller has tested
/// `RowTraits<Row>::MaybeBranched(raw)` first. Held by value, so the lane's per-row test inlines.
struct VertexChangeProbe {
  // Whether the branch may have deleted base vertex `raw`, changed its labels (if a label is in the key, and the
  // branch ever changed that label) or written a key property.
  bool operator()(storage::VertexAccessor const &raw) const;

  BranchChangeFilters const *filters;
  std::optional<storage::LabelId> key_label;
  boost::container::small_vector<storage::PropertyId, 4> key_properties;
};

/// A base edge is deleted by its own overlay's deleted flag (deleting a vertex deletes its edges first), so having an
/// overlay decides.
struct EdgeChangeProbe {
  bool operator()(storage::EdgeAccessor const &raw) const;

  EdgeOverlayIndex const *overlays;
};

template <>
struct RowTraits<storage::VertexAccessor> {
  using Iterable = storage::VerticesIterable;
  using Probe = VertexChangeProbe;

  // A clear branched bit proves the branch never wrote the row.
  static bool MaybeBranched(storage::VertexAccessor const &raw) { return raw.vertex_->branched(); }

  static uint64_t IndexEpoch(BranchCore const &core) { return core.vertex_index_epoch(); }
};

template <>
struct RowTraits<storage::EdgeAccessor> {
  using Iterable = storage::EdgesIterable;
  using Probe = EdgeChangeProbe;

  // The bit exists only with properties_on_edges; without it every edge may have an overlay.
  static bool MaybeBranched(storage::EdgeAccessor const &raw) {
    return raw.MaybeBranchedHint() || !raw.storage_->config_.salient.items.properties_on_edges;
  }

  static uint64_t IndexEpoch(BranchCore const &core) { return core.edge_index_epoch(); }
};

inline bool VertexChangeProbe::operator()(storage::VertexAccessor const &raw) const {
  DMG_ASSERT(RowTraits<storage::VertexAccessor>::MaybeBranched(raw), "probe asked about a never-branched row");
  auto const gid = raw.Gid();
  return filters->MayHaveVertexDeleted(gid) ||
         (key_label && filters->MayHaveLabelTouched(*key_label) && filters->MayHaveLabelChange(gid)) ||
         std::ranges::any_of(key_properties, [&](auto key) { return filters->MayHavePropertyFieldChange(gid, key); });
}

inline bool EdgeChangeProbe::operator()(storage::EdgeAccessor const &raw) const {
  DMG_ASSERT(RowTraits<storage::EdgeAccessor>::MaybeBranched(raw), "probe asked about a never-branched row");
  return overlays->Find(raw.Gid()) != nullptr;
}

/// The rows of a branch index scan, pulled one at a time in scan order. The stream owns the storage scans it reads.
template <typename Row>
class RowStream {
 public:
  RowStream() = default;
  RowStream(RowStream const &) = delete;
  RowStream &operator=(RowStream const &) = delete;
  virtual ~RowStream() = default;

  /// Writes the next row into `slot` and returns true, or returns false at the end.
  virtual bool Next(std::optional<Row> &slot) = 0;

 protected:
  using BaseIterator = typename RowTraits<Row>::Iterable::Iterator;

  // Inline path a stream may publish: while `open`, the next row is the base iterator's next unless it is branched and
  // this branch may have changed it (`probe`) or (`core` set) the branch's index
  // epoch left `epoch`. `yielded` tells the stream to catch up at its next call.
  struct BaseLane {
    BaseIterator *it{nullptr};
    BaseIterator *end{nullptr};
    BranchCore const *core{nullptr};
    typename RowTraits<Row>::Probe const *probe{nullptr};
    uint64_t epoch{0};
    bool open{false};
    bool yielded{false};
  };

  BaseLane lane_;

 private:
  friend class RowScan<Row>;
};

/// A branch scan: a full or index scan merged on the branch's state. Single-pass; `ctx` must
/// outlive it. The scan owns the cursor, so its iterators are handles onto it: copies share the position.
template <typename Row>
class RowScan {
 public:
  class Iterator {
   public:
    Row operator*() const { return *scan_->current_; }

    Iterator &operator++() {
      scan_->Advance();
      return *this;
    }

    // Only "reached end" is comparable. It is read off the shared cursor, so every copy agrees once the scan is
    // exhausted; advancing or dereferencing a handle at the end is invalid.
    bool operator==(Iterator const &other) const { return AtEnd() == other.AtEnd(); }

   private:
    friend class RowScan;

    Iterator(RowScan *scan, bool end) : scan_(scan), end_(end) {}

    bool AtEnd() const { return end_ || !scan_->current_; }

    RowScan *scan_;
    bool end_;
  };

  explicit RowScan(std::unique_ptr<RowStream<Row>> stream) : stream_(std::move(stream)) {}

  Iterator begin() {
    if (!started_) {
      started_ = true;
      Advance();
    }
    return Iterator(this, false);
  }

  Iterator end() { return Iterator(this, true); }

 private:
  bool Advance() {
    bool const more = StepLane() || stream_->Next(current_);
    if (!more) current_.reset();
    return more;
  }

  // The stream's base-only rows, without the virtual call: see RowStream::BaseLane. The branched bit is shared by all
  // branches, so a branched row leaves the lane for `Next` only if the change filter does not prove this branch never
  // wrote it.
  bool StepLane() {
    auto &lane = stream_->lane_;
    if (!lane.open || *lane.it == *lane.end) return false;
    if (lane.core != nullptr && RowTraits<Row>::IndexEpoch(*lane.core) != lane.epoch) return false;
    auto const &raw = **lane.it;
    if (RowTraits<Row>::MaybeBranched(raw) && (*lane.probe)(raw)) return false;
    current_ = raw;
    ++*lane.it;
    lane.yielded = true;
    return true;
  }

  std::unique_ptr<RowStream<Row>> stream_;
  std::optional<Row> current_;
  bool started_{false};
};

using VertexScan = RowScan<storage::VertexAccessor>;
using EdgeScan = RowScan<storage::EdgeAccessor>;

template <typename Row, typename F>
class ReopenableScanOf;

/// What a query iterable holds for a branch scan. Like main's iterable, each begin() starts a fresh pass: the first
/// begin() takes the scan opened with the iterable, later ones open a new scan. Earlier scans are kept, as iterators
/// from them are handles onto them. The first scan is held inline; `later_` stays empty unless begin() is called again.
template <typename Row>
class ReopenableScan {
 public:
  ReopenableScan(ReopenableScan const &) = delete;
  ReopenableScan &operator=(ReopenableScan const &) = delete;
  virtual ~ReopenableScan() = default;

  /// Opens the first scan now, so errors surface when the iterable is built rather than at its first begin().
  /// `open` returns a RowScan<Row> by value and is kept in the same allocation as the scans.
  template <typename F>
  static std::shared_ptr<ReopenableScan> Make(F open) {
    auto scan = std::make_shared<ReopenableScanOf<Row, F>>(std::move(open));
    scan->Start();
    return scan;
  }

  typename RowScan<Row>::Iterator begin() {
    if (begun_) later_.push_back(std::make_unique<RowScan<Row>>(Open()));
    begun_ = true;
    return Current().begin();
  }

  typename RowScan<Row>::Iterator end() { return Current().end(); }

 protected:
  ReopenableScan() = default;

 private:
  virtual RowScan<Row> Open() const = 0;

  void Start() { first_.emplace(Open()); }

  RowScan<Row> &Current() { return later_.empty() ? *first_ : *later_.back(); }

  std::optional<RowScan<Row>> first_;
  std::vector<std::unique_ptr<RowScan<Row>>> later_;  // not by value: an earlier scan's iterators must stay valid
  bool begun_{false};
};

/// The closure sits in a base declared before ReopenableScan, so the scans, which may point into it, are destroyed
/// before it: bases are destroyed in reverse declaration order. Keep the order.
template <typename F>
struct ClosureHolder {
  explicit ClosureHolder(F f) : open_(std::move(f)) {}

  F open_;
};

template <typename Row, typename F>
class ReopenableScanOf final : private ClosureHolder<F>, public ReopenableScan<Row> {
 public:
  explicit ReopenableScanOf(F f) : ClosureHolder<F>(std::move(f)) {}

 private:
  RowScan<Row> Open() const override { return this->open_(); }
};

using VertexScanResult = VertexScan;
using EdgeScanResult = EdgeScan;

/// main at the fork merged with the branch storage.
VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view);

/// Index scans: main@fork's index merged with the branch storage's; a full scan if the index is not usable at the fork
/// or on the branch. A row is yielded only if, when the scan steps onto it, it matches for the transaction's current
/// command under its queued key; rows changing after the scan opened may be missed or repeated, as on main. The full
/// scan fixes its candidates when it opens, so a row that starts matching later is not yielded. Copies of an iterator
/// share one cursor.
VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view, storage::LabelId label);

/// What a label+property lookup reads, built once per lookup: the plan's paths and the evaluated ranges do not outlive
/// the call, the scans do. Every hook of a scan points at it, so the scans must not outlive it.
struct LookupKey {
  BranchContext *ctx;
  storage::View view;
  storage::LabelId label;
  storage::IndexOrder order;
  std::vector<storage::PropertyPath> properties;
  std::vector<std::optional<storage::ValueField>> fields;  // per path, as ReadKeyWith needs
  std::vector<storage::PropertyValueRange> ranges;         // normalised, for the in-range check
  std::vector<storage::PropertyValueRange> open_ranges;    // as given, for re-opening the branch side
  std::vector<storage::PropertyId> key_properties;         // root property of each path
};

/// A label+property lookup as the `open` of a ReopenableScan, which keeps it at a stable address: it owns the lookup's
/// key, and every scan it opens reads it.
class BranchLookup {
 public:
  explicit BranchLookup(LookupKey key) : key_(std::move(key)) {}

  VertexScan operator()() const;

 private:
  LookupKey key_;
};

/// The key is built here once, from the arguments (copied; they need not outlive the call).
BranchLookup OpenBranchLookup(BranchContext &ctx, storage::View view, storage::LabelId label,
                              std::span<storage::PropertyPath const> properties,
                              std::span<storage::PropertyValueRange const> ranges, storage::IndexOrder order);

VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view, storage::PropertyId property);

VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view, storage::PropertyId property,
                                    std::optional<utils::Bound<storage::PropertyValue>> const &lower,
                                    std::optional<utils::Bound<storage::PropertyValue>> const &upper);

VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view, storage::PropertyId property,
                                    storage::PropertyValueRange const &range);

/// Edge index scans, with the semantics of the vertex ones: edge-type, edge-type+property and global edge-property.
EdgeScanResult ScanBranchEdges(BranchContext &ctx, storage::View view, storage::EdgeTypeId edge_type);

EdgeScanResult ScanBranchEdges(BranchContext &ctx, storage::View view, storage::EdgeTypeId edge_type,
                               storage::PropertyId property, storage::PropertyValueRange const &range);

EdgeScanResult ScanBranchEdges(BranchContext &ctx, storage::View view, storage::PropertyId property,
                               storage::PropertyValueRange const &range);

}  // namespace memgraph::versioning
