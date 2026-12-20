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

#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "storage/v2/id_types.hpp"
#include "storage/v2/indices/label_property_index.hpp"
#include "storage/v2/vertex.hpp"
#include "storage/v2/vertex_accessor.hpp"
#include "storage/v2/vertices_iterable.hpp"
#include "storage/v2/view.hpp"
#include "utils/bound.hpp"
#include "versioning/branch_engine.hpp"

namespace memgraph::versioning {

/// The vertices of a branch index scan, pulled one at a time in scan order. The stream owns the storage scans it reads.
class VertexStream {
 public:
  VertexStream() = default;
  VertexStream(VertexStream const &) = delete;
  VertexStream &operator=(VertexStream const &) = delete;
  virtual ~VertexStream() = default;

  /// Writes the next vertex into `slot` and returns true, or returns false at the end.
  virtual bool Next(std::optional<storage::VertexAccessor> &slot) = 0;

 protected:
  // Inline path a stream may publish: while `open`, the next row is the base iterator's next unless it is branched or
  // (`core` set) the branch's index epoch left `epoch`. `yielded` tells the stream to catch up at its next call.
  struct BaseLane {
    storage::VerticesIterable::Iterator *it{nullptr};
    storage::VerticesIterable::Iterator *end{nullptr};
    BranchCore const *core{nullptr};
    uint64_t epoch{0};
    bool open{false};
    bool yielded{false};
  };

  BaseLane lane_;

 private:
  friend class VertexScan;
};

/// A branch vertex scan: a full or index scan merged on the branch's state. Single-pass; `ctx` must
/// outlive it. The scan owns the cursor, so its iterators are handles onto it: copies share the position.
class VertexScan {
 public:
  class Iterator {
   public:
    storage::VertexAccessor operator*() const { return *scan_->current_; }

    Iterator &operator++() {
      scan_->Advance();
      return *this;
    }

    // Only "reached end" is comparable. It is read off the shared cursor, so every copy agrees once the scan is
    // exhausted; advancing or dereferencing a handle at the end is invalid.
    bool operator==(Iterator const &other) const { return AtEnd() == other.AtEnd(); }

   private:
    friend class VertexScan;

    Iterator(VertexScan *scan, bool end) : scan_(scan), end_(end) {}

    bool AtEnd() const { return end_ || !scan_->current_; }

    VertexScan *scan_;
    bool end_;
  };

  explicit VertexScan(std::unique_ptr<VertexStream> stream) : stream_(std::move(stream)) {}

  Iterator begin();

  Iterator end() { return Iterator(this, true); }

 private:
  bool Advance() {
    bool const more = StepLane() || stream_->Next(current_);
    if (!more) current_.reset();
    return more;
  }

  // The stream's base-only rows, without the virtual call: see VertexStream::BaseLane. Every branched row leaves the
  // lane for `Next`, even one the change filter would prove unchanged.
  bool StepLane() {
    auto &lane = stream_->lane_;
    if (!lane.open || *lane.it == *lane.end) return false;
    if (lane.core != nullptr && lane.core->vertex_index_epoch() != lane.epoch) return false;
    auto const &raw = **lane.it;
    if (raw.vertex_->branched()) return false;
    current_ = raw;
    ++*lane.it;
    lane.yielded = true;
    return true;
  }

  std::unique_ptr<VertexStream> stream_;
  std::optional<storage::VertexAccessor> current_;
  bool started_{false};
};

/// What a query iterable holds for a branch scan. Like main's iterable, each begin() starts a fresh pass: the first
/// begin() takes the scan opened with the iterable, later ones open a new scan with `open`. Earlier scans are kept, as
/// iterators from them are handles onto them.
class ReopenableScan {
 public:
  using Open = std::function<std::shared_ptr<VertexScan>()>;

  ReopenableScan(std::shared_ptr<VertexScan> first, Open open) : open_(std::move(open)) {
    scans_.push_back(std::move(first));
  }

  /// Opens the first scan now, so errors surface when the iterable is built rather than at its first begin().
  static std::shared_ptr<ReopenableScan> Make(Open open) {
    auto first = open();
    return std::make_shared<ReopenableScan>(std::move(first), std::move(open));
  }

  VertexScan::Iterator begin() {
    if (begun_) scans_.push_back(open_());
    begun_ = true;
    return scans_.back()->begin();
  }

  VertexScan::Iterator end() { return scans_.back()->end(); }

 private:
  Open open_;
  std::vector<std::shared_ptr<VertexScan>> scans_;
  bool begun_{false};
};

using VertexScanResult = std::shared_ptr<VertexScan>;

/// main at the fork merged with the branch storage.
VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view);

/// Index scans: main@fork's index merged with the branch storage's; a full scan if the index is not usable at the fork
/// or on the branch. A row is yielded only if, when the scan steps onto it, it matches for the transaction's current
/// command under its queued key; rows changing after the scan opened may be missed or repeated, as on main. The full
/// scan fixes its candidates when it opens, so a row that starts matching later is not yielded. Copies of an iterator
/// share one cursor.
VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view, storage::LabelId label);

VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view, storage::LabelId label,
                                    std::span<storage::PropertyPath const> properties,
                                    std::span<storage::PropertyValueRange const> property_ranges,
                                    storage::IndexOrder order);

VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view, storage::PropertyId property);

VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view, storage::PropertyId property,
                                    std::optional<utils::Bound<storage::PropertyValue>> const &lower,
                                    std::optional<utils::Bound<storage::PropertyValue>> const &upper);

VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view, storage::PropertyId property,
                                    storage::PropertyValueRange const &range);

}  // namespace memgraph::versioning
