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
#include <memory>
#include <optional>
#include <span>
#include <utility>
#include <variant>

#include "storage/v2/id_types.hpp"
#include "storage/v2/indices/label_property_index.hpp"
#include "storage/v2/vertex.hpp"
#include "storage/v2/vertex_accessor.hpp"
#include "storage/v2/vertices_iterable.hpp"
#include "storage/v2/view.hpp"
#include "utils/bound.hpp"
#include "versioning/branch_change_filter.hpp"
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
};

/// A per-row veto over main@fork's index scan. `Hides` tests the `branched()` hint, then this branch's probe of the
/// gid; only a row both pass reaches the virtual `HidesSlow`.
class VertexRowFilter {
 public:
  explicit VertexRowFilter(BranchChangeFilters::VertexProbe may_hide) : may_hide_(may_hide) {}

  VertexRowFilter(VertexRowFilter const &) = delete;
  VertexRowFilter &operator=(VertexRowFilter const &) = delete;
  virtual ~VertexRowFilter() = default;

  /// True if the scan must not yield `row`.
  [[nodiscard]] bool Hides(storage::VertexAccessor const &row) const {
    return row.vertex_->branched() && may_hide_.MayContain(row.vertex_->gid) && HidesSlow(row);
  }

 protected:
  virtual bool HidesSlow(storage::VertexAccessor const &row) const = 0;

 private:
  BranchChangeFilters::VertexProbe may_hide_;
};

/// main@fork's scan `base` without the rows `filter` hides. Single-pass, like `base`.
class HidingVertices {
 public:
  class Iterator {
   public:
    using difference_type = std::ptrdiff_t;
    using value_type = storage::VertexAccessor;

    value_type const &operator*() const { return *it_; }

    Iterator &operator++() {
      ++it_;
      SkipHidden();
      return *this;
    }

    bool operator==(Iterator const &other) const { return it_ == other.it_; }

   private:
    friend class HidingVertices;

    Iterator(storage::VerticesIterable::Iterator it, storage::VerticesIterable::Iterator end,
             VertexRowFilter const *filter, bool skip_first)
        : it_(std::move(it)), end_(std::move(end)), filter_(filter) {
      if (skip_first) SkipHidden();
    }

    void SkipHidden() {
      while (it_ != end_ && filter_->Hides(*it_)) ++it_;
    }

    storage::VerticesIterable::Iterator it_;
    storage::VerticesIterable::Iterator end_;
    VertexRowFilter const *filter_;
  };

  HidingVertices(storage::VerticesIterable base, std::shared_ptr<VertexRowFilter const> filter)
      : base_(std::move(base)), filter_(std::move(filter)) {}

  Iterator begin() { return Iterator(base_.begin(), base_.end(), filter_.get(), true); }

  Iterator end() { return Iterator(base_.end(), base_.end(), filter_.get(), false); }

 private:
  storage::VerticesIterable base_;
  std::shared_ptr<VertexRowFilter const> filter_;
};

/// A branch vertex scan that is not main's own stream: the branch's full scan, an index scan merged on the branch's
/// state, or main@fork's index scan without the rows the branch's veto hides. Single-pass; `ctx` must outlive it.
class VertexScan {
 public:
  using Union = BranchContext::UnionVerticesIterable;
  using Filtered = HidingVertices;

  class Iterator {
   public:
    storage::VertexAccessor operator*() const;
    Iterator &operator++();
    bool operator==(Iterator const &other) const;

   private:
    friend class VertexScan;

    // A stream steps through the scan's single `current_`; only "reached end" is comparable.
    struct Streamed {
      VertexScan *scan;
      bool done;

      bool operator==(Streamed const &other) const { return done == other.done; }
    };

    using Position = std::variant<Union::Iterator, Filtered::Iterator, Streamed>;

    template <typename It>
    static Iterator Of(It it) {
      return Iterator(Position(std::in_place_type<It>, std::move(it)));
    }

    explicit Iterator(Position position) : it_(std::move(position)) {}

    Position it_;
  };

  explicit VertexScan(Union scan) : source_(std::move(scan)) {}

  explicit VertexScan(Filtered scan) : source_(std::move(scan)) {}

  explicit VertexScan(std::unique_ptr<VertexStream> stream) : source_(std::move(stream)) {}

  Iterator begin();

  Iterator end();

 private:
  bool Advance();

  std::variant<Union, Filtered, std::unique_ptr<VertexStream>> source_;
  std::optional<storage::VertexAccessor> current_;
  bool started_{false};
};

/// Main's own scan when nothing on the branch can change it, else a branch scan.
using VertexScanResult = std::variant<storage::VerticesIterable, std::shared_ptr<VertexScan>>;

/// main at the fork merged with the branch storage.
VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view);

/// Index scans: main@fork's index merged with the branch storage's, rows rechecked on the branch's state; a full scan
/// when the index is not usable at the fork or on the branch storage.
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
