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

#include "storage/v2/edge_accessor.hpp"
#include "storage/v2/filtered_vertices_iterable.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/indices/label_property_index.hpp"
#include "storage/v2/vertex_accessor.hpp"
#include "storage/v2/vertices_iterable.hpp"
#include "storage/v2/view.hpp"
#include "utils/bound.hpp"
#include "versioning/branch_engine.hpp"

namespace memgraph::versioning {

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
};

using VertexStream = RowStream<storage::VertexAccessor>;
using EdgeStream = RowStream<storage::EdgeAccessor>;

/// A single-pass scan over a RowStream. Iterators step through the scan's one `current_`; only "reached end" is
/// comparable.
template <typename Row>
class StreamScan {
 public:
  class Iterator {
   public:
    Row operator*() const { return *scan_->current_; }

    Iterator &operator++() {
      done_ = !scan_->Advance();
      return *this;
    }

    bool operator==(Iterator const &other) const { return done_ == other.done_; }

   private:
    friend class StreamScan;

    Iterator(StreamScan *scan, bool done) : scan_(scan), done_(done) {}

    StreamScan *scan_;
    bool done_;
  };

  explicit StreamScan(std::unique_ptr<RowStream<Row>> stream) : stream_(std::move(stream)) {}

  Iterator begin() {
    if (!started_) {
      started_ = true;
      Advance();
    }
    return {this, !current_};
  }

  Iterator end() { return {this, true}; }

 private:
  bool Advance() {
    if (stream_->Next(current_)) return true;
    current_.reset();
    return false;
  }

  std::unique_ptr<RowStream<Row>> stream_;
  std::optional<Row> current_;
  bool started_{false};
};

/// A branch vertex scan that is not main's own stream: the branch's full scan, an index scan merged on the branch's
/// state, or main@fork's index scan with the branch's row veto inside it. Single-pass; `ctx` must outlive it.
class VertexScan {
 public:
  using Union = BranchContext::UnionVerticesIterable;
  using Filtered = storage::FilteredVerticesIterable;
  using Streamed = StreamScan<storage::VertexAccessor>;

  class Iterator {
   public:
    storage::VertexAccessor operator*() const;
    Iterator &operator++();
    bool operator==(Iterator const &other) const;

   private:
    friend class VertexScan;

    using Position = std::variant<Union::Iterator, Filtered::Iterator, Streamed::Iterator>;

    template <typename It>
    static Iterator Of(It it) {
      return Iterator(Position(std::in_place_type<It>, std::move(it)));
    }

    explicit Iterator(Position position) : it_(std::move(position)) {}

    Position it_;
  };

  explicit VertexScan(Union scan) : source_(std::move(scan)) {}

  explicit VertexScan(Filtered scan) : source_(std::move(scan)) {}

  explicit VertexScan(std::unique_ptr<VertexStream> stream) : source_(Streamed(std::move(stream))) {}

  Iterator begin();

  Iterator end();

 private:
  std::variant<Union, Filtered, Streamed> source_;
};

/// A branch edge index scan. Single-pass; `ctx` must outlive it.
class EdgeScan final : public StreamScan<storage::EdgeAccessor> {
 public:
  using StreamScan::StreamScan;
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

/// Edge index scans: main@fork's index merged with the branch storage's (native edges, and base edges the branch wrote
/// a property on), rows rechecked on the branch's state; a full scan when the index is not usable at the fork or on the
/// branch storage. Property scans come back ascending by value, the edge-type scan unsorted.
std::shared_ptr<EdgeScan> ScanBranchEdges(BranchContext &ctx, storage::View view, storage::EdgeTypeId edge_type);

std::shared_ptr<EdgeScan> ScanBranchEdges(BranchContext &ctx, storage::View view, storage::EdgeTypeId edge_type,
                                          storage::PropertyId property, storage::PropertyValueRange const &range);

std::shared_ptr<EdgeScan> ScanBranchEdges(BranchContext &ctx, storage::View view, storage::PropertyId property,
                                          storage::PropertyValueRange const &range);

}  // namespace memgraph::versioning
