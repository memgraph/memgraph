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

#include <mutex>

#include <cstdint>
#include <map>
#include <utility>

#include "memory/db_arena_fwd.hpp"
#include "metrics/metric_handles.hpp"
#include "metrics/scoped_gauge.hpp"
#include "storage/v2/common_function_signatures.hpp"
#include "storage/v2/constraints/constraints.hpp"
#include "storage/v2/edge_accessor.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/index_arming.hpp"
#include "storage/v2/indices/edge_type_property_index.hpp"
#include "storage/v2/indices/errors.hpp"
#include "storage/v2/indices/label_property_index.hpp"
#include "storage/v2/inmemory/indices_mvcc.hpp"
#include "storage/v2/inmemory/light_edge_guard.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/vertex_accessor.hpp"
#include "utils/rw_lock.hpp"

namespace memgraph::storage {

class EdgeTypePropertyIndex {
 public:
  using AbortableInfo = EdgeTypePropertyIndexAbortableInfo;
  using AbortProcessor = EdgeTypePropertyIndexAbortProcessor;
  using ActiveIndices = EdgeTypePropertyIndexActiveIndices;

  friend struct EdgeTypePropertyIndexActiveIndices;

 private:
  struct Entry {
    PropertyValue value;
    Vertex *from_vertex;
    Vertex *to_vertex;
    Edge *edge;

    uint64_t timestamp;

    friend bool operator<(Entry const &lhs, Entry const &rhs) {
      return std::tie(lhs.value, lhs.edge, lhs.from_vertex, lhs.to_vertex, lhs.timestamp) <
             std::tie(rhs.value, rhs.edge, rhs.from_vertex, rhs.to_vertex, rhs.timestamp);
    };

    friend bool operator==(Entry const &lhs, Entry const &rhs) {
      return std::tie(lhs.value, lhs.edge, lhs.from_vertex, lhs.to_vertex, lhs.timestamp) ==
             std::tie(rhs.value, rhs.edge, rhs.from_vertex, rhs.to_vertex, rhs.timestamp);
    }

    bool operator==(const PropertyValue &rhs) const { return value == rhs; }

    auto operator<=>(const PropertyValue &rhs) const { return value <=> rhs; }
  };

 public:
  explicit EdgeTypePropertyIndex(metrics::GaugeHandle gauge = {}) : gauge_{gauge} {}

  class Iterable {
   public:
    Iterable(utils::SkipListDb<Entry>::Accessor index_accessor,
             utils::SkipListDb<Vertex>::ConstAccessor vertex_accessor, EdgePin edge_pin, EdgeTypeId edge_type,
             PropertyId property, const std::optional<utils::Bound<PropertyValue>> &lower_bound,
             const std::optional<utils::Bound<PropertyValue>> &upper_bound, View view, Storage *storage,
             Transaction *transaction, Gid max_gid);

    Iterable(utils::SkipListDb<Entry>::Accessor index_accessor,
             utils::SkipListDb<Vertex>::ConstAccessor vertex_accessor, EdgePin edge_pin, EdgeTypeId edge_type,
             PropertyId property, PropertyValueRange const &range, View view, Storage *storage,
             Transaction *transaction, Gid max_gid);

    class Iterator {
     public:
      Iterator(Iterable *self, utils::SkipListDb<Entry>::Iterator index_iterator);

      EdgeAccessor const &operator*() const { return current_accessor_; }

      bool operator==(const Iterator &other) const { return index_iterator_ == other.index_iterator_; }

      bool operator!=(const Iterator &other) const { return index_iterator_ != other.index_iterator_; }

      Iterator &operator++();

     private:
      void AdvanceUntilValid();

      Iterable *self_;
      utils::SkipListDb<Entry>::Iterator index_iterator_;
      EdgeRef current_edge_{nullptr};
      EdgeAccessor current_accessor_;
    };

    Iterator begin() {
      if (!bounds_valid_) return {this, index_accessor_.end()};
      if (lower_bound_) {
        return {this, index_accessor_.find_equal_or_greater(lower_bound_->value())};
      }
      return {this, index_accessor_.begin()};
    }

    Iterator end() { return {this, index_accessor_.end()}; }

   private:
    EdgePin pin_accessor_edge_;
    utils::SkipListDb<Vertex>::ConstAccessor pin_accessor_vertex_;
    utils::SkipListDb<Entry>::Accessor index_accessor_;
    [[maybe_unused]] EdgeTypeId edge_type_;
    [[maybe_unused]] PropertyId property_;
    std::optional<utils::Bound<PropertyValue>> lower_bound_;
    std::optional<utils::Bound<PropertyValue>> upper_bound_;
    PropertyValueRange::ValuePredicate value_predicate_;
    bool bounds_valid_{true};
    View view_;
    Storage *storage_;
    Transaction *transaction_;
    Gid max_gid_;
  };

  class ChunkedIterable {
   public:
    ChunkedIterable(utils::SkipListDb<Entry>::Accessor index_accessor,
                    utils::SkipListDb<Vertex>::ConstAccessor vertex_accessor, EdgePin edge_pin, EdgeTypeId edge_type,
                    PropertyId property, const std::optional<utils::Bound<PropertyValue>> &lower_bound,
                    const std::optional<utils::Bound<PropertyValue>> &upper_bound, View view, Storage *storage,
                    Transaction *transaction, size_t num_chunks, Gid max_gid);

    ChunkedIterable(utils::SkipListDb<Entry>::Accessor index_accessor,
                    utils::SkipListDb<Vertex>::ConstAccessor vertex_accessor, EdgePin edge_pin, EdgeTypeId edge_type,
                    PropertyId property, PropertyValueRange const &range, View view, Storage *storage,
                    Transaction *transaction, size_t num_chunks, Gid max_gid);

    class Iterator {
     public:
      Iterator(ChunkedIterable *self, utils::SkipListDb<Entry>::ChunkedIterator index_iterator)
          : self_(self),
            index_iterator_(index_iterator),
            current_edge_accessor_(EdgeRef{nullptr}, EdgeTypeId{}, nullptr, nullptr, self_->storage_,
                                   self_->transaction_) {
        AdvanceUntilValid();
      }

      EdgeAccessor const &operator*() const { return current_edge_accessor_; }

      bool operator==(const Iterator &other) const { return index_iterator_ == other.index_iterator_; }

      bool operator!=(const Iterator &other) const { return index_iterator_ != other.index_iterator_; }

      Iterator &operator++() {
        ++index_iterator_;
        AdvanceUntilValid();
        return *this;
      }

     private:
      void AdvanceUntilValid();

      ChunkedIterable *self_;
      utils::SkipListDb<Entry>::ChunkedIterator index_iterator_;
      EdgeAccessor current_edge_accessor_;
      EdgeRef current_edge_{nullptr};
    };

    class Chunk {
      Iterator begin_;
      Iterator end_;

     public:
      Chunk(ChunkedIterable *self, utils::SkipListDb<Entry>::Chunk &chunk)
          : begin_{self, chunk.begin()}, end_{self, chunk.end()} {}

      Iterator begin() { return begin_; }

      Iterator end() { return end_; }
    };

    Chunk get_chunk(size_t id) { return {this, chunks_[id]}; }

    size_t size() const { return chunks_.size(); }

   private:
    EdgePin pin_accessor_edge_;
    utils::SkipListDb<Vertex>::ConstAccessor pin_accessor_vertex_;
    utils::SkipListDb<Entry>::Accessor index_accessor_;
    [[maybe_unused]] EdgeTypeId edge_type_;
    [[maybe_unused]] PropertyId property_;
    std::optional<utils::Bound<PropertyValue>> lower_bound_;
    std::optional<utils::Bound<PropertyValue>> upper_bound_;
    PropertyValueRange::ValuePredicate value_predicate_;
    bool bounds_valid_{true};
    View view_;
    Storage *storage_;
    Transaction *transaction_;
    utils::SkipListDb<Entry>::ChunkCollection chunks_;
    Gid max_gid_;
  };

  struct IndividualIndex {
    explicit IndividualIndex() : skiplist{} {}

    ~IndividualIndex();
    void Publish(uint64_t commit_timestamp, metrics::GaugeHandle gauge);

    utils::SkipListDb<Entry> skiplist;
    IndexStatus status{};
    metrics::ScopedGauge gauge_{};
  };

  // TODO: change to map of maps as in label property index
  using IndexContainer = std::map<
      std::pair<EdgeTypeId, PropertyId>, std::shared_ptr<IndividualIndex>, std::less<std::pair<EdgeTypeId, PropertyId>>,
      memory::DbAwareAllocator<std::pair<const std::pair<EdgeTypeId, PropertyId>, std::shared_ptr<IndividualIndex>>>>;

  struct AllIndicesEntry {
    std::shared_ptr<IndividualIndex> index_;
    PropertyId property_;
    // edge type can't be changed so not needed here
  };

  /// @throw std::bad_alloc
  bool CreateIndexOnePass(EdgeTypeId edge_type, PropertyId property, utils::SkipListDb<Vertex>::Accessor vertices,
                          ActiveIndicesUpdater const &updater, ProgressCallback const &on_progress = {});

  /// Removes the index and returns the evicted IndividualIndex (nullptr if absent).
  [[nodiscard]] auto DropIndex(EdgeTypeId edge_type, PropertyId property, ActiveIndicesUpdater const &updater)
      -> std::shared_ptr<IndividualIndex>;

  /// Sweeps only the indexes whose property `arming` names, and returns how many that was.
  uint64_t RemoveObsoleteEntries(Storage *storage, uint64_t oldest_active_start_timestamp, std::stop_token token,
                                 IndexArming const &arming);

  void DropGraphClearIndices();

  auto GetActiveIndices() const -> std::shared_ptr<EdgeTypePropertyIndex::ActiveIndices>;

  auto RegisterIndex(EdgeTypeId edge_type, PropertyId property, ActiveIndicesUpdater const &updater) -> bool;
  auto PopulateIndex(EdgeTypeId edge_type, PropertyId property, utils::SkipListDb<Vertex>::Accessor vertices,
                     ActiveIndicesUpdater const &updater, ProgressCallback const &on_progress = {},
                     Transaction const *tx = nullptr, CheckCancelFunction cancel_check = neverCancel)
      -> std::expected<void, IndexPopulateError>;
  bool PublishIndex(EdgeTypeId edge_type, PropertyId property, uint64_t commit_timestamp);

  void RunGC();

 private:
  auto CleanupAllIndices() -> void;
  auto GetIndividualIndex(EdgeTypeId edge_type, PropertyId property) const -> std::shared_ptr<IndividualIndex>;

  metrics::GaugeHandle gauge_{};
  utils::Synchronized<std::shared_ptr<IndexContainer const>, utils::WritePrioritizedRWLock> index_{
      std::make_shared<IndexContainer const>()};
  utils::Synchronized<std::shared_ptr<std::vector<AllIndicesEntry> const>, utils::WritePrioritizedRWLock> all_indices_{
      std::make_shared<std::vector<AllIndicesEntry> const>()};
};

/// One transaction's view of these indexes, fixed when it started.
struct EdgeTypePropertyIndexActiveIndices {
  using AbortableInfo = EdgeTypePropertyIndexAbortableInfo;
  using AbortProcessor = EdgeTypePropertyIndexAbortProcessor;
  using AllIndicesEntry = EdgeTypePropertyIndex::AllIndicesEntry;
  using ChunkedIterable = EdgeTypePropertyIndex::ChunkedIterable;
  using Entry = EdgeTypePropertyIndex::Entry;
  using IndexContainer = EdgeTypePropertyIndex::IndexContainer;
  using IndividualIndex = EdgeTypePropertyIndex::IndividualIndex;
  using Iterable = EdgeTypePropertyIndex::Iterable;

  explicit EdgeTypePropertyIndexActiveIndices(
      std::shared_ptr<IndexContainer const> indices = std::make_shared<IndexContainer>())
      : index_container_{std::move(indices)} {}

  void UpdateOnSetProperty(Vertex *from_vertex, Vertex *to_vertex, Edge *edge, EdgeTypeId edge_type,
                           PropertyId property, PropertyValue value, uint64_t timestamp);

  uint64_t ApproximateEdgeCount(EdgeTypeId edge_type, PropertyId property) const;

  uint64_t ApproximateEdgeCount(EdgeTypeId edge_type, PropertyId property, const PropertyValue &value) const;

  /// Mean entries per distinct value; 0 for an empty or missing index.
  double AverageGroupSize(EdgeTypeId edge_type, PropertyId property) const;

  uint64_t ApproximateEdgeCount(EdgeTypeId edge_type, PropertyId property,
                                const std::optional<utils::Bound<PropertyValue>> &lower,
                                const std::optional<utils::Bound<PropertyValue>> &upper) const;

  bool IndexReady(EdgeTypeId edge_type, PropertyId property) const;

  bool IndexExists(EdgeTypeId edge_type, PropertyId property) const;

  auto ListIndices(uint64_t start_timestamp) const -> std::vector<std::pair<EdgeTypeId, PropertyId>>;

  Iterable Edges(EdgeTypeId edge_type, PropertyId property, utils::SkipListDb<Vertex>::ConstAccessor vertex_accessor,
                 const std::optional<utils::Bound<PropertyValue>> &lower_bound,
                 const std::optional<utils::Bound<PropertyValue>> &upper_bound, View view, Storage *storage,
                 Transaction *transaction);

  Iterable Edges(EdgeTypeId edge_type, PropertyId property, utils::SkipListDb<Vertex>::ConstAccessor vertex_accessor,
                 PropertyValueRange const &range, View view, Storage *storage, Transaction *transaction);

  ChunkedIterable ChunkedEdges(EdgeTypeId edge_type, PropertyId property,
                               utils::SkipListDb<Vertex>::ConstAccessor vertex_accessor,
                               const std::optional<utils::Bound<PropertyValue>> &lower_bound,
                               const std::optional<utils::Bound<PropertyValue>> &upper_bound, View view,
                               Storage *storage, Transaction *transaction, size_t num_chunks);

  ChunkedIterable ChunkedEdges(EdgeTypeId edge_type, PropertyId property,
                               utils::SkipListDb<Vertex>::ConstAccessor vertex_accessor,
                               PropertyValueRange const &range, View view, Storage *storage, Transaction *transaction,
                               size_t num_chunks);

  void AbortEntries(std::pair<EdgeTypeId, PropertyId> edge_type_property,
                    std::span<std::tuple<Vertex *const, Vertex *const, Edge *const, PropertyValue> const> edges,
                    uint64_t exact_start_timestamp);
  auto GetAbortProcessor() const -> AbortProcessor;
  void AbortEntries(AbortableInfo const &info, uint64_t start_timestamp);

 private:
  std::shared_ptr<IndexContainer const> index_container_;
  // Built from index_container_, which never changes here, so concurrent aborts share one build.
  mutable std::once_flag indexed_built_;
  mutable EdgeTypePropertyIndexed indexed_;
};

}  // namespace memgraph::storage
