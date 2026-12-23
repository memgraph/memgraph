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
#include "storage/v2/edge_accessor.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/index_arming.hpp"
#include "storage/v2/indices/edge_property_index.hpp"
#include "storage/v2/indices/errors.hpp"
#include "storage/v2/indices/label_property_index.hpp"
#include "storage/v2/inmemory/indices_mvcc.hpp"
#include "storage/v2/inmemory/light_edge_guard.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/vertex_accessor.hpp"
#include "utils/rw_lock.hpp"
#include "utils/skip_list.hpp"

namespace memgraph::storage {

class EdgePropertyIndex {
 public:
  using AbortableInfo = EdgePropertyIndexAbortableInfo;
  using AbortProcessor = EdgePropertyIndexAbortProcessor;
  using ActiveIndices = EdgePropertyIndexActiveIndices;

  friend struct EdgePropertyIndexActiveIndices;

 private:
  struct Entry {
    PropertyValue value;
    Vertex *from_vertex;
    Vertex *to_vertex;
    Edge *edge;
    EdgeTypeId edge_type;

    uint64_t timestamp;

    friend bool operator<(Entry const &lhs, Entry const &rhs) {
      return std::tie(lhs.value, lhs.edge, lhs.from_vertex, lhs.to_vertex, lhs.edge_type, lhs.timestamp) <
             std::tie(rhs.value, rhs.edge, rhs.from_vertex, rhs.to_vertex, rhs.edge_type, rhs.timestamp);
    };

    friend bool operator==(Entry const &lhs, Entry const &rhs) {
      return std::tie(lhs.value, lhs.edge, lhs.from_vertex, lhs.to_vertex, lhs.edge_type, lhs.timestamp) ==
             std::tie(rhs.value, rhs.edge, rhs.from_vertex, rhs.to_vertex, rhs.edge_type, rhs.timestamp);
    }

    bool operator==(const PropertyValue &rhs) const { return value == rhs; }

    auto operator<=>(const PropertyValue &rhs) const { return value <=> rhs; }
  };

 public:
  explicit EdgePropertyIndex(metrics::GaugeHandle gauge = {}) : gauge_{gauge} {}

  struct IndividualIndex {
    explicit IndividualIndex() : skip_list_{} {}

    ~IndividualIndex();
    void Publish(uint64_t commit_timestamp, metrics::GaugeHandle gauge);

    utils::SkipListDb<Entry> skip_list_;
    IndexStatus status_{};
    metrics::ScopedGauge gauge_{};
  };

  struct IndicesContainer {
    IndicesContainer(IndicesContainer const &other) : indices_(other.indices_) {}

    IndicesContainer(IndicesContainer &&) = default;
    IndicesContainer &operator=(IndicesContainer const &) = default;
    IndicesContainer &operator=(IndicesContainer &&) = default;
    IndicesContainer() = default;
    ~IndicesContainer() = default;

    std::map<PropertyId, std::shared_ptr<IndividualIndex>, std::less<PropertyId>,
             memory::DbAwareAllocator<std::pair<const PropertyId, std::shared_ptr<IndividualIndex>>>>
        indices_;
  };

  class Iterable {
   public:
    Iterable(utils::SkipListDb<Entry>::Accessor index_accessor,
             utils::SkipListDb<Vertex>::ConstAccessor vertex_accessor, EdgePin edge_pin, PropertyId property,
             const std::optional<utils::Bound<PropertyValue>> &lower_bound,
             const std::optional<utils::Bound<PropertyValue>> &upper_bound, View view, Storage *storage,
             Transaction *transaction, Gid max_gid);

    Iterable(utils::SkipListDb<Entry>::Accessor index_accessor,
             utils::SkipListDb<Vertex>::ConstAccessor vertex_accessor, EdgePin edge_pin, PropertyId property,
             PropertyValueRange const &range, View view, Storage *storage, Transaction *transaction, Gid max_gid);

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
                    utils::SkipListDb<Vertex>::ConstAccessor vertex_accessor, EdgePin edge_pin, PropertyId property,
                    const std::optional<utils::Bound<PropertyValue>> &lower_bound,
                    const std::optional<utils::Bound<PropertyValue>> &upper_bound, View view, Storage *storage,
                    Transaction *transaction, size_t num_chunks, Gid max_gid);

    ChunkedIterable(utils::SkipListDb<Entry>::Accessor index_accessor,
                    utils::SkipListDb<Vertex>::ConstAccessor vertex_accessor, EdgePin edge_pin, PropertyId property,
                    PropertyValueRange const &range, View view, Storage *storage, Transaction *transaction,
                    size_t num_chunks, Gid max_gid);

    class Iterator {
     public:
      Iterator(ChunkedIterable *self, utils::SkipListDb<Entry>::ChunkedIterator index_iterator)
          : self_(self),
            index_iterator_(index_iterator),
            current_edge_accessor_(EdgeRef{nullptr}, EdgeTypeId{}, nullptr, nullptr, self_->storage_,
                                   self_->transaction_),
            current_edge_(nullptr) {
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
    [[maybe_unused]] PropertyId property_;
    std::optional<utils::Bound<PropertyValue>> lower_bound_;
    std::optional<utils::Bound<PropertyValue>> upper_bound_;
    PropertyValueRange::ValuePredicate value_predicate_;
    [[maybe_unused]] bool bounds_valid_{true};
    View view_;
    Storage *storage_;
    Transaction *transaction_;
    utils::SkipListDb<Entry>::ChunkCollection chunks_;
    Gid max_gid_;
  };

  EdgePropertyIndex() = default;

  /// @throw std::bad_alloc
  bool CreateIndexOnePass(PropertyId property, utils::SkipListDb<Vertex>::Accessor vertices,
                          ActiveIndicesUpdater const &updater, ProgressCallback const &on_progress = {});

  bool RegisterIndex(PropertyId property, ActiveIndicesUpdater const &updater);
  auto PopulateIndex(PropertyId property, utils::SkipListDb<Vertex>::Accessor vertices,
                     ActiveIndicesUpdater const &updater, ProgressCallback const &on_progress = {},
                     Transaction const *tx = nullptr, CheckCancelFunction cancel_check = neverCancel)
      -> std::expected<void, IndexPopulateError>;
  bool PublishIndex(PropertyId property, uint64_t commit_timestamp);

  /// Removes the index and returns the evicted IndividualIndex (nullptr if absent).
  [[nodiscard]] auto DropIndex(PropertyId property, ActiveIndicesUpdater const &updater)
      -> std::shared_ptr<IndividualIndex>;

  /// Sweeps only the indexes whose property `arming` names, and returns how many that was.
  uint64_t RemoveObsoleteEntries(Storage *storage, uint64_t oldest_active_start_timestamp, std::stop_token token,
                                 IndexArming const &arming);

  void DropGraphClearIndices();

  void RunGC();

  auto GetActiveIndices() const -> std::shared_ptr<EdgePropertyIndex::ActiveIndices>;

 private:
  auto GetIndividualIndex(PropertyId property) const -> std::shared_ptr<IndividualIndex>;

  void CleanupAllIndices();

  metrics::GaugeHandle gauge_{};

  utils::Synchronized<std::shared_ptr<IndicesContainer const>, utils::WritePrioritizedRWLock> index_{
      std::make_shared<IndicesContainer const>()};

  // For correct GC we need a copy of all indexes, even if dropped, this is so we can ensure dangling ptr are removed
  // even for dropped indices
  using AllIndicesEntry = std::pair<PropertyId, std::shared_ptr<IndividualIndex>>;
  utils::Synchronized<std::shared_ptr<std::vector<AllIndicesEntry> const>, utils::WritePrioritizedRWLock> all_indices_{
      std::make_shared<std::vector<AllIndicesEntry> const>()};
};

/// One transaction's view of these indexes, fixed when it started.
struct EdgePropertyIndexActiveIndices {
  using AbortableInfo = EdgePropertyIndexAbortableInfo;
  using AbortProcessor = EdgePropertyIndexAbortProcessor;
  using AllIndicesEntry = EdgePropertyIndex::AllIndicesEntry;
  using ChunkedIterable = EdgePropertyIndex::ChunkedIterable;
  using Entry = EdgePropertyIndex::Entry;
  using IndicesContainer = EdgePropertyIndex::IndicesContainer;
  using IndividualIndex = EdgePropertyIndex::IndividualIndex;
  using Iterable = EdgePropertyIndex::Iterable;

  explicit EdgePropertyIndexActiveIndices(
      std::shared_ptr<IndicesContainer const> indices = std::make_shared<IndicesContainer>())
      : index_container_{std::move(indices)} {}

  void UpdateOnSetProperty(Vertex *from_vertex, Vertex *to_vertex, Edge *edge, EdgeTypeId edge_type,
                           PropertyId property, PropertyValue value, uint64_t timestamp);

  uint64_t ApproximateEdgeCount(PropertyId property) const;

  uint64_t ApproximateEdgeCount(PropertyId property, const PropertyValue &value) const;

  /// Mean entries per distinct value; 0 for an empty or missing index.
  double AverageGroupSize(PropertyId property) const;

  uint64_t ApproximateEdgeCount(PropertyId property, const std::optional<utils::Bound<PropertyValue>> &lower,
                                const std::optional<utils::Bound<PropertyValue>> &upper) const;

  bool IndexExists(PropertyId property) const;

  bool IndexReady(PropertyId property) const;

  std::vector<PropertyId> ListIndices(uint64_t start_timestamp) const;

  Iterable Edges(PropertyId property, utils::SkipListDb<Vertex>::ConstAccessor vertex_accessor,
                 const std::optional<utils::Bound<PropertyValue>> &lower_bound,
                 const std::optional<utils::Bound<PropertyValue>> &upper_bound, View view, Storage *storage,
                 Transaction *transaction);

  Iterable Edges(PropertyId property, utils::SkipListDb<Vertex>::ConstAccessor vertex_accessor,
                 PropertyValueRange const &range, View view, Storage *storage, Transaction *transaction);

  ChunkedIterable ChunkedEdges(PropertyId property, utils::SkipListDb<Vertex>::ConstAccessor vertex_accessor,
                               const std::optional<utils::Bound<PropertyValue>> &lower_bound,
                               const std::optional<utils::Bound<PropertyValue>> &upper_bound, View view,
                               Storage *storage, Transaction *transaction, size_t num_chunks);

  ChunkedIterable ChunkedEdges(PropertyId property, utils::SkipListDb<Vertex>::ConstAccessor vertex_accessor,
                               PropertyValueRange const &range, View view, Storage *storage, Transaction *transaction,
                               size_t num_chunks);

  auto GetAbortProcessor() const -> AbortProcessor;
  void AbortEntries(AbortableInfo const &info, uint64_t start_timestamp);

 private:
  std::shared_ptr<IndicesContainer const> index_container_;
  // Built from index_container_, which never changes here, so concurrent aborts share one build.
  mutable std::once_flag indexed_built_;
  mutable std::vector<PropertyId> indexed_;
};

}  // namespace memgraph::storage
