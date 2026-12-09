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

#include "storage/v2/inmemory/label_index.hpp"

#include <algorithm>

#include "storage/v2/interesting_ids.hpp"

#include "metrics/prometheus_metrics.hpp"
#include "storage/v2/indices/active_indices_updater.hpp"
#include "storage/v2/indices/indices_utils.hpp"
#include "storage/v2/inmemory/all_indices_cleanup.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/vertex_info_helpers.hpp"
#include "utils/counter.hpp"

namespace {
// `Filtered` is the branch scan's instantiation: the same loop plus one veto per branched row. The default is the loop
// main always ran, with no branch-related instruction in it.
template <bool Filtered = false, typename Filter = void>
void AdvanceUntilValid_(auto &index_iterator, const auto &end, auto *&current_vertex,
                        memgraph::storage::VertexAccessor &current_vertex_accessor, auto *storage, auto *transaction,
                        auto view, auto label, memgraph::storage::Gid max_gid,
                        [[maybe_unused]] Filter const *filter = nullptr) {
  for (; index_iterator != end; ++index_iterator) {
    if (index_iterator->vertex == current_vertex) {
      continue;
    }

    if (index_iterator->vertex->gid >= max_gid) {
      continue;
    }

    if (!CanSeeEntityWithTimestamp(index_iterator->timestamp, transaction, view)) {
      continue;
    }

    auto accessor = memgraph::storage::VertexAccessor{index_iterator->vertex, storage, transaction};
    auto res = accessor.HasLabel(label, view);
    if (res.has_value() and res.value()) {
#ifdef MG_ENTERPRISE
      if constexpr (Filtered) {
        if (accessor.vertex_->branched() && filter->Hides(accessor.vertex_->gid, accessor)) [[unlikely]]
          continue;
      }
#endif
      current_vertex = accessor.vertex_;
      current_vertex_accessor = accessor;
      break;
    }
  }
}
}  // namespace

namespace memgraph::storage {

bool InMemoryLabelIndex::RegisterIndex(LabelId label, ActiveIndicesUpdater const &updater) {
  return index_.WithLock([&](std::shared_ptr<const IndexContainer> &index) {
    if (index->find(label) != index->cend()) return false;
    auto new_index = std::make_shared<IndexContainer>(*index);
    auto [new_it, _] = new_index->try_emplace(label, std::make_shared<IndividualIndex>());

    {
      const utils::MemoryTracker::OutOfMemoryExceptionBlocker oom_blocker;
      all_indices_.WithLock([&](auto &all_indices) {
        auto new_all_indices = *all_indices;
        // NOLINTNEXTLINE(clang-analyzer-core.CallAndMessage)
        new_all_indices.emplace_back(new_it->second, label);
        all_indices = std::make_shared<std::vector<AllIndicesEntry>>(std::move(new_all_indices));
      });
    }

    index = std::move(new_index);
    updater(std::make_shared<ActiveIndices>(index));
    return true;
  });
}

auto InMemoryLabelIndex::GetIndividualIndex(LabelId label) const -> std::shared_ptr<IndividualIndex> {
  return index_.WithReadLock(
      [&](std::shared_ptr<IndexContainer const> const &index) -> std::shared_ptr<IndividualIndex> {
        auto it1 = index->find(label);
        if (it1 == index->cend()) [[unlikely]]
          return {};
        return it1->second;
      });
}

auto InMemoryLabelIndex::PublishIndex(LabelId label, uint64_t commit_timestamp) -> bool {
  auto index = GetIndividualIndex(label);
  if (!index) return false;
  index->Publish(commit_timestamp, gauge_);
  return true;
}

void InMemoryLabelIndex::IndividualIndex::Publish(uint64_t commit_timestamp, metrics::GaugeHandle gauge) {
  status.Commit(commit_timestamp);
  gauge_ = metrics::ScopedGauge{gauge.gauge};
}

inline void TryInsertLabelPropertiesIndex(Vertex &vertex, LabelId label, auto &&index_accessor,
                                          ProgressCallback const &on_progress) {
  // observe regardless
  if (on_progress) on_progress();

  if (vertex.deleted() || !std::ranges::contains(vertex.labels, label)) {
    return;
  }

  // Using 0 as a timestamp is fine because the index is created at timestamp x
  // and any query using the index will be > x.
  index_accessor.insert({&vertex, 0});
}

inline void TryInsertLabelIndex(Vertex &vertex, LabelId label, auto &&index_accessor,
                                ProgressCallback const &on_progress, Transaction const &tx) {
  // observe regardless
  if (on_progress) on_progress();

  bool exists = true;
  bool deleted = false;
  Delta *delta = nullptr;
  bool has_label = false;
  {
    auto guard = std::shared_lock{vertex.lock};
    deleted = vertex.deleted();
    delta = vertex.delta();
    has_label = std::ranges::contains(vertex.labels, label);

    // If vertex has non-sequential deltas, hold lock while applying them
    if (!vertex.has_uncommitted_non_sequential_deltas()) {
      guard.unlock();
    }

    // Create and drop index will always use snapshot isolation
    if (delta) {
      ApplyDeltasForRead(&tx, delta, View::OLD, [&](const Delta &delta) {
        // clang-format off
        DeltaDispatch(delta, utils::ChainedOverloaded{
          Exists_ActionMethod(exists),
          Deleted_ActionMethod(deleted),
          HasLabel_ActionMethod(has_label, label),
        });
        // clang-format on
      });
    }
  }
  if (!exists || deleted || !has_label) {
    return;
  }

  index_accessor.insert({&vertex, tx.start_timestamp});
}

auto InMemoryLabelIndex::PopulateIndex(
    LabelId label, utils::SkipListDb<Vertex>::Accessor vertices,
    const std::optional<durability::ParallelizedSchemaCreationInfo> &parallel_exec_info,
    ActiveIndicesUpdater const &updater, ProgressCallback const &on_progress, Transaction const *tx,
    CheckCancelFunction cancel_check) -> std::expected<void, IndexPopulateError> {
  auto index = GetIndividualIndex(label);
  if (!index) {
    MG_ASSERT(false, "It should not be possible to remove the index before populating it.");
  }

  spdlog::trace("Vertices size when creating index: {}", vertices.size());

  try {
    auto const accessor_factory = [&] { return index->skiplist.access(); };

    if (tx) {
      // If we are in a transaction, we need to read the object with the correct MVCC snapshot isolation
      auto const try_insert_into_index = [&](Vertex &vertex, auto &index_accessor) {
        TryInsertLabelIndex(vertex, label, index_accessor, on_progress, *tx);
      };
      PopulateIndexDispatch(
          vertices, accessor_factory, try_insert_into_index, std::move(cancel_check), parallel_exec_info);
    } else {
      // If we are not in a transaction, we need to read the object as it is. (post recovery)
      auto const try_insert_into_index = [&](Vertex &vertex, auto &index_accessor) {
        TryInsertLabelPropertiesIndex(vertex, label, index_accessor, on_progress);
      };
      PopulateIndexDispatch(
          vertices, accessor_factory, try_insert_into_index, std::move(cancel_check), parallel_exec_info);
    }
  } catch (const PopulateCancel &) {
    (void)DropIndex(label, updater);
    return std::unexpected{IndexPopulateError::Cancellation};
  } catch (const utils::OutOfMemoryException &) {
    (void)DropIndex(label, updater);
    throw;
  }

  return {};
}

auto InMemoryLabelIndex::GetActiveIndices() const -> std::shared_ptr<LabelIndex::ActiveIndices> {
  return std::make_shared<ActiveIndices>(index_.ReadCopy());
}

bool InMemoryLabelIndex::CreateIndexOnePass(
    LabelId label, utils::SkipListDb<Vertex>::Accessor vertices,
    const std::optional<durability::ParallelizedSchemaCreationInfo> &parallel_exec_info,
    ActiveIndicesUpdater const &updater, ProgressCallback const &on_progress) {
  auto res = RegisterIndex(label, updater);
  if (!res) return false;
  auto res2 = PopulateIndex(label, std::move(vertices), parallel_exec_info, updater, on_progress);
  if (!res2) {
    MG_ASSERT(false,
              "CreateIndexOnePass never cancels: population only fails via a cancel check, and this entry point "
              "passes none. The trailing callback reports progress and cannot stop the build.");
  }
  return PublishIndex(label, 0);
}

void InMemoryLabelIndex::ActiveIndices::UpdateOnAddLabel(LabelId added_label, Vertex *vertex_after_update,
                                                         const Transaction &tx) {
  auto it = index_container_->find(added_label);
  if (it == index_container_->end()) return;
  auto acc = it->second->skiplist.access();
  acc.insert(Entry{vertex_after_update, tx.start_timestamp});
}

auto InMemoryLabelIndex::DropIndex(LabelId label, ActiveIndicesUpdater const &updater)
    -> std::shared_ptr<IndividualIndex> {
  auto evicted = index_.WithLock([&](std::shared_ptr<IndexContainer const> &index) -> std::shared_ptr<IndividualIndex> {
    auto it = index->find(label);
    if (it == index->end()) [[unlikely]] {
      return {};
    }
    auto evicted_entry = it->second;
    auto new_index = std::make_shared<IndexContainer>(*index);
    new_index->erase(label);
    updater(std::make_shared<ActiveIndices>(new_index));
    index = std::move(new_index);
    return evicted_entry;
  });
  CleanupAllIndices();
  return evicted;
}

bool InMemoryLabelIndex::ActiveIndices::IndexExists(LabelId label) const { return index_container_->contains(label); }

bool InMemoryLabelIndex::ActiveIndices::IndexReady(LabelId label) const {
  auto it = index_container_->find(label);
  if (it == index_container_->end()) [[unlikely]] {
    return false;
  }
  return it->second->status.IsReady();
}

#ifdef MG_ENTERPRISE
bool InMemoryLabelIndex::ActiveIndices::IndexVisibleAt(LabelId label, uint64_t timestamp) const {
  auto it = index_container_->find(label);
  if (it == index_container_->end()) [[unlikely]] {
    return false;
  }
  return it->second->status.IsVisibleBefore(timestamp);
}
#endif

std::vector<LabelId> InMemoryLabelIndex::ActiveIndices::ListIndices(uint64_t start_timestamp) const {
  std::vector<LabelId> ret;
  ret.reserve(index_container_->size());
  for (const auto &item : *index_container_) {
    if (item.second->status.IsVisible(start_timestamp)) ret.push_back(item.first);
  }
  return ret;
}

uint64_t InMemoryLabelIndex::RemoveObsoleteEntries(Storage *storage, uint64_t oldest_active_start_timestamp,
                                                   std::stop_token token, IndexArming const &arming) {
  CleanupAllIndices();
  auto maybe_stop = utils::ResettableCounter(2048);
  auto index_container = all_indices_.ReadCopy();
  if (index_container->empty()) return 0;

  // Pin vertices_ while sweeping: the loop dereferences raw Vertex* the epoch GC could free.
  auto const vertex_pin = static_cast<InMemoryStorage const *>(storage)->MakeVertexPin();

  auto const preserve_recent_entries = SweepPreservesRecentEntries(storage->GetStorageMode());

  return SweepArmedIndexes(
      arming,
      token,
      *index_container,
      [](auto const &entry) { return LabelKey{.label = entry.label_}; },
      [&](auto const &entry) {
        auto const &label = entry.label_;
        auto vertices_acc = entry.index_->skiplist.access();
        for (auto it = vertices_acc.begin(); it != vertices_acc.end();) {
          // Hot loop, don't check stop_requested every time
          if (maybe_stop() && token.stop_requested()) return SweepOutcome::STOPPED;

          auto next_it = it;
          ++next_it;

          if (preserve_recent_entries && it->timestamp >= oldest_active_start_timestamp) {
            it = next_it;
            continue;
          }

          // The older of two entries for a vertex is redundant only once the newer one is visible to
          // every reader; before that a reader older than the newer entry sees neither.
          if ((next_it != vertices_acc.end() && it->vertex == next_it->vertex &&
               (!preserve_recent_entries || next_it->timestamp < oldest_active_start_timestamp)) ||
              !AnyVersionHasLabel(*it->vertex, label, oldest_active_start_timestamp)) {
            vertices_acc.remove(*it);
          }

          it = next_it;
        }
        return SweepOutcome::COMPLETED;
      });
}

void InMemoryLabelIndex::ActiveIndices::AbortEntries(LabelIndex::AbortableInfo const &info,
                                                     uint64_t exact_start_timestamp) {
  for (auto const &[label, to_remove] : info) {
    auto it = index_container_->find(label);
    DMG_ASSERT(it != index_container_->end());
    auto acc = it->second->skiplist.access();
    for (auto vertex : to_remove) {
      acc.remove(Entry{vertex, exact_start_timestamp});
    }
  }
}

template <bool Filtered>
InMemoryLabelIndex::IterableT<Filtered>::IterableT(
    utils::SkipListDb<InMemoryLabelIndex::Entry>::Accessor index_accessor,
    utils::SkipListDb<Vertex>::ConstAccessor vertices_accessor, LabelId label, View view, Storage *storage,
    Transaction *transaction, Gid max_gid)
    : pin_accessor_(std::move(vertices_accessor)),
      index_accessor_(std::move(index_accessor)),
      label_(label),
      view_(view),
      storage_(storage),
      transaction_(transaction),
      max_gid_(max_gid) {}

template <bool Filtered>
InMemoryLabelIndex::IterableT<Filtered>::Iterator::Iterator(
    IterableT *self, utils::SkipListDb<InMemoryLabelIndex::Entry>::Iterator index_iterator)
    : self_(self),
      index_iterator_(index_iterator),
      current_vertex_accessor_(nullptr, self_->storage_, nullptr),
      current_vertex_(nullptr) {
  AdvanceUntilValid();
}

template <bool Filtered>
InMemoryLabelIndex::IterableT<Filtered>::Iterator &InMemoryLabelIndex::IterableT<Filtered>::Iterator::operator++() {
  ++index_iterator_;
  AdvanceUntilValid();
  return *this;
}

template <bool Filtered>
void InMemoryLabelIndex::IterableT<Filtered>::Iterator::AdvanceUntilValid() {
#ifdef MG_ENTERPRISE
  if constexpr (Filtered) {
    AdvanceUntilValid_<true, VertexRowFilter>(index_iterator_,
                                              self_->index_accessor_.end(),
                                              current_vertex_,
                                              current_vertex_accessor_,
                                              self_->storage_,
                                              self_->transaction_,
                                              self_->view_,
                                              self_->label_,
                                              self_->max_gid_,
                                              self_->filter_.get());
    return;
  }
#endif
  AdvanceUntilValid_(index_iterator_,
                     self_->index_accessor_.end(),
                     current_vertex_,
                     current_vertex_accessor_,
                     self_->storage_,
                     self_->transaction_,
                     self_->view_,
                     self_->label_,
                     self_->max_gid_);
}

template class InMemoryLabelIndex::IterableT<false>;
#ifdef MG_ENTERPRISE
template class InMemoryLabelIndex::IterableT<true>;
#endif

uint64_t InMemoryLabelIndex::ActiveIndices::ApproximateVertexCount(LabelId label) const {
  auto it = index_container_->find(label);
  MG_ASSERT(it != index_container_->end(), "Index for label {} doesn't exist", label.AsUint());
  return it->second->skiplist.size();
}

void InMemoryLabelIndex::RunGC() {
  CleanupAllIndices();
  auto cpy = all_indices_.ReadCopy();
  for (auto &[index, _] : *cpy) {
    index->skiplist.run_gc();
  }
}

InMemoryLabelIndex::Iterable InMemoryLabelIndex::ActiveIndices::Vertices(LabelId label, View view, Storage *storage,
                                                                         Transaction *transaction) {
  DMG_ASSERT(storage->storage_mode_ == StorageMode::IN_MEMORY_TRANSACTIONAL ||
                 storage->storage_mode_ == StorageMode::IN_MEMORY_ANALYTICAL,
             "LabelIndex trying to access InMemory vertices from OnDisk!");
  auto vertices_acc = static_cast<InMemoryStorage const *>(storage)->vertices_.access();
  const auto it = index_container_->find(label);
  MG_ASSERT(it != index_container_->end(), "Index for label {} doesn't exist", label.AsUint());
  const auto max_gid = Gid::FromUint(storage->vertex_id_.load(std::memory_order_acquire));
  return {it->second->skiplist.access(), std::move(vertices_acc), label, view, storage, transaction, max_gid};
}

InMemoryLabelIndex::Iterable InMemoryLabelIndex::ActiveIndices::Vertices(
    LabelId label, utils::SkipListDb<Vertex>::ConstAccessor vertices_acc, View view, Storage *storage,
    Transaction *transaction) {
  const auto it = index_container_->find(label);
  MG_ASSERT(it != index_container_->end(), "Index for label {} doesn't exist", label.AsUint());
  const auto max_gid = Gid::FromUint(storage->vertex_id_.load(std::memory_order_acquire));
  return {it->second->skiplist.access(), std::move(vertices_acc), label, view, storage, transaction, max_gid};
}

InMemoryLabelIndex::ChunkedIterable InMemoryLabelIndex::ActiveIndices::ChunkedVertices(
    LabelId label, utils::SkipListDb<Vertex>::ConstAccessor vertices_acc, View view, Storage *storage,
    Transaction *transaction, size_t num_chunks) {
  const auto it = index_container_->find(label);
  MG_ASSERT(it != index_container_->end(), "Index for label {} doesn't exist", label.AsUint());
  const auto max_gid = Gid::FromUint(storage->vertex_id_.load(std::memory_order_acquire));
  return {
      it->second->skiplist.access(), std::move(vertices_acc), label, view, storage, transaction, num_chunks, max_gid};
}

void InMemoryLabelIndex::SetIndexStats(const storage::LabelId &label, const storage::LabelIndexStats &stats) {
  auto locked_stats = stats_.Lock();
  locked_stats->insert_or_assign(label, stats);
}

std::optional<LabelIndexStats> InMemoryLabelIndex::GetIndexStats(const storage::LabelId &label) const {
  auto locked_stats = stats_.ReadLock();
  if (auto it = locked_stats->find(label); it != locked_stats->end()) {
    return it->second;
  }
  return {};
}

std::vector<LabelId> InMemoryLabelIndex::ClearIndexStats() {
  std::vector<LabelId> deleted_indexes;
  auto locked_stats = stats_.Lock();
  deleted_indexes.reserve(locked_stats->size());
  std::transform(locked_stats->begin(), locked_stats->end(), std::back_inserter(deleted_indexes), [](const auto &elem) {
    return elem.first;
  });
  locked_stats->clear();
  return deleted_indexes;
}

// stats_ is a map with label as the key, so only one can exist at a time
bool InMemoryLabelIndex::DeleteIndexStats(const storage::LabelId &label) {
  auto locked_stats = stats_.Lock();
  for (auto it = locked_stats->cbegin(); it != locked_stats->cend(); ++it) {
    if (it->first == label) {
      locked_stats->erase(it);
      return true;
    }
  }
  return false;
}

LabelIndex::AbortProcessor InMemoryLabelIndex::ActiveIndices::GetAbortProcessor() const {
  std::call_once(indexed_labels_built_, [this] { indexed_labels_ = BuildIndexedLabels(); });
  return LabelIndex::AbortProcessor{indexed_labels_};
}

auto InMemoryLabelIndex::ActiveIndices::BuildIndexedLabels() const -> std::vector<LabelId> {
  std::vector<LabelId> res;
  res.reserve(index_container_->size());
  for (const auto &[label, _] : *index_container_) {
    res.emplace_back(label);
  }
  return SortedUniqueIds(std::move(res));
}

void InMemoryLabelIndex::DropGraphClearIndices() {
  index_.WithLock([](auto &idx) { idx = std::make_shared<IndexContainer>(); });
  stats_->clear();
  all_indices_.WithLock([](std::shared_ptr<std::vector<AllIndicesEntry> const> &all_indices) {
    all_indices = std::make_unique<std::vector<AllIndicesEntry>>();
  });
}

void InMemoryLabelIndex::CleanupAllIndices() {
  storage::CleanupAllIndices(all_indices_, [](AllIndicesEntry const &e) { return e.index_.use_count(); });
}

void InMemoryLabelIndex::ChunkedIterable::Iterator::AdvanceUntilValid() {
  // NOTE: Using the skiplist end here to not store the end iterator in the class
  // The higher level != end will still be correct
  AdvanceUntilValid_(index_iterator_,
                     utils::SkipListDb<InMemoryLabelIndex::Entry>::ChunkedIterator{},
                     current_vertex_,
                     current_vertex_accessor_,
                     self_->storage_,
                     self_->transaction_,
                     self_->view_,
                     self_->label_,
                     self_->max_gid_);
}

InMemoryLabelIndex::ChunkedIterable::ChunkedIterable(
    utils::SkipListDb<InMemoryLabelIndex::Entry>::Accessor index_accessor,
    utils::SkipListDb<Vertex>::ConstAccessor vertices_accessor, LabelId label, View view, Storage *storage,
    Transaction *transaction, size_t num_chunks, Gid max_gid)
    : pin_accessor_(std::move(vertices_accessor)),
      index_accessor_(std::move(index_accessor)),
      label_(label),
      view_(view),
      storage_(storage),
      transaction_(transaction),
      chunks_{index_accessor_.create_chunks(num_chunks)},
      max_gid_(max_gid) {
  // Index can have duplicate entries, we need to make sure each unique entry is inside a single chunk.
  RechunkIndex<utils::SkipListDb<Entry>>(chunks_, [](const auto &a, const auto &b) { return a.vertex == b.vertex; });
}

}  // namespace memgraph::storage
