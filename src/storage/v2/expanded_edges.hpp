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
#include <iterator>
#include <tuple>
#include <utility>
#include <vector>

#include "storage/v2/edge_accessor.hpp"
#include "storage/v2/edge_direction.hpp"
#include "storage/v2/vertex.hpp"

#ifdef MG_ENTERPRISE
#include "utils/logging.hpp"
#endif

namespace memgraph::storage {

class Storage;
struct Transaction;

/// The edges one expansion found, kept as the triples the vertex itself stores.
///
/// An array of accessors repeats, once per edge, the context that every edge of one expansion
/// shares. That context is held once here, and an accessor built from it on dereference.
///
/// The `Vertex *` and `EdgeRef` are the ones an accessor would hold, read under the same lock and
/// for the same span, so a concurrent writer can do to this what it could do to those. In
/// analytical mode an edge can leave adjacency at once, so a snapshot can name edges that no longer
/// exist; the memory behind them outlives the read, because analytical GC takes a WRITE hold on the
/// storage's main lock and an accessor in flight holds a shared one.
///
/// The disk engine filters for visibility as it collects, so it has accessors rather than triples
/// by the time it is done, and those are carried as they are.
class ExpandedEdges {
 public:
  ExpandedEdges() = default;

  /// The in-memory form: triples plus the context every edge of this expansion shares.
  ExpandedEdges(Edges edges, Vertex *from, Storage *storage, Transaction *transaction, EdgeDirection direction)
      : triples_(std::move(edges)),
        from_(from),
        storage_(storage),
        transaction_(transaction),
        direction_(direction),
        from_triples_(true) {}

  /// The form the disk engine already has.
  explicit ExpandedEdges(std::vector<EdgeAccessor> edges) : materialised_(std::move(edges)), from_triples_(false) {}

  class Iterator {
   public:
    /// Dereferencing builds the edge, so the older category claims only input: it promises a
    /// reference that outlives the dereference and there is none. Walking twice gives the same
    /// edges, which is all the concept asks of forward.
    using iterator_concept = std::forward_iterator_tag;
    using iterator_category = std::input_iterator_tag;
    using value_type = EdgeAccessor;
    using difference_type = std::ptrdiff_t;

    Iterator() = default;

    Iterator(ExpandedEdges const *owner, std::size_t index) : owner_(owner), index_(index) {}

    auto operator*() const -> EdgeAccessor { return owner_->At(index_); }

    Iterator &operator++() {
      ++index_;
      return *this;
    }

    Iterator operator++(int) {
      auto copy = *this;
      ++index_;
      return copy;
    }

    friend bool operator==(Iterator const &lhs, Iterator const &rhs) { return lhs.index_ == rhs.index_; }

   private:
    ExpandedEdges const *owner_{nullptr};
    std::size_t index_{0};
  };

  auto begin() const -> Iterator { return Iterator{this, 0}; }

  auto end() const -> Iterator { return Iterator{this, size()}; }

  auto size() const -> std::size_t {
    if (from_triples_) [[likely]]
      return triples_.size();
#ifdef MG_ENTERPRISE
    return materialised_.size() + triples_.size();
#else
    return materialised_.size();
#endif
  }

  auto empty() const -> bool { return size() == 0; }

  /// The edge at `index`, built now. Public so a layer above can wrap without materialising.
  auto At(std::size_t index) const -> EdgeAccessor {
    if (!from_triples_) [[unlikely]] {
#ifdef MG_ENTERPRISE
      if (index < materialised_.size()) return materialised_[index];
      index -= materialised_.size();
#else
      return materialised_[index];
#endif
    }
    auto const &[edge_type, other, edge] = triples_[index];
    // The triple names the far end of the edge; which end that is, is what the direction says.
    return direction_ == EdgeDirection::OUT ? EdgeAccessor{edge, edge_type, from_, other, storage_, transaction_}
                                            : EdgeAccessor{edge, edge_type, other, from_, storage_, transaction_};
  }

  /// The edge comes back by value, because there is none to refer to until it is asked for, so
  /// `auto &edge = edges[0]` has nothing to bind to and must be `auto`.
  auto operator[](std::size_t index) const -> EdgeAccessor { return At(index); }

  /// Whether the edge at `index` has the vertex this expanded from at both of its ends. The triple
  /// names the far end, so this is the near one, and answering from the triple leaves the edge
  /// unbuilt: worth it where the answer decides whether the edge is looked at at all.
  auto IsCycleAt(std::size_t index) const -> bool {
    if (!from_triples_) [[unlikely]]
      return materialised_[index].IsCycle();
    return std::get<1>(triples_[index]) == from_;
  }
#ifdef MG_ENTERPRISE
  /// This expansion's edges behind `prefix`, the rest still built when looked at. The in-memory form only.
  auto WithPrefix(std::vector<EdgeAccessor> prefix) && -> ExpandedEdges {
    DMG_ASSERT(from_triples_, "only the in-memory form holds triples.");
    materialised_ = std::move(prefix);
    from_triples_ = false;
    return std::move(*this);
  }

  /// Drops, in place, the edges `keep` rejects. `keep` sees each stored triple once, in order. The in-memory form only.
  template <typename Predicate>
  void Retain(Predicate keep) {
    DMG_ASSERT(from_triples_, "only the in-memory form holds triples.");
    std::size_t kept = 0;
    for (std::size_t index = 0; index != triples_.size(); ++index) {
      if (!keep(std::as_const(triples_[index]))) continue;
      if (kept != index) triples_[kept] = triples_[index];
      ++kept;
    }
    triples_.erase(triples_.begin() + kept, triples_.end());
  }
#endif

  /// The edges `keep` accepts, held the same way: deciding means looking at every edge, but what
  /// comes back still builds its accessors when they are looked at.
  template <typename Predicate>
  auto Filtered(Predicate keep) const -> ExpandedEdges {
    if (!from_triples_) [[unlikely]] {
      auto kept = std::vector<EdgeAccessor>{};
      for (std::size_t index = 0; index != size(); ++index) {
        if (auto edge = At(index); keep(edge)) kept.push_back(std::move(edge));
      }
      return ExpandedEdges{std::move(kept)};
    }
    auto kept = Edges{triples_.get_allocator()};
    for (std::size_t index = 0; index != triples_.size(); ++index) {
      if (keep(At(index))) kept.push_back(triples_[index]);
    }
    return ExpandedEdges{std::move(kept), from_, storage_, transaction_, direction_};
  }

 private:
  Edges triples_;
  std::vector<EdgeAccessor> materialised_;
  Vertex *from_{nullptr};
  Storage *storage_{nullptr};
  Transaction *transaction_{nullptr};
  EdgeDirection direction_{EdgeDirection::OUT};
  /// Which of the two above holds the edges (both, in the enterprise build, after WithPrefix: the vector first).
  /// Defaulting to the triples puts an expansion that found nothing on the same arm as one that found something;
  /// holding nothing, it never reaches the context the triples would need.
  bool from_triples_{true};
};

}  // namespace memgraph::storage
