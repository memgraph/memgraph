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

#include "memory/query_memory_control.hpp"
#include "query/edge_accessor.hpp"
#include "query/exceptions.hpp"
#include "query/typed_value.hpp"
#include "query/vertex_accessor.hpp"
#include "storage/v2/common_function_signatures.hpp"
#include "storage/v2/constraints/type_constraints.hpp"
#include "storage/v2/edge_accessor.hpp"
#include "storage/v2/hops_limit.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/storage.hpp"
#include "storage/v2/storage_mode.hpp"
#include "storage/v2/vertices_iterable.hpp"
#include "storage/v2/view.hpp"
#include "utils/bound.hpp"
#include "utils/exceptions.hpp"
#include "utils/logging.hpp"
#include "utils/pmr/unordered_set.hpp"
#include "utils/variant_helpers.hpp"
#ifdef MG_ENTERPRISE
namespace memgraph::versioning {
class BranchContext;
class VertexScan;
class EdgeScan;
}  // namespace memgraph::versioning
#endif

namespace memgraph::storage {
enum class PointDistanceCondition : uint8_t;
enum class WithinBBoxCondition : uint8_t;
struct PointIterable;
struct TextSearchResult;
struct TextEdgeSearchResult;
struct VectorIndexInfo;
struct VectorEdgeIndexInfo;
}  // namespace memgraph::storage

namespace memgraph::query::plan {
using PointDistanceCondition = memgraph::storage::PointDistanceCondition;
using WithinBBoxCondition = memgraph::storage::WithinBBoxCondition;
}  // namespace memgraph::query::plan

enum class text_search_mode;

#include <cstdint>
#include <functional>
#ifdef MG_ENTERPRISE
#include <memory>
#endif
#include <optional>
#include <ranges>
#include <span>
#include <utility>

#include <cppitertools/filter.hpp>
#include <cppitertools/imap.hpp>

namespace memgraph::query {

class Graph;
class VirtualGraph;
class VirtualNode;

class SubgraphVertexAccessor final {
 public:
  query::VertexAccessor impl_;
  query::Graph *graph_;

  explicit SubgraphVertexAccessor(query::VertexAccessor impl, query::Graph *graph_) : impl_(impl), graph_(graph_) {}

  bool operator==(const SubgraphVertexAccessor &v) const noexcept {
    static_assert(noexcept(impl_ == v.impl_));
    return impl_ == v.impl_;
  }

  auto InEdges(storage::View view) const -> decltype(impl_.InEdges(view));

  auto OutEdges(storage::View view) const -> decltype(impl_.OutEdges(view));

  auto Labels(storage::View view) const { return impl_.Labels(view); }

  storage::Result<bool> AddLabel(storage::LabelId label) { return impl_.AddLabel(label); }

  storage::Result<bool> RemoveLabel(storage::LabelId label) { return impl_.RemoveLabel(label); }

  storage::Result<bool> HasLabel(storage::View view, storage::LabelId label) const {
    return impl_.HasLabel(view, label);
  }

  auto Properties(storage::View view) const { return impl_.Properties(view); }

  storage::Result<storage::PropertyValue> GetProperty(storage::View view, storage::PropertyId key) const;

  storage::Result<uint64_t> GetPropertySize(storage::PropertyId key, storage::View view) const {
    return impl_.GetPropertySize(key, view);
  }

  storage::Gid Gid() const noexcept { return impl_.Gid(); }

  storage::Result<size_t> InDegree(storage::View view) const { return impl_.InDegree(view); }

  storage::Result<size_t> OutDegree(storage::View view) const { return impl_.OutDegree(view); }

  storage::Result<storage::PropertyValue> SetProperty(storage::PropertyId key, const storage::PropertyValue &value) {
    return impl_.SetProperty(key, value);
  }

  storage::Result<std::vector<std::tuple<storage::PropertyId, storage::PropertyValue, storage::PropertyValue>>>
  UpdateProperties(std::map<storage::PropertyId, storage::PropertyValue> &properties) const {
    return impl_.UpdateProperties(properties);
  }

  VertexAccessor GetVertexAccessor() const;
};
}  // namespace memgraph::query

namespace memgraph::query {

class VerticesIterable final {
#ifdef MG_ENTERPRISE
  using VertexSet = std::unordered_set<VertexAccessor, std::hash<VertexAccessor>, std::equal_to<void>,
                                       utils::Allocator<VertexAccessor>>;

  // A branch scan is opaque here (db_accessor.cpp): main's iterator keeps the shape and per-row cost it has without
  // branches, and a branch scan steps out of line.
  class BranchIterator {
   public:
    static BranchIterator Begin(versioning::VertexScan &scan);
    static BranchIterator End(versioning::VertexScan &scan);

    BranchIterator(const BranchIterator &other);
    BranchIterator &operator=(const BranchIterator &other);
    BranchIterator(BranchIterator &&) noexcept;
    BranchIterator &operator=(BranchIterator &&) noexcept;
    ~BranchIterator();

    VertexAccessor operator*() const;
    BranchIterator &operator++();
    bool operator==(const BranchIterator &other) const;

   private:
    class Impl;
    explicit BranchIterator(std::unique_ptr<Impl> impl);

    std::unique_ptr<Impl> impl_;
  };

  std::variant<storage::VerticesIterable, VertexSet *, std::shared_ptr<versioning::VertexScan>> iterable_;
#else
  std::variant<storage::VerticesIterable, std::unordered_set<VertexAccessor, std::hash<VertexAccessor>,
                                                             std::equal_to<void>, utils::Allocator<VertexAccessor>> *>
      iterable_;
#endif

 public:
  class Iterator final {
#ifdef MG_ENTERPRISE
    std::variant<storage::VerticesIterable::Iterator, VertexSet::iterator, BranchIterator> it_;
#else
    std::variant<storage::VerticesIterable::Iterator,
                 std::unordered_set<VertexAccessor, std::hash<VertexAccessor>, std::equal_to<void>,
                                    utils::Allocator<VertexAccessor>>::iterator>
        it_;
#endif

   public:
    explicit Iterator(storage::VerticesIterable::Iterator it) : it_(std::move(it)) {}

    explicit Iterator(std::unordered_set<VertexAccessor, std::hash<VertexAccessor>, std::equal_to<void>,
                                         utils::Allocator<VertexAccessor>>::iterator it)
        : it_(it) {}

#ifdef MG_ENTERPRISE
    explicit Iterator(BranchIterator it) : it_(std::move(it)) {}
#endif

#ifdef MG_ENTERPRISE
   private:
    template <typename Self, typename F>
    [[gnu::noinline]] static decltype(auto) DispatchBranchScan(Self &self, F &f) {
      return f(*std::get_if<2>(&self.it_));
    }

    // Main's alternatives are dispatched inline, so a main scan pays no per-row visit over the branch alternative; a
    // branch scan steps out of line.
    template <typename Self, typename F>
    static decltype(auto) Dispatch(Self &self, F &&f) {
      if (auto *it = std::get_if<0>(&self.it_)) [[likely]]
        return f(*it);
      if (auto *it = std::get_if<1>(&self.it_)) return f(*it);
      return DispatchBranchScan(self, f);
    }

   public:
    VertexAccessor operator*() const {
      return Dispatch(*this, [](auto &it) { return VertexAccessor(*it); });
    }

    Iterator &operator++() {
      Dispatch(*this, [](auto &it) { ++it; });
      return *this;
    }

    bool operator==(const Iterator &other) const {
      if (it_.index() != other.it_.index()) return false;
      return Dispatch(
          *this, [&](auto const &it) { return it == *std::get_if<std::remove_cvref_t<decltype(it)>>(&other.it_); });
    }
#else
    VertexAccessor operator*() const {
      return std::visit([](auto &it_) { return VertexAccessor(*it_); }, it_);
    }

    Iterator &operator++() {
      std::visit([](auto &it_) { ++it_; }, it_);
      return *this;
    }

    bool operator==(const Iterator &other) const { return it_ == other.it_; }
#endif

    bool operator!=(const Iterator &other) const { return !(other == *this); }
  };

#ifdef MG_ENTERPRISE
  static_assert(sizeof(Iterator) == sizeof(std::variant<storage::VerticesIterable::Iterator, VertexSet::iterator>),
                "the branch alternative must not grow main's iterator");
#endif

  explicit VerticesIterable(storage::VerticesIterable iterable) : iterable_(std::move(iterable)) {}

  explicit VerticesIterable(std::unordered_set<VertexAccessor, std::hash<VertexAccessor>, std::equal_to<void>,
                                               utils::Allocator<VertexAccessor>> *vertices)
      : iterable_(vertices) {}

#ifdef MG_ENTERPRISE
  explicit VerticesIterable(std::shared_ptr<versioning::VertexScan> scan) : iterable_(std::move(scan)) {}

  // main at the fork merged with the branch storage; `ctx` must outlive the iterable.
  static VerticesIterable OfBranch(versioning::BranchContext &ctx, storage::View view);

  // Index scans on a branch: main@fork's index merged with the branch storage's, rows rechecked on branch state; a full
  // scan when the index is not usable at the fork or on the branch storage.
  static VerticesIterable OfBranch(versioning::BranchContext &ctx, storage::View view, storage::LabelId label);
  static VerticesIterable OfBranch(versioning::BranchContext &ctx, storage::View view, storage::LabelId label,
                                   std::span<storage::PropertyPath const> properties,
                                   std::span<storage::PropertyValueRange const> property_ranges,
                                   storage::IndexOrder order);
  static VerticesIterable OfBranch(versioning::BranchContext &ctx, storage::View view, storage::PropertyId property);
  static VerticesIterable OfBranch(versioning::BranchContext &ctx, storage::View view, storage::PropertyId property,
                                   std::optional<utils::Bound<storage::PropertyValue>> const &lower,
                                   std::optional<utils::Bound<storage::PropertyValue>> const &upper);
  static VerticesIterable OfBranch(versioning::BranchContext &ctx, storage::View view, storage::PropertyId property,
                                   storage::PropertyValueRange const &range);

  Iterator begin() {
    return std::visit(utils::Overloaded{[](VertexSet *set) { return Iterator(set->begin()); },
                                        [](storage::VerticesIterable &iterable) { return Iterator(iterable.begin()); },
                                        [](std::shared_ptr<versioning::VertexScan> &scan) {
                                          return Iterator(BranchIterator::Begin(*scan));
                                        }},
                      iterable_);
  }

  Iterator end() {
    return std::visit(utils::Overloaded{[](VertexSet *set) { return Iterator(set->end()); },
                                        [](storage::VerticesIterable &iterable) { return Iterator(iterable.end()); },
                                        [](std::shared_ptr<versioning::VertexScan> &scan) {
                                          return Iterator(BranchIterator::End(*scan));
                                        }},
                      iterable_);
  }
#else
  Iterator begin() {
    return std::visit(
        memgraph::utils::Overloaded{[](storage::VerticesIterable &iterable_) { return Iterator(iterable_.begin()); },
                                    [](std::unordered_set<VertexAccessor,
                                                          std::hash<VertexAccessor>,
                                                          std::equal_to<void>,
                                                          utils::Allocator<VertexAccessor>> *iterable_) {
                                      return Iterator(iterable_->begin());
                                    }},
        iterable_);
  }

  Iterator end() {
    return std::visit(
        memgraph::utils::Overloaded{
            [](storage::VerticesIterable &iterable_) { return Iterator(iterable_.end()); },
            [](std::unordered_set<VertexAccessor,
                                  std::hash<VertexAccessor>,
                                  std::equal_to<void>,
                                  utils::Allocator<VertexAccessor>> *iterable_) { return Iterator(iterable_->end()); }},
        iterable_);
  }
#endif
};

template <typename storage_iterator>
struct query_vertex_iterator final {
  using value_type = VertexAccessor;

  explicit query_vertex_iterator(storage_iterator it) : it_(std::move(it)) {}

  query_vertex_iterator(query_vertex_iterator const &) = default;
  query_vertex_iterator(query_vertex_iterator &&) = default;
  query_vertex_iterator &operator=(query_vertex_iterator const &) = default;
  query_vertex_iterator &operator=(query_vertex_iterator &&) = default;

  VertexAccessor operator*() const { return VertexAccessor{*it_}; }

  auto operator++() -> query_vertex_iterator & {
    ++it_;
    return *this;
  }

  friend bool operator==(query_vertex_iterator const &, query_vertex_iterator const &) = default;

 private:
  storage_iterator it_;
};

template <typename storage_iterable>
struct query_iterable final {
  using iterator = query_vertex_iterator<typename storage_iterable::iterator>;

  explicit query_iterable(storage_iterable iterable) : iterable_(std::move(iterable)) {}

  query_iterable(query_iterable const &) = default;
  query_iterable(query_iterable &&) = default;
  query_iterable &operator=(query_iterable const &) = default;
  query_iterable &operator=(query_iterable &&) = default;
  ~query_iterable() = default;

  iterator begin() { return iterator{iterable_.begin()}; }

  iterator end() { return iterator{iterable_.end()}; }

 private:
  storage_iterable iterable_;
};

class VerticesChunkedIterable {
 public:
  storage::VerticesChunkedIterable chunks_;

  class Iterator {
   public:
    storage::VerticesChunkedIterable::Iterator it_;

    VertexAccessor operator*() const { return VertexAccessor(*it_); }

    bool operator==(const Iterator &other) const { return it_ == other.it_; }

    bool operator!=(const Iterator &other) const { return it_ != other.it_; }

    Iterator &operator++() {
      ++it_;
      return *this;
    }
  };

  class Chunk {
    Iterator begin_;
    Iterator end_;

   public:
    explicit Chunk(auto &&chunk) : begin_{chunk.begin()}, end_{chunk.end()} {}

    Iterator begin() { return begin_; }

    Iterator end() { return end_; }
  };

  Chunk get_chunk(size_t id) { return Chunk{chunks_.get_chunk(id)}; }

  size_t size() const { return chunks_.size(); }
};

class EdgesChunkedIterable {
 public:
  storage::EdgesChunkedIterable chunks_;

  class Iterator {
   public:
    storage::EdgesChunkedIterable::Iterator it_;

    EdgeAccessor operator*() const { return EdgeAccessor(*it_); }

    bool operator==(const Iterator &other) const { return it_ == other.it_; }

    bool operator!=(const Iterator &other) const { return it_ != other.it_; }

    Iterator &operator++() {
      ++it_;
      return *this;
    }
  };

  class Chunk {
    Iterator begin_;
    Iterator end_;

   public:
    explicit Chunk(auto &&chunk) : begin_{chunk.begin()}, end_{chunk.end()} {}

    Iterator begin() { return begin_; }

    Iterator end() { return end_; }
  };

  Chunk get_chunk(size_t id) { return Chunk{chunks_.get_chunk(id)}; }

  size_t size() const { return chunks_.size(); }
};

class EdgesIterable final {
#ifdef MG_ENTERPRISE
  using EdgeSet =
      std::unordered_set<EdgeAccessor, std::hash<EdgeAccessor>, std::equal_to<void>, utils::Allocator<EdgeAccessor>>;

  // Opaque (db_accessor.cpp), as VerticesIterable's: keeps main's iterator shape and per-row cost.
  class BranchIterator {
   public:
    static BranchIterator Begin(versioning::EdgeScan &scan);
    static BranchIterator End(versioning::EdgeScan &scan);

    BranchIterator(const BranchIterator &other);
    BranchIterator &operator=(const BranchIterator &other);
    BranchIterator(BranchIterator &&) noexcept;
    BranchIterator &operator=(BranchIterator &&) noexcept;
    ~BranchIterator();

    EdgeAccessor operator*() const;
    BranchIterator &operator++();
    bool operator==(const BranchIterator &other) const;

   private:
    class Impl;
    explicit BranchIterator(std::unique_ptr<Impl> impl);

    std::unique_ptr<Impl> impl_;
  };

  std::variant<storage::EdgesIterable, EdgeSet *, std::shared_ptr<versioning::EdgeScan>> iterable_;
#else
  std::variant<storage::EdgesIterable, std::unordered_set<EdgeAccessor, std::hash<EdgeAccessor>, std::equal_to<void>,
                                                          utils::Allocator<EdgeAccessor>> *>
      iterable_;
#endif

 public:
  class Iterator final {
#ifdef MG_ENTERPRISE
    std::variant<storage::EdgesIterable::Iterator, EdgeSet::iterator, BranchIterator> it_;
#else
    std::variant<storage::EdgesIterable::Iterator,
                 std::unordered_set<EdgeAccessor, std::hash<EdgeAccessor>, std::equal_to<void>,
                                    utils::Allocator<EdgeAccessor>>::iterator>
        it_;
#endif

   public:
    explicit Iterator(storage::EdgesIterable::Iterator it) : it_(std::move(it)) {}

    explicit Iterator(std::unordered_set<EdgeAccessor, std::hash<EdgeAccessor>, std::equal_to<void>,
                                         utils::Allocator<EdgeAccessor>>::iterator it)
        : it_(it) {}

#ifdef MG_ENTERPRISE
    explicit Iterator(BranchIterator it) : it_(std::move(it)) {}

   private:
    template <typename Self, typename F>
    [[gnu::noinline]] static decltype(auto) DispatchBranchScan(Self &self, F &f) {
      return f(*std::get_if<2>(&self.it_));
    }

    template <typename Self, typename F>
    static decltype(auto) Dispatch(Self &self, F &&f) {
      if (auto *it = std::get_if<0>(&self.it_)) [[likely]]
        return f(*it);
      if (auto *it = std::get_if<1>(&self.it_)) return f(*it);
      return DispatchBranchScan(self, f);
    }

   public:
    EdgeAccessor operator*() const {
      return Dispatch(*this, [](auto &it) { return EdgeAccessor(*it); });
    }

    Iterator &operator++() {
      Dispatch(*this, [](auto &it) { ++it; });
      return *this;
    }

    bool operator==(const Iterator &other) const {
      if (it_.index() != other.it_.index()) return false;
      return Dispatch(
          *this, [&](auto const &it) { return it == *std::get_if<std::remove_cvref_t<decltype(it)>>(&other.it_); });
    }
#else
    EdgeAccessor operator*() const {
      return std::visit([](auto &it_) { return EdgeAccessor(*it_); }, it_);
    }

    Iterator &operator++() {
      std::visit([](auto &it_) { ++it_; }, it_);
      return *this;
    }

    bool operator==(const Iterator &other) const { return it_ == other.it_; }
#endif

    bool operator!=(const Iterator &other) const { return !(other == *this); }
  };

#ifdef MG_ENTERPRISE
  static_assert(sizeof(Iterator) == sizeof(std::variant<storage::EdgesIterable::Iterator, EdgeSet::iterator>),
                "the branch alternative must not grow main's iterator");
#endif

  explicit EdgesIterable(storage::EdgesIterable iterable) : iterable_(std::move(iterable)) {}

  explicit EdgesIterable(std::unordered_set<EdgeAccessor, std::hash<EdgeAccessor>, std::equal_to<void>,
                                            utils::Allocator<EdgeAccessor>> *edges)
      : iterable_(edges) {}

#ifdef MG_ENTERPRISE
  explicit EdgesIterable(std::shared_ptr<versioning::EdgeScan> scan) : iterable_(std::move(scan)) {}

  // Edge index scans on a branch; `ctx` must outlive the iterable.
  static EdgesIterable OfBranch(versioning::BranchContext &ctx, storage::View view, storage::EdgeTypeId edge_type);
  static EdgesIterable OfBranch(versioning::BranchContext &ctx, storage::View view, storage::EdgeTypeId edge_type,
                                storage::PropertyId property, storage::PropertyValueRange const &range);
  static EdgesIterable OfBranch(versioning::BranchContext &ctx, storage::View view, storage::PropertyId property,
                                storage::PropertyValueRange const &range);

  Iterator begin() {
    return std::visit(utils::Overloaded{[](EdgeSet *set) { return Iterator(set->begin()); },
                                        [](storage::EdgesIterable &iterable) { return Iterator(iterable.begin()); },
                                        [](std::shared_ptr<versioning::EdgeScan> &scan) {
                                          return Iterator(BranchIterator::Begin(*scan));
                                        }},
                      iterable_);
  }

  Iterator end() {
    return std::visit(utils::Overloaded{[](EdgeSet *set) { return Iterator(set->end()); },
                                        [](storage::EdgesIterable &iterable) { return Iterator(iterable.end()); },
                                        [](std::shared_ptr<versioning::EdgeScan> &scan) {
                                          return Iterator(BranchIterator::End(*scan));
                                        }},
                      iterable_);
  }
#else
  Iterator begin() {
    return std::visit(
        memgraph::utils::Overloaded{
            [](storage::EdgesIterable &iterable_) { return Iterator(iterable_.begin()); },
            [](std::unordered_set<EdgeAccessor,
                                  std::hash<EdgeAccessor>,
                                  std::equal_to<void>,
                                  utils::Allocator<EdgeAccessor>> *iterable_) { return Iterator(iterable_->begin()); }},
        iterable_);
  }

  Iterator end() {
    return std::visit(
        memgraph::utils::Overloaded{
            [](storage::EdgesIterable &iterable_) { return Iterator(iterable_.end()); },
            [](std::unordered_set<EdgeAccessor,
                                  std::hash<EdgeAccessor>,
                                  std::equal_to<void>,
                                  utils::Allocator<EdgeAccessor>> *iterable_) { return Iterator(iterable_->end()); }},
        iterable_);
  }
#endif
};

using PointIterable = query_iterable<storage::PointIterable>;

/// Query-layer chunk collection that wraps storage layer chunk collection.
/// This follows the same pattern as other query layer iterables.
class VerticesChunkCollection final {
  std::vector<std::pair<VerticesIterable::Iterator, VerticesIterable::Iterator>> chunks_;

 public:
  explicit VerticesChunkCollection(
      std::vector<std::pair<VerticesIterable::Iterator, VerticesIterable::Iterator>> &&chunks)
      : chunks_(std::move(chunks)) {}

  size_t size() const { return chunks_.size(); }

  bool empty() const { return chunks_.empty(); }

  auto begin() { return chunks_.begin(); }

  auto end() { return chunks_.end(); }

  const auto &operator[](size_t index) const { return chunks_[index]; }

  auto &operator[](size_t index) { return chunks_[index]; }
};

class DbAccessor final {
  storage::Storage::Accessor *accessor_;
#ifdef MG_ENTERPRISE
  // Non-null iff this belongs to a branch's transaction, where `accessor_` is the branch-storage accessor.
  versioning::BranchContext *branch_ctx_{nullptr};

  using NameView = decltype(std::declval<const storage::Storage &>().name_view());

  // The owning database's name, which RENAME DATABASE keeps live on main; the branch storage's own name only labels
  // its logs and never matches the name auth grants are keyed on.
  std::string BranchDatabaseName() const;
  NameView BranchDatabaseNameView() const;

  // Branch reads (db_accessor.cpp), reached only when branch_ctx_ != nullptr: main at the fork merged with the branch
  // storage.
  std::optional<VertexAccessor> BranchFindVertex(storage::Gid gid, storage::View view);
  std::optional<EdgeAccessor> BranchFindEdge(storage::Gid gid, storage::View view);
  std::optional<EdgeAccessor> BranchFindEdge(storage::Gid edge_gid, storage::Gid from_vertex_gid, storage::View view);

  // On a branch, schema listings are main's (the branch storage has no TTL or descriptions): MVCC index kinds as of the
  // fork; text, point and vector indexes, TTL and descriptions as main has them now. A branch has no constraints.
  storage::Storage::Accessor &SchemaAccessor() const;
#endif

 public:
#ifdef MG_ENTERPRISE
  explicit DbAccessor(storage::Storage::Accessor *accessor)
      : accessor_(accessor), branch_ctx_(accessor->GetTransaction()->branch_storage_ctx) {}

  versioning::BranchContext *branch_context() const { return branch_ctx_; }

  bool OnBranch() const { return branch_ctx_ != nullptr; }
#else
  explicit DbAccessor(storage::Storage::Accessor *accessor) : accessor_(accessor) {}

  static constexpr bool OnBranch() { return false; }
#endif

  void EnableDeltaChainCache() { accessor_->GetTransaction()->EnableDeltaChainCache(); }

  void DisableDeltaChainCache() { accessor_->GetTransaction()->DisableDeltaChainCache(); }

  bool CheckIndicesAreReady(storage::IndicesCollection const &required_indices) const {
    return accessor_->CheckIndicesAreReady(required_indices);
  }

  auto type() const { return accessor_->type(); }

  std::optional<VertexAccessor> FindVertex(storage::Gid gid, storage::View view) {
#ifdef MG_ENTERPRISE
    if (branch_ctx_ != nullptr) [[unlikely]]
      return BranchFindVertex(gid, view);
#endif
    auto maybe_vertex = accessor_->FindVertex(gid, view);
    if (maybe_vertex) return VertexAccessor(*maybe_vertex);
    return std::nullopt;
  }

  std::optional<EdgeAccessor> FindEdge(storage::Gid gid, storage::View view) {
#ifdef MG_ENTERPRISE
    if (branch_ctx_ != nullptr) [[unlikely]]
      return BranchFindEdge(gid, view);
#endif
    auto maybe_edge = accessor_->FindEdge(gid, view);
    if (maybe_edge) return EdgeAccessor(*maybe_edge);
    return std::nullopt;
  }

  std::optional<EdgeAccessor> FindEdge(storage::Gid edge_gid, storage::Gid from_vertex_gid, storage::View view) {
#ifdef MG_ENTERPRISE
    if (branch_ctx_ != nullptr) [[unlikely]]
      return BranchFindEdge(edge_gid, from_vertex_gid, view);
#endif
    auto maybe_edge = accessor_->FindEdge(edge_gid, from_vertex_gid, view);
    if (maybe_edge) return EdgeAccessor(*maybe_edge);
    return std::nullopt;
  }

  void FinalizeTransaction() { accessor_->FinalizeTransaction(); }

  void TrackCurrentThreadAllocations() {
    auto *tracker = &accessor_->GetTransactionMemoryTracker();
    DMG_ASSERT(tracker, "Query memory tracker must be set before tracking allocations");
    memgraph::memory::StartTrackingCurrentThread(tracker);
  }

  static void UntrackCurrentThreadAllocations() { memgraph::memory::StopTrackingCurrentThread(); }

  auto &GetTransactionMemoryTracker() { return accessor_->GetTransactionMemoryTracker(); }

  auto GetStartTimestamp() { return accessor_->GetStartTimestamp(); }

  bool TransactionHasSerializationError() const { return accessor_->TransactionHasSerializationError(); }

#ifdef MG_ENTERPRISE
  VerticesIterable Vertices(storage::View view) {
    if (branch_ctx_ != nullptr) [[unlikely]]
      return VerticesIterable::OfBranch(*branch_ctx_, view);
    return VerticesIterable(accessor_->Vertices(view));
  }
#else
  VerticesIterable Vertices(storage::View view) { return VerticesIterable(accessor_->Vertices(view)); }
#endif

  VerticesIterable Vertices(storage::View view, storage::LabelId label) {
#ifdef MG_ENTERPRISE
    if (branch_ctx_ != nullptr) [[unlikely]]
      return VerticesIterable::OfBranch(*branch_ctx_, view, label);
#endif
    return VerticesIterable(accessor_->Vertices(label, view));
  }

  VerticesIterable Vertices(storage::View view, storage::LabelId label,
                            std::span<storage::PropertyPath const> properties,
                            std::span<storage::PropertyValueRange const> property_ranges,
                            storage::IndexOrder order = storage::IndexOrder::ASC) {
#ifdef MG_ENTERPRISE
    if (branch_ctx_ != nullptr) [[unlikely]]
      return VerticesIterable::OfBranch(*branch_ctx_, view, label, properties, property_ranges, order);
#endif
    return VerticesIterable(accessor_->Vertices(label, properties, property_ranges, view, order));
  }

  VerticesIterable Vertices(storage::View view, storage::PropertyId property) {
#ifdef MG_ENTERPRISE
    if (branch_ctx_ != nullptr) [[unlikely]]
      return VerticesIterable::OfBranch(*branch_ctx_, view, property);
#endif
    return VerticesIterable(accessor_->Vertices(property, view));
  }

  VerticesIterable Vertices(storage::View view, storage::PropertyId property, storage::PropertyValue const &value) {
    return VerticesIterable(accessor_->Vertices(property, value, view));
  }

  VerticesIterable Vertices(storage::View view, storage::PropertyId property,
                            std::optional<utils::Bound<storage::PropertyValue>> const &lower,
                            std::optional<utils::Bound<storage::PropertyValue>> const &upper) {
#ifdef MG_ENTERPRISE
    if (branch_ctx_ != nullptr) [[unlikely]]
      return VerticesIterable::OfBranch(*branch_ctx_, view, property, lower, upper);
#endif
    return VerticesIterable(accessor_->Vertices(property, lower, upper, view));
  }

  VerticesIterable Vertices(storage::View view, storage::PropertyId property,
                            storage::PropertyValueRange const &range) {
#ifdef MG_ENTERPRISE
    if (branch_ctx_ != nullptr) [[unlikely]]
      return VerticesIterable::OfBranch(*branch_ctx_, view, property, range);
#endif
    return VerticesIterable(accessor_->Vertices(property, range, view));
  }

  VerticesChunkedIterable ChunkedVertices(storage::View view, size_t num_chunks) {
    return VerticesChunkedIterable{accessor_->ChunkedVertices(view, num_chunks)};
  }

  VerticesChunkedIterable ChunkedVertices(storage::View view, storage::LabelId label, size_t num_chunks) {
    return VerticesChunkedIterable{accessor_->ChunkedVertices(label, view, num_chunks)};
  }

  VerticesChunkedIterable ChunkedVertices(storage::View view, storage::LabelId label,
                                          std::span<storage::PropertyPath const> properties,
                                          std::span<storage::PropertyValueRange const> property_ranges,
                                          size_t num_chunks, storage::IndexOrder order = storage::IndexOrder::ASC) {
    return VerticesChunkedIterable{
        accessor_->ChunkedVertices(label, properties, property_ranges, view, num_chunks, order)};
  }

  VerticesChunkedIterable ChunkedVertices(storage::View view, storage::PropertyId property, size_t num_chunks) {
    return VerticesChunkedIterable{accessor_->ChunkedVertices(property, view, num_chunks)};
  }

  VerticesChunkedIterable ChunkedVertices(storage::View view, storage::PropertyId property,
                                          const storage::PropertyValue &value, size_t num_chunks) {
    return VerticesChunkedIterable{accessor_->ChunkedVertices(property, value, view, num_chunks)};
  }

  VerticesChunkedIterable ChunkedVertices(storage::View view, storage::PropertyId property,
                                          const std::optional<utils::Bound<storage::PropertyValue>> &lower_bound,
                                          const std::optional<utils::Bound<storage::PropertyValue>> &upper_bound,
                                          size_t num_chunks) {
    return VerticesChunkedIterable{accessor_->ChunkedVertices(property, lower_bound, upper_bound, view, num_chunks)};
  }

  VerticesChunkedIterable ChunkedVertices(storage::View view, storage::PropertyId property,
                                          storage::PropertyValueRange const &range, size_t num_chunks) {
    return VerticesChunkedIterable{accessor_->ChunkedVertices(property, range, view, num_chunks)};
  }

  EdgesChunkedIterable ChunkedEdges(storage::View view, storage::EdgeTypeId edge_type, size_t num_chunks) {
    return EdgesChunkedIterable{accessor_->ChunkedEdges(edge_type, view, num_chunks)};
  }

  EdgesChunkedIterable ChunkedEdges(storage::View view, storage::EdgeTypeId edge_type, storage::PropertyId property,
                                    size_t num_chunks) {
    return EdgesChunkedIterable{accessor_->ChunkedEdges(edge_type, property, view, num_chunks)};
  }

  EdgesChunkedIterable ChunkedEdges(storage::View view, storage::PropertyId property, size_t num_chunks) {
    return EdgesChunkedIterable{accessor_->ChunkedEdges(property, view, num_chunks)};
  }

  EdgesChunkedIterable ChunkedEdges(storage::View view, storage::PropertyId property,
                                    const storage::PropertyValue value, size_t num_chunks) {
    return EdgesChunkedIterable{accessor_->ChunkedEdges(property, value, view, num_chunks)};
  }

  auto PointVertices(storage::LabelId label, storage::PropertyId property, storage::CoordinateReferenceSystem crs,
                     TypedValue const &point_value, TypedValue const &boundary_value,
                     plan::PointDistanceCondition condition) -> PointIterable;

  auto PointVertices(storage::LabelId label, storage::PropertyId property, storage::CoordinateReferenceSystem crs,
                     TypedValue const &bottom_left, TypedValue const &top_right, plan::WithinBBoxCondition condition)
      -> PointIterable;

  EdgesIterable Edges(storage::View view, storage::EdgeTypeId edge_type) {
#ifdef MG_ENTERPRISE
    if (branch_ctx_ != nullptr) [[unlikely]]
      return EdgesIterable::OfBranch(*branch_ctx_, view, edge_type);
#endif
    return EdgesIterable(accessor_->Edges(edge_type, view));
  }

  EdgesIterable Edges(storage::View view, storage::EdgeTypeId edge_type, storage::PropertyId property) {
    return EdgesIterable(accessor_->Edges(edge_type, property, view));
  }

  EdgesIterable Edges(storage::View view, storage::PropertyId property) {
    return EdgesIterable(accessor_->Edges(property, view));
  }

  EdgesIterable Edges(storage::View view, storage::EdgeTypeId edge_type, storage::PropertyId property,
                      storage::PropertyValueRange const &range) {
#ifdef MG_ENTERPRISE
    if (branch_ctx_ != nullptr) [[unlikely]]
      return EdgesIterable::OfBranch(*branch_ctx_, view, edge_type, property, range);
#endif
    return EdgesIterable(accessor_->Edges(edge_type, property, range, view));
  }

  EdgesIterable Edges(storage::View view, storage::PropertyId property, storage::PropertyValueRange const &range) {
#ifdef MG_ENTERPRISE
    if (branch_ctx_ != nullptr) [[unlikely]]
      return EdgesIterable::OfBranch(*branch_ctx_, view, property, range);
#endif
    return EdgesIterable(accessor_->Edges(property, range, view));
  }

  EdgesChunkedIterable ChunkedEdges(storage::View view, storage::EdgeTypeId edge_type, storage::PropertyId property,
                                    storage::PropertyValueRange const &range, size_t num_chunks) {
    return EdgesChunkedIterable{accessor_->ChunkedEdges(edge_type, property, range, view, num_chunks)};
  }

  EdgesChunkedIterable ChunkedEdges(storage::View view, storage::PropertyId property,
                                    storage::PropertyValueRange const &range, size_t num_chunks) {
    return EdgesChunkedIterable{accessor_->ChunkedEdges(property, range, view, num_chunks)};
  }

  VertexAccessor InsertVertex() { return VertexAccessor(accessor_->CreateVertex()); }

  storage::Result<EdgeAccessor> InsertEdge(VertexAccessor *from, VertexAccessor *to,
                                           const storage::EdgeTypeId &edge_type) {
    auto maybe_edge = accessor_->CreateEdge(&from->impl_, &to->impl_, edge_type);
    if (!maybe_edge) return std::unexpected{maybe_edge.error()};
    return EdgeAccessor(*maybe_edge);
  }

  storage::Result<std::optional<EdgeAccessor>> RemoveEdge(EdgeAccessor *edge) {
    auto res = accessor_->DeleteEdge(&edge->impl_);
    if (!res) {
      return std::unexpected{res.error()};
    }

    const auto &value = res.value();
    if (!value) {
      return std::optional<EdgeAccessor>{};
    }

    return std::make_optional<EdgeAccessor>(*value);
  }

  storage::Result<std::optional<std::pair<VertexAccessor, std::vector<EdgeAccessor>>>> DetachRemoveVertex(
      VertexAccessor *vertex_accessor) {
    using ReturnType = std::pair<VertexAccessor, std::vector<EdgeAccessor>>;

    auto res = accessor_->DetachDeleteVertex(&vertex_accessor->impl_);
    if (!res) {
      return std::unexpected{res.error()};
    }

    const auto &value = res.value();
    if (!value) {
      return std::optional<ReturnType>{};
    }

    const auto &[vertex, edges] = *value;

    std::vector<EdgeAccessor> deleted_edges;
    deleted_edges.reserve(edges.size());
    std::ranges::transform(
        edges, std::back_inserter(deleted_edges), [](const auto &deleted_edge) { return EdgeAccessor{deleted_edge}; });

    return std::make_optional<ReturnType>(vertex, std::move(deleted_edges));
  }

  storage::Result<std::optional<VertexAccessor>> RemoveVertex(VertexAccessor *vertex_accessor) {
    auto res = accessor_->DeleteVertex(&vertex_accessor->impl_);
    if (!res) {
      return std::unexpected{res.error()};
    }

    const auto &value = res.value();
    if (!value) {
      return std::optional<VertexAccessor>{};
    }

    return std::make_optional<VertexAccessor>(*value);
  }

  storage::Result<std::optional<std::pair<std::vector<VertexAccessor>, std::vector<EdgeAccessor>>>> DetachDelete(
      std::vector<VertexAccessor> nodes, std::vector<EdgeAccessor> edges, bool detach) {
    using ReturnType = std::pair<std::vector<VertexAccessor>, std::vector<EdgeAccessor>>;

    std::vector<storage::VertexAccessor *> nodes_impl;
    std::vector<storage::EdgeAccessor *> edges_impl;

    nodes_impl.reserve(nodes.size());
    edges_impl.reserve(edges.size());

    for (auto &vertex_accessor : nodes) {
      nodes_impl.push_back(&vertex_accessor.impl_);
    }

    for (auto &edge_accessor : edges) {
      edges_impl.push_back(&edge_accessor.impl_);
    }

    auto res = accessor_->DetachDelete(std::move(nodes_impl), std::move(edges_impl), detach);
    if (!res) {
      return std::unexpected{res.error()};
    }

    const auto &value = res.value();
    if (!value) {
      return std::optional<ReturnType>{};
    }

    const auto &[val_vertices, val_edges] = *value;

    std::vector<VertexAccessor> deleted_vertices;
    std::vector<EdgeAccessor> deleted_edges;

    deleted_vertices.reserve(val_vertices.size());
    deleted_edges.reserve(val_edges.size());

    std::ranges::transform(val_vertices, std::back_inserter(deleted_vertices), [](const auto &deleted_vertex) {
      return VertexAccessor{deleted_vertex};
    });
    std::ranges::transform(val_edges, std::back_inserter(deleted_edges), [](const auto &deleted_edge) {
      return EdgeAccessor{deleted_edge};
    });

    return std::make_optional<ReturnType>(std::move(deleted_vertices), std::move(deleted_edges));
  }

  storage::PropertyId NameToProperty(const std::string_view name) { return accessor_->NameToProperty(name); }

  std::optional<storage::PropertyId> NameToPropertyIfExists(std::string_view name) const {
    return accessor_->NameToPropertyIfExists(name);
  }

  storage::LabelId NameToLabel(const std::string_view name) { return accessor_->NameToLabel(name); }

  storage::EdgeTypeId NameToEdgeType(const std::string_view name) { return accessor_->NameToEdgeType(name); }

  const std::string &PropertyToName(storage::PropertyId prop) const { return accessor_->PropertyToName(prop); }

  const std::string &LabelToName(storage::LabelId label) const { return accessor_->LabelToName(label); }

  const std::string &EdgeTypeToName(storage::EdgeTypeId type) const { return accessor_->EdgeTypeToName(type); }

  std::string DatabaseName() const {
#ifdef MG_ENTERPRISE
    if (branch_ctx_ != nullptr) [[unlikely]]
      return BranchDatabaseName();
#endif
    return accessor_->id();
  }

  auto DatabaseNameView() const {
#ifdef MG_ENTERPRISE
    if (branch_ctx_ != nullptr) [[unlikely]]
      return BranchDatabaseNameView();
#endif
    return accessor_->id_view();
  }

  void AdvanceCommand() { accessor_->AdvanceCommand(); }

  std::expected<void, storage::StorageManipulationError> Commit(storage::CommitArgs commit_args) {
    return accessor_->PrepareForCommitPhase(std::move(commit_args));
  }

  std::expected<void, storage::StorageManipulationError> PeriodicCommit(
      storage::CommitArgs commit_args, std::function<void()> const &after_commit = {}) {
    return accessor_->PeriodicCommit(std::move(commit_args), after_commit);
  }

  void Abort() { accessor_->Abort(); }

  storage::StorageMode GetStorageMode() const noexcept { return accessor_->GetPinnedStorageMode(); }

  /// A deferred re-read of a property resolves to what it resolved to when the reference was made only
  /// when nothing can change underneath it: snapshot reads over in-memory MVCC deltas.
  bool IsSnapshotStable() const noexcept {
    return GetStorageMode() == storage::StorageMode::IN_MEMORY_TRANSACTIONAL &&
           accessor_->GetTransaction()->isolation_level == storage::IsolationLevel::SNAPSHOT_ISOLATION;
  }

  /// An embedding is stored as a VectorIndexId only while a vector index covers it.
  bool CanHoldLazyVectorRefs() const noexcept { return IsSnapshotStable() && accessor_->HasVectorIndices(); }

  bool LabelIndexReady(storage::LabelId label) const { return accessor_->LabelIndexReady(label); }

  bool LabelPropertyIndexReady(storage::LabelId label, std::span<storage::PropertyPath const> properties) const {
    return accessor_->LabelPropertyIndexReady(label, properties);
  }

  auto RelevantLabelPropertiesIndicesInfo(std::span<storage::LabelId const> labels,
                                          std::span<storage::PropertyPath const> properties) const
      -> std::vector<storage::LabelPropertiesIndicesInfo> {
    return accessor_->RelevantLabelPropertiesIndicesInfo(labels, properties);
  }

  bool EdgeTypeIndexReady(storage::EdgeTypeId edge_type) const { return accessor_->EdgeTypeIndexReady(edge_type); }

  bool EdgeTypePropertyIndexReady(storage::EdgeTypeId edge_type, storage::PropertyId property) const {
    return accessor_->EdgeTypePropertyIndexReady(edge_type, property);
  }

  bool EdgePropertyIndexReady(storage::PropertyId property) const {
    return accessor_->EdgePropertyIndexReady(property);
  }

  bool VertexPropertyIndexReady(storage::PropertyId property) const {
    return accessor_->VertexPropertyIndexReady(property);
  }

  bool TextIndexExists(const std::string &index_name) const;

  std::vector<storage::TextSearchResult> TextIndexSearch(const std::string &index_name, const std::string &search_query,
                                                         text_search_mode search_mode,
                                                         const storage::TextSearchConfig &config) const;

  std::string TextIndexAggregate(const std::string &index_name, const std::string &search_query,
                                 const std::string &aggregation_query) const;

  std::string TextEdgeIndexAggregate(const std::string &index_name, const std::string &search_query,
                                     const std::string &aggregation_query);

  std::vector<storage::TextEdgeSearchResult> SearchEdgeTextIndex(const std::string &index_name,
                                                                 const std::string &search_query,
                                                                 text_search_mode search_mode,
                                                                 const storage::TextSearchConfig &config) const;

  bool PointIndexExists(storage::LabelId label, storage::PropertyId prop) const;

  std::vector<std::tuple<storage::VertexAccessor, double, double>> VectorIndexSearchOnNodes(
      const std::string &index_name, uint64_t number_of_results, const std::vector<float> &vector);

  std::vector<std::tuple<storage::EdgeAccessor, double, double>> VectorIndexSearchOnEdges(
      const std::string &index_name, uint64_t number_of_results, const std::vector<float> &vector);

  std::vector<storage::VectorIndexInfo> ListAllVectorIndices() const;

  std::vector<storage::VectorEdgeIndexInfo> ListAllVectorEdgeIndices() const;

  std::optional<storage::LabelIndexStats> GetIndexStats(const storage::LabelId &label) const {
    return accessor_->GetIndexStats(label);
  }

  std::optional<storage::LabelPropertyIndexStats> GetIndexStats(
      const storage::LabelId &label, std::span<storage::PropertyPath const> properties) const {
    return accessor_->GetIndexStats(label, properties);
  }

  std::vector<std::pair<storage::LabelId, std::vector<storage::PropertyPath>>> DeleteLabelPropertyIndexStats(
      const storage::LabelId &label) {
    return accessor_->DeleteLabelPropertyIndexStats(label);
  }

  bool DeleteLabelIndexStats(const storage::LabelId &label) { return accessor_->DeleteLabelIndexStats(label); }

  void SetIndexStats(const storage::LabelId &label, const storage::LabelIndexStats &stats) {
    accessor_->SetIndexStats(label, stats);
  }

  void SetIndexStats(const storage::LabelId &label, std::span<storage::PropertyPath const> properties,
                     const storage::LabelPropertyIndexStats &stats) {
    accessor_->SetIndexStats(label, properties, stats);
  }

  int64_t VerticesCount() const { return accessor_->ApproximateVertexCount(); }

  int64_t VerticesCount(storage::LabelId label) const { return accessor_->ApproximateVertexCount(label); }

  int64_t VerticesCount(storage::LabelId label, std::span<storage::PropertyPath const> properties) const {
    return accessor_->ApproximateVertexCount(label, properties);
  }

  int64_t VerticesCount(storage::LabelId label, std::span<storage::PropertyPath const> properties,
                        std::span<storage::PropertyValue const> values) const {
    return accessor_->ApproximateVertexCount(label, properties, values);
  }

  // TODO: rename to ApproximateVertexCount?
  int64_t VerticesCount(storage::LabelId label, std::span<storage::PropertyPath const> properties,
                        std::span<storage::PropertyValueRange const> bounds) const {
    return accessor_->ApproximateVertexCount(label, properties, bounds);
  }

  int64_t VerticesCount(storage::PropertyId property) const { return accessor_->ApproximateVertexCount(property); }

  int64_t VerticesCount(storage::PropertyId property, storage::PropertyValue const &value) const {
    return accessor_->ApproximateVertexCount(property, value);
  }

  int64_t VerticesCount(storage::PropertyId property, std::optional<utils::Bound<storage::PropertyValue>> const &lower,
                        std::optional<utils::Bound<storage::PropertyValue>> const &upper) const {
    return accessor_->ApproximateVertexCount(property, lower, upper);
  }

  std::optional<uint64_t> VerticesPointCount(storage::LabelId label, storage::PropertyId property) const {
    return accessor_->ApproximateVerticesPointCount(label, property);
  }

  std::optional<uint64_t> VerticesVectorCount(std::string_view index_name) const {
    return accessor_->ApproximateVerticesVectorCount(index_name);
  }

  std::optional<uint64_t> VerticesTextCount(std::string_view index_name) const {
    return accessor_->ApproximateVerticesTextCount(index_name);
  }

  std::optional<uint64_t> EdgesTextCount(std::string_view index_name) const {
    return accessor_->ApproximateEdgesTextCount(index_name);
  }

  int64_t EdgesCount() const { return accessor_->ApproximateEdgeCount(); }

  int64_t EdgesCount(storage::EdgeTypeId edge_type) const { return accessor_->ApproximateEdgeCount(edge_type); }

  int64_t EdgesCount(storage::EdgeTypeId edge_type, storage::PropertyId property) const {
    return accessor_->ApproximateEdgeCount(edge_type, property);
  }

  int64_t EdgesCount(storage::EdgeTypeId edge_type, storage::PropertyId property,
                     const storage::PropertyValue &value) const {
    return accessor_->ApproximateEdgeCount(edge_type, property, value);
  }

  int64_t EdgesCount(storage::EdgeTypeId edge_type, storage::PropertyId property,
                     const std::optional<utils::Bound<storage::PropertyValue>> &lower,
                     const std::optional<utils::Bound<storage::PropertyValue>> &upper) const {
    return accessor_->ApproximateEdgeCount(edge_type, property, lower, upper);
  }

  int64_t EdgesCount(storage::PropertyId property) const { return accessor_->ApproximateEdgeCount(property); }

  int64_t EdgesCount(storage::PropertyId property, const storage::PropertyValue &value) const {
    return accessor_->ApproximateEdgeCount(property, value);
  }

  int64_t EdgesCount(storage::PropertyId property, const std::optional<utils::Bound<storage::PropertyValue>> &lower,
                     const std::optional<utils::Bound<storage::PropertyValue>> &upper) const {
    return accessor_->ApproximateEdgeCount(property, lower, upper);
  }

#ifdef MG_ENTERPRISE
  storage::IndicesInfo ListAllIndices() const { return SchemaAccessor().ListAllIndices(); }
#else
  storage::IndicesInfo ListAllIndices() const { return accessor_->ListAllIndices(); }
#endif

  storage::ConstraintsInfo ListAllConstraints() const { return accessor_->ListAllConstraints(); }

  void DropAllIndexes() { accessor_->DropAllIndexes(); }

  void DropAllConstraints() { accessor_->DropAllConstraints(); }

  std::string id() const { return DatabaseName(); }

  auto id_view() const { return DatabaseNameView(); }

  std::expected<void, storage::StorageIndexDefinitionError> CreateIndex(
      storage::LabelId label, storage::CheckCancelFunction cancel_check = storage::neverCancel) {
    return accessor_->CreateIndex(label, cancel_check);
  }

  std::expected<void, storage::StorageIndexDefinitionError> CreateIndex(
      storage::LabelId label, std::vector<storage::PropertyPath> &&properties,
      storage::IndexOrder order = storage::IndexOrder::ASC,
      storage::CheckCancelFunction cancel_check = storage::neverCancel) {
    return accessor_->CreateIndex(label, std::move(properties), order, std::move(cancel_check));
  }

  std::expected<void, storage::StorageIndexDefinitionError> CreateIndex(
      storage::EdgeTypeId edge_type, storage::CheckCancelFunction cancel_check = storage::neverCancel) {
    return accessor_->CreateIndex(edge_type, std::move(cancel_check));
  }

  std::expected<void, storage::StorageIndexDefinitionError> CreateIndex(
      storage::EdgeTypeId edge_type, storage::PropertyId property,
      storage::CheckCancelFunction cancel_check = storage::neverCancel) {
    return accessor_->CreateIndex(edge_type, property, std::move(cancel_check));
  }

  std::expected<void, storage::StorageIndexDefinitionError> CreateGlobalEdgeIndex(
      storage::PropertyId property, storage::CheckCancelFunction cancel_check = storage::neverCancel) {
    return accessor_->CreateGlobalEdgeIndex(property, std::move(cancel_check));
  }

  std::expected<void, storage::StorageIndexDefinitionError> DropIndex(storage::LabelId label) {
    return accessor_->DropIndex(label);
  }

  std::expected<void, storage::StorageIndexDefinitionError> DropIndex(
      storage::LabelId label, std::vector<storage::PropertyPath> &&properties,
      std::optional<storage::IndexOrder> order = std::nullopt) {
    return accessor_->DropIndex(label, std::move(properties), order);
  }

  std::expected<void, storage::StorageIndexDefinitionError> DropIndex(storage::EdgeTypeId edge_type) {
    return accessor_->DropIndex(edge_type);
  }

  std::expected<void, storage::StorageIndexDefinitionError> DropIndex(storage::EdgeTypeId edge_type,
                                                                      storage::PropertyId property) {
    return accessor_->DropIndex(edge_type, property);
  }

  std::expected<void, storage::StorageIndexDefinitionError> DropGlobalEdgeIndex(storage::PropertyId property) {
    return accessor_->DropGlobalEdgeIndex(property);
  }

  std::expected<void, storage::StorageIndexDefinitionError> CreateGlobalVertexIndex(
      storage::PropertyId property, storage::CheckCancelFunction cancel_check = storage::neverCancel) {
    return accessor_->CreateGlobalVertexIndex(property, std::move(cancel_check));
  }

  std::expected<void, storage::StorageIndexDefinitionError> DropGlobalVertexIndex(storage::PropertyId property) {
    return accessor_->DropGlobalVertexIndex(property);
  }

  std::expected<void, storage::StorageIndexDefinitionError> CreatePointIndex(storage::LabelId label,
                                                                             storage::PropertyId property) {
    return accessor_->CreatePointIndex(label, property);
  }

  std::expected<void, storage::StorageIndexDefinitionError> DropPointIndex(storage::LabelId label,
                                                                           storage::PropertyId property) {
    return accessor_->DropPointIndex(label, property);
  }

  std::expected<void, storage::StorageIndexDefinitionError> CreateTextIndex(
      const storage::TextIndexSpec &text_index_info) {
    return accessor_->CreateTextIndex(text_index_info);
  }

  std::expected<void, storage::StorageIndexDefinitionError> DropTextIndex(const std::string &index_name) {
    return accessor_->DropTextIndex(index_name);
  }

  std::expected<void, storage::StorageIndexDefinitionError> CreateTextEdgeIndex(
      const storage::TextEdgeIndexSpec &text_edge_index_info) {
    return accessor_->CreateTextEdgeIndex(text_edge_index_info);
  }

  std::expected<void, storage::StorageIndexDefinitionError> CreateVectorIndex(storage::VectorIndexSpec spec) {
    return accessor_->CreateVectorIndex(std::move(spec));
  }

  std::expected<utils::small_vector<uint64_t>, storage::StorageIndexDefinitionError> GetVectorIndexIdsForVertex(
      storage::Vertex *vertex, storage::PropertyId property) {
    return accessor_->GetVectorIndexIdsForVertex(vertex, property);
  }

  std::expected<void, storage::StorageIndexDefinitionError> DropVectorIndex(std::string_view index_name) {
    return accessor_->DropVectorIndex(index_name);
  }

  std::expected<void, storage::StorageIndexDefinitionError> CreateVectorEdgeIndex(storage::VectorEdgeIndexSpec spec) {
    return accessor_->CreateVectorEdgeIndex(std::move(spec));
  }

  std::expected<void, storage::StorageExistenceConstraintDefinitionError> CreateExistenceConstraint(
      storage::LabelId label, storage::PropertyId property) {
    return accessor_->CreateExistenceConstraint(label, property);
  }

  std::expected<void, storage::StorageExistenceConstraintDroppingError> DropExistenceConstraint(
      storage::LabelId label, storage::PropertyId property) {
    return accessor_->DropExistenceConstraint(label, property);
  }

  std::expected<storage::UniqueConstraints::CreationStatus, storage::StorageUniqueConstraintDefinitionError>
  CreateUniqueConstraint(storage::LabelId label, const std::set<storage::PropertyId> &properties) {
    return accessor_->CreateUniqueConstraint(label, properties);
  }

  storage::UniqueConstraints::DeletionStatus DropUniqueConstraint(storage::LabelId label,
                                                                  const std::set<storage::PropertyId> &properties) {
    return accessor_->DropUniqueConstraint(label, properties);
  }

  std::expected<void, storage::StorageExistenceConstraintDefinitionError> CreateTypeConstraint(
      storage::LabelId label, storage::PropertyId property, storage::TypeConstraintKind type) {
    return accessor_->CreateTypeConstraint(label, property, type);
  }

  std::expected<void, storage::StorageExistenceConstraintDroppingError> DropTypeConstraint(
      storage::LabelId label, storage::PropertyId property, storage::TypeConstraintKind type) {
    return accessor_->DropTypeConstraint(label, property, type);
  }

  void DropGraph() { return accessor_->DropGraph(); }

  auto CreateEnum(std::string_view name, std::span<std::string const> values)
      -> std::expected<storage::EnumTypeId, storage::EnumStorageError> {
    return accessor_->CreateEnum(name, values);
  }

  auto ShowEnums() { return accessor_->ShowEnums(); }

  auto GetEnumValue(std::string_view name, std::string_view value) const
      -> std::expected<storage::Enum, storage::EnumStorageError> {
    return accessor_->GetEnumValue(name, value);
  }

  auto GetEnumValue(std::string_view enum_str) -> std::expected<storage::Enum, storage::EnumStorageError> {
    return accessor_->GetEnumValue(enum_str);
  }

  auto EnumToName(storage::Enum value) const -> std::expected<std::string, storage::EnumStorageError> {
    return accessor_->GetEnumStoreShared().ToString(value);
  }

  auto EnumAlterAdd(std::string_view name, std::string_view value)
      -> std::expected<storage::Enum, storage::EnumStorageError> {
    return accessor_->EnumAlterAdd(name, value);
  }

  auto EnumAlterUpdate(std::string_view name, std::string_view old_value, std::string_view new_value)
      -> std::expected<storage::Enum, storage::EnumStorageError> {
    return accessor_->EnumAlterUpdate(name, old_value, new_value);
  }

  void SetLabelDescription(std::span<std::string const> labels, std::string_view desc) {
    accessor_->SetLabelDescription(labels, desc);
  }

  bool DeleteLabelDescription(std::span<std::string const> labels) { return accessor_->DeleteLabelDescription(labels); }

  std::optional<std::string> GetLabelDescription(std::span<std::string const> labels) const {
    return accessor_->GetLabelDescription(labels);
  }

  void SetEdgeTypeDescription(std::string_view name, std::string_view desc) {
    accessor_->SetEdgeTypeDescription(name, desc);
  }

  bool DeleteEdgeTypeDescription(std::string_view name) { return accessor_->DeleteEdgeTypeDescription(name); }

  std::optional<std::string> GetEdgeTypeDescription(std::string_view name) const {
    return accessor_->GetEdgeTypeDescription(name);
  }

  void SetLabelPropertyDescription(std::span<std::string const> label_qualifier, std::string_view prop_name,
                                   std::string_view desc) {
    accessor_->SetLabelPropertyDescription(label_qualifier, prop_name, desc);
  }

  bool DeleteLabelPropertyDescription(std::span<std::string const> label_qualifier, std::string_view prop_name) {
    return accessor_->DeleteLabelPropertyDescription(label_qualifier, prop_name);
  }

  std::optional<std::string> GetLabelPropertyDescription(std::span<std::string const> label_qualifier,
                                                         std::string_view prop_name) const {
    return accessor_->GetLabelPropertyDescription(label_qualifier, prop_name);
  }

  void SetEdgeTypePropertyDescription(std::string_view edge_type_name, std::string_view prop_name,
                                      std::string_view desc) {
    accessor_->SetEdgeTypePropertyDescription(edge_type_name, prop_name, desc);
  }

  bool DeleteEdgeTypePropertyDescription(std::string_view edge_type_name, std::string_view prop_name) {
    return accessor_->DeleteEdgeTypePropertyDescription(edge_type_name, prop_name);
  }

  std::optional<std::string> GetEdgeTypePropertyDescription(std::string_view edge_type_name,
                                                            std::string_view prop_name) const {
    return accessor_->GetEdgeTypePropertyDescription(edge_type_name, prop_name);
  }

  void SetPropertyDescription(std::string_view prop_name, std::string_view desc) {
    accessor_->SetPropertyDescription(prop_name, desc);
  }

  bool DeletePropertyDescription(std::string_view prop_name) { return accessor_->DeletePropertyDescription(prop_name); }

  std::optional<std::string> GetPropertyDescription(std::string_view prop_name) const {
    return accessor_->GetPropertyDescription(prop_name);
  }

  void SetPropertyValueDescription(std::string_view prop_name, storage::ExternalPropertyValue const &value,
                                   std::string_view desc) {
    accessor_->SetPropertyValueDescription(prop_name, value, desc);
  }

  bool DeletePropertyValueDescription(std::string_view prop_name, storage::ExternalPropertyValue const &value) {
    return accessor_->DeletePropertyValueDescription(prop_name, value);
  }

  std::optional<std::string> GetPropertyValueDescription(std::string_view prop_name,
                                                         storage::ExternalPropertyValue const &value) const {
    return accessor_->GetPropertyValueDescription(prop_name, value);
  }

  void SetEdgeTypePatternDescription(std::span<std::string const> from_labels, std::string_view edge_type_name,
                                     std::span<std::string const> to_labels, std::string_view desc) {
    accessor_->SetEdgeTypePatternDescription(from_labels, edge_type_name, to_labels, desc);
  }

  bool DeleteEdgeTypePatternDescription(std::span<std::string const> from_labels, std::string_view edge_type_name,
                                        std::span<std::string const> to_labels) {
    return accessor_->DeleteEdgeTypePatternDescription(from_labels, edge_type_name, to_labels);
  }

  std::optional<std::string> GetEdgeTypePatternDescription(std::span<std::string const> from_labels,
                                                           std::string_view edge_type_name,
                                                           std::span<std::string const> to_labels) const {
    return accessor_->GetEdgeTypePatternDescription(from_labels, edge_type_name, to_labels);
  }

  void SetEdgeTypePatternPropertyDescription(std::span<std::string const> from_labels, std::string_view edge_type_name,
                                             std::span<std::string const> to_labels, std::string_view prop_name,
                                             std::string_view desc) {
    accessor_->SetEdgeTypePatternPropertyDescription(from_labels, edge_type_name, to_labels, prop_name, desc);
  }

  bool DeleteEdgeTypePatternPropertyDescription(std::span<std::string const> from_labels,
                                                std::string_view edge_type_name, std::span<std::string const> to_labels,
                                                std::string_view prop_name) {
    return accessor_->DeleteEdgeTypePatternPropertyDescription(from_labels, edge_type_name, to_labels, prop_name);
  }

  std::optional<std::string> GetEdgeTypePatternPropertyDescription(std::span<std::string const> from_labels,
                                                                   std::string_view edge_type_name,
                                                                   std::span<std::string const> to_labels,
                                                                   std::string_view prop_name) const {
    return accessor_->GetEdgeTypePatternPropertyDescription(from_labels, edge_type_name, to_labels, prop_name);
  }

  void SetDatabaseDescription(std::string_view desc) { accessor_->SetDatabaseDescription(desc); }

  bool DeleteDatabaseDescription() { return accessor_->DeleteDatabaseDescription(); }

  std::optional<std::string> GetDatabaseDescription() const { return accessor_->GetDatabaseDescription(); }

#ifdef MG_ENTERPRISE
  std::vector<storage::DescriptionEntry> GetAllDescriptions() const { return SchemaAccessor().GetAllDescriptions(); }
#else
  std::vector<storage::DescriptionEntry> GetAllDescriptions() const { return accessor_->GetAllDescriptions(); }
#endif

  auto GetStorageAccessor() const -> storage::Storage::Accessor * { return accessor_; }

#ifdef MG_ENTERPRISE
  // TTL operations - pushed into accessor
  void StartTtl() { accessor_->StartTtl(); }

  void ConfigureTtl(const storage::ttl::TtlInfo &ttl_info) { accessor_->ConfigureTtl(ttl_info); }

  void DisableTtl() { accessor_->DisableTtl(); }

  void StopTtl() { accessor_->StopTtl(); }

  storage::ttl::TtlInfo GetTtlConfig() const { return SchemaAccessor().GetTtlConfig(); }
#endif
};

class SubgraphDbAccessor final {
  DbAccessor db_accessor_;
  Graph *graph_;

 public:
  explicit SubgraphDbAccessor(DbAccessor db_accessor, Graph *graph);

  static SubgraphDbAccessor *MakeSubgraphDbAccessor(DbAccessor *db_accessor, Graph *graph);

  void TrackThreadAllocations(const char *thread_id);

  void TrackCurrentThreadAllocations();

  void UntrackThreadAllocations(const char *thread_id);

  void UntrackCurrentThreadAllocations();

  storage::PropertyId NameToProperty(std::string_view name);

  storage::LabelId NameToLabel(std::string_view name);

  storage::EdgeTypeId NameToEdgeType(std::string_view name);

  const std::string &PropertyToName(storage::PropertyId prop) const;

  const std::string &LabelToName(storage::LabelId label) const;

  const std::string &EdgeTypeToName(storage::EdgeTypeId type) const;

  storage::Result<std::optional<EdgeAccessor>> RemoveEdge(EdgeAccessor *edge);

  storage::Result<EdgeAccessor> InsertEdge(SubgraphVertexAccessor *from, SubgraphVertexAccessor *to,
                                           const storage::EdgeTypeId &edge_type);

  storage::Result<std::optional<std::pair<VertexAccessor, std::vector<EdgeAccessor>>>> DetachRemoveVertex(
      SubgraphVertexAccessor *vertex_accessor);

  storage::Result<std::optional<VertexAccessor>> RemoveVertex(SubgraphVertexAccessor *vertex_accessor);

  SubgraphVertexAccessor InsertVertex();

  VerticesIterable Vertices(storage::View view);

  std::optional<VertexAccessor> FindVertex(storage::Gid gid, storage::View view);

  std::optional<EdgeAccessor> FindEdge(storage::Gid gid, storage::View view);

  std::optional<EdgeAccessor> FindEdge(storage::Gid edge_gid, storage::Gid from_vertex_gid, storage::View view);

  Graph *getGraph() { return graph_; }

  storage::StorageMode GetStorageMode() const noexcept { return db_accessor_.GetStorageMode(); }

  DbAccessor *GetAccessor() { return &db_accessor_; }
};

class VirtualGraphDbAccessor final {
  DbAccessor db_accessor_;
  VirtualGraph *graph_;

 public:
  explicit VirtualGraphDbAccessor(DbAccessor db_accessor, VirtualGraph *graph);

  void TrackCurrentThreadAllocations();

  void UntrackCurrentThreadAllocations();

  storage::PropertyId NameToProperty(std::string_view name);

  storage::LabelId NameToLabel(std::string_view name);

  storage::EdgeTypeId NameToEdgeType(std::string_view name);

  const std::string &PropertyToName(storage::PropertyId prop) const;

  const std::string &LabelToName(storage::LabelId label) const;

  const std::string &EdgeTypeToName(storage::EdgeTypeId type) const;

  [[nodiscard]] std::shared_ptr<const VirtualNode> FindNode(storage::Gid synthetic_gid) const;

  [[nodiscard]] VirtualGraph *getGraph() const { return graph_; }

  storage::StorageMode GetStorageMode() const noexcept { return db_accessor_.GetStorageMode(); }

  DbAccessor *GetAccessor() { return &db_accessor_; }
};

}  // namespace memgraph::query
