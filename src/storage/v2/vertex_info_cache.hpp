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
#include "storage/v2/edge_direction.hpp"
#include "storage/v2/edge_ref.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/schema_info_types.hpp"
#include "storage/v2/vertex.hpp"
#include "storage/v2/view.hpp"
#include "utils/small_vector.hpp"

#include <gflags/gflags.h>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <tuple>
#include <vector>

DECLARE_uint64(delta_chain_cache_threshold);

namespace memgraph::storage {

namespace detail {
// TODO: move to a general C++ utility header
template <typename T>
using optref = std::optional<std::reference_wrapper<T>>;
}  // namespace detail

// forward declarations
struct Vertex;
struct Transaction;

/** For vertices with long delta chains, its possible that its expensive
 * to rebuild state for the relevant transaction. This cache is used to
 * store information that would be expensive to repeatedly rebuild.
 *
 * Entries are grouped by the coordinate they were read at, which is the command the read was
 * allowed to see below. An entry at a coordinate at or below the transaction's current command can
 * never change, because every later write lands at or above that coordinate and a read there undoes
 * it. Only the coordinate one above the current command is still open to the command's own writes.
 *
 * The maps are allocated on the first store, so a transaction that never caches
 * carries a single null pointer.
 */
struct VertexInfoCache final {
  VertexInfoCache();
  ~VertexInfoCache();

  // By design would be a mistake to copy the cache
  VertexInfoCache(VertexInfoCache const &) = delete;
  VertexInfoCache &operator=(VertexInfoCache const &) = delete;

  VertexInfoCache(VertexInfoCache &&) noexcept;
  VertexInfoCache &operator=(VertexInfoCache &&) noexcept;

  auto GetExists(BeforeCommand coordinate, Vertex const *vertex) const -> std::optional<bool>;

  void StoreExists(BeforeCommand coordinate, Vertex const *vertex, bool res);

  auto GetDeleted(BeforeCommand coordinate, Vertex const *vertex) const -> std::optional<bool>;

  void StoreDeleted(BeforeCommand coordinate, Vertex const *vertex, bool res);

  void Invalidate(BeforeCommand open, Vertex const *vertex);

  auto GetLabels(BeforeCommand coordinate, Vertex const *vertex) const -> detail::optref<VertexKey const>;

  void StoreLabels(BeforeCommand coordinate, Vertex const *vertex, std::span<LabelId const> res);

  auto GetHasLabel(BeforeCommand coordinate, Vertex const *vertex, LabelId label) const -> std::optional<bool>;

  void StoreHasLabel(BeforeCommand coordinate, Vertex const *vertex, LabelId label, bool res);

  void Invalidate(BeforeCommand open, Vertex const *vertex, LabelId label);

  auto GetProperty(BeforeCommand coordinate, Vertex const *vertex, PropertyId property) const
      -> detail::optref<PropertyValue const>;

  void StoreProperty(BeforeCommand coordinate, Vertex const *vertex, PropertyId property, PropertyValue value);

  auto GetProperties(BeforeCommand coordinate, Vertex const *vertex) const
      -> detail::optref<std::map<PropertyId, PropertyValue> const>;

  void StoreProperties(BeforeCommand coordinate, Vertex const *vertex, std::map<PropertyId, PropertyValue> properties);

  void Invalidate(BeforeCommand open, Vertex const *vertex, PropertyId property_key);

  using EdgeStore = Edges;

  auto GetInEdges(BeforeCommand coordinate, Vertex const *src_vertex, Vertex const *dst_vertex,
                  const std::vector<EdgeTypeId> &edge_types) const -> detail::optref<const EdgeStore>;

  void StoreInEdges(BeforeCommand coordinate, Vertex const *src_vertex, Vertex const *dst_vertex,
                    std::vector<EdgeTypeId> edge_types, EdgeStore in_edges);

  auto GetOutEdges(BeforeCommand coordinate, Vertex const *src_vertex, Vertex const *dst_vertex,
                   const std::vector<EdgeTypeId> &edge_types) const -> detail::optref<const EdgeStore>;

  void StoreOutEdges(BeforeCommand coordinate, Vertex const *src_vertex, Vertex const *dst_vertex,
                     std::vector<EdgeTypeId> edge_types, EdgeStore out_edges);

  auto GetInDegree(BeforeCommand coordinate, Vertex const *vertex) const -> std::optional<std::size_t>;

  void StoreInDegree(BeforeCommand coordinate, Vertex const *vertex, std::size_t in_degree);

  auto GetOutDegree(BeforeCommand coordinate, Vertex const *vertex) const -> std::optional<std::size_t>;

  void StoreOutDegree(BeforeCommand coordinate, Vertex const *vertex, std::size_t out_degree);

  void Invalidate(BeforeCommand open, Vertex const *vertex, EdgeTypeId /*unused*/, EdgeDirection direction);

  /// Drop what no read can ask for once the transaction has moved on to `command`. Entries at the
  /// coordinate it moved to are kept: they answered the newer view a moment ago and answer the older
  /// view now, which is the same set of deltas named two ways.
  void RetireBelow(uint64_t command);

  void Clear();

 private:
  struct EdgeKey;
  struct Caches;
  struct Impl;

  template <typename Fn>
  void ForEachOpen(BeforeCommand open, Fn &&fn);

  std::unique_ptr<Impl> impl_;

  // Helpers
  template <typename Ret, typename Func, typename... Keys>
  friend auto FetchHelper(VertexInfoCache const &caches, Func &&getCache, BeforeCommand coordinate, Keys &&...keys)
      -> std::optional<std::conditional_t<std::is_trivially_copyable_v<Ret>, Ret, std::reference_wrapper<Ret const>>>;

  template <typename Value, typename Func, typename... Keys>
  friend void Store(Value &&value, VertexInfoCache &caches, Func &&getCache, BeforeCommand coordinate, Keys &&...keys);
};
}  // namespace memgraph::storage
