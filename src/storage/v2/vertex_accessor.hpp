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

#include <optional>

#include "storage/v2/expanded_edges.hpp"
#include "storage/v2/result.hpp"
#include "storage/v2/schema_info_types.hpp"
#include "storage/v2/vertex.hpp"

#include "storage/v2/config.hpp"
#include "storage/v2/edge_direction.hpp"
#include "storage/v2/embedding_read.hpp"
#include "storage/v2/hops_limit.hpp"
#include "storage/v2/view.hpp"
#include "utils/small_vector.hpp"

namespace memgraph::storage {

class EdgeAccessor;
class OrderedPropertyPaths;
class Storage;
struct Constraints;
struct Indices;
struct EdgesVertexAccessorResult;
struct Transaction;
using edge_store = Edges;

class VertexAccessor final {
 private:
  friend class Storage;

  static int64_t HandleExpansionsWithoutEdgeTypes(edge_store &result_edges, const edge_store &edges,
                                                  HopsLimit *hops_limit);

  static int64_t HandleExpansionsWithEdgeTypes(edge_store &result_edges, const edge_store &edges,
                                               const std::vector<EdgeTypeId> &edge_types,
                                               const VertexAccessor *destination, HopsLimit *hops_limit);

 public:
  VertexAccessor(Vertex *vertex, Storage *storage, Transaction *transaction, bool for_deleted = false)
      : vertex_(vertex), storage_(storage), transaction_(transaction), for_deleted_(for_deleted) {}

  static std::optional<VertexAccessor> Create(Vertex *vertex, Storage *storage, Transaction *transaction,
                                              BeforeCommand coordinate);
  static std::optional<VertexAccessor> Create(Vertex *vertex, Storage *storage, Transaction *transaction, View view);

  static bool IsVisible(Vertex const *vertex, Transaction const *transaction, BeforeCommand coordinate);
  static bool IsVisible(Vertex const *vertex, Transaction const *transaction, View view);

  /// @return true if the object is visible from the current transaction
  bool IsVisible(BeforeCommand coordinate) const;
  bool IsVisible(View view) const;

  /// Add a label and return `true` if insertion took place.
  /// `false` is returned if the label already existed.
  /// @throw std::bad_alloc
  Result<bool> AddLabel(LabelId label);

  /// Remove a label and return `true` if deletion took place.
  /// `false` is returned if the vertex did not have a label already.
  /// @throw std::bad_alloc
  Result<bool> RemoveLabel(LabelId label);

  Result<bool> HasLabel(LabelId label, BeforeCommand coordinate) const;
  Result<bool> HasLabel(LabelId label, View view) const;

  /// Whether the vertex carries any label, which is all the `%` label wildcard asks. Reads the labels in
  /// place when no delta applies, so it need not build the set to find it non-empty.
  Result<bool> HasAnyLabel(BeforeCommand coordinate) const;
  Result<bool> HasAnyLabel(View view) const;

  /// @throw std::bad_alloc
  /// @throw std::length_error if the resulting vector exceeds
  ///        std::vector::max_size().
  Result<VertexKey> Labels(BeforeCommand coordinate) const;
  Result<VertexKey> Labels(View view) const;

  /// Set a property value and return the old value.
  /// @throw std::bad_alloc
  Result<PropertyValue> SetProperty(PropertyId property, const PropertyValue &new_value) const;

  /// Set property values only if property store is empty. Returns `true` if successully set all values,
  /// `false` otherwise.
  /// @throw std::bad_alloc
  Result<bool> InitProperties(std::map<storage::PropertyId, storage::PropertyValue> &properties) const;

  Result<std::vector<std::tuple<PropertyId, PropertyValue, PropertyValue>>> UpdateProperties(
      std::map<storage::PropertyId, storage::PropertyValue> &properties) const;

  /// Remove all properties and return the values of the removed properties.
  /// @throw std::bad_alloc
  Result<std::map<PropertyId, PropertyValue>> ClearProperties();

  /// @throw std::bad_alloc
  Result<PropertyValue> GetProperty(PropertyId property, View view) const;

  /// Like GetProperty, naming which of this transaction's own commands the read may see rather than
  /// choosing between this command and the one before it.
  ///
  /// Does not use the transaction's delta-chain cache, which is keyed by view. What that cache
  /// should be keyed by once a read can name any coordinate is an open question, so this replays
  /// the chain every time and is not yet a path to read a hot vertex through.
  Result<PropertyValue> GetProperty(PropertyId property, BeforeCommand coordinate) const;

  /// Like GetProperty, with `EmbeddingRead::Reference` for one property.
  /// @throw std::bad_alloc
  Result<PropertyValue> GetPropertyCompact(PropertyId property, View view) const;

  /// Fill `out` with the numeric list visible at `view` (index-backed or plain); false if it is not a numeric list.
  bool GetVectorInto(PropertyId property, View view, std::vector<float> &out) const;

 private:
  /// For kCompact, a non-null `on_locked(const PropertyValue &)` sees the raw value under the vertex lock.
  template <bool kCompact, typename OnLocked>
  Result<PropertyValue> GetPropertyImpl(PropertyId property, BeforeCommand coordinate, OnLocked &&on_locked) const;

  template <bool kCompact>
  Result<std::map<PropertyId, PropertyValue>> PropertiesImpl(BeforeCommand coordinate) const;

 public:
  /// Returns the size of the encoded vertex property in bytes.
  Result<uint64_t> GetPropertySize(PropertyId property, View view) const;

  /// @throw std::bad_alloc
  Result<std::map<PropertyId, PropertyValue>> Properties(BeforeCommand coordinate) const;
  Result<std::map<PropertyId, PropertyValue>> Properties(View view) const;

  /// Like Properties, with `EmbeddingRead::Reference` for every property at once.
  /// @throw std::bad_alloc
  Result<std::map<PropertyId, PropertyValue>> PropertiesCompact(View view) const;

  /// Reads `ordered_properties` into `out`, one slot each, in one pass over the record. A property
  /// the vertex does not carry reads as Null, so the slots line up whatever it holds, and a buffer
  /// kept between rows reads a row without allocating.
  ///
  /// `kEmbeddings` says what to do with a property held in a vector index, and whoever turns the
  /// slots into values has to be given the same answer: see `EmbeddingRead`.
  template <EmbeddingRead kEmbeddings>
  Result<void> ReadPropertyValues(OrderedPropertyPaths const &ordered_properties, std::span<PropertyValue> out,
                                  BeforeCommand coordinate) const;

  template <EmbeddingRead kEmbeddings>
  Result<void> ReadPropertyValues(OrderedPropertyPaths const &ordered_properties, std::span<PropertyValue> out,
                                  View view) const;

  /// Properties of this vertex that are backed by a vector index, given its (view-consistent) labels.
  std::vector<PropertyId> VectorIndexedProperties(std::span<LabelId const> labels) const;

  auto BuildResultOutEdges(edge_store const &out_edges) const;

  auto BuildResultInEdges(edge_store const &out_edges) const;

  auto BuildResultWithDisk(edge_store const &in_memory_edges, std::vector<EdgeAccessor> const &disk_edges, View view,
                           const std::string &mode) const;

  /// @throw std::bad_alloc
  /// @throw std::length_error if the resulting vector exceeds
  ///        std::vector::max_size().
  Result<EdgesVertexAccessorResult> InEdges(View view, const std::vector<EdgeTypeId> &edge_types = {},
                                            const VertexAccessor *destination = nullptr,
                                            HopsLimit *hops_limit = nullptr) const;

  /// @throw std::bad_alloc
  /// @throw std::length_error if the resulting vector exceeds
  ///        std::vector::max_size().
  Result<EdgesVertexAccessorResult> OutEdges(View view, const std::vector<EdgeTypeId> &edge_types = {},
                                             const VertexAccessor *destination = nullptr,
                                             HopsLimit *hops_limit = nullptr) const;

  Result<size_t> InDegree(BeforeCommand coordinate) const;
  Result<size_t> InDegree(View view) const;

  Result<size_t> OutDegree(BeforeCommand coordinate) const;
  Result<size_t> OutDegree(View view) const;

  Gid Gid() const noexcept { return vertex_->gid; }

  bool operator==(const VertexAccessor &other) const noexcept {
    return vertex_ == other.vertex_ && transaction_ == other.transaction_;
  }

  bool operator!=(const VertexAccessor &other) const noexcept { return !(*this == other); }

  Vertex *vertex_;
  Storage *storage_;
  Transaction *transaction_;

  // if the accessor was created for a deleted vertex.
  // Accessor behaves differently for some methods based on this
  // flag.
  // E.g. If this field is set to true, GetProperty will return the property of the node
  // even though the node is deleted.
  // All the write operations, and operators used for traversal (e.g. InEdges) will still
  // return an error if it's called for a deleted vertex.
  bool for_deleted_{false};
};

static_assert(std::is_trivially_copyable_v<memgraph::storage::VertexAccessor>,
              "storage::VertexAccessor must be trivially copyable!");

struct EdgesVertexAccessorResult {
  ExpandedEdges edges;

  /// How many edges a hops limit was charged for. Reading from memory, an expansion naming an edge
  /// type or a destination looks at every edge the vertex has, so this counts more than came back.
  /// The disk engine filters as it reads, so on its read-only path it is the number returned.
  int64_t expanded_count;
};

}  // namespace memgraph::storage

namespace std {
template <>
struct hash<memgraph::storage::VertexAccessor> {
  size_t operator()(const memgraph::storage::VertexAccessor &v) const noexcept { return v.Gid().AsUint(); }
};
}  // namespace std
