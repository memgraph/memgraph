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

#include "storage/v2/edge.hpp"
#include "storage/v2/edge_ref.hpp"
#include "storage/v2/embedding_read.hpp"
#include "storage/v2/result.hpp"
#include "storage/v2/view.hpp"

namespace memgraph::storage {

struct Vertex;
class VertexAccessor;
class OrderedPropertyPaths;
struct Indices;
struct Constraints;
class Storage;
struct Transaction;

class EdgeAccessor final {
 private:
  friend class Storage;

  /// GetProperty's body. A non-null `on_resolved(const PropertyValue &)` runs with the MVCC-resolved value
  /// while the edge's shared lock is still held; with nullptr the lock is released before delta resolution.
  template <bool kCompact, typename OnResolved>
  Result<PropertyValue> GetPropertyImpl(PropertyId property, View view, OnResolved &&on_resolved) const;

  template <bool kCompact>
  Result<std::map<PropertyId, PropertyValue>> PropertiesImpl(View view) const;

 public:
  EdgeAccessor(EdgeRef edge, EdgeTypeId edge_type, Vertex *from_vertex, Vertex *to_vertex, Storage *storage,
               Transaction *transaction, bool for_deleted = false)
      : edge_(edge),
        from_vertex_(from_vertex),
        to_vertex_(to_vertex),
        storage_(storage),
        transaction_(transaction),
        edge_type_(edge_type),
        for_deleted_(for_deleted) {}

  static std::optional<EdgeAccessor> Create(EdgeRef edge, EdgeTypeId edge_type, Vertex *from_vertex, Vertex *to_vertex,
                                            Storage *storage, Transaction *transaction, View view,
                                            bool for_deleted = false);

  bool IsDeleted() const;

  /// @return true if the object is visible from the current transaction
  bool IsVisible(View view) const;

  // Defined inline at the end of storage/v2/vertex_accessor.hpp under MG_ENTERPRISE, else in edge_accessor.cpp.
  VertexAccessor FromVertex() const;

  VertexAccessor ToVertex() const;

  /// When edge is deleted and you are accessing To vertex
  /// for_deleted_ flag will in this case be updated properly
  VertexAccessor DeletedEdgeFromVertex() const;

  /// When edge is deleted and you are accessing To vertex
  /// for_deleted_ flag will in this case be updated properly
  VertexAccessor DeletedEdgeToVertex() const;

  EdgeTypeId EdgeType() const { return edge_type_; }

  /// Set a property value and return the old value.
  /// @throw std::bad_alloc
  Result<storage::PropertyValue> SetProperty(PropertyId property, const PropertyValue &value);

  /// Set property values only if property store is empty. Returns `true` if successully set all values,
  /// `false` otherwise.
  /// @throw std::bad_alloc
  Result<bool> InitProperties(std::map<storage::PropertyId, storage::PropertyValue> &properties);

  Result<std::vector<std::tuple<PropertyId, PropertyValue, PropertyValue>>> UpdateProperties(
      std::map<storage::PropertyId, storage::PropertyValue> &properties) const;

  /// Remove all properties and return old values for each removed property.
  /// @throw std::bad_alloc
  Result<std::map<PropertyId, PropertyValue>> ClearProperties();

  /// @throw std::bad_alloc
  Result<PropertyValue> GetProperty(PropertyId property, View view) const;

  /// Like GetProperty, with `EmbeddingRead::Reference` for one property.
  /// @throw std::bad_alloc
  Result<PropertyValue> GetPropertyCompact(PropertyId property, View view) const;

  /// Returns the size of the encoded edge property in bytes.
  Result<uint64_t> GetPropertySize(PropertyId property, View view) const;

  /// @throw std::bad_alloc
  Result<std::map<PropertyId, PropertyValue>> Properties(View view) const;

  /// Like Properties, with `EmbeddingRead::Reference` for every property at once.
  /// @throw std::bad_alloc
  Result<std::map<PropertyId, PropertyValue>> PropertiesCompact(View view) const;

  /// Reads `ordered_properties` into `out`, one slot each, in one pass over the record. A property
  /// the edge does not carry reads as Null, so the slots line up whatever it holds, and a buffer
  /// kept between rows reads a row without allocating.
  ///
  /// Configured without properties on edges, every slot reads Null, as asking one at a time does.
  ///
  /// `kEmbeddings` says what to do with a property held in a vector index, and whoever turns the
  /// slots into values has to be given the same answer: see `EmbeddingRead`.
  template <EmbeddingRead kEmbeddings>
  Result<void> ReadPropertyValues(OrderedPropertyPaths const &ordered_properties, std::span<PropertyValue> out,
                                  View view) const;

  /// Properties of this edge that are backed by a vector index.
  std::vector<PropertyId> VectorIndexedProperties() const;

  /// Materialize into `out` the numeric-list value the MVCC read at `view` yields (index-backed or plain);
  /// false if that value is not a numeric list.
  bool GetVectorInto(PropertyId property, View view, std::vector<float> &out) const;

  auto GidPropertiesOnEdges() const -> Gid { return edge_.ptr->gid; }

  auto GidNoPropertiesOnEdges() const -> Gid { return edge_.gid; }

  /// Reads the storage config, so it cannot be defined here, but an edge's Gid
  /// does not change once the edge exists.
  [[gnu::pure]] Gid Gid() const noexcept;

#ifdef MG_ENTERPRISE
  // Whether any branch has ever touched this edge (monotonic); false without properties_on_edges.
  bool MaybeBranchedHint() const;
#endif

  /// Whether both ends of this edge are the one vertex, which the query layer calls a self-loop.
  /// Such an edge is in both of that vertex's edge lists, so a reader of the two has to decide
  /// what the second copy means to it.
  bool IsCycle() const { return from_vertex_ == to_vertex_; }

  bool operator==(const EdgeAccessor &other) const noexcept {
    return edge_ == other.edge_ && transaction_ == other.transaction_;
  }

  bool operator!=(const EdgeAccessor &other) const noexcept { return !(*this == other); }

  EdgeRef edge_;
  Vertex *from_vertex_;
  Vertex *to_vertex_;
  Storage *storage_;
  Transaction *transaction_;
  EdgeTypeId edge_type_;
  // if the accessor was created for a deleted edge.
  // Accessor behaves differently for some methods based on this
  // flag.
  // E.g. If this field is set to true, GetProperty will return the property of the edge
  // even though the edge is deleted.
  // All the write operations will still return an error if it's called for a deleted edge.
  bool for_deleted_{false};
};

}  // namespace memgraph::storage

static_assert(std::is_trivially_copyable_v<memgraph::storage::EdgeAccessor>,
              "storage::EdgeAccessor must be trivially copyable!");

namespace std {
template <>
struct hash<memgraph::storage::EdgeAccessor> {
  size_t operator()(const memgraph::storage::EdgeAccessor &e) const { return e.Gid().AsUint(); }
};
}  // namespace std

#ifdef MG_ENTERPRISE
#include "storage/v2/vertex_accessor.hpp"  // IWYU pragma: keep
#endif
