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

#include "storage/v2/inmemory/edge_property_index.hpp"
#include "storage/v2/inmemory/edge_type_index.hpp"
#include "storage/v2/inmemory/edge_type_property_index.hpp"

namespace memgraph::storage {

class EdgeTypeIndex;

class EdgesIterable final {
  enum class Type { BY_EDGE_TYPE_IN_MEMORY, BY_EDGE_TYPE_PROPERTY_IN_MEMORY, BY_EDGE_PROPERTY_IN_MEMORY };

  Type type_;

  union {
    EdgeTypeIndex::Iterable in_memory_edges_by_edge_type_;
    EdgeTypePropertyIndex::Iterable in_memory_edges_by_edge_type_property_;
    EdgePropertyIndex::Iterable in_memory_edges_by_edge_property_;
  };

  void Destroy() noexcept;

 public:
  explicit EdgesIterable(EdgeTypeIndex::Iterable);
  explicit EdgesIterable(EdgeTypePropertyIndex::Iterable);
  explicit EdgesIterable(EdgePropertyIndex::Iterable);

  EdgesIterable(const EdgesIterable &) = delete;
  EdgesIterable &operator=(const EdgesIterable &) = delete;

  EdgesIterable(EdgesIterable &&) noexcept;
  EdgesIterable &operator=(EdgesIterable &&) noexcept;

  ~EdgesIterable();

  class Iterator final {
    Type type_;

    union {
      EdgeTypeIndex::Iterable::Iterator in_memory_edges_by_edge_type_;
      EdgeTypePropertyIndex::Iterable::Iterator in_memory_edges_by_edge_type_property_;
      EdgePropertyIndex::Iterable::Iterator in_memory_edges_by_edge_property_;
    };

    void Destroy() noexcept;

   public:
    explicit Iterator(EdgeTypeIndex::Iterable::Iterator);
    explicit Iterator(EdgeTypePropertyIndex::Iterable::Iterator);
    explicit Iterator(EdgePropertyIndex::Iterable::Iterator);

    Iterator(const Iterator &);
    Iterator &operator=(const Iterator &);

    Iterator(Iterator &&) noexcept;
    Iterator &operator=(Iterator &&) noexcept;

    ~Iterator();

    EdgeAccessor const &operator*() const;

    Iterator &operator++();

    bool operator==(const Iterator &other) const;

    bool operator!=(const Iterator &other) const { return !(*this == other); }
  };

  Iterator begin();
  Iterator end();
};

}  // namespace memgraph::storage
