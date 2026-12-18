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

#include <map>
#include <set>
#include <vector>

#include "storage/v2/edge_ref.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/property_value.hpp"
#include "utils/bound.hpp"

namespace memgraph::storage {

struct ActiveIndicesUpdater;
struct Transaction;
struct Vertex;
struct Edge;

struct EdgeTypePropertyIndexActiveIndices;

// Defined beside the skip lists it is made of, so a caller naming it here takes on none of them.
class EdgeTypePropertyIndex;
struct EdgeTypePropertyIndexAbortProcessor;
using EdgeTypePropertyIndexAbortableInfo =
    std::map<std::pair<EdgeTypeId, PropertyId>, std::vector<std::tuple<Vertex *, Vertex *, Edge *, PropertyValue>>>;

/// Which edge types and properties are indexed. Both are sorted, so looking one up is a binary
/// search rather than a map built for every abort.
struct EdgeTypePropertyIndexed {
  std::vector<std::pair<EdgeTypeId, PropertyId>> keys;
  std::vector<PropertyId> properties;
};

struct EdgeTypePropertyIndexAbortProcessor {
  EdgeTypePropertyIndexAbortProcessor() = default;

  explicit EdgeTypePropertyIndexAbortProcessor(EdgeTypePropertyIndexed const &indexed) : indexed_{&indexed} {}

  /// Borrowed from the set of indexes the aborting transaction holds for its whole life.
  EdgeTypePropertyIndexed const *indexed_{nullptr};

  void CollectOnPropertyChange(EdgeTypeId edge_type, PropertyId property, Vertex *from_vertex, Vertex *to_vertex,
                               Edge *edge, PropertyValue value);

  bool IsInteresting(PropertyId id) const;

  bool IsInteresting(EdgeTypeId edge_type, PropertyId property) const;

  EdgeTypePropertyIndexAbortableInfo cleanup_collection_;
};

}  // namespace memgraph::storage
