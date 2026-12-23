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

struct EdgePropertyIndexActiveIndices;

// Defined beside the skip lists it is made of, so a caller naming it here takes on none of them.
class EdgePropertyIndex;
struct EdgePropertyIndexAbortProcessor;
using EdgePropertyIndexAbortableInfo =
    std::map<PropertyId, std::vector<std::tuple<PropertyValue, Vertex *, Vertex *, Edge *, EdgeTypeId>>>;

struct EdgePropertyIndexAbortProcessor {
  EdgePropertyIndexAbortProcessor() = default;

  explicit EdgePropertyIndexAbortProcessor(std::span<PropertyId const> indexed) : indexed_{indexed} {}

  /// Borrowed; see EdgeTypeIndexAbortProcessor::indexed_.
  std::span<PropertyId const> indexed_;

  void CollectOnPropertyChange(EdgeTypeId edge_type, PropertyId property, Vertex *from_vertex, Vertex *to_vertex,
                               Edge *edge, PropertyValue value);

  EdgePropertyIndexAbortableInfo cleanup_collection_;
  bool IsInteresting(PropertyId property) const;
};

}  // namespace memgraph::storage
