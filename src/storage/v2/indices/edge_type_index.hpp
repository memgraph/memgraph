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
#include <cstdint>
#include <map>
#include <memory>
#include <span>
#include <tuple>
#include <variant>
#include <vector>

#include "storage/v2/edge_ref.hpp"
#include "storage/v2/id_types.hpp"

namespace memgraph::storage {

struct ActiveIndicesUpdater;
struct Transaction;
struct Vertex;

struct EdgeTypeIndexActiveIndices;
struct EdgeTypeIndexAbortProcessor;
using EdgeTypeIndexAbortableInfo = std::map<EdgeTypeId, std::vector<std::tuple<Vertex *, Vertex *, EdgeRef>>>;

// The index itself and the snapshot of it a transaction reads are declared where they are defined,
// which is beside the skip lists they are made of. This header carries what a caller can use
// without knowing any of that: the abort collection, and the name of the snapshot type, which is
// held by shared_ptr and so needs no more than a declaration.
class EdgeTypeIndex;

struct EdgeTypeIndexAbortProcessor {
  EdgeTypeIndexAbortProcessor() = default;

  explicit EdgeTypeIndexAbortProcessor(std::span<EdgeTypeId const> indexed) : indexed_{indexed} {}

  void CollectOnEdgeRemoval(EdgeTypeId edge_type, Vertex *from_vertex, Vertex *to_vertex, EdgeRef edge);

  bool IsInteresting(EdgeTypeId edge_type) const;

  /// Borrowed from the set of indexes the aborting transaction holds for its whole life. Sorted,
  /// so looking one up is a binary search rather than a map built for every abort.
  std::span<EdgeTypeId const> indexed_;
  EdgeTypeIndexAbortableInfo cleanup_collection_;
};

}  // namespace memgraph::storage
