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
#include <span>

#include "storage/v2/vertex.hpp"
#include "storage/v2/vertex_accessor.hpp"

namespace memgraph::storage {

struct ActiveIndicesUpdater;
struct LabelIndexActiveIndices;

// Defined beside the skip lists it is made of, so a caller naming it here takes on none of them.
class LabelIndex;
struct LabelIndexAbortProcessor;
using LabelIndexAbortableInfo = std::map<LabelId, std::vector<Vertex *>>;

struct LabelIndexAbortProcessor {
  explicit LabelIndexAbortProcessor() = default;

  explicit LabelIndexAbortProcessor(std::span<LabelId const> indexed) : indexed_{indexed} {}

  void CollectOnLabelRemoval(LabelId label, Vertex *vertex) {
    if (IsInteresting(label)) {
      cleanup_collection_[label].emplace_back(vertex);  // TODO (ivan): check that this is sorted
    }
  }

  bool IsInteresting(LabelId label) const { return std::ranges::binary_search(indexed_, label); }

  /// Borrowed from the set of indexes the aborting transaction holds for its whole life; copying
  /// it for every abort is the cost this avoids.
  std::span<LabelId const> indexed_;
  LabelIndexAbortableInfo cleanup_collection_;
};

}  // namespace memgraph::storage
