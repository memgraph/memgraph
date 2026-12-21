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
#include <unordered_map>
#include <vector>

#include "storage/v2/id_types.hpp"
#include "utils/logging.hpp"

namespace memgraph::storage::durability {

/// The ids a snapshot references, with the kind each was referenced as.
///
/// The mapper section names an id once, which is sound only while one id names one thing. That holds because
/// labels, properties and edge types are numbered from a single sequence. Numbering them separately would let
/// two kinds reach the same id, and a set of bare ids cannot tell that apart from the same id twice: it would
/// write one of the two names and lose the other, in a file that is read back much later.
///
/// Recording the kind is what stops that being silent. The id a caller inserts carries its kind in its type,
/// so nothing has to be passed or remembered, and an id arriving under a second kind fails here.
class UsedIds {
 public:
  void Insert(LabelId id) { Insert(id.AsUint(), Kind::kLabel); }

  void Insert(PropertyId id) { Insert(id.AsUint(), Kind::kProperty); }

  void Insert(EdgeTypeId id) { Insert(id.AsUint(), Kind::kEdgeType); }

  void Merge(UsedIds const &other) {
    for (auto const &[id, kind] : other.ids_) Insert(id, kind);
  }

  size_t Size() const { return ids_.size(); }

  /// The ids in order, which is the order the mapper section writes them in.
  std::vector<uint64_t> Sorted() const {
    std::vector<uint64_t> sorted;
    sorted.reserve(ids_.size());
    for (auto const &[id, _] : ids_) sorted.push_back(id);
    std::ranges::sort(sorted);
    return sorted;
  }

 private:
  enum class Kind : uint8_t { kLabel, kProperty, kEdgeType };

  void Insert(uint64_t id, Kind kind) {
    auto const [it, inserted] = ids_.emplace(id, kind);
    MG_ASSERT(inserted || it->second == kind,
              "Snapshot id {} is used as two kinds, so the mapper section cannot name it once. Labels, properties "
              "and edge types must share one numbering for this section to be written.",
              id);
  }

  std::unordered_map<uint64_t, Kind> ids_;
};

}  // namespace memgraph::storage::durability
