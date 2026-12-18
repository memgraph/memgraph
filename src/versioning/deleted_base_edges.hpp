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

#ifndef MG_ENTERPRISE
#error "versioning/deleted_base_edges.hpp is enterprise-only"
#endif

#include <algorithm>
#include <cstddef>

#include <boost/container/small_vector.hpp>

#include "storage/v2/edge_ref.hpp"

namespace memgraph::versioning {

// The base edges of one expansion that the branch deleted, as the EdgeRefs the base's adjacency holds: a handful is
// searched linearly, a hub's many are sorted once.
class DeletedBaseEdges {
 public:
  bool empty() const noexcept { return refs_.empty(); }

  void Add(storage::EdgeRef ref) { refs_.push_back(ref); }

  // After the last Add.
  void Seal() {
    if (refs_.size() <= kLinearMax) return;
    std::ranges::sort(refs_);
    sorted_ = true;
  }

  bool Contains(storage::EdgeRef ref) const noexcept {
    if (sorted_) return std::ranges::binary_search(refs_, ref);
    return std::ranges::find(refs_, ref) != refs_.end();
  }

 private:
  static constexpr size_t kLinearMax = 8;

  boost::container::small_vector<storage::EdgeRef, kLinearMax> refs_;
  bool sorted_{false};
};

}  // namespace memgraph::versioning
