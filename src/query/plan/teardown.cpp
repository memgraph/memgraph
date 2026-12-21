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

#include "query/plan/teardown.hpp"

#include <utility>
#include <vector>

#include "query/plan/operator.hpp"

namespace memgraph::query::plan {

void DetachSubtree(LogicalOperator &root) {
  std::vector<std::shared_ptr<LogicalOperator>> worklist;
  root.DetachChildren(worklist);
  while (!worklist.empty()) {
    auto child = std::move(worklist.back());
    worklist.pop_back();
    // Another plan still refers to this subtree: leave it, and let its last owner
    // detach it. Taking its children here would empty a tree still in use.
    if (child.use_count() > 1) continue;
    child->DetachChildren(worklist);
    // `child` goes out of scope childless, so its destructor recurses no further.
  }
}

void ReleasePlan(std::shared_ptr<LogicalOperator> root) {
  if (!root) return;
  if (root.use_count() == 1) DetachSubtree(*root);
}

}  // namespace memgraph::query::plan
