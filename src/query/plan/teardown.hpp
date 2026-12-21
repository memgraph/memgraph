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

#include <memory>

namespace memgraph::query::plan {

class LogicalOperator;

/// Releases everything below `root`, leaving `root` childless.
///
/// Operators hold their children by `shared_ptr`, so dropping a plan the ordinary way
/// costs one stack frame per operator and a long enough plan exhausts the stack while
/// being destroyed. This walks the tree over an explicit worklist instead. A child the
/// operator is not the last owner of is left alone, so a subtree another plan shares
/// survives.
///
/// Safe to call on an operator that has already been detached.
void DetachSubtree(LogicalOperator &root);

/// Releases a whole plan, root included, without a frame per operator.
void ReleasePlan(std::shared_ptr<LogicalOperator> root);

}  // namespace memgraph::query::plan
