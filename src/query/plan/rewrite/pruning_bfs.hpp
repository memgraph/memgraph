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

namespace memgraph::query {
class SymbolTable;
}  // namespace memgraph::query

namespace memgraph::query::plan {

class LogicalOperator;
class ExpandVariable;

/// Whether @p expansion's filter lambda leaves a pruning BFS able to check every arrival of the
/// closed walk it settles the source over. An arrival is an edge together with the vertex crossing
/// it led to, which is the pair a filter lambda is handed and admits or rejects.
///
/// Crossing edges either way, that walk doubles back along the branch it met, crossing each of
/// that branch's edges towards the vertex at its other end. So it makes arrivals the forward
/// search never checked, the last of them at the source, which nothing checks anywhere. A lambda
/// reading the inner node rejects one of those and the walk no longer stands; a lambda reading
/// only the inner edge and the row holds the value the search admitted the edge on, and it does.
/// Following edges one way doubles back along nothing, so any lambda is safe there.
///
/// Only a rewrite holds the symbol table this needs, so the cursor asserts it rather than
/// settling it.
bool FilterLambdaPermitsPruning(ExpandVariable const &expansion, SymbolTable const &symbol_table);

/// Marks the variable-length expansions a pruning BFS may replace. Which of the
/// two runs is settled by the cursor, the only one that can read the bound, so a
/// mark is not a promise that pruning happens and nothing may read it as one.
///
/// The deduplication a mark depends on has to stay in the plan whatever the
/// cursor settles on, and earns its place besides: it spans input rows, where
/// pruning reaches only within one.
std::unique_ptr<LogicalOperator> RewriteWithPruningBFS(std::unique_ptr<LogicalOperator> root_op,
                                                       SymbolTable const *symbol_table);

}  // namespace memgraph::query::plan
