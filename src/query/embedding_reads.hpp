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

#include "query/db_accessor.hpp"
#include "query/plan/read_write_type_checker.hpp"

namespace memgraph::query {

/// Whether a query's reads may leave a vector embedding as a reference to the index holding its
/// coordinates, rather than reading the coordinates themselves.
///
/// A reference answers by reading the record again when something asks for its coordinates, which
/// puts two requirements on the query that holds one. The query must write nothing, because a
/// reference read after a write to the same record answers with what the write left rather than what
/// the read would have seen. And the accessor's snapshot must not move underneath it, which also
/// requires the storage to have the index the reference names.
///
/// A plan classified as touching no graph at all does not qualify, which matters because that is the
/// answer an operator contributes when it names no type. Reading nothing and being unable to say so
/// are not the same, and only the plan that says it reads may hold a reference.
[[nodiscard]] inline bool EmbeddingsMayStayReferences(plan::ReadWriteTypeChecker::RWType rw_type,
                                                      DbAccessor const *dba) {
  return dba != nullptr && rw_type == plan::ReadWriteTypeChecker::RWType::R && dba->CanHoldLazyVectorRefs();
}

}  // namespace memgraph::query
