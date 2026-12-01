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
/// A reference answers by reading the record again when something asks for its coordinates, so it
/// is good only while that second read answers as the first would have. Two things are asked for
/// here. The plan must only read, because a reference resolved after a write to the same record
/// answers with what the write left rather than what the read would have seen. And the accessor
/// must be able to hold one, which `DbAccessor::CanHoldLazyVectorRefs` decides.
[[nodiscard]] inline bool EmbeddingsMayStayReferences(plan::ReadWriteTypeChecker::RWType rw_type,
                                                      DbAccessor const *dba) {
  return dba != nullptr && rw_type == plan::ReadWriteTypeChecker::RWType::R && dba->CanHoldLazyVectorRefs();
}

}  // namespace memgraph::query
