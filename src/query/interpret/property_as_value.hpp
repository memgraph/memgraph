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

#include <utility>

#include "query/typed_value.hpp"
#include "storage/v2/embedding_read.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/name_id_mapper.hpp"
#include "storage/v2/view.hpp"
#include "utils/memory.hpp"

namespace memgraph::query {

/// What a read of a property needs in order to hand the value back the way the query asked for it.
struct PropertyValueContext {
  /// The view the read was made at, which a reference has to be read at too for it to answer what
  /// the read would have.
  storage::View view;
  storage::NameIdMapper *names;
  utils::MemoryResource *memory;
};

/// The value a read of `property` on `record` yields, and the one place a reference to an indexed
/// property is made.
///
/// Every read that may have been given a reference comes through here. One that skips it answers
/// with an embedding of nothing, the coordinates having been left in the index. A read given the
/// coordinates themselves hands back the same value either way.
///
/// `kEmbeddings` is the answer the read itself was given. It is a parameter rather than a field of
/// the context because it belongs to the read: no value can be asked which read produced it, so
/// nothing here could check a field against the value in hand.
template <storage::EmbeddingRead kEmbeddings, class TRecordAccessor, class TPropertyValue>
TypedValue PropertyAsValue(TPropertyValue &&raw, TRecordAccessor const &record, storage::PropertyId property,
                           PropertyValueContext const &value_context) {
  if constexpr (kEmbeddings == storage::EmbeddingRead::Reference) {
    if (raw.IsVectorIndexId()) {
      return TypedValue(VectorRefValue{record.impl_, property, value_context.view}, value_context.memory);
    }
  }
  return TypedValue(std::forward<TPropertyValue>(raw), value_context.names, value_context.memory);
}

}  // namespace memgraph::query
