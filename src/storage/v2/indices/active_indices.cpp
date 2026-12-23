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

#include "storage/v2/indices/active_indices.hpp"

#include <algorithm>

// Each snapshot is read here rather than in the header, which is what lets a caller hold the
// composite without taking on any index's internals.
#include "storage/v2/inmemory/edge_property_index.hpp"
#include "storage/v2/inmemory/edge_type_index.hpp"
#include "storage/v2/inmemory/edge_type_property_index.hpp"
#include "storage/v2/inmemory/label_index.hpp"
#include "storage/v2/inmemory/label_property_index.hpp"
#include "storage/v2/inmemory/vertex_property_index.hpp"

namespace memgraph::storage {

bool ActiveIndices::CheckIndicesAreReady(IndicesCollection const &required_indices) const {
  auto const ready = [](auto const &indices, auto &&...key) { return indices->IndexReady(key...); };

  return std::ranges::all_of(required_indices.label_, [&](auto const &label) { return ready(label_, label); }) &&
         std::ranges::all_of(required_indices.label_properties_,
                             [&](auto const &entry) {
                               auto const &[label, properties] = entry;
                               return ready(label_properties_, label, properties);
                             }) &&
         std::ranges::all_of(required_indices.edge_type_,
                             [&](auto const edge_type) { return ready(edge_type_, edge_type); }) &&
         std::ranges::all_of(required_indices.edge_type_properties_,
                             [&](auto const &entry) {
                               auto const &[edge_type, property] = entry;
                               return ready(edge_type_properties_, edge_type, property);
                             }) &&
         std::ranges::all_of(required_indices.edge_property_,
                             [&](auto const property) { return ready(edge_property_, property); }) &&
         std::ranges::all_of(required_indices.vertex_property_,
                             [&](auto const property) { return ready(vertex_property_, property); });
}

}  // namespace memgraph::storage
