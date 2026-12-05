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
  // label
  for ([[maybe_unused]] auto const &label : required_indices.label_) {
    if (!label_->IndexReady(label)) return false;
  }

  // label + properties
  for (auto const &[label, properties] : required_indices.label_properties_) {
    if (!label_properties_->IndexReady(label, properties)) return false;
  }

  // edge type
  for (auto const edge_type : required_indices.edge_type_) {
    if (!edge_type_->IndexReady(edge_type)) return false;
  }

  // edge type + property
  for (auto const &[edge_type, property] : required_indices.edge_type_properties_) {
    if (!edge_type_properties_->IndexReady(edge_type, property)) return false;
  }

  // edge property
  for (auto const property : required_indices.edge_property_) {
    if (!edge_property_->IndexReady(property)) return false;
  }

  // vertex property
  for (auto const property : required_indices.vertex_property_) {
    if (!vertex_property_->IndexReady(property)) return false;
  }

  return true;
}

}  // namespace memgraph::storage
