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

#include "storage/v2/transaction.hpp"
#include "storage/v2/async_indexer.hpp"
// The label and edge-type snapshots are read here, so those indexes are needed and not just
// their names. The rest arrive with them through the composite.
#include "storage/v2/inmemory/edge_property_index.hpp"
#include "storage/v2/inmemory/edge_type_index.hpp"
#include "storage/v2/inmemory/edge_type_property_index.hpp"
#include "storage/v2/inmemory/label_index.hpp"
#include "storage/v2/inmemory/label_property_index.hpp"
#include "storage/v2/inmemory/vertex_property_index.hpp"

namespace memgraph::storage {

AsyncIndexHelper::AsyncIndexHelper(Config const &config, ActiveIndices const &active_indices,
                                   uint64_t start_timestamp) {
  if (config.salient.items.enable_label_index_auto_creation) {
    label_index_.emplace(AsyncIndexHelper::LabelIndexInfo{
        .existing_ = active_indices.label_->ListIndices(start_timestamp) | ranges::to<LabelSet>});
  }
  if (config.salient.items.enable_edge_type_index_auto_creation) {
    edgetype_index_.emplace(AsyncIndexHelper::EdgeTypeIndexInfo{
        .existing_ = active_indices.edge_type_->ListIndices(start_timestamp) | ranges::to<EdgeTypeSet>});
  }
}

void AsyncIndexHelper::DispatchRequests(AsyncIndexer &async_indexer) {
  // NOLINTNEXTLINE(clang-analyzer-optin.core.EnumCastOutOfRange)
  if (label_index_ && !label_index_->requested_.empty()) {
    for (auto label : label_index_->requested_) {
      async_indexer.Enqueue(label);
    }
  }
  // NOLINTNEXTLINE(clang-analyzer-optin.core.EnumCastOutOfRange)
  if (edgetype_index_ && !edgetype_index_->requested_.empty()) {
    for (auto edge_type : edgetype_index_->requested_) {
      async_indexer.Enqueue(edge_type);
    }
  }
}
}  // namespace memgraph::storage
