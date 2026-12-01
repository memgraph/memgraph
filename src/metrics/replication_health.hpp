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

#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace memgraph::metrics {

struct ReplicaHealth {
  std::string replica;
  std::string database;
  // "sync", "async" or "strict_sync".
  std::string_view mode;
  // Every state the replica can be in, each flagged true when it is the current one.
  std::vector<std::pair<std::string_view, bool>> states;
  // False when the replica's state was busy, so `states` is not known and its gauges keep their last values.
  bool state_known{true};
  int64_t txns_behind;
};

struct ReplicationHealth {
  bool is_main;
  bool writeable;
  uint64_t registered_replicas;
  std::vector<ReplicaHealth> replicas;
};

}  // namespace memgraph::metrics
