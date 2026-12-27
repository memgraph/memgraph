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
#include <limits>

namespace memgraph::storage::durability {

// "No retention floor": retention behaves as without historical recovery. Floor 0 is a valid value.
inline constexpr uint64_t kNoRetentionFloor = std::numeric_limits<uint64_t>::max();

// The durable timestamp a branch forked at `durable_fork_ts` still needs recoverable: one below it, clamped at 0.
constexpr uint64_t RecoverableBelow(uint64_t durable_fork_ts) { return durable_fork_ts == 0 ? 0 : durable_fork_ts - 1; }

}  // namespace memgraph::storage::durability
