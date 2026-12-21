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

#include <bit>
#include <cmath>
#include <cstddef>
#include <optional>

#include "storage/v2/property_value.hpp"

namespace memgraph::query::plan {

/// The bucket a list of `size` elements falls in: the bit width of its size, so 0 for an empty list.
inline int ListLengthBucket(std::size_t size) { return std::bit_width(size); }

/// The bucket of a parameter value: absent unless it is a list, so a null or scalar never splits a plan-cache entry.
inline std::optional<int> ListLengthBucket(storage::ExternalPropertyValue const &value) {
  if (!value.IsAnyList()) return std::nullopt;
  return ListLengthBucket(value.ListSize());
}

/// The length a bucket stands for: its upper end, 2^b - 1, which no list in it exceeds.
inline double BucketUpper(int bucket) { return std::ldexp(1.0, bucket) - 1.0; }

}  // namespace memgraph::query::plan
