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

#include <algorithm>
#include <cstddef>
#include <numeric>
#include <optional>
#include <utility>

namespace memgraph::query::plan::detail {

/// The caller owns K nonempty key/output slots. Build an index heap only
/// when the first excess row arrives. The root names the worst retained key.
/// Return the payload slot to replace, or no slot to discard this row.
template <class Heap, class Keys, class Key, class Less>
auto ReplaceWorst(Heap &heap, Keys &keys, Key &key, Less less) -> std::optional<std::size_t> {
  const auto before = [&](std::size_t a, std::size_t b) { return less(keys[a], keys[b]); };
  if (heap.empty()) {
    heap.resize(keys.size());
    std::iota(heap.begin(), heap.end(), std::size_t{0});
    std::make_heap(heap.begin(), heap.end(), before);
  }
  const auto slot = heap.front();
  if (!less(key, keys[slot])) return std::nullopt;
  std::pop_heap(heap.begin(), heap.end(), before);
  // Reuse the displaced key's buffer when evaluating the next row.
  std::swap(keys[slot], key);
  std::push_heap(heap.begin(), heap.end(), before);
  return slot;
}

}  // namespace memgraph::query::plan::detail
