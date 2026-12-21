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

#include "query/plan/cursor_teardown.hpp"

#include <utility>
#include <vector>

namespace memgraph::query::plan {

namespace {

struct Deferred {
  Cursor *cursor;
  void (*destroy)(Cursor *, std::pmr::memory_resource *);
  std::pmr::memory_resource *resource;
};

// Per thread, because a cursor chain is torn down by whichever thread holds it and two
// threads tearing down at once must not share a queue.
thread_local std::vector<Deferred> deferred;
thread_local bool draining = false;

}  // namespace

void DestroyCursorWithoutNesting(Cursor *cursor, void (*destroy)(Cursor *, std::pmr::memory_resource *),
                                 std::pmr::memory_resource *resource) {
  if (cursor == nullptr) return;
  if (draining) {
    // A cursor further up is being destroyed and has just released this one. Hand it to
    // the call that is already draining rather than destroying it inside that frame.
    deferred.push_back({cursor, destroy, resource});
    return;
  }

  draining = true;
  // Destructors do not throw, so the flag needs no guard beyond this scope; were one to
  // escape, the process is ending anyway.
  destroy(cursor, resource);
  while (!deferred.empty()) {
    auto const entry = deferred.back();
    deferred.pop_back();
    entry.destroy(entry.cursor, entry.resource);
  }
  draining = false;
}

}  // namespace memgraph::query::plan
