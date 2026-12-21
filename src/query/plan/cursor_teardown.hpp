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

#include <memory_resource>

namespace memgraph::query::plan {

class Cursor;

/// Destroys `cursor`, and any cursor whose destruction that starts, without nesting.
///
/// A cursor owns the cursor below it, so destroying the top of a chain would otherwise
/// cost one stack frame per cursor and a long enough chain exhausts the stack. The first
/// call on a thread destroys `cursor` and then drains whatever that freed; a call made
/// while that is in progress hands its cursor over and returns, so the chain is walked
/// rather than descended.
///
/// `destroy` must free `cursor` using `resource`, which is the resource it came from.
void DestroyCursorWithoutNesting(Cursor *cursor, void (*destroy)(Cursor *, std::pmr::memory_resource *),
                                 std::pmr::memory_resource *resource);

}  // namespace memgraph::query::plan
