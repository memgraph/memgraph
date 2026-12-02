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

#include <compare>
#include <cstdint>

namespace memgraph::storage {

/// Indicator for obtaining the state before or after a transaction & command.
enum class View : uint8_t {
  OLD,
  NEW,
};

/// Which of this transaction's own commands a read is allowed to see: those numbered below
/// `command`, and none at or above it. A read says this rather than choosing between the current
/// command and the one before it, which is all a `View` can say.
///
/// Exclusive rather than inclusive so that a read seeing none of its transaction's own writes is
/// `BeforeCommand{0}` instead of a number one below the first.
struct BeforeCommand {
  uint64_t command;

  friend bool operator==(BeforeCommand, BeforeCommand) = default;
  friend auto operator<=>(BeforeCommand, BeforeCommand) = default;
};

}  // namespace memgraph::storage
