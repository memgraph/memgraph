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

namespace memgraph::storage {

/// What a read does with a property held in a vector index.
///
/// `Coordinates` reconstructs the numbers from the index, so the value answers on its own.
/// `Reference` leaves the value naming the index instead, which answers only by reading the record
/// again, and so costs nothing until something asks.
///
/// Which one a read used cannot be recovered from what it returns: both leave a value of the same
/// type, differing only in whether the numbers are in it, and a value that already carries numbers
/// may still have come from a read that asked for a reference. Whoever turns the value into
/// something a query can use therefore has to be told, which is why this travels with the read
/// rather than beside it.
enum class EmbeddingRead : uint8_t { Coordinates, Reference };

}  // namespace memgraph::storage
