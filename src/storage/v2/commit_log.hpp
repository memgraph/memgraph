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

/// @file commit_log.hpp
#pragma once

#include <cstdint>
#ifdef MG_ENTERPRISE
#include <span>
#endif

#include "utils/memory.hpp"
#include "utils/spin_lock.hpp"

namespace memgraph::storage {

/// This class keeps track of finalized transactions to provide info on the
/// oldest active transaction (minimal transaction ID which could still be
/// active).
///
/// Basically, it is a set which, at the beginning, contains all transaction
/// IDs and supports two operations: remove an ID from the set (\ref
/// SetFinished) and retrieve the minimal ID still in the set (\ref
/// OldestActive).
///
/// This class is thread-safe.
class CommitLog final {
 public:
  // TODO(mtomic): use pool allocator for blocks
  CommitLog();
  /// Create a commit log which has the oldest active id set to
  /// oldest_active
  /// @param oldest_active the oldest active id
  explicit CommitLog(uint64_t oldest_active);

  CommitLog(const CommitLog &) = delete;
  CommitLog &operator=(const CommitLog &) = delete;
  CommitLog(CommitLog &&) = delete;
  CommitLog &operator=(CommitLog &&) = delete;

  ~CommitLog();

  /// Mark a transaction as finished.
  /// @throw std::bad_alloc
  void MarkFinished(uint64_t id);

  /**
   * Marks transactions that are in range [start_id, end_id] as finished.
   * @param start_id Start txn timestamp
   * @param end_id End txn timestamp
   */
  void MarkFinishedInRange(uint64_t start_id, uint64_t end_id);

  /// Retrieve the oldest transaction still not marked as finished.
  uint64_t OldestActive();

#ifdef MG_ENTERPRISE
  /// The first id >= max(from, OldestActive()) that is neither finished nor in `skip`.
  /// @param skip ascending, unique ids to pass over (live fork pins: unfinished by design, not readers)
  /// @param from a lower bound the caller knows no unfinished, non-skipped id lies below
  uint64_t OldestActiveSkipping(std::span<const uint64_t> skip, uint64_t from);
#endif

  /**
   * Checks if txn is finished.
   * @param id Check if txn with id is finished
   * @return bool true if finished, false otherwise
   */
  bool IsFinished(uint64_t id) const;

 private:
  static constexpr uint64_t kBlockSize = 8192;
  // 64 bits
  static constexpr uint64_t kIdsInField = sizeof(uint64_t) * 8;
  static constexpr uint64_t kIdsInBlock = kBlockSize * kIdsInField;

  struct Block {
    Block *next{nullptr};
    uint64_t field[kBlockSize]{};
  };

  void UpdateOldestActive();

#ifdef MG_ENTERPRISE
  /// First unfinished id >= from; `from` itself when no block tracks it. Caller holds lock_.
  uint64_t FirstUnfinishedFrom(uint64_t from) const;
#endif

  /// @throw std::bad_alloc
  Block *FindOrCreateBlock(uint64_t id);

  Block *head_{nullptr};
  uint64_t head_start_{0};
  uint64_t next_start_{0};
  uint64_t oldest_active_{0};
  utils::SpinLock lock_;
  utils::Allocator<Block> allocator_;
};

}  // namespace memgraph::storage
