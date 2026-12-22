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

#include "storage/v2/commit_log.hpp"

#include <algorithm>
#include <cstdint>
#include <vector>

#include "gtest/gtest.h"

namespace {
inline constexpr size_t ids_per_block = 8192 * 64;
}  // namespace

using memgraph::storage::CommitLog;

TEST(CommitLog, Simple) {
  memgraph::storage::CommitLog log;
  EXPECT_EQ(log.OldestActive(), 0);

  log.MarkFinished(1);
  EXPECT_EQ(log.OldestActive(), 0);

  log.MarkFinished(0);
  EXPECT_EQ(log.OldestActive(), 2);
}

TEST(CommitLog, Fields) {
  memgraph::storage::CommitLog log;

  for (uint64_t i = 0; i < 64; ++i) {
    log.MarkFinished(i);
    EXPECT_EQ(log.OldestActive(), i + 1);
  }

  for (uint64_t i = 128; i < 192; ++i) {
    log.MarkFinished(i);
    EXPECT_EQ(log.OldestActive(), 64);
  }

  for (uint64_t i = 64; i < 128; ++i) {
    log.MarkFinished(i);
    EXPECT_EQ(log.OldestActive(), i < 127 ? i + 1 : 192);
  }
}

TEST(CommitLog, Blocks) {
  memgraph::storage::CommitLog log;

  for (uint64_t i = 0; i < ids_per_block; ++i) {
    log.MarkFinished(i);
    EXPECT_EQ(log.OldestActive(), i + 1);
  }

  for (uint64_t i = ids_per_block * 2; i < ids_per_block * 3; ++i) {
    log.MarkFinished(i);
    EXPECT_EQ(log.OldestActive(), ids_per_block);
  }
}

TEST(CommitLog, TrackAfterInitialId) {
  const auto check_marking_ids = [](auto *log, auto current_oldest_active) {
    ASSERT_EQ(log->OldestActive(), current_oldest_active);
    log->MarkFinished(current_oldest_active);
    ++current_oldest_active;
    ASSERT_EQ(log->OldestActive(), current_oldest_active);
  };

  for (uint64_t i = 0; i < 2 * ids_per_block; ++i) {
    CommitLog log{i};
    check_marking_ids(&log, i);
  }
}

TEST(CommitLog, MarkWholeBlockAsFinished) {
  CommitLog log{ids_per_block};
  ASSERT_EQ(log.OldestActive(), ids_per_block);
  log.MarkFinished(ids_per_block);
  ASSERT_EQ(log.OldestActive(), ids_per_block + 1);
}

TEST(CommitLog, MarkAsFinishedTxn) {
  CommitLog log;
  log.MarkFinished(1);
  EXPECT_FALSE(log.IsFinished(0));
  EXPECT_TRUE(log.IsFinished(1));
  EXPECT_FALSE(log.IsFinished(2));
}

TEST(CommitLog, MarkSingleTransaction) {
  CommitLog log;
  log.MarkFinishedInRange(100, 100);
  EXPECT_TRUE(log.IsFinished(100));
  EXPECT_FALSE(log.IsFinished(99));
  EXPECT_FALSE(log.IsFinished(101));
}

TEST(CommitLog, MarkRangeWithinSameField) {
  CommitLog log;
  log.MarkFinishedInRange(200, 203);
  for (uint64_t id = 200; id <= 203; ++id) {
    EXPECT_TRUE(log.IsFinished(id));
  }
  EXPECT_FALSE(log.IsFinished(199));
  EXPECT_FALSE(log.IsFinished(204));
}

TEST(CommitLog, MarkRangeAcrossFieldsInSameBlock) {
  constexpr uint64_t start = 60;  // Field 0
  constexpr uint64_t end = 70;    // Field 1
  CommitLog log;
  log.MarkFinishedInRange(start, end);
  for (uint64_t id = start; id <= end; ++id) {
    EXPECT_TRUE(log.IsFinished(id));
  }
  EXPECT_FALSE(log.IsFinished(59));
  EXPECT_FALSE(log.IsFinished(71));
}

TEST(CommitLog, MarkRangeAcrossBlocks) {
  // Assuming block size = 8192 * 64 = 524288 IDs per block
  constexpr uint64_t block_size = 8192 * 64;
  constexpr uint64_t start = block_size - 2;
  constexpr uint64_t end = 2 * block_size + 2;

  CommitLog log;

  log.MarkFinishedInRange(start, end);
  for (uint64_t id = start; id <= end; ++id) {
    EXPECT_TRUE(log.IsFinished(id));
  }
  EXPECT_FALSE(log.IsFinished(start - 1));
  EXPECT_FALSE(log.IsFinished(end + 1));
}

TEST(CommitLog, MarkRangeWithEndBeforeStartIsNoOp) {
  CommitLog log;
  log.MarkFinishedInRange(1000, 999);  // Invalid range
  EXPECT_FALSE(log.IsFinished(999));
  EXPECT_FALSE(log.IsFinished(1000));
}

TEST(CommitLog, MarkZeroToMaxIntRangeIsSafe) {
  constexpr uint64_t start = 0;
  constexpr uint64_t end = start + 10'000;
  CommitLog log;
  log.MarkFinishedInRange(start, end);

  for (uint64_t id = start; id <= end; ++id) {
    EXPECT_TRUE(log.IsFinished(id));
  }
  EXPECT_FALSE(log.IsFinished(end + 1));
}

TEST(CommitLog, UpdateOldestActiveAfterRangeMarking) {
  constexpr uint64_t start = 60;  // Field 0
  constexpr uint64_t end = 70;    // Field 1
  CommitLog log{65};
  log.MarkFinishedInRange(start, end);
  for (uint64_t id = start; id <= end; ++id) {
    EXPECT_TRUE(log.IsFinished(id));
  }
  EXPECT_FALSE(log.IsFinished(71));

  ASSERT_EQ(log.OldestActive(), 71);
}

#ifdef MG_ENTERPRISE
namespace {
uint64_t Skipping(CommitLog &log, std::vector<uint64_t> const &skip, uint64_t from = 0) {
  return log.OldestActiveSkipping(skip, from);
}
}  // namespace

TEST(CommitLogOldestActiveSkipping, NoSkipEqualsOldestActive) {
  CommitLog log;
  EXPECT_EQ(Skipping(log, {}), 0);
  log.MarkFinished(0);
  log.MarkFinished(1);
  log.MarkFinished(3);
  EXPECT_EQ(log.OldestActive(), 2);
  EXPECT_EQ(Skipping(log, {}), 2);
}

TEST(CommitLogOldestActiveSkipping, SkipsTheOldestUnfinishedId) {
  CommitLog log;
  log.MarkFinished(1);
  ASSERT_EQ(log.OldestActive(), 0);
  EXPECT_EQ(Skipping(log, {0}), 2);
}

TEST(CommitLogOldestActiveSkipping, SkipsSeveralIdsAndStopsAtTheFirstReader) {
  CommitLog log;
  log.MarkFinished(1);
  log.MarkFinished(2);
  // 0 and 3 are pins, 4 is a reader.
  EXPECT_EQ(Skipping(log, {0, 3}), 4);
  // A pin above the reader is irrelevant.
  EXPECT_EQ(Skipping(log, {0, 3, 7}), 4);
  // A skip entry that is already finished is irrelevant.
  EXPECT_EQ(Skipping(log, {0, 1, 3}), 4);
}

TEST(CommitLogOldestActiveSkipping, SkippedIdFollowedByFinishedRunAcrossFields) {
  CommitLog log;
  log.MarkFinishedInRange(0, 4);
  log.MarkFinishedInRange(6, 130);
  ASSERT_EQ(log.OldestActive(), 5);
  EXPECT_EQ(Skipping(log, {5}), 131);
}

TEST(CommitLogOldestActiveSkipping, SkippedIdFollowedByFinishedRunAcrossBlocks) {
  CommitLog log;
  log.MarkFinishedInRange(1, ids_per_block + 10);
  ASSERT_EQ(log.OldestActive(), 0);
  EXPECT_EQ(Skipping(log, {0}), ids_per_block + 11);
}

TEST(CommitLogOldestActiveSkipping, FromIsALowerBound) {
  CommitLog log;
  log.MarkFinishedInRange(100, 105);
  EXPECT_EQ(Skipping(log, {}, 100), 106);
  EXPECT_EQ(Skipping(log, {}, 0), 0);
  EXPECT_EQ(Skipping(log, {}, 50), 50);
}

TEST(CommitLogOldestActiveSkipping, ReusingTheResultAsFromIsStable) {
  CommitLog log;
  log.MarkFinishedInRange(1, 200);
  auto const first = Skipping(log, {0});
  EXPECT_EQ(first, 201);
  EXPECT_EQ(Skipping(log, {0}, first), first);
  log.MarkFinishedInRange(201, 300);
  EXPECT_EQ(Skipping(log, {0}, first), 301);
}

TEST(CommitLogOldestActiveSkipping, AllFinishedReturnsWhatOldestActiveDoes) {
  CommitLog log;
  log.MarkFinishedInRange(0, ids_per_block - 1);
  ASSERT_EQ(log.OldestActive(), ids_per_block);
  EXPECT_EQ(Skipping(log, {}), ids_per_block);
}

// Every block freed: the pins sit at and past next_start_, where no block tracks them. The result must still grow.
TEST(CommitLogOldestActiveSkipping, PinsAtNextStartWithAllBlocksFreedTerminate) {
  CommitLog log;
  log.MarkFinishedInRange(0, ids_per_block - 1);
  ASSERT_EQ(log.OldestActive(), ids_per_block);
  EXPECT_EQ(Skipping(log, {ids_per_block}), ids_per_block + 1);
  EXPECT_EQ(Skipping(log, {ids_per_block, ids_per_block + 1, ids_per_block + 2}), ids_per_block + 3);
}

// A pin at the start of a block the log has just grown into.
TEST(CommitLogOldestActiveSkipping, PinsAtAFreshBlockStart) {
  CommitLog log;
  log.MarkFinished(0);
  log.MarkFinishedInRange(1, ids_per_block - 1);
  log.MarkFinished(ids_per_block + 1);
  ASSERT_EQ(log.OldestActive(), ids_per_block);
  EXPECT_EQ(Skipping(log, {ids_per_block}), ids_per_block + 2);
  EXPECT_EQ(Skipping(log, {ids_per_block, ids_per_block + 2}), ids_per_block + 3);
}

TEST(CommitLogOldestActiveSkipping, MatchesAPlainScanOnRandomShapes) {
  for (uint64_t seed = 1; seed <= 20; ++seed) {
    CommitLog log;
    std::vector<bool> finished(300, false);
    std::vector<uint64_t> pins;
    uint64_t state = seed * 2654435761ULL;
    for (uint64_t id = 0; id < finished.size(); ++id) {
      state = state * 6364136223846793005ULL + 1442695040888963407ULL;
      auto const roll = (state >> 33) % 10;
      if (roll < 6) {
        log.MarkFinished(id);
        finished[id] = true;
      } else if (roll < 8) {
        pins.push_back(id);
      }
    }
    uint64_t expected = 0;
    while (expected < finished.size() && (finished[expected] || std::ranges::contains(pins, expected))) ++expected;
    EXPECT_EQ(Skipping(log, pins), expected) << "seed " << seed;
  }
}
#endif  // MG_ENTERPRISE
