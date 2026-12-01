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

#include <atomic>
#include <barrier>
#include <string>
#include <thread>
#include <vector>

#include <fmt/format.h>
#include <gtest/gtest.h>

#include "storage/v2/name_id_mapper.hpp"

namespace {
// Exposes the id->name lookup without the MG_ASSERT of IdToName, so a missing entry is a test failure.
class InspectableNameIdMapper : public memgraph::storage::NameIdMapper {
 public:
  using NameIdMapper::hit_cache_;
  using NameIdMapper::MaybeIdToName;
};
}  // namespace

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST(NameIdMapper, Basic) {
  memgraph::storage::NameIdMapper mapper;

  ASSERT_EQ(mapper.NameToId("n1"), 0);
  ASSERT_EQ(mapper.NameToId("n2"), 1);
  ASSERT_EQ(mapper.NameToId("n1"), 0);
  ASSERT_EQ(mapper.NameToId("n2"), 1);
  ASSERT_EQ(mapper.NameToId("n3"), 2);

  ASSERT_EQ(mapper.IdToName(0), "n1");
  ASSERT_EQ(mapper.IdToName(1), "n2");
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST(NameIdMapper, Correctness) {
  memgraph::storage::NameIdMapper mapper;

  ASSERT_DEATH(mapper.IdToName(0), "");
  ASSERT_EQ(mapper.NameToId("n1"), 0);
  ASSERT_EQ(mapper.IdToName(0), "n1");

  ASSERT_DEATH(mapper.IdToName(1), "");
  ASSERT_EQ(mapper.NameToId("n2"), 1);
  ASSERT_EQ(mapper.IdToName(1), "n2");

  ASSERT_EQ(mapper.NameToId("n1"), 0);
  ASSERT_EQ(mapper.NameToId("n2"), 1);

  ASSERT_EQ(mapper.IdToName(1), "n2");
  ASSERT_EQ(mapper.IdToName(0), "n1");
}

// Threads race on the same new names; a returned id must already resolve back to its name.
TEST(NameIdMapper, NewNamesResolveConcurrently) {
  constexpr int kThreads = 8;
  constexpr int kRounds = 5000;
  constexpr int kBatch = 4;
  auto name = [](int round, int i) { return fmt::format("r{}_n{}", round, i); };
  InspectableNameIdMapper mapper;
  std::atomic<int> unresolved{0};
  std::vector<std::vector<uint64_t>> ids(kThreads);
  std::barrier sync{kThreads};
  std::vector<std::jthread> threads;
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      ids[t].reserve(kRounds * kBatch);
      for (int round = 0; round < kRounds; ++round) {
        sync.arrive_and_wait();
        for (int i = 0; i < kBatch; ++i) {
          const auto id = mapper.NameToId(name(round, i));
          ids[t].push_back(id);
          auto resolved = mapper.MaybeIdToName(id);
          if (!resolved || resolved->get() != name(round, i)) unresolved.fetch_add(1, std::memory_order_relaxed);
        }
      }
    });
  }
  threads.clear();

  ASSERT_EQ(unresolved.load(), 0);
  for (int round = 0; round < kRounds; ++round) {
    for (int i = 0; i < kBatch; ++i) {
      const auto id = mapper.NameToId(name(round, i));
      for (int t = 0; t < kThreads; ++t) ASSERT_EQ(ids[t][(round * kBatch) + i], id) << name(round, i);
    }
  }
}

TEST(NameIdMapper, ClearEmptiesTheHitCache) {
  InspectableNameIdMapper mapper;
  ASSERT_EQ(mapper.NameToId("a"), 0);
  ASSERT_EQ(mapper.NameToId("b"), 1);
  ASSERT_EQ(mapper.NameToId("b"), 1);

  mapper.Clear();

  for (const auto &slot : mapper.hit_cache_) ASSERT_EQ(slot.load(), nullptr);
  ASSERT_EQ(mapper.NameToId("b"), 0);
  ASSERT_EQ(mapper.IdToName(0), "b");
}

// More names than the 256 cache slots, so names share slots; every lookup must still return the name's own id.
TEST(NameIdMapper, CollidingNamesResolveCorrectly) {
  constexpr uint64_t kNames = 2048;
  memgraph::storage::NameIdMapper mapper;
  auto name = [](uint64_t i) { return fmt::format("collide_{}", i); };
  for (uint64_t i = 0; i < kNames; ++i) ASSERT_EQ(mapper.NameToId(name(i)), i) << name(i);
  for (uint64_t i = kNames; i-- > 0;) ASSERT_EQ(mapper.NameToId(name(i)), i) << name(i);
}
