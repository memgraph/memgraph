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
#include <latch>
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
  constexpr int kRounds = 100;
  constexpr int kThreads = 8;
  constexpr int kNames = 1000;
  std::vector<std::string> names;
  names.reserve(kNames);
  for (int i = 0; i < kNames; ++i) names.push_back(fmt::format("name_{}", i));

  for (int round = 0; round < kRounds; ++round) {
    InspectableNameIdMapper mapper;
    std::atomic<int> unresolved{0};
    std::vector<std::vector<uint64_t>> ids(kThreads, std::vector<uint64_t>(kNames));
    std::latch start{kThreads};
    std::vector<std::jthread> threads;
    for (int t = 0; t < kThreads; ++t) {
      threads.emplace_back([&, t] {
        start.arrive_and_wait();
        for (int i = 0; i < kNames; ++i) {
          const auto id = mapper.NameToId(names[i]);
          ids[t][i] = id;
          auto name = mapper.MaybeIdToName(id);
          if (!name || name->get() != names[i]) unresolved.fetch_add(1, std::memory_order_relaxed);
        }
      });
    }
    threads.clear();

    ASSERT_EQ(unresolved.load(), 0) << "round " << round;
    for (int t = 1; t < kThreads; ++t) ASSERT_EQ(ids[t], ids[0]) << "round " << round << ", thread " << t;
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

// More names than cache slots, so names share slots; every lookup must still return the name's own id.
TEST(NameIdMapper, CollidingNamesResolveCorrectly) {
  constexpr int kNames = 2048;
  memgraph::storage::NameIdMapper mapper;
  auto name = [](int i) { return fmt::format("collide_{}", i); };
  std::vector<uint64_t> first(kNames);
  for (int i = 0; i < kNames; ++i) first[i] = mapper.NameToId(name(i));

  for (int i = kNames - 1; i >= 0; --i) {
    ASSERT_EQ(mapper.NameToId(name(i)), first[i]) << name(i);
    ASSERT_EQ(mapper.IdToName(first[i]), name(i));
  }
  for (int i = 0; i < kNames; ++i) ASSERT_EQ(mapper.NameToId(name(i)), first[i]) << name(i);
}
