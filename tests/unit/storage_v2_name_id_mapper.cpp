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
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <vector>

#include <fmt/format.h>
#include <gtest/gtest.h>

#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/name_id_mapper.hpp"

namespace {
// Exposes the id->name lookup without the MG_ASSERT of IdToName, so a missing entry is a test failure.
class InspectableNameIdMapper : public memgraph::storage::NameIdMapper {
 public:
  using NameIdMapper::counter_;
  using NameIdMapper::hit_cache_;
  using NameIdMapper::MaybeIdToName;
  using NameIdMapper::SlotOf;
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

// A thread that finds a name another thread is still inserting must be able to turn its id back into the name.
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
          const auto expected = name(round, i);
          const auto id = mapper.NameToId(expected);
          ids[t].push_back(id);
          const auto resolved = mapper.MaybeIdToName(id);
          if (!resolved || resolved->get() != expected) unresolved.fetch_add(1, std::memory_order_relaxed);
        }
      }
    });
  }
  threads.clear();  // jthread joins

  ASSERT_EQ(unresolved.load(), 0);
  for (int round = 0; round < kRounds; ++round) {
    for (int i = 0; i < kBatch; ++i) {
      const auto id = mapper.NameToId(name(round, i));
      for (int t = 0; t < kThreads; ++t) ASSERT_EQ(ids[t][(round * kBatch) + i], id) << name(round, i);
    }
  }
  // Threads racing on one new name each took a counter_ step; each must also count as finished.
  EXPECT_TRUE(mapper.NoInsertStartedSince(mapper.FinishedInserts()));
}

TEST(NameIdMapper, ClearEmptiesTheHitCache) {
  InspectableNameIdMapper mapper;
  ASSERT_EQ(mapper.NameToId("a"), 0);
  ASSERT_EQ(mapper.NameToId("b"), 1);

  mapper.Clear();

  for (const auto &slot : mapper.hit_cache_) ASSERT_EQ(slot.load(), nullptr);
  ASSERT_EQ(mapper.NameToId("b"), 0);
  ASSERT_EQ(mapper.IdToName(0), "b");
}

// More names than cache slots, so names share slots; each lookup must return the name's own id.
TEST(NameIdMapper, CollidingNamesResolveCorrectly) {
  InspectableNameIdMapper mapper;
  const uint64_t names = 8 * mapper.hit_cache_.size();
  auto name = [](uint64_t i) { return fmt::format("collide_{}", i); };
  for (uint64_t i = 0; i < names; ++i) ASSERT_EQ(mapper.NameToId(name(i)), i) << name(i);
  // Reverse order: early names lost their slots to later ones.
  for (uint64_t i = names; i-- > 0;) ASSERT_EQ(mapper.NameToId(name(i)), i) << name(i);
}

// The insert path and a SkipList hit both fill the name's slot, also when another name holds it.
TEST(NameIdMapper, LookupFillsItsSlot) {
  InspectableNameIdMapper mapper;
  auto &slot = mapper.SlotOf("x");
  const auto id = mapper.NameToId("x");
  ASSERT_NE(slot.load(), nullptr);
  ASSERT_EQ(slot.load()->id, id);

  ASSERT_EQ(mapper.NameToId("other"), id + 1);
  slot.store(mapper.SlotOf("other").load());
  ASSERT_EQ(mapper.NameToId("x"), id);
  ASSERT_EQ(slot.load()->id, id);
  ASSERT_EQ(mapper.NameToId("new"), id + 2);  // the SkipList hit used up no id
}

// A read-only lookup takes the name's slot on a hit; a miss leaves the slot as it was and inserts nothing.
TEST(NameIdMapper, LookupIfExistsFillsItsSlotOnHit) {
  InspectableNameIdMapper mapper;
  const auto id = mapper.NameToId("x");
  const auto other_id = mapper.NameToId("other");
  const auto *other = mapper.SlotOf("other").load();
  mapper.SlotOf("x").store(other);
  ASSERT_EQ(mapper.NameToIdIfExists("x"), id);
  ASSERT_EQ(mapper.SlotOf("x").load()->id, id);

  auto &missing = mapper.SlotOf("missing");
  ASSERT_NE(&missing, &mapper.SlotOf("x"));
  ASSERT_EQ(mapper.NameToIdIfExists("missing"), std::nullopt);
  ASSERT_EQ(missing.load(), nullptr);
  missing.store(other);
  ASSERT_EQ(mapper.NameToIdIfExists("missing"), std::nullopt);
  ASSERT_EQ(missing.load(), other);
  ASSERT_EQ(mapper.NameToId("missing"), other_id + 1);
}

// A hit is served from the slot, without a SkipList search.
TEST(NameIdMapper, LookupsReadTheirSlot) {
  InspectableNameIdMapper mapper;
  mapper.NameToId("x");
  using Entry = std::remove_const_t<std::remove_pointer_t<decltype(mapper.hit_cache_[0].load())>>;
  const Entry planted{.name = "x", .id = 99};
  mapper.SlotOf("x").store(&planted);
  ASSERT_EQ(mapper.NameToId("x"), 99);
  ASSERT_EQ(mapper.NameToIdIfExists("x"), 99);
}

TEST(NameIdMapper, LabelLookupThatMissesInternsNothing) {
  memgraph::storage::InMemoryStorage storage;
  EXPECT_FALSE(storage.NameToLabelIfExists("Missing").has_value());
  const auto seen = storage.NameToLabel("Seen");
  EXPECT_EQ(storage.NameToLabelIfExists("Seen"), seen);
  EXPECT_FALSE(storage.NameToLabelIfExists("MissingAfterSeen").has_value());
  // The miss took no id: the next name gets the one after "Seen".
  EXPECT_EQ(storage.NameToLabel("Next").AsUint(), seen.AsUint() + 1);
}

TEST(NameIdMapper, OnlyANewNameEndsAMissWindow) {
  memgraph::storage::NameIdMapper mapper;
  mapper.NameToId("held");
  const auto finished = mapper.FinishedInserts();
  ASSERT_FALSE(mapper.NameToIdIfExists("absent").has_value());
  mapper.NameToId("held");
  mapper.NameToIdIfExists("held");
  EXPECT_TRUE(mapper.NoInsertStartedSince(finished));
  mapper.NameToId("absent");
  EXPECT_FALSE(mapper.NoInsertStartedSince(finished));
  EXPECT_TRUE(mapper.NoInsertStartedSince(mapper.FinishedInserts()));
  mapper.Clear();
  const auto after_clear = mapper.FinishedInserts();
  EXPECT_TRUE(mapper.NoInsertStartedSince(after_clear));
  mapper.NameToId("fresh");
  EXPECT_FALSE(mapper.NoInsertStartedSince(after_clear));
}

TEST(NameIdMapper, AnInsertInFlightEndsAMissWindow) {
  InspectableNameIdMapper mapper;
  mapper.counter_.fetch_add(1);  // an insert that took its id but is not in name_to_id_ yet
  EXPECT_FALSE(mapper.NoInsertStartedSince(mapper.FinishedInserts()));
}

// A reader that missed a name and then learns the name was inserted must see its miss window closed.
TEST(NameIdMapper, AMissIsNeverReportedStaleAfterItsInsert) {
  constexpr int kNames = 200000;
  memgraph::storage::NameIdMapper mapper;
  std::atomic<int> published{-1};
  std::atomic<int> stale{0};
  std::jthread writer([&] {
    for (int i = 0; i < kNames; ++i) {
      mapper.NameToId(fmt::format("n{}", i));
      published.store(i, std::memory_order_release);
    }
  });
  std::jthread reader([&] {
    for (int next = 0; next < kNames;) {
      next = published.load(std::memory_order_acquire) + 1;
      const auto finished = mapper.FinishedInserts();
      if (mapper.NameToIdIfExists(fmt::format("n{}", next)).has_value()) continue;
      while (next < kNames && published.load(std::memory_order_acquire) < next) {
      }
      if (next < kNames && mapper.NoInsertStartedSince(finished)) stale.fetch_add(1, std::memory_order_relaxed);
    }
  });
  writer.join();
  reader.join();
  EXPECT_EQ(stale.load(), 0);
}
