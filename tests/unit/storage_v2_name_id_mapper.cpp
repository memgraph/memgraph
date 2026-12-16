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

// Both the insert path and a SkipList hit fill the name's own slot.
TEST(NameIdMapper, LookupFillsItsSlot) {
  InspectableNameIdMapper mapper;
  auto &slot = mapper.hit_cache_[std::hash<std::string_view>{}("x") % mapper.hit_cache_.size()];
  const auto id = mapper.NameToId("x");
  ASSERT_NE(slot.load(), nullptr);
  ASSERT_EQ(slot.load()->id, id);

  slot.store(nullptr);
  ASSERT_EQ(mapper.NameToId("x"), id);
  ASSERT_NE(slot.load(), nullptr);
  ASSERT_EQ(slot.load()->id, id);
}

// A read-only lookup fills the name's slot on a hit and leaves it empty on a miss, which a later NameToId may fill.
TEST(NameIdMapper, LookupIfExistsFillsItsSlotOnHit) {
  InspectableNameIdMapper mapper;
  auto slot_of = [&](std::string_view name) -> auto & {
    return mapper.hit_cache_[std::hash<std::string_view>{}(name) % mapper.hit_cache_.size()];
  };
  const auto id = mapper.NameToId("x");
  slot_of("x").store(nullptr);
  ASSERT_EQ(mapper.NameToIdIfExists("x"), id);
  ASSERT_NE(slot_of("x").load(), nullptr);
  ASSERT_EQ(slot_of("x").load()->id, id);

  ASSERT_NE(&slot_of("missing"), &slot_of("x"));
  ASSERT_EQ(mapper.NameToIdIfExists("missing"), std::nullopt);
  ASSERT_EQ(slot_of("missing").load(), nullptr);

  // A miss leaves another name's entry in place and inserts nothing.
  const auto *other = slot_of("x").load();
  slot_of("missing").store(other);
  ASSERT_EQ(mapper.NameToIdIfExists("missing"), std::nullopt);
  ASSERT_EQ(slot_of("missing").load(), other);
  ASSERT_EQ(mapper.NameToId("missing"), id + 1);
}

// A hit is served from the slot, without a SkipList search.
TEST(NameIdMapper, LookupIfExistsReadsItsSlot) {
  InspectableNameIdMapper mapper;
  mapper.NameToId("x");
  using Entry = std::remove_const_t<std::remove_pointer_t<decltype(mapper.hit_cache_[0].load())>>;
  const Entry planted{.name = "x", .id = 99};
  mapper.hit_cache_[std::hash<std::string_view>{}("x") % mapper.hit_cache_.size()].store(&planted);
  ASSERT_EQ(mapper.NameToIdIfExists("x"), 99);
}
