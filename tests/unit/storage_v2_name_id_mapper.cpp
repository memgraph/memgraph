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
#include "storage/v2/durability/used_ids.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/name_id_mapper.hpp"
#include "storage/v2/name_lookup_cache.hpp"

namespace {
// Exposes the id->name lookup without the MG_ASSERT of IdToName, so a missing entry is a test failure.
class InspectableNameIdMapper : public memgraph::storage::NameIdMapper {
 public:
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
}

// After a reset the mapper hands out ids from zero again and forgets the old names.
TEST(NameIdMapper, ClearResetsTheMapper) {
  InspectableNameIdMapper mapper;
  ASSERT_EQ(mapper.NameToId("a"), 0);
  ASSERT_EQ(mapper.NameToId("b"), 1);

  mapper.Clear();

  ASSERT_EQ(mapper.NameToId("b"), 0);
  ASSERT_EQ(mapper.IdToName(0), "b");
}

// Many names, asked for a second time in reverse, so no plausible fixed-size or
// most-recent-first shortcut answers them all. Each must return its own id.
TEST(NameIdMapper, ManyNamesResolveCorrectly) {
  InspectableNameIdMapper mapper;
  constexpr uint64_t kNames = 32768;
  auto name = [](uint64_t i) { return fmt::format("collide_{}", i); };
  for (uint64_t i = 0; i < kNames; ++i) ASSERT_EQ(mapper.NameToId(name(i)), i) << name(i);
  for (uint64_t i = kNames; i-- > 0;) ASSERT_EQ(mapper.NameToId(name(i)), i) << name(i);
}

TEST(NameLookupCache, ResolvesAnExistingNameToTheMappersId) {
  memgraph::storage::NameIdMapper mapper;
  const auto id = mapper.NameToId("prop");

  memgraph::storage::NameLookupCache cache{mapper};

  EXPECT_EQ(cache.NameToId("prop"), id);
}

// A name the mapper has never seen is inserted once, and both directions agree.
TEST(NameLookupCache, InsertsANameTheMapperDoesNotHold) {
  memgraph::storage::NameIdMapper mapper;
  memgraph::storage::NameLookupCache cache{mapper};

  const auto id = cache.NameToId("fresh");

  EXPECT_EQ(mapper.NameToId("fresh"), id);
  EXPECT_EQ(mapper.IdToName(id), "fresh");
}

// Absence is not remembered: a name inserted after a failed lookup is found next time.
TEST(NameLookupCache, DoesNotRememberThatANameWasAbsent) {
  memgraph::storage::NameIdMapper mapper;
  memgraph::storage::NameLookupCache cache{mapper};
  // Other names first, so the id under test is not the zero that a cached absence
  // would most likely be stored as, which would let a broken cache pass by accident.
  ASSERT_EQ(cache.NameToId("a"), 0);
  ASSERT_EQ(cache.NameToId("b"), 1);
  ASSERT_EQ(cache.NameToIdIfExists("later"), std::nullopt);

  const auto id = mapper.NameToId("later");
  ASSERT_EQ(id, 2);

  EXPECT_EQ(cache.NameToIdIfExists("later"), id);
  EXPECT_EQ(cache.NameToId("later"), id);
}

// A read-only lookup inserts nothing, so the next name still takes the next id.
TEST(NameLookupCache, AMissedReadOnlyLookupInsertsNothing) {
  memgraph::storage::NameIdMapper mapper;
  memgraph::storage::NameLookupCache cache{mapper};
  const auto first = cache.NameToId("first");

  ASSERT_EQ(cache.NameToIdIfExists("never_inserted"), std::nullopt);

  EXPECT_EQ(cache.NameToId("second"), first + 1);
}

// A copy keeps serving the same mapper, for names the original had already resolved
// and for names neither has seen.
TEST(NameLookupCache, ACopyResolvesAgainstTheSameMapper) {
  memgraph::storage::NameIdMapper mapper;
  memgraph::storage::NameLookupCache original{mapper};
  const auto seen = original.NameToId("seen");

  memgraph::storage::NameLookupCache copy{original};

  EXPECT_EQ(copy.NameToId("seen"), seen);
  EXPECT_EQ(copy.NameToId("fresh"), seen + 1);
  EXPECT_EQ(original.NameToId("fresh"), seen + 1);
  EXPECT_EQ(mapper.IdToName(seen + 1), "fresh");
}

// Each worker holds its own cache and they race to resolve the same new names. Every
// worker must get one agreed id per name, and that id must turn back into the name.
TEST(NameLookupCache, WorkersWithTheirOwnCachesAgreeOnNewNames) {
  constexpr int kThreads = 8;
  constexpr int kRounds = 2000;
  constexpr int kBatch = 4;
  auto name = [](int round, int i) { return fmt::format("r{}_n{}", round, i); };
  InspectableNameIdMapper mapper;
  std::atomic<int> unresolved{0};
  std::vector<std::vector<uint64_t>> ids(kThreads);
  std::barrier sync{kThreads};
  std::vector<std::jthread> threads;
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      memgraph::storage::NameLookupCache cache{mapper};
      ids[t].reserve(kRounds * kBatch);
      for (int round = 0; round < kRounds; ++round) {
        sync.arrive_and_wait();  // keep the threads on the same names at the same time
        for (int i = 0; i < kBatch; ++i) {
          const auto expected = name(round, i);
          const auto id = cache.NameToId(expected);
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

// Far more names than any fixed-size table holds, each asked for twice so the second
// ask is the one a cache answers. Every name keeps its own id.
TEST(NameLookupCache, ManyNamesEachKeepTheirOwnId) {
  constexpr uint64_t kNames = 20000;
  memgraph::storage::NameIdMapper mapper;
  memgraph::storage::NameLookupCache cache{mapper};
  auto name = [](uint64_t i) { return fmt::format("name_{}", i); };

  for (uint64_t i = 0; i < kNames; ++i) ASSERT_EQ(cache.NameToId(name(i)), i) << name(i);
  // Reverse, so a table that evicted early names has to go back to the mapper for them.
  for (uint64_t i = kNames; i-- > 0;) ASSERT_EQ(cache.NameToId(name(i)), i) << name(i);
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

// One name-id space serves labels, properties and edge types, so a label lookup answers for a name only ever
// interned as a property. A read only relies on the nullopt direction, so this costs it nothing. Segregating
// the mapping by kind would give each its own ids and make the lookup below miss: this case is here to fail
// when that lands, so the contract on `NameToLabelIfExists` is rewritten rather than left behind.
TEST(NameIdMapper, LabelLookupAnswersForAPropertyName) {
  memgraph::storage::InMemoryStorage storage;
  const auto property = storage.NameToProperty("only_ever_a_property");
  EXPECT_EQ(storage.NameToLabelIfExists("only_ever_a_property")->AsUint(), property.AsUint());
// The mapper section names an id once, which only works while one id names one thing. These pin that the
// writer refuses an id reaching it under a second kind rather than writing one of the two names.
TEST(UsedIds, DeduplicatesAnIdSeenTwiceAsOneKind) {
  memgraph::storage::durability::UsedIds used;
  used.Insert(memgraph::storage::LabelId::FromUint(7));
  used.Insert(memgraph::storage::LabelId::FromUint(7));

  EXPECT_EQ(used.Size(), 1U);
  EXPECT_EQ(used.Sorted(), (std::vector<uint64_t>{7}));
}

TEST(UsedIds, KeepsIdsOfEveryKindWhileTheNumberingSeparatesThem) {
  memgraph::storage::durability::UsedIds used;
  used.Insert(memgraph::storage::LabelId::FromUint(3));
  used.Insert(memgraph::storage::PropertyId::FromUint(1));
  used.Insert(memgraph::storage::EdgeTypeId::FromUint(2));

  EXPECT_EQ(used.Sorted(), (std::vector<uint64_t>{1, 2, 3}));
}

// Numbering the kinds separately would let two of them reach one id. A set of bare ids cannot tell that
// apart from the same id twice, and would drop a name into a file read back much later.
TEST(UsedIdsDeathTest, RefusesAnIdUsedAsTwoKinds) {
  memgraph::storage::durability::UsedIds used;
  used.Insert(memgraph::storage::LabelId::FromUint(0));

  EXPECT_DEATH(used.Insert(memgraph::storage::PropertyId::FromUint(0)), "used as two kinds");
}

// One name-id space serves labels, properties and edge types, so a name interned as any of them answers a
// lookup for all of them. Only the nullopt direction carries a guarantee, and that is the one a read needs,
// so this costs a reader nothing today.
//
// It is recorded because the migration path is where it bites. A snapshot written before the kinds were
// numbered apart carries a section that does not say which kind a name was used as, and interning each name
// into all three mappers would recover the data correctly while quietly restoring exactly the behaviour
// below. This case fails when the numbering is separated, which is where that has to be decided.
TEST(NameIdMapper, PropertyLookupAnswersForALabelName) {
  memgraph::storage::InMemoryStorage storage;
  const auto label = storage.NameToLabel("only_ever_a_label");

  const auto as_property = storage.NameToPropertyIfExists("only_ever_a_label");
  ASSERT_TRUE(as_property.has_value());
  EXPECT_EQ(as_property->AsUint(), label.AsUint());
}
