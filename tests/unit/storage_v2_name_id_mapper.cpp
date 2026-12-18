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

#include "counting_name_id_mapper.hpp"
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

// The second ask for an id is answered by the cache, with a view of the mapper's own string.
TEST(NameLookupCache, AnIdResolvesFromTheMapperOnce) {
  memgraph::storage::CountingNameIdMapper mapper;
  const auto id = mapper.NameToId("prop");
  memgraph::storage::NameLookupCache cache{mapper};
  const auto before = mapper.id_to_name;

  const auto first = cache.IdToName(id);
  const auto second = cache.IdToName(id);

  EXPECT_EQ(mapper.id_to_name - before, 1);
  EXPECT_EQ(first, "prop");
  EXPECT_EQ(second, "prop");
  EXPECT_EQ(second.data(), mapper.IdToName(id).data());
}

// A copy, and a cache assigned from another, start with neither map filled: both reach
// the mapper on their first lookup in each direction.
TEST(NameLookupCache, ACopyStartsWithoutNames) {
  memgraph::storage::CountingNameIdMapper mapper;
  memgraph::storage::NameLookupCache original{mapper};
  const auto id = original.NameToId("seen");
  ASSERT_EQ(original.IdToName(id), "seen");

  memgraph::storage::NameLookupCache copy{original};
  memgraph::storage::NameIdMapper other_mapper;
  memgraph::storage::NameLookupCache assigned{other_mapper};
  ASSERT_EQ(assigned.IdToName(assigned.NameToId("seen")), "seen");
  assigned = original;

  for (auto *cache : {&copy, &assigned}) {
    const auto name_to_id = mapper.name_to_id;
    const auto id_to_name = mapper.id_to_name;
    EXPECT_EQ(cache->NameToId("seen"), id);
    EXPECT_EQ(cache->IdToName(id), "seen");
    EXPECT_EQ(mapper.name_to_id - name_to_id, 1);
    EXPECT_EQ(mapper.id_to_name - id_to_name, 1);
  }
}

// The cache keys on its own view of the name, not on the caller's buffer.
TEST(NameLookupCache, AKeyOutlivesTheCallersString) {
  memgraph::storage::CountingNameIdMapper mapper;
  memgraph::storage::NameLookupCache cache{mapper};
  std::string name = "abc";
  const auto id = cache.NameToId(name);
  name = "xyz";
  const auto before = mapper.Lookups();

  EXPECT_EQ(cache.NameToIdIfExists("abc"), id);
  EXPECT_EQ(cache.NameToIdIfExists("xyz"), std::nullopt);

  EXPECT_EQ(mapper.Lookups() - before, 1);  // only "xyz", which the cache has not seen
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
