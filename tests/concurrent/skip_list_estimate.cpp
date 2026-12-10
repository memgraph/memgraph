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

// Reads the range estimators while the list is being inserted into and removed from. An estimate
// has no exact answer to check against under concurrent modification, so what is asserted is that
// the walk stays inside the list: it terminates, and it never reports more items than the list has
// ever held. Bounds that match no element are the point of the exercise, since those walk from a
// predecessor the seek found rather than from a node that is known to be present.

#include <atomic>
#include <cstdint>
#include <random>
#include <thread>
#include <vector>

#include "utils/bound.hpp"
#include "utils/logging.hpp"
#include "utils/skip_list.hpp"

using memgraph::utils::BoundType;

const int kNumThreadsInsert = 4;
const int kNumThreadsRemove = 2;
const int kNumThreadsEstimate = 4;

// Only even keys are ever inserted, so every odd bound falls between two keys and matches nothing.
const uint64_t kMaxNum = 200000;

// Counts every key in the range.
constexpr auto kAll = [](uint64_t) { return true; };

int main() {
  memgraph::utils::SkipList<uint64_t> list;
  std::atomic<bool> run{true};

  std::vector<std::thread> threads_modify;
  std::vector<std::thread> threads_estimate;

  for (int i = 0; i < kNumThreadsInsert; ++i) {
    threads_modify.emplace_back([&list, i] {
      for (uint64_t num = i * kMaxNum; num < (i + 1) * kMaxNum; ++num) {
        auto acc = list.access();
        acc.insert(num * 2);
      }
    });
  }
  for (int i = 0; i < kNumThreadsRemove; ++i) {
    threads_modify.emplace_back([&list, i] {
      for (uint64_t num = i * kMaxNum; num < (i + 1) * kMaxNum; ++num) {
        auto acc = list.access();
        acc.remove(num * 2);
      }
    });
  }

  constexpr uint64_t ceiling = kNumThreadsInsert * kMaxNum * 2;

  for (int i = 0; i < kNumThreadsEstimate; ++i) {
    threads_estimate.emplace_back([&list, &run, i] {
      std::mt19937 gen(7919 + i);
      std::uniform_int_distribution<uint64_t> dist(0, ceiling);
      while (run.load(std::memory_order_relaxed)) {
        auto acc = list.access();
        // Odd, so present in no list state this run can reach.
        auto const absent_lower = dist(gen) | 1U;
        auto const absent_upper = dist(gen) | 1U;

        auto const open_above =
            acc.estimate_filtered_range_count<uint64_t>({{absent_lower, BoundType::INCLUSIVE}}, std::nullopt, kAll);
        MG_ASSERT(open_above <= ceiling, "Range count {} exceeds every key the list can hold", open_above);

        auto const exclusive =
            acc.estimate_filtered_range_count<uint64_t>({{absent_lower, BoundType::EXCLUSIVE}}, std::nullopt, kAll);
        MG_ASSERT(exclusive <= ceiling, "Range count {} exceeds every key the list can hold", exclusive);

        if (absent_lower <= absent_upper) {
          auto const bounded = acc.estimate_filtered_range_count<uint64_t>(
              {{absent_lower, BoundType::INCLUSIVE}}, {{absent_upper, BoundType::INCLUSIVE}}, kAll);
          MG_ASSERT(bounded <= ceiling, "Range count {} exceeds every key the list can hold", bounded);
        }

        auto const whole = acc.estimate_filtered_range_count<uint64_t>(std::nullopt, std::nullopt, kAll);
        MG_ASSERT(whole <= ceiling, "Range count {} exceeds every key the list can hold", whole);
      }
    });
  }

  for (auto &thread : threads_modify) {
    thread.join();
  }
  run.store(false, std::memory_order_relaxed);
  for (auto &thread : threads_estimate) {
    thread.join();
  }

  // With the writers done, a bound that matches no key seeks to the same place as the first key above it, so both
  // count the same keys. Key 1 is odd, so it is in no list state this run can reach.
  auto acc = list.access();
  auto const first_above = acc.find_equal_or_greater(uint64_t{1});
  MG_ASSERT(first_above != acc.end(), "The inserters left no key above 1");
  auto const from_absent_bound =
      acc.estimate_filtered_range_count<uint64_t>({{uint64_t{1}, BoundType::INCLUSIVE}}, std::nullopt, kAll);
  auto const from_present_bound =
      acc.estimate_filtered_range_count<uint64_t>({{*first_above, BoundType::INCLUSIVE}}, std::nullopt, kAll);
  MG_ASSERT(from_absent_bound == from_present_bound,
            "Counting from a bound that matches no key gave {}, from the first key above it {}",
            from_absent_bound,
            from_present_bound);

  return 0;
}
