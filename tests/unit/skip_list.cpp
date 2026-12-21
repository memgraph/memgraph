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

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <limits>
#include <numeric>
#include <optional>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <gtest/gtest.h>

#include "utils/bound.hpp"
#include "utils/skip_list.hpp"
#include "utils/timer.hpp"

template <typename It, typename ConstIt>
concept CompatibleIterators =
    std::forward_iterator<It> && std::forward_iterator<ConstIt> && requires(It it, ConstIt cit) {
      { it == cit } -> std::same_as<bool>;
      { it != cit } -> std::same_as<bool>;
      { cit == it } -> std::same_as<bool>;
      { cit != it } -> std::same_as<bool>;
    };

using sut_t = memgraph::utils::SkipList<int64_t>::Accessor;
static_assert(CompatibleIterators<sut_t::iterator, sut_t::const_iterator>);

struct CompositeKey {
  CompositeKey(uint32_t a, uint32_t b) : a(a), b(b) {}

  CompositeKey(CompositeKey const &) = default;
  CompositeKey(CompositeKey &&) = default;
  CompositeKey &operator=(CompositeKey const &) = default;
  CompositeKey &operator=(CompositeKey &&) = default;

  friend bool operator==(CompositeKey const &, CompositeKey const &) = default;

  friend bool operator<(CompositeKey const &lhs, CompositeKey const &rhs) {
    return std::tie(lhs.a, lhs.b) < std::tie(rhs.a, rhs.b);
  }

  friend bool operator==(CompositeKey const &lhs, uint32_t prefix) { return lhs.a == prefix; };

  friend bool operator<(CompositeKey const &lhs, uint32_t prefix) { return lhs.a < prefix; };

  uint32_t a, b;
};

TEST(SkipList, FindEqualOrGreaterPrefix) {
  memgraph::utils::SkipList<CompositeKey> list;
  {
    auto acc = list.access();
    for (uint32_t i : {100, 10, 5, 9, 15, 80}) {
      auto res = acc.insert(CompositeKey{42, i});
      ASSERT_EQ(*res.first, CompositeKey(42, i));
      ASSERT_TRUE(res.second);
    }
    auto it = acc.find_equal_or_greater(uint32_t{42});
    ASSERT_EQ(it->a, 42);
    ASSERT_EQ(it->b, 5);
  }
}

TEST(SkipList, Int) {
  memgraph::utils::SkipList<int64_t> list;
  {
    auto acc = list.access();
    for (int64_t i = -10; i <= 10; ++i) {
      auto res = acc.insert(i);
      ASSERT_EQ(*res.first, i);
      ASSERT_TRUE(res.second);
    }
    ASSERT_EQ(acc.size(), 21);
  }
  {
    auto acc = list.access();
    for (int64_t i = -10; i <= 10; ++i) {
      auto res = acc.insert(i);
      ASSERT_EQ(*res.first, i);
      ASSERT_FALSE(res.second);
    }
    ASSERT_EQ(acc.size(), 21);
  }
  {
    auto acc = list.access();
    int64_t val = -10;
    for (auto &item : acc) {
      ASSERT_EQ(item, val);
      ++val;
    }
    ASSERT_EQ(val, 11);
    ASSERT_EQ(acc.size(), 21);
  }
  {
    auto acc = list.access();
    for (int64_t i = -10; i <= 10; ++i) {
      auto it = acc.find(i);
      ASSERT_NE(it, acc.end());
      ASSERT_EQ(*it, i);
    }
    ASSERT_EQ(acc.size(), 21);
  }
  {
    auto acc = list.access();
    for (int64_t i = -10; i <= 10; ++i) {
      ASSERT_TRUE(acc.remove(i));
    }
    ASSERT_EQ(acc.size(), 0);
  }
  {
    auto acc = list.access();
    for (int64_t i = -10; i <= 10; ++i) {
      ASSERT_FALSE(acc.remove(i));
    }
    ASSERT_EQ(acc.size(), 0);
  }
}

TEST(SkipList, String) {
  memgraph::utils::SkipList<std::string> list;
  {
    auto acc = list.access();
    for (int64_t i = -10; i <= 10; ++i) {
      std::string str(fmt::format("str{}", i));
      auto res = acc.insert(str);
      ASSERT_EQ(*res.first, str);
      ASSERT_TRUE(res.second);
      ASSERT_NE(str, "");
    }
    ASSERT_EQ(acc.size(), 21);
  }
  {
    auto acc = list.access();
    for (int64_t i = -10; i <= 10; ++i) {
      std::string str(fmt::format("str{}", i));
      auto res = acc.insert(str);
      ASSERT_EQ(*res.first, str);
      ASSERT_FALSE(res.second);
      ASSERT_NE(str, "");
    }
    ASSERT_EQ(acc.size(), 21);
  }
  {
    auto acc = list.access();
    int64_t pos = 0;
    std::vector<int64_t> order{-1, -10, -2, -3, -4, -5, -6, -7, -8, -9, 0, 1, 10, 2, 3, 4, 5, 6, 7, 8, 9};
    for (auto &item : acc) {
      std::string str(fmt::format("str{}", order[pos]));
      ASSERT_EQ(item, str);
      ++pos;
    }
    ASSERT_EQ(pos, 21);
    ASSERT_EQ(acc.size(), 21);
  }
  {
    auto acc = list.access();
    for (int64_t i = -10; i <= 10; ++i) {
      std::string str(fmt::format("str{}", i));
      auto it = acc.find(str);
      ASSERT_NE(it, acc.end());
      ASSERT_EQ(*it, str);
    }
    ASSERT_EQ(acc.size(), 21);
  }
  {
    auto acc = list.access();
    for (int64_t i = -10; i <= 10; ++i) {
      std::string str(fmt::format("str{}", i));
      ASSERT_TRUE(acc.remove(str));
    }
    ASSERT_EQ(acc.size(), 0);
  }
  {
    auto acc = list.access();
    for (int64_t i = -10; i <= 10; ++i) {
      std::string str(fmt::format("str{}", i));
      ASSERT_FALSE(acc.remove(str));
    }
    ASSERT_EQ(acc.size(), 0);
  }
}

TEST(SkipList, StringMove) {
  memgraph::utils::SkipList<std::string> list;
  {
    auto acc = list.access();
    for (int64_t i = -10; i <= 10; ++i) {
      std::string str(fmt::format("str{}", i));
      std::string copy(str);
      auto res = acc.insert(std::move(str));
      ASSERT_EQ(str, "");
      ASSERT_EQ(*res.first, copy);
      ASSERT_TRUE(res.second);
    }
    ASSERT_EQ(acc.size(), 21);
  }
  {
    auto acc = list.access();
    for (int64_t i = -10; i <= 10; ++i) {
      std::string str(fmt::format("str{}", i));
      auto res = acc.insert(str);
      ASSERT_EQ(*res.first, str);
      ASSERT_FALSE(res.second);
      ASSERT_NE(str, "");
    }
    ASSERT_EQ(acc.size(), 21);
  }
}

TEST(SkipList, Basic) {
  memgraph::utils::SkipList<uint64_t> list;

  auto acc = list.access();

  auto insert_item = [&acc](auto item, bool inserted) {
    auto ret = acc.insert(item);
    ASSERT_NE(ret.first, acc.end());
    ASSERT_EQ(*ret.first, item);
    ASSERT_EQ(ret.second, inserted);
  };

  auto find_item = [&acc](auto item, bool found) {
    auto ret = acc.find(item);
    if (found) {
      ASSERT_NE(ret, acc.end());
      ASSERT_EQ(*ret, item);
    } else {
      ASSERT_EQ(ret, acc.end());
    }
  };

  ASSERT_FALSE(acc.contains(5));
  insert_item(5, true);
  insert_item(1, true);
  insert_item(2, true);
  insert_item(3, true);
  insert_item(4, true);
  insert_item(5, false);
  find_item(5, true);
  find_item(6, false);
  ASSERT_TRUE(acc.remove(5));
  ASSERT_FALSE(acc.remove(5));
  ASSERT_FALSE(acc.remove(6));
  ASSERT_EQ(acc.size(), 4);
}

struct OnlyCopyable {
  OnlyCopyable() = default;
  OnlyCopyable(OnlyCopyable &&) = delete;
  OnlyCopyable(const OnlyCopyable &) = default;
  OnlyCopyable &operator=(OnlyCopyable &&) = delete;
  OnlyCopyable &operator=(const OnlyCopyable &) = default;

  OnlyCopyable(const uint64_t val) : value{val} {}

  uint64_t value;
};

bool operator==(const OnlyCopyable &a, const OnlyCopyable &b) { return a.value == b.value; }

bool operator<(const OnlyCopyable &a, const OnlyCopyable &b) { return a.value < b.value; }

TEST(SkipList, OnlyCopyable) {
  memgraph::utils::SkipList<OnlyCopyable> list;
  std::vector<OnlyCopyable> vec{{1}, {2}, {3}, {4}, {5}};
  auto acc = list.access();
  auto ret = acc.insert(vec[1]);
  ASSERT_NE(ret.first, acc.end());
  ASSERT_EQ(*ret.first, OnlyCopyable{2});
  ASSERT_TRUE(ret.second);
}

struct OnlyMoveable {
  OnlyMoveable() = default;

  OnlyMoveable(uint64_t val) : value(val) {}

  OnlyMoveable(OnlyMoveable &&) = default;
  OnlyMoveable(const OnlyMoveable &) = delete;
  OnlyMoveable &operator=(OnlyMoveable &&) = default;
  OnlyMoveable &operator=(const OnlyMoveable &) = delete;
  uint64_t value;
};

bool operator==(const OnlyMoveable &a, const OnlyMoveable &b) { return a.value == b.value; }

bool operator<(const OnlyMoveable &a, const OnlyMoveable &b) { return a.value < b.value; }

TEST(SkipList, OnlyMoveable) {
  memgraph::utils::SkipList<OnlyMoveable> list;
  std::vector<OnlyMoveable> vec;
  vec.push_back({1});
  vec.push_back({2});
  auto acc = list.access();
  auto ret = acc.insert(std::move(vec[1]));
  ASSERT_NE(ret.first, acc.end());
  ASSERT_EQ(*ret.first, OnlyMoveable{2});
  ASSERT_TRUE(ret.second);
}

TEST(SkipList, Const) {
  memgraph::utils::SkipList<uint64_t> list;

  auto func = [](const memgraph::utils::SkipList<uint64_t> &lst) {
    auto acc = lst.access();
    return acc.find(5);
  };

  auto acc = list.access();

  MG_ASSERT(func(list) == acc.end());
}

struct MapObject {
  uint64_t key;
  std::string value;
};

bool operator==(const MapObject &a, const MapObject &b) { return a.key == b.key; }

bool operator<(const MapObject &a, const MapObject &b) { return a.key < b.key; }

bool operator==(const MapObject &a, const uint64_t &b) { return a.key == b; }

bool operator<(const MapObject &a, const uint64_t &b) { return a.key < b; }

TEST(SkipList, MapExample) {
  memgraph::utils::SkipList<MapObject> list;
  {
    auto accessor = list.access();

    // Inserts an object into the list.
    ASSERT_TRUE(accessor.insert(MapObject{5, "hello world"}).second);

    // This operation will return an iterator that isn't equal to
    // `accessor.end()`. This is because the comparison operators only use
    // the key field for comparison, the value field is ignored.
    ASSERT_NE(accessor.find(MapObject{5, "this probably isn't desired"}), accessor.end());

    // This will also succeed in removing the object.
    ASSERT_TRUE(accessor.remove(MapObject{5, "not good"}));
  }

  {
    auto accessor = list.access();

    // Inserts an object into the list.
    ASSERT_TRUE(accessor.insert({5, "hello world"}).second);

    // This successfully finds the inserted object.
    ASSERT_NE(accessor.find(5), accessor.end());

    // This successfully removes the inserted object.
    ASSERT_TRUE(accessor.remove(5));
  }
}

TEST(SkipList, Move) {
  memgraph::utils::SkipList<int64_t> list;

  {
    auto acc = list.access();
    for (int64_t i = -1000; i <= 1000; ++i) {
      acc.insert(i);
    }
    ASSERT_EQ(acc.size(), 2001);
  }

  {
    auto acc = list.access();
    int64_t val = -1000;
    for (auto &item : acc) {
      ASSERT_EQ(item, val);
      ++val;
    }
    ASSERT_EQ(val, 1001);
    ASSERT_EQ(acc.size(), 2001);
  }

  memgraph::utils::SkipList<int64_t> moved(std::move(list));

  {
    auto acc = moved.access();
    int64_t val = -1000;
    for (auto &item : acc) {
      ASSERT_EQ(item, val);
      ++val;
    }
    ASSERT_EQ(val, 1001);
    ASSERT_EQ(acc.size(), 2001);
  }

  {
    auto acc = list.access();
    ASSERT_DEATH(acc.insert(5), "");
  }
}

// clear() is what frees a large storage during a replica force-reset, and it reports nothing on its own -- size_ is
// only zeroed once the walk finishes. An RPC handler waiting on that teardown relies on this callback to tell its peer
// it is still alive, so a silent clear() is a peer timeout.
TEST(SkipList, ClearReportsProgress) {
  memgraph::utils::SkipList<int64_t> list;
  constexpr uint64_t kInterval = memgraph::utils::kClearProgressMask + 1;
  constexpr int64_t kElements = 3 * kInterval;

  {
    auto acc = list.access();
    for (int64_t i = 0; i < kElements; ++i) {
      ASSERT_TRUE(acc.insert(i).second);
    }
  }

  uint64_t reports = 0;
  list.clear([&reports] { ++reports; });

  EXPECT_EQ(reports, 3) << "expected one report per " << kInterval << " destroyed nodes";
  {
    auto acc = list.access();
    EXPECT_EQ(acc.size(), 0);
  }
}

// A clear() with no callback must still work: that is how every caller outside the recovery paths uses it, including
// ~SkipList.
TEST(SkipList, ClearWithoutProgressCallback) {
  memgraph::utils::SkipList<int64_t> list;
  {
    auto acc = list.access();
    for (int64_t i = 0; i < 100; ++i) {
      ASSERT_TRUE(acc.insert(i).second);
    }
  }

  list.clear();

  auto acc = list.access();
  EXPECT_EQ(acc.size(), 0);
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST(SkipList, Clear) {
  memgraph::utils::SkipList<int64_t> list;

  {
    auto acc = list.access();
    for (int64_t i = -1000; i <= 1000; ++i) {
      acc.insert(i);
    }
    ASSERT_EQ(acc.size(), 2001);
  }

  {
    auto acc = list.access();
    int64_t val = -1000;
    for (auto &item : acc) {
      ASSERT_EQ(item, val);
      ++val;
    }
    ASSERT_EQ(val, 1001);
    ASSERT_EQ(acc.size(), 2001);
  }

  list.clear();

  {
    auto acc = list.access();
    uint64_t count = 0;
    for (auto it = acc.begin(); it != acc.end(); ++it) {
      ++count;
    }
    ASSERT_EQ(count, 0);
    ASSERT_EQ(acc.size(), 0);
  }

  {
    auto acc = list.access();
    for (int64_t i = -1000; i <= 1000; ++i) {
      acc.insert(i);
    }
    ASSERT_EQ(acc.size(), 2001);
  }

  {
    auto acc = list.access();
    int64_t val = -1000;
    for (auto &item : acc) {
      ASSERT_EQ(item, val);
      ++val;
    }
    ASSERT_EQ(val, 1001);
    ASSERT_EQ(acc.size(), 2001);
  }
}

struct Inception {
  uint64_t id;
  memgraph::utils::SkipList<uint64_t> data;
};

bool operator==(const Inception &a, const Inception &b) { return a.id == b.id; }

bool operator<(const Inception &a, const Inception &b) { return a.id < b.id; }

bool operator==(const Inception &a, const uint64_t &b) { return a.id == b; }

bool operator<(const Inception &a, const uint64_t &b) { return a.id < b; }

TEST(SkipList, Inception) {
  memgraph::utils::SkipList<Inception> list;

  {
    for (uint64_t i = 0; i < 5; ++i) {
      memgraph::utils::SkipList<uint64_t> inner;
      auto acc_inner = inner.access();
      for (uint64_t j = 0; j < 100; ++j) {
        acc_inner.insert(j + 1000 * i);
      }
      ASSERT_EQ(acc_inner.size(), 100);
      auto acc = list.access();
      acc.insert(Inception{i, std::move(inner)});
      auto dead = inner.access();
      ASSERT_DEATH(dead.insert(5), "");
    }
  }

  {
    ASSERT_EQ(list.size(), 5);
    for (uint64_t i = 0; i < 5; ++i) {
      auto acc = list.access();
      auto it = acc.find(i);
      ASSERT_NE(it, acc.end());
      ASSERT_EQ(it->id, i);
      auto acc_inner = it->data.access();
      ASSERT_EQ(acc_inner.size(), 100);
      for (uint64_t j = 0; j < 100; ++j) {
        auto it_inner = acc_inner.find(j + 1000 * i);
        ASSERT_NE(it_inner, acc_inner.end());
        ASSERT_EQ(*it_inner, j + 1000 * i);
      }
    }
  }
}

TEST(SkipList, FindEqualOrGreater) {
  memgraph::utils::SkipList<uint64_t> list;

  {
    auto acc = list.access();
    for (uint64_t i = 1000; i < 2000; i += 2) {
      auto ret = acc.insert(i);
      ASSERT_NE(ret.first, acc.end());
      ASSERT_EQ(*ret.first, i);
      ASSERT_TRUE(ret.second);
    }
  }

  {
    auto acc = list.access();
    for (uint64_t i = 0; i < 1000; ++i) {
      auto it = acc.find_equal_or_greater(i);
      ASSERT_NE(it, acc.end());
      ASSERT_EQ(*it, 1000);
    }
    for (uint64_t i = 1000; i < 1999; ++i) {
      auto it = acc.find_equal_or_greater(i);
      ASSERT_NE(it, acc.end());
      ASSERT_EQ(*it, i + (i % 2 == 0 ? 0 : 1));
    }
    for (uint64_t i = 1999; i < 3000; ++i) {
      auto it = acc.find_equal_or_greater(i);
      ASSERT_EQ(it, acc.end());
    }
  }
}

struct Counter {
  int64_t key;
  int64_t value;
};

bool operator==(const Counter &a, const Counter &b) { return a.key == b.key && a.value == b.value; }

bool operator<(const Counter &a, const Counter &b) {
  if (a.key == b.key) return a.value < b.value;
  return a.key < b.key;
}

bool operator==(const Counter &a, int64_t b) { return a.key == b; }

bool operator<(const Counter &a, int64_t b) { return a.key < b; }

TEST(SkipList, EstimateCount) {
  memgraph::utils::SkipList<Counter> list;

  // 100k elements will yield an expected maximum height of 17
  const int kMaxElements = 100;
  const int kElementMembers = 1000;

  {
    auto acc = list.access();
    for (int64_t i = 0; i < kMaxElements; ++i) {
      for (int64_t j = 0; j < kElementMembers; ++j) {
        auto ret = acc.insert({i, j});
        ASSERT_NE(ret.first, acc.end());
        ASSERT_EQ(ret.first->key, i);
        ASSERT_EQ(ret.first->value, j);
        ASSERT_TRUE(ret.second);
      }
    }
  }

  {
    uint64_t delta_min = std::numeric_limits<uint64_t>::max(), delta_max = 0, delta_avg = 0;
    auto acc = list.access();
    memgraph::utils::Timer timer;
    for (int64_t i = 0; i < kMaxElements; ++i) {
      uint64_t count = acc.estimate_count(i);
      uint64_t delta = count >= kElementMembers ? count - kElementMembers : kElementMembers - count;
      delta_min = std::min(delta_min, delta);
      delta_max = std::max(delta_max, delta);
      delta_avg += delta;
    }
    auto duration = timer.Elapsed().count();

    delta_avg /= kMaxElements;

    std::cout << "Results for estimation from default layer:" << std::endl;
    std::cout << "    min(delta) = " << delta_min << std::endl;
    std::cout << "    avg(delta) = " << delta_avg << std::endl;
    std::cout << "    max(delta) = " << delta_max << std::endl;
    std::cout << "    duration   = " << duration << " s" << std::endl;
  }

  {
    auto acc = list.access();
    for (int64_t i = 0; i < kMaxElements; ++i) {
      uint64_t count = acc.estimate_count(i, 1);
      ASSERT_EQ(count, kElementMembers);
    }
  }
}

#define MAKE_RANGE_BOTH_DEFINED_TEST(lower, upper)                                                  \
  {                                                                                                 \
    for (int64_t i = 0; i < 10; ++i) {                                                              \
      for (int64_t j = 0; j < 10; ++j) {                                                            \
        auto acc = list.access();                                                                   \
        uint64_t blocks = 0;                                                                        \
        if (memgraph::utils::BoundType::lower == memgraph::utils::BoundType::EXCLUSIVE &&           \
            memgraph::utils::BoundType::upper == memgraph::utils::BoundType::EXCLUSIVE) {           \
          if (j > i) {                                                                              \
            blocks = j - i - 1;                                                                     \
          }                                                                                         \
        } else {                                                                                    \
          if (j >= i) {                                                                             \
            blocks = j - i;                                                                         \
            if (memgraph::utils::BoundType::lower == memgraph::utils::BoundType::INCLUSIVE &&       \
                memgraph::utils::BoundType::upper == memgraph::utils::BoundType::INCLUSIVE) {       \
              ++blocks;                                                                             \
            }                                                                                       \
          }                                                                                         \
        }                                                                                           \
        uint64_t count = acc.estimate_range_count<int64_t>(                                         \
            {{i, memgraph::utils::BoundType::lower}}, {{j, memgraph::utils::BoundType::upper}}, 1); \
        ASSERT_EQ(count, kElementMembers * blocks);                                                 \
      }                                                                                             \
    }                                                                                               \
  }

#define MAKE_RANGE_LOWER_INFINITY_TEST(upper_value, upper_type, blocks)                                              \
  {                                                                                                                  \
    auto acc = list.access();                                                                                        \
    uint64_t count =                                                                                                 \
        acc.estimate_range_count<int64_t>(std::nullopt, {{upper_value, memgraph::utils::BoundType::upper_type}}, 1); \
    ASSERT_EQ(count, kElementMembers * blocks);                                                                      \
  }

#define MAKE_RANGE_UPPER_INFINITY_TEST(lower_value, lower_type, blocks)                                              \
  {                                                                                                                  \
    auto acc = list.access();                                                                                        \
    uint64_t count =                                                                                                 \
        acc.estimate_range_count<int64_t>({{lower_value, memgraph::utils::BoundType::lower_type}}, std::nullopt, 1); \
    ASSERT_EQ(count, kElementMembers * blocks);                                                                      \
  }

TEST(SkipList, EstimateRangeCount) {
  memgraph::utils::SkipList<Counter> list;

  // 100k elements will yield an expected maximum height of 17
  const int kMaxElements = 100;
  const int kElementMembers = 1000;

  {
    auto acc = list.access();
    for (int64_t i = 0; i < kMaxElements; ++i) {
      for (int64_t j = 0; j < kElementMembers; ++j) {
        auto ret = acc.insert({i, j});
        ASSERT_NE(ret.first, acc.end());
        ASSERT_EQ(ret.first->key, i);
        ASSERT_EQ(ret.first->value, j);
        ASSERT_TRUE(ret.second);
      }
    }
  }

  {
    uint64_t delta_min = std::numeric_limits<uint64_t>::max(), delta_max = 0, delta_avg = 0;
    auto acc = list.access();
    memgraph::utils::Timer timer;
    for (int64_t i = 0; i < kMaxElements; ++i) {
      uint64_t count = acc.estimate_range_count<int64_t>(std::nullopt, {{i, memgraph::utils::BoundType::INCLUSIVE}});
      uint64_t must_have = kElementMembers * (i + 1);
      uint64_t delta = count >= must_have ? count - must_have : must_have - count;
      delta_min = std::min(delta_min, delta);
      delta_max = std::max(delta_max, delta);
      delta_avg += delta;
    }
    auto duration = timer.Elapsed().count();

    delta_avg /= kMaxElements;

    std::cout << "Results for estimation from default layer:" << std::endl;
    std::cout << "    min(delta) = " << delta_min << std::endl;
    std::cout << "    avg(delta) = " << delta_avg << std::endl;
    std::cout << "    max(delta) = " << delta_max << std::endl;
    std::cout << "    duration   = " << duration << " s" << std::endl;
  }

  MAKE_RANGE_BOTH_DEFINED_TEST(INCLUSIVE, INCLUSIVE);
  MAKE_RANGE_BOTH_DEFINED_TEST(INCLUSIVE, EXCLUSIVE);
  MAKE_RANGE_BOTH_DEFINED_TEST(EXCLUSIVE, INCLUSIVE);
  MAKE_RANGE_BOTH_DEFINED_TEST(EXCLUSIVE, EXCLUSIVE);

  MAKE_RANGE_LOWER_INFINITY_TEST(10, INCLUSIVE, 11);
  MAKE_RANGE_LOWER_INFINITY_TEST(10, EXCLUSIVE, 10);
  MAKE_RANGE_LOWER_INFINITY_TEST(0, INCLUSIVE, 1);
  MAKE_RANGE_LOWER_INFINITY_TEST(0, EXCLUSIVE, 0);
  MAKE_RANGE_LOWER_INFINITY_TEST(-10, INCLUSIVE, 0);
  MAKE_RANGE_LOWER_INFINITY_TEST(-10, EXCLUSIVE, 0);

  MAKE_RANGE_UPPER_INFINITY_TEST(89, INCLUSIVE, 11);
  MAKE_RANGE_UPPER_INFINITY_TEST(89, EXCLUSIVE, 10);
  MAKE_RANGE_UPPER_INFINITY_TEST(99, INCLUSIVE, 1);
  MAKE_RANGE_UPPER_INFINITY_TEST(99, EXCLUSIVE, 0);
  MAKE_RANGE_UPPER_INFINITY_TEST(109, INCLUSIVE, 0);
  MAKE_RANGE_UPPER_INFINITY_TEST(109, EXCLUSIVE, 0);

  {
    auto acc = list.access();
    uint64_t count = acc.estimate_range_count<int64_t>(std::nullopt, std::nullopt, 1);
    ASSERT_EQ(count, kMaxElements * kElementMembers);
  }
}

TEST(SkipList, EstimateRangeCountLowerBoundNeedNotBeInTheList) {
  // A range is described by where its bounds fall between the keys, not by the keys themselves, so
  // a bound that no element matches has to count the same elements as the next key above it.
  memgraph::utils::SkipList<Counter> list;
  const int64_t kKeys = 100;
  const int64_t kMembers = 10;
  {
    auto acc = list.access();
    for (int64_t key = 0; key < kKeys; ++key) {
      for (int64_t member = 0; member < kMembers; ++member) {
        ASSERT_TRUE(acc.insert({key * 2, member}).second);
      }
    }
  }

  auto acc = list.access();
  using memgraph::utils::BoundType;
  for (int64_t absent : {1, 51, 197}) {
    auto const from_absent = acc.estimate_range_count<int64_t>({{absent, BoundType::INCLUSIVE}}, std::nullopt, 1);
    auto const from_next_key = acc.estimate_range_count<int64_t>({{absent + 1, BoundType::INCLUSIVE}}, std::nullopt, 1);
    EXPECT_GT(from_next_key, 0);
    EXPECT_EQ(from_absent, from_next_key);
  }

  // An absent bound inside a bounded range behaves the same way.
  auto const bounded_from_absent =
      acc.estimate_range_count<int64_t>({{51, BoundType::INCLUSIVE}}, {{59, BoundType::INCLUSIVE}}, 1);
  EXPECT_EQ(bounded_from_absent, 4 * kMembers);  // keys 52, 54, 56, 58
}

namespace filtered_count {
// The height `insert` draws next from `thread_local_mt19937` (`SkipListNode_base::gen_height`, 32 layers).
int NextHeight(std::mt19937 &gen) {
  static_assert(memgraph::utils::kSkipListMaxHeight == 32);
  uint32_t const value = gen();
  return value == 0 ? 32 : __builtin_ffs(static_cast<int>(value));
}

struct Branches {
  int walked = 0;
  int sampled = 0;
  int aborted = 0;
  int unresolved = 0;  // a sampled layer saw no match, so the range holds under one sample's worth
  int at_matches = 0;  // a layer stopped with exactly kSkipListCountSampleMatches matches
  int at_range = 0;    // a layer stopped with exactly kSkipListCountSampleRange range nodes
  int at_limit = 0;    // a layer walk ended with exactly kSkipListCountMaxLayerWalk range nodes, one short of an abort
  int abort_own = 0;   // an aborted layer's own count beat the layer above
  int abort_unresolved = 0;  // an aborted layer and the layer above sampled no match
};

// The layer descent over node heights in list order: entries at positions [lo, hi] that pass `pass`.
memgraph::utils::FilteredRangeCount Model(std::vector<int> const &heights, int64_t lo, int64_t hi, auto const &pass,
                                          Branches &branches) {
  using memgraph::utils::kSkipListCountSampleMatches, memgraph::utils::kSkipListCountSampleRange;
  auto const layers = memgraph::utils::SkipListLayerForCountEstimation(heights.size());
  auto count_on = [&](int layer, uint64_t cap, uint64_t &c, uint64_t &f) {
    c = f = 0;
    for (auto pos = lo; pos <= hi; ++pos) {
      if (heights[pos] <= layer) continue;
      ++c;
      if (pass(pos)) ++f;
      if (c > cap) return true;
    }
    return false;
  };
  uint64_t c = 0;
  uint64_t f = 0;
  if (layers == 1) {
    count_on(0, memgraph::utils::kSkipListCountMaxLayerWalk, c, f);
    ++branches.walked;
    return {.sampled = f, .visited = c, .layer = 0, .exact = true};
  }
  uint64_t f_above = 0;
  uint64_t c_above = 0;
  // Layers above the tallest node hold nothing in the range.
  for (int layer = *std::ranges::max_element(heights) - 1; layer >= 0; --layer) {
    auto const aborted = count_on(layer, memgraph::utils::kSkipListCountMaxLayerWalk, c, f);
    if (!aborted && c == memgraph::utils::kSkipListCountMaxLayerWalk) ++branches.at_limit;
    auto const above = static_cast<uint8_t>(layer + 1);
    memgraph::utils::FilteredRangeCount got{};
    if (aborted) {
      ++branches.aborted;
      auto const own = (f << layer) > (f_above << above);
      if (own) ++branches.abort_own;
      got = own ? memgraph::utils::FilteredRangeCount{.sampled = f,
                                                      .visited = c,
                                                      .layer = static_cast<uint8_t>(layer),
                                                      .exact = false}
                : memgraph::utils::FilteredRangeCount{
                      .sampled = f_above, .visited = c_above, .layer = above, .exact = false};
      if (got.sampled == 0) ++branches.abort_unresolved;
    } else if (layer == 0) {
      ++branches.walked;
      return {.sampled = f, .visited = c, .layer = 0, .exact = true};
    } else if (f >= kSkipListCountSampleMatches || c >= kSkipListCountSampleRange) {
      ++branches.sampled;
      if (f == kSkipListCountSampleMatches) ++branches.at_matches;
      if (c == kSkipListCountSampleRange) ++branches.at_range;
      got = {.sampled = f, .visited = c, .layer = static_cast<uint8_t>(layer), .exact = false};
    } else {
      f_above = f;
      c_above = c;
      continue;
    }
    if (got.sampled == 0) ++branches.unresolved;
    return got;
  }
  return {.sampled = 0, .visited = 0, .layer = 0, .exact = true};
}

// Inserts keys 0..n-1 in order and returns each key's height.
std::vector<int> InsertSequential(memgraph::utils::SkipList<int64_t> &list, int64_t n, uint32_t seed) {
  memgraph::utils::detail::thread_local_mt19937().seed(seed);
  std::mt19937 replay{seed};
  std::vector<int> heights;
  auto acc = list.access();
  for (int64_t key = 0; key < n; ++key) {
    heights.push_back(NextHeight(replay));
    MG_ASSERT(acc.insert(key).second);
  }
  return heights;
}

template <typename T>
std::optional<memgraph::utils::Bound<T>> Incl(T key) {
  return memgraph::utils::MakeBoundInclusive(key);
}

// Compares and prints readably: gtest would show a uint8_t layer as a character.
auto Fields(memgraph::utils::FilteredRangeCount const &c) {
  return std::tuple{c.sampled, c.visited, static_cast<int>(c.layer), c.exact};
}

}  // namespace filtered_count

TEST(SkipList, EstimateFilteredRangeCountMatchesLayerModel) {
  using filtered_count::Branches;
  Branches branches;
  for (int64_t const n : {500, 501, 1000, 10'000}) {
    for (uint32_t seed = 0; seed < 5; ++seed) {
      memgraph::utils::SkipList<int64_t> list;
      auto const heights = filtered_count::InsertSequential(list, n, seed);
      auto acc = list.access();
      std::mt19937 rng{seed + 100};
      for (int q = 0; q < 100; ++q) {
        auto lo = std::uniform_int_distribution<int64_t>{0, n - 1}(rng);
        auto hi = std::uniform_int_distribution<int64_t>{lo, std::min(n - 1, lo + (n >> (q % 8)))}(rng);
        auto const open = q % 10 == 0;
        if (open) {
          lo = 0;
          hi = n - 1;
        }
        auto const modulus = std::array<int64_t, 4>{1, 2, 37, 1000}[(q / 8) % 4];  // every width meets every filter
        auto const pass = [&](int64_t key) { return key % modulus == 3 % modulus; };
        auto const expected = filtered_count::Model(heights, lo, hi, pass, branches);
        auto const got =
            open ? acc.estimate_filtered_count(pass)
                 : acc.estimate_filtered_range_count(filtered_count::Incl(lo), filtered_count::Incl(hi), pass);
        ASSERT_EQ(filtered_count::Fields(got), filtered_count::Fields(expected))
            << fmt::format("n {} seed {} [{}, {}] % {}", n, seed, lo, hi, modulus);
      }
    }
  }
  // Ranges cut from the heights: exactly kRange or kWalk nodes on a layer, and kRange - 1 on layers 3 and 2, whose
  // next layer may abort; modulus 1 never passes.
  using memgraph::utils::kSkipListCountMaxLayerWalk, memgraph::utils::kSkipListCountSampleRange;
  auto constexpr kRange = static_cast<int>(kSkipListCountSampleRange);
  auto constexpr kWalk = static_cast<int>(kSkipListCountMaxLayerWalk);
  for (uint32_t seed = 0; seed < 20; ++seed) {
    memgraph::utils::SkipList<int64_t> list;
    auto const heights = filtered_count::InsertSequential(list, 10'000, seed);
    auto acc = list.access();
    auto const kth_on = [&](int layer, int k) {
      for (int64_t pos = 0, seen = 0; pos < std::ssize(heights); ++pos) {
        if (heights[pos] > layer && ++seen == k) return pos;
      }
      return std::ssize(heights) - 1;
    };
    for (auto const [hi, modulus] : {std::pair{kth_on(1, kRange), int64_t{1000}},
                                     std::pair{kth_on(3, kRange) - 1, int64_t{37}},
                                     std::pair{kth_on(2, kRange) - 1, int64_t{1}},
                                     std::pair{kth_on(1, kWalk), int64_t{37}},
                                     std::pair{kth_on(1, kWalk), int64_t{1000}},
                                     std::pair{kth_on(0, kWalk), int64_t{37}},
                                     std::pair{kth_on(0, kWalk), int64_t{1000}}}) {
      auto const pass = [&](int64_t key) { return key % modulus == 3; };
      auto const expected = filtered_count::Model(heights, 0, hi, pass, branches);
      auto const got =
          acc.estimate_filtered_range_count(filtered_count::Incl(int64_t{0}), filtered_count::Incl(hi), pass);
      ASSERT_EQ(filtered_count::Fields(got), filtered_count::Fields(expected))
          << fmt::format("seed {} [0, {}] % {}", seed, hi, modulus);
    }
  }
  // Every branch of the descent ran, and each threshold was met exactly at least once.
  EXPECT_GT(branches.walked, 0);
  EXPECT_GT(branches.sampled, 0);
  EXPECT_GT(branches.aborted, 0);
  EXPECT_GT(branches.unresolved, 0);
  EXPECT_GT(branches.abort_unresolved, 0);
  EXPECT_GT(branches.at_matches, 0);
  EXPECT_GT(branches.at_range, 0);
  EXPECT_GT(branches.at_limit, 0);
  EXPECT_GT(branches.abort_own, 0);
}

TEST(SkipList, SamplingLayerIsTheHighestThatMeetsTheTarget) {
  using memgraph::utils::SkipListLayerForSampleCount;
  // Layer L holds about N >> L items, so the layer chosen is the last one still holding `target` of them.
  static_assert(SkipListLayerForSampleCount(128, 64) == 1);  // 128 >> 1 == 64, 128 >> 2 == 32
  static_assert(SkipListLayerForSampleCount(1'000'000, 64) == 13);
  static_assert(SkipListLayerForSampleCount(1'000'000, 1) == 19);
  // A target the list cannot meet, and a target of none, both walk every item.
  static_assert(SkipListLayerForSampleCount(64, 64) == 0);
  static_assert(SkipListLayerForSampleCount(10, 64) == 0);
  static_assert(SkipListLayerForSampleCount(0, 64) == 0);
  static_assert(SkipListLayerForSampleCount(1'000'000, 0) == 0);
  // No layer above the list's height.
  static_assert(SkipListLayerForSampleCount(std::numeric_limits<uint64_t>::max(), 1) ==
                memgraph::utils::kSkipListMaxHeight - 1);
}

TEST(SkipList, SamplingRangeSpreadsOverTheListInOrder) {
  constexpr int64_t kN = 100'000;
  memgraph::utils::SkipList<int64_t> list;
  {
    auto acc = list.access();
    for (int64_t i = 0; i < kN; ++i) MG_ASSERT(acc.insert(i).second);
  }
  auto acc = list.access();
  for (uint64_t const target : {uint64_t{1}, uint64_t{8}, uint64_t{64}, uint64_t{1024}}) {
    auto const sample = acc.sampling_range(target);
    ASSERT_EQ(sample.level(), memgraph::utils::SkipListLayerForSampleCount(kN, target)) << "target " << target;
    ASSERT_EQ(sample.items_per_sample(), uint64_t{1} << sample.level());

    std::vector<int64_t> const seen(sample.begin(), sample.end());
    EXPECT_TRUE(std::ranges::is_sorted(seen)) << "target " << target;
    EXPECT_EQ(std::ranges::adjacent_find(seen), seen.end()) << "an item was sampled twice, target " << target;

    // A 1-in-2^level sample of kN items. The bound is loose enough that no seed fails it and tight enough that a
    // walk of the wrong layer does.
    auto const expected = static_cast<double>(kN) / static_cast<double>(sample.items_per_sample());
    EXPECT_GT(static_cast<double>(seen.size()), expected / 4.0) << "target " << target;
    EXPECT_LT(static_cast<double>(seen.size()), expected * 4.0) << "target " << target;

    // Heights are drawn independently of the values, so a sample reaches both ends of the key range. This is what
    // makes the walk usable for fenceposts.
    if (seen.size() >= 32) {
      EXPECT_LT(seen.front(), kN / 10) << "target " << target;
      EXPECT_GT(seen.back(), kN - kN / 10) << "target " << target;
    }
  }
}

TEST(SkipList, SamplingRangeOfAnEmptyAndATinyList) {
  memgraph::utils::SkipList<int64_t> empty;
  auto empty_acc = empty.access();
  auto const none = empty_acc.sampling_range(64);
  EXPECT_EQ(none.begin(), none.end());

  memgraph::utils::SkipList<int64_t> list;
  {
    auto acc = list.access();
    for (int64_t i = 0; i < 10; ++i) MG_ASSERT(acc.insert(i).second);
  }
  auto acc = list.access();
  auto const sample = acc.sampling_range(64);
  EXPECT_EQ(sample.level(), 0);
  EXPECT_EQ(sample.items_per_sample(), 1);
  std::vector<int64_t> const seen(sample.begin(), sample.end());
  EXPECT_EQ(seen, (std::vector<int64_t>{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}));
}

// A filtered count reads two numbers off one walk: what passed the filter, and what the walk had to step over to
// find it. A caller paying for the walk needs the second.
TEST(SkipList, FilteredCountReportsWhatTheWalkVisited) {
  memgraph::utils::SkipList<int64_t> list;
  {
    auto acc = list.access();
    for (int64_t i = 0; i < 400; ++i) MG_ASSERT(acc.insert(i).second);
  }
  auto acc = list.access();
  auto const count = acc.estimate_filtered_count([](int64_t key) { return key % 10 == 0; });
  ASSERT_TRUE(count.exact) << "400 items are walked in full, so both numbers are counts";
  EXPECT_EQ(count.estimate(), 40);
  EXPECT_EQ(count.range_estimate(), 400);
}

template <typename TElem, typename TCmp>
void BenchmarkEstimateAverageNumberOfEquals(memgraph::utils::SkipList<TElem> *list, const TCmp &cmp) {
  std::cout << "List size: " << list->size() << std::endl;
  std::cout << "The index will use layer " << memgraph::utils::SkipListLayerForAverageEqualsEstimation(list->size())
            << std::endl;
  auto acc = list->access();
  for (int layer = 1; layer <= memgraph::utils::kSkipListMaxHeight; ++layer) {
    memgraph::utils::Timer timer;
    auto estimate = acc.estimate_average_number_of_equals(cmp, layer);
    auto duration = timer.Elapsed().count();
    std::cout << "Estimate on layer " << layer << " is " << estimate << " in " << duration << std::endl;
  }
}

TEST(SkipList, EstimateAverageNumberOfEquals1) {
  memgraph::utils::SkipList<Counter> list;

  // ~500k elements will yield an expected maximum height of 19.
  const int kMaxElements = 1000;

  // Create a list that has 1, then 2, then 3, then 4, ..., up to
  // `kMaxElements` same keys next to each other.
  {
    auto acc = list.access();
    for (int64_t i = 1; i <= kMaxElements; ++i) {
      for (int64_t j = 1; j <= i; ++j) {
        auto ret = acc.insert({i, j});
        ASSERT_NE(ret.first, acc.end());
        ASSERT_EQ(ret.first->key, i);
        ASSERT_EQ(ret.first->value, j);
        ASSERT_TRUE(ret.second);
      }
    }
  }

  // There are `kMaxElements * (kMaxElements + 1) / 2` members in the list.
  ASSERT_EQ(list.size(), kMaxElements * (kMaxElements + 1) / 2);

  // Benchmark the estimation function.
  BenchmarkEstimateAverageNumberOfEquals(&list, [](const auto &a, const auto &b) { return a.key == b.key; });

  // Verify that the estimate on the lowest layer is correct.
  {
    auto acc = list.access();
    uint64_t count =
        acc.estimate_average_number_of_equals([](const auto &a, const auto &b) { return a.key == b.key; }, 1);
    // There are `kMaxElements` unique elements when observing the data with
    // the specified equation operator so we divide the number of elements with
    // `kMaxElements`.
    ASSERT_EQ(list.size(), kMaxElements * (kMaxElements + 1) / 2);
    ASSERT_EQ(count, (kMaxElements + 1) / 2);
  }
}

TEST(SkipList, EstimateAverageNumberOfEquals2) {
  memgraph::utils::SkipList<Counter> list;

  // 100k elements will yield an expected maximum height of 17.
  const int kMaxElements = 100'000;
  const int kElementMembers = 1;

  // Create a list that has `kMaxElements` sets of `kElementMembers` items that
  // have same keys.
  {
    auto acc = list.access();
    for (int64_t i = 0; i < kMaxElements; ++i) {
      for (int64_t j = 0; j < kElementMembers; ++j) {
        auto ret = acc.insert({i, j});
        ASSERT_NE(ret.first, acc.end());
        ASSERT_EQ(ret.first->key, i);
        ASSERT_EQ(ret.first->value, j);
        ASSERT_TRUE(ret.second);
      }
    }
  }

  // There are `kMaxElements * kElementMembers` members in the list.
  ASSERT_EQ(list.size(), kMaxElements * kElementMembers);

  // Benchmark the estimation function.
  BenchmarkEstimateAverageNumberOfEquals(&list, [](const auto &a, const auto &b) { return a.key == b.key; });

  // Verify that the estimate on the lowest layer is correct.
  {
    auto acc = list.access();
    uint64_t count =
        acc.estimate_average_number_of_equals([](const auto &a, const auto &b) { return a.key == b.key; }, 1);
    ASSERT_EQ(count, kElementMembers);
  }
}

TEST(SkipList, EstimateAverageNumberOfEquals3) {
  memgraph::utils::SkipList<Counter> list;

  // 100k elements will yield an expected maximum height of 17
  const int kMaxElements = 100;
  const int kElementMembers = 1000;

  // Create a list that has `kMaxElements` sets of `kElementMembers` items that
  // have same keys.
  {
    auto acc = list.access();
    for (int64_t i = 0; i < kMaxElements; ++i) {
      for (int64_t j = 0; j < kElementMembers; ++j) {
        auto ret = acc.insert({i, j});
        ASSERT_NE(ret.first, acc.end());
        ASSERT_EQ(ret.first->key, i);
        ASSERT_EQ(ret.first->value, j);
        ASSERT_TRUE(ret.second);
      }
    }
  }

  // There are `kMaxElements * kElementMembers` members in the list.
  ASSERT_EQ(list.size(), kMaxElements * kElementMembers);

  // Benchmark the estimation function.
  BenchmarkEstimateAverageNumberOfEquals(&list, [](const auto &a, const auto &b) { return a.key == b.key; });

  // Verify that the estimate on the lowest layer is correct.
  {
    auto acc = list.access();
    uint64_t count =
        acc.estimate_average_number_of_equals([](const auto &a, const auto &b) { return a.key == b.key; }, 1);
    ASSERT_EQ(count, kElementMembers);
  }
}

TEST(SkipList, EstimateAverageNumberOfEquals4) {
  memgraph::utils::SkipList<Counter> list;

  // ~300k elements will yield an expected maximum height of 18.
  const int kMaxElements = 100'000;

  // Create a list that has `kMaxElements` sets of 1 or 3 items that have same
  // keys. The bias is 70% for a set that has 3 items, and 30% for a set that
  // has 1 items.
  std::mt19937 gen{std::random_device{}()};
  std::uniform_real_distribution<> dis(0.0, 1.0);
  {
    auto acc = list.access();
    for (int64_t i = 0; i < kMaxElements; ++i) {
      for (int64_t j = 0; j < (dis(gen) < 0.7 ? 3 : 1); ++j) {
        auto ret = acc.insert({i, j});
        ASSERT_NE(ret.first, acc.end());
        ASSERT_EQ(ret.first->key, i);
        ASSERT_EQ(ret.first->value, j);
        ASSERT_TRUE(ret.second);
      }
    }
  }

  // Benchmark the estimation function.
  BenchmarkEstimateAverageNumberOfEquals(&list, [](const auto &a, const auto &b) { return a.key == b.key; });

  // Verify that the estimate on the lowest layer is correct.
  {
    auto acc = list.access();
    uint64_t count =
        acc.estimate_average_number_of_equals([](const auto &a, const auto &b) { return a.key == b.key; }, 1);
    // Because the test is randomized, the exact estimate on the lowest layer
    // can't be known. But it definitely must be between 1 and 3 because the
    // clusters of items are of sizes 1 and 3.
    ASSERT_GE(count, 1);
    ASSERT_LE(count, 3);
  }
}

TEST(SkipList, EstimateAverageNumberOfEquals5) {
  memgraph::utils::SkipList<Counter> list;

  // ~500k elements will yield an expected maximum height of 19.
  const int kMaxElements = 1'000'000;

  // Create a list that has `kMaxElements` items that have same keys.
  {
    auto acc = list.access();
    for (int64_t i = 1; i <= kMaxElements; ++i) {
      auto ret = acc.insert({1, i});
      ASSERT_NE(ret.first, acc.end());
      ASSERT_EQ(ret.first->key, 1);
      ASSERT_EQ(ret.first->value, i);
      ASSERT_TRUE(ret.second);
    }
  }

  // There are `kMaxElements` members in the list.
  ASSERT_EQ(list.size(), kMaxElements);

  // Benchmark the estimation function.
  BenchmarkEstimateAverageNumberOfEquals(&list, [](const auto &a, const auto &b) { return a.key == b.key; });

  // Verify that the estimate on the lowest layer is correct.
  {
    auto acc = list.access();
    uint64_t count =
        acc.estimate_average_number_of_equals([](const auto &a, const auto &b) { return a.key == b.key; }, 1);
    ASSERT_EQ(count, kMaxElements);
  }
}

namespace {

// A list of Counter{key, n}, group `key` holding `sizes[key]` entries.
void FillGroups(memgraph::utils::SkipList<Counter> *list, std::vector<int64_t> const &sizes) {
  auto acc = list->access();
  for (int64_t key = 0; key < static_cast<int64_t>(sizes.size()); ++key) {
    for (int64_t n = 0; n < sizes[key]; ++n) MG_ASSERT(acc.insert(Counter{key, n}).second);
  }
}

// The estimate over `builds` lists of the same groups, each built afresh so node heights differ, as a share of
// the true entries / distinct.
double MeanGroupSizeShare(std::vector<int64_t> const &sizes, int builds) {
  auto const entries = std::accumulate(sizes.begin(), sizes.end(), int64_t{0});
  auto const truth = static_cast<double>(entries) / static_cast<double>(sizes.size());
  double sum = 0;
  for (int build = 0; build < builds; ++build) {
    memgraph::utils::SkipList<Counter> list;
    FillGroups(&list, sizes);
    auto acc = list.access();
    sum += acc.estimate_average_group_size([](Counter const &entry) { return entry.key; });
  }
  return sum / builds / truth;
}

std::vector<int64_t> UniformGroups(int64_t entries, int64_t group) {
  return std::vector<int64_t>(static_cast<std::size_t>(entries / group), group);
}

// Half the entries in one group, the rest in groups of 10.
std::vector<int64_t> SkewedGroups(int64_t entries) {
  auto sizes = UniformGroups(entries / 2, 10);
  sizes.insert(sizes.begin() + static_cast<std::ptrdiff_t>(sizes.size() / 2), entries / 2);
  return sizes;
}

}  // namespace

// Groups are sampled in proportion to their size, so the harmonic mean of the sampled sizes is entries / distinct.
// A plain mean reads it high; a walk capped at sqrt(N) per group reads it low.
TEST(SkipList, AverageGroupSizeIsNotBiasedLow) {
  constexpr int kBuilds = 20;

  struct Case {
    std::string name;
    std::vector<int64_t> sizes;
  };

  std::vector<Case> cases;
  for (int64_t const entries : {int64_t{5000}, int64_t{200'000}}) {
    for (int64_t const group : {int64_t{10}, int64_t{100}, int64_t{1000}, entries / 20}) {
      cases.push_back({fmt::format("N={} uniform g={}", entries, group), UniformGroups(entries, group)});
    }
  }
  for (int64_t const entries : {int64_t{20'000}, int64_t{200'000}}) {
    cases.push_back({fmt::format("N={} skewed", entries), SkewedGroups(entries)});
  }
  for (auto const &[name, sizes] : cases) {
    auto const share = MeanGroupSizeShare(sizes, kBuilds);
    EXPECT_GE(share, 0.8) << name;
    EXPECT_LE(share, 1.25) << name;
  }
}

// A list of at most kSkipListGroupSampleNodes entries is walked whole: 50 entries in 17 groups average 50/17, not 2.
TEST(SkipList, AverageGroupSizeSmallListIsExact) {
  std::vector<int64_t> sizes(17, 3);
  sizes.back() = 2;
  memgraph::utils::SkipList<Counter> list;
  FillGroups(&list, sizes);
  auto acc = list.access();
  ASSERT_EQ(acc.size(), 50);
  ASSERT_LE(acc.size(), memgraph::utils::kSkipListGroupSampleNodes);
  EXPECT_DOUBLE_EQ(acc.estimate_average_group_size([](Counter const &entry) { return entry.key; }), 50.0 / 17);

  memgraph::utils::SkipList<Counter> empty;
  EXPECT_EQ(empty.access().estimate_average_group_size([](Counter const &entry) { return entry.key; }), 0.0);
}

namespace {

class CountingResource : public memgraph::utils::MemoryResource {
 public:
  std::atomic<std::size_t> bytes_in_use{0};
  std::atomic<std::size_t> allocs{0};
  std::atomic<std::size_t> deallocs{0};

 private:
  void *do_allocate(std::size_t n, std::size_t align) override {
    bytes_in_use.fetch_add(n, std::memory_order_relaxed);
    allocs.fetch_add(1, std::memory_order_relaxed);
    return memgraph::utils::NewDeleteResource()->allocate(n, align);
  }

  void do_deallocate(void *p, std::size_t n, std::size_t align) override {
    bytes_in_use.fetch_sub(n, std::memory_order_relaxed);
    deallocs.fetch_add(1, std::memory_order_relaxed);
    memgraph::utils::NewDeleteResource()->deallocate(p, n, align);
  }

  bool do_is_equal(const memgraph::utils::MemoryResource &o) const noexcept override { return this == &o; }
};

}  // namespace

// Releasing the removing accessor must unblock reclamation on the next run_gc.
// Guards against re-regressing the tag/live_horizon off-by-one.
TEST(SkipListGc, ReclaimHappensOnRunGcAfterAccessorRelease) {
  CountingResource r;
  memgraph::utils::SkipList<int> list{&r};

  {
    auto acc = list.access();
    acc.insert(42);
  }

  {
    auto acc = list.access();
    ASSERT_TRUE(acc.remove(42));
  }
  // Logical size is 0 but the node is on the GC's deleted list.
  ASSERT_EQ(list.size(), 0U);
  ASSERT_EQ(r.deallocs.load(), 0U);

  list.run_gc();
  EXPECT_GT(r.deallocs.load(), 0U) << "run_gc() after the removing accessor released should free the node "
                                      "immediately; if this fails, the SkipListGc off-by-one has regressed.";
}

// Safety invariant: a removed node must not be reclaimed while an accessor
// alive at remove time is still alive (its iterators could still reference it).
TEST(SkipListGc, ReclaimBlockedByAccessorAliveAtRemoveTime) {
  CountingResource r;
  memgraph::utils::SkipList<int> list{&r};

  {
    auto acc = list.access();
    acc.insert(42);
  }
  ASSERT_EQ(r.deallocs.load(), 0U);

  auto reader = std::make_optional(list.access());  // predates the remove

  {
    auto writer = list.access();
    ASSERT_TRUE(writer.remove(42));
  }
  ASSERT_EQ(list.size(), 0U);

  // Reader still alive: GC must not free the node across run_gc + cycles.
  for (int i = 0; i < 5; ++i) {
    {
      auto tmp = list.access();
    }
    list.run_gc();
  }
  EXPECT_EQ(r.deallocs.load(), 0U) << "GC freed a node while an accessor alive at remove time was still alive: UAF.";

  // After the reader releases, the next run_gc must reclaim.
  reader.reset();
  list.run_gc();
  EXPECT_GT(r.deallocs.load(), 0U)
      << "Releasing the last blocking accessor should unblock reclamation on the next run_gc.";
}
