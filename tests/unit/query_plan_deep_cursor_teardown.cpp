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

#include <gtest/gtest.h>

#include <pthread.h>

#include <memory_resource>
#include <utility>

#include "query/plan/operator.hpp"

using memgraph::query::plan::Cursor;
using memgraph::query::plan::MakeUniqueCursorPtr;
using memgraph::query::plan::UniqueCursorPtr;

namespace {

// Long enough that one frame per cursor cannot fit in kStackBytes.
constexpr int kChainLength = 100'000;
constexpr std::size_t kStackBytes = 512 * 1024;

int live_cursors = 0;

/// Stands in for any operator's cursor: it owns the cursor below it, which is the only
/// property of a real cursor that teardown depth depends on.
class LinkCursor : public Cursor {
 public:
  explicit LinkCursor(UniqueCursorPtr input) : input_(std::move(input)) { ++live_cursors; }

  ~LinkCursor() override { --live_cursors; }

  LinkCursor(const LinkCursor &) = delete;
  LinkCursor &operator=(const LinkCursor &) = delete;
  LinkCursor(LinkCursor &&) = delete;
  LinkCursor &operator=(LinkCursor &&) = delete;

  bool Pull(memgraph::query::Frame &, memgraph::query::ExecutionContext &) override { return false; }

  void Reset() override {}

  void Shutdown() override {}

 private:
  UniqueCursorPtr input_;
};

UniqueCursorPtr MakeCursorChain(std::pmr::memory_resource *mem, int length) {
  UniqueCursorPtr chain{nullptr, [](Cursor *) {}};
  for (int i = 0; i < length; ++i) {
    chain = MakeUniqueCursorPtr<LinkCursor>(memgraph::utils::Allocator<LinkCursor>{mem}, std::move(chain));
  }
  return chain;
}

template <typename F>
void OnSmallStack(F body) {
  pthread_attr_t attr;
  ASSERT_EQ(pthread_attr_init(&attr), 0);
  ASSERT_EQ(pthread_attr_setstacksize(&attr, kStackBytes), 0);
  F *arg = &body;
  pthread_t tid{};
  auto trampoline = [](void *p) -> void * {
    (*static_cast<F *>(p))();
    return nullptr;
  };
  ASSERT_EQ(pthread_create(&tid, &attr, trampoline, arg), 0);
  ASSERT_EQ(pthread_join(tid, nullptr), 0);
  pthread_attr_destroy(&attr);
}

}  // namespace

TEST(CursorTeardown, LongChainIsReleasedWithoutAFramePerCursor) {
  std::pmr::unsynchronized_pool_resource pool;
  live_cursors = 0;
  auto chain = MakeCursorChain(&pool, kChainLength);
  ASSERT_EQ(live_cursors, kChainLength);
  OnSmallStack([&] { chain.reset(); });
  EXPECT_EQ(live_cursors, 0);
}

// Releasing one chain while another is being released must not lose either.
TEST(CursorTeardown, ReleasingOneChainDoesNotStrandAnother) {
  std::pmr::unsynchronized_pool_resource pool;
  live_cursors = 0;
  auto first = MakeCursorChain(&pool, 1000);
  auto second = MakeCursorChain(&pool, 1000);
  ASSERT_EQ(live_cursors, 2000);
  first.reset();
  EXPECT_EQ(live_cursors, 1000);
  second.reset();
  EXPECT_EQ(live_cursors, 0);
}

// A short chain released on the ordinary stack must behave exactly as before.
TEST(CursorTeardown, ShortChainIsStillReleasedEagerly) {
  std::pmr::unsynchronized_pool_resource pool;
  live_cursors = 0;
  {
    auto chain = MakeCursorChain(&pool, 4);
    EXPECT_EQ(live_cursors, 4);
  }
  EXPECT_EQ(live_cursors, 0);
}
