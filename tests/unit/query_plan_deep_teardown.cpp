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

#include <memory>
#include <vector>

#include "query/plan/operator.hpp"
#include "query/plan/teardown.hpp"

using memgraph::query::NamedExpression;
using memgraph::query::plan::Cartesian;
using memgraph::query::plan::DetachSubtree;
using memgraph::query::plan::LogicalOperator;
using memgraph::query::plan::Once;
using memgraph::query::plan::Produce;

namespace {

// Long enough that one frame per operator cannot fit in kStackBytes, short enough that the
// chain itself costs little memory. Recursive teardown crashes here; iterative does not.
constexpr int kChainLength = 100'000;
constexpr std::size_t kStackBytes = 512 * 1024;

std::shared_ptr<LogicalOperator> MakeChain(int length, std::shared_ptr<LogicalOperator> tail = nullptr) {
  auto op = tail ? std::move(tail) : std::static_pointer_cast<LogicalOperator>(std::make_shared<Once>());
  for (int i = 0; i < length; ++i) {
    op = std::make_shared<Produce>(op, std::vector<NamedExpression *>{});
  }
  return op;
}

/// Runs `body` on a thread with a small stack, so a teardown that recurses per level
/// fails here rather than only on a chain too large to build in a test.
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

TEST(PlanTeardown, LongChainIsReleasedWithoutAFramePerOperator) {
  auto plan = MakeChain(kChainLength);
  OnSmallStack([&] { DetachSubtree(*plan); });
  // `plan` now holds a single childless operator, which its own owner destroys.
}

TEST(PlanTeardown, BranchingOperatorsAreReleasedToo) {
  auto left = MakeChain(kChainLength / 2);
  auto right = MakeChain(kChainLength / 2);
  std::shared_ptr<LogicalOperator> root = std::make_shared<Cartesian>(
      left, std::vector<memgraph::query::Symbol>{}, right, std::vector<memgraph::query::Symbol>{});
  left.reset();
  right.reset();
  OnSmallStack([&] { DetachSubtree(*root); });
}

// A subtree another plan still holds must survive, so detaching may only take a child
// this operator is the last owner of.
TEST(PlanTeardown, SharedSubtreeSurvivesThePlanThatReferencedIt) {
  auto shared_tail = MakeChain(8);
  auto plan = MakeChain(kChainLength, shared_tail);
  OnSmallStack([&] { DetachSubtree(*plan); });
  ASSERT_NE(shared_tail, nullptr);
  EXPECT_TRUE(shared_tail->HasSingleInput());
  EXPECT_NE(shared_tail->input(), nullptr);
}

// Releasing the whole chain through its own owner, which is what a dropped plan does.
TEST(PlanTeardown, ReleasePlanTakesTheRootToo) {
  auto plan = MakeChain(kChainLength);
  OnSmallStack([&] { memgraph::query::plan::ReleasePlan(std::move(plan)); });
  EXPECT_EQ(plan, nullptr);
}
