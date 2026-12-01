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

#include <cstdint>
#include <string>
#include <string_view>
#include <utility>

#include <gtest/gtest.h>

#include "query/procedure/mg_procedure_impl.hpp"
#include "utils/memory.hpp"

namespace {

class AllocationCountingResource final : public memgraph::utils::MemoryResource {
 public:
  int64_t allocations() const { return allocations_; }

 private:
  void *do_allocate(size_t bytes, size_t alignment) override {
    ++allocations_;
    return upstream_->allocate(bytes, alignment);
  }

  void do_deallocate(void *p, size_t bytes, size_t alignment) override { upstream_->deallocate(p, bytes, alignment); }

  bool do_is_equal(memgraph::utils::MemoryResource const &other) const noexcept override { return this == &other; }

  memgraph::utils::MemoryResource *upstream_{memgraph::utils::NewDeleteResource()};
  int64_t allocations_{0};
};

}  // namespace

// The move constructor is noexcept, so it must not allocate: an allocation refused by the memory limit
// would terminate the server instead of failing the procedure.
TEST(MgpValue, MoveConstructionOfStringDoesNotAllocate) {
  AllocationCountingResource memory;
  const std::string text(256, 'x');
  mgp_value source(text.c_str(), &memory);
  const auto allocations_before = memory.allocations();

  mgp_value moved(std::move(source));

  EXPECT_EQ(memory.allocations(), allocations_before);
  ASSERT_EQ(moved.type, MGP_VALUE_TYPE_STRING);
  EXPECT_EQ(std::string_view(moved.string_v), text);
  EXPECT_EQ(moved.GetMemoryResource(), &memory);
}

TEST(MgpValue, MoveConstructionOfListTakesOwnership) {
  AllocationCountingResource memory;
  memgraph::utils::Allocator<mgp_list> list_allocator(&memory);
  auto *list = list_allocator.new_object<mgp_list>();
  list->elems.emplace_back(int64_t{42});
  mgp_value source(list, &memory);
  const auto allocations_before = memory.allocations();

  mgp_value moved(std::move(source));

  EXPECT_EQ(memory.allocations(), allocations_before);
  ASSERT_EQ(moved.type, MGP_VALUE_TYPE_LIST);
  EXPECT_EQ(moved.list_v, list);
  // NOLINTNEXTLINE(bugprone-use-after-move,clang-analyzer-cplusplus.Move,hicpp-invalid-access-moved)
  EXPECT_EQ(source.type, MGP_VALUE_TYPE_NULL);
}
