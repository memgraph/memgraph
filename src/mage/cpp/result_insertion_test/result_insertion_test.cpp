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

#include <gtest/gtest.h>
#include <mg_procedure.h>
#include <mg_exceptions.hpp>
#include <mg_utils.hpp>

// Every algorithm here answers in node ids and leaves it to these helpers to
// turn one back into a node. What the helpers ask the database for is the
// behaviour being asserted, so the database side stands in for here, recording
// what it was asked.
namespace {

std::int64_t asked_for_id = 0;
bool answer_as_transactional = true;
bool has_the_node = true;

mgp_vertex *SomeVertex() { return reinterpret_cast<mgp_vertex *>(0x1); }

/// A vertex id is handed out by a counter that is never reused, so a database
/// that has created more nodes over its life than an int can count holds nodes
/// numbered above that, whether or not it holds that many at once.
constexpr std::uint64_t kIdAboveWhatAnIntHolds = (std::uint64_t{1} << 31) + 7;

}  // namespace

extern "C" {

enum mgp_error mgp_graph_get_vertex_by_id(struct mgp_graph *, struct mgp_vertex_id id, struct mgp_memory *,
                                          struct mgp_vertex **result) {
  asked_for_id = id.as_int;
  *result = has_the_node ? SomeVertex() : nullptr;
  return mgp_error::MGP_ERROR_NO_ERROR;
}

enum mgp_error mgp_graph_is_transactional(struct mgp_graph *, int *result) {
  *result = answer_as_transactional ? 1 : 0;
  return mgp_error::MGP_ERROR_NO_ERROR;
}

enum mgp_error mgp_value_make_vertex(struct mgp_vertex *, struct mgp_value **result) {
  *result = reinterpret_cast<mgp_value *>(0x2);
  return mgp_error::MGP_ERROR_NO_ERROR;
}

void mgp_value_destroy(struct mgp_value *) {}

enum mgp_error mgp_result_record_insert(struct mgp_result_record *, const char *, struct mgp_value *) {
  return mgp_error::MGP_ERROR_NO_ERROR;
}

}  // extern "C"

TEST(ResultInsertion, AsksForTheNodeByTheWholeIdItWasGiven) {
  asked_for_id = 0;
  has_the_node = true;

  mg_utility::GetNodeForInsertion(kIdAboveWhatAnIntHolds, nullptr, nullptr);

  EXPECT_EQ(asked_for_id, static_cast<std::int64_t>(kIdAboveWhatAnIntHolds));
}

TEST(ResultInsertion, InsertsTheNodeAskedForByTheWholeId) {
  asked_for_id = 0;
  has_the_node = true;

  const bool inserted = mg_utility::InsertNodeValueResult(nullptr, nullptr, "node", kIdAboveWhatAnIntHolds, nullptr);

  EXPECT_TRUE(inserted);
  EXPECT_EQ(asked_for_id, static_cast<std::int64_t>(kIdAboveWhatAnIntHolds));
}

TEST(ResultInsertion, SaysTheNodeIsMissingRatherThanThrowingWhenTheGraphIsNotTransactional) {
  // The two ways a missing node is reported are what the storage mode decides,
  // and a node can go missing under a parallel transaction only when the mode
  // does not hold reads still. Without a case where the node is absent, nothing
  // establishes that either path is reachable.
  has_the_node = false;
  answer_as_transactional = false;

  EXPECT_EQ(mg_utility::GetNodeForInsertion(kIdAboveWhatAnIntHolds, nullptr, nullptr), nullptr);

  answer_as_transactional = true;
  EXPECT_THROW(mg_utility::GetNodeForInsertion(kIdAboveWhatAnIntHolds, nullptr, nullptr),
               mg_exception::InvalidIDException);
  has_the_node = true;
}

int main(int argc, char **argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
