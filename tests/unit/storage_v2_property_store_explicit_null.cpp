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

#include <string>

#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include "storage/v2/id_types.hpp"
#include "storage/v2/property_store.hpp"
#include "storage/v2/property_value.hpp"

using namespace memgraph::storage;

namespace {
const PropertyId kP = PropertyId::FromUint(1);
const PropertyId kQ = PropertyId::FromUint(2);
const PropertyId kR = PropertyId::FromUint(3);
const PropertyId kS = PropertyId::FromUint(4);
}  // namespace

TEST(PropertyStoreExplicitNull, TriStateLookup) {
  PropertyStore store;
  EXPECT_FALSE(store.FindProperty(kP).has_value());

  EXPECT_TRUE(store.SetExplicitNull(kP));
  auto found = store.FindProperty(kP);
  ASSERT_TRUE(found.has_value());
  EXPECT_TRUE(found->IsNull());
  EXPECT_TRUE(store.GetProperty(kP).IsNull());
  EXPECT_FALSE(store.FindProperty(kQ).has_value());
}

TEST(PropertyStoreExplicitNull, PropertiesReportsExplicitNullAsNull) {
  PropertyStore store;
  store.SetProperty(kQ, PropertyValue{7});
  store.SetExplicitNull(kP);
  auto props = store.Properties();
  ASSERT_EQ(props.size(), 2);
  EXPECT_TRUE(props.at(kP).IsNull());
  EXPECT_EQ(props.at(kQ).ValueInt(), 7);
}

TEST(PropertyStoreExplicitNull, OverwriteNullValueNull) {
  PropertyStore store;
  store.SetExplicitNull(kP);
  EXPECT_FALSE(store.SetProperty(kP, PropertyValue{"v"}));  // replaced an existing entry
  EXPECT_EQ(store.FindProperty(kP)->ValueString(), "v");
  EXPECT_FALSE(store.SetExplicitNull(kP));
  ASSERT_TRUE(store.FindProperty(kP).has_value());
  EXPECT_TRUE(store.FindProperty(kP)->IsNull());
}

TEST(PropertyStoreExplicitNull, PlainSetNullStillErases) {
  PropertyStore store;
  store.SetExplicitNull(kP);
  store.SetProperty(kQ, PropertyValue{7});
  EXPECT_FALSE(store.SetProperty(kP, PropertyValue{}));
  EXPECT_FALSE(store.FindProperty(kP).has_value());
  EXPECT_TRUE(store.FindProperty(kQ).has_value());
}

// Neighbours of mixed sizes keep their values while the middle key goes explicit null, grows, and goes explicit null
// again. The binary runs the suite with and without compression, as the stock property store tests do.
TEST(PropertyStoreExplicitNull, NeighboursSurviveNullGrowNullInTheMiddle) {
  std::string const long_string(300, 'x');
  PropertyStore store;
  store.SetProperty(kP, PropertyValue{1});
  store.SetProperty(kQ, PropertyValue{long_string});
  store.SetProperty(kR, PropertyValue{"mid"});
  store.SetProperty(kS, PropertyValue{4});

  auto const check = [&](auto &&middle_check) {
    EXPECT_EQ(store.GetProperty(kP).ValueInt(), 1);
    EXPECT_EQ(store.GetProperty(kS).ValueInt(), 4);
    EXPECT_FALSE(store.GetProperty(kR).IsNull());
    EXPECT_TRUE(store.HasProperty(kP) && store.HasProperty(kQ) && store.HasProperty(kR) && store.HasProperty(kS));
    middle_check(store.FindProperty(kQ));
    EXPECT_EQ(store.Properties().size(), 4U);
  };
  // kQ sits between kP and kR, so each rewrite shifts the bytes of the keys after it.
  store.SetExplicitNull(kQ);
  check([](auto const &found) { EXPECT_TRUE(found.has_value() && found->IsNull()); });
  store.SetProperty(kQ, PropertyValue{long_string + long_string});
  check(
      [&](auto const &found) { EXPECT_TRUE(found.has_value() && found->ValueString() == long_string + long_string); });
  store.SetExplicitNull(kQ);
  check([](auto const &found) { EXPECT_TRUE(found.has_value() && found->IsNull()); });
}

TEST(PropertyStoreExplicitNull, LoneExplicitNullIsPresentUntilPlainNullErasesIt) {
  PropertyStore store;
  store.SetExplicitNull(kP);
  EXPECT_TRUE(store.HasProperty(kP));
  ASSERT_TRUE(store.FindProperty(kP).has_value());
  EXPECT_TRUE(store.FindProperty(kP)->IsNull());
  auto const props = store.Properties();
  ASSERT_EQ(props.size(), 1U);
  EXPECT_TRUE(props.at(kP).IsNull());

  EXPECT_FALSE(store.SetProperty(kP, PropertyValue{}));
  EXPECT_FALSE(store.HasProperty(kP));
  EXPECT_FALSE(store.FindProperty(kP).has_value());
  EXPECT_TRUE(store.Properties().empty());
}

int main(int argc, char **argv) {
  ::testing::InitGoogleTest(&argc, argv);
  int result = RUN_ALL_TESTS();
  FLAGS_storage_property_store_compression_enabled = true;
  result |= RUN_ALL_TESTS();
  return result;
}
