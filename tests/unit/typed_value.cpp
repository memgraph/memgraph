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

//
// Copyright 2017 Memgraph
// Created by Florijan Stamenkovic on 24.01.17..
//
#include <cmath>
#include <limits>
#include <new>
#include <vector>

#include <nlohmann/json.hpp>

#include "gtest/gtest.h"

#include "disk_test_utils.hpp"
#include "query/db_accessor.hpp"
#include "query/graph.hpp"
#include "query/relations/comparability.hpp"
#include "query/relations/equality.hpp"
#include "query/typed_value.hpp"
#include "storage/v2/disk/storage.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/point.hpp"
#include "tests/unit/typed_value_shapes.hpp"

using memgraph::query::TypedValue;
using memgraph::query::TypedValueException;
using memgraph::storage::Enum;
using memgraph::storage::EnumTypeId;
using memgraph::storage::EnumValueId;
using memgraph::storage::Point2d;
using memgraph::storage::Point3d;
using memgraph::storage::PropertyValue;
using enum memgraph::storage::CoordinateReferenceSystem;

template <typename StorageType>
class AllTypesFixture : public testing::Test {
 protected:
  const std::string testSuite = "typed_value";

  std::vector<TypedValue> values_;
  memgraph::storage::Config config_{disk_test_utils::GenerateOnDiskConfig(testSuite)};
  std::unique_ptr<memgraph::storage::Storage> db{new StorageType(config_)};
  std::unique_ptr<memgraph::storage::Storage::Accessor> storage_dba{db->Access(memgraph::storage::WRITE)};
  memgraph::query::DbAccessor dba{storage_dba.get()};

  void SetUp() override { values_ = memgraph::test::shapes::EveryTypedValueShape(&dba); }

  void TearDown() override { disk_test_utils::RemoveRocksDbDirs(testSuite); }
};

using StorageTypes = ::testing::Types<memgraph::storage::InMemoryStorage, memgraph::storage::DiskStorage>;
TYPED_TEST_SUITE(AllTypesFixture, StorageTypes);

void EXPECT_PROP_FALSE(const TypedValue &a) {
  ASSERT_EQ(a.type(), TypedValue::Type::Bool);
  ASSERT_FALSE(a.ValueBool());
}

void EXPECT_PROP_TRUE(const TypedValue &a) {
  ASSERT_EQ(a.type(), TypedValue::Type::Bool);
  ASSERT_TRUE(a.ValueBool());
}

void EXPECT_PROP_EQ(const TypedValue &a, const TypedValue &b) { EXPECT_PROP_TRUE(a == b); }

void EXPECT_PROP_ISNULL(const TypedValue &a) { ASSERT_TRUE(a.IsNull()); }

void EXPECT_PROP_NE(const TypedValue &a, const TypedValue &b) { EXPECT_PROP_TRUE(a != b); }

TEST(TypedValue, CreationTypes) {
  EXPECT_TRUE(TypedValue().type() == TypedValue::Type::Null);

  EXPECT_TRUE(TypedValue(true).type() == TypedValue::Type::Bool);
  EXPECT_TRUE(TypedValue(false).type() == TypedValue::Type::Bool);

  EXPECT_TRUE(TypedValue(std::string("form string class")).type() == TypedValue::Type::String);
  EXPECT_TRUE(TypedValue("form c-string").type() == TypedValue::Type::String);

  EXPECT_TRUE(TypedValue(0).type() == TypedValue::Type::Int);
  EXPECT_TRUE(TypedValue(42).type() == TypedValue::Type::Int);

  EXPECT_TRUE(TypedValue(0.0).type() == TypedValue::Type::Double);
  EXPECT_TRUE(TypedValue(42.5).type() == TypedValue::Type::Double);

  EXPECT_TRUE(TypedValue(Enum{EnumTypeId{2}, EnumValueId{42}}).type() == TypedValue::Type::Enum);

  EXPECT_TRUE(TypedValue(Point2d{Cartesian_2d, 1.0, 2.0}).type() == TypedValue::Type::Point2d);
  EXPECT_TRUE(TypedValue(Point3d{Cartesian_3d, 1.0, 2.0, 3.0}).type() == TypedValue::Type::Point3d);
}

TEST(TypedValue, CreationValues) {
  EXPECT_EQ(TypedValue(true).ValueBool(), true);
  EXPECT_EQ(TypedValue(false).ValueBool(), false);

  EXPECT_EQ(TypedValue(std::string("bla")).ValueString(), "bla");
  EXPECT_EQ(TypedValue("bla2").ValueString(), "bla2");

  EXPECT_EQ(TypedValue(55).ValueInt(), 55);

  EXPECT_FLOAT_EQ(TypedValue(66.6).ValueDouble(), 66.6);

  auto enum_val = Enum{EnumTypeId{2}, EnumValueId{42}};
  EXPECT_EQ(TypedValue(enum_val).ValueEnum(), enum_val);

  auto point2d_val = Point2d{Cartesian_2d, 1.0, 2.0};
  EXPECT_EQ(TypedValue(point2d_val).ValuePoint2d(), point2d_val);
  auto point3d_val = Point3d{Cartesian_3d, 1.0, 2.0, 3.0};
  EXPECT_EQ(TypedValue(point3d_val).ValuePoint3d(), point3d_val);
}

TEST(TypedValue, Equals) {
  EXPECT_PROP_EQ(TypedValue(true), TypedValue(true));
  EXPECT_PROP_NE(TypedValue(true), TypedValue(false));

  EXPECT_PROP_EQ(TypedValue(42), TypedValue(42));
  EXPECT_PROP_NE(TypedValue(0), TypedValue(1));

  // compare two ints close to 2 ^ 62
  // this will fail if they are converted to float at any point
  EXPECT_PROP_NE(TypedValue(4'611'686'018'427'387'905), TypedValue(4'611'686'018'427'387'900));

  EXPECT_PROP_NE(TypedValue(0.5), TypedValue(0.12));
  EXPECT_PROP_EQ(TypedValue(0.123), TypedValue(0.123));

  EXPECT_PROP_EQ(TypedValue(2), TypedValue(2.0));
  EXPECT_PROP_NE(TypedValue(2), TypedValue(2.1));

  EXPECT_PROP_NE(TypedValue("str1"), TypedValue("str2"));
  EXPECT_PROP_EQ(TypedValue("str3"), TypedValue("str3"));
  EXPECT_PROP_EQ(TypedValue(std::string("str3")), TypedValue("str3"));

  EXPECT_PROP_NE(TypedValue(std::vector<TypedValue>{TypedValue(1)}), TypedValue(1));
  EXPECT_PROP_NE(TypedValue(std::vector<TypedValue>{TypedValue(1), TypedValue(true), TypedValue("a")}),
                 TypedValue(std::vector<TypedValue>{TypedValue(1), TypedValue(true), TypedValue("b")}));
  EXPECT_PROP_EQ(TypedValue(std::vector<TypedValue>{TypedValue(1), TypedValue(true), TypedValue("a")}),
                 TypedValue(std::vector<TypedValue>{TypedValue(1), TypedValue(true), TypedValue("a")}));

  EXPECT_PROP_EQ(TypedValue(std::map<std::string, TypedValue>{{"a", TypedValue(1)}}),
                 TypedValue(std::map<std::string, TypedValue>{{"a", TypedValue(1)}}));
  EXPECT_PROP_NE(TypedValue(std::map<std::string, TypedValue>{{"a", TypedValue(1)}}), TypedValue(1));
  EXPECT_PROP_NE(TypedValue(std::map<std::string, TypedValue>{{"a", TypedValue(1)}}),
                 TypedValue(std::map<std::string, TypedValue>{{"b", TypedValue(1)}}));
  EXPECT_PROP_NE(TypedValue(std::map<std::string, TypedValue>{{"a", TypedValue(1)}}),
                 TypedValue(std::map<std::string, TypedValue>{{"a", TypedValue(2)}}));
  EXPECT_PROP_NE(TypedValue(std::map<std::string, TypedValue>{{"a", TypedValue(1)}}),
                 TypedValue(std::map<std::string, TypedValue>{{"a", TypedValue(1)}, {"b", TypedValue(1)}}));

  const auto date_1 = TypedValue(memgraph::utils::Date({2024, 3, 19}));
  const auto date_2 = TypedValue(memgraph::utils::Date({2024, 3, 20}));

  EXPECT_PROP_EQ(date_1, date_1);
  EXPECT_PROP_NE(date_1, date_2);

  const auto local_time_1 = TypedValue(memgraph::utils::LocalTime({10, 56, 2, 7, 100}));
  const auto local_time_2 = TypedValue(memgraph::utils::LocalTime({10, 56, 2, 7, 200}));

  EXPECT_PROP_EQ(local_time_1, local_time_1);
  EXPECT_PROP_NE(local_time_1, local_time_2);

  const auto local_date_time_1 = TypedValue(memgraph::utils::LocalDateTime({2024, 3, 20}, {10, 56, 2, 7, 100}));
  const auto local_date_time_2 = TypedValue(memgraph::utils::LocalDateTime({2024, 3, 20}, {10, 56, 2, 7, 200}));

  EXPECT_PROP_EQ(local_date_time_1, local_date_time_1);
  EXPECT_PROP_NE(local_date_time_1, local_date_time_2);

  auto enum_val_1 = TypedValue{Enum{EnumTypeId{1}, EnumValueId{11}}};
  auto enum_val_2 = TypedValue{Enum{EnumTypeId{1}, EnumValueId{12}}};
  auto enum_val_3 = TypedValue{Enum{EnumTypeId{2}, EnumValueId{11}}};
  EXPECT_PROP_EQ(enum_val_1, enum_val_1);
  EXPECT_PROP_NE(enum_val_1, enum_val_2);
  EXPECT_PROP_NE(enum_val_1, enum_val_3);

  auto point_1 = TypedValue(Point2d{Cartesian_2d, 1.0, 2.0});
  auto point_2 = TypedValue(Point2d{WGS84_2d, 1.0, 2.0});
  auto point_3 = TypedValue(Point3d{Cartesian_3d, 1.0, 2.0, 3.0});
  auto point_4 = TypedValue(Point3d{WGS84_3d, 1.0, 2.0, 3.0});

  EXPECT_PROP_EQ(point_1, point_1);
  EXPECT_PROP_EQ(point_3, point_3);
  EXPECT_PROP_NE(point_1, point_2);
  EXPECT_PROP_NE(point_1, point_3);
  EXPECT_PROP_NE(point_1, point_4);
}

TEST(TypedValue, Comparison) {
  auto run_comparison_cases = [](const TypedValue &lesser, const TypedValue &greater) {
    EXPECT_PROP_TRUE(lesser < greater);
    EXPECT_PROP_TRUE(greater > lesser);
    EXPECT_PROP_FALSE(lesser > greater);
    EXPECT_PROP_FALSE(greater < lesser);

    EXPECT_PROP_FALSE(lesser > lesser);
    EXPECT_PROP_FALSE(lesser < lesser);

    EXPECT_PROP_TRUE(lesser <= lesser);
    EXPECT_PROP_TRUE(lesser <= greater);
    EXPECT_PROP_FALSE(greater <= lesser);

    EXPECT_PROP_TRUE(greater >= lesser);
    EXPECT_PROP_TRUE(greater >= greater);
    EXPECT_PROP_FALSE(lesser >= greater);
  };

  const auto date_1 = TypedValue(memgraph::utils::Date({2024, 3, 19}));
  const auto date_2 = TypedValue(memgraph::utils::Date({2024, 3, 20}));

  run_comparison_cases(date_1, date_2);

  const auto local_time_1 = TypedValue(memgraph::utils::LocalTime({10, 56, 2, 7, 100}));
  const auto local_time_2 = TypedValue(memgraph::utils::LocalTime({10, 56, 2, 7, 200}));

  run_comparison_cases(local_time_1, local_time_2);

  const auto local_date_time_1 = TypedValue(memgraph::utils::LocalDateTime({2024, 3, 20}, {10, 56, 2, 7, 100}));
  const auto local_date_time_2 = TypedValue(memgraph::utils::LocalDateTime({2024, 3, 20}, {10, 56, 2, 7, 200}));

  run_comparison_cases(local_date_time_1, local_date_time_2);

  // An enum and a point carry no order of their own, so comparability places no
  // pair of them and answers Null rather than refusing the question.
  auto enum_val = TypedValue{Enum{EnumTypeId{1}, EnumValueId{11}}};
  EXPECT_PROP_ISNULL(enum_val < enum_val);

  auto point_1 = TypedValue{Point2d{Cartesian_2d, 1.0, 2.0}};
  auto point_2 = TypedValue{Point3d{WGS84_3d, 1.0, 2.0, 3.0}};

  EXPECT_PROP_ISNULL(point_1 < point_1);
  EXPECT_PROP_ISNULL(point_2 < point_2);
}

namespace {
TypedValue List(std::vector<TypedValue> elements) { return TypedValue(std::move(elements)); }

TypedValue Map(std::map<std::string, TypedValue> entries) { return TypedValue(std::move(entries)); }
}  // namespace

TEST(TypedValue, ComparabilityLeavesAnUnorderedPairFalseInAllFourReadings) {
  // Comparability is partial. A NaN has no order against anything, itself
  // included, so all four comparisons are false for it. Reading one as the
  // negation of another assumes every pair is ordered and turns the missing
  // order into a true.
  auto const nan = TypedValue(std::numeric_limits<double>::quiet_NaN());
  for (auto const &other : {TypedValue(0), TypedValue(1.5), nan}) {
    EXPECT_PROP_FALSE(nan < other);
    EXPECT_PROP_FALSE(nan <= other);
    EXPECT_PROP_FALSE(nan > other);
    EXPECT_PROP_FALSE(nan >= other);
    EXPECT_PROP_FALSE(other < nan);
    EXPECT_PROP_FALSE(other <= nan);
    EXPECT_PROP_FALSE(other > nan);
    EXPECT_PROP_FALSE(other >= nan);
  }
}

TEST(TypedValue, ComparabilityPlacesBooleans) {
  // A boolean carries an order Cypher gives it, and refusing to read it made a
  // range over such a column impossible to write.
  EXPECT_PROP_TRUE(TypedValue(false) < TypedValue(true));
  EXPECT_PROP_FALSE(TypedValue(true) < TypedValue(false));
  EXPECT_PROP_TRUE(TypedValue(false) <= TypedValue(false));
  EXPECT_PROP_TRUE(TypedValue(true) > TypedValue(false));
}

TEST(TypedValue, ComparabilityAnswersNullForAPairItCannotPlace) {
  // A pair of unlike types has no order between it, and neither has a pair of
  // one type carrying no order of its own. Neither raises: having no order is
  // an answer this relation gives rather than a question it refuses.
  EXPECT_PROP_ISNULL(TypedValue(1) < TypedValue("a"));
  EXPECT_PROP_ISNULL(TypedValue("a") < TypedValue(1));

  // Maps: ORDER BY sorts them, but all four comparisons answer Null.
  EXPECT_PROP_ISNULL(Map({{"k", TypedValue(1)}}) < Map({{"k", TypedValue(2)}}));

  // Lists compare by their elements, and are Null where an element pair is.
  EXPECT_PROP_TRUE(List({TypedValue(1)}) < List({TypedValue(2)}));
  EXPECT_PROP_ISNULL(List({TypedValue()}) < List({TypedValue()}));

  // A NaN element makes the pair Null, although a NaN scalar compares false.
  EXPECT_PROP_ISNULL(List({TypedValue(std::nan(""))}) < List({TypedValue(1)}));
  EXPECT_PROP_ISNULL(List({TypedValue(std::nan(""))}) >= List({TypedValue(1)}));
  EXPECT_PROP_FALSE(TypedValue(std::nan("")) < TypedValue(1));
}

TEST(TypedValue, EqualityOfAContainerHoldingNullIsUndecided) {
  // A Null element stands for a value nobody knows, so a comparison that has to
  // read one cannot answer. It answers Null, exactly as `null = null` does.
  EXPECT_PROP_ISNULL(List({TypedValue()}) == List({TypedValue()}));
  EXPECT_PROP_ISNULL(List({TypedValue(1), TypedValue(), TypedValue(3)}) ==
                     List({TypedValue(1), TypedValue(), TypedValue(3)}));
  EXPECT_PROP_ISNULL(List({TypedValue()}) != List({TypedValue()}));
  EXPECT_PROP_ISNULL(Map({{"k", TypedValue()}}) == Map({{"k", TypedValue()}}));

  // Null against a known value is undecided for the same reason: nothing here
  // shows the two differ.
  EXPECT_PROP_ISNULL(List({TypedValue()}) == List({TypedValue(1)}));
  EXPECT_PROP_ISNULL(Map({{"k", TypedValue()}}) == Map({{"k", TypedValue(1)}}));
}

TEST(TypedValue, EqualityOfAContainerAnswersWhereOneElementSettlesIt) {
  // An element that differs proves the two containers differ, whatever else
  // they hold, so a Null elsewhere does not hide it.
  EXPECT_PROP_NE(List({TypedValue(), TypedValue(1)}), List({TypedValue(), TypedValue(2)}));
  EXPECT_PROP_NE(Map({{"a", TypedValue()}, {"b", TypedValue(1)}}), Map({{"a", TypedValue()}, {"b", TypedValue(2)}}));

  // So does a length that differs, or a key one side does not have.
  EXPECT_PROP_NE(List({TypedValue()}), List({TypedValue(), TypedValue()}));
  EXPECT_PROP_NE(Map({{"a", TypedValue()}}), Map({{"b", TypedValue()}}));

  // And a container holding no Null at all still answers.
  EXPECT_PROP_EQ(List({TypedValue(1)}), List({TypedValue(1)}));
  EXPECT_PROP_NE(List({TypedValue(1)}), List({TypedValue(2)}));
}

TEST(TypedValue, EquivalenceOfAContainerHoldingNullDecides) {
  // Equivalence is two-valued, which is what a hash container needs: it holds a
  // Null equivalent to a Null so a key can be found again.
  auto eq = TypedValue::BoolEqual{};
  EXPECT_TRUE(eq(List({TypedValue()}), List({TypedValue()})));
  EXPECT_TRUE(eq(Map({{"k", TypedValue()}}), Map({{"k", TypedValue()}})));
  EXPECT_FALSE(eq(List({TypedValue()}), List({TypedValue(1)})));
}

TEST(TypedValue, BoolEquals) {
  auto eq = TypedValue::BoolEqual{};
  EXPECT_TRUE(eq(TypedValue(1), TypedValue(1)));
  EXPECT_FALSE(eq(TypedValue(1), TypedValue(2)));
  EXPECT_FALSE(eq(TypedValue(1), TypedValue("asd")));
  EXPECT_FALSE(eq(TypedValue(1), TypedValue()));
  EXPECT_TRUE(eq(TypedValue(), TypedValue()));
}

TEST(TypedValue, Hash) {
  auto hash = TypedValue::Hash{};

  EXPECT_EQ(hash(TypedValue(1)), hash(TypedValue(1)));
  EXPECT_EQ(hash(TypedValue(1)), hash(TypedValue(1.0)));
  EXPECT_EQ(hash(TypedValue(1.5)), hash(TypedValue(1.5)));
  EXPECT_EQ(hash(TypedValue()), hash(TypedValue()));
  EXPECT_EQ(hash(TypedValue("bla")), hash(TypedValue("bla")));
  EXPECT_EQ(hash(TypedValue(std::vector<TypedValue>{TypedValue(1), TypedValue(2)})),
            hash(TypedValue(std::vector<TypedValue>{TypedValue(1), TypedValue(2)})));
  EXPECT_EQ(hash(TypedValue(std::map<std::string, TypedValue>{{"a", TypedValue(1)}})),
            hash(TypedValue(std::map<std::string, TypedValue>{{"a", TypedValue(1)}})));
  EXPECT_EQ(hash(TypedValue{Enum{EnumTypeId{1}, EnumValueId{11}}}),
            hash(TypedValue{Enum{EnumTypeId{1}, EnumValueId{11}}}));
  EXPECT_EQ(hash(TypedValue{Point2d{Cartesian_2d, 1.0, 2.0}}), hash(TypedValue{Point2d{Cartesian_2d, 1.0, 2.0}}));
  EXPECT_EQ(hash(TypedValue{Point2d{WGS84_2d, 1.0, 2.0}}), hash(TypedValue{Point2d{WGS84_2d, 1.0, 2.0}}));
  EXPECT_EQ(hash(TypedValue{Point3d{Cartesian_3d, 1.0, 2.0, 3.0}}),
            hash(TypedValue{Point3d{Cartesian_3d, 1.0, 2.0, 3.0}}));
  EXPECT_EQ(hash(TypedValue{Point3d{WGS84_3d, 1.0, 2.0, 3.0}}), hash(TypedValue{Point3d{WGS84_3d, 1.0, 2.0, 3.0}}));

  // these tests are not really true since they expect
  // hashes to differ, but it's the thought that counts
  EXPECT_NE(hash(TypedValue(1)), hash(TypedValue(42)));
  EXPECT_NE(hash(TypedValue(1.5)), hash(TypedValue(2.5)));
  EXPECT_NE(hash(TypedValue("bla")), hash(TypedValue("johnny")));
  EXPECT_NE(hash(TypedValue(std::vector<TypedValue>{TypedValue(1), TypedValue(1)})),
            hash(TypedValue(std::vector<TypedValue>{TypedValue(1), TypedValue(2)})));
  EXPECT_NE(hash(TypedValue(std::map<std::string, TypedValue>{{"b", TypedValue(1)}})),
            hash(TypedValue(std::map<std::string, TypedValue>{{"a", TypedValue(1)}})));
  EXPECT_NE(hash(TypedValue{Enum{EnumTypeId{1}, EnumValueId{11}}}),
            hash(TypedValue{Enum{EnumTypeId{2}, EnumValueId{11}}}));
  EXPECT_NE(hash(TypedValue{Enum{EnumTypeId{1}, EnumValueId{11}}}),
            hash(TypedValue{Enum{EnumTypeId{1}, EnumValueId{12}}}));
  EXPECT_NE(hash(TypedValue{Point2d{Cartesian_2d, 1.0, 2.0}}), hash(TypedValue{Point2d{Cartesian_2d, 1.0, 0.0}}));
  EXPECT_NE(hash(TypedValue{Point2d{Cartesian_2d, 1.0, 2.0}}), hash(TypedValue{Point2d{WGS84_2d, 1.0, 2.0}}));
  EXPECT_NE(hash(TypedValue{Point3d{Cartesian_3d, 1.0, 2.0, 3.0}}), hash(TypedValue{Point3d{WGS84_3d, 1.0, 2.0, 3.0}}));
  EXPECT_NE(hash(TypedValue{Point3d{WGS84_3d, 1.0, 2.0, 3.0}}), hash(TypedValue{Point3d{WGS84_3d, 1.0, 2.0, 0.0}}));
}

TEST(TypedValue, ListToPropertyValueList) {
  memgraph::storage::NameIdMapper name_id_mapper;
  auto typed_value_int_list = TypedValue(std::vector<int>{33, 0, -33});
  auto typed_value_double_list = TypedValue(std::vector<double>{33.0, 0.0, -33.33});
  auto typed_value_numeric_list =
      TypedValue(std::vector<TypedValue>{TypedValue(33), TypedValue(0.0), TypedValue(-33.33)});
  auto typed_value_mixed_types_list =
      TypedValue(std::vector<TypedValue>{TypedValue(33), TypedValue("string"), TypedValue(-33.33)});

  auto property_value_int_list = PropertyValue(std::vector<int>{33, 0, -33});
  auto property_value_double_list = PropertyValue(std::vector<double>{33.0, 0.0, -33.33});
  auto property_value_numeric_list = PropertyValue(std::vector<std::variant<int, double>>{33, 0.0, -33.33});
  auto property_value_mixed_types_list =
      PropertyValue(PropertyValue::list_t{PropertyValue(33), PropertyValue("string"), PropertyValue(-33.33)});

  ASSERT_EQ(typed_value_int_list.ToPropertyValue(&name_id_mapper).type(), property_value_int_list.type());
  ASSERT_EQ(typed_value_double_list.ToPropertyValue(&name_id_mapper).type(), property_value_double_list.type());
  ASSERT_EQ(typed_value_numeric_list.ToPropertyValue(&name_id_mapper).type(), property_value_numeric_list.type());
  ASSERT_EQ(typed_value_mixed_types_list.ToPropertyValue(&name_id_mapper).type(),
            property_value_mixed_types_list.type());
}

TYPED_TEST(AllTypesFixture, CreationValuesFromPropertyValues) {
  auto pv_true = PropertyValue{true};
  EXPECT_EQ(TypedValue(pv_true, this->storage_dba->GetNameIdMapper()).ValueBool(), true);
  EXPECT_EQ(TypedValue(PropertyValue{true}, this->storage_dba->GetNameIdMapper()).ValueBool(), true);

  auto pv_false = PropertyValue{false};
  EXPECT_EQ(TypedValue(pv_false, this->storage_dba->GetNameIdMapper()).ValueBool(), false);
  EXPECT_EQ(TypedValue(PropertyValue{false}, this->storage_dba->GetNameIdMapper()).ValueBool(), false);

  auto pv_str1 = PropertyValue{std::string("bla")};
  EXPECT_EQ(TypedValue(pv_str1, this->storage_dba->GetNameIdMapper()).ValueString(), "bla");
  EXPECT_EQ(TypedValue(PropertyValue{std::string("bla")}, this->storage_dba->GetNameIdMapper()).ValueString(), "bla");

  auto pv_str2 = PropertyValue{"bla2"};
  EXPECT_EQ(TypedValue(pv_str2, this->storage_dba->GetNameIdMapper()).ValueString(), "bla2");
  EXPECT_EQ(TypedValue(PropertyValue{"bla2"}, this->storage_dba->GetNameIdMapper()).ValueString(), "bla2");

  auto pv_int = PropertyValue{55};
  EXPECT_EQ(TypedValue(pv_int, this->storage_dba->GetNameIdMapper()).ValueInt(), 55);
  EXPECT_EQ(TypedValue(PropertyValue{55}, this->storage_dba->GetNameIdMapper()).ValueInt(), 55);

  auto pv_double = PropertyValue{66.6};
  EXPECT_FLOAT_EQ(TypedValue(pv_double, this->storage_dba->GetNameIdMapper()).ValueDouble(), 66.6);
  EXPECT_FLOAT_EQ(TypedValue(PropertyValue{66.6}, this->storage_dba->GetNameIdMapper()).ValueDouble(), 66.6);

  auto enum_val = Enum{EnumTypeId{2}, EnumValueId{42}};
  auto pv_enum = PropertyValue{enum_val};
  EXPECT_EQ(TypedValue(pv_enum, this->storage_dba->GetNameIdMapper()).ValueEnum(), enum_val);
  EXPECT_EQ(TypedValue(PropertyValue{enum_val}, this->storage_dba->GetNameIdMapper()).ValueEnum(), enum_val);

  auto point2d_val = Point2d{Cartesian_2d, 1.0, 2.0};
  auto pv_point2d = PropertyValue{point2d_val};
  EXPECT_EQ(TypedValue(pv_point2d, this->storage_dba->GetNameIdMapper()).ValuePoint2d(), point2d_val);
  EXPECT_EQ(TypedValue(PropertyValue{pv_point2d}, this->storage_dba->GetNameIdMapper()).ValuePoint2d(), point2d_val);

  auto point3d_val = Point3d{Cartesian_3d, 1.0, 2.0, 3.0};
  auto pv_point3d = PropertyValue{point3d_val};
  EXPECT_EQ(TypedValue(pv_point3d, this->storage_dba->GetNameIdMapper()).ValuePoint3d(), point3d_val);
  EXPECT_EQ(TypedValue(PropertyValue{pv_point3d}, this->storage_dba->GetNameIdMapper()).ValuePoint3d(), point3d_val);
}

TYPED_TEST(AllTypesFixture, Less) {
  // Comparability answers for every pair it is handed, and none of them raises.
  // Where it has no order to give it says so with Null, which is every pair of
  // unlike types that are not both numbers.
  for (TypedValue &a : this->values_) {
    for (TypedValue &b : this->values_) {
      EXPECT_NO_THROW((void)(a < b));
      if (a.type() != b.type() && !(a.IsNumeric() && b.IsNumeric())) {
        EXPECT_PROP_ISNULL(a < b);
      }
    }
  }

  // legal_type < Null = Null
  for (TypedValue &value : this->values_) {
    if (!(value.IsNumeric() || value.type() == TypedValue::Type::String)) continue;
    EXPECT_PROP_ISNULL(value < TypedValue());
    EXPECT_PROP_ISNULL(TypedValue() < value);
  }

  // int tests
  EXPECT_PROP_TRUE(TypedValue(2) < TypedValue(3));
  EXPECT_PROP_FALSE(TypedValue(2) < TypedValue(2));
  EXPECT_PROP_FALSE(TypedValue(3) < TypedValue(2));

  // double tests
  EXPECT_PROP_TRUE(TypedValue(2.1) < TypedValue(2.5));
  EXPECT_PROP_FALSE(TypedValue(2.0) < TypedValue(2.0));
  EXPECT_PROP_FALSE(TypedValue(2.5) < TypedValue(2.4));

  // implicit casting int->double
  EXPECT_PROP_TRUE(TypedValue(2) < TypedValue(2.1));
  EXPECT_PROP_FALSE(TypedValue(2.1) < TypedValue(2));
  EXPECT_PROP_FALSE(TypedValue(2) < TypedValue(1.5));
  EXPECT_PROP_TRUE(TypedValue(1.5) < TypedValue(2));

  // string tests
  EXPECT_PROP_TRUE(TypedValue("a") < TypedValue("b"));
  EXPECT_PROP_TRUE(TypedValue("aaaaa") < TypedValue("b"));
  EXPECT_PROP_TRUE(TypedValue("A") < TypedValue("a"));
}

TEST(TypedValue, LogicalNot) {
  EXPECT_PROP_EQ(!TypedValue(true), TypedValue(false));
  EXPECT_PROP_ISNULL(!TypedValue());
  EXPECT_THROW(!TypedValue(0), TypedValueException);
  EXPECT_THROW(!TypedValue(0.2), TypedValueException);
  EXPECT_THROW(!TypedValue("something"), TypedValueException);
  EXPECT_THROW(!TypedValue(Enum{EnumTypeId{1}, EnumValueId{11}}), TypedValueException);
  EXPECT_THROW(!TypedValue(TypedValue{Point2d{Cartesian_2d, 1.0, 2.0}}), TypedValueException);
  EXPECT_THROW(!TypedValue(TypedValue{Point3d{Cartesian_3d, 1.0, 2.0, 3.0}}), TypedValueException);
}

TEST(TypedValue, UnaryMinus) {
  EXPECT_TRUE((-TypedValue()).type() == TypedValue::Type::Null);

  EXPECT_PROP_EQ(TypedValue(-TypedValue(2).ValueInt()), TypedValue(-2));
  EXPECT_FLOAT_EQ((-TypedValue(2.0).ValueDouble()), -2.0);

  EXPECT_THROW(-TypedValue(true), TypedValueException);
  EXPECT_THROW(-TypedValue("something"), TypedValueException);
  EXPECT_THROW(-TypedValue(Enum{EnumTypeId{1}, EnumValueId{11}}), TypedValueException);
  EXPECT_THROW(-TypedValue(TypedValue{Point2d{Cartesian_2d, 1.0, 2.0}}), TypedValueException);
  EXPECT_THROW(-TypedValue(TypedValue{Point3d{Cartesian_3d, 1.0, 2.0, 3.0}}), TypedValueException);
}

TEST(TypedValue, UnaryPlus) {
  EXPECT_TRUE((+TypedValue()).type() == TypedValue::Type::Null);

  EXPECT_PROP_EQ(TypedValue(+TypedValue(2).ValueInt()), TypedValue(2));
  EXPECT_FLOAT_EQ((+TypedValue(2.0).ValueDouble()), 2.0);

  EXPECT_THROW(+TypedValue(true), TypedValueException);
  EXPECT_THROW(+TypedValue("something"), TypedValueException);
  EXPECT_THROW(+TypedValue(Enum{EnumTypeId{1}, EnumValueId{11}}), TypedValueException);
  EXPECT_THROW(+TypedValue(TypedValue{Point2d{Cartesian_2d, 1.0, 2.0}}), TypedValueException);
  EXPECT_THROW(+TypedValue(TypedValue{Point3d{Cartesian_3d, 1.0, 2.0, 3.0}}), TypedValueException);
}

template <typename StorageType>
class TypedValueArithmeticTest : public AllTypesFixture<StorageType> {
 protected:
  /**
   * Performs a series of tests on properties of all types. The tests
   * evaluate how arithmetic operators behave w.r.t. exception throwing
   * in case of invalid operands and null handling.
   *
   * @param string_list_ok Indicates if or not the operation tested works
   *  with String and List values (does not throw).
   * @param op  The operation lambda. Takes two values and resturns
   *  the results.
   */
  void ExpectArithmeticThrowsAndNull(bool string_list_ok,
                                     std::function<TypedValue(const TypedValue &, const TypedValue &)> op,
                                     bool maps_merge = false) {
    // If one operand is always valid, the other can be of any type.
    auto always_valid = [string_list_ok](const TypedValue &value) {
      return value.IsNull() || (string_list_ok && value.type() == TypedValue::Type::List);
    };

    // If we don't have an always_valid operand, they both must be plain valid.
    auto valid = [string_list_ok](const TypedValue &value) {
      switch (value.type()) {
        case TypedValue::Type::Int:
        case TypedValue::Type::Double:
          return true;
        case TypedValue::Type::String:
          return string_list_ok;
        default:
          return false;
      }
    };

    // Which pairs of temporal values an addition or a subtraction accepts is a
    // matrix `valid` does not describe, and each accepted pair has a test of
    // its own.
    auto is_temporal = [](const TypedValue &value) {
      switch (value.type()) {
        case TypedValue::Type::Date:
        case TypedValue::Type::LocalTime:
        case TypedValue::Type::LocalDateTime:
        case TypedValue::Type::ZonedDateTime:
        case TypedValue::Type::Duration:
          return true;
        default:
          return false;
      }
    };

    for (const TypedValue &a : this->values_) {
      for (const TypedValue &b : this->values_) {
        if (always_valid(a) || always_valid(b)) continue;
        if (valid(a) && valid(b)) continue;
        if (is_temporal(a) || is_temporal(b)) continue;
        if (maps_merge && a.type() == TypedValue::Type::Map && b.type() == TypedValue::Type::Map) continue;
        EXPECT_THROW(op(a, b), TypedValueException);
        EXPECT_THROW(op(b, a), TypedValueException);
      }
    }

    // null resulting ops
    for (const TypedValue &value : this->values_) {
      EXPECT_PROP_ISNULL(op(value, TypedValue()));
      EXPECT_PROP_ISNULL(op(TypedValue(), value));
    }
  }
};

TYPED_TEST_SUITE(TypedValueArithmeticTest, StorageTypes);

TYPED_TEST(TypedValueArithmeticTest, Sum) {
  this->ExpectArithmeticThrowsAndNull(true, [](const TypedValue &a, const TypedValue &b) { return a + b; }, true);

  // sum of props of the same type
  EXPECT_EQ((TypedValue(2) + TypedValue(3)).ValueInt(), 5);
  EXPECT_FLOAT_EQ((TypedValue(2.5) + TypedValue(1.25)).ValueDouble(), 3.75);
  EXPECT_EQ((TypedValue("one") + TypedValue("two")).ValueString(), "onetwo");

  // sum of string and numbers
  EXPECT_EQ((TypedValue("one") + TypedValue(1)).ValueString(), "one1");
  EXPECT_EQ((TypedValue(1) + TypedValue("one")).ValueString(), "1one");
  EXPECT_EQ((TypedValue("one") + TypedValue(3.2)).ValueString(), "one3.2");
  EXPECT_EQ((TypedValue(3.2) + TypedValue("one")).ValueString(), "3.2one");
  std::vector<TypedValue> in{TypedValue(1), TypedValue(2), TypedValue(true), TypedValue("a")};
  std::vector<TypedValue> out1{TypedValue(2), TypedValue(1), TypedValue(2), TypedValue(true), TypedValue("a")};
  std::vector<TypedValue> out2{TypedValue(1), TypedValue(2), TypedValue(true), TypedValue("a"), TypedValue(2)};
  std::vector<TypedValue> out3{TypedValue(1),
                               TypedValue(2),
                               TypedValue(true),
                               TypedValue("a"),
                               TypedValue(1),
                               TypedValue(2),
                               TypedValue(true),
                               TypedValue("a")};
  EXPECT_PROP_EQ(TypedValue(2) + TypedValue(in), TypedValue(out1));
  EXPECT_PROP_EQ(TypedValue(in) + TypedValue(2), TypedValue(out2));
  EXPECT_PROP_EQ(TypedValue(in) + TypedValue(in), TypedValue(out3));

  // Maps merge shallowly, the right operand winning on a duplicate key.
  {
    memgraph::utils::MonotonicBufferResource monotonic_memory(1024);
    auto const left =
        TypedValue(std::map<std::string, TypedValue>{{"a", TypedValue(1)}, {"b", TypedValue(2)}}, &monotonic_memory);
    auto const right = Map({{"b", TypedValue(3)}, {"c", TypedValue(4)}});
    auto const empty_map = Map(std::map<std::string, TypedValue>{});
    auto const merged = left + right;
    EXPECT_PROP_EQ(merged, Map({{"a", TypedValue(1)}, {"b", TypedValue(3)}, {"c", TypedValue(4)}}));
    EXPECT_PROP_EQ(empty_map + right, right);
    EXPECT_PROP_EQ(left + empty_map, left);
    EXPECT_PROP_EQ(Map({{"a", Map({{"x", TypedValue(1)}})}}) + Map({{"a", Map({{"y", TypedValue(2)}})}}),
                   Map({{"a", Map({{"y", TypedValue(2)}})}}));
    // The merged map and its entries live on the left operand's resource.
    EXPECT_EQ(merged.get_allocator().resource(), &monotonic_memory);
    for (const auto &kv : merged.ValueMap()) {
      EXPECT_EQ(kv.first.get_allocator().resource(), &monotonic_memory);
      EXPECT_EQ(kv.second.get_allocator().resource(), &monotonic_memory);
    }
  }

  // Temporal Types
  // Duration
  EXPECT_NO_THROW(TypedValue(memgraph::utils::Duration(1)) + TypedValue(memgraph::utils::Duration(1)));
  // Date
  EXPECT_NO_THROW(TypedValue(memgraph::utils::Date(std::chrono::microseconds{1})) +
                  TypedValue(memgraph::utils::Duration(1)));
  EXPECT_NO_THROW(TypedValue(memgraph::utils::Duration(1)) +
                  TypedValue(memgraph::utils::Date(std::chrono::microseconds{1})));
  EXPECT_THROW(TypedValue(memgraph::utils::Date(std::chrono::microseconds{1})) +
                   TypedValue(memgraph::utils::Date(std::chrono::microseconds{1})),
               TypedValueException);
  // LocalTime
  EXPECT_NO_THROW(TypedValue(memgraph::utils::LocalTime(1)) + TypedValue(memgraph::utils::Duration(1)));
  EXPECT_NO_THROW(TypedValue(memgraph::utils::Duration(1)) + TypedValue(memgraph::utils::LocalTime(1)));
  EXPECT_THROW(TypedValue(memgraph::utils::LocalTime(1)) + TypedValue(memgraph::utils::LocalTime(1)),
               TypedValueException);
  // LocalDateTime
  EXPECT_NO_THROW(TypedValue(memgraph::utils::LocalDateTime(1)) + TypedValue(memgraph::utils::Duration(1)));
  EXPECT_NO_THROW(TypedValue(memgraph::utils::Duration(1)) + TypedValue(memgraph::utils::LocalDateTime(1)));
  EXPECT_THROW(TypedValue(memgraph::utils::LocalDateTime(1)) + TypedValue(memgraph::utils::LocalDateTime(1)),
               TypedValueException);

  // Zoned temporal types
  // ZonedDateTime
  const auto duration = memgraph::utils::AsSysTime(1);
  const auto tz = memgraph::utils::Timezone("America/Los_Angeles");
  EXPECT_NO_THROW(TypedValue(memgraph::utils::ZonedDateTime(duration, tz)) + TypedValue(memgraph::utils::Duration(1)));
  EXPECT_NO_THROW(TypedValue(memgraph::utils::Duration(1)) + TypedValue(memgraph::utils::ZonedDateTime(duration, tz)));
  EXPECT_THROW(TypedValue(memgraph::utils::ZonedDateTime(duration, tz)) +
                   TypedValue(memgraph::utils::ZonedDateTime(duration, tz)),
               TypedValueException);

  // Spatial types
  EXPECT_THROW(
      TypedValue(TypedValue{Point2d{Cartesian_2d, 1.0, 2.0}}) + TypedValue(TypedValue{Point2d{Cartesian_2d, 1.0, 2.0}}),
      TypedValueException);
  EXPECT_THROW(TypedValue(TypedValue{Point3d{Cartesian_3d, 1.0, 2.0, 3.0}}) +
                   TypedValue(TypedValue{Point3d{Cartesian_3d, 1.0, 2.0, 3.0}}),
               TypedValueException);
}

TYPED_TEST(TypedValueArithmeticTest, Difference) {
  this->ExpectArithmeticThrowsAndNull(false, [](const TypedValue &a, const TypedValue &b) { return a - b; });

  // difference of props of the same type
  EXPECT_EQ((TypedValue(2) - TypedValue(3)).ValueInt(), -1);
  EXPECT_FLOAT_EQ((TypedValue(2.5) - TypedValue(2.25)).ValueDouble(), 0.25);

  // implicit casting
  EXPECT_FLOAT_EQ((TypedValue(2) - TypedValue(0.5)).ValueDouble(), 1.5);
  EXPECT_FLOAT_EQ((TypedValue(2.5) - TypedValue(2)).ValueDouble(), 0.5);

  // Temporal Types
  // Duration
  EXPECT_NO_THROW(TypedValue(memgraph::utils::Duration(1)) - TypedValue(memgraph::utils::Duration(1)));
  // Date
  EXPECT_NO_THROW(TypedValue(memgraph::utils::Date(std::chrono::microseconds{1})) -
                  TypedValue(memgraph::utils::Duration(1)));
  EXPECT_NO_THROW(TypedValue(memgraph::utils::Date(std::chrono::microseconds{1})) -
                  TypedValue(memgraph::utils::Date(std::chrono::microseconds{1})));
  EXPECT_THROW(
      TypedValue(memgraph::utils::Duration(1)) - TypedValue(memgraph::utils::Date(std::chrono::microseconds{1})),
      TypedValueException);
  // LocalTime
  EXPECT_NO_THROW(TypedValue(memgraph::utils::LocalTime(1)) - TypedValue(memgraph::utils::Duration(1)));
  EXPECT_NO_THROW(TypedValue(memgraph::utils::LocalTime(1)) - TypedValue(memgraph::utils::LocalTime(1)));
  EXPECT_THROW(TypedValue(memgraph::utils::Duration(1)) - TypedValue(memgraph::utils::LocalTime(1)),
               TypedValueException);
  // LocalDateTime
  EXPECT_NO_THROW(TypedValue(memgraph::utils::LocalDateTime(1)) - TypedValue(memgraph::utils::Duration(1)));
  EXPECT_NO_THROW(TypedValue(memgraph::utils::LocalDateTime(1)) - TypedValue(memgraph::utils::LocalDateTime(1)));
  EXPECT_THROW(TypedValue(memgraph::utils::Duration(1)) - TypedValue(memgraph::utils::LocalDateTime(1)),
               TypedValueException);

  // Zoned temporal types
  // ZonedDateTime
  const auto duration = memgraph::utils::AsSysTime(1);
  const auto tz = memgraph::utils::Timezone("America/Los_Angeles");
  EXPECT_NO_THROW(TypedValue(memgraph::utils::ZonedDateTime(duration, tz)) - TypedValue(memgraph::utils::Duration(1)));
  EXPECT_NO_THROW(TypedValue(memgraph::utils::ZonedDateTime(duration, tz)) -
                  TypedValue(memgraph::utils::ZonedDateTime(duration, tz)));
  EXPECT_THROW(TypedValue(memgraph::utils::Duration(1)) - TypedValue(memgraph::utils::ZonedDateTime(duration, tz)),
               TypedValueException);

  // Spatial types
  EXPECT_THROW(
      TypedValue(TypedValue{Point2d{Cartesian_2d, 1.0, 2.0}}) - TypedValue(TypedValue{Point2d{Cartesian_2d, 1.0, 2.0}}),
      TypedValueException);
  EXPECT_THROW(TypedValue(TypedValue{Point3d{Cartesian_3d, 1.0, 2.0, 3.0}}) -
                   TypedValue(TypedValue{Point3d{Cartesian_3d, 1.0, 2.0, 3.0}}),
               TypedValueException);
}

TYPED_TEST(TypedValueArithmeticTest, Negate) { EXPECT_NO_THROW(-TypedValue(memgraph::utils::Duration(1))); }

TYPED_TEST(TypedValueArithmeticTest, Divison) {
  this->ExpectArithmeticThrowsAndNull(false, [](const TypedValue &a, const TypedValue &b) { return a / b; });
  EXPECT_THROW(TypedValue(1) / TypedValue(0), TypedValueException);

  EXPECT_PROP_EQ(TypedValue(10) / TypedValue(2), TypedValue(5));
  EXPECT_PROP_EQ(TypedValue(10) / TypedValue(4), TypedValue(2));

  EXPECT_PROP_EQ(TypedValue(10.0) / TypedValue(2.0), TypedValue(5.0));
  EXPECT_FLOAT_EQ((TypedValue(10.0) / TypedValue(4.0)).ValueDouble(), 2.5);

  EXPECT_FLOAT_EQ((TypedValue(10) / TypedValue(4.0)).ValueDouble(), 2.5);
  EXPECT_FLOAT_EQ((TypedValue(10.0) / TypedValue(4)).ValueDouble(), 2.5);
}

TYPED_TEST(TypedValueArithmeticTest, Multiplication) {
  this->ExpectArithmeticThrowsAndNull(false, [](const TypedValue &a, const TypedValue &b) { return a * b; });

  EXPECT_PROP_EQ(TypedValue(10) * TypedValue(2), TypedValue(20));
  EXPECT_FLOAT_EQ((TypedValue(12.5) * TypedValue(6.6)).ValueDouble(), 12.5 * 6.6);
  EXPECT_FLOAT_EQ((TypedValue(10) * TypedValue(4.5)).ValueDouble(), 10 * 4.5);
  EXPECT_FLOAT_EQ((TypedValue(10.2) * TypedValue(4)).ValueDouble(), 10.2 * 4);
}

TYPED_TEST(TypedValueArithmeticTest, Modulo) {
  this->ExpectArithmeticThrowsAndNull(false, [](const TypedValue &a, const TypedValue &b) { return a % b; });
  EXPECT_THROW(TypedValue(1) % TypedValue(0), TypedValueException);

  EXPECT_PROP_EQ(TypedValue(10) % TypedValue(2), TypedValue(0));
  EXPECT_PROP_EQ(TypedValue(10) % TypedValue(4), TypedValue(2));

  EXPECT_PROP_EQ(TypedValue(10.0) % TypedValue(2.0), TypedValue(0.0));
  EXPECT_FLOAT_EQ((TypedValue(10.0) % TypedValue(3.25)).ValueDouble(), 0.25);

  EXPECT_FLOAT_EQ((TypedValue(10) % TypedValue(4.0)).ValueDouble(), 2.0);
  EXPECT_FLOAT_EQ((TypedValue(10.0) % TypedValue(4)).ValueDouble(), 2.0);
}

template <typename StorageType>
class TypedValueLogicTest : public AllTypesFixture<StorageType> {
 protected:
  /**
   * Logical operations (logical and, or) are only legal on bools
   * and nulls. This function ensures that the given
   * logical operation throws exceptions when either operand
   * is not bool or null.
   *
   * @param op The logical operation to test.
   */
  void TestLogicalThrows(std::function<TypedValue(const TypedValue &, const TypedValue &)> op) {
    for (const auto &p1 : this->values_) {
      for (const auto &p2 : this->values_) {
        // skip situations when both p1 and p2 are either bool or null
        auto p1_ok = p1.type() == TypedValue::Type::Bool || p1.IsNull();
        auto p2_ok = p2.type() == TypedValue::Type::Bool || p2.IsNull();
        if (p1_ok && p2_ok) continue;

        EXPECT_THROW(op(p1, p2), TypedValueException);
      }
    }
  }
};

TEST(TypedValue, ToJsonFromJsonRoundTrip) {
  auto round_trip = [](const TypedValue &v) {
    nlohmann::json j;
    memgraph::query::to_json(j, v);
    TypedValue w;
    memgraph::query::from_json(j, w);
    EXPECT_TRUE(TypedValue::BoolEqual{}(v, w)) << "Round-trip failed for type " << static_cast<int>(v.type());
  };

  round_trip(TypedValue());
  round_trip(TypedValue(true));
  round_trip(TypedValue(false));
  round_trip(TypedValue(42));
  round_trip(TypedValue(-1));
  round_trip(TypedValue(3.14));
  round_trip(TypedValue(-2.5));
  round_trip(TypedValue(""));
  round_trip(TypedValue("hello"));
  round_trip(TypedValue(std::vector<TypedValue>{}));
  round_trip(TypedValue(std::vector<TypedValue>{TypedValue(1), TypedValue("a"), TypedValue(true)}));
  round_trip(TypedValue(std::map<std::string, TypedValue>{}));
  round_trip(TypedValue(
      std::map<std::string, TypedValue>{{"k1", TypedValue(1)},
                                        {"k2", TypedValue("v2")},
                                        {"k3", TypedValue(std::vector<TypedValue>{TypedValue(1), TypedValue(2)})}}));
}

TEST(TypedValue, ToJsonProducesExpectedJson) {
  nlohmann::json j;

  memgraph::query::to_json(j, TypedValue());
  EXPECT_TRUE(j.is_null());

  memgraph::query::to_json(j, TypedValue(true));
  EXPECT_TRUE(j.get<bool>());

  memgraph::query::to_json(j, TypedValue(42));
  EXPECT_EQ(j.get<int64_t>(), 42);

  memgraph::query::to_json(j, TypedValue(3.14));
  EXPECT_DOUBLE_EQ(j.get<double>(), 3.14);

  memgraph::query::to_json(j, TypedValue("value"));
  EXPECT_EQ(j.get<std::string>(), "value");

  memgraph::query::to_json(j, TypedValue(std::vector<TypedValue>{TypedValue(1), TypedValue(2)}));
  EXPECT_TRUE(j.is_array());
  EXPECT_EQ(j.size(), 2);
  EXPECT_EQ(j[0].get<int64_t>(), 1);
  EXPECT_EQ(j[1].get<int64_t>(), 2);

  memgraph::query::to_json(j,
                           TypedValue(std::map<std::string, TypedValue>{{"a", TypedValue(1)}, {"b", TypedValue("x")}}));
  EXPECT_TRUE(j.is_object());
  EXPECT_EQ(j["a"].get<int64_t>(), 1);
  EXPECT_EQ(j["b"].get<std::string>(), "x");
};

TYPED_TEST_SUITE(TypedValueLogicTest, StorageTypes);

TYPED_TEST(TypedValueLogicTest, LogicalAnd) {
  this->TestLogicalThrows([](const TypedValue &p1, const TypedValue &p2) { return p1 && p2; });

  EXPECT_PROP_ISNULL(TypedValue() && TypedValue(true));
  EXPECT_PROP_EQ(TypedValue() && TypedValue(false), TypedValue(false));
  EXPECT_PROP_EQ(TypedValue(true) && TypedValue(true), TypedValue(true));
  EXPECT_PROP_EQ(TypedValue(false) && TypedValue(true), TypedValue(false));
}

TYPED_TEST(TypedValueLogicTest, LogicalOr) {
  this->TestLogicalThrows([](const TypedValue &p1, const TypedValue &p2) { return p1 || p2; });

  EXPECT_PROP_ISNULL(TypedValue() || TypedValue(false));
  EXPECT_PROP_EQ(TypedValue() || TypedValue(true), TypedValue(true));
  EXPECT_PROP_EQ(TypedValue(true) || TypedValue(true), TypedValue(true));
  EXPECT_PROP_EQ(TypedValue(false) || TypedValue(true), TypedValue(true));
}

TYPED_TEST(TypedValueLogicTest, LogicalXor) {
  this->TestLogicalThrows([](const TypedValue &p1, const TypedValue &p2) { return p1 ^ p2; });

  EXPECT_PROP_ISNULL(TypedValue() && TypedValue(true));
  EXPECT_PROP_EQ(TypedValue(true) ^ TypedValue(true), TypedValue(false));
  EXPECT_PROP_EQ(TypedValue(false) ^ TypedValue(true), TypedValue(true));
  EXPECT_PROP_EQ(TypedValue(true) ^ TypedValue(false), TypedValue(true));
  EXPECT_PROP_EQ(TypedValue(false) ^ TypedValue(false), TypedValue(false));
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(AllTypesFixture, CopyConstruction) {
  for (auto const &value : this->values_) {
    auto cpy = value;
    if (value.IsGraph()) continue;  // A graph is not compared.

    // Equivalence decides that the copy is the same value whatever it holds, and
    // it is the relation that has to, since a hash container is keyed by it.
    EXPECT_TRUE(TypedValue::BoolEqual{}(cpy, value))
        << "a copy of a value of type " << static_cast<unsigned>(value.type()) << " is not equivalent to it";

    // Equality answers each of its three ways here, and which one it gives says
    // what the value holds: a NaN settles the question false wherever it sits,
    // a Null with no NaN beside it leaves the question open.
    if (memgraph::test::shapes::HoldsANaN(value)) {
      EXPECT_PROP_FALSE(cpy == value);
    } else if (memgraph::query::relations::equality::HoldsANull(value)) {
      EXPECT_PROP_ISNULL(cpy == value);
    } else {
      EXPECT_PROP_EQ(cpy, value);
    }
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(AllTypesFixture, ConstructionWithMemoryResource) {
  memgraph::utils::MonotonicBufferResource monotonic_memory(1024);
  std::vector<TypedValue> values_with_custom_memory;
  for (const auto &value : this->values_) {
    EXPECT_EQ(value.get_allocator().resource(), memgraph::utils::NewDeleteResource());
    TypedValue copy_constructed_value(value, &monotonic_memory);
    EXPECT_EQ(copy_constructed_value.get_allocator().resource(), &monotonic_memory);
    values_with_custom_memory.emplace_back(std::move(copy_constructed_value));
    const auto &move_constructed_value = values_with_custom_memory.back();
    EXPECT_EQ(move_constructed_value.get_allocator().resource(), &monotonic_memory);
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(AllTypesFixture, AssignmentWithMemoryResource) {
  std::vector<TypedValue> values_with_default_memory;
  memgraph::utils::MonotonicBufferResource monotonic_memory(1024);
  for (TypedValue const &value : this->values_) {
    ASSERT_EQ(value.get_allocator().resource(), memgraph::utils::NewDeleteResource());
    TypedValue copy_assigned_value(&monotonic_memory);
    copy_assigned_value = value;
    ASSERT_TRUE(copy_assigned_value.get_allocator().resource()->is_equal(monotonic_memory)) << value.type();
    values_with_default_memory.emplace_back(memgraph::utils::NewDeleteResource());
    auto &move_assigned_value = values_with_default_memory.back();
    move_assigned_value = std::move(copy_assigned_value);
    ASSERT_EQ(move_assigned_value.get_allocator().resource(), memgraph::utils::NewDeleteResource());
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(AllTypesFixture, PropagationOfMemoryOnConstruction) {
  memgraph::utils::MonotonicBufferResource monotonic_memory(1024);
  std::vector<TypedValue, memgraph::utils::Allocator<TypedValue>> values_with_custom_memory(&monotonic_memory);
  for (const auto &value : this->values_) {
    EXPECT_EQ(value.get_allocator().resource(), memgraph::utils::NewDeleteResource());
    values_with_custom_memory.emplace_back(value);
    const auto &copy_constructed_value = values_with_custom_memory.back();
    EXPECT_EQ(copy_constructed_value.get_allocator().resource(), &monotonic_memory);
    TypedValue copy(values_with_custom_memory.back());
    EXPECT_EQ(copy.get_allocator().resource(), memgraph::utils::NewDeleteResource());
    values_with_custom_memory.emplace_back(std::move(copy));
    const auto &move_constructed_value = values_with_custom_memory.back();
    EXPECT_EQ(move_constructed_value.get_allocator().resource(), &monotonic_memory);
    if (value.type() == TypedValue::Type::List) {
      ASSERT_EQ(move_constructed_value.type(), value.type());
      const auto &original = value.ValueList();
      const auto &moved = move_constructed_value.ValueList();
      const auto &copied = copy_constructed_value.ValueList();
      ASSERT_EQ(moved.size(), original.size());
      ASSERT_EQ(copied.size(), original.size());
      for (size_t i = 0; i < value.ValueList().size(); ++i) {
        EXPECT_EQ(original[i].get_allocator().resource(), memgraph::utils::NewDeleteResource());
        EXPECT_EQ(moved[i].get_allocator().resource(), &monotonic_memory);
        EXPECT_EQ(copied[i].get_allocator().resource(), &monotonic_memory);
        EXPECT_TRUE(TypedValue::BoolEqual{}(original[i], moved[i]));
        EXPECT_TRUE(TypedValue::BoolEqual{}(original[i], copied[i]));
      }
    } else if (value.type() == TypedValue::Type::Map) {
      ASSERT_EQ(move_constructed_value.type(), value.type());
      const auto &original = value.ValueMap();
      const auto &moved = move_constructed_value.ValueMap();
      const auto &copied = copy_constructed_value.ValueMap();
      auto expect_allocator = [](const auto &kv, auto *memory_resource) {
        EXPECT_EQ(*kv.first.get_allocator().resource(), *memory_resource);
        EXPECT_EQ(*kv.second.get_allocator().resource(), *memory_resource);
      };
      for (const auto &kv : original) {
        expect_allocator(kv, memgraph::utils::NewDeleteResource());
        auto moved_it = moved.find(kv.first);
        ASSERT_NE(moved_it, moved.end());
        expect_allocator(*moved_it, &monotonic_memory);
        auto copied_it = copied.find(kv.first);
        ASSERT_NE(copied_it, copied.end());
        expect_allocator(*copied_it, &monotonic_memory);
        EXPECT_TRUE(TypedValue::BoolEqual{}(kv.second, moved_it->second));
        EXPECT_TRUE(TypedValue::BoolEqual{}(kv.second, copied_it->second));
      }
    } else if (value.type() == TypedValue::Type::Path) {
      ASSERT_EQ(move_constructed_value.type(), value.type());
      const auto &original = value.ValuePath();
      const auto &moved = move_constructed_value.ValuePath();
      const auto &copied = copy_constructed_value.ValuePath();
      EXPECT_EQ(original.get_allocator().resource(), memgraph::utils::NewDeleteResource());
      EXPECT_EQ(moved.vertices(), original.vertices());
      EXPECT_EQ(moved.edges(), original.edges());
      EXPECT_EQ(moved.get_allocator().resource(), &monotonic_memory);
      EXPECT_EQ(copied.vertices(), original.vertices());
      EXPECT_EQ(copied.edges(), original.edges());
      EXPECT_EQ(copied.get_allocator().resource(), &monotonic_memory);
    } else if (value.type() == TypedValue::Type::Graph) {
      ASSERT_EQ(move_constructed_value.type(), value.type());
      const auto &original = value.ValueGraph();
      const auto &moved = move_constructed_value.ValueGraph();
      const auto &copied = copy_constructed_value.ValueGraph();
      EXPECT_EQ(original.get_allocator().resource(), memgraph::utils::NewDeleteResource());
      EXPECT_EQ(moved.vertices(), original.vertices());
      EXPECT_EQ(moved.edges(), original.edges());
      EXPECT_EQ(moved.get_allocator().resource(), &monotonic_memory);
      EXPECT_EQ(copied.vertices(), original.vertices());
      EXPECT_EQ(copied.edges(), original.edges());
      EXPECT_EQ(copied.get_allocator().resource(), &monotonic_memory);
    }
  }
}

// A pmr resource that records how many blocks it handed out and how many it was asked to take
// back. A balanced pair of counts is the invariant every allocator-aware type owes its resource.
class BlockCountingResource final : public memgraph::utils::MemoryResource {
 public:
  int64_t outstanding() const { return allocations_ - deallocations_; }

  int64_t allocations() const { return allocations_; }

  int64_t deallocations() const { return deallocations_; }

 private:
  void *do_allocate(size_t bytes, size_t alignment) override {
    ++allocations_;
    return upstream_->allocate(bytes, alignment);
  }

  void do_deallocate(void *p, size_t bytes, size_t alignment) override {
    ++deallocations_;
    upstream_->deallocate(p, bytes, alignment);
  }

  bool do_is_equal(memgraph::utils::MemoryResource const &other) const noexcept override { return this == &other; }

  memgraph::utils::MemoryResource *upstream_{memgraph::utils::NewDeleteResource()};
  int64_t allocations_{0};
  int64_t deallocations_{0};
};

// Move-assigning a Path onto a TypedValue that already holds one must take its replacement from
// the same resource it will later hand that replacement back to. Freeing a block the resource
// never issued makes the resource's accounting drift down by one block per assignment, and the
// resource behind a running query is the one its memory limit is read from.
TYPED_TEST(AllTypesFixture, PathMoveAssignmentUsesTheValueAllocator) {
  auto vertex = this->dba.InsertVertex();
  BlockCountingResource memory;

  TypedValue holder{memgraph::query::Path(vertex), &memory};
  ASSERT_EQ(holder.type(), TypedValue::Type::Path);
  auto const after_construction = memory.outstanding();
  ASSERT_GT(memory.allocations(), 0) << "the Path itself should come from the value's resource";

  holder = memgraph::query::Path(vertex);

  EXPECT_EQ(memory.outstanding(), after_construction)
      << "move-assigning a Path released a block the resource never issued: " << memory.allocations()
      << " allocations against " << memory.deallocations() << " deallocations";
}

// Every operator that returns a TypedValue hands on the allocator its left operand carried, so a
// value produced inside a query keeps allocating from the query's resource. Addition already does
// this for the temporal types; subtraction is the same shape and owes the same.
TYPED_TEST(AllTypesFixture, TemporalArithmeticKeepsTheOperandAllocator) {
  BlockCountingResource memory;
  TypedValue const date{memgraph::utils::Date(memgraph::utils::DateParameters{2026, 10, 15}), &memory};
  TypedValue const day{memgraph::utils::Duration(memgraph::utils::DurationParameters{1}), &memory};

  auto const sum = date + day;
  ASSERT_EQ(sum.type(), TypedValue::Type::Date);
  EXPECT_EQ(sum.get_allocator().resource(), &memory) << "addition dropped the operand's allocator";

  auto const difference = date - day;
  ASSERT_EQ(difference.type(), TypedValue::Type::Date);
  EXPECT_EQ(difference.get_allocator().resource(), &memory) << "subtraction dropped the operand's allocator";

  auto const between = date - date;
  ASSERT_EQ(between.type(), TypedValue::Type::Duration);
  EXPECT_EQ(between.get_allocator().resource(), &memory) << "date difference dropped the operand's allocator";
}

namespace {

/// One index, named the way the value in hand names one: a stored value by id, an external one by
/// name.
template <class TIds>
TIds OneIndex() {
  TIds ids;
  if constexpr (std::same_as<typename TIds::value_type, std::string>) {
    ids.emplace_back("an_index");
  } else {
    ids.emplace_back(7);
  }
  return ids;
}

/// An embedding left as a reference: it names the index holding its coordinates and carries none of
/// them. A value naming no index is not this, because a vector property with nothing in it is stored
/// as a plain empty list.
template <class TPropertyValue>
TPropertyValue AnEmbeddingLeftAsAReference() {
  typename TPropertyValue::VectorIndexIdData data;
  data.ids = OneIndex<decltype(data.ids)>();
  return TPropertyValue{std::move(data)};
}

template <class TPropertyValue>
TPropertyValue AnEmbeddingCarryingItsCoordinates() {
  typename TPropertyValue::VectorIndexIdData data;
  data.ids = OneIndex<decltype(data.ids)>();
  for (float const coordinate : {1.0F, 2.0F, 3.0F}) data.vector.emplace_back(coordinate);
  return TPropertyValue{std::move(data)};
}

}  // namespace

// Only the code that knows a read left an embedding a reference may turn one into a value, because
// the reference has to be read again to answer with coordinates. Reaching a conversion here means
// that code was skipped, and the coordinates are not available to this conversion at all. Answering
// with a list of no elements would hand the query an embedding of nothing, which no caller can tell
// apart from a vector that is genuinely empty.
TEST(TypedValueEmbedding, ConvertingAReferenceIsRefused) {
  // Named, so this reaches the conversion that copies. A temporary would be moved from instead,
  // which the test below covers.
  auto const reference = AnEmbeddingLeftAsAReference<PropertyValue>();
  EXPECT_THROW(TypedValue(reference, nullptr), TypedValueException);
}

TEST(TypedValueEmbedding, ConvertingAReferenceIsRefusedWhenItIsMovedFrom) {
  auto reference = AnEmbeddingLeftAsAReference<PropertyValue>();
  EXPECT_THROW(TypedValue(std::move(reference), nullptr), TypedValueException);
}

TEST(TypedValueEmbedding, ConvertingAnExternalReferenceIsRefused) {
  using External = memgraph::storage::ExternalPropertyValue;
  // Named, so this reaches the conversion that copies, and braced, since `TypedValue(reference)`
  // declares a variable rather than building one.
  auto const reference = AnEmbeddingLeftAsAReference<External>();
  EXPECT_THROW(TypedValue{reference}, TypedValueException);
}

TEST(TypedValueEmbedding, ConvertingAnExternalReferenceIsRefusedWhenItIsMovedFrom) {
  using External = memgraph::storage::ExternalPropertyValue;
  auto reference = AnEmbeddingLeftAsAReference<External>();
  EXPECT_THROW(TypedValue(std::move(reference)), TypedValueException);
}

// An embedding that carries its coordinates is the ordinary case and still reads as the list it
// stands for, so the refusal above costs nothing a query does.
TEST(TypedValueEmbedding, OneCarryingItsCoordinatesReadsAsItsList) {
  TypedValue const value{AnEmbeddingCarryingItsCoordinates<PropertyValue>(), nullptr};
  ASSERT_EQ(value.type(), TypedValue::Type::List);
  ASSERT_EQ(value.ValueList().size(), 3U);
  EXPECT_DOUBLE_EQ(value.ValueList()[0].ValueDouble(), 1.0);
  EXPECT_DOUBLE_EQ(value.ValueList()[2].ValueDouble(), 3.0);

  using External = memgraph::storage::ExternalPropertyValue;
  TypedValue const external{AnEmbeddingCarryingItsCoordinates<External>()};
  ASSERT_EQ(external.type(), TypedValue::Type::List);
  EXPECT_EQ(external.ValueList().size(), 3U);
}

// A pmr resource that hands out a fixed number of blocks and then fails, as a query's resource does
// once the query reaches its memory limit.
class BlockBudgetResource final : public memgraph::utils::MemoryResource {
 public:
  explicit BlockBudgetResource(int64_t budget) : budget_{budget} {}

  int64_t outstanding() const { return outstanding_; }

 private:
  void *do_allocate(size_t bytes, size_t alignment) override {
    if (budget_ == 0) throw std::bad_alloc{};
    --budget_;
    ++outstanding_;
    return upstream_->allocate(bytes, alignment);
  }

  void do_deallocate(void *p, size_t bytes, size_t alignment) override {
    --outstanding_;
    upstream_->deallocate(p, bytes, alignment);
  }

  bool do_is_equal(memgraph::utils::MemoryResource const &other) const noexcept override { return this == &other; }

  memgraph::utils::MemoryResource *upstream_{memgraph::utils::NewDeleteResource()};
  int64_t budget_;
  int64_t outstanding_{0};
};

namespace {
// Long enough that each element needs a block of its own.
TypedValue ListOfStrings() {
  return TypedValue{std::vector<TypedValue>{TypedValue{"a string that does not fit inline"},
                                            TypedValue{"another string that does not fit inline"}}};
}
}  // namespace

// Assigning a value held in another allocator copies it into the target's allocator. When that copy
// fails partway, the target must keep its old value, not be left a list it never finished building.
TEST(TypedValue, MoveAssignmentAcrossAllocatorsThatFailsKeepsTheTarget) {
  BlockBudgetResource memory{2};
  {
    TypedValue target{42, &memory};
    auto source = ListOfStrings();

    EXPECT_THROW(target = std::move(source), std::bad_alloc);

    ASSERT_EQ(target.type(), TypedValue::Type::Int);
    EXPECT_EQ(target.ValueInt(), 42);
  }
  EXPECT_EQ(memory.outstanding(), 0);
}

TEST(TypedValue, CopyAssignmentAcrossAllocatorsThatFailsKeepsTheTarget) {
  BlockBudgetResource memory{2};
  {
    TypedValue target{42, &memory};
    auto const source = ListOfStrings();

    EXPECT_THROW(target = source, std::bad_alloc);

    ASSERT_EQ(target.type(), TypedValue::Type::Int);
    EXPECT_EQ(target.ValueInt(), 42);
  }
  EXPECT_EQ(memory.outstanding(), 0);
}

// A resource that counts the blocks it issues, over an upstream that never reuses a block. A block
// handed back twice therefore shows in the counts instead of corrupting the heap, which is what
// lets a test observe the double release rather than die of it.
class ArenaCountingResource final : public memgraph::utils::MemoryResource {
 public:
  int64_t outstanding() const { return outstanding_; }

 private:
  void *do_allocate(size_t bytes, size_t alignment) override {
    ++outstanding_;
    return arena_.allocate(bytes, alignment);
  }

  void do_deallocate(void *p, size_t bytes, size_t alignment) override {
    --outstanding_;
    arena_.deallocate(p, bytes, alignment);
  }

  bool do_is_equal(memgraph::utils::MemoryResource const &other) const noexcept override { return this == &other; }

  memgraph::utils::MonotonicBufferResource arena_{1024};
  int64_t outstanding_{0};
};

// Assigning an element of a list onto the value that holds that list is one assignment whose source
// sits inside its target. The replacement has to be built before the target is torn down, otherwise
// the list is destroyed first and the source is read, and its block released, after its owner has
// gone.
TEST(TypedValue, MoveAssignmentFromAnElementOfItsOwnListKeepsTheSourceAlive) {
  ArenaCountingResource memory;
  {
    TypedValue::TVector elements{&memory};
    elements.emplace_back("a string that does not fit inline");
    TypedValue holder{std::move(elements)};

    ASSERT_EQ(holder.get_allocator().resource(), &memory);
    ASSERT_EQ(holder.ValueList()[0].get_allocator().resource(), &memory)
        << "the element must share the allocator for this to reach the same-allocator arm";
    ASSERT_NE(holder.type(), holder.ValueList()[0].type()) << "equal types take a different arm";

    holder = std::move(holder.ValueList()[0]);

    EXPECT_EQ(holder.type(), TypedValue::Type::String);
  }
  EXPECT_EQ(memory.outstanding(), 0) << "a block was handed back more often than it was issued";
}

// The same assignment where both sides are lists, which is answered by moving the held container
// rather than by replacing the value, and so has to survive the source sitting inside the target by
// its own means.
TEST(TypedValue, MoveAssignmentFromAnElementOfItsOwnListHoldingTheSameTypeKeepsTheSourceAlive) {
  ArenaCountingResource memory;
  {
    TypedValue::TVector inner{&memory};
    inner.emplace_back("a string that does not fit inline");
    TypedValue::TVector outer{&memory};
    outer.emplace_back(std::move(inner));
    TypedValue holder{std::move(outer)};

    ASSERT_EQ(holder.type(), holder.ValueList()[0].type()) << "differing types take a different arm";

    holder = std::move(holder.ValueList()[0]);

    ASSERT_EQ(holder.type(), TypedValue::Type::List);
    ASSERT_EQ(holder.ValueList().size(), 1);
    EXPECT_EQ(holder.ValueList()[0].ValueString(), "a string that does not fit inline");
  }
  EXPECT_EQ(memory.outstanding(), 0) << "a block was handed back more often than it was issued";
}
