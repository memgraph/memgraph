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

#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "communication/bolt/v1/value.hpp"
#include "counting_name_id_mapper.hpp"
#include "glue/communication.hpp"
#include "glue/typed_value_result_stream.hpp"
#include "helpers/stub_property_fga_checker.hpp"
#include "query/db_accessor.hpp"
#include "query/typed_value.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/name_lookup_cache.hpp"
#include "tests/test_commit_args_helper.hpp"

#ifdef MG_ENTERPRISE

namespace {

using StubPropertyFGAChecker = memgraph::tests::StubPropertyFGAChecker<memgraph::storage::Storage>;
using BoltValueType = memgraph::communication::bolt::Value::Type;

}  // namespace

class ToBoltTest : public ::testing::Test {
 public:
  std::filesystem::path data_directory{std::filesystem::temp_directory_path() / "MG_tests_unit_glue_communication"};

  memgraph::storage::Config config{[&]() {
    memgraph::storage::Config config{};
    config.durability.storage_directory = data_directory;
    return config;
  }()};

  std::unique_ptr<memgraph::storage::Storage> storage{std::make_unique<memgraph::storage::InMemoryStorage>(config)};

  void SetUp() override { std::filesystem::create_directories(data_directory); }

  void TearDown() override { std::filesystem::remove_all(data_directory); }
};

TEST_F(ToBoltTest, PropertyFGAVertexDeniedPropertyOmitted) {
  auto acc = storage->Access(memgraph::storage::WRITE);
  auto vertex = acc->CreateVertex();
  ASSERT_TRUE(vertex.AddLabel(acc->NameToLabel("Employee")).has_value());
  ASSERT_TRUE(vertex.SetProperty(acc->NameToProperty("name"), memgraph::storage::PropertyValue("Alice")).has_value());
  ASSERT_TRUE(
      vertex.SetProperty(acc->NameToProperty("ssn"), memgraph::storage::PropertyValue("123-45-6789")).has_value());
  ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());

  StubPropertyFGAChecker checker(storage.get(), {{"Employee", "ssn"}});
  auto result = memgraph::glue::ToBoltVertex(vertex, *storage, memgraph::storage::View::NEW, &checker, nullptr);
  ASSERT_TRUE(result.has_value());

  auto const &props = result->properties;
  ASSERT_EQ(props.size(), 1);
  EXPECT_EQ(props.at("name").ValueString(), "Alice");
  EXPECT_FALSE(props.contains("ssn"));
}

TEST_F(ToBoltTest, PropertyFGAVertexGrantedPropertyPresent) {
  auto acc = storage->Access(memgraph::storage::WRITE);
  auto vertex = acc->CreateVertex();
  ASSERT_TRUE(vertex.AddLabel(acc->NameToLabel("Employee")).has_value());
  ASSERT_TRUE(vertex.SetProperty(acc->NameToProperty("name"), memgraph::storage::PropertyValue("Alice")).has_value());
  ASSERT_TRUE(
      vertex.SetProperty(acc->NameToProperty("ssn"), memgraph::storage::PropertyValue("123-45-6789")).has_value());
  ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());

  StubPropertyFGAChecker checker(storage.get(), {});
  auto result = memgraph::glue::ToBoltVertex(vertex, *storage, memgraph::storage::View::NEW, &checker, nullptr);
  ASSERT_TRUE(result.has_value());

  auto const &props = result->properties;
  ASSERT_EQ(props.size(), 2);
  EXPECT_EQ(props.at("name").ValueString(), "Alice");
  EXPECT_EQ(props.at("ssn").ValueString(), "123-45-6789");
}

TEST_F(ToBoltTest, PropertyFGANullCheckerMeansNoFiltering) {
  auto acc = storage->Access(memgraph::storage::WRITE);
  auto vertex = acc->CreateVertex();
  ASSERT_TRUE(vertex.AddLabel(acc->NameToLabel("Employee")).has_value());
  ASSERT_TRUE(vertex.SetProperty(acc->NameToProperty("name"), memgraph::storage::PropertyValue("Alice")).has_value());
  ASSERT_TRUE(
      vertex.SetProperty(acc->NameToProperty("ssn"), memgraph::storage::PropertyValue("123-45-6789")).has_value());
  ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());

  auto result = memgraph::glue::ToBoltVertex(vertex, *storage, memgraph::storage::View::NEW, nullptr, nullptr);
  ASSERT_TRUE(result.has_value());

  auto const &props = result->properties;
  ASSERT_EQ(props.size(), 2);
  EXPECT_EQ(props.at("name").ValueString(), "Alice");
  EXPECT_EQ(props.at("ssn").ValueString(), "123-45-6789");
}

TEST_F(ToBoltTest, PropertyFGAEdgeDeniedPropertyOmitted) {
  auto acc = storage->Access(memgraph::storage::WRITE);
  auto v1 = acc->CreateVertex();
  auto v2 = acc->CreateVertex();
  auto edge = acc->CreateEdge(&v1, &v2, acc->NameToEdgeType("PAID"));
  ASSERT_TRUE(edge.has_value());
  ASSERT_TRUE(edge->SetProperty(acc->NameToProperty("amount"), memgraph::storage::PropertyValue(100)).has_value());
  ASSERT_TRUE(edge->SetProperty(acc->NameToProperty("secret"), memgraph::storage::PropertyValue("hidden")).has_value());
  ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());

  StubPropertyFGAChecker checker(storage.get(), {{"PAID", "secret"}});
  auto result = memgraph::glue::ToBoltEdge(*edge, *storage, memgraph::storage::View::NEW, &checker, nullptr);
  ASSERT_TRUE(result.has_value());

  auto const &props = result->properties;
  ASSERT_EQ(props.size(), 1);
  EXPECT_EQ(props.at("amount").ValueInt(), 100);
  EXPECT_FALSE(props.contains("secret"));
}

TEST_F(ToBoltTest, PropertyFGAMultiLabelDenyOnAnyLabelDenies) {
  auto acc = storage->Access(memgraph::storage::WRITE);
  auto vertex = acc->CreateVertex();
  ASSERT_TRUE(vertex.AddLabel(acc->NameToLabel("Person")).has_value());
  ASSERT_TRUE(vertex.AddLabel(acc->NameToLabel("Employee")).has_value());
  ASSERT_TRUE(vertex.SetProperty(acc->NameToProperty("name"), memgraph::storage::PropertyValue("Bob")).has_value());
  ASSERT_TRUE(vertex.SetProperty(acc->NameToProperty("ssn"), memgraph::storage::PropertyValue("999")).has_value());
  ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());

  StubPropertyFGAChecker checker(storage.get(), {{"Employee", "ssn"}});
  auto result = memgraph::glue::ToBoltVertex(vertex, *storage, memgraph::storage::View::NEW, &checker, nullptr);
  ASSERT_TRUE(result.has_value());

  auto const &props = result->properties;
  ASSERT_EQ(props.size(), 1);
  EXPECT_EQ(props.at("name").ValueString(), "Bob");
  EXPECT_FALSE(props.contains("ssn"));
}

// The checker answers by name from the mapper, uncounted, so the count is the encoder's alone.
struct UncountedNames {
  const std::string &PropertyToName(memgraph::storage::PropertyId property) const {
    return mapper->NameIdMapper::IdToName(property.AsUint());
  }

  const std::string &LabelToName(memgraph::storage::LabelId label) const {
    return mapper->NameIdMapper::IdToName(label.AsUint());
  }

  const std::string &EdgeTypeToName(memgraph::storage::EdgeTypeId edge_type) const {
    return mapper->NameIdMapper::IdToName(edge_type.AsUint());
  }

  memgraph::storage::CountingNameIdMapper *mapper;
};

// A denied property is left out, and the names of the rest come from the cache.
TEST_F(ToBoltTest, PropertyFGADeniedPropertyOmittedWithACache) {
  auto counting_mapper = std::make_unique<memgraph::storage::CountingNameIdMapper>();
  auto *mapper = counting_mapper.get();
  storage->name_id_mapper_ = std::move(counting_mapper);
  auto acc = storage->Access(memgraph::storage::WRITE);
  auto vertex = acc->CreateVertex();
  ASSERT_TRUE(vertex.AddLabel(acc->NameToLabel("Employee")).has_value());
  ASSERT_TRUE(vertex.SetProperty(acc->NameToProperty("name"), memgraph::storage::PropertyValue("Alice")).has_value());
  ASSERT_TRUE(
      vertex.SetProperty(acc->NameToProperty("ssn"), memgraph::storage::PropertyValue("123-45-6789")).has_value());
  ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());

  const UncountedNames names{mapper};
  memgraph::tests::StubPropertyFGAChecker<UncountedNames> checker(&names, {{"Employee", "ssn"}});
  memgraph::storage::NameLookupCache cache{*mapper};
  const auto before = mapper->id_to_name;
  for (int row = 0; row < 3; ++row) {
    auto result = memgraph::glue::ToBoltVertex(vertex, *storage, memgraph::storage::View::NEW, &checker, &cache);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result->properties.size(), 1);
    EXPECT_EQ(result->properties.at("name").ValueString(), "Alice");
  }

  EXPECT_EQ(mapper->id_to_name - before, 2);  // Employee, name
}

#endif

namespace {

// Counts the lookups a storage's mapper answers; install before any data.
class ToBoltNameCacheTest : public ::testing::Test {
 public:
  std::filesystem::path data_directory{std::filesystem::temp_directory_path() / "MG_tests_unit_glue_name_cache"};
  memgraph::storage::Config config{[&]() {
    memgraph::storage::Config config{};
    config.durability.storage_directory = data_directory;
    return config;
  }()};
  std::unique_ptr<memgraph::storage::Storage> storage{std::make_unique<memgraph::storage::InMemoryStorage>(config)};
  memgraph::storage::CountingNameIdMapper *mapper{nullptr};

  void TearDown() override { std::filesystem::remove_all(data_directory); }

  void SetUp() override {
    std::filesystem::create_directories(data_directory);
    auto counting_mapper = std::make_unique<memgraph::storage::CountingNameIdMapper>();
    mapper = counting_mapper.get();
    storage->name_id_mapper_ = std::move(counting_mapper);
  }

  // A vertex with a label, a scalar property and a map property: four names, a, l, m, x.
  memgraph::storage::VertexAccessor MakeVertex(memgraph::storage::Storage::Accessor &acc) {
    auto vertex = acc.CreateVertex();
    EXPECT_TRUE(vertex.AddLabel(acc.NameToLabel("l")).has_value());
    EXPECT_TRUE(vertex.SetProperty(acc.NameToProperty("a"), memgraph::storage::PropertyValue(1)).has_value());
    memgraph::storage::PropertyValue::map_t map{{acc.NameToProperty("x"), memgraph::storage::PropertyValue(2)}};
    EXPECT_TRUE(
        vertex.SetProperty(acc.NameToProperty("m"), memgraph::storage::PropertyValue(std::move(map))).has_value());
    return vertex;
  }
};

// Records what a Bolt session's encoder would be handed.
struct RecordingEncoder {
  void MessageRecordHeader(size_t /*fields*/) {}

  void MessageRecordAppendValue(const memgraph::communication::bolt::Value &value) { values.push_back(value); }

  bool MessageRecordFinalize() { return true; }

  std::vector<memgraph::communication::bolt::Value> values;
};

}  // namespace

TEST_F(ToBoltNameCacheTest, AVertexResolvesEachNameOnce) {
  auto acc = storage->Access(memgraph::storage::WRITE);
  auto vertex = MakeVertex(*acc);
  memgraph::storage::NameLookupCache cache{*mapper};
  const auto before = mapper->id_to_name;

  for (int row = 0; row < 2; ++row) {
    auto result = memgraph::glue::ToBoltVertex(vertex, *storage, memgraph::storage::View::NEW, nullptr, &cache);
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(result->labels, std::vector<std::string>{"l"});
    EXPECT_EQ(result->properties.at("m").ValueMap().at("x").ValueInt(), 2);
  }

  EXPECT_EQ(mapper->id_to_name - before, 4);
}

// The stream Bolt sessions encode results with resolves names through the cache it is handed.
TEST_F(ToBoltNameCacheTest, TheSessionStreamResolvesEachNameOnce) {
  auto acc = storage->Access(memgraph::storage::WRITE);
  const memgraph::query::TypedValue node{memgraph::query::VertexAccessor{MakeVertex(*acc)}};
  RecordingEncoder encoder;
  memgraph::glue::TypedValueResultStream<RecordingEncoder> stream{&encoder, storage.get(), nullptr};
  memgraph::storage::NameLookupCache cache{*mapper};
  const auto before = mapper->id_to_name;

  for (int row = 0; row < 3; ++row) stream.Result({node}, &cache);

  ASSERT_EQ(encoder.values.size(), 3);
  EXPECT_EQ(encoder.values.back().ValueVertex().properties.at("a").ValueInt(), 1);
  EXPECT_EQ(mapper->id_to_name - before, 4);
}
