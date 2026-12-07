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
#include <chrono>
#include <concepts>

#include <gmock/gmock.h>
#include <gtest/gtest-typed-test.h>
#include <gtest/gtest.h>
#include <gtest/internal/gtest-type-util.h>

#include "disk_test_utils.hpp"
#include "flags/general.hpp"
#include "storage/v2/disk/label_index.hpp"
#include "storage/v2/disk/label_property_index.hpp"
#include "storage/v2/disk/storage.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/indices/index_order.hpp"
#include "storage/v2/indices/vector_index.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/property_value_utils.hpp"
#include "storage/v2/temporal.hpp"
#include "storage/v2/vertex_info_cache.hpp"
#include "storage_test_utils.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "tests/unit/ddl_abort_helpers.hpp"
#include "utils/rocksdb_serialization.hpp"

// NOLINTNEXTLINE(google-build-using-namespace)
using namespace memgraph::storage;
using testing::IsEmpty;
using testing::Types;
using testing::UnorderedElementsAre;

// ASSERT_NO_ERROR provided by ddl_abort_helpers.hpp.

namespace pvr {
// Create a PropertyValueRange for testing against property equality
PropertyValueRange Equal(PropertyValue val) {
  auto lower = memgraph::utils::MakeBoundInclusive(std::move(val));
  auto upper = lower;
  return PropertyValueRange::Bounded(std::move(lower), std::move(upper));
}

// Create a PropertyValueRange for testing a property against a range
PropertyValueRange Range(std::optional<memgraph::utils::Bound<PropertyValue>> lower,
                         std::optional<memgraph::utils::Bound<PropertyValue>> upper) {
  return PropertyValueRange::Bounded(std::move(lower), std::move(upper));
}

// Create a PropertyValueRange for testing property existence
PropertyValueRange IsNotNull() { return PropertyValueRange::IsNotNull(); }

}  // namespace pvr

/** Type for  a key-value pair.
 */
using KVPair = std::tuple<PropertyId, PropertyValue>;

/** Creates a map from a (possibly nested) list of `KVPair`s.
 */
template <typename... Ts>
auto MakeMap(Ts &&...values) -> PropertyValue
  requires(std::is_same_v<std::decay_t<Ts>, KVPair> && ...)
{
  return PropertyValue{PropertyValue::map_t{
      {std::get<0>(values),
       std::forward<std::tuple_element_t<1, std::decay_t<Ts>>>(std::get<1>(std::forward<Ts>(values)))}...}};
};

/// Tag type: run IndexTest with InMemoryStorage + storage_light_edge=true.
struct InMemoryStorageLightEdge {};

template <typename StorageType>
class IndexTest : public testing::Test {
 protected:
  void SetUp() override {
    FLAGS_storage_properties_on_edges = true;
    config_.salient.items.properties_on_edges = true;
    config_ = disk_test_utils::GenerateOnDiskConfig(testSuite);
    if constexpr (std::is_same_v<StorageType, InMemoryStorageLightEdge>) {
      config_.salient.items.storage_light_edge = true;
      this->storage = std::make_unique<memgraph::storage::InMemoryStorage>(config_);
    } else {
      this->storage = std::make_unique<StorageType>(config_);
    }
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    this->prop_id = acc->NameToProperty("id");
    this->prop_val = acc->NameToProperty("val");
    this->label1 = acc->NameToLabel("label1");
    this->label2 = acc->NameToLabel("label2");
    this->edge_type_id1 = acc->NameToEdgeType("edge_type_1");
    this->edge_type_id2 = acc->NameToEdgeType("edge_type_2");
    this->edge_prop_id1 = acc->NameToProperty("edge_prop_id1");
    this->edge_prop_id2 = acc->NameToProperty("edge_prop_id2");
    this->prop_a = acc->NameToProperty("prop_a");
    this->prop_b = acc->NameToProperty("prop_b");
    this->prop_c = acc->NameToProperty("prop_c");
    this->prop_d = acc->NameToProperty("prop_d");
    vertex_id = 0;
  }

  void TearDown() override {
    if constexpr (std::is_same_v<StorageType, memgraph::storage::DiskStorage>) {
      disk_test_utils::RemoveRocksDbDirs(testSuite);
    }
    this->storage.reset(nullptr);
  }

  const std::string testSuite = "storage_v2_indices";
  memgraph::storage::Config config_;

 public:
  // public so namespace-scope test-helper lambdas can reach storage / accessor factories.
  std::unique_ptr<memgraph::storage::Storage> storage;

  auto CreateIndexAccessor() -> std::unique_ptr<memgraph::storage::Storage::Accessor> {
    if constexpr (std::is_same_v<StorageType, memgraph::storage::InMemoryStorage> ||
                  std::is_same_v<StorageType, InMemoryStorageLightEdge>) {
      return this->storage->ReadOnlyAccess();
    } else {
      return this->storage->UniqueAccess();
    }
  }

  auto DropIndexAccessor() -> std::unique_ptr<memgraph::storage::Storage::Accessor> {
    if constexpr (std::is_same_v<StorageType, memgraph::storage::InMemoryStorage> ||
                  std::is_same_v<StorageType, InMemoryStorageLightEdge>) {
      return this->storage->Access(memgraph::storage::StorageAccessType::READ);
    } else {
      return this->storage->UniqueAccess();
    }
  }

 protected:
  PropertyId prop_id;
  PropertyId prop_val;
  LabelId label1;
  LabelId label2;
  EdgeTypeId edge_type_id1;
  EdgeTypeId edge_type_id2;
  PropertyId edge_prop_id1;
  PropertyId edge_prop_id2;
  PropertyId prop_a;
  PropertyId prop_b;
  PropertyId prop_c;
  PropertyId prop_d;

  VertexAccessor CreateVertex(Storage::Accessor *accessor) {
    VertexAccessor vertex = accessor->CreateVertex();
    MG_ASSERT(vertex.SetProperty(this->prop_id, PropertyValue(vertex_id++)).has_value());
    return vertex;
  }

  VertexAccessor CreateVertexWithoutProperties(Storage::Accessor *accessor) {
    VertexAccessor vertex = accessor->CreateVertex();
    return vertex;
  }

  EdgeAccessor CreateEdge(VertexAccessor *from, VertexAccessor *to, EdgeTypeId edge_type, Storage::Accessor *accessor) {
    auto edge = accessor->CreateEdge(from, to, edge_type);
    MG_ASSERT(edge.has_value());
    MG_ASSERT(edge->SetProperty(this->prop_id, PropertyValue(vertex_id++)).has_value());
    return edge.value();
  }

  template <class TIterable>
  std::vector<int64_t> GetIds(TIterable iterable, View view = View::OLD) {
    return GetIds(std::move(iterable), this->prop_id, view);
  }

  template <class TIterable>
  std::vector<int64_t> GetIds(TIterable iterable, PropertyId prop, View view) {
    std::vector<int64_t> ret;
    for (auto item : iterable) {
      ret.push_back(item.GetProperty(prop, view)->ValueInt());
    }
    return ret;
  }

 private:
  int vertex_id;
};

using StorageTypes =
    ::testing::Types<memgraph::storage::InMemoryStorage, memgraph::storage::DiskStorage, InMemoryStorageLightEdge>;

TYPED_TEST_SUITE(IndexTest, StorageTypes);

// TYPED_TEST_SUITE(IndexTest, InMemoryStorageType);

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, LabelIndexCreate) {
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->LabelIndexReady(this->label1));
    EXPECT_EQ(acc->ListAllIndices().label.size(), 0);
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 0; i < 10; ++i) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(i % 2 ? this->label1 : this->label2));
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::OLD), View::OLD), UnorderedElementsAre(1, 3, 5, 7, 9));
    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW), UnorderedElementsAre(1, 3, 5, 7, 9));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 10; i < 20; ++i) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(i % 2 ? this->label1 : this->label2));
    }

    /// Vertices needs to go to label index rocksdb
    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::OLD), View::OLD), UnorderedElementsAre(1, 3, 5, 7, 9));
    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));

    acc->AdvanceCommand();

    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::OLD), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));
    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));

    acc->Abort();
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 10; i < 20; ++i) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(i % 2 ? this->label1 : this->label2));
    }

    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::OLD), View::OLD), UnorderedElementsAre(1, 3, 5, 7, 9));
    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));

    acc->AdvanceCommand();

    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::OLD), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));
    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));

    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::OLD), View::OLD),
                UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));
    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));

    acc->AdvanceCommand();

    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::OLD), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));
    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));

    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, LabelIndexDrop) {
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->LabelIndexReady(this->label1));
    EXPECT_EQ(acc->ListAllIndices().label.size(), 0);
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 0; i < 10; ++i) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(i % 2 ? this->label1 : this->label2));
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::OLD), View::OLD), UnorderedElementsAre(1, 3, 5, 7, 9));
    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW), UnorderedElementsAre(1, 3, 5, 7, 9));
  }

  {
    auto acc = this->DropIndexAccessor();
    EXPECT_FALSE(!acc->DropIndex(this->label1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->LabelIndexReady(this->label1));
    EXPECT_EQ(acc->ListAllIndices().label.size(), 0);
  }

  {
    auto acc = this->DropIndexAccessor();
    EXPECT_TRUE(!acc->DropIndex(this->label1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->LabelIndexReady(this->label1));
    EXPECT_EQ(acc->ListAllIndices().label.size(), 0);
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 10; i < 20; ++i) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(i % 2 ? this->label1 : this->label2));
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_TRUE(acc->LabelIndexReady(this->label1));
    EXPECT_THAT(acc->ListAllIndices().label, UnorderedElementsAre(this->label1));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);

    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::OLD), View::OLD),
                UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));
    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));

    acc->AdvanceCommand();

    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::OLD), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));
    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, LabelIndexBasic) {
  // The following steps are performed and index correctness is validated after
  // each step:
  // 1. Create 10 vertices numbered from 0 to 9.
  // 2. Add Label1 to odd numbered, and Label2 to even numbered vertices.
  // 3. Remove Label1 from odd numbered vertices, and add it to even numbered
  //    vertices.
  // 4. Delete even numbered vertices.
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label2).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  EXPECT_THAT(acc->ListAllIndices().label, UnorderedElementsAre(this->label1, this->label2));
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::OLD), View::OLD), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2, View::OLD), View::OLD), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2, View::NEW), View::NEW), IsEmpty());

  for (int i = 0; i < 10; ++i) {
    auto vertex = this->CreateVertex(acc.get());
    ASSERT_NO_ERROR(vertex.AddLabel(i % 2 ? this->label1 : this->label2));
  }

  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::OLD), View::OLD), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2, View::OLD), View::OLD), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW), UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2, View::NEW), View::NEW), UnorderedElementsAre(0, 2, 4, 6, 8));

  acc->AdvanceCommand();
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::OLD), View::OLD), UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2, View::OLD), View::OLD), UnorderedElementsAre(0, 2, 4, 6, 8));
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW), UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2, View::NEW), View::NEW), UnorderedElementsAre(0, 2, 4, 6, 8));

  for (auto vertex : acc->Vertices(View::OLD)) {
    int64_t id = vertex.GetProperty(this->prop_id, View::OLD)->ValueInt();
    if (id % 2) {
      ASSERT_NO_ERROR(vertex.RemoveLabel(this->label1));
    } else {
      ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
    }
  }

  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::OLD), View::OLD), UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2, View::OLD), View::OLD), UnorderedElementsAre(0, 2, 4, 6, 8));
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW), UnorderedElementsAre(0, 2, 4, 6, 8));
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2, View::NEW), View::NEW), UnorderedElementsAre(0, 2, 4, 6, 8));

  for (auto vertex : acc->Vertices(View::OLD)) {
    int64_t id = vertex.GetProperty(this->prop_id, View::OLD)->ValueInt();
    if (id % 2 == 0) {
      ASSERT_NO_ERROR(acc->DeleteVertex(&vertex));
    }
  }

  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::OLD), View::OLD), UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2, View::OLD), View::OLD), UnorderedElementsAre(0, 2, 4, 6, 8));
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2, View::NEW), View::NEW), IsEmpty());

  acc->AdvanceCommand();

  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::OLD), View::OLD), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2, View::OLD), View::OLD), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2, View::NEW), View::NEW), IsEmpty());
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, LabelIndexDuplicateVersions) {
  // By removing labels and adding them again we create duplicate entries for
  // the same vertex in the index (they only differ by the timestamp). This test
  // checks that duplicates are properly filtered out.
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label2).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 0; i < 5; ++i) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
    }

    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW), UnorderedElementsAre(0, 1, 2, 3, 4));

    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::OLD), View::OLD), UnorderedElementsAre(0, 1, 2, 3, 4));

    for (auto vertex : acc->Vertices(View::OLD)) {
      ASSERT_NO_ERROR(vertex.RemoveLabel(this->label1));
    }

    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::OLD), View::OLD), UnorderedElementsAre(0, 1, 2, 3, 4));

    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW), IsEmpty());

    for (auto vertex : acc->Vertices(View::OLD)) {
      ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
    }
    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::OLD), View::OLD), UnorderedElementsAre(0, 1, 2, 3, 4));

    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW), UnorderedElementsAre(0, 1, 2, 3, 4));
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
// passes
TYPED_TEST(IndexTest, LabelIndexTransactionalIsolation) {
  // Check that transactions only see entries they are supposed to see.
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label2).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc_before = this->storage->Access(memgraph::storage::WRITE);
  auto acc = this->storage->Access(memgraph::storage::WRITE);
  auto acc_after = this->storage->Access(memgraph::storage::WRITE);

  for (int i = 0; i < 5; ++i) {
    auto vertex = this->CreateVertex(acc.get());
    ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
  }

  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1, View::NEW), View::NEW), UnorderedElementsAre(0, 1, 2, 3, 4));

  EXPECT_THAT(this->GetIds(acc_before->Vertices(this->label1, View::NEW), View::NEW), IsEmpty());

  EXPECT_THAT(this->GetIds(acc_after->Vertices(this->label1, View::NEW), View::NEW), IsEmpty());

  ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));

  auto acc_after_commit = this->storage->Access(memgraph::storage::WRITE);

  EXPECT_THAT(this->GetIds(acc_before->Vertices(this->label1, View::NEW), View::NEW), IsEmpty());

  EXPECT_THAT(this->GetIds(acc_after->Vertices(this->label1, View::NEW), View::NEW), IsEmpty());

  EXPECT_THAT(this->GetIds(acc_after_commit->Vertices(this->label1, View::NEW), View::NEW),
              UnorderedElementsAre(0, 1, 2, 3, 4));
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, LabelIndexCountEstimate) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    {
      auto acc = this->CreateIndexAccessor();
      EXPECT_FALSE(!acc->CreateIndex(this->label1).has_value());
      ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }
    {
      auto acc = this->CreateIndexAccessor();
      EXPECT_FALSE(!acc->CreateIndex(this->label2).has_value());
      ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }

    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 0; i < 20; ++i) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(i % 3 ? this->label1 : this->label2));
    }

    EXPECT_EQ(acc->ApproximateVertexCount(this->label1), 13);
    EXPECT_EQ(acc->ApproximateVertexCount(this->label2), 7);
  }
}

TYPED_TEST(IndexTest, LabelIndexDeletedVertex) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    {
      auto acc = this->CreateIndexAccessor();
      EXPECT_FALSE(!acc->CreateIndex(this->label1).has_value());
      ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }
    auto acc1 = this->storage->Access(memgraph::storage::WRITE);
    auto vertex1 = this->CreateVertex(acc1.get());
    ASSERT_NO_ERROR(vertex1.AddLabel(this->label1));
    auto vertex2 = this->CreateVertex(acc1.get());
    ASSERT_NO_ERROR(vertex2.AddLabel(this->label1));
    EXPECT_THAT(this->GetIds(acc1->Vertices(this->label1, View::NEW), View::NEW), UnorderedElementsAre(0, 1));
    ASSERT_NO_ERROR(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    auto acc2 = this->storage->Access(memgraph::storage::WRITE);
    auto vertex_to_delete = acc2->FindVertex(vertex1.Gid(), memgraph::storage::View::NEW);
    auto res = acc2->DeleteVertex(&*vertex_to_delete);
    ASSERT_TRUE(res.has_value());
    ASSERT_NO_ERROR(acc2->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    auto acc3 = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc3->Vertices(this->label1, View::NEW), View::NEW), UnorderedElementsAre(1));
  }
}

TYPED_TEST(IndexTest, LabelIndexRemoveIndexedLabel) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    {
      auto acc = this->CreateIndexAccessor();
      EXPECT_FALSE(!acc->CreateIndex(this->label1).has_value());
      ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }
    auto acc1 = this->storage->Access(memgraph::storage::WRITE);
    auto vertex1 = this->CreateVertex(acc1.get());
    ASSERT_NO_ERROR(vertex1.AddLabel(this->label1));
    auto vertex2 = this->CreateVertex(acc1.get());
    ASSERT_NO_ERROR(vertex2.AddLabel(this->label1));
    ASSERT_NO_ERROR(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    auto acc2 = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc2->Vertices(this->label1, View::NEW), View::NEW), UnorderedElementsAre(0, 1));
    auto vertex_to_delete = acc2->FindVertex(vertex1.Gid(), memgraph::storage::View::NEW);
    auto res = vertex_to_delete->RemoveLabel(this->label1);
    ASSERT_TRUE(res.has_value());
    ASSERT_NO_ERROR(acc2->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    auto acc3 = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc3->Vertices(this->label1, View::NEW), View::NEW), UnorderedElementsAre(1));
  }
}

TYPED_TEST(IndexTest, LabelIndexRemoveAndAddIndexedLabel) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    {
      auto acc = this->CreateIndexAccessor();
      EXPECT_FALSE(!acc->CreateIndex(this->label1).has_value());
      ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }
    auto acc1 = this->storage->Access(memgraph::storage::WRITE);
    auto vertex1 = this->CreateVertex(acc1.get());
    ASSERT_NO_ERROR(vertex1.AddLabel(this->label1));
    auto vertex2 = this->CreateVertex(acc1.get());
    ASSERT_NO_ERROR(vertex2.AddLabel(this->label1));
    ASSERT_NO_ERROR(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    auto acc2 = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc2->Vertices(this->label1, View::NEW), View::NEW), UnorderedElementsAre(0, 1));
    auto vertex_to_delete = acc2->FindVertex(vertex1.Gid(), memgraph::storage::View::NEW);
    auto res_remove = vertex_to_delete->RemoveLabel(this->label1);
    ASSERT_TRUE(res_remove.has_value());
    auto res_add = vertex_to_delete->AddLabel(this->label1);
    ASSERT_TRUE(res_add.has_value());
    ASSERT_NO_ERROR(acc2->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    auto acc3 = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc3->Vertices(this->label1, View::NEW), View::NEW), UnorderedElementsAre(0, 1));
  }
}

TYPED_TEST(IndexTest, LabelIndexClearOldDataFromDisk) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    auto *disk_label_index =
        static_cast<memgraph::storage::DiskLabelIndex *>(this->storage->indices_.label_index_.get());

    {
      auto acc = this->CreateIndexAccessor();
      EXPECT_FALSE(!acc->CreateIndex(this->label1).has_value());
      ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }
    auto acc1 = this->storage->Access(memgraph::storage::WRITE);
    auto vertex = this->CreateVertex(acc1.get());
    ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
    ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, PropertyValue(10)));
    ASSERT_NO_ERROR(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));

    auto *tx_db = disk_label_index->GetRocksDBStorage()->db_;
    ASSERT_EQ(disk_test_utils::GetRealNumberOfEntriesInRocksDB(tx_db), 1);

    auto acc2 = this->storage->Access(memgraph::storage::WRITE);
    auto vertex2 = acc2->FindVertex(vertex.Gid(), memgraph::storage::View::NEW).value();
    ASSERT_TRUE(vertex2.SetProperty(this->prop_val, memgraph::storage::PropertyValue(10)).has_value());
    ASSERT_TRUE(acc2->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());

    ASSERT_EQ(disk_test_utils::GetRealNumberOfEntriesInRocksDB(tx_db), 1);

    auto acc3 = this->storage->Access(memgraph::storage::WRITE);
    auto vertex3 = acc3->FindVertex(vertex.Gid(), memgraph::storage::View::NEW).value();
    ASSERT_TRUE(vertex3.SetProperty(this->prop_val, memgraph::storage::PropertyValue(15)).has_value());
    ASSERT_TRUE(acc3->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());

    ASSERT_EQ(disk_test_utils::GetRealNumberOfEntriesInRocksDB(tx_db), 1);
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, LabelPropertyIndexCreateAndDrop) {
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_EQ(acc->ListAllIndices().label_properties.size(), 0);
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_id}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_TRUE(acc->LabelPropertyIndexReady(this->label1, std::array{PropertyPath{this->prop_id}}));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(acc->ListAllIndices().label_properties,
                UnorderedElementsAre(
                    LabelPropertyIndexEntry{this->label1, std::vector<PropertyPath>{PropertyPath{this->prop_id}}}));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->LabelPropertyIndexReady(this->label2, std::array{PropertyPath{this->prop_id}}));
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_TRUE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_id}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(acc->ListAllIndices().label_properties,
                UnorderedElementsAre(
                    LabelPropertyIndexEntry{this->label1, std::vector<PropertyPath>{PropertyPath{this->prop_id}}}));
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label2, {PropertyPath{this->prop_id}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_TRUE(acc->LabelPropertyIndexReady(this->label2, std::array{PropertyPath{this->prop_id}}));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(acc->ListAllIndices().label_properties,
                UnorderedElementsAre(
                    LabelPropertyIndexEntry{this->label1, std::vector<PropertyPath>{PropertyPath{this->prop_id}}},
                    LabelPropertyIndexEntry{this->label2, std::vector<PropertyPath>{PropertyPath{this->prop_id}}}));
  }

  {
    auto acc = this->DropIndexAccessor();
    EXPECT_FALSE(!acc->DropIndex(this->label1, {PropertyPath{this->prop_id}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->LabelPropertyIndexReady(this->label1, std::array{PropertyPath{this->prop_id}}));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(acc->ListAllIndices().label_properties,
                UnorderedElementsAre(
                    LabelPropertyIndexEntry{this->label2, std::vector<PropertyPath>{PropertyPath{this->prop_id}}}));
  }

  {
    auto acc = this->DropIndexAccessor();
    EXPECT_TRUE(!acc->DropIndex(this->label1, {PropertyPath{this->prop_id}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->DropIndexAccessor();
    EXPECT_FALSE(!acc->DropIndex(this->label2, {PropertyPath{this->prop_id}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->LabelPropertyIndexReady(this->label2, std::array{PropertyPath{this->prop_id}}));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_EQ(acc->ListAllIndices().label_properties.size(), 0);
  }
}

TYPED_TEST(IndexTest, LabelPropertyCompositeIndexCreateAndDrop) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    GTEST_SKIP();
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_EQ(acc->ListAllIndices().label_properties.size(), 0);
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1,
                                   {PropertyPath{this->prop_a}, PropertyPath{this->prop_b}, PropertyPath{this->prop_c}})
                      .has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_TRUE(acc->LabelPropertyIndexReady(
        this->label1, std::array{PropertyPath{this->prop_a}, PropertyPath{this->prop_b}, PropertyPath{this->prop_c}}));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(acc->ListAllIndices().label_properties,
                UnorderedElementsAre(LabelPropertyIndexEntry{
                    this->label1,
                    std::vector{PropertyPath{this->prop_a}, PropertyPath{this->prop_b}, PropertyPath{this->prop_c}}}));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->LabelPropertyIndexReady(
        this->label2, std::array{PropertyPath{this->prop_a}, PropertyPath{this->prop_b}, PropertyPath{this->prop_c}}));
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_TRUE(!acc->CreateIndex(this->label1,
                                  {PropertyPath{this->prop_a}, PropertyPath{this->prop_b}, PropertyPath{this->prop_c}})
                     .has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(acc->ListAllIndices().label_properties,
                UnorderedElementsAre(LabelPropertyIndexEntry{
                    this->label1,
                    std::vector{PropertyPath{this->prop_a}, PropertyPath{this->prop_b}, PropertyPath{this->prop_c}}}));
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label2,
                                   {PropertyPath{this->prop_a}, PropertyPath{this->prop_b}, PropertyPath{this->prop_c}})
                      .has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_TRUE(acc->LabelPropertyIndexReady(
        this->label2, std::array{PropertyPath{this->prop_a}, PropertyPath{this->prop_b}, PropertyPath{this->prop_c}}));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(
        acc->ListAllIndices().label_properties,
        UnorderedElementsAre(
            LabelPropertyIndexEntry{
                this->label1,
                std::vector{PropertyPath{this->prop_a}, PropertyPath{this->prop_b}, PropertyPath{this->prop_c}}},
            LabelPropertyIndexEntry{
                this->label2,
                std::vector{PropertyPath{this->prop_a}, PropertyPath{this->prop_b}, PropertyPath{this->prop_c}}}));
  }

  {
    auto acc = this->DropIndexAccessor();
    EXPECT_FALSE(!acc->DropIndex(this->label1,
                                 {PropertyPath{this->prop_a}, PropertyPath{this->prop_b}, PropertyPath{this->prop_c}})
                      .has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->LabelPropertyIndexReady(
        this->label1, std::array{PropertyPath{this->prop_a}, PropertyPath{this->prop_b}, PropertyPath{this->prop_c}}));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(acc->ListAllIndices().label_properties,
                UnorderedElementsAre(LabelPropertyIndexEntry{
                    this->label2,
                    std::vector{PropertyPath{this->prop_a}, PropertyPath{this->prop_b}, PropertyPath{this->prop_c}}}));
  }

  {
    auto acc = this->DropIndexAccessor();
    EXPECT_TRUE(!acc->DropIndex(this->label1,
                                {PropertyPath{this->prop_a}, PropertyPath{this->prop_b}, PropertyPath{this->prop_c}})
                     .has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->DropIndexAccessor();
    EXPECT_FALSE(!acc->DropIndex(this->label2,
                                 {PropertyPath{this->prop_a}, PropertyPath{this->prop_b}, PropertyPath{this->prop_c}})
                      .has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->LabelPropertyIndexReady(
        this->label2, std::array{PropertyPath{this->prop_a}, PropertyPath{this->prop_b}, PropertyPath{this->prop_c}}));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_EQ(acc->ListAllIndices().label_properties.size(), 0);
  }
}

// The following three tests are almost an exact copy-paste of the corresponding
// label index tests. We request all vertices with given label and property from
// the index, without range filtering. Range filtering is tested in a separate
// test.

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, LabelPropertyIndexBasic) {
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label2, {PropertyPath{this->prop_val}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::OLD),
                   View::OLD),
      IsEmpty());

  for (int i = 0; i < 10; ++i) {
    auto vertex = this->CreateVertex(acc.get());
    ASSERT_NO_ERROR(vertex.AddLabel(i % 2 ? this->label1 : this->label2));
    ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, PropertyValue(i)));
  }

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::OLD),
                   View::OLD),
      IsEmpty());

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label2, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::OLD),
                   View::OLD),
      IsEmpty());

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
                   View::NEW),
      UnorderedElementsAre(1, 3, 5, 7, 9));

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label2, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
                   View::NEW),
      UnorderedElementsAre(0, 2, 4, 6, 8));

  acc->AdvanceCommand();

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::OLD),
                   View::OLD),
      UnorderedElementsAre(1, 3, 5, 7, 9));

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label2, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::OLD),
                   View::OLD),
      UnorderedElementsAre(0, 2, 4, 6, 8));

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
                   View::NEW),
      UnorderedElementsAre(1, 3, 5, 7, 9));

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label2, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
                   View::NEW),
      UnorderedElementsAre(0, 2, 4, 6, 8));

  for (auto vertex : acc->Vertices(View::OLD)) {
    int64_t id = vertex.GetProperty(this->prop_id, View::OLD)->ValueInt();
    if (id % 2) {
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, PropertyValue()));
    } else {
      ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
    }
  }

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::OLD),
                   View::OLD),
      UnorderedElementsAre(1, 3, 5, 7, 9));

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label2, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::OLD),
                   View::OLD),
      UnorderedElementsAre(0, 2, 4, 6, 8));

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
                   View::NEW),
      UnorderedElementsAre(0, 2, 4, 6, 8));

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label2, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
                   View::NEW),
      UnorderedElementsAre(0, 2, 4, 6, 8));

  for (auto vertex : acc->Vertices(View::OLD)) {
    int64_t id = vertex.GetProperty(this->prop_id, View::OLD)->ValueInt();
    if (id % 2 == 0) {
      ASSERT_NO_ERROR(acc->DeleteVertex(&vertex));
    }
  }

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::OLD),
                   View::OLD),
      UnorderedElementsAre(1, 3, 5, 7, 9));

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label2, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::OLD),
                   View::OLD),
      UnorderedElementsAre(0, 2, 4, 6, 8));

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
                   View::NEW),
      IsEmpty());

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label2, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
                   View::NEW),
      IsEmpty());

  acc->AdvanceCommand();

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::OLD),
                   View::OLD),
      IsEmpty());

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label2, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::OLD),
                   View::OLD),
      IsEmpty());

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
                   View::NEW),
      IsEmpty());

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label2, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
                   View::NEW),
      IsEmpty());
}

TYPED_TEST(IndexTest, LabelPropertyCompositeIndexBasic) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    GTEST_SKIP();
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1,
                                   {PropertyPath{this->prop_b}, PropertyPath{this->prop_a}, PropertyPath{this->prop_c}})
                      .has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label2, {PropertyPath{this->prop_c}, PropertyPath{this->prop_b}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  EXPECT_THAT(
      this->GetIds(
          acc->Vertices(this->label1,
                        std::array{PropertyPath{this->prop_b}, PropertyPath{this->prop_a}, PropertyPath{this->prop_c}},
                        std::array{pvr::IsNotNull()},
                        View::OLD),
          View::OLD),
      IsEmpty());

  for (int i = 0; i < 10; ++i) {
    // Populates the vertices labels and properties as follows:
    // vertex: 0 1 2 3 4 5 6 7 8 9
    //  label: 2 1 2 1 2 1 2 1 2 1
    // prop_a: 0 1 2 3 4 5 6 7 8 9
    // prop_b: 0     3     6     9
    // prop_c:           5 6 7 8 9

    auto vertex = this->CreateVertex(acc.get());
    ASSERT_NO_ERROR(vertex.AddLabel(i % 2 ? this->label1 : this->label2));
    ASSERT_NO_ERROR(vertex.SetProperty(this->prop_a, PropertyValue(i)));
    if (i % 3 == 0) {
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_b, PropertyValue(i)));
    }
    if (i >= 5) {
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_c, PropertyValue(i)));
    }
  }

  EXPECT_THAT(
      this->GetIds(
          acc->Vertices(this->label1,
                        std::array{PropertyPath{this->prop_b}, PropertyPath{this->prop_a}, PropertyPath{this->prop_c}},
                        std::array{pvr::IsNotNull()},
                        View::OLD),
          View::OLD),
      IsEmpty());

  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2,
                                         std::array{PropertyPath{this->prop_c}, PropertyPath{this->prop_b}},
                                         std::array{pvr::IsNotNull()},
                                         View::OLD),
                           View::OLD),
              IsEmpty());

  EXPECT_THAT(
      this->GetIds(
          acc->Vertices(this->label1,
                        std::array{PropertyPath{this->prop_b}, PropertyPath{this->prop_a}, PropertyPath{this->prop_c}},
                        std::array{pvr::IsNotNull()},
                        View::NEW),
          View::NEW),
      UnorderedElementsAre(3, 9));

  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2,
                                         std::array{PropertyPath{this->prop_c}, PropertyPath{this->prop_b}},
                                         std::array{pvr::IsNotNull()},
                                         View::NEW),
                           View::NEW),
              UnorderedElementsAre(6, 8));

  EXPECT_THAT(
      this->GetIds(
          acc->Vertices(this->label1,
                        std::array{PropertyPath{this->prop_b}, PropertyPath{this->prop_a}, PropertyPath{this->prop_c}},
                        std::array{pvr::IsNotNull(), pvr::IsNotNull(), pvr::IsNotNull()},
                        View::NEW),
          View::NEW),
      UnorderedElementsAre(9));

  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2,
                                         std::array{PropertyPath{this->prop_c}, PropertyPath{this->prop_b}},
                                         std::array{pvr::IsNotNull(), pvr::IsNotNull()},
                                         View::NEW),
                           View::NEW),
              UnorderedElementsAre(6));

  acc->AdvanceCommand();

  EXPECT_THAT(
      this->GetIds(
          acc->Vertices(this->label1,
                        std::array{PropertyPath{this->prop_b}, PropertyPath{this->prop_a}, PropertyPath{this->prop_c}},
                        std::array{pvr::IsNotNull()},
                        View::OLD),
          View::OLD),
      UnorderedElementsAre(3, 9));

  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2,
                                         std::array{PropertyPath{this->prop_c}, PropertyPath{this->prop_b}},
                                         std::array{pvr::IsNotNull()},
                                         View::OLD),
                           View::OLD),
              UnorderedElementsAre(6, 8));

  EXPECT_THAT(
      this->GetIds(
          acc->Vertices(this->label1,
                        std::array{PropertyPath{this->prop_b}, PropertyPath{this->prop_a}, PropertyPath{this->prop_c}},
                        std::array{pvr::IsNotNull(), pvr::IsNotNull(), pvr::IsNotNull()},
                        View::OLD),
          View::OLD),
      UnorderedElementsAre(9));

  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2,
                                         std::array{PropertyPath{this->prop_c}, PropertyPath{this->prop_b}},
                                         std::array{pvr::IsNotNull(), pvr::IsNotNull()},
                                         View::OLD),
                           View::OLD),
              UnorderedElementsAre(6));

  EXPECT_THAT(
      this->GetIds(
          acc->Vertices(this->label1,
                        std::array{PropertyPath{this->prop_b}, PropertyPath{this->prop_a}, PropertyPath{this->prop_c}},
                        std::array{pvr::IsNotNull()},
                        View::NEW),
          View::NEW),
      UnorderedElementsAre(3, 9));

  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2,
                                         std::array{PropertyPath{this->prop_c}, PropertyPath{this->prop_b}},
                                         std::array{pvr::IsNotNull()},
                                         View::NEW),
                           View::NEW),
              UnorderedElementsAre(6, 8));

  EXPECT_THAT(
      this->GetIds(
          acc->Vertices(this->label1,
                        std::array{PropertyPath{this->prop_b}, PropertyPath{this->prop_a}, PropertyPath{this->prop_c}},
                        std::array{pvr::IsNotNull(), pvr::IsNotNull(), pvr::IsNotNull()},
                        View::NEW),
          View::NEW),
      UnorderedElementsAre(9));

  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2,
                                         std::array{PropertyPath{this->prop_c}, PropertyPath{this->prop_b}},
                                         std::array{pvr::IsNotNull(), pvr::IsNotNull()},
                                         View::NEW),
                           View::NEW),
              UnorderedElementsAre(6));

  for (auto vertex : acc->Vertices(View::OLD)) {
    if (vertex.Gid().AsUint() % 2 == 0) {
      ASSERT_NO_ERROR(acc->DeleteVertex(&vertex));
    }
  }

  EXPECT_THAT(
      this->GetIds(
          acc->Vertices(this->label1,
                        std::array{PropertyPath{this->prop_b}, PropertyPath{this->prop_a}, PropertyPath{this->prop_c}},
                        std::array{pvr::IsNotNull()},
                        View::OLD),
          View::OLD),
      UnorderedElementsAre(3, 9));

  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2,
                                         std::array{PropertyPath{this->prop_c}, PropertyPath{this->prop_b}},
                                         std::array{pvr::IsNotNull()},
                                         View::OLD),
                           View::OLD),
              UnorderedElementsAre(6, 8));

  EXPECT_THAT(
      this->GetIds(
          acc->Vertices(this->label1,
                        std::array{PropertyPath{this->prop_b}, PropertyPath{this->prop_a}, PropertyPath{this->prop_c}},
                        std::array{pvr::IsNotNull(), pvr::IsNotNull(), pvr::IsNotNull()},
                        View::OLD),
          View::OLD),
      UnorderedElementsAre(9));

  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2,
                                         std::array{PropertyPath{this->prop_c}, PropertyPath{this->prop_b}},
                                         std::array{pvr::IsNotNull(), pvr::IsNotNull()},
                                         View::OLD),
                           View::OLD),
              UnorderedElementsAre(6));

  EXPECT_THAT(
      this->GetIds(
          acc->Vertices(this->label1,
                        std::array{PropertyPath{this->prop_b}, PropertyPath{this->prop_a}, PropertyPath{this->prop_c}},
                        std::array{pvr::IsNotNull()},
                        View::NEW),
          View::NEW),
      UnorderedElementsAre(3, 9));

  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2,
                                         std::array{PropertyPath{this->prop_c}, PropertyPath{this->prop_b}},
                                         std::array{pvr::IsNotNull()},
                                         View::NEW),
                           View::NEW),
              UnorderedElementsAre());

  EXPECT_THAT(
      this->GetIds(
          acc->Vertices(this->label1,
                        std::array{PropertyPath{this->prop_b}, PropertyPath{this->prop_a}, PropertyPath{this->prop_c}},
                        std::array{pvr::IsNotNull(), pvr::IsNotNull(), pvr::IsNotNull()},
                        View::NEW),
          View::NEW),
      UnorderedElementsAre(9));

  EXPECT_THAT(this->GetIds(acc->Vertices(this->label2,
                                         std::array{PropertyPath{this->prop_c}, PropertyPath{this->prop_b}},
                                         std::array{pvr::IsNotNull(), pvr::IsNotNull()},
                                         View::NEW),
                           View::NEW),
              UnorderedElementsAre());
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, LabelPropertyIndexDuplicateVersions) {
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 0; i < 5; ++i) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, PropertyValue(i)));
    }

    EXPECT_THAT(
        this->GetIds(
            acc->Vertices(
                this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
            View::NEW),
        UnorderedElementsAre(0, 1, 2, 3, 4));

    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(
        this->GetIds(
            acc->Vertices(
                this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::OLD),
            View::OLD),
        UnorderedElementsAre(0, 1, 2, 3, 4));

    for (auto vertex : acc->Vertices(View::OLD)) {
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, PropertyValue()));
    }

    EXPECT_THAT(
        this->GetIds(
            acc->Vertices(
                this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::OLD),
            View::OLD),
        UnorderedElementsAre(0, 1, 2, 3, 4));

    EXPECT_THAT(
        this->GetIds(
            acc->Vertices(
                this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
            View::NEW),
        IsEmpty());

    for (auto vertex : acc->Vertices(View::OLD)) {
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, PropertyValue(42)));
    }
    EXPECT_THAT(
        this->GetIds(
            acc->Vertices(
                this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::OLD),
            View::OLD),
        UnorderedElementsAre(0, 1, 2, 3, 4));

    EXPECT_THAT(
        this->GetIds(
            acc->Vertices(
                this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
            View::NEW),
        UnorderedElementsAre(0, 1, 2, 3, 4));
  }
}

namespace {
// An index keeps one entry per write of a key, so a vertex that left a value many times has a run
// of entries there that differ only in timestamp. kRunLength sizes that run.
constexpr int kRunLength = 2000;
// Commits after the reader started; the reader undoes each one to see its version.
constexpr int kChainLength = 4000;

template <typename TIterable>
int64_t CountRows(TIterable iterable) {
  int64_t rows = 0;
  for ([[maybe_unused]] auto const &row : iterable) ++rows;
  return rows;
}

std::unique_ptr<Storage> StorageWithoutGc() {
  Config config;
  config.gc.type = Config::Gc::Type::NONE;
  config.salient.items.properties_on_edges = true;
  return std::make_unique<InMemoryStorage>(config);
}

void MakeIndex(Storage &storage, LabelId label, PropertiesPaths paths) {
  auto acc = storage.ReadOnlyAccess();
  ASSERT_NO_ERROR(acc->CreateIndex(label, std::move(paths)));
  ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
}

// Creates `count` vertices with `label` and `prop` = 0, in one commit.
std::vector<Gid> CreateLabelledVertices(Storage &storage, LabelId label, PropertyId prop, int count) {
  std::vector<Gid> gids;
  auto acc = storage.Access(memgraph::storage::WRITE);
  for (int i = 0; i < count; ++i) {
    auto vertex = acc->CreateVertex();
    EXPECT_TRUE(vertex.AddLabel(label).has_value());
    EXPECT_TRUE(vertex.SetProperty(prop, PropertyValue(0)).has_value());
    gids.push_back(vertex.Gid());
  }
  EXPECT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  return gids;
}

void SetVertexProperty(Storage &storage, Gid gid, PropertyId prop, PropertyValue value) {
  auto acc = storage.Access(memgraph::storage::WRITE);
  auto vertex = acc->FindVertex(gid, View::OLD);
  ASSERT_TRUE(vertex);
  ASSERT_NO_ERROR(vertex->SetProperty(prop, std::move(value)));
  ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
}

// `hot` leaves value 1 kRunLength times and `cold` leaves value 2 once, both before the reader
// starts; then each gets kChainLength deltas the reader must undo. Both read as 0.
template <typename TSet, typename TId>
std::unique_ptr<Storage::Accessor> RunsThenChains(Storage &storage, TSet const &set, TId hot, TId cold) {
  for (int i = 0; i < kRunLength; ++i) {
    set(hot, 1);
    set(hot, 0);
  }
  set(cold, 2);
  set(cold, 0);
  auto reader = storage.Access(memgraph::storage::WRITE);
  for (int i = 0; i < kChainLength / 2; ++i) {
    for (auto id : {hot, cold}) {
      set(id, 3);
      set(id, 0);
    }
  }
  return reader;
}

void KeepBest(std::chrono::nanoseconds &best, std::invocable auto const &scan) {
  auto const start = std::chrono::steady_clock::now();
  EXPECT_EQ(scan(), 0);
  best = std::min(best, std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start));
}

// `seek(value)` counts the rows an index returns for `value`. The hot run must cost about one
// chain walk, as the cold entry does; walking it once per entry costs about kRunLength of them.
template <typename TSeek>
void ExpectARejectedRunCostsOneWalk(TSeek const &seek) {
  auto hot = std::chrono::nanoseconds::max();
  auto cold = std::chrono::nanoseconds::max();
  for (int i = 0; i < 5; ++i) {
    KeepBest(hot, [&] { return seek(1); });
    KeepBest(cold, [&] { return seek(2); });
  }
  EXPECT_LT(hot.count(), 10 * cold.count());
}

auto LabelPropertyRange(Storage::Accessor &reader, LabelId label, PropertyId prop, PropertyValue lower,
                        PropertyValue upper, View view = View::OLD) {
  return CountRows(reader.Vertices(label,
                                   std::array{PropertyPath{prop}},
                                   std::array{pvr::Range(memgraph::utils::MakeBoundInclusive(std::move(lower)),
                                                         memgraph::utils::MakeBoundInclusive(std::move(upper)))},
                                   view));
}
}  // namespace

// A reader that cached a vertex as unlabelled rejects the vertex's other entries from the cache,
// so it walks no chain for them and caches none of their values.
TEST(LabelPropertyIndexRejectedRun, ACachedMissingLabelRejectsTheVertexsOtherEntries) {
  auto storage = StorageWithoutGc();
  auto acc = storage->Access(memgraph::storage::WRITE);
  auto const label = acc->NameToLabel("label");
  auto const prop = acc->NameToProperty("prop");
  auto const other = acc->NameToProperty("other");
  acc.reset();
  MakeIndex(*storage, label, {PropertyPath{prop}});
  auto const gid = CreateLabelledVertices(*storage, label, prop, 1)[0];
  SetVertexProperty(*storage, gid, prop, PropertyValue(1));
  SetVertexProperty(*storage, gid, prop, PropertyValue(5));
  Vertex const *vertex = nullptr;
  {
    auto remove = storage->Access(memgraph::storage::WRITE);
    auto found = remove->FindVertex(gid, View::OLD);
    ASSERT_TRUE(found);
    vertex = found->vertex_;
    ASSERT_NO_ERROR(found->RemoveLabel(label));
    ASSERT_NO_ERROR(remove->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  auto reader = storage->Access(memgraph::storage::READ);
  reader->GetTransaction()->EnableDeltaChainCache();
  // Enough commits after the reader starts for its walks to reach the cache threshold.
  for (auto i = uint64_t{0}; i != FLAGS_delta_chain_cache_threshold; ++i) {
    SetVertexProperty(*storage, gid, other, PropertyValue(static_cast<int64_t>(i)));
  }
  auto const seek = [&](int64_t value) {
    return CountRows(reader->Vertices(
        label, std::array{PropertyPath{prop}}, std::array{pvr::Equal(PropertyValue(value))}, View::OLD));
  };
  auto const &cache = reader->GetTransaction()->manyDeltasCache;
  EXPECT_EQ(seek(1), 0);
  ASSERT_EQ(cache.GetHasLabel(View::OLD, vertex, label), std::optional{false});
  EXPECT_EQ(seek(5), 0);
  // Without the cached return, a walk at 5 would match the value the vertex holds and cache it.
  EXPECT_FALSE(cache.GetProperty(View::OLD, vertex, prop).has_value());
}

// A reader checks a run of entries that differ only in timestamp once, not once per entry:
// a seek over a value a vertex left kRunLength times costs about as much as one it left once.
TEST(LabelPropertyIndexRejectedRun, ASeekWalksTheChainOncePerRejectedRun) {
  auto storage = StorageWithoutGc();
  auto acc = storage->Access(memgraph::storage::WRITE);
  auto const label = acc->NameToLabel("label");
  auto const prop = acc->NameToProperty("prop");
  acc.reset();
  auto const gids = CreateLabelledVertices(*storage, label, prop, 2);
  MakeIndex(*storage, label, {PropertyPath{prop}});
  auto const set = [&](Gid gid, int64_t value) { SetVertexProperty(*storage, gid, prop, PropertyValue(value)); };
  auto reader = RunsThenChains(*storage, set, gids[0], gids[1]);

  ExpectARejectedRunCostsOneWalk([&](int64_t value) {
    return CountRows(reader->Vertices(
        label, std::array{PropertyPath{prop}}, std::array{pvr::Equal(PropertyValue(value))}, View::OLD));
  });
  EXPECT_EQ(LabelPropertyRange(*reader, label, prop, PropertyValue(0), PropertyValue(0)), 2);
}

// A rejected entry ends its run at its own values: the vertex's next entry, at another value, is
// checked again and returned once.
TEST(LabelPropertyIndexRejectedRun, ARangeChecksAVertexAgainAtItsNextValue) {
  auto storage = StorageWithoutGc();
  auto acc = storage->Access(memgraph::storage::WRITE);
  auto const label = acc->NameToLabel("label");
  auto const prop = acc->NameToProperty("prop");
  acc.reset();
  MakeIndex(*storage, label, {PropertyPath{prop}});
  auto const gid = CreateLabelledVertices(*storage, label, prop, 1)[0];
  SetVertexProperty(*storage, gid, prop, PropertyValue(1));
  SetVertexProperty(*storage, gid, prop, PropertyValue(2));
  auto reader = storage->Access(memgraph::storage::WRITE);
  EXPECT_EQ(LabelPropertyRange(*reader, label, prop, PropertyValue(1), PropertyValue(2)), 1);
}

// A run is one vertex at one value: a vertex rejected at 5 does not skip another vertex's entry at 5.
TEST(LabelPropertyIndexRejectedRun, ARunEndsAtItsVertex) {
  auto storage = StorageWithoutGc();
  auto acc = storage->Access(memgraph::storage::WRITE);
  auto const label = acc->NameToLabel("label");
  auto const prop = acc->NameToProperty("prop");
  acc.reset();
  MakeIndex(*storage, label, {PropertyPath{prop}});
  auto gids = CreateLabelledVertices(*storage, label, prop, 2);
  for (auto gid : gids) SetVertexProperty(*storage, gid, prop, PropertyValue(5));
  // Entries at one value sort by vertex address: the vertex that moves must come first.
  auto const address = [&](Gid gid) {
    return storage->Access(memgraph::storage::READ)->FindVertex(gid, View::OLD)->vertex_;
  };
  if (std::less{}(address(gids[1]), address(gids[0]))) std::swap(gids[0], gids[1]);
  SetVertexProperty(*storage, gids[0], prop, PropertyValue(6));
  auto reader = storage->Access(memgraph::storage::WRITE);
  EXPECT_EQ(LabelPropertyRange(*reader, label, prop, PropertyValue(5), PropertyValue(5)), 1);
}

// A composite run is one vertex at one tuple of values: an entry rejected at (1, 7) does not skip
// the vertex's entry at (1, 8), which shares only the leading value.
TEST(LabelPropertyIndexRejectedRun, ACompositeRunEndsAtItsWholeTuple) {
  auto storage = StorageWithoutGc();
  auto acc = storage->Access(memgraph::storage::WRITE);
  auto const label = acc->NameToLabel("label");
  auto const moving = acc->NameToProperty("moving");
  auto const fixed = acc->NameToProperty("fixed");
  acc.reset();
  MakeIndex(*storage, label, {PropertyPath{moving}, PropertyPath{fixed}});
  auto const gid = CreateLabelledVertices(*storage, label, moving, 1)[0];
  SetVertexProperty(*storage, gid, moving, PropertyValue(1));
  SetVertexProperty(*storage, gid, fixed, PropertyValue(7));
  SetVertexProperty(*storage, gid, fixed, PropertyValue(8));
  auto reader = storage->Access(memgraph::storage::WRITE);
  EXPECT_EQ(CountRows(reader->Vertices(label,
                                       std::array{PropertyPath{moving}, PropertyPath{fixed}},
                                       std::array{pvr::Equal(PropertyValue(1)), pvr::IsNotNull()},
                                       View::OLD)),
            1);
}

// A reader's own write moves its vertex for View::NEW only: each view returns the vertex at the
// value it sees and rejects the vertex's run at the other value.
TEST(LabelPropertyIndexRejectedRun, AnOwnWriteMovesAVertexForTheNewViewOnly) {
  auto storage = StorageWithoutGc();
  auto acc = storage->Access(memgraph::storage::WRITE);
  auto const label = acc->NameToLabel("label");
  auto const prop = acc->NameToProperty("prop");
  acc.reset();
  MakeIndex(*storage, label, {PropertyPath{prop}});
  auto const gid = CreateLabelledVertices(*storage, label, prop, 1)[0];
  SetVertexProperty(*storage, gid, prop, PropertyValue(1));
  auto reader = storage->Access(memgraph::storage::WRITE);
  {
    auto vertex = reader->FindVertex(gid, View::OLD);
    ASSERT_TRUE(vertex);
    ASSERT_NO_ERROR(vertex->SetProperty(prop, PropertyValue(0)));
  }
  auto const range = [&](int64_t lower, int64_t upper, View view) {
    return LabelPropertyRange(*reader, label, prop, PropertyValue(lower), PropertyValue(upper), view);
  };
  EXPECT_EQ(range(0, 0, View::NEW), 1);
  EXPECT_EQ(range(1, 1, View::NEW), 0);
  EXPECT_EQ(range(0, 1, View::NEW), 1);
  EXPECT_EQ(range(0, 0, View::OLD), 0);
  EXPECT_EQ(range(1, 1, View::OLD), 1);
  EXPECT_EQ(range(0, 1, View::OLD), 1);
}

namespace {
// :L(q, p) beside a vector index on :L(p): the store keeps `p` as a reference into the vector index.
struct VectorIndexedComposite {
  std::unique_ptr<Storage> storage = StorageWithoutGc();
  LabelId label;
  PropertyId q;
  PropertyId p;
  PropertyId r;

  VectorIndexedComposite() {
    auto acc = storage->Access(memgraph::storage::WRITE);
    label = acc->NameToLabel("L");
    q = acc->NameToProperty("q");
    p = acc->NameToProperty("p");
    r = acc->NameToProperty("r");
  }

  void MakeIndexes() {
    {
      auto unique = storage->UniqueAccess();
      auto const spec =
          VectorIndexSpec{.index_name = "vi",
                          .label_filter = VectorLabelFilter{.mode = VectorMatchMode::SINGLE, .ids = {label}},
                          .property = p,
                          .metric_kind = unum::usearch::metric_kind_t::l2sq_k,
                          .dimension = 2,
                          .resize_coefficient = 2,
                          .capacity = 10,
                          .scalar_kind = unum::usearch::scalar_kind_t::f32_k};
      ASSERT_NO_ERROR(unique->CreateVectorIndex(spec));
      ASSERT_NO_ERROR(unique->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }
    MakeIndex(*storage, label, {PropertyPath{q}, PropertyPath{p}});
  }

  Gid CreateVertex(std::optional<PropertyValue> vector) {
    auto acc = storage->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    EXPECT_TRUE(vertex.AddLabel(label).has_value());
    EXPECT_TRUE(vertex.SetProperty(q, PropertyValue(1)).has_value());
    if (vector) EXPECT_TRUE(vertex.SetProperty(p, *vector).has_value());
    EXPECT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    return vertex.Gid();
  }

  // A cache-enabled reader, then enough commits on `gid` for its walks to reach the cache threshold.
  std::unique_ptr<Storage::Accessor> ReaderBehindALongChain(Gid gid) {
    auto reader = storage->Access(memgraph::storage::READ);
    reader->GetTransaction()->EnableDeltaChainCache();
    for (auto i = uint64_t{0}; i != FLAGS_delta_chain_cache_threshold; ++i) {
      SetVertexProperty(*storage, gid, r, PropertyValue(static_cast<int64_t>(i)));
    }
    return reader;
  }

  int64_t SeekQ1(Storage::Accessor &reader) const {
    return CountRows(reader.Vertices(
        label, std::array{PropertyPath{q}, PropertyPath{p}}, std::array{pvr::Equal(PropertyValue(1))}, View::OLD));
  }
};

PropertyValue VectorValue(double x, double y) {
  return PropertyValue(std::vector<PropertyValue>{PropertyValue(x), PropertyValue(y)});
}

// After the seek a writer replaces the vector; the reader must still read the vector it saw.
void ExpectTheReaderReadsItsOwnVector(VectorIndexedComposite &db, Storage::Accessor &reader, Gid gid) {
  SetVertexProperty(*db.storage, gid, db.p, VectorValue(3.0, 4.0));
  auto vertex = reader.FindVertex(gid, View::OLD);
  ASSERT_TRUE(vertex);
  auto const seen = std::vector<float>{1.0F, 2.0F};
  std::vector<float> compact;
  EXPECT_TRUE(vertex->GetVectorInto(db.p, View::OLD, compact));
  EXPECT_EQ(compact, seen);
  auto const decoded = vertex->GetProperty(db.p, View::OLD);
  ASSERT_TRUE(decoded.has_value());
  ASSERT_TRUE(decoded->IsVectorIndexId());
  auto const &floats = decoded->ValueVectorIndexList();
  EXPECT_EQ(std::vector<float>(floats.begin(), floats.end()), seen);
}
}  // namespace

// A seek that rejects a stale entry after a long walk leaves the vertex's vector-indexed property
// as the reader sees it, not as a bare reference into the vector index.
TEST(LabelPropertyIndexRejectedRun, ARejectedEntryLeavesAVectorPropertyAsTheReaderSeesIt) {
  VectorIndexedComposite db;
  db.MakeIndexes();
  auto const gid = db.CreateVertex(std::nullopt);
  // The entry (1, null) goes stale: the vertex reads (2, [1.0, 2.0]).
  SetVertexProperty(*db.storage, gid, db.q, PropertyValue(2));
  SetVertexProperty(*db.storage, gid, db.p, VectorValue(1.0, 2.0));
  auto reader = db.ReaderBehindALongChain(gid);
  EXPECT_EQ(db.SeekQ1(*reader), 0);
  ExpectTheReaderReadsItsOwnVector(db, *reader, gid);
}

// A vector read first caches it decoded; a range seek over the vertex's rejected and current entries
// must still return the vertex, which a decoded vector compared with an entry's reference drops.
TEST(LabelPropertyIndexRejectedRun, AVectorReadBeforeARangeSeekKeepsTheVertex) {
  VectorIndexedComposite db;
  db.MakeIndexes();
  auto const gid = db.CreateVertex(std::nullopt);
  SetVertexProperty(*db.storage, gid, db.p, VectorValue(1.0, 2.0));
  SetVertexProperty(*db.storage, gid, db.q, PropertyValue(2));
  auto reader = db.ReaderBehindALongChain(gid);
  {
    auto vertex = reader->FindVertex(gid, View::OLD);
    ASSERT_TRUE(vertex);
    ASSERT_TRUE(vertex->GetProperty(db.p, View::OLD).has_value());
  }
  auto const one_to_two = pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(1)),
                                     memgraph::utils::MakeBoundInclusive(PropertyValue(2)));
  EXPECT_EQ(CountRows(reader->Vertices(
                db.label, std::array{PropertyPath{db.q}, PropertyPath{db.p}}, std::array{one_to_two}, View::OLD)),
            1);
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, LabelPropertyIndexStrictInsert) {
  if (this->storage->storage_mode_ == StorageMode::ON_DISK_TRANSACTIONAL) {
    GTEST_SKIP_("Skip for ON_DISK_TRANSACTIONAL, we currently can not get the count of the index");
  }

  {
    auto acc = this->CreateIndexAccessor();
    ASSERT_TRUE(acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);

  ASSERT_EQ(acc->ApproximateVertexCount(this->label1, std::array{PropertyPath{this->prop_val}}), 0);
  {
    auto vertex = this->CreateVertex(acc.get());
    ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
    ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, PropertyValue(42)));
    ASSERT_EQ(acc->ApproximateVertexCount(this->label1, std::array{PropertyPath{this->prop_val}}), 1);
  }

  {
    auto vertex = this->CreateVertex(acc.get());
    ASSERT_NO_ERROR(vertex.AddLabel(this->label2));  // NOTE: this is not label1
    ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, PropertyValue(42)));
    // We expect index for label1+id to be uneffected
    ASSERT_EQ(acc->ApproximateVertexCount(this->label1, std::array{PropertyPath{this->prop_val}}), 1);
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, LabelPropertyIndexTransactionalIsolation) {
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc_before = this->storage->Access(memgraph::storage::WRITE);
  auto acc = this->storage->Access(memgraph::storage::WRITE);
  auto acc_after = this->storage->Access(memgraph::storage::WRITE);

  for (int i = 0; i < 5; ++i) {
    auto vertex = this->CreateVertex(acc.get());
    ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
    ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, PropertyValue(i)));
  }

  EXPECT_THAT(
      this->GetIds(acc->Vertices(
                       this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
                   View::NEW),
      UnorderedElementsAre(0, 1, 2, 3, 4));

  EXPECT_THAT(
      this->GetIds(acc_before->Vertices(
                       this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
                   View::NEW),
      IsEmpty());

  EXPECT_THAT(
      this->GetIds(acc_after->Vertices(
                       this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
                   View::NEW),
      IsEmpty());

  ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));

  auto acc_after_commit = this->storage->Access(memgraph::storage::WRITE);

  EXPECT_THAT(
      this->GetIds(acc_before->Vertices(
                       this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
                   View::NEW),
      IsEmpty());

  EXPECT_THAT(
      this->GetIds(acc_after->Vertices(
                       this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
                   View::NEW),
      IsEmpty());

  EXPECT_THAT(
      this->GetIds(acc_after_commit->Vertices(
                       this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
                   View::NEW),
      UnorderedElementsAre(0, 1, 2, 3, 4));
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, LabelPropertyIndexFiltering) {
  // We insert vertices with values:
  // 0 0.0 1 1.0 2 2.0 3 3.0 4 4.0
  // Then we check all combinations of inclusive and exclusive bounds.
  // We also have a mix of doubles and integers to verify that they are sorted
  // properly.

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);

    for (int i = 0; i < 10; ++i) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, i % 2 ? PropertyValue(i / 2) : PropertyValue(i / 2.0)));
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 0; i < 5; ++i) {
      EXPECT_THAT(this->GetIds(acc->Vertices(this->label1,
                                             std::array{PropertyPath{this->prop_val}},
                                             std::array{pvr::Equal(PropertyValue(i))},
                                             View::OLD)),
                  UnorderedElementsAre(2 * i, 2 * i + 1));
    }

    // [1, +inf>
    EXPECT_THAT(this->GetIds(acc->Vertices(
                    this->label1,
                    std::array{PropertyPath{this->prop_val}},
                    std::array{pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(1)), std::nullopt)},
                    View::OLD)),
                UnorderedElementsAre(2, 3, 4, 5, 6, 7, 8, 9));

    // <1, +inf>
    EXPECT_THAT(this->GetIds(acc->Vertices(
                    this->label1,
                    std::array{PropertyPath{this->prop_val}},
                    std::array{pvr::Range(memgraph::utils::MakeBoundExclusive(PropertyValue(1)), std::nullopt)},
                    View::OLD)),
                UnorderedElementsAre(4, 5, 6, 7, 8, 9));

    // <-inf, 3]
    EXPECT_THAT(this->GetIds(acc->Vertices(
                    this->label1,
                    std::array{PropertyPath{this->prop_val}},
                    std::array{pvr::Range(std::nullopt, memgraph::utils::MakeBoundInclusive(PropertyValue(3)))},
                    View::OLD)),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7));

    // <-inf, 3>
    EXPECT_THAT(this->GetIds(acc->Vertices(
                    this->label1,
                    std::array{PropertyPath{this->prop_val}},
                    std::array{pvr::Range(std::nullopt, memgraph::utils::MakeBoundExclusive(PropertyValue(3)))},
                    View::OLD)),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5));

    // [1, 3]
    EXPECT_THAT(
        this->GetIds(acc->Vertices(this->label1,
                                   std::array{PropertyPath{this->prop_val}},
                                   std::array{pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(1)),
                                                         memgraph::utils::MakeBoundInclusive(PropertyValue(3)))},
                                   View::OLD)),
        UnorderedElementsAre(2, 3, 4, 5, 6, 7));

    // <1, 3]
    EXPECT_THAT(
        this->GetIds(acc->Vertices(this->label1,
                                   std::array{PropertyPath{this->prop_val}},
                                   std::array{pvr::Range(memgraph::utils::MakeBoundExclusive(PropertyValue(1)),
                                                         memgraph::utils::MakeBoundInclusive(PropertyValue(3)))},
                                   View::OLD)),
        UnorderedElementsAre(4, 5, 6, 7));

    // [1, 3>
    EXPECT_THAT(
        this->GetIds(acc->Vertices(this->label1,
                                   std::array{PropertyPath{this->prop_val}},
                                   std::array{pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(1)),
                                                         memgraph::utils::MakeBoundExclusive(PropertyValue(3)))},
                                   View::OLD)),
        UnorderedElementsAre(2, 3, 4, 5));

    // <1, 3>
    EXPECT_THAT(
        this->GetIds(acc->Vertices(this->label1,
                                   std::array{PropertyPath{this->prop_val}},
                                   std::array{pvr::Range(memgraph::utils::MakeBoundExclusive(PropertyValue(1)),
                                                         memgraph::utils::MakeBoundExclusive(PropertyValue(3)))},
                                   View::OLD)),
        UnorderedElementsAre(4, 5));
  }
}

TYPED_TEST(IndexTest, ListOrderingNumericLists) {
  if constexpr (std::is_same_v<TypeParam, memgraph::storage::DiskStorage>) {
    GTEST_SKIP() << "Skip this test for disk storage";
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  std::vector<PropertyValue> expected = {
      PropertyValue(std::vector<PropertyValue>{PropertyValue(1), PropertyValue(1)}),
      PropertyValue(NumericListTag{}, std::vector<PropertyValue>{PropertyValue(1.0), PropertyValue(2)}),
      PropertyValue(DoubleListTag{}, std::vector<PropertyValue>{PropertyValue(2.0), PropertyValue(1.0)}),
      PropertyValue(IntListTag{}, std::vector<PropertyValue>{PropertyValue(2), PropertyValue(2)}),
      PropertyValue(NumericListTag{}, std::vector<PropertyValue>{PropertyValue(3), PropertyValue(1.0)}),
  };

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (const auto &val : expected) {
      auto v = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(v.AddLabel(this->label1));
      ASSERT_NO_ERROR(v.SetProperty(this->prop_val, val));
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  auto lower = memgraph::storage::LowerBoundForType(memgraph::storage::PropertyValueType::List);
  auto upper = memgraph::storage::UpperBoundForType(memgraph::storage::PropertyValueType::List);
  auto iterable = acc->Vertices(
      this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::Range(lower, upper)}, View::OLD);

  std::vector<PropertyValue> got;
  for (auto it = iterable.begin(); it != iterable.end(); ++it) {
    auto vertex = *it;
    auto maybe_value = vertex.GetProperty(this->prop_val, View::OLD);
    ASSERT_TRUE(maybe_value.has_value());
    got.push_back(*maybe_value);
  }

  ASSERT_EQ(got.size(), expected.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    EXPECT_EQ(got[i], expected[i]);
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, LabelPropertyIndexCountEstimate) {
  if constexpr (std::is_same_v<TypeParam, memgraph::storage::DiskStorage>) {
    GTEST_SKIP() << "Not supported on disk";
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  for (int i = 1; i <= 10; ++i) {
    for (int j = 0; j < i; ++j) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, PropertyValue(i)));
    }
  }

  EXPECT_EQ(acc->ApproximateVertexCount(this->label1, std::array{PropertyPath{this->prop_val}}), 55);
  for (int i = 1; i <= 10; ++i) {
    EXPECT_EQ(acc->ApproximateVertexCount(
                  this->label1, std::array{PropertyPath{this->prop_val}}, std::array{PropertyValue(i)}),
              i);
  }

  EXPECT_EQ(acc->ApproximateVertexCount(this->label1,
                                        std::array{PropertyPath{this->prop_val}},
                                        std::array{memgraph::storage::PropertyValueRange::Bounded(
                                            memgraph::utils::MakeBoundInclusive(PropertyValue(2)),
                                            memgraph::utils::MakeBoundInclusive(PropertyValue(6)))}),
            2 + 3 + 4 + 5 + 6);
}

TYPED_TEST(IndexTest, LabelPropertyCompositeIndexCountEstimate) {
  if constexpr (std::is_same_v<TypeParam, memgraph::storage::DiskStorage>) {
    GTEST_SKIP() << "Not supported on disk";
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_a}, PropertyPath{this->prop_b}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  for (int i = 1; i <= 10; ++i) {
    for (int j = 0; j < i; ++j) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_a, PropertyValue{i}));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_b, PropertyValue{i * 2}));
    }
  }

  // `110` is because each `SetProperty` above adds another entry into the
  // skip list, resulting in an approximation that is twice the actual count.
  EXPECT_EQ(
      acc->ApproximateVertexCount(this->label1, std::array{PropertyPath{this->prop_a}, PropertyPath{this->prop_b}}),
      110);
  for (int i = 1; i <= 10; ++i) {
    EXPECT_EQ(acc->ApproximateVertexCount(this->label1,
                                          std::array{PropertyPath{this->prop_a}, PropertyPath{this->prop_b}},
                                          std::array{PropertyValue{i}, PropertyValue{i * 2}}),
              i);
  }

  EXPECT_EQ(
      acc->ApproximateVertexCount(
          this->label1,
          std::array{PropertyPath{this->prop_a}, PropertyPath{this->prop_b}},
          std::array{
              memgraph::storage::PropertyValueRange::Bounded(memgraph::utils::MakeBoundInclusive(PropertyValue(2)),
                                                             memgraph::utils::MakeBoundInclusive(PropertyValue(6))),

              memgraph::storage::PropertyValueRange::Bounded(memgraph::utils::MakeBoundInclusive(PropertyValue(4)),
                                                             memgraph::utils::MakeBoundInclusive(PropertyValue(10)))}),
      14);
}

TYPED_TEST(IndexTest, LabelPropertyNestedIndexCountEstimate) {
  if constexpr (std::is_same_v<TypeParam, memgraph::storage::DiskStorage>) {
    GTEST_SKIP() << "Not supported on disk";
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_a, this->prop_b}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  for (int i = 1; i <= 10; ++i) {
    for (int j = 0; j < i; ++j) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
      ASSERT_NO_ERROR(
          vertex.SetProperty(this->prop_a, PropertyValue{PropertyValue::map_t{{this->prop_b, PropertyValue{i}}}}));
    }
  }

  EXPECT_EQ(acc->ApproximateVertexCount(this->label1, std::array{PropertyPath{this->prop_a, this->prop_b}}), 55);
  for (int i = 1; i <= 10; ++i) {
    EXPECT_EQ(acc->ApproximateVertexCount(
                  this->label1, std::array{PropertyPath{this->prop_a, this->prop_b}}, std::array{PropertyValue(i)}),
              i);
  }

  EXPECT_EQ(acc->ApproximateVertexCount(this->label1,
                                        std::array{PropertyPath{this->prop_a, this->prop_b}},
                                        std::array{memgraph::storage::PropertyValueRange::Bounded(
                                            memgraph::utils::MakeBoundInclusive(PropertyValue(2)),
                                            memgraph::utils::MakeBoundInclusive(PropertyValue(6)))}),
            2 + 3 + 4 + 5 + 6);
}

TYPED_TEST(IndexTest, LabelPropertyIndexMixedIteration) {
  if constexpr (std::is_same_v<TypeParam, memgraph::storage::DiskStorage>) {
    GTEST_SKIP() << "Skip this test for disk storage";
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  const std::array temporals{TemporalData{TemporalType::Date, 23},
                             TemporalData{TemporalType::Date, 28},
                             TemporalData{TemporalType::LocalDateTime, 20}};
  const std::array zoned_temporals{
      ZonedTemporalData{
          ZonedTemporalType::ZonedDateTime, memgraph::utils::AsSysTime(20'000), memgraph::utils::DefaultTimezone()},
      ZonedTemporalData{
          ZonedTemporalType::ZonedDateTime, memgraph::utils::AsSysTime(30'000), memgraph::utils::DefaultTimezone()},
      ZonedTemporalData{
          ZonedTemporalType::ZonedDateTime, memgraph::utils::AsSysTime(40'000), memgraph::utils::DefaultTimezone()}};

  // Listed in the order a walk of the index reaches them, which is the order a
  // sort reads a column of them: every map, then every list, then the temporal
  // kinds each in a run of their own, then the strings, the booleans and the
  // numbers. A type the specification does not name sits below the strings,
  // since none may sit above a NaN.
  std::vector<PropertyValue> values = {
      PropertyValue(PropertyValue::map_t()),
      PropertyValue(PropertyValue::map_t{{PropertyId::FromUint(1), PropertyValue(5)}}),
      PropertyValue(PropertyValue::map_t{{PropertyId::FromUint(1), PropertyValue(10)}}),
      PropertyValue(std::vector<PropertyValue>()),
      PropertyValue(std::vector<PropertyValue>{PropertyValue(0.8)}),
      PropertyValue(std::vector<PropertyValue>{PropertyValue(2)}),
      PropertyValue(temporals[0]),
      PropertyValue(temporals[1]),
      PropertyValue(temporals[2]),
      PropertyValue(zoned_temporals[0]),
      PropertyValue(zoned_temporals[1]),
      PropertyValue(zoned_temporals[2]),
      PropertyValue(""),
      PropertyValue("a"),
      PropertyValue("b"),
      PropertyValue("c"),
      PropertyValue(false),
      PropertyValue(true),
      PropertyValue(-std::numeric_limits<double>::infinity()),
      PropertyValue(std::numeric_limits<int64_t>::min()),
      PropertyValue(-1),
      PropertyValue(-0.5),
      PropertyValue(0),
      PropertyValue(0.5),
      PropertyValue(1),
      PropertyValue(1.5),
      PropertyValue(2),
      PropertyValue(std::numeric_limits<int64_t>::max()),
      PropertyValue(std::numeric_limits<double>::infinity()),
  };

  // Create vertices, each with one of the values above.
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (const auto &value : values) {
      auto v = acc->CreateVertex();
      ASSERT_TRUE(v.AddLabel(this->label1).has_value());
      ASSERT_TRUE(v.SetProperty(this->prop_val, value).has_value());
    }
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Verify that all nodes are in the index.
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    auto iterable =
        acc->Vertices(this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::OLD);
    auto it = iterable.begin();
    for (const auto &value : values) {
      ASSERT_NE(it, iterable.end());
      auto vertex = *it;
      auto maybe_value = vertex.GetProperty(this->prop_val, View::OLD);
      ASSERT_TRUE(maybe_value.has_value());
      ASSERT_EQ(value, *maybe_value);
      ++it;
    }
    ASSERT_EQ(it, iterable.end());
  }

  auto verify = [&, call = 0](const std::optional<memgraph::utils::Bound<PropertyValue>> &from,
                              const std::optional<memgraph::utils::Bound<PropertyValue>> &to,
                              const std::vector<PropertyValue> &expected) mutable {
    SCOPED_TRACE("verify call " + std::to_string(++call));
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    auto iterable = acc->Vertices(
        this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::Range(from, to)}, View::OLD);
    size_t i = 0;
    for (auto it = iterable.begin(); it != iterable.end(); ++it, ++i) {
      auto vertex = *it;
      auto maybe_value = vertex.GetProperty(this->prop_val, View::OLD);
      ASSERT_TRUE(maybe_value.has_value());
      ASSERT_EQ(*maybe_value, expected[i]);
    }
    ASSERT_EQ(i, expected.size());
  };

  // Range iteration with two specified bounds that have the same type should
  // yield the naturally expected items.
  verify(memgraph::utils::MakeBoundExclusive(PropertyValue(false)),
         memgraph::utils::MakeBoundExclusive(PropertyValue(true)),
         {});
  verify(memgraph::utils::MakeBoundExclusive(PropertyValue(false)),
         memgraph::utils::MakeBoundInclusive(PropertyValue(true)),
         {PropertyValue(true)});
  verify(memgraph::utils::MakeBoundInclusive(PropertyValue(false)),
         memgraph::utils::MakeBoundExclusive(PropertyValue(true)),
         {PropertyValue(false)});
  verify(memgraph::utils::MakeBoundInclusive(PropertyValue(false)),
         memgraph::utils::MakeBoundInclusive(PropertyValue(true)),
         {PropertyValue(false), PropertyValue(true)});
  verify(memgraph::utils::MakeBoundExclusive(PropertyValue(0)),
         memgraph::utils::MakeBoundExclusive(PropertyValue(1.8)),
         {PropertyValue(0.5), PropertyValue(1), PropertyValue(1.5)});
  verify(memgraph::utils::MakeBoundExclusive(PropertyValue(0)),
         memgraph::utils::MakeBoundInclusive(PropertyValue(1.8)),
         {PropertyValue(0.5), PropertyValue(1), PropertyValue(1.5)});
  verify(memgraph::utils::MakeBoundInclusive(PropertyValue(0)),
         memgraph::utils::MakeBoundExclusive(PropertyValue(1.8)),
         {PropertyValue(0), PropertyValue(0.5), PropertyValue(1), PropertyValue(1.5)});
  verify(memgraph::utils::MakeBoundInclusive(PropertyValue(0)),
         memgraph::utils::MakeBoundInclusive(PropertyValue(1.8)),
         {PropertyValue(0), PropertyValue(0.5), PropertyValue(1), PropertyValue(1.5)});
  verify(memgraph::utils::MakeBoundExclusive(PropertyValue("b")),
         memgraph::utils::MakeBoundExclusive(PropertyValue("memgraph")),
         {PropertyValue("c")});
  verify(memgraph::utils::MakeBoundExclusive(PropertyValue("b")),
         memgraph::utils::MakeBoundInclusive(PropertyValue("memgraph")),
         {PropertyValue("c")});
  verify(memgraph::utils::MakeBoundInclusive(PropertyValue("b")),
         memgraph::utils::MakeBoundExclusive(PropertyValue("memgraph")),
         {PropertyValue("b"), PropertyValue("c")});
  verify(memgraph::utils::MakeBoundInclusive(PropertyValue("b")),
         memgraph::utils::MakeBoundInclusive(PropertyValue("memgraph")),
         {PropertyValue("b"), PropertyValue("c")});
  // A list is placed by what its elements hold, so a bound above every list of
  // numbers holds something a number is placed below. Only a null is: every
  // type the specification does not name sits below the strings, and so below
  // the numbers too. A list holding a string sits below a list holding a
  // number, which the last pair here asks directly.
  const auto above_every_number = PropertyValue(std::vector<PropertyValue>{PropertyValue()});
  verify(memgraph::utils::MakeBoundExclusive(PropertyValue(std::vector<PropertyValue>{PropertyValue(0.8)})),
         memgraph::utils::MakeBoundExclusive(above_every_number),
         {PropertyValue(std::vector<PropertyValue>{PropertyValue(2)})});
  verify(memgraph::utils::MakeBoundExclusive(PropertyValue(std::vector<PropertyValue>{PropertyValue(0.8)})),
         memgraph::utils::MakeBoundInclusive(above_every_number),
         {PropertyValue(std::vector<PropertyValue>{PropertyValue(2)})});
  verify(memgraph::utils::MakeBoundInclusive(PropertyValue(std::vector<PropertyValue>{PropertyValue(0.8)})),
         memgraph::utils::MakeBoundExclusive(above_every_number),
         {PropertyValue(std::vector<PropertyValue>{PropertyValue(0.8)}),
          PropertyValue(std::vector<PropertyValue>{PropertyValue(2)})});
  verify(memgraph::utils::MakeBoundInclusive(PropertyValue(std::vector<PropertyValue>{PropertyValue(0.8)})),
         memgraph::utils::MakeBoundInclusive(above_every_number),
         {PropertyValue(std::vector<PropertyValue>{PropertyValue(0.8)}),
          PropertyValue(std::vector<PropertyValue>{PropertyValue(2)})});
  verify(memgraph::utils::MakeBoundExclusive(PropertyValue(std::vector<PropertyValue>{PropertyValue("b")})),
         memgraph::utils::MakeBoundExclusive(above_every_number),
         {PropertyValue(std::vector<PropertyValue>{PropertyValue(0.8)}),
          PropertyValue(std::vector<PropertyValue>{PropertyValue(2)})});
  const auto entry_above_every_number = PropertyValue(PropertyValue::map_t{{PropertyId::FromUint(1), PropertyValue()}});
  verify(memgraph::utils::MakeBoundExclusive(
             PropertyValue(PropertyValue::map_t{{PropertyId::FromUint(1), PropertyValue(5.0)}})),
         memgraph::utils::MakeBoundExclusive(entry_above_every_number),
         {PropertyValue(PropertyValue::map_t{{PropertyId::FromUint(1), PropertyValue(10)}})});
  verify(memgraph::utils::MakeBoundExclusive(
             PropertyValue(PropertyValue::map_t{{PropertyId::FromUint(1), PropertyValue(5.0)}})),
         memgraph::utils::MakeBoundInclusive(entry_above_every_number),
         {PropertyValue(PropertyValue::map_t{{PropertyId::FromUint(1), PropertyValue(10)}})});
  verify(memgraph::utils::MakeBoundInclusive(
             PropertyValue(PropertyValue::map_t{{PropertyId::FromUint(1), PropertyValue(5.0)}})),
         memgraph::utils::MakeBoundExclusive(entry_above_every_number),
         {PropertyValue(PropertyValue::map_t{{PropertyId::FromUint(1), PropertyValue(5)}}),
          PropertyValue(PropertyValue::map_t{{PropertyId::FromUint(1), PropertyValue(10)}})});
  verify(memgraph::utils::MakeBoundInclusive(
             PropertyValue(PropertyValue::map_t{{PropertyId::FromUint(1), PropertyValue(5.0)}})),
         memgraph::utils::MakeBoundInclusive(entry_above_every_number),
         {PropertyValue(PropertyValue::map_t{{PropertyId::FromUint(1), PropertyValue(5)}}),
          PropertyValue(PropertyValue::map_t{{PropertyId::FromUint(1), PropertyValue(10)}})});

  // A date, a local time, a local date time and a duration share one stored type but are four
  // types no comparison places against each other, so a range over one holds none of the others
  // and a range whose two bounds are two of them holds nothing at all.
  verify(memgraph::utils::MakeBoundExclusive(PropertyValue(temporals[0])),
         memgraph::utils::MakeBoundInclusive(PropertyValue(TemporalData{TemporalType::Date, 200})),
         {PropertyValue(temporals[1])});
  verify(memgraph::utils::MakeBoundExclusive(PropertyValue(temporals[0])),
         memgraph::utils::MakeBoundInclusive(PropertyValue(temporals[2])),
         {});
  verify(memgraph::utils::MakeBoundInclusive(PropertyValue(temporals[0])),
         memgraph::utils::MakeBoundExclusive(PropertyValue(temporals[2])),
         {});
  verify(memgraph::utils::MakeBoundInclusive(PropertyValue(temporals[0])),
         memgraph::utils::MakeBoundInclusive(PropertyValue(temporals[2])),
         {});
  verify(memgraph::utils::MakeBoundInclusive(PropertyValue(TemporalData{TemporalType::LocalDateTime, 0})),
         memgraph::utils::MakeBoundInclusive(PropertyValue(TemporalData{TemporalType::LocalDateTime, 100})),
         {PropertyValue(temporals[2])});

  verify(memgraph::utils::MakeBoundInclusive(PropertyValue(zoned_temporals[0])),
         memgraph::utils::MakeBoundInclusive(PropertyValue(zoned_temporals[2])),
         {PropertyValue(zoned_temporals[0]), PropertyValue(zoned_temporals[1]), PropertyValue(zoned_temporals[2])});
  verify(memgraph::utils::MakeBoundExclusive(PropertyValue(zoned_temporals[0])),
         memgraph::utils::MakeBoundExclusive(PropertyValue(zoned_temporals[2])),
         {PropertyValue(zoned_temporals[1])});
  verify(memgraph::utils::MakeBoundExclusive(PropertyValue(zoned_temporals[0])),
         memgraph::utils::MakeBoundInclusive(PropertyValue(zoned_temporals[2])),
         {PropertyValue(zoned_temporals[1]), PropertyValue(zoned_temporals[2])});
  verify(memgraph::utils::MakeBoundInclusive(PropertyValue(zoned_temporals[0])),
         memgraph::utils::MakeBoundExclusive(PropertyValue(zoned_temporals[2])),
         {PropertyValue(zoned_temporals[0]), PropertyValue(zoned_temporals[1])});

  // Range iteration with one unspecified bound should only yield items that
  // have the same type as the specified bound.
  verify(memgraph::utils::MakeBoundInclusive(PropertyValue(false)),
         std::nullopt,
         {PropertyValue(false), PropertyValue(true)});
  verify(std::nullopt, memgraph::utils::MakeBoundExclusive(PropertyValue(true)), {PropertyValue(false)});
  verify(memgraph::utils::MakeBoundInclusive(PropertyValue(1)),
         std::nullopt,
         {PropertyValue(1),
          PropertyValue(1.5),
          PropertyValue(2),
          PropertyValue(std::numeric_limits<int64_t>::max()),
          PropertyValue(std::numeric_limits<double>::infinity())});
  verify(std::nullopt,
         memgraph::utils::MakeBoundExclusive(PropertyValue(0)),
         {PropertyValue(-std::numeric_limits<double>::infinity()),
          PropertyValue(std::numeric_limits<int64_t>::min()),
          PropertyValue(-1),
          PropertyValue(-0.5)});
  verify(
      memgraph::utils::MakeBoundInclusive(PropertyValue("b")), std::nullopt, {PropertyValue("b"), PropertyValue("c")});
  verify(
      std::nullopt, memgraph::utils::MakeBoundExclusive(PropertyValue("b")), {PropertyValue(""), PropertyValue("a")});
  verify(memgraph::utils::MakeBoundInclusive(PropertyValue(std::vector<PropertyValue>{PropertyValue(false)})),
         std::nullopt,
         {PropertyValue(std::vector<PropertyValue>{PropertyValue(0.8)}),
          PropertyValue(std::vector<PropertyValue>{PropertyValue(2)})});
  verify(std::nullopt,
         memgraph::utils::MakeBoundExclusive(PropertyValue(std::vector<PropertyValue>{PropertyValue(1)})),
         {PropertyValue(std::vector<PropertyValue>()), PropertyValue(std::vector<PropertyValue>{PropertyValue(0.8)})});
  verify(memgraph::utils::MakeBoundInclusive(
             PropertyValue(PropertyValue::map_t{{PropertyId::FromUint(1), PropertyValue(false)}})),
         std::nullopt,
         {PropertyValue(PropertyValue::map_t{{PropertyId::FromUint(1), PropertyValue(5)}}),
          PropertyValue(PropertyValue::map_t{{PropertyId::FromUint(1), PropertyValue(10)}})});
  verify(std::nullopt,
         memgraph::utils::MakeBoundExclusive(
             PropertyValue(PropertyValue::map_t{{PropertyId::FromUint(1), PropertyValue(7.5)}})),
         {PropertyValue(PropertyValue::map_t()),
          PropertyValue(PropertyValue::map_t{{PropertyId::FromUint(1), PropertyValue(5)}})});
  // A bound of one temporal kind fences the open side to that kind rather than to every kind
  // stored alongside it.
  verify(memgraph::utils::MakeBoundInclusive(PropertyValue(TemporalData(TemporalType::Date, 10))),
         std::nullopt,
         {PropertyValue(temporals[0]), PropertyValue(temporals[1])});
  verify(std::nullopt, memgraph::utils::MakeBoundExclusive(PropertyValue(TemporalData(TemporalType::Duration, 0))), {});
  verify(memgraph::utils::MakeBoundInclusive(PropertyValue(TemporalData(TemporalType::LocalDateTime, 0))),
         std::nullopt,
         {PropertyValue(temporals[2])});
  verify(std::nullopt,
         memgraph::utils::MakeBoundExclusive(PropertyValue(TemporalData(TemporalType::LocalDateTime, 100))),
         {PropertyValue(temporals[2])});
  verify(memgraph::utils::MakeBoundInclusive(PropertyValue(zoned_temporals[0])),
         std::nullopt,
         {PropertyValue(zoned_temporals[0]), PropertyValue(zoned_temporals[1]), PropertyValue(zoned_temporals[2])});
  verify(std::nullopt,
         memgraph::utils::MakeBoundInclusive(PropertyValue(zoned_temporals[0])),
         {PropertyValue(zoned_temporals[0])});
  verify(memgraph::utils::MakeBoundExclusive(PropertyValue(zoned_temporals[0])),
         std::nullopt,
         {PropertyValue(zoned_temporals[1]), PropertyValue(zoned_temporals[2])});
  verify(std::nullopt, memgraph::utils::MakeBoundExclusive(PropertyValue(zoned_temporals[0])), {});

  // Range iteration with two specified bounds that don't have the same type
  // should yield no items.
  for (size_t i = 0; i < values.size(); ++i) {
    for (size_t j = i; j < values.size(); ++j) {
      if (memgraph::storage::AreComparable(values[i], values[j])) {
        verify(memgraph::utils::MakeBoundInclusive(values[i]),
               memgraph::utils::MakeBoundInclusive(values[j]),
               {values.begin() + i, values.begin() + j + 1});
      } else {
        verify(memgraph::utils::MakeBoundInclusive(values[i]), memgraph::utils::MakeBoundInclusive(values[j]), {});
      }
    }
  }

  // Iteration without any bounds should return all items of the index.
  verify(std::nullopt, std::nullopt, values);
}

TYPED_TEST(IndexTest, LabelPropertyCompositeIndexMixedIteration) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    GTEST_SKIP() << "DiskStorage does not support label/property composite indices";
  }

  PropertyId prop_a;
  PropertyId prop_b;

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    prop_a = acc->NameToProperty("a");
    prop_b = acc->NameToProperty("b");
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{prop_a}, PropertyPath{prop_b}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto a_values = ranges::views::iota(0, 5) | ranges::views::transform([](int val) { return PropertyValue(val); }) |
                  ranges::to_vector;
  auto b_values = std::vector{PropertyValue(2),
                              PropertyValue(3.0),
                              PropertyValue(4),
                              PropertyValue(6.0),
                              PropertyValue("alfa"),
                              PropertyValue("bravo"),
                              PropertyValue("charlie"),
                              PropertyValue()};

  // Create vertices with every cartesian product of a and b values
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (auto &&[a_val, b_val] : ranges::views::cartesian_product(a_values, b_values)) {
      auto v = acc->CreateVertex();
      ASSERT_TRUE(v.AddLabel(this->label1).has_value());
      ASSERT_TRUE(v.SetProperty(prop_a, a_val).has_value());
      ASSERT_TRUE(v.SetProperty(prop_b, b_val).has_value());
    }

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto const inclusive_bound = [](PropertyValue val) { return memgraph::utils::MakeBoundInclusive(val); };

  auto bounded = [&](auto &&lower, auto &&upper) {
    return PropertyValueRange::Bounded(inclusive_bound(PropertyValue(lower)), inclusive_bound(PropertyValue(upper)));
  };

  using enum PropertyValueType;

  using PropertyPath = memgraph::storage::PropertyPath;

  auto const test = [&](std::span<PropertyPath const> props,
                        std::span<memgraph::storage::PropertyValueRange const>
                            ranges,
                        size_t expected_num_vertices,
                        auto &&props_validator) {
    EXPECT_EQ(CheckVertexProperties(
                  this->storage->Access(memgraph::storage::WRITE), this->label1, props, ranges, props_validator),
              expected_num_vertices);
  };

  // Check 1 <= n.a <= 3 AND n.b IS NOT NULL
  test(std::array{PropertyPath{prop_a}, PropertyPath{prop_b}},
       std::array{bounded(1, 3), PropertyValueRange::IsNotNull()},
       21,
       [](std::span<PropertyValue const> values) {
         EXPECT_EQ(values[0].type(), Int);
         EXPECT_TRUE(values[0].ValueInt() >= 1 && values[0].ValueInt() <= 3);
         EXPECT_NE(values[1].type(), Null);
       });

  test(std::array{PropertyPath{prop_a}, PropertyPath{prop_b}},
       std::array{bounded(1, 3), bounded("alfa", "bravo")},
       6,
       [](std::span<PropertyValue const> values) {
         EXPECT_EQ(values[0].type(), Int);
         EXPECT_TRUE(values[0].ValueInt() >= 1 && values[0].ValueInt() <= 3);
         EXPECT_EQ(values[1].type(), String);
         EXPECT_TRUE(values[1].ValueString() == "alfa" || values[1].ValueString() == "bravo");
       });

  // Check 1 <= n.a <= 3 AND 1 <= n.b <= 6
  test(std::array{PropertyPath{prop_a}, PropertyPath{prop_b}},
       std::array{bounded(1, 3), bounded(1, 6)},
       12,
       [](std::span<PropertyValue const> values) {
         EXPECT_EQ(values[0].type(), Int);
         EXPECT_TRUE(values[0].ValueInt() >= 1 && values[0].ValueInt() <= 3);
         EXPECT_TRUE(values[1].type() == Int || values[1].type() == Double);
         EXPECT_TRUE(values[1].type() == Double || values[1].ValueInt() == 2 || values[1].ValueInt() == 4);
         EXPECT_TRUE(values[1].type() == Int || values[1].ValueDouble() == 3.0 || values[1].ValueDouble() == 6.0);
       });

  // Check 1 <= n.a <= 3
  test(std::array{PropertyPath{prop_a}, PropertyPath{prop_b}},
       std::array{bounded(1, 3)},
       24,
       [](std::span<PropertyValue const> values) {
         EXPECT_EQ(values[0].type(), Int);
         EXPECT_TRUE(values[0].ValueInt() >= 1 && values[0].ValueInt() <= 3);
       });

  // Check n.a IS NOT NULL AND 1 <= n.b <= 3
  test(std::array{PropertyPath{prop_a}, PropertyPath{prop_b}},
       std::array{PropertyValueRange::IsNotNull(), bounded(1, 3)},
       10,
       [](std::span<PropertyValue const> values) {
         EXPECT_NE(values[0].type(), Null);

         auto b_type = values[1].type();
         EXPECT_TRUE(b_type == Int || b_type == Double);
         if (b_type == Int) {
           EXPECT_TRUE(values[1].ValueInt() >= 1 && values[1].ValueInt() <= 3);
         } else {
           EXPECT_TRUE(values[1].ValueDouble() >= 1 && values[1].ValueDouble() <= 3);
         }
       });
}

TYPED_TEST(IndexTest, LabelPropertyCompositeIndexPassesEveryEntrySharingARejectedValue) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    GTEST_SKIP() << "DiskStorage does not support label/property composite indices";
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_a}, PropertyPath{this->prop_b}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Several vertices per trailing value, so rejected entries form runs the scan can seek past.
  constexpr auto kPerValue = 5;
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (auto const trailing : {10, 20, 30}) {
      for (auto at = 0; at != kPerValue; ++at) {
        auto vertex = this->CreateVertex(acc.get());
        ASSERT_TRUE(vertex.AddLabel(this->label1).has_value());
        ASSERT_TRUE(vertex.SetProperty(this->prop_a, PropertyValue(1)).has_value());
        ASSERT_TRUE(vertex.SetProperty(this->prop_b, PropertyValue(trailing)).has_value());
      }
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto reads = 0;
  auto trailing = PropertyValueRange::IsNotNull();
  trailing.SetValuePredicate(std::make_shared<memgraph::storage::PropertyValueRange::ValuePredicateFn const>(
      [&reads](PropertyValue const &value) {
        ++reads;
        return value.ValueInt() == 20;
      }));

  auto const props = std::array{PropertyPath{this->prop_a}, PropertyPath{this->prop_b}};
  auto const ranges = std::array{PropertyValueRange::Bounded(memgraph::utils::MakeBoundInclusive(PropertyValue(1)),
                                                             memgraph::utils::MakeBoundInclusive(PropertyValue(1))),
                                 trailing};

  auto found = 0;
  {
    auto acc = this->storage->Access(memgraph::storage::READ);
    auto iterable = acc->Vertices(this->label1, props, ranges, View::OLD);
    for (auto it = iterable.begin(); it != iterable.end(); ++it) ++found;
  }

  EXPECT_EQ(found, kPerValue);
  // One predicate call per rejected value (10, 30), not per entry, plus one per kept entry.
  EXPECT_EQ(reads, 2 + kPerValue);
}

// Regression test: composite DESC index with range bounds on non-leading property.
// Before the fix, AdvanceUntilValid_ returned NoMoreValidEntries when a secondary
// property fell below its lower bound during DESC iteration, prematurely terminating
// the scan and missing valid entries with different primary property values.
TYPED_TEST(IndexTest, LabelPropertyDescCompositeIndexRangeBounds) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    GTEST_SKIP() << "DiskStorage does not support DESC indices";
  }

  // Create DESC composite index on (prop_a, prop_b)
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(
        !acc->CreateIndex(this->label1, {PropertyPath{this->prop_a}, PropertyPath{this->prop_b}}, IndexOrder::DESC)
             .has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Insert vertices with (a, b) pairs. DESC skip list order will be:
  // (3,5), (3,3), (3,0), (2,7), (2,3), (1,5), (1,3)
  //
  // Query: 1 <= a <= 3 AND 1 <= b <= 5
  // Expected valid: (3,5), (3,3), (2,3), (1,5), (1,3)
  //
  // Bug: at (3,0), level 0 a=3 IN_BOUNDS, level 1 b=0 UNDER → NoMoreValidEntries.
  // This prematurely stops iteration, missing (2,3), (1,5), (1,3).
  struct VertexData {
    int a;
    int b;
    int64_t id;
  };

  std::vector<VertexData> vertices_data = {
      {3, 5, -1},
      {3, 3, -1},
      {3, 0, -1},
      {2, 7, -1},
      {2, 3, -1},
      {1, 5, -1},
      {1, 3, -1},
  };

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (auto &vd : vertices_data) {
      auto vertex = this->CreateVertex(acc.get());
      vd.id = vertex.GetProperty(this->prop_id, View::NEW)->ValueInt();
      ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_a, PropertyValue(vd.a)));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_b, PropertyValue(vd.b)));
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  auto bounded = [](int lower, int upper) {
    return pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(lower)),
                      memgraph::utils::MakeBoundInclusive(PropertyValue(upper)));
  };

  // Query: 1 <= a <= 3 AND 1 <= b <= 5
  auto result_ids = this->GetIds(acc->Vertices(this->label1,
                                               std::array{PropertyPath{this->prop_a}, PropertyPath{this->prop_b}},
                                               std::array{bounded(1, 3), bounded(1, 5)},
                                               View::OLD,
                                               IndexOrder::DESC),
                                 View::OLD);

  // Expected: vertices with (3,5), (3,3), (2,3), (1,5), (1,3)
  std::vector<int64_t> expected_ids;
  for (auto const &vd : vertices_data) {
    if (vd.a >= 1 && vd.a <= 3 && vd.b >= 1 && vd.b <= 5) {
      expected_ids.emplace_back(vd.id);
    }
  }
  EXPECT_THAT(result_ids, ::testing::UnorderedElementsAreArray(expected_ids));
}

// Test that ChunkedVertices works with DESC indices.
// Before the fix, ChunkedVertices was hardcoded to ASC — a DESC-only index
// would trigger a DMG_ASSERT crash.
TYPED_TEST(IndexTest, LabelPropertyDescIndexChunkedVertices) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    GTEST_SKIP() << "DiskStorage does not support DESC indices or ChunkedVertices";
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}, IndexOrder::DESC).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 0; i < 20; ++i) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, PropertyValue(i)));
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::READ);
  std::vector<PropertyValueRange> ranges = {pvr::IsNotNull()};
  auto chunks = acc->ChunkedVertices(
      this->label1, std::array{PropertyPath{this->prop_val}}, ranges, View::OLD, 4, IndexOrder::DESC);
  ASSERT_GT(chunks.size(), 0);

  size_t total = 0;
  for (size_t i = 0; i < chunks.size(); ++i) {
    auto chunk = chunks.get_chunk(i);
    for (auto it = chunk.begin(); it != chunk.end(); ++it) {
      ++total;
    }
  }
  EXPECT_EQ(total, 20);
}

// Dropping an index removes both ASC and DESC variants atomically.
TYPED_TEST(IndexTest, LabelPropertyDescIndexDropRemovesBoth) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    GTEST_SKIP() << "DiskStorage does not support DESC indices";
  }

  // Create both ASC and DESC index on the same label+property
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}, IndexOrder::ASC).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}, IndexOrder::DESC).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Add some data
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 0; i < 5; ++i) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, PropertyValue(i)));
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Both directions work before drop
  {
    auto acc = this->storage->Access(memgraph::storage::READ);
    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1,
                                           std::array{PropertyPath{this->prop_val}},
                                           std::array{pvr::IsNotNull()},
                                           View::OLD,
                                           IndexOrder::ASC),
                             View::OLD),
                UnorderedElementsAre(0, 1, 2, 3, 4));
    EXPECT_THAT(this->GetIds(acc->Vertices(this->label1,
                                           std::array{PropertyPath{this->prop_val}},
                                           std::array{pvr::IsNotNull()},
                                           View::OLD,
                                           IndexOrder::DESC),
                             View::OLD),
                UnorderedElementsAre(0, 1, 2, 3, 4));
  }

  // Drop removes both
  {
    auto acc = this->DropIndexAccessor();
    EXPECT_FALSE(!acc->DropIndex(this->label1, {PropertyPath{this->prop_val}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Verify index no longer exists
  {
    auto acc = this->storage->Access(memgraph::storage::READ);
    EXPECT_FALSE(acc->LabelPropertyIndexReady(this->label1, std::array{PropertyPath{this->prop_val}}));
    auto indices = acc->ListAllIndices();
    EXPECT_THAT(indices.label_properties, IsEmpty());
  }

  // Second drop should fail
  {
    auto acc = this->DropIndexAccessor();
    EXPECT_TRUE(!acc->DropIndex(this->label1, {PropertyPath{this->prop_val}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
}

// DESC index with various range bound configurations: lower-only, upper-only, open range.
TYPED_TEST(IndexTest, LabelPropertyDescIndexRangeBoundsVariants) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    GTEST_SKIP() << "DiskStorage does not support DESC indices";
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}, IndexOrder::DESC).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Create vertices with values 0..9
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 0; i < 10; ++i) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, PropertyValue(i)));
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::READ);

  // IS NOT NULL (all vertices)
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1,
                                         std::array{PropertyPath{this->prop_val}},
                                         std::array{pvr::IsNotNull()},
                                         View::OLD,
                                         IndexOrder::DESC),
                           View::OLD),
              UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));

  // Lower bound only: val >= 7
  EXPECT_THAT(
      this->GetIds(
          acc->Vertices(this->label1,
                        std::array{PropertyPath{this->prop_val}},
                        std::array{pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(7)), std::nullopt)},
                        View::OLD,
                        IndexOrder::DESC),
          View::OLD),
      UnorderedElementsAre(7, 8, 9));

  // Upper bound only: val <= 2
  EXPECT_THAT(
      this->GetIds(
          acc->Vertices(this->label1,
                        std::array{PropertyPath{this->prop_val}},
                        std::array{pvr::Range(std::nullopt, memgraph::utils::MakeBoundInclusive(PropertyValue(2)))},
                        View::OLD,
                        IndexOrder::DESC),
          View::OLD),
      UnorderedElementsAre(0, 1, 2));

  // Both bounds: 3 <= val <= 6
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1,
                                         std::array{PropertyPath{this->prop_val}},
                                         std::array{pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(3)),
                                                               memgraph::utils::MakeBoundInclusive(PropertyValue(6)))},
                                         View::OLD,
                                         IndexOrder::DESC),
                           View::OLD),
              UnorderedElementsAre(3, 4, 5, 6));

  // Exclusive bounds: 3 < val < 7
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1,
                                         std::array{PropertyPath{this->prop_val}},
                                         std::array{pvr::Range(memgraph::utils::MakeBoundExclusive(PropertyValue(3)),
                                                               memgraph::utils::MakeBoundExclusive(PropertyValue(7)))},
                                         View::OLD,
                                         IndexOrder::DESC),
                           View::OLD),
              UnorderedElementsAre(4, 5, 6));

  // Exact value: val == 5
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1,
                                         std::array{PropertyPath{this->prop_val}},
                                         std::array{pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(5)),
                                                               memgraph::utils::MakeBoundInclusive(PropertyValue(5)))},
                                         View::OLD,
                                         IndexOrder::DESC),
                           View::OLD),
              UnorderedElementsAre(5));

  // Empty range: val >= 100 (no matches)
  EXPECT_THAT(
      this->GetIds(
          acc->Vertices(this->label1,
                        std::array{PropertyPath{this->prop_val}},
                        std::array{pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(100)), std::nullopt)},
                        View::OLD,
                        IndexOrder::DESC),
          View::OLD),
      IsEmpty());
}

// DESC composite index with 3 properties.
TYPED_TEST(IndexTest, LabelPropertyDescCompositeThreeProperties) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    GTEST_SKIP() << "DiskStorage does not support DESC indices";
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1,
                                   {PropertyPath{this->prop_a}, PropertyPath{this->prop_b}, PropertyPath{this->prop_c}},
                                   IndexOrder::DESC)
                      .has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Insert vertices: (a, b, c) combinations
  struct VertexData {
    int a, b, c;
    int64_t id;
  };

  std::vector<VertexData> vertices_data = {
      {1, 1, 1, -1},
      {1, 2, 3, -1},
      {2, 1, 2, -1},
      {2, 2, 1, -1},
      {3, 1, 3, -1},
  };

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (auto &vd : vertices_data) {
      auto vertex = this->CreateVertex(acc.get());
      vd.id = vertex.GetProperty(this->prop_id, View::NEW)->ValueInt();
      ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_a, PropertyValue(vd.a)));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_b, PropertyValue(vd.b)));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_c, PropertyValue(vd.c)));
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::READ);

  // Query all: IS NOT NULL on all three properties
  auto all_ids = this->GetIds(
      acc->Vertices(this->label1,
                    std::array{PropertyPath{this->prop_a}, PropertyPath{this->prop_b}, PropertyPath{this->prop_c}},
                    std::array{pvr::IsNotNull(), pvr::IsNotNull(), pvr::IsNotNull()},
                    View::OLD,
                    IndexOrder::DESC),
      View::OLD);
  EXPECT_EQ(all_ids.size(), 5);

  // Query with bounds on first property: a >= 2
  auto bounded_ids = this->GetIds(
      acc->Vertices(this->label1,
                    std::array{PropertyPath{this->prop_a}, PropertyPath{this->prop_b}, PropertyPath{this->prop_c}},
                    std::array{pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(2)), std::nullopt),
                               pvr::IsNotNull(),
                               pvr::IsNotNull()},
                    View::OLD,
                    IndexOrder::DESC),
      View::OLD);

  // Should return vertices with a=2 and a=3
  std::vector<int64_t> expected_ids;
  for (auto const &vd : vertices_data) {
    if (vd.a >= 2) expected_ids.emplace_back(vd.id);
  }
  EXPECT_THAT(bounded_ids, ::testing::UnorderedElementsAreArray(expected_ids));
}

// DESC index transactional isolation: uncommitted data not visible to other transactions.
TYPED_TEST(IndexTest, LabelPropertyDescIndexTransactionalIsolation) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    GTEST_SKIP() << "DiskStorage does not support DESC indices";
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}, IndexOrder::DESC).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc_before = this->storage->Access(memgraph::storage::READ);
  auto acc = this->storage->Access(memgraph::storage::WRITE);

  for (int i = 0; i < 5; ++i) {
    auto vertex = this->CreateVertex(acc.get());
    ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
    ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, PropertyValue(i)));
  }

  // Current transaction sees its own uncommitted data via View::NEW
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1,
                                         std::array{PropertyPath{this->prop_val}},
                                         std::array{pvr::IsNotNull()},
                                         View::NEW,
                                         IndexOrder::DESC),
                           View::NEW),
              UnorderedElementsAre(0, 1, 2, 3, 4));

  // Other transaction does not see uncommitted data
  EXPECT_THAT(this->GetIds(acc_before->Vertices(this->label1,
                                                std::array{PropertyPath{this->prop_val}},
                                                std::array{pvr::IsNotNull()},
                                                View::NEW,
                                                IndexOrder::DESC),
                           View::NEW),
              IsEmpty());

  ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));

  // Transaction started before commit still does not see the data
  EXPECT_THAT(this->GetIds(acc_before->Vertices(this->label1,
                                                std::array{PropertyPath{this->prop_val}},
                                                std::array{pvr::IsNotNull()},
                                                View::NEW,
                                                IndexOrder::DESC),
                           View::NEW),
              IsEmpty());

  // New transaction after commit sees the data
  auto acc_after_commit = this->storage->Access(memgraph::storage::READ);
  EXPECT_THAT(this->GetIds(acc_after_commit->Vertices(this->label1,
                                                      std::array{PropertyPath{this->prop_val}},
                                                      std::array{pvr::IsNotNull()},
                                                      View::NEW,
                                                      IndexOrder::DESC),
                           View::NEW),
              UnorderedElementsAre(0, 1, 2, 3, 4));
}

// Aborting a transaction that inserted into a (label, prop) covered by BOTH an ASC and a
// DESC index must roll back from BOTH skiplists. Exercises AbortEntries' pairing of one
// copy-insert and one move-insert — if either half were broken, the aborted vertices would
// stay visible through the untouched index order.
TYPED_TEST(IndexTest, LabelPropertyAbortClearsBothAscAndDescIndices) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    GTEST_SKIP() << "DiskStorage does not support DESC indices";
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}, IndexOrder::ASC).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}, IndexOrder::DESC).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Seed with some committed vertices so we can confirm they survive the abort.
  std::vector<int64_t> committed_ids;
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 0; i < 3; ++i) {
      auto vertex = this->CreateVertex(acc.get());
      committed_ids.emplace_back(vertex.GetProperty(this->prop_id, View::NEW)->ValueInt());
      ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, PropertyValue(i)));
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Write + abort: these vertices must disappear from BOTH index orders.
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 10; i < 15; ++i) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, PropertyValue(i)));
    }
    acc->Abort();
  }

  auto acc = this->storage->Access(memgraph::storage::READ);
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1,
                                         std::array{PropertyPath{this->prop_val}},
                                         std::array{pvr::IsNotNull()},
                                         View::NEW,
                                         IndexOrder::ASC),
                           View::NEW),
              ::testing::UnorderedElementsAreArray(committed_ids));
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1,
                                         std::array{PropertyPath{this->prop_val}},
                                         std::array{pvr::IsNotNull()},
                                         View::NEW,
                                         IndexOrder::DESC),
                           View::NEW),
              ::testing::UnorderedElementsAreArray(committed_ids));
}

// Parallel scan (ChunkedVertices) with DESC index produces all expected results.
TYPED_TEST(IndexTest, LabelPropertyDescIndexParallelScan) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    GTEST_SKIP() << "DiskStorage does not support DESC indices or ChunkedVertices";
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}, IndexOrder::DESC).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 0; i < 50; ++i) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, PropertyValue(i)));
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::READ);
  std::vector<PropertyValueRange> ranges = {pvr::IsNotNull()};
  auto chunks = acc->ChunkedVertices(
      this->label1, std::array{PropertyPath{this->prop_val}}, ranges, View::OLD, 4, IndexOrder::DESC);
  ASSERT_GT(chunks.size(), 0);

  size_t total = 0;
  for (size_t i = 0; i < chunks.size(); ++i) {
    auto chunk = chunks.get_chunk(i);
    for (auto it = chunk.begin(); it != chunk.end(); ++it) {
      ++total;
    }
  }
  EXPECT_EQ(total, 50);
}

// Two paths through one outer property are two distinct keys, so ordering them for a read takes
// both: a shared first step is not a repeat.
TYPED_TEST(IndexTest, LabelPropertyCompositeIndexOverNestedPaths) {
  if constexpr (std::is_same_v<TypeParam, memgraph::storage::DiskStorage>) {
    GTEST_SKIP() << "Not supported on disk";
  }

  auto const paths = std::vector{PropertyPath{this->prop_a, this->prop_b}, PropertyPath{this->prop_a, this->prop_c}};

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, paths).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    auto vertex = this->CreateVertex(acc.get());
    ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
    ASSERT_NO_ERROR(vertex.SetProperty(
        this->prop_a,
        PropertyValue{PropertyValue::map_t{{this->prop_b, PropertyValue{1}}, {this->prop_c, PropertyValue{2}}}}));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_TRUE(acc->LabelPropertyIndexReady(this->label1, paths));
    // Each step of each path reaches its own value, so the record is found by both together.
    EXPECT_EQ(acc->ApproximateVertexCount(this->label1, paths, std::array{PropertyValue(1), PropertyValue(2)}), 1);
  }
}

TYPED_TEST(IndexTest, LabelPropertyIndexDeletedVertex) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    {
      auto acc = this->CreateIndexAccessor();
      EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}).has_value());
      ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }
    auto acc1 = this->storage->Access(memgraph::storage::WRITE);

    auto vertex1 = this->CreateVertex(acc1.get());
    ASSERT_NO_ERROR(vertex1.AddLabel(this->label1));
    ASSERT_NO_ERROR(vertex1.SetProperty(this->prop_val, PropertyValue(0)));

    auto vertex2 = this->CreateVertex(acc1.get());
    ASSERT_NO_ERROR(vertex2.AddLabel(this->label1));
    ASSERT_NO_ERROR(vertex2.SetProperty(this->prop_val, PropertyValue(1)));

    EXPECT_THAT(this->GetIds(acc1->Vertices(this->label1, View::NEW), View::NEW), UnorderedElementsAre(0, 1));
    ASSERT_NO_ERROR(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));

    auto acc2 = this->storage->Access(memgraph::storage::WRITE);
    auto vertex_to_delete = acc2->FindVertex(vertex1.Gid(), memgraph::storage::View::NEW);
    auto res = acc2->DeleteVertex(&*vertex_to_delete);
    ASSERT_TRUE(res.has_value());
    ASSERT_NO_ERROR(acc2->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));

    auto acc3 = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(
        this->GetIds(
            acc3->Vertices(
                this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
            View::NEW),
        UnorderedElementsAre(1));
  }
}

/// TODO: empty lines, so it is easier to read what is actually going on here
TYPED_TEST(IndexTest, LabelPropertyIndexRemoveIndexedLabel) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    {
      auto acc = this->CreateIndexAccessor();
      EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}).has_value());
      ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }
    auto acc1 = this->storage->Access(memgraph::storage::WRITE);

    auto vertex1 = this->CreateVertex(acc1.get());
    ASSERT_NO_ERROR(vertex1.AddLabel(this->label1));
    ASSERT_NO_ERROR(vertex1.SetProperty(this->prop_val, PropertyValue(0)));

    auto vertex2 = this->CreateVertex(acc1.get());
    ASSERT_NO_ERROR(vertex2.AddLabel(this->label1));
    ASSERT_NO_ERROR(vertex2.SetProperty(this->prop_val, PropertyValue(1)));

    EXPECT_THAT(this->GetIds(acc1->Vertices(this->label1, View::NEW), View::NEW), UnorderedElementsAre(0, 1));
    ASSERT_NO_ERROR(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));

    auto acc2 = this->storage->Access(memgraph::storage::WRITE);
    auto vertex_to_delete = acc2->FindVertex(vertex1.Gid(), memgraph::storage::View::NEW);
    auto res = vertex_to_delete->RemoveLabel(this->label1);
    ASSERT_TRUE(res.has_value());
    ASSERT_NO_ERROR(acc2->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));

    auto acc3 = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(
        this->GetIds(
            acc3->Vertices(
                this->label1, std::array{PropertyPath{this->prop_val}}, std::array{pvr::IsNotNull()}, View::NEW),
            View::NEW),
        UnorderedElementsAre(1));
  }
}

TYPED_TEST(IndexTest, LabelPropertyIndexRemoveAndAddIndexedLabel) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    {
      auto acc = this->CreateIndexAccessor();
      EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}).has_value());
      ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }
    auto acc1 = this->storage->Access(memgraph::storage::WRITE);

    auto vertex1 = this->CreateVertex(acc1.get());
    ASSERT_NO_ERROR(vertex1.AddLabel(this->label1));
    ASSERT_NO_ERROR(vertex1.SetProperty(this->prop_val, PropertyValue(0)));

    auto vertex2 = this->CreateVertex(acc1.get());
    ASSERT_NO_ERROR(vertex2.AddLabel(this->label1));
    ASSERT_NO_ERROR(vertex2.SetProperty(this->prop_val, PropertyValue(1)));

    EXPECT_THAT(this->GetIds(acc1->Vertices(this->label1, View::NEW), View::NEW), UnorderedElementsAre(0, 1));
    ASSERT_NO_ERROR(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));

    auto acc2 = this->storage->Access(memgraph::storage::WRITE);
    auto target_vertex = acc2->FindVertex(vertex1.Gid(), memgraph::storage::View::NEW);
    auto remove_res = target_vertex->RemoveLabel(this->label1);
    ASSERT_TRUE(remove_res.has_value());
    auto add_res = target_vertex->AddLabel(this->label1);
    ASSERT_TRUE(add_res.has_value());
    ASSERT_NO_ERROR(acc2->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
}

TYPED_TEST(IndexTest, LabelPropertyIndexClearOldDataFromDisk) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::DiskStorage>)) {
    auto *disk_label_property_index =
        static_cast<memgraph::storage::DiskLabelPropertyIndex *>(this->storage->indices_.label_property_index_.get());

    {
      auto acc = this->CreateIndexAccessor();
      EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}).has_value());
      ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }
    auto acc1 = this->storage->Access(memgraph::storage::WRITE);
    auto vertex = this->CreateVertex(acc1.get());
    ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
    ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, PropertyValue(10)));
    ASSERT_NO_ERROR(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));

    auto *tx_db = disk_label_property_index->GetRocksDBStorage()->db_;
    ASSERT_EQ(disk_test_utils::GetRealNumberOfEntriesInRocksDB(tx_db), 1);

    auto acc2 = this->storage->Access(memgraph::storage::WRITE);
    auto vertex2 = acc2->FindVertex(vertex.Gid(), memgraph::storage::View::NEW).value();
    ASSERT_TRUE(vertex2.SetProperty(this->prop_val, memgraph::storage::PropertyValue(10)).has_value());
    ASSERT_TRUE(acc2->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());

    ASSERT_EQ(disk_test_utils::GetRealNumberOfEntriesInRocksDB(tx_db), 1);

    auto acc3 = this->storage->Access(memgraph::storage::WRITE);
    auto vertex3 = acc3->FindVertex(vertex.Gid(), memgraph::storage::View::NEW).value();
    ASSERT_TRUE(vertex3.SetProperty(this->prop_val, memgraph::storage::PropertyValue(15)).has_value());
    ASSERT_TRUE(acc3->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());

    ASSERT_EQ(disk_test_utils::GetRealNumberOfEntriesInRocksDB(tx_db), 1);
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgeTypeIndexCreate) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    {
      auto acc = this->storage->Access(memgraph::storage::WRITE);
      EXPECT_FALSE(acc->EdgeTypeIndexReady(this->edge_type_id1));
      EXPECT_EQ(acc->ListAllIndices().edge_type.size(), 0);
      EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id1), 0);
    }

    {
      auto acc = this->storage->Access(memgraph::storage::WRITE);
      for (int i = 0; i < 10; ++i) {
        auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
        auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
        this->CreateEdge(&vertex_from, &vertex_to, i % 2 ? this->edge_type_id1 : this->edge_type_id2, acc.get());
      }
      ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }

    {
      auto read_only_acc = this->storage->ReadOnlyAccess();
      EXPECT_EQ(read_only_acc->ApproximateEdgeCount(this->edge_type_id1), 0);
      EXPECT_FALSE(!read_only_acc->CreateIndex(this->edge_type_id1).has_value());
      ASSERT_NO_ERROR(read_only_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }

    {
      auto acc = this->storage->Access(memgraph::storage::WRITE);
      EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id1), 5);
      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::OLD), View::OLD),
                  UnorderedElementsAre(1, 3, 5, 7, 9));
      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::NEW), View::NEW),
                  UnorderedElementsAre(1, 3, 5, 7, 9));
    }

    {
      auto acc = this->storage->Access(memgraph::storage::WRITE);
      for (int i = 10; i < 20; ++i) {
        auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
        auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
        this->CreateEdge(&vertex_from, &vertex_to, i % 2 ? this->edge_type_id1 : this->edge_type_id2, acc.get());
      }

      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::OLD), View::OLD),
                  UnorderedElementsAre(1, 3, 5, 7, 9));
      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::NEW), View::NEW),
                  UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));

      acc->AdvanceCommand();

      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::OLD), View::NEW),
                  UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));
      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::NEW), View::NEW),
                  UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));

      EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id1), 10);
      acc->Abort();
      EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id1), 5);
    }

    {
      auto acc = this->storage->Access(memgraph::storage::WRITE);
      for (int i = 10; i < 20; ++i) {
        auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
        auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
        this->CreateEdge(&vertex_from, &vertex_to, i % 2 ? this->edge_type_id1 : this->edge_type_id2, acc.get());
      }

      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::OLD), View::OLD),
                  UnorderedElementsAre(1, 3, 5, 7, 9));
      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::NEW), View::NEW),
                  UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));

      acc->AdvanceCommand();

      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::OLD), View::NEW),
                  UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));
      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::NEW), View::NEW),
                  UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));

      ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
      EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id1), 10);
    }

    {
      auto acc = this->storage->Access(memgraph::storage::WRITE);
      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::OLD), View::OLD),
                  UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));
      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::NEW), View::NEW),
                  UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));

      acc->AdvanceCommand();

      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::OLD), View::NEW),
                  UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));
      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::NEW), View::NEW),
                  UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));

      ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }

    // Check that GC doesn't remove useful elements
    {
      // Double call to free memory: first run unlinks and marks for cleanup; second run deletes
      this->storage->FreeMemory({}, false);
      this->storage->FreeMemory({}, false);
      auto acc = this->storage->Access(memgraph::storage::WRITE);
      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::OLD), View::OLD),
                  UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));
      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::NEW), View::NEW),
                  UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));
    }
    {
      {
        auto acc = this->storage->Access(memgraph::storage::WRITE);
        for (auto vertex : acc->Vertices(View::OLD)) {
          auto edges = vertex.OutEdges(View::OLD)->edges;
          for (auto edge : edges) {
            int64_t id = edge.GetProperty(this->prop_id, View::OLD)->ValueInt();
            if (id % 3 == 0) {
              ASSERT_NO_ERROR(acc->DeleteEdge(&edge));
            }
          }
        }
        ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
      }
      this->storage->FreeMemory({}, false);
      this->storage->FreeMemory({}, false);
      auto acc = this->storage->Access(memgraph::storage::WRITE);
      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::OLD), View::OLD),
                  UnorderedElementsAre(1, 5, 7, 23, 25, 29));
    }
    {
      {
        auto acc = this->storage->Access(memgraph::storage::WRITE);
        for (auto vertex : acc->Vertices(View::OLD)) {
          auto edges = vertex.OutEdges(View::OLD)->edges;
          for (auto edge : edges) {
            int64_t id = edge.GetProperty(this->prop_id, View::OLD)->ValueInt();
            if (id % 5 == 0) {
              ASSERT_NO_ERROR(acc->DetachDelete({&vertex}, {}, true));
              break;
            }
          }
        }
        ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
      }
      this->storage->FreeMemory({}, false);
      this->storage->FreeMemory({}, false);
      auto acc = this->storage->Access(memgraph::storage::WRITE);
      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::OLD), View::OLD),
                  UnorderedElementsAre(1, 7, 23, 29));
    }
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgeTypeIndexDrop) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    {
      auto acc = this->storage->Access(memgraph::storage::WRITE);
      EXPECT_FALSE(acc->EdgeTypeIndexReady(this->edge_type_id1));
      EXPECT_EQ(acc->ListAllIndices().edge_type.size(), 0);
    }

    {
      auto acc = this->storage->Access(memgraph::storage::WRITE);
      for (int i = 0; i < 10; ++i) {
        auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
        auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
        this->CreateEdge(&vertex_from, &vertex_to, i % 2 ? this->edge_type_id1 : this->edge_type_id2, acc.get());
      }
      ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }

    {
      auto read_only_acc = this->storage->ReadOnlyAccess();
      EXPECT_FALSE(!read_only_acc->CreateIndex(this->edge_type_id1).has_value());
      ASSERT_NO_ERROR(read_only_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }

    {
      auto acc = this->storage->Access(memgraph::storage::WRITE);
      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::OLD), View::OLD),
                  UnorderedElementsAre(1, 3, 5, 7, 9));
      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::NEW), View::NEW),
                  UnorderedElementsAre(1, 3, 5, 7, 9));
      EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id1), 5);
    }

    {
      auto drop_acc = this->DropIndexAccessor();
      EXPECT_FALSE(!drop_acc->DropIndex(this->edge_type_id1).has_value());
      ASSERT_NO_ERROR(drop_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }
    {
      auto acc = this->storage->Access(memgraph::storage::WRITE);
      EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id1), 0);
      EXPECT_FALSE(acc->EdgeTypeIndexReady(this->edge_type_id1));
      EXPECT_EQ(acc->ListAllIndices().edge_type.size(), 0);
      EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id1), 0);
    }

    {
      auto acc = this->storage->Access(memgraph::storage::WRITE);
      for (int i = 10; i < 20; ++i) {
        auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
        auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
        this->CreateEdge(&vertex_from, &vertex_to, i % 2 ? this->edge_type_id1 : this->edge_type_id2, acc.get());
      }
      ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }

    {
      auto read_only_acc = this->storage->ReadOnlyAccess();
      EXPECT_FALSE(!read_only_acc->CreateIndex(this->edge_type_id1).has_value());
      ASSERT_NO_ERROR(read_only_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }
    {
      auto acc = this->storage->Access(memgraph::storage::WRITE);
      EXPECT_TRUE(acc->EdgeTypeIndexReady(this->edge_type_id1));
      EXPECT_THAT(acc->ListAllIndices().edge_type, UnorderedElementsAre(this->edge_type_id1));
    }

    {
      auto acc = this->storage->Access(memgraph::storage::WRITE);

      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::OLD), View::OLD),
                  UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));
      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::NEW), View::NEW),
                  UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));

      acc->AdvanceCommand();

      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::OLD), View::NEW),
                  UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));
      EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::NEW), View::NEW),
                  UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));
    }
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgeTypeIndexBasic) {
  // The following steps are performed and index correctness is validated after
  // each step:
  // 1. Create 10 edges numbered from 0 to 9.
  // 2. Add EdgeType1 to odd numbered, and EdgeType2 to even numbered edges.
  // 3. Delete even numbered edges.
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    {
      auto read_only_acc = this->storage->ReadOnlyAccess();
      EXPECT_FALSE(!read_only_acc->CreateIndex(this->edge_type_id1).has_value());
      ASSERT_NO_ERROR(read_only_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }
    {
      auto read_only_acc = this->storage->ReadOnlyAccess();
      EXPECT_FALSE(!read_only_acc->CreateIndex(this->edge_type_id2).has_value());
      ASSERT_NO_ERROR(read_only_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }

    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(acc->ListAllIndices().edge_type, UnorderedElementsAre(this->edge_type_id1, this->edge_type_id2));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::OLD), View::OLD), IsEmpty());
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, View::OLD), View::OLD), IsEmpty());
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::NEW), View::NEW), IsEmpty());
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, View::NEW), View::NEW), IsEmpty());

    for (int i = 0; i < 10; ++i) {
      auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
      auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
      this->CreateEdge(&vertex_from, &vertex_to, i % 2 ? this->edge_type_id1 : this->edge_type_id2, acc.get());
    }

    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::OLD), View::OLD), IsEmpty());
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, View::OLD), View::OLD), IsEmpty());
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, View::NEW), View::NEW),
                UnorderedElementsAre(0, 2, 4, 6, 8));

    acc->AdvanceCommand();
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::OLD), View::OLD),
                UnorderedElementsAre(1, 3, 5, 7, 9));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, View::OLD), View::OLD),
                UnorderedElementsAre(0, 2, 4, 6, 8));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, View::NEW), View::NEW),
                UnorderedElementsAre(0, 2, 4, 6, 8));

    for (auto vertex : acc->Vertices(View::OLD)) {
      auto edges = vertex.OutEdges(View::OLD)->edges;
      for (auto edge : edges) {
        int64_t id = edge.GetProperty(this->prop_id, View::OLD)->ValueInt();
        if (id % 2 == 0) {
          ASSERT_NO_ERROR(acc->DetachDelete({}, {&edge}, false));
        }
      }
    }

    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::OLD), View::OLD),
                UnorderedElementsAre(1, 3, 5, 7, 9));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, View::OLD), View::OLD),
                UnorderedElementsAre(0, 2, 4, 6, 8));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, View::NEW), View::NEW), IsEmpty());

    acc->AdvanceCommand();

    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::OLD), View::OLD),
                UnorderedElementsAre(1, 3, 5, 7, 9));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, View::OLD), View::OLD), IsEmpty());
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, View::NEW), View::NEW), IsEmpty());
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgeTypeIndexTransactionalIsolation) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    // Check that transactions only see entries they are supposed to see.
    {
      auto read_only_acc = this->storage->ReadOnlyAccess();
      EXPECT_FALSE(!read_only_acc->CreateIndex(this->edge_type_id1).has_value());
      ASSERT_NO_ERROR(read_only_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }
    {
      auto read_only_acc = this->storage->ReadOnlyAccess();
      EXPECT_FALSE(!read_only_acc->CreateIndex(this->edge_type_id2).has_value());
      ASSERT_NO_ERROR(read_only_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }

    auto acc_before = this->storage->Access(memgraph::storage::WRITE);
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    auto acc_after = this->storage->Access(memgraph::storage::WRITE);

    for (int i = 0; i < 5; ++i) {
      auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
      auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
      this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id1, acc.get());
    }

    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::NEW), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4));

    EXPECT_THAT(this->GetIds(acc_before->Edges(this->edge_type_id1, View::NEW), View::NEW), IsEmpty());

    EXPECT_THAT(this->GetIds(acc_after->Edges(this->edge_type_id1, View::NEW), View::NEW), IsEmpty());

    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));

    auto acc_after_commit = this->storage->Access(memgraph::storage::WRITE);

    EXPECT_THAT(this->GetIds(acc_before->Edges(this->edge_type_id1, View::NEW), View::NEW), IsEmpty());

    EXPECT_THAT(this->GetIds(acc_after->Edges(this->edge_type_id1, View::NEW), View::NEW), IsEmpty());

    EXPECT_THAT(this->GetIds(acc_after_commit->Edges(this->edge_type_id1, View::NEW), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4));
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgeTypeIndexCountEstimate) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    {
      auto read_only_acc = this->storage->ReadOnlyAccess();
      EXPECT_FALSE(!read_only_acc->CreateIndex(this->edge_type_id1).has_value());
      ASSERT_NO_ERROR(read_only_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }
    {
      auto read_only_acc = this->storage->ReadOnlyAccess();
      EXPECT_FALSE(!read_only_acc->CreateIndex(this->edge_type_id2).has_value());
      ASSERT_NO_ERROR(read_only_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }

    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 0; i < 20; ++i) {
      auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
      auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
      this->CreateEdge(&vertex_from, &vertex_to, i % 3 ? this->edge_type_id1 : this->edge_type_id2, acc.get());
    }

    EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id1), 13);
    EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id2), 7);
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgeTypeIndexRepeatingEdgeTypesBetweenSameVertices) {
  if constexpr ((std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    {
      auto read_only_acc = this->storage->ReadOnlyAccess();
      EXPECT_FALSE(!read_only_acc->CreateIndex(this->edge_type_id1).has_value());
      ASSERT_NO_ERROR(read_only_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }

    auto acc = this->storage->Access(memgraph::storage::WRITE);
    auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
    auto vertex_to = this->CreateVertexWithoutProperties(acc.get());

    for (int i = 0; i < 5; ++i) {
      this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id1, acc.get());
    }

    EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id1), 5);

    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, View::NEW), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4));
  }
}

TYPED_TEST(IndexTest, EdgeTypePropertyIndexAppliesTheValuePredicate) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->edge_type_id1, this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  // Only "gamma" holds "mm", so the id it is given is the one the scan must come back with.
  int64_t gamma_id = -1;
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (auto const *word : {"alpha", "beta", "gamma"}) {
      auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
      auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
      auto edge_acc = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id1, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(word)));
      if (std::string_view{word} == "gamma") {
        gamma_id = edge_acc.GetProperty(this->prop_id, View::NEW)->ValueInt();
      }
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // The band a CONTAINS scan seeks: every string. The predicate is what narrows it.
  auto range = memgraph::storage::PropertyValueRange::Bounded(
      memgraph::utils::MakeBoundInclusive(memgraph::storage::PropertyValue("")),
      memgraph::storage::UpperBoundForType(memgraph::storage::PropertyValueType::String));
  range.SetValuePredicate(std::make_shared<memgraph::storage::PropertyValueRange::ValuePredicateFn const>(
      [](memgraph::storage::PropertyValue const &value) {
        return value.IsString() && value.ValueString().contains("mm");
      }));

  auto acc = this->storage->Access(memgraph::storage::READ);
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, range, View::OLD), View::OLD),
              UnorderedElementsAre(gamma_id));
}

TYPED_TEST(IndexTest, EdgeTypePropertyIndexScansNothingForAnEmptyRange) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->edge_type_id1, this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
    auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
    auto edge_acc = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id1, acc.get());
    ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(1)));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::READ);
  EXPECT_THAT(
      this->GetIds(
          acc->Edges(
              this->edge_type_id1, this->edge_prop_id1, memgraph::storage::PropertyValueRange::Empty(), View::OLD),
          View::OLD),
      IsEmpty());
}

TYPED_TEST(IndexTest, EdgePropertyIndexScansNothingForAnEmptyRange) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalEdgeIndex(this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
    auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
    auto edge_acc = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id1, acc.get());
    ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(1)));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::READ);
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, memgraph::storage::PropertyValueRange::Empty(), View::OLD),
                           View::OLD),
              IsEmpty());
}

TYPED_TEST(IndexTest, EdgePropertyIndexAppliesTheValuePredicate) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalEdgeIndex(this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  // Only "gamma" holds "mm", so the id it is given is the one the scan must come back with.
  int64_t gamma_id = -1;
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (auto const *word : {"alpha", "beta", "gamma"}) {
      auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
      auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
      auto edge_acc = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id1, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(word)));
      if (std::string_view{word} == "gamma") {
        gamma_id = edge_acc.GetProperty(this->prop_id, View::NEW)->ValueInt();
      }
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto range = memgraph::storage::PropertyValueRange::Bounded(
      memgraph::utils::MakeBoundInclusive(memgraph::storage::PropertyValue("")),
      memgraph::storage::UpperBoundForType(memgraph::storage::PropertyValueType::String));
  range.SetValuePredicate(std::make_shared<memgraph::storage::PropertyValueRange::ValuePredicateFn const>(
      [](memgraph::storage::PropertyValue const &value) {
        return value.IsString() && value.ValueString().contains("mm");
      }));

  auto acc = this->storage->Access(memgraph::storage::READ);
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, range, View::OLD), View::OLD),
              UnorderedElementsAre(gamma_id));
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgeTypePropertyIndexCreate) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->EdgeTypePropertyIndexReady(this->edge_type_id1, this->edge_prop_id1));
    EXPECT_EQ(acc->ListAllIndices().edge_type_property.size(), 0);
    EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id1, this->edge_prop_id1), 0);
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 0; i < 10; ++i) {
      auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
      auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
      auto edge_acc =
          this->CreateEdge(&vertex_from, &vertex_to, i % 2 ? this->edge_type_id1 : this->edge_type_id2, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(i)));
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id1, this->edge_prop_id1), 0);
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->edge_type_id1, this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id1, this->edge_prop_id1), 5);
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::OLD), View::OLD),
                UnorderedElementsAre(1, 3, 5, 7, 9));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 10; i < 20; ++i) {
      auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
      auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
      auto edge_acc =
          this->CreateEdge(&vertex_from, &vertex_to, i % 2 ? this->edge_type_id1 : this->edge_type_id2, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(i)));
    }

    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::OLD), View::OLD),
                UnorderedElementsAre(1, 3, 5, 7, 9));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));

    acc->AdvanceCommand();

    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::OLD), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));

    EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id1, this->edge_prop_id1), 10);
    acc->Abort();
    EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id1, this->edge_prop_id1), 5);
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 10; i < 20; ++i) {
      auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
      auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
      auto edge_acc =
          this->CreateEdge(&vertex_from, &vertex_to, i % 2 ? this->edge_type_id1 : this->edge_type_id2, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(i)));
    }

    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::OLD), View::OLD),
                UnorderedElementsAre(1, 3, 5, 7, 9));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));

    acc->AdvanceCommand();

    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::OLD), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));

    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id1, this->edge_prop_id1), 10);
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::OLD), View::OLD),
                UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));

    acc->AdvanceCommand();

    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::OLD), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));

    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Check that GC doesn't remove useful elements
  {
    // Double call to free memory: first run unlinks and marks for cleanup; second run deletes
    this->storage->FreeMemory({}, false);
    this->storage->FreeMemory({}, false);
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::OLD), View::OLD),
                UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 21, 23, 25, 27, 29));
  }
  {
    {
      auto acc = this->storage->Access(memgraph::storage::WRITE);
      for (auto vertex : acc->Vertices(View::OLD)) {
        auto edges = vertex.OutEdges(View::OLD)->edges;
        for (auto edge : edges) {
          int64_t id = edge.GetProperty(this->prop_id, View::OLD)->ValueInt();
          if (id % 3 == 0) {
            ASSERT_NO_ERROR(acc->DeleteEdge(&edge));
          }
        }
      }
      ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }
    this->storage->FreeMemory({}, false);
    this->storage->FreeMemory({}, false);
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::OLD), View::OLD),
                UnorderedElementsAre(1, 5, 7, 23, 25, 29));
  }
  {
    {
      auto acc = this->storage->Access(memgraph::storage::WRITE);
      for (auto vertex : acc->Vertices(View::OLD)) {
        auto edges = vertex.OutEdges(View::OLD)->edges;
        for (auto edge : edges) {
          int64_t id = edge.GetProperty(this->prop_id, View::OLD)->ValueInt();
          if (id % 5 == 0) {
            ASSERT_NO_ERROR(acc->DetachDelete({&vertex}, {}, true));
            break;
          }
        }
      }
      ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }
    this->storage->FreeMemory({}, false);
    this->storage->FreeMemory({}, false);
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::OLD), View::OLD),
                UnorderedElementsAre(1, 7, 23, 29));
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgeTypePropertyIndexDrop) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->EdgeTypePropertyIndexReady(this->edge_type_id1, this->edge_prop_id1));
    EXPECT_EQ(acc->ListAllIndices().edge_type_property.size(), 0);
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 0; i < 10; ++i) {
      auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
      auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
      auto edge_acc =
          this->CreateEdge(&vertex_from, &vertex_to, i % 2 ? this->edge_type_id1 : this->edge_type_id2, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(i)));
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->edge_type_id1, this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::OLD), View::OLD),
                UnorderedElementsAre(1, 3, 5, 7, 9));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9));
  }

  {
    auto acc = this->DropIndexAccessor();
    EXPECT_FALSE(!acc->DropIndex(this->edge_type_id1, this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->EdgeTypePropertyIndexReady(this->edge_type_id1, this->edge_prop_id1));
    EXPECT_EQ(acc->ListAllIndices().edge_type_property.size(), 0);
  }

  {
    auto acc = this->DropIndexAccessor();
    EXPECT_TRUE(!acc->DropIndex(this->edge_type_id1, this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->EdgeTypePropertyIndexReady(this->edge_type_id1, this->edge_prop_id1));
    EXPECT_EQ(acc->ListAllIndices().edge_type_property.size(), 0);
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 10; i < 20; ++i) {
      auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
      auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
      auto edge_acc =
          this->CreateEdge(&vertex_from, &vertex_to, i % 2 ? this->edge_type_id1 : this->edge_type_id2, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(i)));
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->edge_type_id1, this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_TRUE(acc->EdgeTypePropertyIndexReady(this->edge_type_id1, this->edge_prop_id1));
    EXPECT_THAT(acc->ListAllIndices().edge_type_property,
                UnorderedElementsAre(std::make_pair(this->edge_type_id1, this->edge_prop_id1)));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);

    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::OLD), View::OLD),
                UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));

    acc->AdvanceCommand();

    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::OLD), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(1, 3, 5, 7, 9, 11, 13, 15, 17, 19));
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgeTypePropertyIndexBasic) {
  // The following steps are performed and index correctness is validated after
  // each step:
  // 1. Create 10 edges numbered from 0 to 9.
  // 2. Add EdgeType1 to odd numbered, and EdgeType2 to even numbered edges.
  // 3. Delete even numbered edges.
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->edge_type_id1, this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->edge_type_id2, this->edge_prop_id2).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  EXPECT_THAT(acc->ListAllIndices().edge_type_property,
              UnorderedElementsAre(std::make_pair(this->edge_type_id1, this->edge_prop_id1),
                                   std::make_pair(this->edge_type_id2, this->edge_prop_id2)));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::OLD), View::OLD), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, this->edge_prop_id2, View::OLD), View::OLD), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, this->edge_prop_id2, View::NEW), View::NEW), IsEmpty());

  for (int i = 0; i < 10; ++i) {
    auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
    auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
    if (i % 2) {
      auto edge_acc = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id1, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(i)));
    } else {
      auto edge_acc = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id2, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id2, memgraph::storage::PropertyValue(i)));
    }
  }

  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::OLD), View::OLD), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, this->edge_prop_id2, View::OLD), View::OLD), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
              UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, this->edge_prop_id2, View::NEW), View::NEW),
              UnorderedElementsAre(0, 2, 4, 6, 8));

  acc->AdvanceCommand();
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::OLD), View::OLD),
              UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, this->edge_prop_id2, View::OLD), View::OLD),
              UnorderedElementsAre(0, 2, 4, 6, 8));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
              UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, this->edge_prop_id2, View::NEW), View::NEW),
              UnorderedElementsAre(0, 2, 4, 6, 8));

  for (auto vertex : acc->Vertices(View::OLD)) {
    auto edges = vertex.OutEdges(View::OLD)->edges;
    for (auto edge : edges) {
      int64_t id = edge.GetProperty(this->prop_id, View::OLD)->ValueInt();
      if (id % 2 == 0) {
        ASSERT_NO_ERROR(acc->DetachDelete({}, {&edge}, false));
      }
    }
  }

  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::OLD), View::OLD),
              UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, this->edge_prop_id2, View::OLD), View::OLD),
              UnorderedElementsAre(0, 2, 4, 6, 8));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
              UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, this->edge_prop_id2, View::NEW), View::NEW), IsEmpty());

  acc->AdvanceCommand();

  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::OLD), View::OLD),
              UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, this->edge_prop_id2, View::OLD), View::OLD), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
              UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id2, this->edge_prop_id2, View::NEW), View::NEW), IsEmpty());
}

// A bounded scan returns exactly the entries inside the requested range, with the
// boundary entries included or excluded per the bound.
// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgeTypePropertyIndexBoundedScan) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->edge_type_id1, this->prop_id).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  for (int i = 0; i < 20; ++i) {
    auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
    auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
    auto edge = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id1, acc.get());
    ASSERT_NO_ERROR(edge.SetProperty(this->prop_id, memgraph::storage::PropertyValue(i)));
  }
  acc->AdvanceCommand();

  // Equality: only the exact value.
  EXPECT_THAT(
      this->GetIds(acc->Edges(this->edge_type_id1, this->prop_id, memgraph::storage::PropertyValue(12), View::OLD)),
      UnorderedElementsAre(12));

  // Inclusive bounds keep the boundary entries 5 and 10.
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1,
                                      this->prop_id,
                                      memgraph::storage::PropertyValueRange::Bounded(
                                          memgraph::utils::MakeBoundInclusive(memgraph::storage::PropertyValue(5)),
                                          memgraph::utils::MakeBoundInclusive(memgraph::storage::PropertyValue(10))),
                                      View::OLD)),
              UnorderedElementsAre(5, 6, 7, 8, 9, 10));

  // Exclusive bounds drop the boundary entries 5 and 10.
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1,
                                      this->prop_id,
                                      memgraph::storage::PropertyValueRange::Bounded(
                                          memgraph::utils::MakeBoundExclusive(memgraph::storage::PropertyValue(5)),
                                          memgraph::utils::MakeBoundExclusive(memgraph::storage::PropertyValue(10))),
                                      View::OLD)),
              UnorderedElementsAre(6, 7, 8, 9));

  // Lower bound only.
  EXPECT_THAT(this->GetIds(acc->Edges(
                  this->edge_type_id1,
                  this->prop_id,
                  memgraph::storage::PropertyValueRange::Bounded(
                      memgraph::utils::MakeBoundInclusive(memgraph::storage::PropertyValue(17)), std::nullopt),
                  View::OLD)),
              UnorderedElementsAre(17, 18, 19));

  // Upper bound only.
  EXPECT_THAT(this->GetIds(acc->Edges(
                  this->edge_type_id1,
                  this->prop_id,
                  memgraph::storage::PropertyValueRange::Bounded(
                      std::nullopt, memgraph::utils::MakeBoundExclusive(memgraph::storage::PropertyValue(3))),
                  View::OLD)),
              UnorderedElementsAre(0, 1, 2));
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgeTypePropertyIndexTransactionalIsolation) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  // Check that transactions only see entries they are supposed to see.
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->edge_type_id1, this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->edge_type_id2, this->edge_prop_id2).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc_before = this->storage->Access(memgraph::storage::WRITE);
  auto acc = this->storage->Access(memgraph::storage::WRITE);
  auto acc_after = this->storage->Access(memgraph::storage::WRITE);

  for (int i = 0; i < 5; ++i) {
    auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
    auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
    auto edge_acc = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id1, acc.get());
    ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(i)));
  }

  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
              UnorderedElementsAre(0, 1, 2, 3, 4));

  EXPECT_THAT(this->GetIds(acc_before->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
              IsEmpty());

  EXPECT_THAT(this->GetIds(acc_after->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
              IsEmpty());

  ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));

  auto acc_after_commit = this->storage->Access(memgraph::storage::WRITE);

  EXPECT_THAT(this->GetIds(acc_before->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
              IsEmpty());

  EXPECT_THAT(this->GetIds(acc_after->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
              IsEmpty());

  EXPECT_THAT(this->GetIds(acc_after_commit->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
              UnorderedElementsAre(0, 1, 2, 3, 4));
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgeTypePropertyIndexCountEstimate) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->edge_type_id1, this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->edge_type_id2, this->edge_prop_id2).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  for (int i = 0; i < 20; ++i) {
    auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
    auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
    if (i % 3) {
      auto edge_acc = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id1, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(i)));
    } else {
      auto edge_acc = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id2, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id2, memgraph::storage::PropertyValue(i)));
    }
  }

  EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id1, this->edge_prop_id1), 13);
  EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id2, this->edge_prop_id2), 7);
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgeTypePropertyIndexRepeatingEdgeTypesBetweenSameVertices) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->edge_type_id1, this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
  auto vertex_to = this->CreateVertexWithoutProperties(acc.get());

  for (int i = 0; i < 5; ++i) {
    auto edge_acc = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id1, acc.get());
    ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(i)));
  }

  EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_type_id1, this->edge_prop_id1), 5);

  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
              UnorderedElementsAre(0, 1, 2, 3, 4));

  auto edges = acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW);
  for (auto edge : edges) {
    auto prop_val = edge.GetProperty(this->prop_id, View::NEW)->ValueInt();
    ASSERT_NO_ERROR(edge.SetProperty(this->prop_id, memgraph::storage::PropertyValue(prop_val + 1)));
  }

  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
              UnorderedElementsAre(1, 2, 3, 4, 5));
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgePropertyIndexCreate) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->EdgePropertyIndexReady(this->edge_prop_id1));
    EXPECT_EQ(acc->ListAllIndices().edge_type_property.size(), 0);
    EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_prop_id1), 0);
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 0; i < 10; ++i) {
      auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
      auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
      auto edge_acc =
          this->CreateEdge(&vertex_from, &vertex_to, i % 2 ? this->edge_type_id1 : this->edge_type_id2, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(i)));
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_prop_id1), 0);
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalEdgeIndex(this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_prop_id1), 10);
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::OLD), View::OLD),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 10; i < 20; ++i) {
      auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
      auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
      auto edge_acc =
          this->CreateEdge(&vertex_from, &vertex_to, i % 2 ? this->edge_type_id1 : this->edge_type_id2, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(i)));
    }

    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::OLD), View::OLD),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19));

    acc->AdvanceCommand();

    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::OLD), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19));

    EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_prop_id1), 20);
    acc->Abort();
    EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_prop_id1), 10);
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 10; i < 20; ++i) {
      auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
      auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
      auto edge_acc =
          this->CreateEdge(&vertex_from, &vertex_to, i % 2 ? this->edge_type_id1 : this->edge_type_id2, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(i)));
    }

    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::OLD), View::OLD),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29));

    acc->AdvanceCommand();

    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::OLD), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29));

    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_prop_id1), 20);
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::OLD), View::OLD),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29));

    acc->AdvanceCommand();

    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::OLD), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29));

    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Check that GC doesn't remove useful elements
  {
    // Double call to free memory: first run unlinks and marks for cleanup; second run deletes
    this->storage->FreeMemory({}, false);
    this->storage->FreeMemory({}, false);
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::OLD), View::OLD),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29));
  }
  {
    {
      auto acc = this->storage->Access(memgraph::storage::WRITE);
      for (auto vertex : acc->Vertices(View::OLD)) {
        auto edges = vertex.OutEdges(View::OLD)->edges;
        for (auto edge : edges) {
          int64_t id = edge.GetProperty(this->prop_id, View::OLD)->ValueInt();
          if (id % 3 == 0) {
            ASSERT_NO_ERROR(acc->DeleteEdge(&edge));
          }
        }
      }
      ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }
    this->storage->FreeMemory({}, false);
    this->storage->FreeMemory({}, false);
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::OLD), View::OLD),
                UnorderedElementsAre(1, 2, 4, 5, 7, 8, 20, 22, 23, 25, 26, 28, 29));
  }
  {
    {
      auto acc = this->storage->Access(memgraph::storage::WRITE);
      for (auto vertex : acc->Vertices(View::OLD)) {
        auto edges = vertex.OutEdges(View::OLD)->edges;
        for (auto edge : edges) {
          int64_t id = edge.GetProperty(this->prop_id, View::OLD)->ValueInt();
          if (id % 5 == 0) {
            ASSERT_NO_ERROR(acc->DetachDelete({&vertex}, {}, true));
            break;
          }
        }
      }
      ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    }
    this->storage->FreeMemory({}, false);
    this->storage->FreeMemory({}, false);
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::OLD), View::OLD),
                UnorderedElementsAre(1, 2, 4, 7, 8, 22, 23, 26, 28, 29));
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgePropertyIndexDrop) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->EdgePropertyIndexReady(this->edge_prop_id1));
    EXPECT_EQ(acc->ListAllIndices().edge_property.size(), 0);
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 0; i < 10; ++i) {
      auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
      auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
      auto edge_acc =
          this->CreateEdge(&vertex_from, &vertex_to, i % 2 ? this->edge_type_id1 : this->edge_type_id2, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(i)));
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalEdgeIndex(this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::OLD), View::OLD),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
  }

  {
    auto acc = this->DropIndexAccessor();
    EXPECT_FALSE(!acc->DropGlobalEdgeIndex(this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->EdgePropertyIndexReady(this->edge_prop_id1));
    EXPECT_EQ(acc->ListAllIndices().edge_property.size(), 0);
  }

  {
    auto acc = this->DropIndexAccessor();
    EXPECT_TRUE(!acc->DropGlobalEdgeIndex(this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->EdgePropertyIndexReady(this->edge_prop_id1));
    EXPECT_EQ(acc->ListAllIndices().edge_property.size(), 0);
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 10; i < 20; ++i) {
      auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
      auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
      auto edge_acc =
          this->CreateEdge(&vertex_from, &vertex_to, i % 2 ? this->edge_type_id1 : this->edge_type_id2, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(i)));
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalEdgeIndex(this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_TRUE(acc->EdgePropertyIndexReady(this->edge_prop_id1));
    EXPECT_THAT(acc->ListAllIndices().edge_property, UnorderedElementsAre(this->edge_prop_id1));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);

    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::OLD), View::OLD),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19));

    acc->AdvanceCommand();

    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::OLD), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19));
    EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::NEW), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19));
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgePropertyIndexBasic) {
  // The following steps are performed and index correctness is validated after
  // each step:
  // 1. Create 10 edges numbered from 0 to 9.
  // 2. Add EdgeType1 to odd numbered, and EdgeType2 to even numbered edges.
  // 3. Delete even numbered edges.
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalEdgeIndex(this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalEdgeIndex(this->edge_prop_id2).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  EXPECT_THAT(acc->ListAllIndices().edge_property, UnorderedElementsAre(this->edge_prop_id1, this->edge_prop_id2));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::OLD), View::OLD), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id2, View::OLD), View::OLD), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::NEW), View::NEW), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id2, View::NEW), View::NEW), IsEmpty());

  for (int i = 0; i < 10; ++i) {
    auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
    auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
    if (i % 2) {
      auto edge_acc = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id1, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(i)));
    } else {
      auto edge_acc = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id2, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id2, memgraph::storage::PropertyValue(i)));
    }
  }

  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::OLD), View::OLD), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id2, View::OLD), View::OLD), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::NEW), View::NEW), UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id2, View::NEW), View::NEW), UnorderedElementsAre(0, 2, 4, 6, 8));

  acc->AdvanceCommand();
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::OLD), View::OLD), UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id2, View::OLD), View::OLD), UnorderedElementsAre(0, 2, 4, 6, 8));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::NEW), View::NEW), UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id2, View::NEW), View::NEW), UnorderedElementsAre(0, 2, 4, 6, 8));

  for (auto vertex : acc->Vertices(View::OLD)) {
    auto edges = vertex.OutEdges(View::OLD)->edges;
    for (auto edge : edges) {
      int64_t id = edge.GetProperty(this->prop_id, View::OLD)->ValueInt();
      if (id % 2 == 0) {
        ASSERT_NO_ERROR(acc->DetachDelete({}, {&edge}, false));
      }
    }
  }

  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::OLD), View::OLD), UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id2, View::OLD), View::OLD), UnorderedElementsAre(0, 2, 4, 6, 8));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::NEW), View::NEW), UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id2, View::NEW), View::NEW), IsEmpty());

  acc->AdvanceCommand();

  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::OLD), View::OLD), UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id2, View::OLD), View::OLD), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::NEW), View::NEW), UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id2, View::NEW), View::NEW), IsEmpty());
}

// A bounded scan returns exactly the entries inside the requested range, with the
// boundary entries included or excluded per the bound.
// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgePropertyIndexBoundedScan) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalEdgeIndex(this->prop_id).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  for (int i = 0; i < 20; ++i) {
    auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
    auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
    auto edge = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id1, acc.get());
    ASSERT_NO_ERROR(edge.SetProperty(this->prop_id, memgraph::storage::PropertyValue(i)));
  }
  acc->AdvanceCommand();

  // Equality: only the exact value.
  EXPECT_THAT(this->GetIds(acc->Edges(this->prop_id, memgraph::storage::PropertyValue(12), View::OLD)),
              UnorderedElementsAre(12));

  // Inclusive bounds keep the boundary entries 5 and 10.
  EXPECT_THAT(this->GetIds(acc->Edges(this->prop_id,
                                      memgraph::storage::PropertyValueRange::Bounded(
                                          memgraph::utils::MakeBoundInclusive(memgraph::storage::PropertyValue(5)),
                                          memgraph::utils::MakeBoundInclusive(memgraph::storage::PropertyValue(10))),
                                      View::OLD)),
              UnorderedElementsAre(5, 6, 7, 8, 9, 10));

  // Exclusive bounds drop the boundary entries 5 and 10.
  EXPECT_THAT(this->GetIds(acc->Edges(this->prop_id,
                                      memgraph::storage::PropertyValueRange::Bounded(
                                          memgraph::utils::MakeBoundExclusive(memgraph::storage::PropertyValue(5)),
                                          memgraph::utils::MakeBoundExclusive(memgraph::storage::PropertyValue(10))),
                                      View::OLD)),
              UnorderedElementsAre(6, 7, 8, 9));

  // Lower bound only.
  EXPECT_THAT(this->GetIds(acc->Edges(
                  this->prop_id,
                  memgraph::storage::PropertyValueRange::Bounded(
                      memgraph::utils::MakeBoundInclusive(memgraph::storage::PropertyValue(17)), std::nullopt),
                  View::OLD)),
              UnorderedElementsAre(17, 18, 19));

  // Upper bound only.
  EXPECT_THAT(this->GetIds(acc->Edges(
                  this->prop_id,
                  memgraph::storage::PropertyValueRange::Bounded(
                      std::nullopt, memgraph::utils::MakeBoundExclusive(memgraph::storage::PropertyValue(3))),
                  View::OLD)),
              UnorderedElementsAre(0, 1, 2));
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgePropertyIndexTransactionalIsolation) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  // Check that transactions only see entries they are supposed to see.
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalEdgeIndex(this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalEdgeIndex(this->edge_prop_id2).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc_before = this->storage->Access(memgraph::storage::WRITE);
  auto acc = this->storage->Access(memgraph::storage::WRITE);
  auto acc_after = this->storage->Access(memgraph::storage::WRITE);

  for (int i = 0; i < 5; ++i) {
    auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
    auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
    auto edge_acc = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id1, acc.get());
    ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(i)));
  }

  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::NEW), View::NEW), UnorderedElementsAre(0, 1, 2, 3, 4));

  EXPECT_THAT(this->GetIds(acc_before->Edges(this->edge_prop_id1, View::NEW), View::NEW), IsEmpty());

  EXPECT_THAT(this->GetIds(acc_after->Edges(this->edge_prop_id1, View::NEW), View::NEW), IsEmpty());

  ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));

  auto acc_after_commit = this->storage->Access(memgraph::storage::WRITE);

  EXPECT_THAT(this->GetIds(acc_before->Edges(this->edge_prop_id1, View::NEW), View::NEW), IsEmpty());

  EXPECT_THAT(this->GetIds(acc_after->Edges(this->edge_prop_id1, View::NEW), View::NEW), IsEmpty());

  EXPECT_THAT(this->GetIds(acc_after_commit->Edges(this->edge_prop_id1, View::NEW), View::NEW),
              UnorderedElementsAre(0, 1, 2, 3, 4));
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgePropertyIndexCountEstimate) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalEdgeIndex(this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalEdgeIndex(this->edge_prop_id2).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  for (int i = 0; i < 20; ++i) {
    auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
    auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
    if (i % 3) {
      auto edge_acc = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id1, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(i)));
    } else {
      auto edge_acc = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id2, acc.get());
      ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id2, memgraph::storage::PropertyValue(i)));
    }
  }

  EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_prop_id1), 13);
  EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_prop_id2), 7);
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgePropertyIndexRepeatingEdgeTypesBetweenSameVertices) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalEdgeIndex(this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
  auto vertex_to = this->CreateVertexWithoutProperties(acc.get());

  for (int i = 0; i < 5; ++i) {
    auto edge_acc = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id1, acc.get());
    ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(i)));
  }

  EXPECT_EQ(acc->ApproximateEdgeCount(this->edge_prop_id1), 5);

  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::NEW), View::NEW), UnorderedElementsAre(0, 1, 2, 3, 4));

  auto edges = acc->Edges(this->edge_prop_id1, View::NEW);
  for (auto edge : edges) {
    auto prop_val = edge.GetProperty(this->prop_id, View::NEW)->ValueInt();
    ASSERT_NO_ERROR(edge.SetProperty(this->prop_id, memgraph::storage::PropertyValue(prop_val + 1)));
  }

  EXPECT_THAT(this->GetIds(acc->Edges(this->edge_prop_id1, View::NEW), View::NEW), UnorderedElementsAre(1, 2, 3, 4, 5));
}

TYPED_TEST(IndexTest, CanIterateNestedLabelPropertyIndex) {
  if constexpr (std::is_same_v<TypeParam, memgraph::storage::DiskStorage>) {
    GTEST_SKIP() << "Nested indices currently not supported on disk";
  }

  auto const make_map = [](PropertyId key, PropertyValue value) {
    return PropertyValue{PropertyValue::map_t{{key, std::move(value)}}};
  };

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_a, this->prop_b, this->prop_c}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 0; i < 20; ++i) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(i % 3 < 2 ? this->label1 : this->label2));

      // INDEX: 0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19
      // LABEL: 1 1 2 1 1 2 1 1 2 1  1  2  1  1  2  1  1  2  1  1
      // c=int: 0 0 0 1 0 0 0 0 1 0  0  0  0  1  0  0  0  0  1  0

      if (i % 5 == 0) {
        // no `a` property
      } else if (i % 5 == 1) {
        // has an `a` property, but it is not a map, but a string
        ASSERT_NO_ERROR(vertex.SetProperty(this->prop_a, PropertyValue(std::to_string(i))));
      } else if (i % 5 == 2) {
        // has `a.b`, where b is not a map, but a string
        ASSERT_NO_ERROR(vertex.SetProperty(this->prop_a, make_map(this->prop_b, PropertyValue(std::to_string(i)))));
      } else if (i % 5 == 3) {
        // has `a.b.c`, where c is an integer
        ASSERT_NO_ERROR(
            vertex.SetProperty(this->prop_a, make_map(this->prop_b, make_map(this->prop_c, PropertyValue(i)))));
      } else if (i % 5 == 4) {
        // has `a.b.c`, where c is a boolean `true`
        ASSERT_NO_ERROR(
            vertex.SetProperty(this->prop_a, make_map(this->prop_b, make_map(this->prop_c, PropertyValue(true)))));
      }
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1,
                                         std::array{PropertyPath{this->prop_a, this->prop_b, this->prop_c}},
                                         std::array{pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(0)),
                                                               memgraph::utils::MakeBoundInclusive(PropertyValue(20)))},
                                         View::NEW),
                           View::NEW),
              UnorderedElementsAre(3, 13, 18));

  // TODO(colinbarry): Temporarily remove this portion of the test from ASAN
  // tests because it is (correctly) flagged as causing a leak. This is because
  // of an issue where if a Delta contains any map-type `PropertyValue`, the
  // storage for the inner part of the map is not deallocated.
#if __has_feature(address_sanitizer)
  GTEST_SKIP() << "Skipping portion of index test due to delta leak bug";
#endif

  // Remove a.b.c from vertex 13 and set a.b.c to 15 on vertex 15
  for (auto vertex : acc->Vertices(View::OLD)) {
    int64_t id = vertex.GetProperty(this->prop_id, View::OLD)->ValueInt();
    if (id == 13) {
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_a, PropertyValue{}));
    } else if (id == 15) {
      ASSERT_NO_ERROR(
          vertex.SetProperty(this->prop_a, make_map(this->prop_b, make_map(this->prop_c, PropertyValue(15)))));
    }
  }

  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1,
                                         std::array{PropertyPath{this->prop_a, this->prop_b, this->prop_c}},
                                         std::array{pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(0)),
                                                               memgraph::utils::MakeBoundInclusive(PropertyValue(20)))},
                                         View::OLD),
                           View::OLD),
              UnorderedElementsAre(3, 13, 18));

  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1,
                                         std::array{PropertyPath{this->prop_a, this->prop_b, this->prop_c}},
                                         std::array{pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(0)),
                                                               memgraph::utils::MakeBoundInclusive(PropertyValue(20)))},
                                         View::NEW),
                           View::NEW),
              UnorderedElementsAre(3, 15, 18));

  acc->AdvanceCommand();

  EXPECT_THAT(this->GetIds(acc->Vertices(this->label1,
                                         std::array{PropertyPath{this->prop_a, this->prop_b, this->prop_c}},
                                         std::array{pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(0)),
                                                               memgraph::utils::MakeBoundInclusive(PropertyValue(20)))},
                                         View::OLD),
                           View::OLD),
              UnorderedElementsAre(3, 15, 18));
}

TYPED_TEST(IndexTest, CompositeIndicesReadOutOfOrderProperties) {
  if constexpr (std::is_same_v<TypeParam, memgraph::storage::DiskStorage>) {
    GTEST_SKIP() << "Composite indices currently not supported on disk";
  }

  // TODO(colinbarry): Temporarily remove this portion of the test from ASAN
  // tests because it is (correctly) flagged as causing a leak. This is because
  // of an issue where if a Delta contains any map-type `PropertyValue`, the
  // storage for the inner part of the map is not deallocated.
#if __has_feature(address_sanitizer)
  GTEST_SKIP() << "Skipping portion of index test due to delta leak bug";
#endif

  {
    auto acc = this->CreateIndexAccessor();
    // Note the index properties are not based on monotonic `PropertyId`. They
    // will need to be permuted when writing and reading from the property store.
    EXPECT_FALSE(!acc->CreateIndex(this->label1,
                                   {PropertyPath{this->prop_b}, PropertyPath{this->prop_a}, PropertyPath{this->prop_c}})
                      .has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  {
    for (int i = 0; i < 10; ++i) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_a, PropertyValue(i)));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_b, PropertyValue(i + 10)));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_c, PropertyValue(i + 20)));
    }
  }

  auto const get_ids = [&](View view) {
    return this->GetIds(
        acc->Vertices(this->label1,
                      std::array{PropertyPath{this->prop_b}, PropertyPath{this->prop_a}, PropertyPath{this->prop_c}},
                      std::array{pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(10)),
                                            memgraph::utils::MakeBoundInclusive(PropertyValue(20))),
                                 pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(0)),
                                            memgraph::utils::MakeBoundInclusive(PropertyValue(10))),
                                 pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(20)),
                                            memgraph::utils::MakeBoundInclusive(PropertyValue(30)))},
                      view),
        view);
  };

  acc->AdvanceCommand();
  EXPECT_THAT(get_ids(View::OLD), UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));

  for (auto vertex : acc->Vertices(View::OLD)) {
    int64_t id = vertex.GetProperty(this->prop_id, View::OLD)->ValueInt();
    if (id % 2 == 0) {
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_b, PropertyValue{}));
    }
  }

  EXPECT_THAT(get_ids(View::OLD), UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
  EXPECT_THAT(get_ids(View::NEW), UnorderedElementsAre(1, 3, 5, 7, 9));

  acc->AdvanceCommand();
  for (auto vertex : acc->Vertices(View::OLD)) {
    int64_t id = vertex.GetProperty(this->prop_id, View::OLD)->ValueInt();
    if (id % 2 == 0) {
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_b, PropertyValue{id + 10}));
    }

    EXPECT_THAT(get_ids(View::OLD), UnorderedElementsAre(1, 3, 5, 7, 9));
  }
  EXPECT_THAT(get_ids(View::NEW), UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));

  acc->AdvanceCommand();
  for (auto vertex : acc->Vertices(View::OLD)) {
    int64_t id = vertex.GetProperty(this->prop_id, View::OLD)->ValueInt();
    if (id % 3 < 2) {
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_c, PropertyValue{"a-string"}));
    }
  }

  EXPECT_THAT(get_ids(View::OLD), UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
  EXPECT_THAT(get_ids(View::NEW), UnorderedElementsAre(2, 5, 8));

  acc->AdvanceCommand();
  for (auto vertex : acc->Vertices(View::OLD)) {
    int64_t id = vertex.GetProperty(this->prop_id, View::OLD)->ValueInt();
    if (id % 3 < 2) {
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_c, PropertyValue{id + 20}));
    }
  }

  EXPECT_THAT(get_ids(View::OLD), UnorderedElementsAre(2, 5, 8));
  EXPECT_THAT(get_ids(View::NEW), UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));

  acc->AdvanceCommand();
  for (auto vertex : acc->Vertices(View::OLD)) {
    int64_t id = vertex.GetProperty(this->prop_id, View::OLD)->ValueInt();
    if (id % 5 < 3) {
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_a, PropertyValue{}));
    }
  }

  EXPECT_THAT(get_ids(View::OLD), UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
  EXPECT_THAT(get_ids(View::NEW), UnorderedElementsAre(3, 4, 8, 9));
}

TYPED_TEST(IndexTest, NestedIndicesReadOutOfOrderProperties) {
  if constexpr (std::is_same_v<TypeParam, memgraph::storage::DiskStorage>) {
    GTEST_SKIP() << "Composite indices currently not supported on disk";
  }

  {
    auto acc = this->CreateIndexAccessor();
    // Note the index properties are not based on monotonic `PropertyId`. They
    // will need to be permuted when writing and reading from the property store.
    EXPECT_FALSE(!acc->CreateIndex(this->label1,
                                   {PropertyPath{this->prop_b, this->prop_d},
                                    PropertyPath{this->prop_a, this->prop_d},
                                    PropertyPath{this->prop_c, this->prop_d}})
                      .has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  {
    for (int i = 0; i < 10; ++i) {
      auto vertex = this->CreateVertex(acc.get());
      ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_a, MakeMap(KVPair{this->prop_d, PropertyValue(i)})));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_b, MakeMap(KVPair{this->prop_d, PropertyValue(i + 10)})));
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_c, MakeMap(KVPair{this->prop_d, PropertyValue(i + 20)})));
    }
  }

  auto const get_ids = [&](View view) {
    return this->GetIds(acc->Vertices(this->label1,
                                      std::array{PropertyPath{this->prop_b, this->prop_d},
                                                 PropertyPath{this->prop_a, this->prop_d},
                                                 PropertyPath{this->prop_c, this->prop_d}},
                                      std::array{pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(10)),
                                                            memgraph::utils::MakeBoundInclusive(PropertyValue(20))),
                                                 pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(0)),
                                                            memgraph::utils::MakeBoundInclusive(PropertyValue(10))),
                                                 pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue(20)),
                                                            memgraph::utils::MakeBoundInclusive(PropertyValue(30)))},
                                      view),
                        view);
  };

  acc->AdvanceCommand();
  EXPECT_THAT(get_ids(View::OLD), UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));

  for (auto vertex : acc->Vertices(View::OLD)) {
    int64_t id = vertex.GetProperty(this->prop_id, View::OLD)->ValueInt();
    if (id % 2 == 0) {
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_b, PropertyValue{}));
    }
  }

  EXPECT_THAT(get_ids(View::OLD), UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
  EXPECT_THAT(get_ids(View::NEW), UnorderedElementsAre(1, 3, 5, 7, 9));

  acc->AdvanceCommand();
  EXPECT_THAT(get_ids(View::OLD), UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(get_ids(View::NEW), UnorderedElementsAre(1, 3, 5, 7, 9));

  for (auto vertex : acc->Vertices(View::OLD)) {
    int64_t id = vertex.GetProperty(this->prop_id, View::OLD)->ValueInt();
    if (id % 3 == 0) {
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_c, PropertyValue{}));
    }
  }

  EXPECT_THAT(get_ids(View::OLD), UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(get_ids(View::NEW), UnorderedElementsAre(1, 5, 7));

  acc->AdvanceCommand();
  for (auto vertex : acc->Vertices(View::OLD)) {
    int64_t id = vertex.GetProperty(this->prop_id, View::OLD)->ValueInt();
    ASSERT_NO_ERROR(vertex.SetProperty(this->prop_a, MakeMap(KVPair{this->prop_d, PropertyValue(id)})));
    ASSERT_NO_ERROR(vertex.SetProperty(this->prop_b, MakeMap(KVPair{this->prop_d, PropertyValue(id + 10)})));
    ASSERT_NO_ERROR(vertex.SetProperty(this->prop_c, MakeMap(KVPair{this->prop_d, PropertyValue(id + 20)})));
  }

  EXPECT_THAT(get_ids(View::OLD), UnorderedElementsAre(1, 5, 7));
  EXPECT_THAT(get_ids(View::NEW), UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
}

TYPED_TEST(IndexTest, DeltaDoesNotLeak) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    GTEST_SKIP() << "Testing in-memory only";
  }

  auto const make_map = [](PropertyId key, PropertyValue value) {
    return PropertyValue{PropertyValue::map_t{{key, std::move(value)}}};
  };
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    auto vertex = this->CreateVertex(acc.get());
    (void)vertex.SetProperty(this->prop_a, make_map(this->prop_b, make_map(this->prop_c, PropertyValue("hello"))));
    // vvv This create a `Delta` containing the above `PropertyValue` map,
    // which ASAN reports as a leak.
    (void)vertex.SetProperty(this->prop_a, PropertyValue("goodbye"));
  }
  this->storage->FreeMemory();
}

TYPED_TEST(IndexTest, LabelPropertiesIndicesScansOnlyStringsForRegexes) {
  if constexpr (std::is_same_v<TypeParam, memgraph::storage::DiskStorage>) {
    GTEST_SKIP() << "Regex index search currently not supported on disk";
  }
  auto const values = std::vector{
      PropertyValue{false},
      PropertyValue{true},
      PropertyValue{2},
      PropertyValue{3},
      PropertyValue{"apple"},
      PropertyValue{"banana"},
      PropertyValue{"cherry"},
      PropertyValue{"date"},
      PropertyValue{"eggplant"},
  };
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->label1, {PropertyPath{this->prop_val}}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);

  for (auto &&value : values) {
    auto vertex = this->CreateVertex(acc.get());
    ASSERT_NO_ERROR(vertex.AddLabel(this->label1));
    ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, value));
  }

  auto const get_ids = [&](View view) {
    return this->GetIds(
        acc->Vertices(
            this->label1,
            std::array{PropertyPath{this->prop_val}},
            std::array{pvr::Range(memgraph::utils::MakeBoundInclusive(PropertyValue("")),
                                  memgraph::storage::UpperBoundForType(memgraph::storage::PropertyValueType::String))},
            view),
        view);
  };

  EXPECT_THAT(get_ids(View::NEW), UnorderedElementsAre(4, 5, 6, 7, 8));
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgePropertyIndexRemoveObsoleteEntriesWithActiveTransaction) {
  // Test that verifies the fix for edge indices not removing entries that are
  // deleted by one transaction but still reachable from an older transaction.
  // This test reproduces the scenario described in the user query:
  // 1. Transaction 1 creates an edge and commits
  // 2. Transaction 2 starts and can see the edge
  // 3. Transaction 3 deletes the edge and commits
  // 4. RemoveObsoleteEntries is called
  // 5. Transaction 2 should still be able to see the edge in the index
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }

  // Create edge property index
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalEdgeIndex(this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  Gid edge_gid;
  // Transaction 1: Create edge with property
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
    auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
    auto edge_acc = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id1, acc.get());
    ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(42)));
    edge_gid = edge_acc.Gid();
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Transaction 2: Start a transaction that can see the edge
  auto acc_old_transaction = this->storage->Access(memgraph::storage::WRITE);
  EXPECT_THAT(this->GetIds(acc_old_transaction->Edges(this->edge_prop_id1, View::NEW), View::NEW),
              UnorderedElementsAre(0));

  // Transaction 3: Delete the edge
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    auto edge = acc->FindEdge(edge_gid, View::OLD).value();
    ASSERT_NO_ERROR(acc->DetachDelete({}, {&edge}, false));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Verify that the old transaction can still see the edge in the index
  // (this is the key behavior that was broken before the fix)
  EXPECT_THAT(this->GetIds(acc_old_transaction->Edges(this->edge_prop_id1, View::NEW), View::NEW),
              UnorderedElementsAre(0));

  // Call RemoveObsoleteEntries - this should NOT remove the edge from the index
  // because it's still visible to the old transaction
  {
    auto *mem_storage = static_cast<InMemoryStorage *>(this->storage.get());
    // Armed for everything: this asserts what a sweep leaves behind, not what it visits.
    auto arming = IndexArming{};
    arming.arm_all_edge_indexes();
    mem_storage->indices_.RemoveObsoleteEdgeEntries(
        mem_storage, acc_old_transaction->GetTransaction()->start_timestamp, std::stop_token(), arming);
  }

  // The old transaction should still be able to see the edge
  EXPECT_THAT(this->GetIds(acc_old_transaction->Edges(this->edge_prop_id1, View::NEW), View::NEW),
              UnorderedElementsAre(0));

  // A new transaction should not see the deleted edge
  {
    auto acc_new = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc_new->Edges(this->edge_prop_id1, View::NEW), View::NEW), IsEmpty());
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgeTypeIndexRemoveObsoleteEntriesWithActiveTransaction) {
  // Similar test for EdgeTypeIndex
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }

  // Create edge type index
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->edge_type_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  Gid edge_gid;
  // Transaction 1: Create edge
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
    auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
    auto edge_acc = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id1, acc.get());
    edge_gid = edge_acc.Gid();
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Transaction 2: Start a transaction that can see the edge
  auto acc_old_transaction = this->storage->Access(memgraph::storage::WRITE);
  EXPECT_THAT(this->GetIds(acc_old_transaction->Edges(this->edge_type_id1, View::NEW), View::NEW),
              UnorderedElementsAre(0));

  // Transaction 3: Delete the edge
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    auto edge = acc->FindEdge(edge_gid, View::OLD).value();
    ASSERT_NO_ERROR(acc->DetachDelete({}, {&edge}, false));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Verify that the old transaction can still see the edge in the index
  EXPECT_THAT(this->GetIds(acc_old_transaction->Edges(this->edge_type_id1, View::NEW), View::NEW),
              UnorderedElementsAre(0));

  // Call RemoveObsoleteEntries - this should NOT remove the edge from the index
  {
    auto *mem_storage = static_cast<InMemoryStorage *>(this->storage.get());
    // Armed for everything: this asserts what a sweep leaves behind, not what it visits.
    auto arming = IndexArming{};
    arming.arm_all_edge_indexes();
    mem_storage->indices_.RemoveObsoleteEdgeEntries(
        mem_storage, acc_old_transaction->GetTransaction()->start_timestamp, std::stop_token(), arming);
  }

  // The old transaction should still be able to see the edge
  EXPECT_THAT(this->GetIds(acc_old_transaction->Edges(this->edge_type_id1, View::NEW), View::NEW),
              UnorderedElementsAre(0));

  // A new transaction should not see the deleted edge
  {
    auto acc_new = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc_new->Edges(this->edge_type_id1, View::NEW), View::NEW), IsEmpty());
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, EdgeTypePropertyIndexRemoveObsoleteEntriesWithActiveTransaction) {
  // Similar test for EdgeTypePropertyIndex
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }

  // Create edge type property index
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateIndex(this->edge_type_id1, this->edge_prop_id1).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  Gid edge_gid;
  // Transaction 1: Create edge with property
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    auto vertex_from = this->CreateVertexWithoutProperties(acc.get());
    auto vertex_to = this->CreateVertexWithoutProperties(acc.get());
    auto edge_acc = this->CreateEdge(&vertex_from, &vertex_to, this->edge_type_id1, acc.get());
    ASSERT_NO_ERROR(edge_acc.SetProperty(this->edge_prop_id1, memgraph::storage::PropertyValue(42)));
    edge_gid = edge_acc.Gid();
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Transaction 2: Start a transaction that can see the edge
  auto acc_old_transaction = this->storage->Access(memgraph::storage::WRITE);
  EXPECT_THAT(this->GetIds(acc_old_transaction->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
              UnorderedElementsAre(0));

  // Transaction 3: Delete the edge
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    auto edge = acc->FindEdge(edge_gid, View::OLD).value();
    ASSERT_NO_ERROR(acc->DetachDelete({}, {&edge}, false));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Verify that the old transaction can still see the edge in the index
  EXPECT_THAT(this->GetIds(acc_old_transaction->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
              UnorderedElementsAre(0));

  // Call RemoveObsoleteEntries - this should NOT remove the edge from the index
  {
    auto *mem_storage = static_cast<InMemoryStorage *>(this->storage.get());
    // Armed for everything: this asserts what a sweep leaves behind, not what it visits.
    auto arming = IndexArming{};
    arming.arm_all_edge_indexes();
    mem_storage->indices_.RemoveObsoleteEdgeEntries(
        mem_storage, acc_old_transaction->GetTransaction()->start_timestamp, std::stop_token(), arming);
  }

  // The old transaction should still be able to see the edge
  EXPECT_THAT(this->GetIds(acc_old_transaction->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
              UnorderedElementsAre(0));

  // A new transaction should not see the deleted edge
  {
    auto acc_new = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc_new->Edges(this->edge_type_id1, this->edge_prop_id1, View::NEW), View::NEW),
                IsEmpty());
  }
}

using memgraph::tests::ConstraintAcc;
using memgraph::tests::DropAcc;
using memgraph::tests::ExpectCreateAbortLeavesNoGhostEntry;
using memgraph::tests::ExpectDropAbortRestoresIndex;
using memgraph::tests::IndexAcc;
using memgraph::tests::UniqueAcc;

TYPED_TEST(IndexTest, LabelIndexAbortLeavesNoGhostEntry) {
  SKIP_IF_NOT_IN_MEMORY();
  ExpectCreateAbortLeavesNoGhostEntry(this, IndexAcc, [&](auto *acc) { return acc->CreateIndex(this->label1); });
}

TYPED_TEST(IndexTest, LabelPropertyIndexAbortLeavesNoGhostEntry) {
  SKIP_IF_NOT_IN_MEMORY();
  PropertyPath props{this->prop_val};
  ExpectCreateAbortLeavesNoGhostEntry(
      this, IndexAcc, [&](auto *acc) { return acc->CreateIndex(this->label1, {props}); });
}

TYPED_TEST(IndexTest, EdgeTypeIndexAbortLeavesNoGhostEntry) {
  SKIP_IF_NOT_IN_MEMORY();
  ExpectCreateAbortLeavesNoGhostEntry(this, IndexAcc, [&](auto *acc) { return acc->CreateIndex(this->edge_type_id1); });
}

TYPED_TEST(IndexTest, EdgeTypePropertyIndexAbortLeavesNoGhostEntry) {
  SKIP_IF_NOT_IN_MEMORY();
  ExpectCreateAbortLeavesNoGhostEntry(
      this, IndexAcc, [&](auto *acc) { return acc->CreateIndex(this->edge_type_id1, this->edge_prop_id1); });
}

TYPED_TEST(IndexTest, EdgePropertyIndexAbortLeavesNoGhostEntry) {
  SKIP_IF_NOT_IN_MEMORY();
  ExpectCreateAbortLeavesNoGhostEntry(
      this, IndexAcc, [&](auto *acc) { return acc->CreateGlobalEdgeIndex(this->edge_prop_id1); });
}

TYPED_TEST(IndexTest, PointIndexAbortLeavesNoGhostEntry) {
  SKIP_IF_NOT_IN_MEMORY();
  ExpectCreateAbortLeavesNoGhostEntry(
      this, UniqueAcc, [&](auto *acc) { return acc->CreatePointIndex(this->label1, this->prop_val); });
}

TYPED_TEST(IndexTest, DropPointIndexAbortRestoresIndex) {
  SKIP_IF_NOT_IN_MEMORY();
  // Point index has no XxxReady() reader on the public accessor; verify by
  // re-dropping (which only succeeds if the entry is still live).
  {
    auto a = this->storage->UniqueAccess();
    ASSERT_TRUE(a->CreatePointIndex(this->label1, this->prop_val).has_value());
    ASSERT_NO_ERROR(a->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto a = this->storage->UniqueAccess();
    ASSERT_TRUE(a->DropPointIndex(this->label1, this->prop_val).has_value());
    a->Abort();
  }
  {
    auto a = this->storage->UniqueAccess();
    ASSERT_TRUE(a->DropPointIndex(this->label1, this->prop_val).has_value())
        << "After an aborted DROP POINT INDEX, the index must be visible again and droppable.";
    ASSERT_NO_ERROR(a->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
}

TYPED_TEST(IndexTest, DropLabelIndexAbortRestoresIndex) {
  SKIP_IF_NOT_IN_MEMORY();
  ExpectDropAbortRestoresIndex(
      this,
      IndexAcc,
      DropAcc,
      [&](auto *acc) { return acc->CreateIndex(this->label1); },
      [&](auto *acc) { return acc->DropIndex(this->label1); },
      [&](auto *acc) { return acc->LabelIndexReady(this->label1); });
}

TYPED_TEST(IndexTest, DropLabelPropertyIndexAbortRestoresIndex) {
  SKIP_IF_NOT_IN_MEMORY();
  PropertyPath props{this->prop_val};
  std::array<PropertyPath, 1> props_arr{props};
  std::span<PropertyPath const> props_span{props_arr};
  ExpectDropAbortRestoresIndex(
      this,
      IndexAcc,
      DropAcc,
      [&](auto *acc) { return acc->CreateIndex(this->label1, {props}); },
      [&](auto *acc) { return acc->DropIndex(this->label1, std::vector<PropertyPath>{props}); },
      [&](auto *acc) { return acc->LabelPropertyIndexReady(this->label1, props_span); });
}

TYPED_TEST(IndexTest, DropEdgeTypeIndexAbortRestoresIndex) {
  SKIP_IF_NOT_IN_MEMORY();
  ExpectDropAbortRestoresIndex(
      this,
      IndexAcc,
      DropAcc,
      [&](auto *acc) { return acc->CreateIndex(this->edge_type_id1); },
      [&](auto *acc) { return acc->DropIndex(this->edge_type_id1); },
      [&](auto *acc) { return acc->EdgeTypeIndexReady(this->edge_type_id1); });
}

TYPED_TEST(IndexTest, DropEdgeTypePropertyIndexAbortRestoresIndex) {
  SKIP_IF_NOT_IN_MEMORY();
  ExpectDropAbortRestoresIndex(
      this,
      IndexAcc,
      DropAcc,
      [&](auto *acc) { return acc->CreateIndex(this->edge_type_id1, this->edge_prop_id1); },
      [&](auto *acc) { return acc->DropIndex(this->edge_type_id1, this->edge_prop_id1); },
      [&](auto *acc) { return acc->EdgeTypePropertyIndexReady(this->edge_type_id1, this->edge_prop_id1); });
}

TYPED_TEST(IndexTest, DropLabelPropertyIndexAbortDoesNotClobberConcurrentDrop) {
  if constexpr (!std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>) {
    GTEST_SKIP() << "Disk storage has different DDL semantics";
  }
  PropertyPath p1{this->prop_val};
  PropertyPath p2{this->prop_id};
  std::array<PropertyPath, 1> p1_arr{p1};
  std::array<PropertyPath, 1> p2_arr{p2};
  std::span<PropertyPath const> p1_span{p1_arr};
  std::span<PropertyPath const> p2_span{p2_arr};

  // Setup: two label-property indices on the same label.
  {
    auto acc = this->CreateIndexAccessor();
    ASSERT_TRUE(acc->CreateIndex(this->label1, {p1}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->CreateIndexAccessor();
    ASSERT_TRUE(acc->CreateIndex(this->label1, {p2}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Open A's drop accessor and drop p1, but don't abort yet.
  auto acc_a = this->DropIndexAccessor();
  ASSERT_TRUE(acc_a->DropIndex(this->label1, std::vector<PropertyPath>{p1}).has_value());

  // Concurrently, B drops p2 and commits.
  {
    auto acc_b = this->DropIndexAccessor();
    ASSERT_TRUE(acc_b->DropIndex(this->label1, std::vector<PropertyPath>{p2}).has_value());
    ASSERT_NO_ERROR(acc_b->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Now A aborts. Per-key reinsert must restore p1 only — must NOT undo B's drop of p2.
  acc_a->Abort();

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  EXPECT_TRUE(acc->LabelPropertyIndexReady(this->label1, p1_span)) << "A's aborted drop of p1 must be undone.";
  EXPECT_FALSE(acc->LabelPropertyIndexReady(this->label1, p2_span))
      << "B's committed drop of p2 must NOT be clobbered by A's abort.";
}

TYPED_TEST(IndexTest, DropLabelPropertyIndexAbortPreservesStats) {
  if constexpr (!std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>) {
    GTEST_SKIP() << "Disk storage has different DDL semantics";
  }
  PropertyPath props{this->prop_val};
  std::array<PropertyPath, 1> props_arr{props};
  std::span<PropertyPath const> props_span{props_arr};
  auto const stats = memgraph::storage::LabelPropertyIndexStats{
      .count = 7, .distinct_values_count = 3, .statistic = 1.5, .avg_group_size = 2.0, .avg_degree = 4.0};

  {
    auto acc = this->CreateIndexAccessor();
    ASSERT_TRUE(acc->CreateIndex(this->label1, {props}).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    acc->SetIndexStats(this->label1, props_span, stats);
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->DropIndexAccessor();
    ASSERT_TRUE(acc->DropIndex(this->label1, std::vector<PropertyPath>{props}).has_value());
    acc->Abort();
  }
  auto acc = this->storage->Access(memgraph::storage::WRITE);
  auto recovered = acc->GetIndexStats(this->label1, props_span);
  ASSERT_TRUE(recovered.has_value()) << "After an aborted DROP INDEX, the analytics stats must survive.";
  EXPECT_EQ(recovered->count, stats.count);
  EXPECT_EQ(recovered->distinct_values_count, stats.distinct_values_count);
}

TYPED_TEST(IndexTest, DropEdgePropertyIndexAbortRestoresIndex) {
  SKIP_IF_NOT_IN_MEMORY();
  ExpectDropAbortRestoresIndex(
      this,
      IndexAcc,
      DropAcc,
      [&](auto *acc) { return acc->CreateGlobalEdgeIndex(this->edge_prop_id1); },
      [&](auto *acc) { return acc->DropGlobalEdgeIndex(this->edge_prop_id1); },
      [&](auto *acc) { return acc->EdgePropertyIndexReady(this->edge_prop_id1); });
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, VertexPropertyIndexCreate) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->VertexPropertyIndexReady(this->prop_id));
    EXPECT_EQ(acc->ListAllIndices().vertex_property.size(), 0);
    EXPECT_EQ(acc->ApproximateVertexCount(this->prop_id), 0);
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 0; i < 10; ++i) {
      this->CreateVertex(acc.get());
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    EXPECT_EQ(acc->ApproximateVertexCount(this->prop_id), 0);
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalVertexIndex(this->prop_id).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_EQ(acc->ApproximateVertexCount(this->prop_id), 10);
    EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id, View::OLD), View::OLD),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
    EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id, View::NEW), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
  }

  // Add more vertices, check visibility, then abort — count should revert.
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 10; i < 20; ++i) {
      this->CreateVertex(acc.get());
    }

    EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id, View::OLD), View::OLD),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
    EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id, View::NEW), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19));

    acc->AdvanceCommand();

    EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id, View::OLD), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19));

    EXPECT_EQ(acc->ApproximateVertexCount(this->prop_id), 20);
    acc->Abort();
    EXPECT_EQ(acc->ApproximateVertexCount(this->prop_id), 10);
  }

  // Add more vertices and commit — they should persist.
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 10; i < 20; ++i) {
      this->CreateVertex(acc.get());
    }

    EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id, View::OLD), View::OLD),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
    EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id, View::NEW), View::NEW),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29));

    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
    EXPECT_EQ(acc->ApproximateVertexCount(this->prop_id), 20);
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id, View::OLD), View::OLD),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29));
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, VertexPropertyIndexDrop) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->VertexPropertyIndexReady(this->prop_id));
    EXPECT_EQ(acc->ListAllIndices().vertex_property.size(), 0);
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 0; i < 10; ++i) {
      this->CreateVertex(acc.get());
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalVertexIndex(this->prop_id).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id, View::OLD), View::OLD),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
  }

  {
    auto acc = this->DropIndexAccessor();
    EXPECT_FALSE(!acc->DropGlobalVertexIndex(this->prop_id).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_FALSE(acc->VertexPropertyIndexReady(this->prop_id));
    EXPECT_EQ(acc->ListAllIndices().vertex_property.size(), 0);
  }

  // Dropping again should fail.
  {
    auto acc = this->DropIndexAccessor();
    EXPECT_TRUE(!acc->DropGlobalVertexIndex(this->prop_id).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // Re-create and verify it picks up all existing vertices.
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    for (int i = 10; i < 20; ++i) {
      this->CreateVertex(acc.get());
    }
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalVertexIndex(this->prop_id).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_TRUE(acc->VertexPropertyIndexReady(this->prop_id));
    EXPECT_THAT(acc->ListAllIndices().vertex_property, UnorderedElementsAre(this->prop_id));
  }

  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id, View::OLD), View::OLD),
                UnorderedElementsAre(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19));
  }
}

TYPED_TEST(IndexTest, VertexPropertyIndexPrefixScanWithNoSuccessor) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalVertexIndex(this->prop_val).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->storage->Access(memgraph::storage::WRITE);
    auto vertex = this->CreateVertex(acc.get());
    ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, PropertyValue(std::string("\xFF\xFF tail", 8))));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::READ);
  auto const lower = memgraph::utils::MakeBoundInclusive(PropertyValue(std::string("\xFF\xFF", 2)));
  auto const upper = memgraph::storage::UpperBoundForType(memgraph::storage::PropertyValueType::String);
  EXPECT_EQ(this->GetIds(acc->Vertices(this->prop_val, lower, upper, View::OLD), View::OLD).size(), 1);
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, VertexPropertyIndexBasic) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalVertexIndex(this->prop_id).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalVertexIndex(this->prop_val).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  EXPECT_THAT(acc->ListAllIndices().vertex_property, UnorderedElementsAre(this->prop_id, this->prop_val));
  EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id, View::OLD), View::OLD), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_val, View::OLD), this->prop_val, View::OLD), IsEmpty());

  // Create 10 vertices; odd ones get prop_id, even ones get prop_val.
  for (int i = 0; i < 10; ++i) {
    auto vertex = acc->CreateVertex();
    if (i % 2) {
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_id, memgraph::storage::PropertyValue(i)));
    } else {
      ASSERT_NO_ERROR(vertex.SetProperty(this->prop_val, memgraph::storage::PropertyValue(i)));
    }
  }

  EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id, View::OLD), View::OLD), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_val, View::OLD), this->prop_val, View::OLD), IsEmpty());
  EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id, View::NEW), View::NEW), UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_val, View::NEW), this->prop_val, View::NEW),
              UnorderedElementsAre(0, 2, 4, 6, 8));

  acc->AdvanceCommand();
  EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id, View::OLD), View::OLD), UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_val, View::OLD), this->prop_val, View::OLD),
              UnorderedElementsAre(0, 2, 4, 6, 8));

  // Delete even-numbered vertices (those with prop_val).
  for (auto vertex : acc->Vertices(this->prop_val, View::OLD)) {
    ASSERT_NO_ERROR(acc->DeleteVertex(&vertex));
  }

  EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id, View::OLD), View::OLD), UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_val, View::OLD), this->prop_val, View::OLD),
              UnorderedElementsAre(0, 2, 4, 6, 8));
  EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id, View::NEW), View::NEW), UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_val, View::NEW), this->prop_val, View::NEW), IsEmpty());

  acc->AdvanceCommand();

  EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id, View::OLD), View::OLD), UnorderedElementsAre(1, 3, 5, 7, 9));
  EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_val, View::OLD), this->prop_val, View::OLD), IsEmpty());
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(IndexTest, VertexPropertyIndexBoundedScan) {
  if constexpr (!(std::is_same_v<TypeParam, memgraph::storage::InMemoryStorage>)) {
    return;
  }
  {
    auto acc = this->CreateIndexAccessor();
    EXPECT_FALSE(!acc->CreateGlobalVertexIndex(this->prop_id).has_value());
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  auto acc = this->storage->Access(memgraph::storage::WRITE);
  for (int i = 0; i < 20; ++i) {
    this->CreateVertex(acc.get());
  }
  acc->AdvanceCommand();

  // Equality: only the exact value.
  EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id, memgraph::storage::PropertyValue(12), View::OLD)),
              UnorderedElementsAre(12));

  // Inclusive bounds.
  EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id,
                                         memgraph::utils::MakeBoundInclusive(memgraph::storage::PropertyValue(5)),
                                         memgraph::utils::MakeBoundInclusive(memgraph::storage::PropertyValue(10)),
                                         View::OLD)),
              UnorderedElementsAre(5, 6, 7, 8, 9, 10));

  // Exclusive bounds.
  EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id,
                                         memgraph::utils::MakeBoundExclusive(memgraph::storage::PropertyValue(5)),
                                         memgraph::utils::MakeBoundExclusive(memgraph::storage::PropertyValue(10)),
                                         View::OLD)),
              UnorderedElementsAre(6, 7, 8, 9));

  // Lower bound only.
  EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id,
                                         memgraph::utils::MakeBoundInclusive(memgraph::storage::PropertyValue(17)),
                                         std::nullopt,
                                         View::OLD)),
              UnorderedElementsAre(17, 18, 19));

  // Upper bound only.
  EXPECT_THAT(this->GetIds(acc->Vertices(this->prop_id,
                                         std::nullopt,
                                         memgraph::utils::MakeBoundExclusive(memgraph::storage::PropertyValue(3)),
                                         View::OLD)),
              UnorderedElementsAre(0, 1, 2));
}

TYPED_TEST(IndexTest, DropVertexPropertyIndexAbortRestoresIndex) {
  SKIP_IF_NOT_IN_MEMORY();
  ExpectDropAbortRestoresIndex(
      this,
      IndexAcc,
      DropAcc,
      [&](auto *acc) { return acc->CreateGlobalVertexIndex(this->prop_id); },
      [&](auto *acc) { return acc->DropGlobalVertexIndex(this->prop_id); },
      [&](auto *acc) { return acc->VertexPropertyIndexReady(this->prop_id); });
}

// The lookup an abort uses to find the index entries it must undo is derived from the set of
// indexes and kept on the snapshot of them, rather than rebuilt for every abort. A snapshot is
// replaced whenever that set changes, so an abort against a newer one must see the newer indexes.
TEST(IndexAbortLookup, AnAbortSeesAnIndexCreatedAfterAnEarlierAbortBuiltTheLookup) {
  auto storage = std::make_unique<InMemoryStorage>(Config{});

  auto const create_index = [&](std::string_view property) {
    auto acc = storage->UniqueAccess();
    ASSERT_NO_ERROR(acc->CreateIndex(storage->NameToLabel("L"), {PropertyPath{storage->NameToProperty(property)}}));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  };
  auto const indexed_count = [&](std::string_view property) {
    auto acc = storage->Access(READ);
    auto const count = acc->ApproximateVertexCount(storage->NameToLabel("L"),
                                                   std::array{PropertyPath{storage->NameToProperty(property)}});
    acc->Abort();
    return count;
  };

  create_index("a");

  Gid gid;
  {
    auto acc = storage->Access(WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    ASSERT_TRUE(*vertex.AddLabel(acc->NameToLabel("L")));
    ASSERT_NO_ERROR(vertex.SetProperty(acc->NameToProperty("a"), PropertyValue{1}));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  ASSERT_EQ(indexed_count("a"), 1);

  // An abort against the set of indexes as it stands, which is what builds the lookup.
  {
    auto acc = storage->Access(WRITE);
    auto vertex = acc->FindVertex(gid, View::OLD);
    ASSERT_TRUE(vertex.has_value());
    ASSERT_NO_ERROR(vertex->SetProperty(acc->NameToProperty("a"), PropertyValue{2}));
    acc->Abort();
  }
  EXPECT_EQ(indexed_count("a"), 1);

  // Adding an index replaces that set, and an abort that can see the new one has to undo its
  // entries too. A lookup carried over from before would not name it.
  create_index("b");
  {
    auto acc = storage->Access(WRITE);
    auto vertex = acc->FindVertex(gid, View::OLD);
    ASSERT_TRUE(vertex.has_value());
    ASSERT_NO_ERROR(vertex->SetProperty(acc->NameToProperty("b"), PropertyValue{5}));
    acc->Abort();
  }
  EXPECT_EQ(indexed_count("b"), 0);
  EXPECT_EQ(indexed_count("a"), 1);
}

// The same for a plain label index, whose abort processor borrows a view of the indexed labels
// rather than a copy: the view has to name the labels of the snapshot it was made against.
TEST(IndexAbortLookup, AnAbortSeesALabelIndexCreatedAfterAnEarlierAbortBuiltTheLookup) {
  auto storage = std::make_unique<InMemoryStorage>(Config{});

  auto const create_index = [&](std::string_view label) {
    auto acc = storage->UniqueAccess();
    ASSERT_NO_ERROR(acc->CreateIndex(storage->NameToLabel(label)));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  };
  auto const indexed_count = [&](std::string_view label) {
    auto acc = storage->Access(READ);
    auto const count = acc->ApproximateVertexCount(storage->NameToLabel(label));
    acc->Abort();
    return count;
  };

  create_index("A");

  Gid gid;
  {
    auto acc = storage->Access(WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    ASSERT_TRUE(*vertex.AddLabel(acc->NameToLabel("A")));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  ASSERT_EQ(indexed_count("A"), 1);

  // An abort against the set of indexes as it stands, which is what builds the view.
  {
    auto acc = storage->Access(WRITE);
    auto vertex = acc->FindVertex(gid, View::OLD);
    ASSERT_TRUE(vertex.has_value());
    ASSERT_TRUE(*vertex->RemoveLabel(acc->NameToLabel("A")));
    acc->Abort();
  }
  EXPECT_EQ(indexed_count("A"), 1);

  create_index("B");
  {
    auto acc = storage->Access(WRITE);
    auto vertex = acc->FindVertex(gid, View::OLD);
    ASSERT_TRUE(vertex.has_value());
    ASSERT_TRUE(*vertex->AddLabel(acc->NameToLabel("B")));
    acc->Abort();
  }
  EXPECT_EQ(indexed_count("B"), 0);
  EXPECT_EQ(indexed_count("A"), 1);
}

// The same for an index keyed on a property alone, whose abort processor borrows a view of the
// indexed properties rather than a copy: the view has to name the properties of the snapshot it
// was made against.
TEST(IndexAbortLookup, AnAbortSeesAGlobalVertexIndexCreatedAfterAnEarlierAbortBuiltTheLookup) {
  auto storage = std::make_unique<InMemoryStorage>(Config{});

  auto const create_index = [&](std::string_view property) {
    auto acc = storage->ReadOnlyAccess();
    ASSERT_NO_ERROR(acc->CreateGlobalVertexIndex(storage->NameToProperty(property)));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  };
  auto const indexed_count = [&](std::string_view property) {
    auto acc = storage->Access(READ);
    auto const count = acc->ApproximateVertexCount(storage->NameToProperty(property));
    acc->Abort();
    return count;
  };

  create_index("a");

  Gid gid;
  {
    auto acc = storage->Access(WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    ASSERT_NO_ERROR(vertex.SetProperty(acc->NameToProperty("a"), PropertyValue{1}));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  ASSERT_EQ(indexed_count("a"), 1);

  // An abort against the set of indexes as it stands, which is what builds the view.
  {
    auto acc = storage->Access(WRITE);
    auto vertex = acc->FindVertex(gid, View::OLD);
    ASSERT_TRUE(vertex.has_value());
    ASSERT_NO_ERROR(vertex->SetProperty(acc->NameToProperty("a"), PropertyValue{2}));
    acc->Abort();
  }
  EXPECT_EQ(indexed_count("a"), 1);

  create_index("b");
  {
    auto acc = storage->Access(WRITE);
    auto vertex = acc->FindVertex(gid, View::OLD);
    ASSERT_TRUE(vertex.has_value());
    ASSERT_NO_ERROR(vertex->SetProperty(acc->NameToProperty("b"), PropertyValue{5}));
    acc->Abort();
  }
  EXPECT_EQ(indexed_count("b"), 0);
  EXPECT_EQ(indexed_count("a"), 1);
}

// The edge counterpart, covering the three remaining caches in one test. Edge-property,
// edge-type and edge-type-property all had their abort lookup moved onto the index-set snapshot
// by the same change, so they share one hazard and one claim. The assertions stay separate so a
// failure still names which of the three went stale.
TEST(IndexAbortLookup, AnAbortSeesEdgeIndexesCreatedAfterAnEarlierAbortBuiltTheLookup) {
  Config config{};
  config.salient.items.properties_on_edges = true;
  auto storage = std::make_unique<InMemoryStorage>(config);

  auto const create_edge_type_index = [&](std::string_view edge_type) {
    auto acc = storage->ReadOnlyAccess();
    ASSERT_NO_ERROR(acc->CreateIndex(storage->NameToEdgeType(edge_type)));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  };
  auto const create_edge_type_property_index = [&](std::string_view edge_type, std::string_view property) {
    auto acc = storage->ReadOnlyAccess();
    ASSERT_NO_ERROR(acc->CreateIndex(storage->NameToEdgeType(edge_type), storage->NameToProperty(property)));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  };
  auto const create_edge_property_index = [&](std::string_view property) {
    auto acc = storage->ReadOnlyAccess();
    ASSERT_NO_ERROR(acc->CreateGlobalEdgeIndex(storage->NameToProperty(property)));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  };

  // An aborted edge, indexed every way an edge can be, then rolled back. The entries are checked
  // in before the abort: an index that never held the edge would make the assertions after the
  // abort pass whatever the lookup did, and prove nothing.
  auto const create_and_abort_edge =
      [&](std::string_view edge_type, std::string_view property, std::string_view global_property) {
        auto acc = storage->Access(WRITE);
        auto from = acc->CreateVertex();
        auto to = acc->CreateVertex();
        auto edge = acc->CreateEdge(&from, &to, acc->NameToEdgeType(edge_type));
        ASSERT_TRUE(edge.has_value());
        ASSERT_NO_ERROR(edge->SetProperty(acc->NameToProperty(property), PropertyValue{1}));
        ASSERT_NO_ERROR(edge->SetProperty(acc->NameToProperty(global_property), PropertyValue{2}));

        ASSERT_EQ(acc->ApproximateEdgeCount(acc->NameToEdgeType(edge_type)), 1);
        ASSERT_EQ(acc->ApproximateEdgeCount(acc->NameToEdgeType(edge_type), acc->NameToProperty(property)), 1);
        ASSERT_EQ(acc->ApproximateEdgeCount(acc->NameToProperty(global_property)), 1);

        acc->Abort();
      };

  create_edge_type_index("E1");
  create_edge_type_property_index("E1", "a");
  create_edge_property_index("p");

  // An abort against the set of indexes as it stands, which is what builds the three lookups.
  create_and_abort_edge("E1", "a", "p");
  {
    auto acc = storage->Access(READ);
    EXPECT_EQ(acc->ApproximateEdgeCount(acc->NameToEdgeType("E1")), 0);
    EXPECT_EQ(acc->ApproximateEdgeCount(acc->NameToEdgeType("E1"), acc->NameToProperty("a")), 0);
    EXPECT_EQ(acc->ApproximateEdgeCount(acc->NameToProperty("p")), 0);
    acc->Abort();
  }

  // Adding indexes replaces that set. A lookup carried over from before would not name them, and
  // the entries this aborted edge adds would be left behind live rather than stale, so no later
  // sweep would collect them either.
  create_edge_type_index("E2");
  create_edge_type_property_index("E2", "b");
  create_edge_property_index("q");

  create_and_abort_edge("E2", "b", "q");
  {
    auto acc = storage->Access(READ);
    EXPECT_EQ(acc->ApproximateEdgeCount(acc->NameToEdgeType("E2")), 0);
    EXPECT_EQ(acc->ApproximateEdgeCount(acc->NameToEdgeType("E2"), acc->NameToProperty("b")), 0);
    EXPECT_EQ(acc->ApproximateEdgeCount(acc->NameToProperty("q")), 0);
    acc->Abort();
  }
}

// An index on `m.k` keys a vertex on the value nested at `k` within its `m` property. A vertex
// whose `m` has no value at `k` has a null key, and so takes no entry.
class NestedIndexAnalytical : public testing::Test {
 protected:
  void SetUp() override {
    storage = std::make_unique<InMemoryStorage>(Config{});
    storage->SetStorageMode(StorageMode::IN_MEMORY_ANALYTICAL);
    label = storage->NameToLabel("T");
    prop_m = storage->NameToProperty("m");
    prop_k = storage->NameToProperty("k");

    auto acc = storage->ReadOnlyAccess();
    ASSERT_NO_ERROR(acc->CreateIndex(label, {PropertyPath{prop_m, prop_k}}));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // The gids of the vertices the `m.k` index holds an entry for within `range`.
  auto IndexedVertices(PropertyValueRange range = pvr::IsNotNull()) -> std::vector<Gid> {
    auto acc = storage->Access(READ);
    auto ret = std::vector<Gid>{};
    for (auto vertex : acc->Vertices(label, std::array{PropertyPath{prop_m, prop_k}}, std::array{range}, View::NEW)) {
      ret.push_back(vertex.Gid());
    }
    acc->Abort();
    return ret;
  }

  auto MakeNested(PropertyValue inner) -> PropertyValue {
    return PropertyValue{PropertyValue::map_t{{prop_k, std::move(inner)}}};
  }

  std::unique_ptr<InMemoryStorage> storage;
  LabelId label;
  PropertyId prop_m;
  PropertyId prop_k;
};

TEST_F(NestedIndexAnalytical, OuterPropertySetToNonMap) {
  auto acc = storage->Access(WRITE);
  auto vertex = acc->CreateVertex();
  ASSERT_NO_ERROR(vertex.AddLabel(label));
  ASSERT_NO_ERROR(vertex.SetProperty(prop_m, PropertyValue{1}));
  ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));

  EXPECT_THAT(IndexedVertices(), IsEmpty());
}

// Vertex creation sets the properties in one go, by a different entry point than a later write to
// the same property.
TEST_F(NestedIndexAnalytical, OuterPropertyInitialisedToNonMap) {
  auto acc = storage->Access(WRITE);
  auto vertex = acc->CreateVertex();
  ASSERT_NO_ERROR(vertex.AddLabel(label));
  auto properties = std::map<PropertyId, PropertyValue>{{prop_m, PropertyValue{1}}};
  ASSERT_NO_ERROR(vertex.InitProperties(properties));
  ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));

  EXPECT_THAT(IndexedVertices(), IsEmpty());
}

TEST_F(NestedIndexAnalytical, OuterPropertySetToMapWithoutTheNestedProperty) {
  auto acc = storage->Access(WRITE);
  auto vertex = acc->CreateVertex();
  ASSERT_NO_ERROR(vertex.AddLabel(label));
  ASSERT_NO_ERROR(vertex.SetProperty(
      prop_m, PropertyValue{PropertyValue::map_t{{storage->NameToProperty("other"), PropertyValue{1}}}}));
  ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));

  EXPECT_THAT(IndexedVertices(), IsEmpty());
}

TEST_F(NestedIndexAnalytical, NestedValueOverwrittenByANonMap) {
  auto gid = Gid::FromUint(0);
  {
    auto acc = storage->Access(WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    ASSERT_NO_ERROR(vertex.AddLabel(label));
    ASSERT_NO_ERROR(vertex.SetProperty(prop_m, MakeNested(PropertyValue{5})));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  EXPECT_THAT(IndexedVertices(), UnorderedElementsAre(gid));

  {
    auto acc = storage->Access(WRITE);
    auto vertex = acc->FindVertex(gid, View::NEW);
    ASSERT_TRUE(vertex.has_value());
    ASSERT_NO_ERROR(vertex->SetProperty(prop_m, PropertyValue{1}));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }
  EXPECT_THAT(IndexedVertices(), IsEmpty());
}

TEST_F(NestedIndexAnalytical, NestedValueOverwrittenByANewNestedValue) {
  auto gid = Gid::FromUint(0);
  {
    auto acc = storage->Access(WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    ASSERT_NO_ERROR(vertex.AddLabel(label));
    ASSERT_NO_ERROR(vertex.SetProperty(prop_m, MakeNested(PropertyValue{5})));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  {
    auto acc = storage->Access(WRITE);
    auto vertex = acc->FindVertex(gid, View::NEW);
    ASSERT_TRUE(vertex.has_value());
    ASSERT_NO_ERROR(vertex->SetProperty(prop_m, MakeNested(PropertyValue{6})));
    ASSERT_NO_ERROR(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  }

  // One entry, under the new value: the stale `m.k == 5` entry must have gone.
  EXPECT_THAT(IndexedVertices(), UnorderedElementsAre(gid));
  EXPECT_THAT(IndexedVertices(pvr::Equal(PropertyValue{6})), UnorderedElementsAre(gid));
  EXPECT_THAT(IndexedVertices(pvr::Equal(PropertyValue{5})), IsEmpty());
}

// Index creation is granted READ_ONLY access, which excludes writers. Transactional hands it back
// as READ for the population, letting writers in; analytical keeps it, because its populating scan
// has no deltas to read a snapshot through and its writers erase index entries eagerly.
class IndexCreationHold : public testing::TestWithParam<StorageMode> {
 protected:
  void SetUp() override {
    storage = std::make_unique<InMemoryStorage>(Config{});
    storage->SetStorageMode(GetParam());
    label = storage->NameToLabel("L");
  }

  std::unique_ptr<InMemoryStorage> storage;
  LabelId label;
};

TEST_P(IndexCreationHold, ReadersAreAdmittedDuringPopulation) {
  auto reader = storage->Access(READ);

  auto creator = storage->ReadOnlyAccess();
  ASSERT_NO_ERROR(creator->CreateIndex(label));
  ASSERT_NO_ERROR(creator->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
  reader->Abort();

  auto acc = storage->Access(READ);
  EXPECT_THAT(acc->ListAllIndices().label, UnorderedElementsAre(label));
  acc->Abort();
}

TEST_P(IndexCreationHold, WritersOnlyDuringTransactionalPopulation) {
  auto creator = storage->ReadOnlyAccess();
  ASSERT_NO_ERROR(creator->CreateIndex(label));

  auto const transactional = GetParam() == StorageMode::IN_MEMORY_TRANSACTIONAL;
  EXPECT_EQ(creator->type(), transactional ? READ : READ_ONLY);
  auto writer = storage->TryAccess(WRITE);
  EXPECT_EQ(writer != nullptr, transactional);

  if (writer) writer->Abort();
  ASSERT_NO_ERROR(creator->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()));
}

INSTANTIATE_TEST_SUITE_P(InMemoryModes, IndexCreationHold,
                         ::testing::Values(StorageMode::IN_MEMORY_TRANSACTIONAL, StorageMode::IN_MEMORY_ANALYTICAL));

TEST(PrefixSuccessor, ComputesSuccessorOfAsciiString) {
  auto result = memgraph::storage::PrefixSuccessor("foo");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(*result, "fop");
}

TEST(PrefixSuccessor, ComputesSuccessorOfSingleChar) {
  auto result = memgraph::storage::PrefixSuccessor("a");
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(*result, "b");
}

TEST(PrefixSuccessor, ComputesSuccessorWhenTrailingByteIsCharMax) {
  auto result = memgraph::storage::PrefixSuccessor(std::string("ab\xFF", 3));
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(*result, "ac");
}

TEST(PrefixSuccessor, ComputesSuccessorWhenMultipleTrailingCharMaxBytes) {
  auto result = memgraph::storage::PrefixSuccessor(std::string("a\xFF\xFF", 3));
  ASSERT_TRUE(result.has_value());
  EXPECT_EQ(*result, "b");
}

TEST(PrefixSuccessor, ComputesSuccessorWhenAllCharMaxBytes) {
  auto result = memgraph::storage::PrefixSuccessor(std::string("\xFF\xFF\xFF", 3));
  EXPECT_FALSE(result.has_value());
}

TEST(PrefixSuccessor, ComputesNoSuccessorOnEmptyString) {
  auto result = memgraph::storage::PrefixSuccessor("");
  EXPECT_FALSE(result.has_value());
}
