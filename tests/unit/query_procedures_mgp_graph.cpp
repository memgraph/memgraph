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
#include <iterator>
#include <list>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "disk_test_utils.hpp"
#include "mg_procedure.h"
#include "query/db_accessor.hpp"
#include "query/graph.hpp"
#include "query/plan/operator.hpp"
#include "query/procedure/mg_procedure_impl.hpp"
#include "query/virtual_graph.hpp"
#include "storage/v2/disk/storage.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/transaction_constants.hpp"
#include "storage/v2/vertex_accessor.hpp"
#include "storage/v2/view.hpp"
#include "storage_test_utils.hpp"
#include "test_utils.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "utils/memory.hpp"
#include "utils/variant_helpers.hpp"

#define EXPECT_SUCCESS(...) EXPECT_EQ(__VA_ARGS__, mgp_error::MGP_ERROR_NO_ERROR)

namespace {
struct MgpEdgeDeleter {
  void operator()(mgp_edge *e) {
    if (e != nullptr) {
      mgp_edge_destroy(e);
    }
  }
};

struct MgpEdgesIteratorDeleter {
  void operator()(mgp_edges_iterator *it) {
    if (it != nullptr) {
      mgp_edges_iterator_destroy(it);
    }
  }
};

struct MgpVertexDeleter {
  void operator()(mgp_vertex *v) {
    if (v != nullptr) {
      mgp_vertex_destroy(v);
    }
  }
};

struct MgpVerticesIteratorDeleter {
  void operator()(mgp_vertices_iterator *it) {
    if (it != nullptr) {
      mgp_vertices_iterator_destroy(it);
    }
  }
};

struct MgpValueDeleter {
  void operator()(mgp_value *v) {
    if (v != nullptr) {
      mgp_value_destroy(v);
    }
  }
};

using MgpEdgePtr = std::unique_ptr<mgp_edge, MgpEdgeDeleter>;
using MgpEdgesIteratorPtr = std::unique_ptr<mgp_edges_iterator, MgpEdgesIteratorDeleter>;
using MgpVertexPtr = std::unique_ptr<mgp_vertex, MgpVertexDeleter>;
using MgpVerticesIteratorPtr = std::unique_ptr<mgp_vertices_iterator, MgpVerticesIteratorDeleter>;
using MgpValuePtr = std::unique_ptr<mgp_value, MgpValueDeleter>;

template <typename TMaybeIterable, typename TIterableAccessor>
size_t CountMaybeIterables(TMaybeIterable &&maybe_iterable, TIterableAccessor func) {
  if (!maybe_iterable) {
    ADD_FAILURE() << static_cast<std::underlying_type_t<memgraph::storage::Error>>(maybe_iterable.error());
    return 0;
  }
  auto iterable = func(maybe_iterable.value());
  return std::distance(iterable.begin(), iterable.end());
}

;

auto VisitInEdges(const MgpVertexPtr &v) {
  return v->VisitReal([](const auto &impl) { return impl.InEdges(memgraph::storage::View::NEW); });
}

auto VisitOutEdges(const MgpVertexPtr &v) {
  return v->VisitReal([](const auto &impl) { return impl.OutEdges(memgraph::storage::View::NEW); });
}

void CheckEdgeCountBetween(const MgpVertexPtr &from, const MgpVertexPtr &to, const size_t number_of_edges_between) {
  EXPECT_EQ(CountMaybeIterables(VisitInEdges(from), [](const auto &edge_result) { return edge_result.edges; }), 0);
  EXPECT_EQ(CountMaybeIterables(VisitOutEdges(from), [](const auto &edge_result) { return edge_result.edges; }),
            number_of_edges_between);
  EXPECT_EQ(CountMaybeIterables(VisitInEdges(to), [](const auto &edge_result) { return edge_result.edges; }),
            number_of_edges_between);
  EXPECT_EQ(CountMaybeIterables(VisitOutEdges(to), [](const auto &edge_result) { return edge_result.edges; }), 0);
}
}  // namespace

template <typename StorageType>
class MgpGraphTest : public ::testing::Test {
 public:
  mgp_graph CreateGraph(const memgraph::storage::View view = memgraph::storage::View::NEW) {
    // the execution context can be null as it shouldn't be used in these tests
    return mgp_graph{&CreateDbAccessor(memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION),
                     view,
                     ctx_.get(),
                     memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL};
  }

  /// The stand-in handed to a procedure that declared it needs no graph.
  mgp_graph CreateGraphlessGraph(const memgraph::storage::View view = memgraph::storage::View::NEW) {
    return mgp_graph::GraphlessGraph(view, *ctx_, memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL);
  }

  std::array<memgraph::storage::Gid, 2> CreateEdge() {
    std::array<memgraph::storage::Gid, 2> vertex_ids{};
    auto accessor = CreateDbAccessor(memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION);
    for (auto i = 0; i < 2; ++i) {
      vertex_ids[i] = accessor.InsertVertex().Gid();
    }
    auto from = accessor.FindVertex(vertex_ids[0], memgraph::storage::View::NEW);
    auto to = accessor.FindVertex(vertex_ids[1], memgraph::storage::View::NEW);
    EXPECT_TRUE(accessor.InsertEdge(&from.value(), &to.value(), accessor.NameToEdgeType("EDGE")).has_value());

    EXPECT_FALSE(!accessor.Commit(memgraph::tests::MakeMainCommitArgs()).has_value());

    return vertex_ids;
  }

  void GetFirstOutEdge(mgp_graph &graph, memgraph::storage::Gid vertex_id, MgpEdgePtr &edge) {
    MgpVertexPtr from{EXPECT_MGP_NO_ERROR(
        mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{vertex_id.AsInt()}, &this->memory)};
    ASSERT_NE(from, nullptr);

    MgpEdgesIteratorPtr it{
        EXPECT_MGP_NO_ERROR(mgp_edges_iterator *, mgp_vertex_iter_out_edges, from.get(), &this->memory)};
    ASSERT_NE(it, nullptr);
    auto *edge_from_it = EXPECT_MGP_NO_ERROR(mgp_edge *, mgp_edges_iterator_get, it.get());
    ASSERT_NE(edge_from_it, nullptr);
    // Copy is used to get a non const pointer because mgp_edges_iterator_get_mutable doesn't work with immutable graph
    edge.reset(EXPECT_MGP_NO_ERROR(mgp_edge *, mgp_edge_copy, edge_from_it, &this->memory));
    ASSERT_NE(edge, nullptr);
  }

  memgraph::query::DbAccessor &CreateDbAccessor(const memgraph::storage::IsolationLevel isolationLevel) {
    accessors_.push_back(storage->Access(memgraph::storage::StorageAccessType::WRITE, isolationLevel, std::nullopt));
    db_accessors_.emplace_back(accessors_.back().get());
    return db_accessors_.back();
  }

  void TearDown() override {
    if (std::is_same<StorageType, memgraph::storage::DiskStorage>::value) {
      disk_test_utils::RemoveRocksDbDirs(testSuite);
    }
  }

  const std::string testSuite = "query_procedures_mgp_graph";

  memgraph::storage::Config config = disk_test_utils::GenerateOnDiskConfig(testSuite);
  std::unique_ptr<memgraph::storage::Storage> storage{new StorageType(config)};
  mgp_memory memory{memgraph::utils::NewDeleteResource()};

 private:
  std::list<std::unique_ptr<memgraph::storage::Storage::Accessor>> accessors_;
  std::list<memgraph::query::DbAccessor> db_accessors_;
  std::unique_ptr<memgraph::query::ExecutionContext> ctx_ = std::make_unique<memgraph::query::ExecutionContext>();
};

using StorageTypes = ::testing::Types<memgraph::storage::InMemoryStorage, memgraph::storage::DiskStorage>;
TYPED_TEST_SUITE(MgpGraphTest, StorageTypes);

TYPED_TEST(MgpGraphTest, IsMutable) {
  mgp_graph immutable_graph = this->CreateGraph(memgraph::storage::View::OLD);
  EXPECT_EQ(EXPECT_MGP_NO_ERROR(int, mgp_graph_is_mutable, &immutable_graph), 0);
  mgp_graph mutable_graph = this->CreateGraph(memgraph::storage::View::NEW);
  EXPECT_NE(EXPECT_MGP_NO_ERROR(int, mgp_graph_is_mutable, &mutable_graph), 0);
}

TYPED_TEST(MgpGraphTest, CreateVertex) {
  if (std::is_same<TypeParam, memgraph::storage::DiskStorage>::value) {
    // DiskStorage doesn't support READ_UNCOMMITTED isolation level
    return;
  }
  mgp_graph graph = this->CreateGraph();
  auto read_uncommited_accessor = this->storage->Access(
      memgraph::storage::StorageAccessType::WRITE, memgraph::storage::IsolationLevel::READ_UNCOMMITTED, std::nullopt);
  EXPECT_EQ(CountVertices(*read_uncommited_accessor, memgraph::storage::View::NEW), 0);
  MgpVertexPtr vertex{EXPECT_MGP_NO_ERROR(mgp_vertex *, mgp_graph_create_vertex, &graph, &this->memory)};
  EXPECT_NE(vertex, nullptr);
  EXPECT_EQ(CountVertices(*read_uncommited_accessor, memgraph::storage::View::NEW), 1);
  const auto vertex_id = EXPECT_MGP_NO_ERROR(mgp_vertex_id, mgp_vertex_get_id, vertex.get());
  EXPECT_TRUE(read_uncommited_accessor->FindVertex(memgraph::storage::Gid::FromInt(vertex_id.as_int),
                                                   memgraph::storage::View::NEW));
}

TYPED_TEST(MgpGraphTest, DeleteVertex) {
  if (std::is_same<TypeParam, memgraph::storage::DiskStorage>::value) {
    // DiskStorage doesn't support READ_UNCOMMITTED isolation level
    return;
  }
  memgraph::storage::Gid vertex_id{};
  {
    auto accessor = this->CreateDbAccessor(memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION);
    const auto vertex = accessor.InsertVertex();
    vertex_id = vertex.Gid();
    ASSERT_TRUE(accessor.Commit(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  mgp_graph graph = this->CreateGraph();
  auto read_uncommited_accessor = this->storage->Access(
      memgraph::storage::StorageAccessType::WRITE, memgraph::storage::IsolationLevel::READ_UNCOMMITTED, std::nullopt);
  EXPECT_EQ(CountVertices(*read_uncommited_accessor, memgraph::storage::View::NEW), 1);
  MgpVertexPtr vertex{EXPECT_MGP_NO_ERROR(
      mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{vertex_id.AsInt()}, &this->memory)};
  EXPECT_NE(vertex, nullptr);
  EXPECT_SUCCESS(mgp_graph_delete_vertex(&graph, vertex.get()));
  EXPECT_EQ(CountVertices(*read_uncommited_accessor, memgraph::storage::View::NEW), 0);
}

TYPED_TEST(MgpGraphTest, DetachDeleteVertex) {
  if (std::is_same<TypeParam, memgraph::storage::DiskStorage>::value) {
    // DiskStorage doesn't support READ_UNCOMMITTED isolation level
    return;
  }
  const auto vertex_ids = this->CreateEdge();
  auto graph = this->CreateGraph();
  auto read_uncommited_accessor = this->storage->Access(
      memgraph::storage::StorageAccessType::WRITE, memgraph::storage::IsolationLevel::READ_UNCOMMITTED, std::nullopt);
  EXPECT_EQ(CountVertices(*read_uncommited_accessor, memgraph::storage::View::NEW), 2);
  MgpVertexPtr vertex{EXPECT_MGP_NO_ERROR(
      mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{vertex_ids.front().AsInt()}, &this->memory)};
  EXPECT_EQ(mgp_graph_delete_vertex(&graph, vertex.get()), mgp_error::MGP_ERROR_LOGIC_ERROR);
  EXPECT_EQ(CountVertices(*read_uncommited_accessor, memgraph::storage::View::NEW), 2);
  EXPECT_SUCCESS(mgp_graph_detach_delete_vertex(&graph, vertex.get()));
  EXPECT_EQ(CountVertices(*read_uncommited_accessor, memgraph::storage::View::NEW), 1);
}

TYPED_TEST(MgpGraphTest, CreateDeleteWithImmutableGraph) {
  if (std::is_same<TypeParam, memgraph::storage::DiskStorage>::value) {
    // DiskStorage doesn't support READ_UNCOMMITTED isolation level
    return;
  }
  memgraph::storage::Gid vertex_id{};
  {
    auto accessor = this->CreateDbAccessor(memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION);
    const auto vertex = accessor.InsertVertex();
    vertex_id = vertex.Gid();
    ASSERT_TRUE(accessor.Commit(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  auto read_uncommited_accessor = this->storage->Access(
      memgraph::storage::StorageAccessType::WRITE, memgraph::storage::IsolationLevel::READ_UNCOMMITTED, std::nullopt);
  EXPECT_EQ(CountVertices(*read_uncommited_accessor, memgraph::storage::View::NEW), 1);

  mgp_graph immutable_graph = this->CreateGraph(memgraph::storage::View::OLD);
  mgp_vertex *raw_vertex{nullptr};
  EXPECT_EQ(mgp_graph_create_vertex(&immutable_graph, &this->memory, &raw_vertex),
            mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);
  MgpVertexPtr created_vertex{raw_vertex};
  EXPECT_EQ(created_vertex, nullptr);
  EXPECT_EQ(CountVertices(*read_uncommited_accessor, memgraph::storage::View::NEW), 1);
  MgpVertexPtr vertex_to_delete{EXPECT_MGP_NO_ERROR(
      mgp_vertex *, mgp_graph_get_vertex_by_id, &immutable_graph, mgp_vertex_id{vertex_id.AsInt()}, &this->memory)};
  ASSERT_NE(vertex_to_delete, nullptr);
  EXPECT_EQ(mgp_graph_delete_vertex(&immutable_graph, vertex_to_delete.get()), mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);
  EXPECT_EQ(CountVertices(*read_uncommited_accessor, memgraph::storage::View::NEW), 1);
}

TYPED_TEST(MgpGraphTest, VerticesIterator) {
  {
    auto accessor = this->CreateDbAccessor(memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION);
    accessor.InsertVertex();
    ASSERT_TRUE(accessor.Commit(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  auto check_vertices_iterator = [this](const memgraph::storage::View view) {
    mgp_graph graph = this->CreateGraph(view);
    MgpVerticesIteratorPtr vertices_iter{
        EXPECT_MGP_NO_ERROR(mgp_vertices_iterator *, mgp_graph_iter_vertices, &graph, &this->memory)};
    ASSERT_NE(vertices_iter, nullptr);
    EXPECT_MGP_NO_ERROR(mgp_vertex *, mgp_vertices_iterator_get, vertices_iter.get());
    if (view == memgraph::storage::View::NEW) {
      EXPECT_NE(EXPECT_MGP_NO_ERROR(int, mgp_vertices_iterator_underlying_graph_is_mutable, vertices_iter.get()), 0);
    } else {
      EXPECT_EQ(EXPECT_MGP_NO_ERROR(int, mgp_vertices_iterator_underlying_graph_is_mutable, vertices_iter.get()), 0);
    }
  };
  {
    SCOPED_TRACE("View::OLD");
    check_vertices_iterator(memgraph::storage::View::OLD);
  }
  {
    SCOPED_TRACE("View::NEW");
    check_vertices_iterator(memgraph::storage::View::NEW);
  }
}

TYPED_TEST(MgpGraphTest, VertexIsMutable) {
  auto graph = this->CreateGraph(memgraph::storage::View::NEW);
  MgpVertexPtr vertex{EXPECT_MGP_NO_ERROR(mgp_vertex *, mgp_graph_create_vertex, &graph, &this->memory)};
  ASSERT_NE(vertex.get(), nullptr);
  EXPECT_NE(EXPECT_MGP_NO_ERROR(int, mgp_vertex_underlying_graph_is_mutable, vertex.get()), 0);
  graph.view = memgraph::storage::View::OLD;
  EXPECT_EQ(EXPECT_MGP_NO_ERROR(int, mgp_vertex_underlying_graph_is_mutable, vertex.get()), 0);
}

TYPED_TEST(MgpGraphTest, VertexSetProperty) {
  if (std::is_same<TypeParam, memgraph::storage::DiskStorage>::value) {
    // DiskStorage doesn't support READ_UNCOMMITTED isolation level
    return;
  }
  static constexpr std::string_view property_to_update{"to_update"};
  static constexpr std::string_view property_to_set{"to_set"};
  memgraph::storage::Gid vertex_id{};
  {
    auto accessor = this->CreateDbAccessor(memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION);
    auto vertex = accessor.InsertVertex();
    vertex_id = vertex.Gid();
    const auto result =
        vertex.SetProperty(accessor.NameToProperty(property_to_update), memgraph::storage::PropertyValue(42));
    ASSERT_TRUE(result.has_value());
    ASSERT_TRUE(accessor.Commit(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  auto read_uncommited_accessor = this->storage->Access(
      memgraph::storage::StorageAccessType::WRITE, memgraph::storage::IsolationLevel::READ_UNCOMMITTED, std::nullopt);
  EXPECT_EQ(CountVertices(*read_uncommited_accessor, memgraph::storage::View::NEW), 1);

  mgp_graph graph = this->CreateGraph(memgraph::storage::View::NEW);
  MgpVertexPtr vertex{EXPECT_MGP_NO_ERROR(
      mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{vertex_id.AsInt()}, &this->memory)};
  ASSERT_NE(vertex, nullptr);

  auto vertex_acc = read_uncommited_accessor->FindVertex(vertex_id, memgraph::storage::View::NEW);
  ASSERT_TRUE(vertex_acc);
  const auto property_id_to_update = read_uncommited_accessor->NameToProperty(property_to_update);

  {
    SCOPED_TRACE("Update the property");
    static constexpr int64_t numerical_value_to_update_to{69};
    MgpValuePtr value_to_update_to{
        EXPECT_MGP_NO_ERROR(mgp_value *, mgp_value_make_int, numerical_value_to_update_to, &this->memory)};
    ASSERT_NE(value_to_update_to, nullptr);
    EXPECT_SUCCESS(mgp_vertex_set_property(vertex.get(), property_to_update.data(), value_to_update_to.get()));

    const auto maybe_prop = vertex_acc->GetProperty(property_id_to_update, memgraph::storage::View::NEW);
    ASSERT_TRUE(maybe_prop.has_value());
    EXPECT_EQ(*maybe_prop, memgraph::storage::PropertyValue{numerical_value_to_update_to});
  }
  {
    SCOPED_TRACE("Remove the property");
    MgpValuePtr null_value{EXPECT_MGP_NO_ERROR(mgp_value *, mgp_value_make_null, &this->memory)};
    ASSERT_NE(null_value, nullptr);
    EXPECT_SUCCESS(mgp_vertex_set_property(vertex.get(), property_to_update.data(), null_value.get()));

    const auto maybe_prop = vertex_acc->GetProperty(property_id_to_update, memgraph::storage::View::NEW);
    ASSERT_TRUE(maybe_prop.has_value());
    EXPECT_EQ(*maybe_prop, memgraph::storage::PropertyValue{});
  }
  {
    SCOPED_TRACE("Add a property");
    static constexpr double numerical_value_to_set{3.5};
    MgpValuePtr value_to_set{
        EXPECT_MGP_NO_ERROR(mgp_value *, mgp_value_make_double, numerical_value_to_set, &this->memory)};
    ASSERT_NE(value_to_set, nullptr);
    EXPECT_SUCCESS(mgp_vertex_set_property(vertex.get(), property_to_set.data(), value_to_set.get()));
    const auto maybe_prop = vertex_acc->GetProperty(read_uncommited_accessor->NameToProperty(property_to_set),
                                                    memgraph::storage::View::NEW);
    ASSERT_TRUE(maybe_prop.has_value());
    EXPECT_EQ(*maybe_prop, memgraph::storage::PropertyValue{numerical_value_to_set});
  }
}

TYPED_TEST(MgpGraphTest, VertexAddLabel) {
  if (std::is_same<TypeParam, memgraph::storage::DiskStorage>::value) {
    // DiskStorage doesn't support READ_UNCOMMITTED isolation level
    return;
  }
  static constexpr std::string_view label = "test_label";
  memgraph::storage::Gid vertex_id{};
  {
    auto accessor = this->CreateDbAccessor(memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION);
    const auto vertex = accessor.InsertVertex();
    vertex_id = vertex.Gid();
    ASSERT_TRUE(accessor.Commit(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  mgp_graph graph = this->CreateGraph(memgraph::storage::View::NEW);
  MgpVertexPtr vertex{EXPECT_MGP_NO_ERROR(
      mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{vertex_id.AsInt()}, &this->memory)};
  EXPECT_SUCCESS(mgp_vertex_add_label(vertex.get(), mgp_label{label.data()}));

  auto check_label = [&]() {
    EXPECT_NE(EXPECT_MGP_NO_ERROR(int, mgp_vertex_has_label_named, vertex.get(), label.data()), 0);

    auto read_uncommited_accessor = this->storage->Access(
        memgraph::storage::StorageAccessType::WRITE, memgraph::storage::IsolationLevel::READ_UNCOMMITTED, std::nullopt);
    const auto maybe_vertex = read_uncommited_accessor->FindVertex(vertex_id, memgraph::storage::View::NEW);
    ASSERT_TRUE(maybe_vertex);
    const auto label_ids = maybe_vertex->Labels(memgraph::storage::View::NEW);
    ASSERT_TRUE(label_ids.has_value());
    EXPECT_EQ(label_ids->size(), 1);
    EXPECT_EQ((*label_ids)[0], read_uncommited_accessor->NameToLabel(label));
  };
  ASSERT_NO_FATAL_FAILURE(check_label());
  EXPECT_SUCCESS(mgp_vertex_add_label(vertex.get(), mgp_label{label.data()}));
  ASSERT_NO_FATAL_FAILURE(check_label());
}

TYPED_TEST(MgpGraphTest, VertexRemoveLabel) {
  if (std::is_same<TypeParam, memgraph::storage::DiskStorage>::value) {
    // DiskStorage doesn't support READ_UNCOMMITTED isolation level
    return;
  }
  static constexpr std::string_view label = "test_label";
  memgraph::storage::Gid vertex_id{};
  {
    auto accessor = this->CreateDbAccessor(memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION);
    auto vertex = accessor.InsertVertex();
    const auto result = vertex.AddLabel(accessor.NameToLabel(label));
    ASSERT_TRUE(result.has_value());
    ASSERT_TRUE(*result);
    vertex_id = vertex.Gid();
    ASSERT_TRUE(accessor.Commit(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  mgp_graph graph = this->CreateGraph(memgraph::storage::View::NEW);
  MgpVertexPtr vertex{EXPECT_MGP_NO_ERROR(
      mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{vertex_id.AsInt()}, &this->memory)};
  EXPECT_SUCCESS(mgp_vertex_remove_label(vertex.get(), mgp_label{label.data()}));

  auto check_label = [&]() {
    EXPECT_EQ(EXPECT_MGP_NO_ERROR(int, mgp_vertex_has_label_named, vertex.get(), label.data()), 0);

    auto read_uncommited_accessor = this->storage->Access(
        memgraph::storage::StorageAccessType::WRITE, memgraph::storage::IsolationLevel::READ_UNCOMMITTED, std::nullopt);
    const auto maybe_vertex = read_uncommited_accessor->FindVertex(vertex_id, memgraph::storage::View::NEW);
    ASSERT_TRUE(maybe_vertex);
    const auto label_ids = maybe_vertex->Labels(memgraph::storage::View::NEW);
    ASSERT_TRUE(label_ids.has_value());
    EXPECT_EQ(label_ids->size(), 0);
  };
  ASSERT_NO_FATAL_FAILURE(check_label());
  EXPECT_SUCCESS(mgp_vertex_remove_label(vertex.get(), mgp_label{label.data()}));
  ASSERT_NO_FATAL_FAILURE(check_label());
}

TYPED_TEST(MgpGraphTest, ModifyImmutableVertex) {
  static constexpr std::string_view label_to_remove{"label_to_remove"};
  memgraph::storage::Gid vertex_id{};
  {
    auto accessor = this->CreateDbAccessor(memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION);
    auto vertex = accessor.InsertVertex();
    vertex_id = vertex.Gid();
    ASSERT_TRUE(vertex.AddLabel(accessor.NameToLabel(label_to_remove)).has_value());
    ASSERT_TRUE(accessor.Commit(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  auto graph = this->CreateGraph(memgraph::storage::View::OLD);
  MgpVertexPtr vertex{EXPECT_MGP_NO_ERROR(
      mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{vertex_id.AsInt()}, &this->memory)};
  EXPECT_EQ(EXPECT_MGP_NO_ERROR(int, mgp_vertex_underlying_graph_is_mutable, vertex.get()), 0);

  EXPECT_EQ(mgp_vertex_add_label(vertex.get(), mgp_label{"label"}), mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);
  EXPECT_EQ(mgp_vertex_remove_label(vertex.get(), mgp_label{label_to_remove.data()}),
            mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);
  MgpValuePtr value{EXPECT_MGP_NO_ERROR(mgp_value *, mgp_value_make_int, 4, &this->memory)};
  EXPECT_EQ(mgp_vertex_set_property(vertex.get(), "property", value.get()), mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);
}

TYPED_TEST(MgpGraphTest, CreateDeleteEdge) {
  std::array<memgraph::storage::Gid, 2> vertex_ids{};
  {
    auto accessor = this->CreateDbAccessor(memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION);
    for (auto i = 0; i < 2; ++i) {
      vertex_ids[i] = accessor.InsertVertex().Gid();
    }
    ASSERT_TRUE(accessor.Commit(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  auto graph = this->CreateGraph();
  MgpVertexPtr from{EXPECT_MGP_NO_ERROR(
      mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{vertex_ids[0].AsInt()}, &this->memory)};
  MgpVertexPtr to{EXPECT_MGP_NO_ERROR(
      mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{vertex_ids[1].AsInt()}, &this->memory)};
  ASSERT_NE(from, nullptr);
  ASSERT_NE(to, nullptr);
  CheckEdgeCountBetween(from, to, 0);
  MgpEdgePtr edge{EXPECT_MGP_NO_ERROR(
      mgp_edge *, mgp_graph_create_edge, &graph, from.get(), to.get(), mgp_edge_type{"EDGE"}, &this->memory)};
  CheckEdgeCountBetween(from, to, 1);
  ASSERT_NE(edge, nullptr);
  EXPECT_SUCCESS(mgp_graph_delete_edge(&graph, edge.get()));
  CheckEdgeCountBetween(from, to, 0);
}

TYPED_TEST(MgpGraphTest, CreateDeleteEdgeWithImmutableGraph) {
  memgraph::storage::Gid from_id;
  memgraph::storage::Gid to_id;
  {
    auto accessor = this->CreateDbAccessor(memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION);
    auto from = accessor.InsertVertex();
    auto to = accessor.InsertVertex();
    from_id = from.Gid();
    to_id = to.Gid();
    ASSERT_TRUE(accessor.InsertEdge(&from, &to, accessor.NameToEdgeType("EDGE_TYPE_TO_REMOVE")).has_value());
    ASSERT_TRUE(accessor.Commit(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  auto graph = this->CreateGraph(memgraph::storage::View::OLD);
  MgpVertexPtr from{EXPECT_MGP_NO_ERROR(
      mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{from_id.AsInt()}, &this->memory)};
  MgpVertexPtr to{EXPECT_MGP_NO_ERROR(
      mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{to_id.AsInt()}, &this->memory)};
  ASSERT_NE(from, nullptr);
  ASSERT_NE(to, nullptr);
  CheckEdgeCountBetween(from, to, 1);
  mgp_edge *edge{nullptr};
  EXPECT_EQ(mgp_graph_create_edge(
                &graph, from.get(), to.get(), mgp_edge_type{"NEWLY_CREATED_EDGE_TYPE"}, &this->memory, &edge),
            mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);
  CheckEdgeCountBetween(from, to, 1);

  MgpEdgesIteratorPtr edges_it{
      EXPECT_MGP_NO_ERROR(mgp_edges_iterator *, mgp_vertex_iter_out_edges, from.get(), &this->memory)};
  auto *edge_from_it = EXPECT_MGP_NO_ERROR(mgp_edge *, mgp_edges_iterator_get, edges_it.get());
  ASSERT_NE(edge_from_it, nullptr);
  EXPECT_EQ(mgp_graph_delete_edge(&graph, edge_from_it), mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);
  MgpEdgePtr edge_copy_of_immutable{EXPECT_MGP_NO_ERROR(mgp_edge *, mgp_edge_copy, edge_from_it, &this->memory)};
  EXPECT_EQ(mgp_graph_delete_edge(&graph, edge_copy_of_immutable.get()), mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);
  CheckEdgeCountBetween(from, to, 1);
}

TYPED_TEST(MgpGraphTest, EdgeIsMutable) {
  const auto vertex_ids = this->CreateEdge();
  auto graph = this->CreateGraph();
  MgpEdgePtr edge{};
  ASSERT_NO_FATAL_FAILURE(this->GetFirstOutEdge(graph, vertex_ids[0], edge));
  EXPECT_NE(EXPECT_MGP_NO_ERROR(int, mgp_edge_underlying_graph_is_mutable, edge.get()), 0);
  graph.view = memgraph::storage::View::OLD;
  EXPECT_EQ(EXPECT_MGP_NO_ERROR(int, mgp_edge_underlying_graph_is_mutable, edge.get()), 0);
}

TYPED_TEST(MgpGraphTest, MutableFromTo) {
  memgraph::storage::Gid from_vertex_id{};
  {
    const auto vertex_ids = this->CreateEdge();
    from_vertex_id = vertex_ids[0];
  }
  auto check_edges_iterator = [this, from_vertex_id](const memgraph::storage::View view) {
    mgp_graph graph = this->CreateGraph(view);

    MgpEdgePtr edge{};
    ASSERT_NO_FATAL_FAILURE(this->GetFirstOutEdge(graph, from_vertex_id, edge));
    auto *from = EXPECT_MGP_NO_ERROR(mgp_vertex *, mgp_edge_get_from, edge.get());
    auto *to = EXPECT_MGP_NO_ERROR(mgp_vertex *, mgp_edge_get_from, edge.get());
    auto check_is_mutable = [&edge, from, to](bool is_mutable) {
      EXPECT_EQ(EXPECT_MGP_NO_ERROR(int, mgp_edge_underlying_graph_is_mutable, edge.get()) != 0, is_mutable);
      EXPECT_EQ(EXPECT_MGP_NO_ERROR(int, mgp_vertex_underlying_graph_is_mutable, from) != 0, is_mutable);
      EXPECT_EQ(EXPECT_MGP_NO_ERROR(int, mgp_vertex_underlying_graph_is_mutable, to) != 0, is_mutable);
    };
    if (view == memgraph::storage::View::NEW) {
      check_is_mutable(true);
    } else {
      check_is_mutable(false);
    }
  };
  {
    SCOPED_TRACE("View::OLD");
    check_edges_iterator(memgraph::storage::View::OLD);
  }
  {
    SCOPED_TRACE("View::NEW");
    check_edges_iterator(memgraph::storage::View::NEW);
  }
}

TYPED_TEST(MgpGraphTest, EdgesIterator) {
  memgraph::storage::Gid from_vertex_id{};
  {
    const auto vertex_ids = this->CreateEdge();
    from_vertex_id = vertex_ids[0];
  }
  auto check_edges_iterator = [this, from_vertex_id](const memgraph::storage::View view) {
    mgp_graph graph = this->CreateGraph(view);

    MgpVertexPtr from{EXPECT_MGP_NO_ERROR(
        mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{from_vertex_id.AsInt()}, &this->memory)};
    MgpEdgesIteratorPtr iter{
        EXPECT_MGP_NO_ERROR(mgp_edges_iterator *, mgp_vertex_iter_out_edges, from.get(), &this->memory)};
    auto *edge = EXPECT_MGP_NO_ERROR(mgp_edge *, mgp_edges_iterator_get, iter.get());
    auto check_is_mutable = [&edge, &iter](bool is_mutable) {
      EXPECT_EQ(EXPECT_MGP_NO_ERROR(int, mgp_edges_iterator_underlying_graph_is_mutable, iter.get()) != 0, is_mutable);
      EXPECT_EQ(EXPECT_MGP_NO_ERROR(int, mgp_edge_underlying_graph_is_mutable, edge) != 0, is_mutable);
    };
    if (view == memgraph::storage::View::NEW) {
      check_is_mutable(true);
    } else {
      check_is_mutable(false);
    }
  };
  {
    SCOPED_TRACE("View::OLD");
    check_edges_iterator(memgraph::storage::View::OLD);
  }
  {
    SCOPED_TRACE("View::NEW");
    check_edges_iterator(memgraph::storage::View::NEW);
  }
}

namespace {
/// (type name, edge id) of every edge the iterator returns. The id makes an edge returned twice visible even when
/// another edge of the same type is missing.
using TypedEdges = std::multiset<std::pair<std::string, int64_t>>;

TypedEdges EdgesOf(mgp_edges_iterator *iter) {
  TypedEdges edges;
  if (iter == nullptr) {
    ADD_FAILURE() << "no iterator";
    return edges;
  }
  for (auto *edge = EXPECT_MGP_NO_ERROR(mgp_edge *, mgp_edges_iterator_get, iter); edge != nullptr;
       edge = EXPECT_MGP_NO_ERROR(mgp_edge *, mgp_edges_iterator_next, iter)) {
    edges.emplace(EXPECT_MGP_NO_ERROR(mgp_edge_type, mgp_edge_get_type, edge).name,
                  EXPECT_MGP_NO_ERROR(mgp_edge_id, mgp_edge_get_id, edge).as_int);
  }
  return edges;
}

MgpEdgesIteratorPtr AllEdges(mgp_vertex *v, bool in, mgp_memory *memory) {
  return MgpEdgesIteratorPtr{in ? EXPECT_MGP_NO_ERROR(mgp_edges_iterator *, mgp_vertex_iter_in_edges, v, memory)
                                : EXPECT_MGP_NO_ERROR(mgp_edges_iterator *, mgp_vertex_iter_out_edges, v, memory)};
}

MgpEdgesIteratorPtr EdgesByTypes(mgp_vertex *v, bool in, std::vector<mgp_edge_type> const &types, mgp_memory *memory) {
  mgp_edges_iterator *iter = nullptr;
  const auto error = in ? mgp_vertex_iter_in_edges_by_types(v, types.data(), types.size(), memory, &iter)
                        : mgp_vertex_iter_out_edges_by_types(v, types.data(), types.size(), memory, &iter);
  EXPECT_EQ(error, mgp_error::MGP_ERROR_NO_ERROR);
  return MgpEdgesIteratorPtr{iter};
}

TypedEdges OfTypes(TypedEdges const &all, std::set<std::string> const &wanted) {
  TypedEdges kept;
  for (auto const &edge : all) {
    if (wanted.contains(edge.first)) kept.insert(edge);
  }
  return kept;
}

std::multiset<std::string> TypeNames(TypedEdges const &edges) {
  std::multiset<std::string> names;
  for (auto const &[name, id] : edges) names.insert(name);
  return names;
}

std::set<std::string> CachedEdgeTypeNames(mgp_graph const &graph) {
  std::set<std::string> names;
  if (graph.edge_type_cache) {
    for (auto const &cached : *graph.edge_type_cache) names.insert(cached.name.data());
  }
  return names;
}
}  // namespace

TYPED_TEST(MgpGraphTest, EdgesIteratorByTypes) {
  // When the transaction starts, a has edges A, B and LONG to b, LONG being a name too long to be remembered. The
  // transaction then adds a second B edge and removes the LONG one, so View::OLD and View::NEW read different edges,
  // as a's out-edges and as b's in-edges. Each typed read is compared with the plain iterator's edges filtered to the
  // same types, and comes before the plain read.
  const std::string long_name = "A_TYPE_NAME_TOO_LONG_TO_BE_REMEMBERED";
  std::array<memgraph::storage::Gid, 2> ids{};
  memgraph::storage::Gid a_edge{};
  memgraph::storage::Gid long_edge{};
  {
    auto accessor = this->CreateDbAccessor(memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION);
    ids = {accessor.InsertVertex().Gid(), accessor.InsertVertex().Gid()};
    auto a = accessor.FindVertex(ids[0], memgraph::storage::View::NEW);
    auto b = accessor.FindVertex(ids[1], memgraph::storage::View::NEW);
    auto inserted_a = accessor.InsertEdge(&a.value(), &b.value(), accessor.NameToEdgeType("A"));
    ASSERT_TRUE(inserted_a.has_value());
    a_edge = inserted_a->Gid();
    ASSERT_TRUE(accessor.InsertEdge(&a.value(), &b.value(), accessor.NameToEdgeType("B")).has_value());
    auto edge = accessor.InsertEdge(&a.value(), &b.value(), accessor.NameToEdgeType(long_name));
    ASSERT_TRUE(edge.has_value());
    long_edge = edge->Gid();
    ASSERT_FALSE(!accessor.Commit(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  for (const bool in : {false, true}) {
    SCOPED_TRACE(in ? "first read of b's in-edges" : "first read of a's out-edges");
    // A new transaction for each, so on disk the typed read is the one that loads the vertex's edges.
    mgp_graph graph = this->CreateGraph(memgraph::storage::View::OLD);
    MgpVertexPtr v{EXPECT_MGP_NO_ERROR(
        mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{ids[in ? 1 : 0].AsInt()}, &this->memory)};
    ASSERT_NE(v, nullptr);
    const auto a_only = EdgesOf(EdgesByTypes(v.get(), in, {{"A"}}, &this->memory).get());
    const auto all = EdgesOf(AllEdges(v.get(), in, &this->memory).get());
    ASSERT_EQ(TypeNames(all), (std::multiset<std::string>{"A", "B", long_name}));
    EXPECT_EQ(a_only, (TypedEdges{{"A", a_edge.AsInt()}}));
    EXPECT_EQ(a_only, OfTypes(all, {"A"}));
  }
  auto &dba = this->CreateDbAccessor(memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION);
  {
    auto a = dba.FindVertex(ids[0], memgraph::storage::View::NEW);
    auto b = dba.FindVertex(ids[1], memgraph::storage::View::NEW);
    ASSERT_TRUE(dba.InsertEdge(&a.value(), &b.value(), dba.NameToEdgeType("B")).has_value());
    auto out_edges = a->OutEdges(memgraph::storage::View::NEW);
    ASSERT_TRUE(out_edges.has_value());
    std::optional<memgraph::query::EdgeAccessor> edge;
    for (auto candidate : out_edges->edges) {
      if (candidate.Gid() == long_edge) edge = candidate;
    }
    ASSERT_TRUE(edge.has_value());
    ASSERT_TRUE(dba.RemoveEdge(&*edge).has_value());
  }
  for (const auto view : {memgraph::storage::View::OLD, memgraph::storage::View::NEW}) {
    for (const bool in : {false, true}) {
      SCOPED_TRACE(std::string{view == memgraph::storage::View::OLD ? "View::OLD, " : "View::NEW, "} +
                   (in ? "in-edges of b" : "out-edges of a"));
      auto graph = mgp_graph{.impl = &dba, .view = view, .ctx = nullptr, .storage_mode = dba.GetStorageMode()};
      MgpVertexPtr v{EXPECT_MGP_NO_ERROR(
          mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{ids[in ? 1 : 0].AsInt()}, &this->memory)};
      ASSERT_NE(v, nullptr);
      auto by_types = [&](std::vector<mgp_edge_type> const &types) {
        return EdgesOf(EdgesByTypes(v.get(), in, types, &this->memory).get());
      };
      // One buffer passed with "A", then with "B", and changed back before the second iterator is read: neither
      // the call nor the iterator may keep the caller's name.
      std::string reused{"A"};
      const auto a_from_buffer = by_types({{reused.c_str()}});
      reused = "B";
      auto b_iterator = EdgesByTypes(v.get(), in, {{reused.c_str()}}, &this->memory);
      reused = "A";
      const auto b_from_buffer = EdgesOf(b_iterator.get());
      const auto a_and_long = by_types({{"A"}, {long_name.c_str()}});
      const auto b_twice = by_types({{"B"}, {"B"}});
      const auto every_type = by_types({{"A"}, {"B"}, {long_name.c_str()}});
      const auto unknown = by_types({{"NO_SUCH_TYPE"}});
      const auto a_and_unknown = by_types({{"A"}, {"NO_SUCH_TYPE"}});
      const auto unknown_and_a = by_types({{"NO_SUCH_TYPE"}, {"A"}});
      const auto all = EdgesOf(AllEdges(v.get(), in, &this->memory).get());
      ASSERT_EQ(TypeNames(all),
                (view == memgraph::storage::View::OLD ? std::multiset<std::string>{"A", "B", long_name}
                                                      : std::multiset<std::string>{"A", "B", "B"}))
          << "the views must differ for this test to tell them apart";
      EXPECT_EQ(a_from_buffer, OfTypes(all, {"A"}));
      EXPECT_EQ(b_from_buffer, OfTypes(all, {"B"}));
      EXPECT_EQ(a_and_long, OfTypes(all, {"A", long_name}));
      EXPECT_EQ(b_twice, OfTypes(all, {"B"})) << "a repeated type must not repeat edges";
      EXPECT_EQ(every_type, all);
      EXPECT_TRUE(unknown.empty());
      EXPECT_EQ(a_and_unknown, OfTypes(all, {"A"}));
      EXPECT_EQ(unknown_and_a, OfTypes(all, {"A"}));
      EXPECT_FALSE(dba.NameToEdgeTypeIfExists("NO_SUCH_TYPE").has_value()) << "a read must not register a name";
      EXPECT_EQ(CachedEdgeTypeNames(graph), (std::set<std::string>{"A", "B"}))
          << "the short names the database has are remembered for the rest of the call";
    }
  }
}

TYPED_TEST(MgpGraphTest, EdgesIteratorByTypesArguments) {
  const auto ids = this->CreateEdge();
  for (const bool in : {false, true}) {
    SCOPED_TRACE(in ? "in-edges" : "out-edges");
    mgp_graph graph = this->CreateGraph(memgraph::storage::View::NEW);
    MgpVertexPtr v{EXPECT_MGP_NO_ERROR(
        mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{ids[in ? 1 : 0].AsInt()}, &this->memory)};
    ASSERT_NE(v, nullptr);
    {
      SCOPED_TRACE("more names than the call remembers, the matching one asked for last and for the first time");
      std::vector<std::string> names;
      for (int i = 0; i < 20; ++i) names.push_back("UNUSED_" + std::to_string(i));
      names.emplace_back("EDGE");
      // Only names the database has are remembered.
      for (auto const &name : names) std::get<memgraph::query::DbAccessor *>(graph.impl)->NameToEdgeType(name);
      std::vector<mgp_edge_type> types;
      for (auto const &name : names) types.push_back({name.c_str()});
      const auto found = EdgesOf(EdgesByTypes(v.get(), in, types, &this->memory).get());
      EXPECT_EQ(found, EdgesOf(AllEdges(v.get(), in, &this->memory).get()));
      ASSERT_TRUE(graph.edge_type_cache.has_value());
      EXPECT_EQ(graph.edge_type_cache->size(), mgp_graph::kMaxCachedEdgeTypes);
      EXPECT_FALSE(CachedEdgeTypeNames(graph).contains("EDGE"));
      EXPECT_EQ(EdgesOf(EdgesByTypes(v.get(), in, {{"EDGE"}}, &this->memory).get()), found)
          << "a name past the limit is looked up again";
    }
    {
      SCOPED_TRACE("names of 27 and 28 bytes");
      mgp_graph fresh = this->CreateGraph(memgraph::storage::View::NEW);
      MgpVertexPtr w{EXPECT_MGP_NO_ERROR(
          mgp_vertex *, mgp_graph_get_vertex_by_id, &fresh, mgp_vertex_id{ids[in ? 1 : 0].AsInt()}, &this->memory)};
      ASSERT_NE(w, nullptr);
      const std::string fits(27, 'F');
      const std::string too_long(28, 'L');
      auto *dba = std::get<memgraph::query::DbAccessor *>(fresh.impl);
      dba->NameToEdgeType(fits);
      dba->NameToEdgeType(too_long);
      EXPECT_TRUE(
          EdgesOf(EdgesByTypes(w.get(), in, {{fits.c_str()}, {too_long.c_str()}}, &this->memory).get()).empty());
      EXPECT_EQ(CachedEdgeTypeNames(fresh), std::set<std::string>{fits});
    }
    mgp_edges_iterator *iter = nullptr;
    const mgp_edge_type null_name{nullptr};
    const mgp_edge_type edge_type{"EDGE"};
    // No types, a NULL list, a NULL name: the storage would read an empty list as every type, so it is refused.
    for (auto [types, num_types] : {std::pair{static_cast<const mgp_edge_type *>(nullptr), size_t{0}},
                                    std::pair{&edge_type, size_t{0}},
                                    std::pair{static_cast<const mgp_edge_type *>(nullptr), size_t{1}},
                                    std::pair{&null_name, size_t{1}}}) {
      const auto error = in ? mgp_vertex_iter_in_edges_by_types(v.get(), types, num_types, &this->memory, &iter)
                            : mgp_vertex_iter_out_edges_by_types(v.get(), types, num_types, &this->memory, &iter);
      EXPECT_EQ(error, mgp_error::MGP_ERROR_INVALID_ARGUMENT);
    }
  }
  {
    SCOPED_TRACE("a type created after the call asked for it");
    mgp_graph graph = this->CreateGraph(memgraph::storage::View::NEW);
    MgpVertexPtr from{EXPECT_MGP_NO_ERROR(
        mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{ids[0].AsInt()}, &this->memory)};
    MgpVertexPtr to{EXPECT_MGP_NO_ERROR(
        mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{ids[1].AsInt()}, &this->memory)};
    ASSERT_NE(from, nullptr);
    ASSERT_NE(to, nullptr);
    // The same graph asks from both ends before and after the edge exists.
    const auto ends = {std::pair{from.get(), false}, std::pair{to.get(), true}};
    for (auto const &[v, in] : ends) {
      EXPECT_TRUE(EdgesOf(EdgesByTypes(v, in, {{"CREATED_LATER"}}, &this->memory).get()).empty());
    }
    MgpEdgePtr edge{EXPECT_MGP_NO_ERROR(mgp_edge *,
                                        mgp_graph_create_edge,
                                        &graph,
                                        from.get(),
                                        to.get(),
                                        mgp_edge_type{"CREATED_LATER"},
                                        &this->memory)};
    ASSERT_NE(edge, nullptr);
    const TypedEdges created{{"CREATED_LATER", EXPECT_MGP_NO_ERROR(mgp_edge_id, mgp_edge_get_id, edge.get()).as_int}};
    for (auto const &[v, in] : ends) {
      EXPECT_EQ(EdgesOf(EdgesByTypes(v, in, {{"CREATED_LATER"}}, &this->memory).get()), created);
    }
  }
}

TYPED_TEST(MgpGraphTest, EdgesIteratorByTypesOnDeletedVertex) {
  std::array<memgraph::storage::Gid, 2> ids{};
  {
    auto accessor = this->CreateDbAccessor(memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION);
    ids = {accessor.InsertVertex().Gid(), accessor.InsertVertex().Gid()};
    ASSERT_FALSE(!accessor.Commit(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  mgp_graph graph = this->CreateGraph(memgraph::storage::View::NEW);
  // A handle the procedure held before deleting the vertex, and the handle a deletion returns, which may still read
  // the deleted vertex (triggers get those). Reading their edges is refused, typed or not.
  MgpVertexPtr held{EXPECT_MGP_NO_ERROR(
      mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{ids[0].AsInt()}, &this->memory)};
  ASSERT_NE(held, nullptr);
  ASSERT_EQ(mgp_graph_delete_vertex(&graph, held.get()), mgp_error::MGP_ERROR_NO_ERROR);
  auto *dba = std::get<memgraph::query::DbAccessor *>(graph.impl);
  auto other = dba->FindVertex(ids[1], memgraph::storage::View::NEW);
  ASSERT_TRUE(other.has_value());
  auto removed = dba->RemoveVertex(&*other);
  ASSERT_TRUE(removed.has_value() && removed->has_value());
  mgp_vertex returned{**removed, &graph, memgraph::utils::NewDeleteResource()};
  const mgp_edge_type a_type{"A"};
  for (auto *v : {held.get(), &returned}) {
    SCOPED_TRACE(v == held.get() ? "held handle" : "handle returned by the deletion");
    for (const bool in : {false, true}) {
      SCOPED_TRACE(in ? "in-edges" : "out-edges");
      mgp_edges_iterator *iter = nullptr;
      const auto plain =
          in ? mgp_vertex_iter_in_edges(v, &this->memory, &iter) : mgp_vertex_iter_out_edges(v, &this->memory, &iter);
      ASSERT_EQ(plain, mgp_error::MGP_ERROR_DELETED_OBJECT);
      const auto typed = in ? mgp_vertex_iter_in_edges_by_types(v, &a_type, 1, &this->memory, &iter)
                            : mgp_vertex_iter_out_edges_by_types(v, &a_type, 1, &this->memory, &iter);
      EXPECT_EQ(typed, plain);
    }
  }
}

TYPED_TEST(MgpGraphTest, EdgesIteratorByTypesInProjectedSubgraph) {
  auto &dba = this->CreateDbAccessor(memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION);
  auto a = dba.InsertVertex();
  auto b = dba.InsertVertex();
  auto edge_a = dba.InsertEdge(&a, &b, dba.NameToEdgeType("A"));
  auto edge_b = dba.InsertEdge(&a, &b, dba.NameToEdgeType("B"));
  ASSERT_TRUE(edge_a.has_value() && edge_b.has_value());
  ASSERT_TRUE(dba.InsertEdge(&a, &b, dba.NameToEdgeType("B")).has_value());
  // The projection keeps the A edge and one of the two B edges.
  memgraph::query::Graph projected(memgraph::utils::NewDeleteResource());
  projected.InsertVertex(a);
  projected.InsertVertex(b);
  projected.InsertEdge(*edge_a);
  projected.InsertEdge(*edge_b);
  memgraph::query::SubgraphDbAccessor subgraph(dba, &projected);
  auto graph = mgp_graph{
      .impl = &subgraph, .view = memgraph::storage::View::NEW, .ctx = nullptr, .storage_mode = dba.GetStorageMode()};
  // a's out-edges and b's in-edges are the same three edges.
  for (auto const &[vertex, in] : {std::pair{a.Gid(), false}, std::pair{b.Gid(), true}}) {
    SCOPED_TRACE(in ? "in-edges of b" : "out-edges of a");
    MgpVertexPtr v{EXPECT_MGP_NO_ERROR(
        mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{vertex.AsInt()}, &this->memory)};
    ASSERT_NE(v, nullptr);
    const auto b_only = EdgesOf(EdgesByTypes(v.get(), in, {{"B"}}, &this->memory).get());
    const auto a_and_b = EdgesOf(EdgesByTypes(v.get(), in, {{"A"}, {"B"}}, &this->memory).get());
    const auto all = EdgesOf(AllEdges(v.get(), in, &this->memory).get());
    ASSERT_EQ(all, (TypedEdges{{"A", edge_a->Gid().AsInt()}, {"B", edge_b->Gid().AsInt()}}));
    EXPECT_EQ(b_only, OfTypes(all, {"B"})) << "the B edge outside the projection must stay out";
    EXPECT_EQ(a_and_b, all);
  }
}

TYPED_TEST(MgpGraphTest, EdgesIteratorByTypesInVirtualGraph) {
  auto &dba = this->CreateDbAccessor(memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION);
  memgraph::query::VirtualGraph vg(memgraph::utils::NewDeleteResource());
  const auto &n1 = vg.InsertNode(memgraph::query::VirtualNode({}, {}));
  const auto &n2 = vg.InsertNode(memgraph::query::VirtualNode({}, {}));
  const auto &n3 = vg.InsertNode(memgraph::query::VirtualNode({}, {}));
  const auto s1 = vg.FindNode(n1.Gid());
  const auto s2 = vg.FindNode(n2.Gid());
  const auto s3 = vg.FindNode(n3.Gid());
  vg.InsertEdgeIfNew(memgraph::query::VirtualEdge(s1, s2, "A"));
  vg.InsertEdgeIfNew(memgraph::query::VirtualEdge(s1, s2, "B"));
  vg.InsertEdgeIfNew(memgraph::query::VirtualEdge(s1, s3, "B"));
  vg.InsertEdgeIfNew(memgraph::query::VirtualEdge(s1, s3, "C"));
  memgraph::query::VirtualGraphDbAccessor vg_acc(dba, &vg);
  auto graph = mgp_graph{.impl = &vg_acc,
                         .view = memgraph::storage::View::NEW,
                         .ctx = nullptr,
                         .storage_mode = memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL};
  // n1's four out-edges, and n3's two in-edges.
  for (auto const &[node, in] : {std::pair{n1.Gid(), false}, std::pair{n3.Gid(), true}}) {
    SCOPED_TRACE(in ? "in-edges of n3" : "out-edges of n1");
    MgpVertexPtr v{EXPECT_MGP_NO_ERROR(
        mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{node.AsInt()}, &this->memory)};
    ASSERT_NE(v, nullptr);
    ASSERT_TRUE(v->IsVirtual());
    auto by_types = [&](std::vector<mgp_edge_type> const &types) {
      return EdgesOf(EdgesByTypes(v.get(), in, types, &this->memory).get());
    };
    const auto b_only = by_types({{"B"}});
    const auto a_and_c = by_types({{"A"}, {"C"}});
    const auto b_twice = by_types({{"B"}, {"B"}});
    const auto every_type = by_types({{"A"}, {"B"}, {"C"}});
    const auto unknown = by_types({{"NO_SUCH_TYPE"}});
    const auto all = EdgesOf(AllEdges(v.get(), in, &this->memory).get());
    ASSERT_EQ(all.size(), in ? 2 : 4);
    EXPECT_EQ(b_only, OfTypes(all, {"B"}));
    EXPECT_EQ(a_and_c, OfTypes(all, {"A", "C"}));
    EXPECT_EQ(b_twice, OfTypes(all, {"B"}));
    EXPECT_EQ(every_type, all);
    EXPECT_TRUE(unknown.empty());
  }
}

TYPED_TEST(MgpGraphTest, EdgeSetProperty) {
  if (std::is_same<TypeParam, memgraph::storage::DiskStorage>::value) {
    // DiskStorage doesn't support READ_UNCOMMITTED isolation level
    return;
  }
  static constexpr std::string_view property_to_update{"to_update"};
  static constexpr std::string_view property_to_set{"to_set"};

  memgraph::storage::Gid from_vertex_id{};
  auto get_edge = [&from_vertex_id](memgraph::storage::Storage::Accessor *accessor) -> memgraph::storage::EdgeAccessor {
    auto from = accessor->FindVertex(from_vertex_id, memgraph::storage::View::NEW);
    // An expansion hands back the vertex's own triples and builds an accessor when one is looked
    // at, so there is nothing to take a reference to the front of.
    return from->OutEdges(memgraph::storage::View::NEW).value().edges.At(0);
  };
  {
    const auto vertex_ids = this->CreateEdge();
    from_vertex_id = vertex_ids[0];
    auto accessor = this->storage->Access(memgraph::storage::StorageAccessType::WRITE,
                                          memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION,
                                          std::nullopt);
    auto edge = get_edge(accessor.get());
    const auto result =
        edge.SetProperty(accessor->NameToProperty(property_to_update), memgraph::storage::PropertyValue(42));
    ASSERT_TRUE(result.has_value());
    ASSERT_TRUE(accessor->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto read_uncommited_accessor = this->storage->Access(
      memgraph::storage::StorageAccessType::WRITE, memgraph::storage::IsolationLevel::READ_UNCOMMITTED, std::nullopt);

  mgp_graph graph = this->CreateGraph(memgraph::storage::View::NEW);
  MgpEdgePtr edge;
  ASSERT_NO_FATAL_FAILURE(this->GetFirstOutEdge(graph, from_vertex_id, edge));
  const auto edge_acc = get_edge(read_uncommited_accessor.get());

  const auto property_id_to_update = read_uncommited_accessor->NameToProperty(property_to_update);

  {
    SCOPED_TRACE("Update the property");
    static constexpr int64_t numerical_value_to_update_to{69};
    MgpValuePtr value_to_update_to{
        EXPECT_MGP_NO_ERROR(mgp_value *, mgp_value_make_int, numerical_value_to_update_to, &this->memory)};
    ASSERT_NE(value_to_update_to, nullptr);
    EXPECT_SUCCESS(mgp_edge_set_property(edge.get(), property_to_update.data(), value_to_update_to.get()));

    const auto maybe_prop = edge_acc.GetProperty(property_id_to_update, memgraph::storage::View::NEW);
    ASSERT_TRUE(maybe_prop.has_value());
    EXPECT_EQ(*maybe_prop, memgraph::storage::PropertyValue{numerical_value_to_update_to});
  }
  {
    SCOPED_TRACE("Remove the property");
    MgpValuePtr null_value{EXPECT_MGP_NO_ERROR(mgp_value *, mgp_value_make_null, &this->memory)};
    ASSERT_NE(null_value, nullptr);
    EXPECT_SUCCESS(mgp_edge_set_property(edge.get(), property_to_update.data(), null_value.get()));

    const auto maybe_prop = edge_acc.GetProperty(property_id_to_update, memgraph::storage::View::NEW);
    ASSERT_TRUE(maybe_prop.has_value());
    EXPECT_EQ(*maybe_prop, memgraph::storage::PropertyValue{});
  }
  {
    SCOPED_TRACE("Add a property");
    static constexpr double numerical_value_to_set{3.5};
    MgpValuePtr value_to_set{
        EXPECT_MGP_NO_ERROR(mgp_value *, mgp_value_make_double, numerical_value_to_set, &this->memory)};
    ASSERT_NE(value_to_set, nullptr);
    EXPECT_SUCCESS(mgp_edge_set_property(edge.get(), property_to_set.data(), value_to_set.get()));
    const auto maybe_prop =
        edge_acc.GetProperty(read_uncommited_accessor->NameToProperty(property_to_set), memgraph::storage::View::NEW);
    ASSERT_TRUE(maybe_prop.has_value());
    EXPECT_EQ(*maybe_prop, memgraph::storage::PropertyValue{numerical_value_to_set});
  }
}

TYPED_TEST(MgpGraphTest, EdgeSetPropertyWithImmutableGraph) {
  memgraph::storage::Gid from_vertex_id{};
  {
    const auto vertex_ids = this->CreateEdge();
    from_vertex_id = vertex_ids[0];
  }
  auto graph = this->CreateGraph(memgraph::storage::View::OLD);
  MgpEdgePtr edge;
  ASSERT_NO_FATAL_FAILURE(this->GetFirstOutEdge(graph, from_vertex_id, edge));
  MgpValuePtr value{EXPECT_MGP_NO_ERROR(mgp_value *, mgp_value_make_int, 65, &this->memory)};
  EXPECT_EQ(EXPECT_MGP_NO_ERROR(int, mgp_edge_underlying_graph_is_mutable, edge.get()), 0);
  EXPECT_EQ(mgp_edge_set_property(edge.get(), "property", value.get()), mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);
}

TYPED_TEST(MgpGraphTest, VirtualOnlyScopeHidesRealVerticesAndEdges) {
  auto &dba = this->CreateDbAccessor(memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION);
  auto v1 = dba.InsertVertex();
  auto v2 = dba.InsertVertex();
  ASSERT_TRUE(dba.InsertEdge(&v1, &v2, dba.NameToEdgeType("REAL")).has_value());

  memgraph::query::VirtualGraph vg(memgraph::utils::NewDeleteResource());
  const auto synth1 = vg.InsertNode(memgraph::query::VirtualNode({"V1"}, {})).Gid();
  vg.InsertNode(memgraph::query::VirtualNode({"V2"}, {}));

  memgraph::query::VirtualGraphDbAccessor vg_acc(dba, &vg);
  auto graph = mgp_graph{.impl = &vg_acc,
                         .view = memgraph::storage::View::NEW,
                         .ctx = nullptr,
                         .storage_mode = memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL};

  size_t vcount = 0;
  size_t ecount = 0;
  EXPECT_SUCCESS(mgp_graph_approximate_vertex_count(&graph, &vcount));
  EXPECT_SUCCESS(mgp_graph_approximate_edge_count(&graph, &ecount));
  EXPECT_EQ(vcount, 2);
  EXPECT_EQ(ecount, 0);

  MgpVertexPtr by_real{EXPECT_MGP_NO_ERROR(
      mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{v1.Gid().AsInt()}, &this->memory)};
  EXPECT_EQ(by_real, nullptr);
  MgpVertexPtr by_synth{EXPECT_MGP_NO_ERROR(
      mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{synth1.AsInt()}, &this->memory)};
  ASSERT_NE(by_synth, nullptr);
  EXPECT_TRUE(by_synth->IsVirtual());

  auto *it = EXPECT_MGP_NO_ERROR(mgp_vertices_iterator *, mgp_graph_iter_vertices, &graph, &this->memory);
  auto *first = EXPECT_MGP_NO_ERROR(mgp_vertex *, mgp_vertices_iterator_get, it);
  ASSERT_NE(first, nullptr);
  EXPECT_TRUE(first->IsVirtual());
  auto *second = EXPECT_MGP_NO_ERROR(mgp_vertex *, mgp_vertices_iterator_next, it);
  ASSERT_NE(second, nullptr);
  EXPECT_TRUE(second->IsVirtual());
  EXPECT_EQ(EXPECT_MGP_NO_ERROR(mgp_vertex *, mgp_vertices_iterator_next, it), nullptr);
  mgp_vertices_iterator_destroy(it);
}

TYPED_TEST(MgpGraphTest, RealEntitiesReportNotVirtual) {
  const auto vertex_ids = this->CreateEdge();
  auto graph = this->CreateGraph();

  MgpVertexPtr v{EXPECT_MGP_NO_ERROR(
      mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{vertex_ids[0].AsInt()}, &this->memory)};
  ASSERT_NE(v, nullptr);
  EXPECT_FALSE(v->IsVirtual());

  MgpEdgePtr e;
  ASSERT_NO_FATAL_FAILURE(this->GetFirstOutEdge(graph, vertex_ids[0], e));
  EXPECT_FALSE(e->IsVirtual());
}

TYPED_TEST(MgpGraphTest, VirtualGraphRejectsMutations) {
  auto &dba = this->CreateDbAccessor(memgraph::storage::IsolationLevel::SNAPSHOT_ISOLATION);
  memgraph::query::VirtualGraph vg(memgraph::utils::NewDeleteResource());
  const auto synth_gid = vg.InsertNode(memgraph::query::VirtualNode({}, {})).Gid();
  memgraph::query::VirtualGraphDbAccessor vg_acc(dba, &vg);
  mgp_graph graph{.impl = &vg_acc,
                  .view = memgraph::storage::View::NEW,
                  .ctx = nullptr,
                  .storage_mode = memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL};

  EXPECT_EQ(EXPECT_MGP_NO_ERROR(int, mgp_graph_is_mutable, &graph), 0);

  mgp_vertex *raw_vertex{};
  EXPECT_EQ(mgp_graph_create_vertex(&graph, &this->memory, &raw_vertex), mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);

  MgpVertexPtr v{EXPECT_MGP_NO_ERROR(
      mgp_vertex *, mgp_graph_get_vertex_by_id, &graph, mgp_vertex_id{synth_gid.AsInt()}, &this->memory)};
  ASSERT_NE(v, nullptr);
  MgpValuePtr value{EXPECT_MGP_NO_ERROR(mgp_value *, mgp_value_make_int, 42, &this->memory)};
  EXPECT_EQ(mgp_vertex_set_property(v.get(), "x", value.get()), mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);

  int int_result = 0;
  EXPECT_EQ(mgp_create_label_index(&graph, "L", &int_result), mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);
  EXPECT_EQ(mgp_drop_label_index(&graph, "L", &int_result), mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);
  EXPECT_EQ(mgp_create_label_property_index(&graph, "L", "p", &int_result), mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);
  EXPECT_EQ(mgp_create_existence_constraint(&graph, "L", "p", &int_result), mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);
  EXPECT_EQ(mgp_create_vertex_property_index(&graph, "p", &int_result), mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);
  EXPECT_EQ(mgp_drop_vertex_property_index(&graph, "p", &int_result), mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);
  EXPECT_EQ(mgp_graph_has_text_index(&graph, "idx", &int_result), mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);

  mgp_list *list_result = nullptr;
  EXPECT_EQ(mgp_list_all_label_indices(&graph, &this->memory, &list_result), mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);
  EXPECT_EQ(mgp_list_all_vertex_property_indices(&graph, &this->memory, &list_result),
            mgp_error::MGP_ERROR_IMMUTABLE_OBJECT);
}

TYPED_TEST(MgpGraphTest, GetStartTimestamp) {
  mgp_graph graph = this->CreateGraph();
  int64_t start_ts{0};
  EXPECT_SUCCESS(mgp_graph_get_start_timestamp(&graph, &start_ts));
  // Repeated calls must return the same value — the per-query identifier is
  // stable for the lifetime of the accessor.
  int64_t start_ts_again{0};
  EXPECT_SUCCESS(mgp_graph_get_start_timestamp(&graph, &start_ts_again));
  EXPECT_EQ(start_ts, start_ts_again);
}

// A procedure that declared it needs no graph is still handed one, because not handing it one would
// change what its callback is passed and so break the module ABI. Every route through that stand-in has
// to report rather than read through nothing, and the routes are not all the same: most of the C API
// reads the variant directly to tell the three accessor kinds apart, and never touches the accessor
// whose own check would have caught this.
TYPED_TEST(MgpGraphTest, GraphlessGraphRefusesEveryRouteToTheGraph) {
  mgp_graph graph = this->CreateGraphlessGraph();

  // Through the accessor.
  int64_t start_ts{0};
  EXPECT_EQ(mgp_graph_get_start_timestamp(&graph, &start_ts), mgp_error::MGP_ERROR_LOGIC_ERROR);

  // Through the variant, which is the wider set.
  mgp_vertex *vertex{nullptr};
  EXPECT_EQ(mgp_graph_get_vertex_by_id(&graph, mgp_vertex_id{0}, &this->memory, &vertex),
            mgp_error::MGP_ERROR_LOGIC_ERROR);
  mgp_vertices_iterator *vertices{nullptr};
  EXPECT_EQ(mgp_graph_iter_vertices(&graph, &this->memory, &vertices), mgp_error::MGP_ERROR_LOGIC_ERROR);
  size_t count{0};
  EXPECT_EQ(mgp_graph_approximate_vertex_count(&graph, &count), mgp_error::MGP_ERROR_LOGIC_ERROR);

  // Writing through it is refused by the same check rather than by mutability.
  mgp_vertex *created{nullptr};
  EXPECT_EQ(mgp_graph_create_vertex(&graph, &this->memory, &created), mgp_error::MGP_ERROR_LOGIC_ERROR);
}

// The check is on reaching the graph, not on holding the argument: what a procedure can answer without
// one it still answers.
TYPED_TEST(MgpGraphTest, GraphlessGraphStillAnswersWhatNeedsNoGraph) {
  mgp_graph graph = this->CreateGraphlessGraph();
  int is_transactional{0};
  EXPECT_SUCCESS(mgp_graph_is_transactional(&graph, &is_transactional));
  EXPECT_NE(is_transactional, 0);
}
