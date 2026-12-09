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

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <limits>
#include <vector>

#include "materialise_edges.hpp"
#include "storage/v2/embedding_read.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/storage.hpp"
#include "tests/test_commit_args_helper.hpp"

using memgraph::test::Materialise;
using testing::UnorderedElementsAre;

struct StorageEdgeConfig {
  bool properties_on_edges{true};
  bool light_edge{false};
};

class StorageEdgeTest : public ::testing::TestWithParam<StorageEdgeConfig> {};

INSTANTIATE_TEST_SUITE_P(EdgesWithProperties, StorageEdgeTest,
                         ::testing::Values(StorageEdgeConfig{.properties_on_edges = true}));
INSTANTIATE_TEST_SUITE_P(EdgesWithoutProperties, StorageEdgeTest,
                         ::testing::Values(StorageEdgeConfig{.properties_on_edges = false}));
INSTANTIATE_TEST_SUITE_P(LightEdges, StorageEdgeTest,
                         ::testing::Values(StorageEdgeConfig{.properties_on_edges = true, .light_edge = true}));

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, EdgeCreateFromSmallerCommit) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  memgraph::storage::Gid gid_from = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  memgraph::storage::Gid gid_to = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create vertices
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->CreateVertex();
    auto vertex_to = acc->CreateVertex();
    gid_from = vertex_from.Gid();
    gid_to = vertex_to.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Create edge
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    auto res = acc->CreateEdge(&*vertex_from, &*vertex_to, et);
    ASSERT_TRUE(res.has_value());
    auto edge = res.value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), *vertex_from);
    ASSERT_EQ(edge.ToVertex(), *vertex_to);

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et}, &*vertex_to)->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {other_et}, &*vertex_to)->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et}, &*vertex_to)->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {et, other_et}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {et, other_et}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {other_et}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {et, other_et}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {et, other_et}, &*vertex_to)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, EdgeCreateFromLargerCommit) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  memgraph::storage::Gid gid_from = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  memgraph::storage::Gid gid_to = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create vertices
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_to = acc->CreateVertex();
    auto vertex_from = acc->CreateVertex();
    gid_to = vertex_to.Gid();
    gid_from = vertex_from.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Create edge
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    auto res = acc->CreateEdge(&*vertex_from, &*vertex_to, et);
    ASSERT_TRUE(res.has_value());
    auto edge = res.value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), *vertex_from);
    ASSERT_EQ(edge.ToVertex(), *vertex_to);

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, EdgeCreateFromSameCommit) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  memgraph::storage::Gid gid_vertex = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create vertex
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid_vertex = vertex.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Create edge
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid_vertex, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    auto et = acc->NameToEdgeType("et5");

    auto res = acc->CreateEdge(&*vertex, &*vertex, et);
    ASSERT_TRUE(res.has_value());
    auto edge = res.value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), *vertex);
    ASSERT_EQ(edge.ToVertex(), *vertex);

    // Check edges without filters
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid_vertex, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    auto et = acc->NameToEdgeType("et5");

    // Check edges without filters
    {
      auto ret = vertex->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    {
      auto ret = vertex->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    {
      auto ret = vertex->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    {
      auto ret = vertex->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, EdgeCreateFromSmallerAbort) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  memgraph::storage::Gid gid_from = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  memgraph::storage::Gid gid_to = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create vertices
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->CreateVertex();
    auto vertex_to = acc->CreateVertex();
    gid_from = vertex_from.Gid();
    gid_to = vertex_to.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Create edge, but abort the transaction
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    auto res = acc->CreateEdge(&*vertex_from, &*vertex_to, et);
    ASSERT_TRUE(res.has_value());
    auto edge = res.value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), *vertex_from);
    ASSERT_EQ(edge.ToVertex(), *vertex_to);

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);

    acc->Abort();
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Create edge
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    auto res = acc->CreateEdge(&*vertex_from, &*vertex_to, et);
    ASSERT_TRUE(res.has_value());
    auto edge = res.value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), *vertex_from);
    ASSERT_EQ(edge.ToVertex(), *vertex_to);

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, EdgeCreateFromLargerAbort) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  memgraph::storage::Gid gid_from = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  memgraph::storage::Gid gid_to = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create vertices
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_to = acc->CreateVertex();
    auto vertex_from = acc->CreateVertex();
    gid_to = vertex_to.Gid();
    gid_from = vertex_from.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Create edge, but abort the transaction
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    auto res = acc->CreateEdge(&*vertex_from, &*vertex_to, et);
    ASSERT_TRUE(res.has_value());
    auto edge = res.value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), *vertex_from);
    ASSERT_EQ(edge.ToVertex(), *vertex_to);

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);

    acc->Abort();
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Create edge
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    auto res = acc->CreateEdge(&*vertex_from, &*vertex_to, et);
    ASSERT_TRUE(res.has_value());
    auto edge = res.value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), *vertex_from);
    ASSERT_EQ(edge.ToVertex(), *vertex_to);

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, EdgeCreateFromSameAbort) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  memgraph::storage::Gid gid_vertex = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create vertex
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid_vertex = vertex.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Create edge, but abort the transaction
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid_vertex, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    auto et = acc->NameToEdgeType("et5");

    auto res = acc->CreateEdge(&*vertex, &*vertex, et);
    ASSERT_TRUE(res.has_value());
    auto edge = res.value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), *vertex);
    ASSERT_EQ(edge.ToVertex(), *vertex);

    // Check edges without filters
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);

    acc->Abort();
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid_vertex, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    // Check edges without filters
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::NEW), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Create edge
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid_vertex, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    auto et = acc->NameToEdgeType("et5");

    auto res = acc->CreateEdge(&*vertex, &*vertex, et);
    ASSERT_TRUE(res.has_value());
    auto edge = res.value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), *vertex);
    ASSERT_EQ(edge.ToVertex(), *vertex);

    // Check edges without filters
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid_vertex, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    auto et = acc->NameToEdgeType("et5");

    // Check edges without filters
    {
      auto ret = vertex->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    {
      auto ret = vertex->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    {
      auto ret = vertex->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    {
      auto ret = vertex->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, EdgeDeleteFromSmallerCommit) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  memgraph::storage::Gid gid_from = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  memgraph::storage::Gid gid_to = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create vertices
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->CreateVertex();
    auto vertex_to = acc->CreateVertex();
    gid_from = vertex_from.Gid();
    gid_to = vertex_to.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Create edge
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    auto res = acc->CreateEdge(&*vertex_from, &*vertex_to, et);
    ASSERT_TRUE(res.has_value());
    auto edge = res.value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), *vertex_from);
    ASSERT_EQ(edge.ToVertex(), *vertex_to);

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Delete edge
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    auto edge = vertex_from->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto res = acc->DeleteEdge(&edge);
    ASSERT_TRUE(res.has_value());
    ASSERT_TRUE(res.value());

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, EdgeDeleteFromLargerCommit) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  memgraph::storage::Gid gid_from = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  memgraph::storage::Gid gid_to = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create vertices
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_to = acc->CreateVertex();
    auto vertex_from = acc->CreateVertex();
    gid_from = vertex_from.Gid();
    gid_to = vertex_to.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Create edge
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    auto res = acc->CreateEdge(&*vertex_from, &*vertex_to, et);
    ASSERT_TRUE(res.has_value());
    auto edge = res.value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), *vertex_from);
    ASSERT_EQ(edge.ToVertex(), *vertex_to);

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Delete edge
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    auto edge = vertex_from->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto res = acc->DeleteEdge(&edge);
    ASSERT_TRUE(res.has_value());
    ASSERT_TRUE(res.value());

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, EdgeDeleteFromSameCommit) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  memgraph::storage::Gid gid_vertex = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create vertex
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid_vertex = vertex.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Create edge
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid_vertex, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    auto et = acc->NameToEdgeType("et5");

    auto res = acc->CreateEdge(&*vertex, &*vertex, et);
    ASSERT_TRUE(res.has_value());
    auto edge = res.value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), *vertex);
    ASSERT_EQ(edge.ToVertex(), *vertex);

    // Check edges without filters
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid_vertex, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    auto et = acc->NameToEdgeType("et5");

    // Check edges without filters
    {
      auto ret = vertex->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    {
      auto ret = vertex->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    {
      auto ret = vertex->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    {
      auto ret = vertex->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Delete edge
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid_vertex, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    auto et = acc->NameToEdgeType("et5");

    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto res = acc->DeleteEdge(&edge);
    ASSERT_TRUE(res.has_value());
    ASSERT_TRUE(res.value());

    // Check edges without filters
    {
      auto ret = vertex->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {other_et}, &*vertex)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid_vertex, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    // Check edges without filters
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::NEW), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, EdgeDeleteFromSmallerAbort) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  memgraph::storage::Gid gid_from = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  memgraph::storage::Gid gid_to = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create vertices
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->CreateVertex();
    auto vertex_to = acc->CreateVertex();
    gid_from = vertex_from.Gid();
    gid_to = vertex_to.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Create edge
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    auto res = acc->CreateEdge(&*vertex_from, &*vertex_to, et);
    ASSERT_TRUE(res.has_value());
    auto edge = res.value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), *vertex_from);
    ASSERT_EQ(edge.ToVertex(), *vertex_to);

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Delete the edge, but abort the transaction
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    auto edge = vertex_from->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto res = acc->DeleteEdge(&edge);
    ASSERT_TRUE(res.has_value());
    ASSERT_TRUE(res.value());

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 0);

    acc->Abort();
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Delete the edge
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    auto edge = vertex_from->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto res = acc->DeleteEdge(&edge);
    ASSERT_TRUE(res.has_value());
    ASSERT_TRUE(res.value());

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, EdgeDeleteFromLargerAbort) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  memgraph::storage::Gid gid_from = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  memgraph::storage::Gid gid_to = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create vertices
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->CreateVertex();
    auto vertex_to = acc->CreateVertex();
    gid_from = vertex_from.Gid();
    gid_to = vertex_to.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Create edge
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    auto res = acc->CreateEdge(&*vertex_from, &*vertex_to, et);
    ASSERT_TRUE(res.has_value());
    auto edge = res.value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), *vertex_from);
    ASSERT_EQ(edge.ToVertex(), *vertex_to);

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Delete the edge, but abort the transaction
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    auto edge = vertex_from->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto res = acc->DeleteEdge(&edge);
    ASSERT_TRUE(res.has_value());
    ASSERT_TRUE(res.value());

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 0);

    acc->Abort();
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Delete the edge
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    auto edge = vertex_from->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto res = acc->DeleteEdge(&edge);
    ASSERT_TRUE(res.has_value());
    ASSERT_TRUE(res.value());

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 1);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_from)->edges.size(), 1);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD, {}, &*vertex_to)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    // Check edges without filters
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, EdgeDeleteFromSameAbort) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  memgraph::storage::Gid gid_vertex = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create vertex
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid_vertex = vertex.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Create edge
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid_vertex, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    auto et = acc->NameToEdgeType("et5");

    auto res = acc->CreateEdge(&*vertex, &*vertex, et);
    ASSERT_TRUE(res.has_value());
    auto edge = res.value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), *vertex);
    ASSERT_EQ(edge.ToVertex(), *vertex);

    // Check edges without filters
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::OLD), 0);
    {
      auto ret = vertex->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid_vertex, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    auto et = acc->NameToEdgeType("et5");

    // Check edges without filters
    {
      auto ret = vertex->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    {
      auto ret = vertex->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    {
      auto ret = vertex->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    {
      auto ret = vertex->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Delete the edge, but abort the transaction
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid_vertex, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    auto et = acc->NameToEdgeType("et5");

    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto res = acc->DeleteEdge(&edge);
    ASSERT_TRUE(res.has_value());
    ASSERT_TRUE(res.value());

    // Check edges without filters
    {
      auto ret = vertex->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {other_et}, &*vertex)->edges.size(), 0);

    acc->Abort();
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid_vertex, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    auto et = acc->NameToEdgeType("et5");

    // Check edges without filters
    {
      auto ret = vertex->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    {
      auto ret = vertex->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    {
      auto ret = vertex->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    {
      auto ret = vertex->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW, {other_et}, &*vertex)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Delete the edge
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid_vertex, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    auto et = acc->NameToEdgeType("et5");

    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto res = acc->DeleteEdge(&edge);
    ASSERT_TRUE(res.has_value());
    ASSERT_TRUE(res.value());

    // Check edges without filters
    {
      auto ret = vertex->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex);
      ASSERT_EQ(e.ToVertex(), *vertex);
    }
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::NEW), 0);

    auto other_et = acc->NameToEdgeType("other");

    // Check edges with filters
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD, {other_et}, &*vertex)->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {other_et})->edges.size(), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {et, other_et})->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {}, &*vertex)->edges.size(), 1);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD, {other_et}, &*vertex)->edges.size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check whether the edge exists
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid_vertex, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex);

    // Check edges without filters
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex->OutDegree(memgraph::storage::View::NEW), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, VertexDetachDeleteSingleCommit) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  memgraph::storage::Gid gid_from = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  memgraph::storage::Gid gid_to = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create dataset
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->CreateVertex();
    auto vertex_to = acc->CreateVertex();

    auto et = acc->NameToEdgeType("et5");

    auto res = acc->CreateEdge(&vertex_from, &vertex_to, et);
    ASSERT_TRUE(res.has_value());
    auto edge = res.value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), vertex_from);
    ASSERT_EQ(edge.ToVertex(), vertex_to);

    gid_from = vertex_from.Gid();
    gid_to = vertex_to.Gid();

    // Check edges
    ASSERT_EQ(vertex_from.InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from.InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_from.OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from.OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), vertex_from);
      ASSERT_EQ(e.ToVertex(), vertex_to);
    }
    {
      auto ret = vertex_to.InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to.InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), vertex_from);
      ASSERT_EQ(e.ToVertex(), vertex_to);
    }
    ASSERT_EQ(vertex_to.OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to.OutDegree(memgraph::storage::View::NEW), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Detach delete vertex
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    // Delete must fail
    {
      auto ret = acc->DeleteVertex(&*vertex_from);
      ASSERT_FALSE(ret.has_value());
      ASSERT_EQ(ret.error(), memgraph::storage::Error::VERTEX_HAS_EDGES);
    }

    // Detach delete vertex
    {
      auto ret = acc->DetachDeleteVertex(&*vertex_from);
      ASSERT_TRUE(ret.has_value());
      ASSERT_TRUE(*ret);
    }

    // Check edges
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex_from->InDegree(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex_from->OutDegree(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check dataset
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_FALSE(vertex_from);
    ASSERT_TRUE(vertex_to);

    // Check edges
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, VertexDetachDeleteMultipleCommit) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  memgraph::storage::Gid gid_vertex1 = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  memgraph::storage::Gid gid_vertex2 = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create dataset
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex1 = acc->CreateVertex();
    auto vertex2 = acc->CreateVertex();

    gid_vertex1 = vertex1.Gid();
    gid_vertex2 = vertex2.Gid();

    auto et1 = acc->NameToEdgeType("et1");
    auto et2 = acc->NameToEdgeType("et2");
    auto et3 = acc->NameToEdgeType("et3");
    auto et4 = acc->NameToEdgeType("et4");

    auto res1 = acc->CreateEdge(&vertex1, &vertex2, et1);
    ASSERT_TRUE(res1.has_value());
    auto edge1 = res1.value();
    ASSERT_EQ(edge1.EdgeType(), et1);
    ASSERT_EQ(edge1.FromVertex(), vertex1);
    ASSERT_EQ(edge1.ToVertex(), vertex2);

    auto res2 = acc->CreateEdge(&vertex2, &vertex1, et2);
    ASSERT_TRUE(res2.has_value());
    auto edge2 = res2.value();
    ASSERT_EQ(edge2.EdgeType(), et2);
    ASSERT_EQ(edge2.FromVertex(), vertex2);
    ASSERT_EQ(edge2.ToVertex(), vertex1);

    auto res3 = acc->CreateEdge(&vertex1, &vertex1, et3);
    ASSERT_TRUE(res3.has_value());
    auto edge3 = res3.value();
    ASSERT_EQ(edge3.EdgeType(), et3);
    ASSERT_EQ(edge3.FromVertex(), vertex1);
    ASSERT_EQ(edge3.ToVertex(), vertex1);

    auto res4 = acc->CreateEdge(&vertex2, &vertex2, et4);
    ASSERT_TRUE(res4.has_value());
    auto edge4 = res4.value();
    ASSERT_EQ(edge4.EdgeType(), et4);
    ASSERT_EQ(edge4.FromVertex(), vertex2);
    ASSERT_EQ(edge4.ToVertex(), vertex2);

    // Check edges
    {
      auto ret = vertex1.InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex1.InDegree(memgraph::storage::View::NEW), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et2);
        ASSERT_EQ(e.FromVertex(), vertex2);
        ASSERT_EQ(e.ToVertex(), vertex1);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et3);
        ASSERT_EQ(e.FromVertex(), vertex1);
        ASSERT_EQ(e.ToVertex(), vertex1);
      }
    }
    {
      auto ret = vertex1.OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex1.OutDegree(memgraph::storage::View::NEW), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et1);
        ASSERT_EQ(e.FromVertex(), vertex1);
        ASSERT_EQ(e.ToVertex(), vertex2);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et3);
        ASSERT_EQ(e.FromVertex(), vertex1);
        ASSERT_EQ(e.ToVertex(), vertex1);
      }
    }
    {
      auto ret = vertex2.InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex2.InDegree(memgraph::storage::View::NEW), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et1);
        ASSERT_EQ(e.FromVertex(), vertex1);
        ASSERT_EQ(e.ToVertex(), vertex2);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et4);
        ASSERT_EQ(e.FromVertex(), vertex2);
        ASSERT_EQ(e.ToVertex(), vertex2);
      }
    }
    {
      auto ret = vertex2.OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex2.OutDegree(memgraph::storage::View::NEW), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et2);
        ASSERT_EQ(e.FromVertex(), vertex2);
        ASSERT_EQ(e.ToVertex(), vertex1);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et4);
        ASSERT_EQ(e.FromVertex(), vertex2);
        ASSERT_EQ(e.ToVertex(), vertex2);
      }
    }

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Detach delete vertex
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex1 = acc->FindVertex(gid_vertex1, memgraph::storage::View::NEW);
    auto vertex2 = acc->FindVertex(gid_vertex2, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex1);
    ASSERT_TRUE(vertex2);

    auto et1 = acc->NameToEdgeType("et1");
    auto et2 = acc->NameToEdgeType("et2");
    auto et3 = acc->NameToEdgeType("et3");
    auto et4 = acc->NameToEdgeType("et4");

    // Delete must fail
    {
      auto ret = acc->DeleteVertex(&*vertex1);
      ASSERT_FALSE(ret.has_value());
      ASSERT_EQ(ret.error(), memgraph::storage::Error::VERTEX_HAS_EDGES);
    }

    // Detach delete vertex
    {
      auto ret = acc->DetachDeleteVertex(&*vertex1);
      ASSERT_TRUE(ret.has_value());
      ASSERT_TRUE(*ret);
    }

    // Check edges
    {
      auto ret = vertex1->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex1->InDegree(memgraph::storage::View::OLD), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et2);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et3);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
    }
    ASSERT_EQ(vertex1->InEdges(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex1->InDegree(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    {
      auto ret = vertex1->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex1->OutDegree(memgraph::storage::View::OLD), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et1);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et3);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
    }
    ASSERT_EQ(vertex1->OutEdges(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex1->OutDegree(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    {
      auto ret = vertex2->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex2->InDegree(memgraph::storage::View::OLD), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et1);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et4);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
    }
    {
      auto ret = vertex2->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex2->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et4);
      ASSERT_EQ(e.FromVertex(), *vertex2);
      ASSERT_EQ(e.ToVertex(), *vertex2);
    }
    {
      auto ret = vertex2->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex2->OutDegree(memgraph::storage::View::OLD), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et2);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et4);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
    }
    {
      auto ret = vertex2->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex2->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et4);
      ASSERT_EQ(e.FromVertex(), *vertex2);
      ASSERT_EQ(e.ToVertex(), *vertex2);
    }

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check dataset
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex1 = acc->FindVertex(gid_vertex1, memgraph::storage::View::NEW);
    auto vertex2 = acc->FindVertex(gid_vertex2, memgraph::storage::View::NEW);
    ASSERT_FALSE(vertex1);
    ASSERT_TRUE(vertex2);

    auto et4 = acc->NameToEdgeType("et4");

    // Check edges
    {
      auto ret = vertex2->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex2->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et4);
      ASSERT_EQ(e.FromVertex(), *vertex2);
      ASSERT_EQ(e.ToVertex(), *vertex2);
    }
    {
      auto ret = vertex2->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex2->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et4);
      ASSERT_EQ(e.FromVertex(), *vertex2);
      ASSERT_EQ(e.ToVertex(), *vertex2);
    }
    {
      auto ret = vertex2->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex2->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et4);
      ASSERT_EQ(e.FromVertex(), *vertex2);
      ASSERT_EQ(e.ToVertex(), *vertex2);
    }
    {
      auto ret = vertex2->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex2->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et4);
      ASSERT_EQ(e.FromVertex(), *vertex2);
      ASSERT_EQ(e.ToVertex(), *vertex2);
    }
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, VertexDetachDeleteSingleAbort) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  memgraph::storage::Gid gid_from = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  memgraph::storage::Gid gid_to = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create dataset
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->CreateVertex();
    auto vertex_to = acc->CreateVertex();

    auto et = acc->NameToEdgeType("et5");

    auto res = acc->CreateEdge(&vertex_from, &vertex_to, et);
    ASSERT_TRUE(res.has_value());
    auto edge = res.value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), vertex_from);
    ASSERT_EQ(edge.ToVertex(), vertex_to);

    gid_from = vertex_from.Gid();
    gid_to = vertex_to.Gid();

    // Check edges
    ASSERT_EQ(vertex_from.InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from.InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_from.OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from.OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), vertex_from);
      ASSERT_EQ(e.ToVertex(), vertex_to);
    }
    {
      auto ret = vertex_to.InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to.InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), vertex_from);
      ASSERT_EQ(e.ToVertex(), vertex_to);
    }
    ASSERT_EQ(vertex_to.OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to.OutDegree(memgraph::storage::View::NEW), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Detach delete vertex, but abort the transaction
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    // Delete must fail
    {
      auto ret = acc->DeleteVertex(&*vertex_from);
      ASSERT_FALSE(ret.has_value());
      ASSERT_EQ(ret.error(), memgraph::storage::Error::VERTEX_HAS_EDGES);
    }

    // Detach delete vertex
    {
      auto ret = acc->DetachDeleteVertex(&*vertex_from);
      ASSERT_TRUE(ret.has_value());
      ASSERT_TRUE(*ret);
    }

    // Check edges
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex_from->InDegree(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex_from->OutDegree(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    acc->Abort();
  }

  // Check dataset
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    // Check edges
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::NEW), 0);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Detach delete vertex
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex_from);
    ASSERT_TRUE(vertex_to);

    auto et = acc->NameToEdgeType("et5");

    // Delete must fail
    {
      auto ret = acc->DeleteVertex(&*vertex_from);
      ASSERT_FALSE(ret.has_value());
      ASSERT_EQ(ret.error(), memgraph::storage::Error::VERTEX_HAS_EDGES);
    }

    // Detach delete vertex
    {
      auto ret = acc->DetachDeleteVertex(&*vertex_from);
      ASSERT_TRUE(ret.has_value());
      ASSERT_TRUE(*ret);
    }

    // Check edges
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_from->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_from->InEdges(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex_from->InDegree(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    {
      auto ret = vertex_from->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_from->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_from->OutEdges(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex_from->OutDegree(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    {
      auto ret = vertex_to->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et);
      ASSERT_EQ(e.FromVertex(), *vertex_from);
      ASSERT_EQ(e.ToVertex(), *vertex_to);
    }
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check dataset
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex_from = acc->FindVertex(gid_from, memgraph::storage::View::NEW);
    auto vertex_to = acc->FindVertex(gid_to, memgraph::storage::View::NEW);
    ASSERT_FALSE(vertex_from);
    ASSERT_TRUE(vertex_to);

    // Check edges
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->InEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->InDegree(memgraph::storage::View::NEW), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::OLD)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::OLD), 0);
    ASSERT_EQ(vertex_to->OutEdges(memgraph::storage::View::NEW)->edges.size(), 0);
    ASSERT_EQ(*vertex_to->OutDegree(memgraph::storage::View::NEW), 0);
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, VertexDetachDeleteMultipleAbort) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  memgraph::storage::Gid gid_vertex1 = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  memgraph::storage::Gid gid_vertex2 = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create dataset
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex1 = acc->CreateVertex();
    auto vertex2 = acc->CreateVertex();

    gid_vertex1 = vertex1.Gid();
    gid_vertex2 = vertex2.Gid();

    auto et1 = acc->NameToEdgeType("et1");
    auto et2 = acc->NameToEdgeType("et2");
    auto et3 = acc->NameToEdgeType("et3");
    auto et4 = acc->NameToEdgeType("et4");

    auto res1 = acc->CreateEdge(&vertex1, &vertex2, et1);
    ASSERT_TRUE(res1.has_value());
    auto edge1 = res1.value();
    ASSERT_EQ(edge1.EdgeType(), et1);
    ASSERT_EQ(edge1.FromVertex(), vertex1);
    ASSERT_EQ(edge1.ToVertex(), vertex2);

    auto res2 = acc->CreateEdge(&vertex2, &vertex1, et2);
    ASSERT_TRUE(res2.has_value());
    auto edge2 = res2.value();
    ASSERT_EQ(edge2.EdgeType(), et2);
    ASSERT_EQ(edge2.FromVertex(), vertex2);
    ASSERT_EQ(edge2.ToVertex(), vertex1);

    auto res3 = acc->CreateEdge(&vertex1, &vertex1, et3);
    ASSERT_TRUE(res3.has_value());
    auto edge3 = res3.value();
    ASSERT_EQ(edge3.EdgeType(), et3);
    ASSERT_EQ(edge3.FromVertex(), vertex1);
    ASSERT_EQ(edge3.ToVertex(), vertex1);

    auto res4 = acc->CreateEdge(&vertex2, &vertex2, et4);
    ASSERT_TRUE(res4.has_value());
    auto edge4 = res4.value();
    ASSERT_EQ(edge4.EdgeType(), et4);
    ASSERT_EQ(edge4.FromVertex(), vertex2);
    ASSERT_EQ(edge4.ToVertex(), vertex2);

    // Check edges
    {
      auto ret = vertex1.InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex1.InDegree(memgraph::storage::View::NEW), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et2);
        ASSERT_EQ(e.FromVertex(), vertex2);
        ASSERT_EQ(e.ToVertex(), vertex1);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et3);
        ASSERT_EQ(e.FromVertex(), vertex1);
        ASSERT_EQ(e.ToVertex(), vertex1);
      }
    }
    {
      auto ret = vertex1.OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex1.OutDegree(memgraph::storage::View::NEW), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et1);
        ASSERT_EQ(e.FromVertex(), vertex1);
        ASSERT_EQ(e.ToVertex(), vertex2);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et3);
        ASSERT_EQ(e.FromVertex(), vertex1);
        ASSERT_EQ(e.ToVertex(), vertex1);
      }
    }
    {
      auto ret = vertex2.InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex2.InDegree(memgraph::storage::View::NEW), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et1);
        ASSERT_EQ(e.FromVertex(), vertex1);
        ASSERT_EQ(e.ToVertex(), vertex2);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et4);
        ASSERT_EQ(e.FromVertex(), vertex2);
        ASSERT_EQ(e.ToVertex(), vertex2);
      }
    }
    {
      auto ret = vertex2.OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex2.OutDegree(memgraph::storage::View::NEW), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et2);
        ASSERT_EQ(e.FromVertex(), vertex2);
        ASSERT_EQ(e.ToVertex(), vertex1);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et4);
        ASSERT_EQ(e.FromVertex(), vertex2);
        ASSERT_EQ(e.ToVertex(), vertex2);
      }
    }

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Detach delete vertex, but abort the transaction
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex1 = acc->FindVertex(gid_vertex1, memgraph::storage::View::NEW);
    auto vertex2 = acc->FindVertex(gid_vertex2, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex1);
    ASSERT_TRUE(vertex2);

    auto et1 = acc->NameToEdgeType("et1");
    auto et2 = acc->NameToEdgeType("et2");
    auto et3 = acc->NameToEdgeType("et3");
    auto et4 = acc->NameToEdgeType("et4");

    // Delete must fail
    {
      auto ret = acc->DeleteVertex(&*vertex1);
      ASSERT_FALSE(ret.has_value());
      ASSERT_EQ(ret.error(), memgraph::storage::Error::VERTEX_HAS_EDGES);
    }

    // Detach delete vertex
    {
      auto ret = acc->DetachDeleteVertex(&*vertex1);
      ASSERT_TRUE(ret.has_value());
      ASSERT_TRUE(*ret);
    }

    // Check edges
    {
      auto ret = vertex1->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex1->InDegree(memgraph::storage::View::OLD), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et2);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et3);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
    }
    ASSERT_EQ(vertex1->InEdges(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex1->InDegree(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    {
      auto ret = vertex1->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex1->OutDegree(memgraph::storage::View::OLD), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et1);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et3);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
    }
    ASSERT_EQ(vertex1->OutEdges(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex1->OutDegree(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    {
      auto ret = vertex2->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex2->InDegree(memgraph::storage::View::OLD), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et1);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et4);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
    }
    {
      auto ret = vertex2->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex2->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et4);
      ASSERT_EQ(e.FromVertex(), *vertex2);
      ASSERT_EQ(e.ToVertex(), *vertex2);
    }
    {
      auto ret = vertex2->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex2->OutDegree(memgraph::storage::View::OLD), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et2);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et4);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
    }
    {
      auto ret = vertex2->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex2->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et4);
      ASSERT_EQ(e.FromVertex(), *vertex2);
      ASSERT_EQ(e.ToVertex(), *vertex2);
    }

    acc->Abort();
  }

  // Check dataset
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex1 = acc->FindVertex(gid_vertex1, memgraph::storage::View::NEW);
    auto vertex2 = acc->FindVertex(gid_vertex2, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex1);
    ASSERT_TRUE(vertex2);

    auto et1 = acc->NameToEdgeType("et1");
    auto et2 = acc->NameToEdgeType("et2");
    auto et3 = acc->NameToEdgeType("et3");
    auto et4 = acc->NameToEdgeType("et4");

    // Check edges
    {
      auto ret = vertex1->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex1->InDegree(memgraph::storage::View::OLD), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et2);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et3);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
    }
    {
      auto ret = vertex1->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex1->InDegree(memgraph::storage::View::NEW), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et2);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et3);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
    }
    {
      auto ret = vertex1->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex1->OutDegree(memgraph::storage::View::OLD), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et1);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et3);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
    }
    {
      auto ret = vertex1->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex1->OutDegree(memgraph::storage::View::NEW), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et1);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et3);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
    }
    {
      auto ret = vertex2->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex2->InDegree(memgraph::storage::View::OLD), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et1);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et4);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
    }
    {
      auto ret = vertex2->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex2->InDegree(memgraph::storage::View::NEW), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et1);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et4);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
    }
    {
      auto ret = vertex2->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex2->OutDegree(memgraph::storage::View::OLD), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et2);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et4);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
    }
    {
      auto ret = vertex2->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex2->OutDegree(memgraph::storage::View::NEW), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et2);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et4);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
    }

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Detach delete vertex
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex1 = acc->FindVertex(gid_vertex1, memgraph::storage::View::NEW);
    auto vertex2 = acc->FindVertex(gid_vertex2, memgraph::storage::View::NEW);
    ASSERT_TRUE(vertex1);
    ASSERT_TRUE(vertex2);

    auto et1 = acc->NameToEdgeType("et1");
    auto et2 = acc->NameToEdgeType("et2");
    auto et3 = acc->NameToEdgeType("et3");
    auto et4 = acc->NameToEdgeType("et4");

    // Delete must fail
    {
      auto ret = acc->DeleteVertex(&*vertex1);
      ASSERT_FALSE(ret.has_value());
      ASSERT_EQ(ret.error(), memgraph::storage::Error::VERTEX_HAS_EDGES);
    }

    // Detach delete vertex
    {
      auto ret = acc->DetachDeleteVertex(&*vertex1);
      ASSERT_TRUE(ret.has_value());
      ASSERT_TRUE(*ret);
    }

    // Check edges
    {
      auto ret = vertex1->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex1->InDegree(memgraph::storage::View::OLD), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et2);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et3);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
    }
    ASSERT_EQ(vertex1->InEdges(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex1->InDegree(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    {
      auto ret = vertex1->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex1->OutDegree(memgraph::storage::View::OLD), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et1);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et3);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
    }
    ASSERT_EQ(vertex1->OutEdges(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    ASSERT_EQ(vertex1->OutDegree(memgraph::storage::View::NEW).error(), memgraph::storage::Error::DELETED_OBJECT);
    {
      auto ret = vertex2->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex2->InDegree(memgraph::storage::View::OLD), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et1);
        ASSERT_EQ(e.FromVertex(), *vertex1);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et4);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
    }
    {
      auto ret = vertex2->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex2->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et4);
      ASSERT_EQ(e.FromVertex(), *vertex2);
      ASSERT_EQ(e.ToVertex(), *vertex2);
    }
    {
      auto ret = vertex2->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = Materialise(ret.value().edges);
      std::sort(edges.begin(), edges.end(), [](const auto &a, const auto &b) { return a.EdgeType() < b.EdgeType(); });
      ASSERT_EQ(edges.size(), 2);
      ASSERT_EQ(*vertex2->OutDegree(memgraph::storage::View::OLD), 2);
      {
        auto e = edges[0];
        ASSERT_EQ(e.EdgeType(), et2);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex1);
      }
      {
        auto e = edges[1];
        ASSERT_EQ(e.EdgeType(), et4);
        ASSERT_EQ(e.FromVertex(), *vertex2);
        ASSERT_EQ(e.ToVertex(), *vertex2);
      }
    }
    {
      auto ret = vertex2->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex2->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et4);
      ASSERT_EQ(e.FromVertex(), *vertex2);
      ASSERT_EQ(e.ToVertex(), *vertex2);
    }

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check dataset
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex1 = acc->FindVertex(gid_vertex1, memgraph::storage::View::NEW);
    auto vertex2 = acc->FindVertex(gid_vertex2, memgraph::storage::View::NEW);
    ASSERT_FALSE(vertex1);
    ASSERT_TRUE(vertex2);

    auto et4 = acc->NameToEdgeType("et4");

    // Check edges
    {
      auto ret = vertex2->InEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex2->InDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et4);
      ASSERT_EQ(e.FromVertex(), *vertex2);
      ASSERT_EQ(e.ToVertex(), *vertex2);
    }
    {
      auto ret = vertex2->InEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex2->InDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et4);
      ASSERT_EQ(e.FromVertex(), *vertex2);
      ASSERT_EQ(e.ToVertex(), *vertex2);
    }
    {
      auto ret = vertex2->OutEdges(memgraph::storage::View::OLD);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex2->OutDegree(memgraph::storage::View::OLD), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et4);
      ASSERT_EQ(e.FromVertex(), *vertex2);
      ASSERT_EQ(e.ToVertex(), *vertex2);
    }
    {
      auto ret = vertex2->OutEdges(memgraph::storage::View::NEW);
      ASSERT_TRUE(ret.has_value());
      auto edges = ret.value().edges;
      ASSERT_EQ(edges.size(), 1);
      ASSERT_EQ(*vertex2->OutDegree(memgraph::storage::View::NEW), 1);
      auto e = edges[0];
      ASSERT_EQ(e.EdgeType(), et4);
      ASSERT_EQ(e.FromVertex(), *vertex2);
      ASSERT_EQ(e.ToVertex(), *vertex2);
    }
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST(StorageWithProperties, EdgePropertyCommit) {
  std::unique_ptr<memgraph::storage::Storage> store(
      new memgraph::storage::InMemoryStorage({.salient = {.items = {.properties_on_edges = true}}}));
  memgraph::storage::Gid gid = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    auto et = acc->NameToEdgeType("et5");
    auto edge = acc->CreateEdge(&vertex, &vertex, et).value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), vertex);
    ASSERT_EQ(edge.ToVertex(), vertex);

    auto property = acc->NameToProperty("property5");

    ASSERT_TRUE(edge.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW)->size(), 0);

    {
      auto old_value = edge.SetProperty(property, memgraph::storage::PropertyValue("temporary"));
      ASSERT_TRUE(old_value.has_value());
      ASSERT_TRUE(old_value->IsNull());
    }

    ASSERT_EQ(edge.GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "temporary");
    {
      auto properties = edge.Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "temporary");
    }

    {
      auto old_value = edge.SetProperty(property, memgraph::storage::PropertyValue("nandare"));
      ASSERT_TRUE(old_value.has_value());
      ASSERT_FALSE(old_value->IsNull());
    }

    ASSERT_EQ(edge.GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
    {
      auto properties = edge.Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto property = acc->NameToProperty("property5");

    ASSERT_EQ(edge.GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
    {
      auto properties = edge.Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_EQ(edge.GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
    {
      auto properties = edge.Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    auto other_property = acc->NameToProperty("other");

    ASSERT_TRUE(edge.GetProperty(other_property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(edge.GetProperty(other_property, memgraph::storage::View::NEW)->IsNull());

    acc->Abort();
  }
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto property = acc->NameToProperty("property5");

    {
      auto old_value = edge.SetProperty(property, memgraph::storage::PropertyValue());
      ASSERT_TRUE(old_value.has_value());
      ASSERT_FALSE(old_value->IsNull());
    }

    ASSERT_EQ(edge.GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
    {
      auto properties = edge.Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_TRUE(edge.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW)->size(), 0);

    {
      auto old_value = edge.SetProperty(property, memgraph::storage::PropertyValue());
      ASSERT_TRUE(old_value.has_value());
      ASSERT_TRUE(old_value->IsNull());
    }

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto property = acc->NameToProperty("property5");

    ASSERT_TRUE(edge.GetProperty(property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(edge.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW)->size(), 0);

    auto other_property = acc->NameToProperty("other");

    ASSERT_TRUE(edge.GetProperty(other_property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(edge.GetProperty(other_property, memgraph::storage::View::NEW)->IsNull());

    acc->Abort();
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST(StorageWithProperties, EdgePropertyAbort) {
  std::unique_ptr<memgraph::storage::Storage> store(
      new memgraph::storage::InMemoryStorage({.salient = {.items = {.properties_on_edges = true}}}));
  memgraph::storage::Gid gid = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());

  // Create the vertex.
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    auto et = acc->NameToEdgeType("et5");
    auto edge = acc->CreateEdge(&vertex, &vertex, et).value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), vertex);
    ASSERT_EQ(edge.ToVertex(), vertex);
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Set property 5 to "nandare", but abort the transaction.
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto property = acc->NameToProperty("property5");

    ASSERT_TRUE(edge.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW)->size(), 0);

    {
      auto old_value = edge.SetProperty(property, memgraph::storage::PropertyValue("temporary"));
      ASSERT_TRUE(old_value.has_value());
      ASSERT_TRUE(old_value->IsNull());
    }

    ASSERT_EQ(edge.GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "temporary");
    {
      auto properties = edge.Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "temporary");
    }

    {
      auto old_value = edge.SetProperty(property, memgraph::storage::PropertyValue("nandare"));
      ASSERT_TRUE(old_value.has_value());
      ASSERT_FALSE(old_value->IsNull());
    }

    ASSERT_EQ(edge.GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
    {
      auto properties = edge.Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    acc->Abort();
  }

  // Check that property 5 is null.
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto property = acc->NameToProperty("property5");

    ASSERT_TRUE(edge.GetProperty(property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(edge.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW)->size(), 0);

    auto other_property = acc->NameToProperty("other");

    ASSERT_TRUE(edge.GetProperty(other_property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(edge.GetProperty(other_property, memgraph::storage::View::NEW)->IsNull());

    acc->Abort();
  }

  // Set property 5 to "nandare".
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto property = acc->NameToProperty("property5");

    ASSERT_TRUE(edge.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW)->size(), 0);

    {
      auto old_value = edge.SetProperty(property, memgraph::storage::PropertyValue("temporary"));
      ASSERT_TRUE(old_value.has_value());
      ASSERT_TRUE(old_value->IsNull());
    }

    ASSERT_EQ(edge.GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "temporary");
    {
      auto properties = edge.Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "temporary");
    }

    {
      auto old_value = edge.SetProperty(property, memgraph::storage::PropertyValue("nandare"));
      ASSERT_TRUE(old_value.has_value());
      ASSERT_FALSE(old_value->IsNull());
    }

    ASSERT_EQ(edge.GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
    {
      auto properties = edge.Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check that property 5 is "nandare".
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto property = acc->NameToProperty("property5");

    ASSERT_EQ(edge.GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
    {
      auto properties = edge.Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_EQ(edge.GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
    {
      auto properties = edge.Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    auto other_property = acc->NameToProperty("other");

    ASSERT_TRUE(edge.GetProperty(other_property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(edge.GetProperty(other_property, memgraph::storage::View::NEW)->IsNull());

    acc->Abort();
  }

  // Set property 5 to null, but abort the transaction.
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto property = acc->NameToProperty("property5");

    ASSERT_EQ(edge.GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
    {
      auto properties = edge.Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_EQ(edge.GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
    {
      auto properties = edge.Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    {
      auto old_value = edge.SetProperty(property, memgraph::storage::PropertyValue());
      ASSERT_TRUE(old_value.has_value());
      ASSERT_FALSE(old_value->IsNull());
    }

    ASSERT_EQ(edge.GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
    {
      auto properties = edge.Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_TRUE(edge.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW)->size(), 0);

    acc->Abort();
  }

  // Check that property 5 is "nandare".
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto property = acc->NameToProperty("property5");

    ASSERT_EQ(edge.GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
    {
      auto properties = edge.Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_EQ(edge.GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
    {
      auto properties = edge.Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    auto other_property = acc->NameToProperty("other");

    ASSERT_TRUE(edge.GetProperty(other_property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(edge.GetProperty(other_property, memgraph::storage::View::NEW)->IsNull());

    acc->Abort();
  }

  // Set property 5 to null.
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto property = acc->NameToProperty("property5");

    ASSERT_EQ(edge.GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
    {
      auto properties = edge.Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_EQ(edge.GetProperty(property, memgraph::storage::View::NEW)->ValueString(), "nandare");
    {
      auto properties = edge.Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    {
      auto old_value = edge.SetProperty(property, memgraph::storage::PropertyValue());
      ASSERT_TRUE(old_value.has_value());
      ASSERT_FALSE(old_value->IsNull());
    }

    ASSERT_EQ(edge.GetProperty(property, memgraph::storage::View::OLD)->ValueString(), "nandare");
    {
      auto properties = edge.Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property].ValueString(), "nandare");
    }

    ASSERT_TRUE(edge.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW)->size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Check that property 5 is null.
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto property = acc->NameToProperty("property5");

    ASSERT_TRUE(edge.GetProperty(property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(edge.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW)->size(), 0);

    auto other_property = acc->NameToProperty("other");

    ASSERT_TRUE(edge.GetProperty(other_property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(edge.GetProperty(other_property, memgraph::storage::View::NEW)->IsNull());

    acc->Abort();
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST(StorageWithProperties, EdgePropertySerializationError) {
  std::unique_ptr<memgraph::storage::Storage> store(
      new memgraph::storage::InMemoryStorage({.salient = {.items = {.properties_on_edges = true}}}));
  memgraph::storage::Gid gid = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    auto et = acc->NameToEdgeType("et5");
    auto edge = acc->CreateEdge(&vertex, &vertex, et).value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), vertex);
    ASSERT_EQ(edge.ToVertex(), vertex);
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto acc1 = store->Access(memgraph::storage::WRITE);
  auto acc2 = store->Access(memgraph::storage::WRITE);

  // Set property 1 to 123 in accessor 1.
  {
    auto vertex = acc1->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto property1 = acc1->NameToProperty("property1");
    auto property2 = acc1->NameToProperty("property2");

    ASSERT_TRUE(edge.GetProperty(property1, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(edge.GetProperty(property1, memgraph::storage::View::NEW)->IsNull());
    ASSERT_TRUE(edge.GetProperty(property2, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(edge.GetProperty(property2, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW)->size(), 0);

    {
      auto old_value = edge.SetProperty(property1, memgraph::storage::PropertyValue(123));
      ASSERT_TRUE(old_value.has_value());
      ASSERT_TRUE(old_value->IsNull());
    }

    ASSERT_TRUE(edge.GetProperty(property1, memgraph::storage::View::OLD)->IsNull());
    ASSERT_EQ(edge.GetProperty(property1, memgraph::storage::View::NEW)->ValueInt(), 123);
    ASSERT_TRUE(edge.GetProperty(property2, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(edge.GetProperty(property2, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::OLD)->size(), 0);
    {
      auto properties = edge.Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property1].ValueInt(), 123);
    }
  }

  // Set property 2 to "nandare" in accessor 2.
  {
    auto vertex = acc2->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto property1 = acc2->NameToProperty("property1");
    auto property2 = acc2->NameToProperty("property2");

    ASSERT_TRUE(edge.GetProperty(property1, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(edge.GetProperty(property1, memgraph::storage::View::NEW)->IsNull());
    ASSERT_TRUE(edge.GetProperty(property2, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(edge.GetProperty(property2, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::OLD)->size(), 0);
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW)->size(), 0);

    {
      auto res = edge.SetProperty(property2, memgraph::storage::PropertyValue("nandare"));
      ASSERT_FALSE(res.has_value());
      ASSERT_EQ(res.error(), memgraph::storage::Error::SERIALIZATION_ERROR);
    }
  }

  // Finalize both accessors.
  ASSERT_TRUE(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  acc2->Abort();

  // Check which properties exist.
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto property1 = acc->NameToProperty("property1");
    auto property2 = acc->NameToProperty("property2");

    ASSERT_EQ(edge.GetProperty(property1, memgraph::storage::View::OLD)->ValueInt(), 123);
    ASSERT_TRUE(edge.GetProperty(property2, memgraph::storage::View::OLD)->IsNull());
    {
      auto properties = edge.Properties(memgraph::storage::View::OLD).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property1].ValueInt(), 123);
    }

    ASSERT_EQ(edge.GetProperty(property1, memgraph::storage::View::NEW)->ValueInt(), 123);
    ASSERT_TRUE(edge.GetProperty(property2, memgraph::storage::View::NEW)->IsNull());
    {
      auto properties = edge.Properties(memgraph::storage::View::NEW).value();
      ASSERT_EQ(properties.size(), 1);
      ASSERT_EQ(properties[property1].ValueInt(), 123);
    }

    acc->Abort();
  }
}

TEST(StorageWithProperties, EdgePropertyClear) {
  std::unique_ptr<memgraph::storage::Storage> store(
      new memgraph::storage::InMemoryStorage({.salient = {.items = {.properties_on_edges = true}}}));
  memgraph::storage::Gid gid;
  auto property1 = store->NameToProperty("property1");
  auto property2 = store->NameToProperty("property2");
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    auto et = acc->NameToEdgeType("et5");
    auto edge = acc->CreateEdge(&vertex, &vertex, et).value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), vertex);
    ASSERT_EQ(edge.ToVertex(), vertex);

    auto old_value = edge.SetProperty(property1, memgraph::storage::PropertyValue("value"));
    ASSERT_TRUE(old_value.has_value());
    ASSERT_TRUE(old_value->IsNull());

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    ASSERT_EQ(edge.GetProperty(property1, memgraph::storage::View::OLD)->ValueString(), "value");
    ASSERT_TRUE(edge.GetProperty(property2, memgraph::storage::View::OLD)->IsNull());
    ASSERT_THAT(edge.Properties(memgraph::storage::View::OLD).value(),
                UnorderedElementsAre(std::pair(property1, memgraph::storage::PropertyValue("value"))));

    {
      auto old_values = edge.ClearProperties();
      ASSERT_TRUE(old_values.has_value());
      ASSERT_FALSE(old_values->empty());
    }

    ASSERT_TRUE(edge.GetProperty(property1, memgraph::storage::View::NEW)->IsNull());
    ASSERT_TRUE(edge.GetProperty(property2, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW).value().size(), 0);

    {
      auto old_values = edge.ClearProperties();
      ASSERT_TRUE(old_values.has_value());
      ASSERT_TRUE(old_values->empty());
    }

    ASSERT_TRUE(edge.GetProperty(property1, memgraph::storage::View::NEW)->IsNull());
    ASSERT_TRUE(edge.GetProperty(property2, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW).value().size(), 0);

    acc->Abort();
  }
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto old_value = edge.SetProperty(property2, memgraph::storage::PropertyValue(42));
    ASSERT_TRUE(old_value.has_value());
    ASSERT_TRUE(old_value->IsNull());

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    ASSERT_EQ(edge.GetProperty(property1, memgraph::storage::View::OLD)->ValueString(), "value");
    ASSERT_EQ(edge.GetProperty(property2, memgraph::storage::View::OLD)->ValueInt(), 42);
    ASSERT_THAT(edge.Properties(memgraph::storage::View::OLD).value(),
                UnorderedElementsAre(std::pair(property1, memgraph::storage::PropertyValue("value")),
                                     std::pair(property2, memgraph::storage::PropertyValue(42))));

    {
      auto old_values = edge.ClearProperties();
      ASSERT_TRUE(old_values.has_value());
      ASSERT_FALSE(old_values->empty());
    }

    ASSERT_TRUE(edge.GetProperty(property1, memgraph::storage::View::NEW)->IsNull());
    ASSERT_TRUE(edge.GetProperty(property2, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW).value().size(), 0);

    {
      auto old_values = edge.ClearProperties();
      ASSERT_TRUE(old_values.has_value());
      ASSERT_TRUE(old_values->empty());
    }

    ASSERT_TRUE(edge.GetProperty(property1, memgraph::storage::View::NEW)->IsNull());
    ASSERT_TRUE(edge.GetProperty(property2, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW).value().size(), 0);

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    ASSERT_TRUE(edge.GetProperty(property1, memgraph::storage::View::NEW)->IsNull());
    ASSERT_TRUE(edge.GetProperty(property2, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW).value().size(), 0);

    acc->Abort();
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST(StorageWithoutProperties, EdgePropertyAbort) {
  std::unique_ptr<memgraph::storage::Storage> store(
      new memgraph::storage::InMemoryStorage({.salient = {.items = {.properties_on_edges = false}}}));
  memgraph::storage::Gid gid = memgraph::storage::Gid::FromUint(std::numeric_limits<uint64_t>::max());
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    auto et = acc->NameToEdgeType("et5");
    auto edge = acc->CreateEdge(&vertex, &vertex, et).value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), vertex);
    ASSERT_EQ(edge.ToVertex(), vertex);
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto property = acc->NameToProperty("property5");

    ASSERT_TRUE(edge.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW)->size(), 0);

    {
      auto res = edge.SetProperty(property, memgraph::storage::PropertyValue("temporary"));
      ASSERT_FALSE(res.has_value());
      ASSERT_EQ(res.error(), memgraph::storage::Error::PROPERTIES_DISABLED);
    }

    ASSERT_TRUE(edge.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW)->size(), 0);

    {
      auto res = edge.SetProperty(property, memgraph::storage::PropertyValue("nandare"));
      ASSERT_FALSE(res.has_value());
      ASSERT_EQ(res.error(), memgraph::storage::Error::PROPERTIES_DISABLED);
    }

    ASSERT_TRUE(edge.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW)->size(), 0);

    acc->Abort();
  }
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    auto property = acc->NameToProperty("property5");

    ASSERT_TRUE(edge.GetProperty(property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::OLD)->size(), 0);

    ASSERT_TRUE(edge.GetProperty(property, memgraph::storage::View::NEW)->IsNull());
    ASSERT_EQ(edge.Properties(memgraph::storage::View::NEW)->size(), 0);

    auto other_property = acc->NameToProperty("other");

    ASSERT_TRUE(edge.GetProperty(other_property, memgraph::storage::View::OLD)->IsNull());
    ASSERT_TRUE(edge.GetProperty(other_property, memgraph::storage::View::NEW)->IsNull());

    acc->Abort();
  }
}

TEST(StorageWithoutProperties, EdgePropertyClear) {
  std::unique_ptr<memgraph::storage::Storage> store(
      new memgraph::storage::InMemoryStorage({.salient = {.items = {.properties_on_edges = false}}}));
  memgraph::storage::Gid gid;
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->CreateVertex();
    gid = vertex.Gid();
    auto et = acc->NameToEdgeType("et5");
    auto edge = acc->CreateEdge(&vertex, &vertex, et).value();
    ASSERT_EQ(edge.EdgeType(), et);
    ASSERT_EQ(edge.FromVertex(), vertex);
    ASSERT_EQ(edge.ToVertex(), vertex);
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto vertex = acc->FindVertex(gid, memgraph::storage::View::OLD);
    ASSERT_TRUE(vertex);
    auto edge = vertex->OutEdges(memgraph::storage::View::NEW).value().edges[0];

    ASSERT_EQ(edge.ClearProperties().error(), memgraph::storage::Error::PROPERTIES_DISABLED);

    acc->Abort();
  }
}

TEST(StorageWithProperties, EdgeNonexistentPropertyAPI) {
  std::unique_ptr<memgraph::storage::Storage> store(
      new memgraph::storage::InMemoryStorage({.salient = {.items = {.properties_on_edges = true}}}));

  auto property = store->NameToProperty("property");

  auto acc = store->Access(memgraph::storage::WRITE);
  auto vertex = acc->CreateVertex();
  auto edge = acc->CreateEdge(&vertex, &vertex, acc->NameToEdgeType("edge"));
  ASSERT_TRUE(edge.has_value());

  // Check state before (OLD view).
  ASSERT_EQ(edge->Properties(memgraph::storage::View::OLD).error(), memgraph::storage::Error::NONEXISTENT_OBJECT);
  ASSERT_EQ(edge->GetProperty(property, memgraph::storage::View::OLD).error(),
            memgraph::storage::Error::NONEXISTENT_OBJECT);

  // Check state before (NEW view).
  ASSERT_EQ(edge->Properties(memgraph::storage::View::NEW)->size(), 0);
  ASSERT_EQ(*edge->GetProperty(property, memgraph::storage::View::NEW), memgraph::storage::PropertyValue());

  // Modify edge.
  ASSERT_TRUE(edge->SetProperty(property, memgraph::storage::PropertyValue("value"))->IsNull());

  // Check state after (OLD view).
  ASSERT_EQ(edge->Properties(memgraph::storage::View::OLD).error(), memgraph::storage::Error::NONEXISTENT_OBJECT);
  ASSERT_EQ(edge->GetProperty(property, memgraph::storage::View::OLD).error(),
            memgraph::storage::Error::NONEXISTENT_OBJECT);

  // Check state after (NEW view).
  ASSERT_EQ(edge->Properties(memgraph::storage::View::NEW)->size(), 1);
  ASSERT_EQ(*edge->GetProperty(property, memgraph::storage::View::NEW), memgraph::storage::PropertyValue("value"));

  ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
}

TEST_P(StorageEdgeTest, ConcurrentTransactionsCanCreateNonSequentialOperations) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  memgraph::storage::Gid gid_v1, gid_v2;

  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto v1 = acc->CreateVertex();
    auto v2 = acc->CreateVertex();
    gid_v1 = v1.Gid();
    gid_v2 = v2.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto acc1 = store->Access(memgraph::storage::WRITE);
  auto acc2 = store->Access(memgraph::storage::WRITE);

  auto v1_tx1 = acc1->FindVertex(gid_v1, memgraph::storage::View::NEW);
  auto v2_tx1 = acc1->FindVertex(gid_v2, memgraph::storage::View::NEW);
  auto v1_tx2 = acc2->FindVertex(gid_v1, memgraph::storage::View::NEW);
  auto v2_tx2 = acc2->FindVertex(gid_v2, memgraph::storage::View::NEW);
  ASSERT_TRUE(v1_tx1 && v2_tx1 && v1_tx2 && v2_tx2);

  auto et1 = acc1->NameToEdgeType("Edge1");
  auto et2 = acc2->NameToEdgeType("Edge2");
  auto et3 = acc2->NameToEdgeType("Edge3");

  auto edge1 = acc1->CreateEdge(&*v1_tx1, &*v2_tx1, et1);
  ASSERT_TRUE(edge1.has_value());

  auto edge2 = acc2->CreateEdge(&*v1_tx2, &*v2_tx2, et2);
  ASSERT_TRUE(edge2.has_value());

  auto edge3 = acc1->CreateEdge(&*v1_tx1, &*v2_tx1, et3);
  ASSERT_TRUE(edge3.has_value());

  ASSERT_TRUE(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  ASSERT_TRUE(acc2->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
}

TEST_P(StorageEdgeTest, NonSequentialOperationsOnCurrentTransactionsAreSerializationErrors) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  memgraph::storage::Gid gid_v1, gid_v2;

  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto v1 = acc->CreateVertex();
    auto v2 = acc->CreateVertex();
    gid_v1 = v1.Gid();
    gid_v2 = v2.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto acc1 = store->Access(memgraph::storage::WRITE);
  auto v1_tx1 = acc1->FindVertex(gid_v1, memgraph::storage::View::NEW);
  auto v2_tx1 = acc1->FindVertex(gid_v2, memgraph::storage::View::NEW);
  ASSERT_TRUE(v1_tx1 && v2_tx1);
  auto et = acc1->NameToEdgeType("Edge");
  auto edge1 = acc1->CreateEdge(&*v1_tx1, &*v2_tx1, et);
  ASSERT_TRUE(edge1.has_value());

  auto acc2 = store->Access(memgraph::storage::WRITE);
  auto v1_tx2 = acc2->FindVertex(gid_v1, memgraph::storage::View::NEW);
  auto label = acc2->NameToLabel("Label");
  auto label_result = v1_tx2->AddLabel(label);
  EXPECT_FALSE(label_result.has_value());
  EXPECT_EQ(label_result.error(), memgraph::storage::Error::SERIALIZATION_ERROR);
}

TEST_P(StorageEdgeTest, OnlyNonSequentialOperationsCanBePerformedWhenHeadOperationIsNonSequential) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  memgraph::storage::Gid gid_v1, gid_v2, gid_v3;

  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto v1 = acc->CreateVertex();
    auto v2 = acc->CreateVertex();
    auto v3 = acc->CreateVertex();
    gid_v1 = v1.Gid();
    gid_v2 = v2.Gid();
    gid_v3 = v3.Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto acc1 = store->Access(memgraph::storage::WRITE);
  auto v1_tx1 = acc1->FindVertex(gid_v1, memgraph::storage::View::NEW);
  auto v2_tx1 = acc1->FindVertex(gid_v2, memgraph::storage::View::NEW);
  ASSERT_TRUE(v1_tx1 && v2_tx1);

  auto et1 = acc1->NameToEdgeType("Edge1");
  auto edge1 = acc1->CreateEdge(&*v1_tx1, &*v2_tx1, et1);
  ASSERT_TRUE(edge1.has_value());

  auto acc2 = store->Access(memgraph::storage::WRITE);
  auto v1_tx2 = acc2->FindVertex(gid_v1, memgraph::storage::View::NEW);
  auto v3_tx2 = acc2->FindVertex(gid_v3, memgraph::storage::View::NEW);
  ASSERT_TRUE(v1_tx2 && v3_tx2);

  auto et2 = acc2->NameToEdgeType("Edge2");
  auto edge2 = acc2->CreateEdge(&*v1_tx2, &*v3_tx2, et2);
  ASSERT_TRUE(edge2.has_value());

  auto et3 = acc2->NameToEdgeType("Edge3");
  auto v2_tx2 = acc2->FindVertex(gid_v2, memgraph::storage::View::NEW);
  ASSERT_TRUE(v2_tx2);
  auto edge3 = acc2->CreateEdge(&*v1_tx2, &*v2_tx2, et3);
  ASSERT_TRUE(edge3.has_value());

  auto label = acc2->NameToLabel("Label");
  auto label_result = v1_tx2->AddLabel(label);
  EXPECT_FALSE(label_result.has_value());
  EXPECT_EQ(label_result.error(), memgraph::storage::Error::SERIALIZATION_ERROR);

  ASSERT_TRUE(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
namespace {
// A dense vertex fed by many sources, plus one source linked to it by two parallel edges and one edge back.
// Deleting next to the dense vertex has to pick the right entries out of its adjacency even when several of them
// point at the same opposing vertex.
struct DenseVertexDataset {
  static constexpr int kOtherSources = 50;

  memgraph::storage::Gid hub;
  memgraph::storage::Gid source;
  memgraph::storage::Gid deleted_edge;
  memgraph::storage::Gid parallel_edge;
  memgraph::storage::Gid back_edge;
  std::vector<memgraph::storage::Gid> other_edges;
};

DenseVertexDataset CreateDenseVertexDataset(memgraph::storage::Storage &store) {
  DenseVertexDataset dataset;
  auto acc = store.Access(memgraph::storage::WRITE);
  auto hub = acc->CreateVertex();
  auto source = acc->CreateVertex();
  auto et = acc->NameToEdgeType("et");
  for (int i = 0; i < DenseVertexDataset::kOtherSources; ++i) {
    auto other = acc->CreateVertex();
    dataset.other_edges.push_back(acc->CreateEdge(&other, &hub, et)->Gid());
  }
  dataset.deleted_edge = acc->CreateEdge(&source, &hub, et)->Gid();
  dataset.parallel_edge = acc->CreateEdge(&source, &hub, et)->Gid();
  dataset.back_edge = acc->CreateEdge(&hub, &source, et)->Gid();
  dataset.hub = hub.Gid();
  dataset.source = source.Gid();
  EXPECT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  return dataset;
}

std::vector<memgraph::storage::Gid> EdgeGids(auto const &edges) {
  std::vector<memgraph::storage::Gid> gids;
  for (auto const &edge : edges) gids.push_back(edge.Gid());
  return gids;
}
}  // namespace

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, DeleteOneOfParallelEdgesIntoDenseVertex) {
  using memgraph::storage::View;
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  auto const dataset = CreateDenseVertexDataset(*store);

  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto source = acc->FindVertex(dataset.source, View::OLD);
    ASSERT_TRUE(source);
    auto out_edges = Materialise(source->OutEdges(View::OLD)->edges);
    auto to_delete = std::ranges::find_if(out_edges, [&](auto const &e) { return e.Gid() == dataset.deleted_edge; });
    ASSERT_NE(to_delete, out_edges.end());
    auto res = acc->DetachDelete({}, {&*to_delete}, false);
    ASSERT_TRUE(res.has_value());
    ASSERT_TRUE(*res);
    EXPECT_THAT(EdgeGids((*res)->second), UnorderedElementsAre(dataset.deleted_edge));
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto acc = store->Access(memgraph::storage::WRITE);
  auto hub = acc->FindVertex(dataset.hub, View::OLD);
  auto source = acc->FindVertex(dataset.source, View::OLD);
  ASSERT_TRUE(hub);
  ASSERT_TRUE(source);
  auto expected_hub_in = dataset.other_edges;
  expected_hub_in.push_back(dataset.parallel_edge);
  EXPECT_THAT(EdgeGids(hub->InEdges(View::OLD)->edges), testing::UnorderedElementsAreArray(expected_hub_in));
  EXPECT_THAT(EdgeGids(hub->OutEdges(View::OLD)->edges), UnorderedElementsAre(dataset.back_edge));
  EXPECT_THAT(EdgeGids(source->OutEdges(View::OLD)->edges), UnorderedElementsAre(dataset.parallel_edge));
  EXPECT_THAT(EdgeGids(source->InEdges(View::OLD)->edges), UnorderedElementsAre(dataset.back_edge));
}

// Edges at the front of the dense vertex's adjacency, so its scan has to walk the whole vector to find them all.
// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, DeleteEdgesFromManySourcesIntoDenseVertex) {
  using memgraph::storage::View;
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  auto const dataset = CreateDenseVertexDataset(*store);
  constexpr int kDeletedOtherEdges = 30;
  std::vector<memgraph::storage::Gid> to_delete_gids(dataset.other_edges.begin(),
                                                     dataset.other_edges.begin() + kDeletedOtherEdges);
  to_delete_gids.push_back(dataset.deleted_edge);

  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto hub = acc->FindVertex(dataset.hub, View::OLD);
    ASSERT_TRUE(hub);
    auto in_edges = Materialise(hub->InEdges(View::OLD)->edges);
    std::vector<memgraph::storage::EdgeAccessor *> to_delete;
    for (auto &edge : in_edges) {
      if (std::ranges::find(to_delete_gids, edge.Gid()) != to_delete_gids.end()) to_delete.push_back(&edge);
    }
    ASSERT_EQ(to_delete.size(), to_delete_gids.size());
    auto res = acc->DetachDelete({}, to_delete, false);
    ASSERT_TRUE(res.has_value());
    ASSERT_TRUE(*res);
    EXPECT_THAT(EdgeGids((*res)->second), testing::UnorderedElementsAreArray(to_delete_gids));
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto acc = store->Access(memgraph::storage::WRITE);
  auto hub = acc->FindVertex(dataset.hub, View::OLD);
  auto source = acc->FindVertex(dataset.source, View::OLD);
  ASSERT_TRUE(hub);
  ASSERT_TRUE(source);
  std::vector<memgraph::storage::Gid> expected_hub_in(dataset.other_edges.begin() + kDeletedOtherEdges,
                                                      dataset.other_edges.end());
  expected_hub_in.push_back(dataset.parallel_edge);
  EXPECT_THAT(EdgeGids(hub->InEdges(View::OLD)->edges), testing::UnorderedElementsAreArray(expected_hub_in));
  EXPECT_THAT(EdgeGids(hub->OutEdges(View::OLD)->edges), UnorderedElementsAre(dataset.back_edge));
  EXPECT_THAT(EdgeGids(source->OutEdges(View::OLD)->edges), UnorderedElementsAre(dataset.parallel_edge));
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, DetachDeleteVertexWithParallelEdgesIntoDenseVertex) {
  using memgraph::storage::View;
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));
  auto const dataset = CreateDenseVertexDataset(*store);

  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto source = acc->FindVertex(dataset.source, View::OLD);
    ASSERT_TRUE(source);
    auto res = acc->DetachDeleteVertex(&*source);
    ASSERT_TRUE(res.has_value());
    ASSERT_TRUE(*res);
    EXPECT_THAT(EdgeGids((*res)->second),
                UnorderedElementsAre(dataset.deleted_edge, dataset.parallel_edge, dataset.back_edge));
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto acc = store->Access(memgraph::storage::WRITE);
  auto hub = acc->FindVertex(dataset.hub, View::OLD);
  ASSERT_TRUE(hub);
  EXPECT_FALSE(acc->FindVertex(dataset.source, View::OLD));
  EXPECT_THAT(EdgeGids(hub->InEdges(View::OLD)->edges), testing::UnorderedElementsAreArray(dataset.other_edges));
  EXPECT_TRUE(hub->OutEdges(View::OLD)->edges.empty());
}

TEST(StorageEdgeDeleteAbort, SerializationErrorMidDeleteLeavesNoDuplicateAdjacency) {
  using memgraph::storage::View;
  std::unique_ptr<memgraph::storage::Storage> store(
      new memgraph::storage::InMemoryStorage({.salient = {.items = {.properties_on_edges = true}}}));

  memgraph::storage::Gid gid_from;
  memgraph::storage::Gid gid_to;
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    auto from = acc->CreateVertex();
    auto to = acc->CreateVertex();
    gid_from = from.Gid();
    gid_to = to.Gid();
    auto et = acc->NameToEdgeType("et");
    for (int i = 0; i < 3; ++i) ASSERT_TRUE(acc->CreateEdge(&from, &to, et).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto acc1 = store->Access(memgraph::storage::WRITE);
  auto acc2 = store->Access(memgraph::storage::WRITE);

  // acc2 holds an uncommitted write on the middle edge, so acc1's delete fails part-way whichever end it starts from.
  {
    auto from = acc2->FindVertex(gid_from, View::OLD);
    ASSERT_TRUE(from);
    auto edges = from->OutEdges(View::NEW)->edges;
    ASSERT_EQ(edges.size(), 3);
    ASSERT_TRUE(edges[1].SetProperty(acc2->NameToProperty("p"), memgraph::storage::PropertyValue(1)).has_value());
  }
  {
    auto from = acc1->FindVertex(gid_from, View::OLD);
    ASSERT_TRUE(from);
    // DetachDelete takes pointers, so this is one of the few callers that needs the edges to
    // exist somewhere it can point at rather than be built as it looks at them.
    auto edges = Materialise(from->OutEdges(View::NEW)->edges);
    ASSERT_EQ(edges.size(), 3);
    std::vector<memgraph::storage::EdgeAccessor *> to_delete{&edges[0], &edges[1], &edges[2]};
    auto res = acc1->DetachDelete({}, to_delete, false);
    ASSERT_FALSE(res.has_value());
    ASSERT_EQ(res.error(), memgraph::storage::Error::SERIALIZATION_ERROR);
  }
  acc1->Abort();
  acc2->Abort();

  auto acc = store->Access(memgraph::storage::WRITE);
  auto from = acc->FindVertex(gid_from, View::OLD);
  auto to = acc->FindVertex(gid_to, View::OLD);
  ASSERT_TRUE(from);
  ASSERT_TRUE(to);
  EXPECT_EQ(from->OutEdges(View::OLD)->edges.size(), 3);
  EXPECT_EQ(to->InEdges(View::OLD)->edges.size(), 3);
  EXPECT_EQ(store->GetBaseInfo().edge_count, 3);
}

class StorageEdgeCreateAbort : public ::testing::TestWithParam<memgraph::storage::Error> {};

INSTANTIATE_TEST_SUITE_P(ToVertexFailures, StorageEdgeCreateAbort,
                         ::testing::Values(memgraph::storage::Error::SERIALIZATION_ERROR,
                                           memgraph::storage::Error::DELETED_OBJECT));

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeCreateAbort, FailureOnToVertexLeavesFromVertexWritable) {
  using memgraph::storage::View;
  memgraph::storage::Config config{};
  config.gc.type = memgraph::storage::Config::Gc::Type::NONE;
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(config));

  memgraph::storage::Gid gid_from;
  memgraph::storage::Gid gid_to;
  memgraph::storage::Gid gid_other;
  {
    auto acc = store->Access(memgraph::storage::WRITE);
    gid_from = acc->CreateVertex().Gid();
    gid_to = acc->CreateVertex().Gid();
    gid_other = acc->CreateVertex().Gid();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto const et = store->NameToEdgeType("et");
  auto const prop = store->NameToProperty("p");

  // acc1 has an uncommitted sequential edge create on `from`. For SERIALIZATION_ERROR, acc2 blocks `to`.
  auto acc1 = store->Access(memgraph::storage::WRITE);
  {
    auto from = acc1->FindVertex(gid_from, View::OLD);
    auto other = acc1->FindVertex(gid_other, View::OLD);
    ASSERT_TRUE(from && other);
    ASSERT_TRUE(acc1->CreateEdge(&*from, &*other, et).has_value());
  }
  auto acc2 = store->Access(memgraph::storage::WRITE);
  if (GetParam() == memgraph::storage::Error::SERIALIZATION_ERROR) {
    auto to = acc2->FindVertex(gid_to, View::OLD);
    ASSERT_TRUE(to);
    ASSERT_TRUE(to->SetProperty(prop, memgraph::storage::PropertyValue(1)).has_value());
  }

  // acc3 passes the check on `from` as non-sequential, then fails on `to`.
  {
    auto acc3 = store->Access(memgraph::storage::WRITE);
    auto from = acc3->FindVertex(gid_from, View::OLD);
    auto to = acc3->FindVertex(gid_to, View::OLD);
    ASSERT_TRUE(from && to);
    if (GetParam() == memgraph::storage::Error::DELETED_OBJECT) ASSERT_TRUE(acc3->DeleteVertex(&*to).has_value());
    auto const res = acc3->CreateEdge(&*from, &*to, et);
    ASSERT_FALSE(res.has_value());
    ASSERT_EQ(res.error(), GetParam());
    acc3->Abort();
  }
  acc2->Abort();
  ASSERT_TRUE(acc1->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());

  auto acc4 = store->Access(memgraph::storage::WRITE);
  auto from = acc4->FindVertex(gid_from, View::OLD);
  ASSERT_TRUE(from);
  EXPECT_TRUE(from->SetProperty(prop, memgraph::storage::PropertyValue(2)).has_value());
}

// An edge keeps its properties in the same store a vertex does, so it answers a set of them in one
// pass over the record the same way. Values come back in the order the read needed, and anything
// the edge does not carry reads back as Null so every slot is filled.
TEST_P(StorageEdgeTest, EdgeReadsASetOfPropertiesInOnePass) {
  std::unique_ptr<memgraph::storage::Storage> store(new memgraph::storage::InMemoryStorage(
      {.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                             .storage_light_edge = GetParam().light_edge}}}));

  auto acc = store->Access(memgraph::storage::WRITE);
  auto vertex = acc->CreateVertex();
  auto et = acc->NameToEdgeType("et");
  auto edge = acc->CreateEdge(&vertex, &vertex, et).value();

  // Interned in this order, so their ids ascend in it and name order is the order the record holds.
  auto const first = acc->NameToProperty("first");
  auto const second = acc->NameToProperty("second");
  auto const absent = acc->NameToProperty("absent");

  if (GetParam().properties_on_edges) {
    ASSERT_TRUE(edge.SetProperty(first, memgraph::storage::PropertyValue(7)).has_value());
    ASSERT_TRUE(edge.SetProperty(second, memgraph::storage::PropertyValue("seven")).has_value());
  }

  auto const paths =
      memgraph::storage::OrderedPropertyPaths{std::vector<memgraph::storage::PropertyPath>{first, second, absent}};
  auto values = std::array<memgraph::storage::PropertyValue, 3>{};
  auto const read =
      edge.ReadPropertyValues<memgraph::storage::EmbeddingRead::Value>(paths, values, memgraph::storage::View::NEW);
  ASSERT_TRUE(read.has_value());

  if (GetParam().properties_on_edges) {
    EXPECT_EQ(values[0].ValueInt(), 7);
    EXPECT_EQ(values[1].ValueString(), "seven");
  } else {
    // An edge that holds no properties answers Null for every one asked for, which is what reading
    // them one at a time does, so moving a read into one pass cannot change an answer.
    EXPECT_TRUE(values[0].IsNull());
    EXPECT_TRUE(values[1].IsNull());
  }
  EXPECT_TRUE(values[2].IsNull());
}

#ifdef MG_ENTERPRISE
// An expansion can be thinned in place by a predicate over its triples, without building an accessor for each edge.
// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(StorageEdgeTest, ExpandedEdgesTriplesAreReadAndRetainedInPlace) {
  namespace ms = memgraph::storage;
  std::unique_ptr<ms::Storage> store(
      new ms::InMemoryStorage({.salient = {.items = {.properties_on_edges = GetParam().properties_on_edges,
                                                     .storage_light_edge = GetParam().light_edge}}}));
  auto acc = store->Access(ms::WRITE);
  auto from = acc->CreateVertex();
  auto to = acc->CreateVertex();
  auto const kept_type = acc->NameToEdgeType("kept");
  auto const dropped_type = acc->NameToEdgeType("dropped");
  ASSERT_TRUE(acc->CreateEdge(&from, &to, kept_type).has_value());
  ASSERT_TRUE(acc->CreateEdge(&from, &to, dropped_type).has_value());
  ASSERT_TRUE(acc->CreateEdge(&from, &to, kept_type).has_value());

  auto expanded = from.OutEdges(ms::View::NEW);
  ASSERT_TRUE(expanded.has_value());
  auto &edges = expanded->edges;
  auto const before = Materialise(edges);
  ASSERT_EQ(before.size(), 3U);
  ASSERT_EQ(edges.size(), 3U);
  for (auto const &edge : before) EXPECT_EQ(edge.ToVertex(), to);

  std::vector<ms::EdgeTypeId> asked;
  edges.Retain([&](ms::EdgeTriple const &triple) {
    asked.push_back(std::get<0>(triple));
    return std::get<0>(triple) == kept_type;
  });
  std::vector<ms::EdgeTypeId> expected_asked;
  for (auto const &edge : before) expected_asked.push_back(edge.EdgeType());
  EXPECT_EQ(asked, expected_asked) << "each edge is asked once, in adjacency order";

  auto const after = Materialise(edges);
  ASSERT_EQ(after.size(), 2U);
  EXPECT_EQ(edges.size(), 2U);
  for (auto const &edge : after) {
    EXPECT_EQ(edge.EdgeType(), kept_type);
    EXPECT_EQ(edge.FromVertex(), from);
    EXPECT_EQ(edge.ToVertex(), to);
  }
  std::vector<decltype(before[0].edge_)> expected_kept;
  for (auto const &edge : before) {
    if (edge.EdgeType() == kept_type) expected_kept.push_back(edge.edge_);
  }
  ASSERT_EQ(expected_kept.size(), after.size());
  for (std::size_t i = 0; i != after.size(); ++i) {
    EXPECT_EQ(after[i].edge_, expected_kept[i]) << "the kept edges are the same ones, in order";
  }
  ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
}
#endif
