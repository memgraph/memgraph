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

#include "gmock/gmock.h"
#include "gtest/gtest.h"

#include <array>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <thread>

#include "rpc/client.hpp"
#include "rpc/file_replication_handler.hpp"
#include "rpc/server.hpp"
#include "rpc/utils.hpp"  // Needs to be included last so that SLK definitions are seen
#include "storage/v2/constraints/existence_constraints.hpp"
#include "storage/v2/constraints/type_constraints.hpp"
#include "storage/v2/indices/active_indices_updater.hpp"
#include "storage/v2/indices/point_index.hpp"
#include "storage/v2/indices/vector_index.hpp"
#include "storage/v2/inmemory/edge_property_index.hpp"
#include "storage/v2/inmemory/edge_type_index.hpp"
#include "storage/v2/inmemory/edge_type_property_index.hpp"
#include "storage/v2/inmemory/label_index.hpp"
#include "storage/v2/inmemory/label_property_index.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/inmemory/unique_constraints.hpp"
#include "storage/v2/inmemory/vertex_property_index.hpp"
#include "storage/v2/point.hpp"
#include "storage/v2/property_value.hpp"
#include "utils/observer.hpp"

using memgraph::communication::ClientContext;
using memgraph::communication::ServerContext;
using memgraph::io::network::Endpoint;
using memgraph::rpc::Client;
using memgraph::rpc::RpcTimeoutException;
using memgraph::rpc::Server;
using memgraph::slk::Load;
using memgraph::storage::ActiveIndices;
using memgraph::storage::ActiveIndicesPtr;
using memgraph::storage::ActiveIndicesStore;
using memgraph::storage::ActiveIndicesUpdater;
using memgraph::storage::Config;
using memgraph::storage::CoordinateReferenceSystem;
using memgraph::storage::Edge;
using memgraph::storage::EdgePropertyIndex;
using memgraph::storage::EdgeRef;
using memgraph::storage::EdgeTypeId;
using memgraph::storage::EdgeTypeIndex;
using memgraph::storage::EdgeTypePropertyIndex;
using memgraph::storage::ExistenceConstraints;
using memgraph::storage::Gid;
using memgraph::storage::InMemoryLabelPropertyIndex;
using memgraph::storage::InMemoryStorage;
using memgraph::storage::InMemoryUniqueConstraints;
using memgraph::storage::LabelId;
using memgraph::storage::LabelIndex;
using memgraph::storage::Point2d;
using memgraph::storage::PointIndexStorage;
using memgraph::storage::ProgressCallback;
using memgraph::storage::PropertyId;
using memgraph::storage::PropertyPath;
using memgraph::storage::PropertyValue;
using memgraph::storage::TypeConstraintKind;
using memgraph::storage::TypeConstraints;
using memgraph::storage::VectorIndex;
using memgraph::storage::VectorIndexSpec;
using memgraph::storage::VectorLabelFilter;
using memgraph::storage::VectorMatchMode;
using memgraph::storage::Vertex;
using memgraph::storage::durability::ParallelizedSchemaCreationInfo;
using memgraph::storage::replication::SnapshotReq;
using memgraph::storage::replication::SnapshotRes;
using memgraph::storage::replication::SnapshotRpc;
using memgraph::utils::Observer;
using memgraph::utils::SkipList;
using memgraph::utils::UUID;

using namespace std::string_view_literals;
using namespace std::literals::chrono_literals;

static constexpr unum::usearch::metric_kind_t metric = unum::usearch::metric_kind_t::l2sq_k;
static constexpr std::size_t resize_coefficient = 2;
static constexpr uint16_t kDimension = 2;
static constexpr uint16_t kCapacity = 16;
static constexpr unum::usearch::scalar_kind_t kScalarKind = unum::usearch::scalar_kind_t::f32_k;

class SnapshotRpcProgressTest : public ::testing::Test {
 public:
  std::filesystem::path main_directory{std::filesystem::temp_directory_path() /
                                       "MG_test_unit_snapshot_rpc_progress_main"};

  void SetUp() override {
    Clear();
    InitActiveIndicesStore();
  }

  void TearDown() override { Clear(); }

  void Clear() const {
    if (std::filesystem::exists(main_directory)) {
      std::filesystem::remove_all(main_directory);
    }
  }

  Config main_conf = [&] {
    Config config{
        .durability =
            {
                .snapshot_wal_mode = Config::Durability::SnapshotWalMode::PERIODIC_SNAPSHOT_WITH_WAL,
            },
        .salient.items = {.properties_on_edges = false},
    };
    UpdatePaths(config, main_directory);
    return config;
  }();

  InMemoryStorage storage{main_conf};
  ActiveIndicesStore active_indices_store_;

  void InitActiveIndicesStore() {
    active_indices_store_.WithLock([](ActiveIndicesPtr &ai) {
      ai = std::make_shared<ActiveIndices>(std::make_shared<LabelIndex::ActiveIndices>(),
                                           std::make_shared<InMemoryLabelPropertyIndex::ActiveIndices>(),
                                           std::make_shared<EdgeTypeIndex::ActiveIndices>(),
                                           std::make_shared<EdgeTypePropertyIndex::ActiveIndices>(),
                                           std::make_shared<EdgePropertyIndex::ActiveIndices>(),
                                           std::make_shared<memgraph::storage::VertexPropertyIndex::ActiveIndices>(),
                                           std::make_shared<memgraph::storage::TextIndex::ActiveIndices>(),
                                           std::make_shared<memgraph::storage::TextEdgeIndex::ActiveIndices>(),
                                           std::make_shared<memgraph::storage::PointIndexStorage::ActiveIndices>(),
                                           std::make_shared<memgraph::storage::VectorIndex::ActiveIndices>(),
                                           std::make_shared<memgraph::storage::VectorEdgeIndex::ActiveIndices>());
    });
  }
};

// Standalone: progress is reported through a ProgressCallback, so there is no interface to implement. The tests wrap
// this in a lambda and assert the call count, which is exactly the number of items the operation visits.
class MockedSnapshotObserver final {
 public:
  MOCK_METHOD(void, Update, ());
};

namespace {

// Bound to an ephemeral port so consecutive tests can't collide on a socket still in TIME_WAIT.
Endpoint const kAnyPort{"127.0.0.1", 0};

// Only stops a hang; reaching it means a step never happened, which fails the test's assertion.
constexpr auto kStepTimeout = 30s;

// A timeout no test in this file can cross: the property under test is the protocol, not the clock.
constexpr int kGenerousTimeoutMs = 10'000;

}  // namespace

TEST_F(SnapshotRpcProgressTest, TestLabelIndexSingleThreadedNoVertices) {
  LabelIndex label_idx;

  auto label = LabelId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  std::optional<ParallelizedSchemaCreationInfo> par_schema_info = std::nullopt;
  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };

  EXPECT_CALL(*mocked_observer, Update()).Times(0);
  auto updater = ActiveIndicesUpdater{active_indices_store_};
  ASSERT_TRUE(label_idx.CreateIndexOnePass(label, vertices.access(), par_schema_info, updater, on_progress));
}

TEST_F(SnapshotRpcProgressTest, TestLabelIndexSingleThreadedVertices) {
  LabelIndex label_idx;

  auto label = LabelId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  {
    auto acc = vertices.access();
    for (uint32_t i = 1; i <= 5; i++) {
      auto [_, inserted] = acc.insert(Vertex{Gid::FromUint(i), nullptr});
      ASSERT_TRUE(inserted);
    }
  }

  std::optional<ParallelizedSchemaCreationInfo> par_schema_info = std::nullopt;

  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };
  EXPECT_CALL(*mocked_observer, Update()).Times(5);
  auto updater = ActiveIndicesUpdater{active_indices_store_};
  ASSERT_TRUE(label_idx.CreateIndexOnePass(label, vertices.access(), par_schema_info, updater, on_progress));
}

TEST_F(SnapshotRpcProgressTest, TestLabelIndexMultiThreadedVertices) {
  LabelIndex label_idx;

  auto label = LabelId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  {
    auto acc = vertices.access();
    for (uint32_t i = 1; i <= 5; i++) {
      auto [_, inserted] = acc.insert(Vertex{Gid::FromUint(i), nullptr});
      ASSERT_TRUE(inserted);
    }
  }

  auto par_schema_info = ParallelizedSchemaCreationInfo{
      .vertex_recovery_info = std::vector<std::pair<Gid, uint64_t>>{{Gid::FromUint(1), 2}, {Gid::FromUint(3), 3}},
      .thread_count = 2};

  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };
  EXPECT_CALL(*mocked_observer, Update()).Times(5);
  auto updater = ActiveIndicesUpdater{active_indices_store_};
  ASSERT_TRUE(label_idx.CreateIndexOnePass(label, vertices.access(), par_schema_info, updater, on_progress));
}

TEST_F(SnapshotRpcProgressTest, TestLabelPropertyIndexSingleThreadedNoVertices) {
  InMemoryLabelPropertyIndex label_prop_idx;

  auto label = LabelId::FromUint(1);
  auto prop = PropertyId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  std::optional<ParallelizedSchemaCreationInfo> par_schema_info = std::nullopt;
  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };

  EXPECT_CALL(*mocked_observer, Update()).Times(0);
  auto updater = ActiveIndicesUpdater{active_indices_store_};
  ASSERT_TRUE(label_prop_idx.CreateIndexOnePass(
      label, std::vector{PropertyPath{prop}}, vertices.access(), par_schema_info, updater, nullptr, on_progress));
}

TEST_F(SnapshotRpcProgressTest, TestLabelPropertyIndexSingleThreadedVertices) {
  InMemoryLabelPropertyIndex label_prop_idx;

  auto label = LabelId::FromUint(1);
  auto prop = PropertyId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  {
    auto acc = vertices.access();
    for (uint32_t i = 1; i <= 5; i++) {
      auto [_, inserted] = acc.insert(Vertex{Gid::FromUint(i), nullptr});
      ASSERT_TRUE(inserted);
    }
  }

  std::optional<ParallelizedSchemaCreationInfo> par_schema_info = std::nullopt;

  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };
  EXPECT_CALL(*mocked_observer, Update()).Times(5);
  auto updater = ActiveIndicesUpdater{active_indices_store_};
  ASSERT_TRUE(label_prop_idx.CreateIndexOnePass(
      label, std::vector{PropertyPath{prop}}, vertices.access(), par_schema_info, updater, nullptr, on_progress));
}

TEST_F(SnapshotRpcProgressTest, TestLabelPropertiesIndexSingleThreadedVertices) {
  InMemoryLabelPropertyIndex label_prop_idx;

  auto label = LabelId::FromUint(1);
  auto prop_a = PropertyId::FromUint(1);
  auto prop_b = PropertyId::FromUint(2);
  auto prop_c = PropertyId::FromUint(3);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  {
    auto acc = vertices.access();
    for (uint32_t i = 1; i <= 5; i++) {
      auto [_, inserted] = acc.insert(Vertex{Gid::FromUint(i), nullptr});
      ASSERT_TRUE(inserted);
    }
  }

  std::optional<ParallelizedSchemaCreationInfo> par_schema_info = std::nullopt;

  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };
  EXPECT_CALL(*mocked_observer, Update()).Times(5);
  auto updater = ActiveIndicesUpdater{active_indices_store_};
  ASSERT_TRUE(
      label_prop_idx.CreateIndexOnePass(label,
                                        std::vector{PropertyPath{prop_c}, PropertyPath{prop_a}, PropertyPath{prop_b}},
                                        vertices.access(),
                                        par_schema_info,
                                        updater,
                                        nullptr,
                                        on_progress));
}

TEST_F(SnapshotRpcProgressTest, TestLabelPropertyIndexMultiThreadedVertices) {
  InMemoryLabelPropertyIndex label_prop_idx;

  auto label = LabelId::FromUint(1);
  auto prop = PropertyId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  {
    auto acc = vertices.access();
    for (uint32_t i = 1; i <= 5; i++) {
      auto [_, inserted] = acc.insert(Vertex{Gid::FromUint(i), nullptr});
      ASSERT_TRUE(inserted);
    }
  }

  auto par_schema_info = ParallelizedSchemaCreationInfo{
      .vertex_recovery_info = std::vector<std::pair<Gid, uint64_t>>{{Gid::FromUint(1), 2}, {Gid::FromUint(3), 3}},
      .thread_count = 2};

  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };
  EXPECT_CALL(*mocked_observer, Update()).Times(5);
  auto updater = ActiveIndicesUpdater{active_indices_store_};
  ASSERT_TRUE(label_prop_idx.CreateIndexOnePass(
      label, std::vector{PropertyPath{prop}}, vertices.access(), par_schema_info, updater, nullptr, on_progress));
}

TEST_F(SnapshotRpcProgressTest, TestLabelPropertiesIndexMultiThreadedVertices) {
  InMemoryLabelPropertyIndex label_prop_idx;

  auto label = LabelId::FromUint(1);
  auto prop_a = PropertyId::FromUint(1);
  auto prop_b = PropertyId::FromUint(2);
  auto prop_c = PropertyId::FromUint(3);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  {
    auto acc = vertices.access();
    for (uint32_t i = 1; i <= 5; i++) {
      auto [_, inserted] = acc.insert(Vertex{Gid::FromUint(i), nullptr});
      ASSERT_TRUE(inserted);
    }
  }

  auto par_schema_info = ParallelizedSchemaCreationInfo{
      .vertex_recovery_info = std::vector<std::pair<Gid, uint64_t>>{{Gid::FromUint(1), 2}, {Gid::FromUint(3), 3}},
      .thread_count = 2};

  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };
  EXPECT_CALL(*mocked_observer, Update()).Times(5);
  auto updater = ActiveIndicesUpdater{active_indices_store_};
  ASSERT_TRUE(
      label_prop_idx.CreateIndexOnePass(label,
                                        std::vector{PropertyPath{prop_c}, PropertyPath{prop_a}, PropertyPath{prop_b}},
                                        vertices.access(),
                                        par_schema_info,
                                        updater,
                                        nullptr,
                                        on_progress));
}

// A handler that answers immediately never trips a configured timeout.
TEST_F(SnapshotRpcProgressTest, SnapshotRpcNoTimeout) {
  ServerContext server_context;
  Server rpc_server{kAnyPort, &server_context, /* workers */ 1};
  auto const on_exit = memgraph::utils::OnScopeExit{[&rpc_server] {
    ASSERT_TRUE(rpc_server.Shutdown());
    rpc_server.AwaitShutdown();
  }};

  rpc_server.Register<SnapshotRpc>(
      [](std::optional<memgraph::rpc::FileReplicationHandler> const & /*file_replication_handler*/,
         uint64_t const request_version,
         auto *req_reader,
         auto *res_builder) {
        SnapshotReq req;
        Load(&req, req_reader);
        SnapshotRes res{1, 2};
        memgraph::rpc::SendFinalResponse(res, request_version, res_builder);
      });

  ASSERT_TRUE(rpc_server.Start());

  auto const rpc_timeouts = std::array{std::pair{"SnapshotReq"sv, kGenerousTimeoutMs}};
  ClientContext client_context;
  Client client{rpc_server.endpoint(), &client_context, rpc_timeouts};

  auto stream = client.Stream<SnapshotRpc>(UUID{}, UUID{});
  EXPECT_NO_THROW(stream.SendAndWaitProgress());
}

// The per-message timeout restarts on every InProgressRes. The handler is silent for well over the timeout in total,
// so the call can only succeed if each heartbeat restarts the deadline. Each individual gap sits an order of magnitude
// below the timeout, and sleep_for never returns early, so the total is a guaranteed lower bound rather than a race.
TEST_F(SnapshotRpcProgressTest, SnapshotRpcProgress) {
  static constexpr auto kHeartbeatGap = 50ms;
  static constexpr int kHeartbeats = 20;
  static constexpr int kTimeoutMs = 500;
  static constexpr auto kTotalServerTime = kHeartbeatGap * kHeartbeats;
  static_assert(kTotalServerTime >= 2 * std::chrono::milliseconds{kTimeoutMs});
  static_assert(10 * kHeartbeatGap <= std::chrono::milliseconds{kTimeoutMs});

  ServerContext server_context;
  Server rpc_server{kAnyPort, &server_context, /* workers */ 1};
  auto const on_exit = memgraph::utils::OnScopeExit{[&rpc_server] {
    ASSERT_TRUE(rpc_server.Shutdown());
    rpc_server.AwaitShutdown();
  }};

  rpc_server.Register<SnapshotRpc>(
      [](std::optional<memgraph::rpc::FileReplicationHandler> const & /*file_replication_handler*/,
         uint64_t const request_version,
         auto *req_reader,
         auto *res_builder) {
        SnapshotReq req;
        Load(&req, req_reader);
        for (int i = 0; i < kHeartbeats; ++i) {
          std::this_thread::sleep_for(kHeartbeatGap);
          memgraph::rpc::SendInProgressMsg(res_builder);
        }
        SnapshotRes res{1, 1};
        memgraph::rpc::SendFinalResponse(res, request_version, res_builder);
      });

  ASSERT_TRUE(rpc_server.Start());

  auto const rpc_timeouts = std::array{std::pair{"SnapshotReq"sv, kTimeoutMs}};
  ClientContext client_context;
  Client client{rpc_server.endpoint(), &client_context, rpc_timeouts};

  auto const start = std::chrono::steady_clock::now();
  auto stream = client.Stream<SnapshotRpc>(UUID{}, UUID{});
  EXPECT_NO_THROW(stream.SendAndWaitProgress());
  auto const elapsed = std::chrono::steady_clock::now() - start;

  // Documents that the call really outlived the timeout, which is what makes the success meaningful.
  EXPECT_GE(elapsed, kTotalServerTime);
}

// Once the handler goes quiet after an InProgressRes, the client times out. The handler is held on a condition variable
// the test only releases after the throw has been observed, so the client can't receive anything before the deadline
// no matter how the threads are scheduled.
TEST_F(SnapshotRpcProgressTest, SnapshotRpcTimeout) {
  std::mutex mutex;
  std::condition_variable cv;
  bool response_released = false;

  ServerContext server_context;
  Server rpc_server{kAnyPort, &server_context, /* workers */ 1};

  rpc_server.Register<SnapshotRpc>(
      [&](std::optional<memgraph::rpc::FileReplicationHandler> const & /*file_replication_handler*/,
          uint64_t const request_version,
          auto *req_reader,
          auto *res_builder) {
        SnapshotReq req;
        Load(&req, req_reader);
        memgraph::rpc::SendInProgressMsg(res_builder);
        {
          std::unique_lock lock{mutex};
          cv.wait_for(lock, kStepTimeout, [&] { return response_released; });
        }
        try {
          SnapshotRes res{1, 1};
          memgraph::rpc::SendFinalResponse(res, request_version, res_builder);
        } catch (...) {
          // The client has already timed out and closed the socket.
        }
      });

  ASSERT_TRUE(rpc_server.Start());

  auto const rpc_timeouts = std::array{std::pair{"SnapshotReq"sv, 100}};
  ClientContext client_context;
  Client client{rpc_server.endpoint(), &client_context, rpc_timeouts};

  auto stream = client.Stream<SnapshotRpc>(UUID{}, UUID{});
  EXPECT_THROW(stream.SendAndWaitProgress(), RpcTimeoutException);

  {
    std::lock_guard const lock{mutex};
    response_released = true;
  }
  cv.notify_all();

  ASSERT_TRUE(rpc_server.Shutdown());
  rpc_server.AwaitShutdown();
}

TEST_F(SnapshotRpcProgressTest, TestEdgeTypeIndexSingleThreadedNoVertices) {
  EdgeTypeIndex etype_idx;

  auto etype = EdgeTypeId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };

  EXPECT_CALL(*mocked_observer, Update()).Times(0);
  auto updater = ActiveIndicesUpdater{active_indices_store_};
  ASSERT_TRUE(etype_idx.CreateIndexOnePass(etype, vertices.access(), updater, on_progress));
}

TEST_F(SnapshotRpcProgressTest, TestEdgeTypeIndexSingleThreadedVerticesEdges) {
  EdgeTypeIndex etype_idx;

  auto etype = EdgeTypeId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  {
    auto acc = vertices.access();
    for (uint32_t i = 1; i <= 11; i++) {
      auto vertex = Vertex{Gid::FromUint(i), nullptr};
      EdgeRef edge_ref(Gid::FromUint(1));
      auto [it, inserted] = acc.insert(std::move(vertex));
      ASSERT_TRUE(inserted);
      it->out_edges.emplace_back(etype, &*it, edge_ref);
    }
  }
  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };

  EXPECT_CALL(*mocked_observer, Update()).Times(11);
  auto updater = ActiveIndicesUpdater{active_indices_store_};
  ASSERT_TRUE(etype_idx.CreateIndexOnePass(etype, vertices.access(), updater, on_progress));
}

TEST_F(SnapshotRpcProgressTest, TestEdgeTypePropertyIndexSingleThreadedNoVertices) {
  EdgeTypePropertyIndex etype_idx;

  auto etype = EdgeTypeId::FromUint(1);
  auto prop = PropertyId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };

  EXPECT_CALL(*mocked_observer, Update()).Times(0);
  auto updater = ActiveIndicesUpdater{active_indices_store_};
  ASSERT_TRUE(etype_idx.CreateIndexOnePass(etype, prop, vertices.access(), updater, on_progress));
}

TEST_F(SnapshotRpcProgressTest, TestEdgeTypePropertyIndexSingleThreadedVerticesEdges) {
  EdgeTypePropertyIndex etype_idx;

  auto etype = EdgeTypeId::FromUint(1);
  auto prop = PropertyId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  auto edges = memgraph::utils::SkipListDb<Edge>();
  {
    auto acc = vertices.access();
    auto edge_acc = edges.access();
    for (uint32_t i = 1; i <= 7; i++) {
      auto vertex = Vertex{Gid::FromUint(i), nullptr};
      auto [edge, inserted] = edge_acc.insert(Edge{Gid::FromUint(i), nullptr});
      ASSERT_TRUE(inserted);
      auto edge_ref = EdgeRef{&*edge};
      auto [it, ver_inserted] = acc.insert(std::move(vertex));
      ASSERT_TRUE(ver_inserted);
      it->out_edges.emplace_back(etype, &*it, edge_ref);
      edge->properties.SetProperty(prop, PropertyValue{1});
    }
  }
  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };

  EXPECT_CALL(*mocked_observer, Update()).Times(7);
  auto updater = ActiveIndicesUpdater{active_indices_store_};
  ASSERT_TRUE(etype_idx.CreateIndexOnePass(etype, prop, vertices.access(), updater, on_progress));
}

TEST_F(SnapshotRpcProgressTest, TestPointIndexSingleThreadedNoVertices) {
  PointIndexStorage point_idx;

  auto label = LabelId::FromUint(1);
  auto prop = PropertyId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };

  EXPECT_CALL(*mocked_observer, Update()).Times(0);
  InitActiveIndicesStore();
  ASSERT_TRUE(point_idx.CreatePointIndex(label, prop, vertices.access(), on_progress));
}

TEST_F(SnapshotRpcProgressTest, TestPointIndexSingleThreadedVertices) {
  PointIndexStorage point_idx;

  auto label = LabelId::FromUint(1);
  auto prop = PropertyId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  const std::vector<std::pair<PropertyId, PropertyValue>> prop_data{
      {prop, PropertyValue{Point2d{CoordinateReferenceSystem::Cartesian_2d, 1.0, 2.0}}},
  };
  {
    auto acc = vertices.access();
    for (uint32_t i = 1; i <= 8; i++) {
      auto vertex = Vertex{Gid::FromUint(i), nullptr};
      vertex.properties.InitProperties(prop_data);
      vertex.labels.emplace_back(label);
      auto [_, inserted] = acc.insert(std::move(vertex));
      ASSERT_TRUE(inserted);
    }
  }

  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };
  EXPECT_CALL(*mocked_observer, Update()).Times(8);
  InitActiveIndicesStore();
  ASSERT_TRUE(point_idx.CreatePointIndex(label, prop, vertices.access(), on_progress));
}

TEST_F(SnapshotRpcProgressTest, TestVectorIndexSingleThreadedNoVertices) {
  VectorIndex vector_idx;

  auto label = LabelId::FromUint(1);
  auto prop = PropertyId::FromUint(1);

  auto spec = VectorIndexSpec{.index_name = "vector_idx",
                              .label_filter = VectorLabelFilter{VectorMatchMode::SINGLE, {label}},
                              .property = prop,
                              .metric_kind = metric,
                              .dimension = kDimension,
                              .resize_coefficient = resize_coefficient,
                              .capacity = kCapacity,
                              .scalar_kind = kScalarKind};

  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  auto vertices_acc = vertices.access();
  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };

  EXPECT_CALL(*mocked_observer, Update()).Times(0);
  ASSERT_TRUE(
      vector_idx.CreateIndex(spec, vertices_acc, &storage.indices_, storage.name_id_mapper_.get(), on_progress));
}

TEST_F(SnapshotRpcProgressTest, TestVectorIndexSingleThreadedVertices) {
  VectorIndex vector_idx;

  auto label = LabelId::FromUint(1);
  auto prop = PropertyId::FromUint(1);

  auto spec = VectorIndexSpec{.index_name = "vector_idx",
                              .label_filter = VectorLabelFilter{VectorMatchMode::SINGLE, {label}},
                              .property = prop,
                              .metric_kind = metric,
                              .dimension = kDimension,
                              .resize_coefficient = resize_coefficient,
                              .capacity = kCapacity,
                              .scalar_kind = kScalarKind};

  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  auto vertices_acc = vertices.access();

  const std::vector<std::pair<PropertyId, PropertyValue>> prop_data{
      std::pair{prop, PropertyValue{std::vector<PropertyValue>{PropertyValue(1.0), PropertyValue(1.0)}}}};

  {
    auto acc = vertices.access();
    for (uint32_t i = 1; i <= 8; i++) {
      auto vertex = Vertex{Gid::FromUint(i), nullptr};
      vertex.labels.emplace_back(label);
      vertex.properties.InitProperties(prop_data);
      auto [_, inserted] = acc.insert(std::move(vertex));
      ASSERT_TRUE(inserted);
    }
  }

  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };
  EXPECT_CALL(*mocked_observer, Update()).Times(8);
  ASSERT_TRUE(
      vector_idx.CreateIndex(spec, vertices_acc, &storage.indices_, storage.name_id_mapper_.get(), on_progress));
}

TEST_F(SnapshotRpcProgressTest, TestExistenceConstraintsSingleThreadedNoVertices) {
  auto label = LabelId::FromUint(1);
  auto prop = PropertyId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };

  EXPECT_CALL(*mocked_observer, Update()).Times(0);

  auto validation_result =
      ExistenceConstraints::ValidateVerticesOnConstraint(vertices.access(), label, prop, std::nullopt, on_progress);
  ASSERT_TRUE(validation_result.has_value());
}

TEST_F(SnapshotRpcProgressTest, TestExistenceConstraintsSingleThreadedVertices) {
  auto label = LabelId::FromUint(1);
  auto prop = PropertyId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  const std::vector<std::pair<PropertyId, PropertyValue>> prop_data{
      {prop, PropertyValue{2}},
  };

  {
    auto acc = vertices.access();
    for (uint32_t i = 1; i <= 9; i++) {
      auto vertex = Vertex{Gid::FromUint(i), nullptr};
      vertex.labels.emplace_back(label);
      vertex.properties.InitProperties(prop_data);
      auto [_, inserted] = acc.insert(std::move(vertex));
      ASSERT_TRUE(inserted);
    }
  }

  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };
  EXPECT_CALL(*mocked_observer, Update()).Times(9);

  auto validation_result =
      ExistenceConstraints::ValidateVerticesOnConstraint(vertices.access(), label, prop, std::nullopt, on_progress);
  ASSERT_TRUE(validation_result.has_value());
}

TEST_F(SnapshotRpcProgressTest, TestExistenceConstraintsMultiThreadedVertices) {
  auto label = LabelId::FromUint(1);
  auto prop = PropertyId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  const std::vector<std::pair<PropertyId, PropertyValue>> prop_data{
      {prop, PropertyValue{2}},
  };

  {
    auto acc = vertices.access();
    for (uint32_t i = 1; i <= 6; i++) {
      auto vertex = Vertex{Gid::FromUint(i), nullptr};
      vertex.labels.emplace_back(label);
      vertex.properties.InitProperties(prop_data);
      auto [_, inserted] = acc.insert(std::move(vertex));
      ASSERT_TRUE(inserted);
    }
  }

  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };
  EXPECT_CALL(*mocked_observer, Update()).Times(6);

  auto par_schema_info = ParallelizedSchemaCreationInfo{
      .vertex_recovery_info = std::vector<std::pair<Gid, uint64_t>>{{Gid::FromUint(1), 3}, {Gid::FromUint(4), 3}},
      .thread_count = 2};

  auto validation_result =
      ExistenceConstraints::ValidateVerticesOnConstraint(vertices.access(), label, prop, par_schema_info, on_progress);
  ASSERT_TRUE(validation_result.has_value());
}

TEST_F(SnapshotRpcProgressTest, TestUniqueConstraintsSingleThreadedNoVertices) {
  auto label = LabelId::FromUint(1);
  auto prop = PropertyId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  auto vertices_acc = vertices.access();
  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };

  EXPECT_CALL(*mocked_observer, Update()).Times(0);

  InMemoryUniqueConstraints unique_constraints;
  ASSERT_EQ(
      unique_constraints.CreateConstraint(label, std::set<PropertyId>{prop}, vertices_acc, std::nullopt, on_progress)
          .value(),
      InMemoryUniqueConstraints::CreationStatus::SUCCESS);
}

TEST_F(SnapshotRpcProgressTest, TestUniqueConstraintsSingleThreadedVertices) {
  auto label = LabelId::FromUint(1);
  auto prop = PropertyId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  auto vertices_acc = vertices.access();

  {
    auto acc = vertices.access();
    for (uint32_t i = 1; i <= 9; i++) {
      auto vertex = Vertex{Gid::FromUint(i), nullptr};
      vertex.labels.emplace_back(label);
      const std::vector<std::pair<PropertyId, PropertyValue>> prop_data{
          {prop, PropertyValue{static_cast<int>(i)}},
      };
      vertex.properties.InitProperties(prop_data);
      auto [_, inserted] = acc.insert(std::move(vertex));
      ASSERT_TRUE(inserted);
    }
  }

  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };
  EXPECT_CALL(*mocked_observer, Update()).Times(9);

  InMemoryUniqueConstraints unique_constraints;
  ASSERT_EQ(
      unique_constraints.CreateConstraint(label, std::set<PropertyId>{prop}, vertices_acc, std::nullopt, on_progress)
          .value(),
      InMemoryUniqueConstraints::CreationStatus::SUCCESS);
}

TEST_F(SnapshotRpcProgressTest, TestUniqueConstraintsMultiThreadedVertices) {
  auto label = LabelId::FromUint(1);
  auto prop = PropertyId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  auto vertices_acc = vertices.access();

  {
    auto acc = vertices.access();
    for (uint32_t i = 1; i <= 6; i++) {
      auto vertex = Vertex{Gid::FromUint(i), nullptr};
      vertex.labels.emplace_back(label);
      const std::vector<std::pair<PropertyId, PropertyValue>> prop_data{
          {prop, PropertyValue{static_cast<int>(i)}},
      };
      vertex.properties.InitProperties(prop_data);
      auto [_, inserted] = acc.insert(std::move(vertex));
      ASSERT_TRUE(inserted);
    }
  }

  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };
  EXPECT_CALL(*mocked_observer, Update()).Times(6);

  auto par_schema_info = ParallelizedSchemaCreationInfo{
      .vertex_recovery_info = std::vector<std::pair<Gid, uint64_t>>{{Gid::FromUint(1), 3}, {Gid::FromUint(4), 3}},
      .thread_count = 2};

  InMemoryUniqueConstraints unique_constraints;
  ASSERT_EQ(
      unique_constraints.CreateConstraint(label, std::set<PropertyId>{prop}, vertices_acc, par_schema_info, on_progress)
          .value(),
      InMemoryUniqueConstraints::CreationStatus::SUCCESS);
}

TEST_F(SnapshotRpcProgressTest, TestTypeConstraintsSingleThreadedNoVertices) {
  auto label = LabelId::FromUint(1);
  auto prop = PropertyId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  auto vertices_acc = vertices.access();
  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };

  EXPECT_CALL(*mocked_observer, Update()).Times(0);

  TypeConstraints type_constraints;
  ASSERT_TRUE(type_constraints.RegisterConstraint(label, prop, TypeConstraintKind::INTEGER));
  type_constraints.PublishConstraint(label, prop, TypeConstraintKind::INTEGER, 1);
  ASSERT_TRUE(type_constraints.ValidateAllVertices(vertices.access(), on_progress).has_value());
}

TEST_F(SnapshotRpcProgressTest, TestTypeConstraintsSingleThreadedVertices) {
  auto label = LabelId::FromUint(1);
  auto prop = PropertyId::FromUint(1);
  auto vertices = memgraph::utils::SkipListDb<Vertex>();
  auto vertices_acc = vertices.access();

  {
    auto acc = vertices.access();
    for (uint32_t i = 1; i <= 9; i++) {
      auto vertex = Vertex{Gid::FromUint(i), nullptr};
      vertex.labels.emplace_back(label);
      const std::vector<std::pair<PropertyId, PropertyValue>> prop_data{
          {prop, PropertyValue{static_cast<int>(i)}},
      };
      vertex.properties.InitProperties(prop_data);
      auto [_, inserted] = acc.insert(std::move(vertex));
      ASSERT_TRUE(inserted);
    }
  }

  auto mocked_observer = std::make_shared<MockedSnapshotObserver>();
  ProgressCallback on_progress = [mocked_observer] { mocked_observer->Update(); };
  EXPECT_CALL(*mocked_observer, Update()).Times(9);

  TypeConstraints type_constraints;
  ASSERT_TRUE(type_constraints.RegisterConstraint(label, prop, TypeConstraintKind::INTEGER));
  type_constraints.PublishConstraint(label, prop, TypeConstraintKind::INTEGER, 1);
  ASSERT_TRUE(type_constraints.ValidateAllVertices(vertices.access(), on_progress).has_value());
}
