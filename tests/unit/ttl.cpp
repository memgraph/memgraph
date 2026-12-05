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

#include <gflags/gflags.h>
#include <gtest/gtest.h>
#include <unistd.h>
#include <chrono>
#include <filesystem>
#include <future>
#include <string>
#include <thread>
#include <tuple>
#include <type_traits>

#include "dbms/constants.hpp"
#include "dbms/database.hpp"
#include "dbms/database_protector.hpp"
#include "disk_test_utils.hpp"
#include "flags/run_time_configurable.hpp"
#include "memory/db_arena.hpp"
#include "query/auth_checker.hpp"
#include "query/interpreter_context.hpp"
#include "storage/v2/disk/storage.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/storage_mode.hpp"
#include "storage/v2/ttl.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "utils/on_scope_exit.hpp"
#include "utils/settings.hpp"

namespace {
// The storage directories here are emptied wholesale, so their names must be private to this
// process: a name shared with a concurrently running test deletes that test's storage out from
// under it. Resolved once, so a directory is removed under the name it was created under even if
// the process forks in between.
const std::string &ProcessId() {
  static const std::string id = std::to_string(static_cast<int>(getpid()));
  return id;
}

std::filesystem::path GetDataDirectory() { return std::filesystem::temp_directory_path() / ("ttl-" + ProcessId()); }

std::filesystem::path GetCleanDataDirectory() {
  const auto path = GetDataDirectory();
  std::filesystem::remove_all(path);
  return path;
}

template <typename T>
int GetPart(auto &current) {
  const int whole_part = std::chrono::duration_cast<T>(current).count();
  current -= T{whole_part};
  return whole_part;
}

// Common helper functions for TTL tests

// Helper function to wait for a condition with polling
// Returns true if condition was met within timeout, false otherwise
template <typename Condition>
bool WaitForCondition(Condition condition, std::chrono::milliseconds timeout = std::chrono::seconds(3),
                      std::chrono::milliseconds poll_interval = std::chrono::milliseconds(50)) {
  auto deadline = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < deadline) {
    if (condition()) return true;
    std::this_thread::sleep_for(poll_interval);
  }
  return false;
}

// Helper function to verify a condition remains true until a specific timepoint
// Returns true if condition stayed true until the deadline
// Returns false if condition became false before the deadline
template <typename Condition>
bool VerifyUnchangedUntil(Condition condition, std::chrono::steady_clock::time_point until,
                          std::chrono::milliseconds poll_interval = std::chrono::milliseconds(50)) {
  while (std::chrono::steady_clock::now() < until) {
    bool result = condition();
    if (!result) {
      return until <= std::chrono::steady_clock::now();
    }
    std::this_thread::sleep_for(poll_interval);
  }
  return true;
}

// Helper function to count visible vertices
template <typename DbAccess>
size_t CountVisibleVertices(DbAccess &db) {
  auto acc = db->Access(memgraph::storage::WRITE);
  size_t count = 0;
  for (const auto v : acc->Vertices(memgraph::storage::View::NEW))
    if (v.IsVisible(memgraph::storage::View::NEW)) ++count;
  return count;
}

// Helper function to count visible edges
template <typename DbAccess>
size_t CountVisibleEdges(DbAccess &db) {
  auto acc = db->Access(memgraph::storage::WRITE);
  size_t edge_count = 0;
  for (const auto v : acc->Vertices(memgraph::storage::View::NEW)) {
    if (v.IsVisible(memgraph::storage::View::NEW)) {
      auto edges = v.OutEdges(memgraph::storage::View::NEW);
      if (edges.has_value()) {
        for (const auto e : edges.value().edges) {
          edge_count += e.IsVisible(memgraph::storage::View::NEW);
        }
      }
    }
  }
  return edge_count;
}

// Helper function to wait for a specific vertex count
template <typename DbAccess>
bool WaitForVertexCount(DbAccess &db, size_t expected_count,
                        std::chrono::milliseconds timeout = std::chrono::seconds(3)) {
  return WaitForCondition([&]() { return CountVisibleVertices(db) == expected_count; }, timeout);
}

// Poll for <=, not ==: a single reap batch can delete several expired vertices at once and skip
// straight past an intermediate count that WaitForVertexCount would wait for forever.
template <typename DbAccess>
bool WaitForVertexCountAtMost(DbAccess &db, size_t expected_count,
                              std::chrono::milliseconds timeout = std::chrono::seconds(3)) {
  return WaitForCondition([&]() { return CountVisibleVertices(db) <= expected_count; }, timeout);
}

// Helper function to wait for specific vertex and edge counts
template <typename DbAccess>
bool WaitForVertexAndEdgeCount(DbAccess &db, size_t expected_vertices, size_t expected_edges,
                               std::chrono::milliseconds timeout = std::chrono::seconds(3)) {
  return WaitForCondition(
      [&]() { return CountVisibleVertices(db) == expected_vertices && CountVisibleEdges(db) == expected_edges; },
      timeout);
}

// Helper function to verify vertex count remains unchanged until timepoint
template <typename DbAccess>
bool VerifyVertexCountUnchangedUntil(DbAccess &db, size_t expected_count, std::chrono::steady_clock::time_point until) {
  return VerifyUnchangedUntil([&]() { return CountVisibleVertices(db) == expected_count; }, until);
}

// Helper to wait for TTL label+property index to become ready
// TTL auto-creates indices asynchronously, so tests must wait for readiness before expecting deletions
template <typename DbAccess>
bool WaitForTTLIndexReady(DbAccess &db, std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
  auto ttl_label = db->storage()->NameToLabel("TTL");
  auto ttl_property = db->storage()->NameToProperty("ttl");
  std::vector<memgraph::storage::PropertyPath> ttl_property_path = {ttl_property};

  return WaitForCondition(
      [&]() {
        auto acc = db->Access(memgraph::storage::READ);
        return acc->LabelPropertyIndexReady(ttl_label, ttl_property_path);
      },
      timeout);
}

}  // namespace

template <typename TestType>
class TTLFixture : public ::testing::Test {
  using StorageType = typename std::tuple_element<0, TestType>::type;
  using PropOnEdge = typename std::tuple_element<1, TestType>::type;

 public:
  bool HasPropOnEdge() const { return PropOnEdge::value; }

  bool RunEdgeTTL() const {
    return db_->config().salient.items.properties_on_edges &&
           db_->GetStorageMode() != memgraph::storage::StorageMode::ON_DISK_TRANSACTIONAL;
  }

 protected:
  const std::string testSuite = "ttl";
  std::filesystem::path data_directory_{GetCleanDataDirectory()};
  memgraph::storage::Config config{
      [&]() {
        memgraph::storage::Config config{};
        config.salient.name = memgraph::dbms::kDefaultDB;
        config.durability.storage_directory = data_directory_;
        config.disk.main_storage_directory = config.durability.storage_directory / "disk";
        config.salient.items.properties_on_edges = PropOnEdge::value;
        if constexpr (std::is_same_v<StorageType, memgraph::storage::DiskStorage>) {
          config.disk = disk_test_utils::GenerateOnDiskConfig(testSuite).disk;
          config.force_on_disk = true;
        }
        return config;
      }()  // iile
  };

  memgraph::utils::Synchronized<memgraph::replication::ReplicationState, memgraph::utils::RWSpinLock> repl_state{
      memgraph::storage::ReplicationStateRootPath(config)};
  memgraph::utils::Gatekeeper<memgraph::dbms::Database> db_gk{config};
  memgraph::dbms::DatabaseAccess db_{
      [&]() {
        auto db_acc_opt = db_gk.access();
        MG_ASSERT(db_acc_opt, "Failed to access db");
        auto &db_acc = *db_acc_opt;
        MG_ASSERT(db_acc->GetStorageMode() == (std::is_same_v<StorageType, memgraph::storage::DiskStorage>
                                                   ? memgraph::storage::StorageMode::ON_DISK_TRANSACTIONAL
                                                   : memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL),
                  "Wrong storage mode!");
        return db_acc;
      }()  // iile
  };

  memgraph::memory::DbArenaScope arena_scope_{&db_->Arena()};
  memgraph::system::System system_state;
  memgraph::query::AllowEverythingAuthChecker auth_checker;
  memgraph::query::InterpreterContext interpreter_context_{memgraph::query::InterpreterConfig{},
                                                           nullptr,
                                                           nullptr,
                                                           nullptr,
                                                           &repl_state,
                                                           system_state,
                                                           nullptr,
#ifdef MG_ENTERPRISE
                                                           nullptr,
                                                           nullptr,
#endif
                                                           nullptr,
                                                           &auth_checker};

  memgraph::storage::ttl::TTL *ttl_{&db_->ttl()};

  void SetUp() override {
    if constexpr (std::is_same_v<StorageType, memgraph::storage::InMemoryStorage>) {
      ttl_->SetUserCheck([]() -> bool { return true; });
    }
  }

  // Helper to ensure TTL indices are created and ready - matches TTL system expectations
  void EnsureTTLIndicesReady() {
    // First determine if edge TTL should run based on the TTL system's logic
    bool should_run_edge_ttl = this->RunEdgeTTL();

    auto ttl_label = db_->storage()->NameToLabel("TTL");
    auto ttl_property = db_->storage()->NameToProperty("ttl");
    std::vector<memgraph::storage::PropertyPath> ttl_property_path = {ttl_property};

    // Create indices synchronously using UniqueAccess (blocking) - exactly like TTL system does
    {
      auto unique_acc = db_->storage()->UniqueAccess();

      // Always create label+property index (TTL system always needs this)
      if (!unique_acc->LabelPropertyIndexExists(ttl_label, ttl_property_path)) {
        auto result = unique_acc->CreateIndex(ttl_label, ttl_property_path);
        ASSERT_TRUE(result.has_value()) << "Failed to create label+property index";
      }

      // Create edge property index only if needed (matches TTL condition exactly)
      if (should_run_edge_ttl && !unique_acc->EdgePropertyIndexExists(ttl_property)) {
        auto result = unique_acc->CreateGlobalEdgeIndex(ttl_property);
        ASSERT_TRUE(result.has_value()) << "Failed to create edge property index";
      }

      // Commit the index creation using the test helper
      auto commit_result = unique_acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs());
      ASSERT_TRUE(commit_result.has_value()) << "Failed to commit index creation";
    }

    // Wait for indices to be ready - matches TTL system's readiness check exactly
    for (int i = 0; i < 100; ++i) {  // Increased timeout to 10 seconds
      auto acc = db_->Access(memgraph::storage::WRITE);
      bool label_prop_ready = acc->LabelPropertyIndexReady(ttl_label, ttl_property_path);
      bool edge_prop_ready = !should_run_edge_ttl || acc->EdgePropertyIndexReady(ttl_property);

      if (label_prop_ready && edge_prop_ready) {
        return;
      }

      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }

    FAIL() << "TTL indices not ready after synchronous creation and 10 second wait";
  }

  void TearDown() override {
    db_->StopAllBackgroundTasks();
    if (std::is_same<StorageType, memgraph::storage::DiskStorage>::value) {
      disk_test_utils::RemoveRocksDbDirs(testSuite);
    }
    std::filesystem::remove_all(data_directory_);
  }
};

using TestTypes = ::testing::Types<std::tuple<memgraph::storage::InMemoryStorage, std::true_type>,
                                   std::tuple<memgraph::storage::InMemoryStorage, std::false_type>>;

// std::tuple<memgraph::storage::DiskStorage, std::true_type>,
// std::tuple<memgraph::storage::DiskStorage, std::false_type>>;
TYPED_TEST_SUITE(TTLFixture, TestTypes);

TYPED_TEST(TTLFixture, EnableTest) {
  const auto period = std::chrono::days(1);
  const auto start_time = std::chrono::system_clock::now();
  const bool should_run_edge_ttl = this->RunEdgeTTL();

  EXPECT_FALSE(this->ttl_->Enabled());
  EXPECT_THROW(this->ttl_->Configure(should_run_edge_ttl), memgraph::storage::ttl::TtlException);
  EXPECT_THROW(this->ttl_->SetInterval(period, start_time), memgraph::storage::ttl::TtlException);
  this->ttl_->Enable();
  EXPECT_TRUE(this->ttl_->Enabled());
  EXPECT_NO_THROW(this->ttl_->Configure(should_run_edge_ttl));
  EXPECT_NO_THROW(this->ttl_->SetInterval(period, start_time));
  this->ttl_->Resume();
  EXPECT_THROW(this->ttl_->Configure(should_run_edge_ttl), memgraph::storage::ttl::TtlException);
  this->ttl_->Pause();
  EXPECT_NO_THROW(this->ttl_->SetInterval(period, start_time));
  this->ttl_->Resume();
  this->ttl_->Disable();
  EXPECT_FALSE(this->ttl_->Enabled());
  EXPECT_THROW(this->ttl_->SetInterval(period, start_time), memgraph::storage::ttl::TtlException);
}

TYPED_TEST(TTLFixture, Periodic) {
  auto lbl = this->db_->storage()->NameToLabel("L");
  auto prop = this->db_->storage()->NameToProperty("prop");
  auto ttl_lbl = this->db_->storage()->NameToLabel("TTL");
  auto ttl_prop = this->db_->storage()->NameToProperty("ttl");
  auto now = std::chrono::system_clock::now();
  auto older = now - std::chrono::seconds(10);
  auto older_ts = std::chrono::duration_cast<std::chrono::microseconds>(older.time_since_epoch()).count();
  auto newer = now + std::chrono::seconds(3);
  auto newer_ts = std::chrono::duration_cast<std::chrono::microseconds>(newer.time_since_epoch()).count();
  {
    auto acc = this->db_->Access(memgraph::storage::WRITE);
    [[maybe_unused]] auto v1 = acc->CreateVertex();  // No label no property
    auto v2 = acc->CreateVertex();                   // A label a property
    auto v3 = acc->CreateVertex();                   // TTL label no ttl property
    auto v4 = acc->CreateVertex();                   // No TTL label, with ttl property
    auto v5 = acc->CreateVertex();                   // TTL label and ttl property (older)
    auto v6 = acc->CreateVertex();                   // TTL label and ttl property (newer)
    ASSERT_TRUE(v2.AddLabel(lbl).has_value());
    ASSERT_TRUE(v2.SetProperty(prop, memgraph::storage::PropertyValue(42)).has_value());
    ASSERT_TRUE(v3.AddLabel(ttl_lbl).has_value());
    ASSERT_TRUE(v4.SetProperty(ttl_prop, memgraph::storage::PropertyValue(42)).has_value());
    ASSERT_TRUE(v5.AddLabel(ttl_lbl).has_value());
    ASSERT_TRUE(v5.SetProperty(ttl_prop, memgraph::storage::PropertyValue(older_ts)).has_value());
    ASSERT_TRUE(v6.AddLabel(ttl_lbl).has_value());
    ASSERT_TRUE(v6.SetProperty(ttl_prop, memgraph::storage::PropertyValue(newer_ts)).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = this->db_->Access(memgraph::storage::WRITE);
    auto all_v = acc->Vertices(memgraph::storage::View::NEW);
    size_t size = 0;
    for (const auto _ : acc->Vertices(memgraph::storage::View::NEW)) ++size;
    EXPECT_EQ(size, 6);
  }
  this->ttl_->Enable();
  this->ttl_->Configure(this->RunEdgeTTL());
  EXPECT_NO_THROW(this->ttl_->SetInterval(std::chrono::milliseconds(700)));
  spdlog::info("Periodic test: Ensuring indices ready BEFORE Resume");
  this->EnsureTTLIndicesReady();  // Ensure indices are created and ready BEFORE Resume()
  spdlog::info("Periodic test: Resuming TTL scheduler");
  this->ttl_->Resume();

  // Wait for first TTL deletion (vertex with older timestamp)
  // TTL runs every 700ms, so we expect deletion within ~1.4s max
  ASSERT_TRUE(WaitForVertexCount(this->db_, 5, std::chrono::milliseconds(1400)))
      << "Failed to observe first TTL deletion (expected 5 vertices)";

  // Wait for second TTL deletion (vertex with newer timestamp)
  // newer timestamp is 3s in future, so wait up to 4s total
  ASSERT_TRUE(WaitForVertexCount(this->db_, 4, std::chrono::seconds(4)))
      << "Failed to observe second TTL deletion (expected 4 vertices)";
}

TYPED_TEST(TTLFixture, DisableWhileUniqueAccessHeld) {
  const auto expired_ts = std::chrono::duration_cast<std::chrono::microseconds>(
                              (std::chrono::system_clock::now() - std::chrono::seconds(10)).time_since_epoch())
                              .count();
  {
    auto acc = this->db_->Access(memgraph::storage::WRITE);
    auto ttl_lbl = this->db_->storage()->NameToLabel("TTL");
    auto ttl_prop = this->db_->storage()->NameToProperty("ttl");
    for (int i = 0; i < 3; ++i) {
      auto v = acc->CreateVertex();
      ASSERT_TRUE(v.AddLabel(ttl_lbl).has_value());
      ASSERT_TRUE(v.SetProperty(ttl_prop, memgraph::storage::PropertyValue(expired_ts)).has_value());
    }
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  this->ttl_->Enable();
  this->ttl_->Configure(this->RunEdgeTTL());
  EXPECT_NO_THROW(this->ttl_->SetInterval(std::chrono::milliseconds(100)));
  this->EnsureTTLIndicesReady();

  // The worker parks on its batch Access(WRITE) behind this UNIQUE; Disable() must still return.
  auto unique = this->db_->storage()->UniqueAccess();
  this->ttl_->Resume();
  std::this_thread::sleep_for(std::chrono::milliseconds(500));

  auto disabled = std::async(std::launch::async, [&] { this->ttl_->Disable(); });
  if (disabled.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
    unique.reset();  // unblock the pre-fix worker so the test binary can exit
    disabled.wait();
    FAIL() << "TTL Disable() hung while a UNIQUE accessor was held";
  }
  EXPECT_FALSE(this->ttl_->Enabled());
  unique.reset();
}

TYPED_TEST(TTLFixture, StartTime) {
  auto lbl = this->db_->storage()->NameToLabel("L");
  auto prop = this->db_->storage()->NameToProperty("prop");
  auto ttl_lbl = this->db_->storage()->NameToLabel("TTL");
  auto ttl_prop = this->db_->storage()->NameToProperty("ttl");
  auto now = std::chrono::system_clock::now();
  auto older = now - std::chrono::seconds(10);
  auto older_ts = std::chrono::duration_cast<std::chrono::microseconds>(older.time_since_epoch()).count();
  auto newer = now + std::chrono::seconds(4);
  auto newer_ts = std::chrono::duration_cast<std::chrono::microseconds>(newer.time_since_epoch()).count();
  {
    auto acc = this->db_->Access(memgraph::storage::WRITE);
    [[maybe_unused]] auto v1 = acc->CreateVertex();  // No label no property
    auto v2 = acc->CreateVertex();                   // A label a property
    auto v3 = acc->CreateVertex();                   // TTL label no ttl property
    auto v4 = acc->CreateVertex();                   // No TTL label, with ttl property
    auto v5 = acc->CreateVertex();                   // TTL label and ttl property (older)
    auto v6 = acc->CreateVertex();                   // TTL label and ttl property (newer)
    ASSERT_TRUE(v2.AddLabel(lbl).has_value());
    ASSERT_TRUE(v2.SetProperty(prop, memgraph::storage::PropertyValue(42)).has_value());
    ASSERT_TRUE(v3.AddLabel(ttl_lbl).has_value());
    ASSERT_TRUE(v4.SetProperty(ttl_prop, memgraph::storage::PropertyValue(42)).has_value());
    ASSERT_TRUE(v5.AddLabel(ttl_lbl).has_value());
    ASSERT_TRUE(v5.SetProperty(ttl_prop, memgraph::storage::PropertyValue(older_ts)).has_value());
    ASSERT_TRUE(v6.AddLabel(ttl_lbl).has_value());
    ASSERT_TRUE(v6.SetProperty(ttl_prop, memgraph::storage::PropertyValue(newer_ts)).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = this->db_->Access(memgraph::storage::WRITE);
    auto all_v = acc->Vertices(memgraph::storage::View::NEW);
    size_t size = 0;
    for (const auto _ : acc->Vertices(memgraph::storage::View::NEW)) ++size;
    EXPECT_EQ(size, 6);
  }
  this->ttl_->Enable();
  this->ttl_->Configure(this->RunEdgeTTL());
  EXPECT_NO_THROW(this->ttl_->SetInterval(std::chrono::milliseconds(100),
                                          std::chrono::system_clock::now() + std::chrono::seconds(3)));
  this->ttl_->Resume();

  // TTL shouldn't run for first 3 seconds due to start time
  // Verify count stays at 6 for at least 2.5 seconds (leaving 0.5s buffer)
  auto no_delete_until = std::chrono::steady_clock::now() + std::chrono::milliseconds(2500);
  EXPECT_TRUE(VerifyVertexCountUnchangedUntil(this->db_, 6, no_delete_until))
      << "TTL ran before the configured start time (expected to wait 3 seconds)";

  // After 3 seconds, TTL should start running (interval is 100ms)
  // Wait for first deletion. Use <= because v5 (already expired) and v6 (expires ~1s later) can both be
  // reaped by a single batch if the scheduler starts late, taking the count 6 -> 4 without pausing at 5.
  ASSERT_TRUE(WaitForVertexCountAtMost(this->db_, 5, std::chrono::milliseconds(1500)))
      << "Failed to observe first TTL deletion after start time";

  // Wait for second deletion (newer timestamp is 4s in future from test start). 4 is the terminal steady
  // state (v1-v4 are never eligible), so <= 4 is exact here.
  ASSERT_TRUE(WaitForVertexCountAtMost(this->db_, 4, std::chrono::seconds(2)))
      << "Failed to observe second TTL deletion";
}

TYPED_TEST(TTLFixture, Edge) {
  auto lbl = this->db_->storage()->NameToLabel("L");
  auto prop = this->db_->storage()->NameToProperty("prop");
  auto ttl_lbl = this->db_->storage()->NameToLabel("TTL");
  auto ttl_prop = this->db_->storage()->NameToProperty("ttl");
  auto et1 = this->db_->storage()->NameToEdgeType("t1");
  auto et2 = this->db_->storage()->NameToEdgeType("t2");
  auto now = std::chrono::system_clock::now();
  auto older = now - std::chrono::seconds(10);
  auto older_ts = std::chrono::duration_cast<std::chrono::microseconds>(older.time_since_epoch()).count();
  auto newer = now + std::chrono::seconds(3);
  auto newer_ts = std::chrono::duration_cast<std::chrono::microseconds>(newer.time_since_epoch()).count();
  {
    auto acc = this->db_->Access(memgraph::storage::WRITE);
    [[maybe_unused]] auto v1 = acc->CreateVertex();  // No label no property
    auto v2 = acc->CreateVertex();                   // A label a property
    auto v3 = acc->CreateVertex();                   // TTL label no ttl property
    auto v4 = acc->CreateVertex();                   // No TTL label, with ttl property
    auto v5 = acc->CreateVertex();                   // TTL label and ttl property (older)
    auto v6 = acc->CreateVertex();                   // TTL label and ttl property (newer)
    ASSERT_TRUE(v2.AddLabel(lbl).has_value());
    ASSERT_TRUE(v2.SetProperty(prop, memgraph::storage::PropertyValue(42)).has_value());
    ASSERT_TRUE(v3.AddLabel(ttl_lbl).has_value());
    ASSERT_TRUE(v4.SetProperty(ttl_prop, memgraph::storage::PropertyValue(42)).has_value());
    ASSERT_TRUE(v5.AddLabel(ttl_lbl).has_value());
    ASSERT_TRUE(v5.SetProperty(ttl_prop, memgraph::storage::PropertyValue(older_ts)).has_value());
    ASSERT_TRUE(v6.AddLabel(ttl_lbl).has_value());
    ASSERT_TRUE(v6.SetProperty(ttl_prop, memgraph::storage::PropertyValue(newer_ts)).has_value());

    auto e1 = acc->CreateEdge(&v1, &v2, et1);  // stable vertices no ttl prop
    ASSERT_TRUE(e1.has_value());
    auto e2 = acc->CreateEdge(&v1, &v2, et2);  // stable vertices older ttl ts
    ASSERT_TRUE(e2.has_value());
    auto e3 = acc->CreateEdge(&v5, &v2, et1);  // older ttl vertex, no ttl prop
    ASSERT_TRUE(e3.has_value());
    auto e4 = acc->CreateEdge(&v6, &v2, et1);  // newer ttl vertex, with older ttl prop
    ASSERT_TRUE(e4.has_value());
    auto e5 = acc->CreateEdge(&v2, &v3, et1);  // stable vertices, newer ttl prop
    ASSERT_TRUE(e5.has_value());

    if (this->HasPropOnEdge()) {  // edge prop enabled
      ASSERT_TRUE(e2->SetProperty(ttl_prop, memgraph::storage::PropertyValue(older_ts)).has_value());
      ASSERT_TRUE(e4->SetProperty(ttl_prop, memgraph::storage::PropertyValue(older_ts)).has_value());
      ASSERT_TRUE(e5->SetProperty(ttl_prop, memgraph::storage::PropertyValue(newer_ts)).has_value());
    }

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = this->db_->Access(memgraph::storage::WRITE);
    size_t size = 0;
    for (const auto _ : acc->Vertices(memgraph::storage::View::NEW)) ++size;
    EXPECT_EQ(size, 6);
  }
  this->ttl_->Enable();
  this->ttl_->Configure(this->RunEdgeTTL());
  EXPECT_NO_THROW(this->ttl_->SetInterval(std::chrono::milliseconds(700)));
  spdlog::info("Edge test: Ensuring indices ready BEFORE Resume");
  this->EnsureTTLIndicesReady();  // Ensure indices are created and ready BEFORE Resume()
  spdlog::info("Edge test: Resuming TTL scheduler");
  this->ttl_->Resume();

  // Expected counts after TTL deletions
  const size_t expected_vertices_first = 5;                        // One vertex with older TTL deleted
  const size_t expected_edges_first = this->RunEdgeTTL() ? 2 : 4;  // Edges may be deleted if edge TTL enabled
  const size_t expected_vertices_second = 4;                       // Second vertex with newer TTL deleted
  const size_t expected_edges_second = this->RunEdgeTTL() ? 1 : 3;

  // Wait for first TTL deletion (vertex with older timestamp and possibly edges)
  // TTL runs every 700ms, so we expect deletion within ~1.4s max
  ASSERT_TRUE(WaitForVertexAndEdgeCount(
      this->db_, expected_vertices_first, expected_edges_first, std::chrono::milliseconds(1400)))
      << "Failed to observe first TTL deletion (expected " << expected_vertices_first << " vertices and "
      << expected_edges_first << " edges)";

  // Wait for second TTL deletion (vertex with newer timestamp)
  // newer timestamp is 3s in future, so wait up to 4s total
  ASSERT_TRUE(
      WaitForVertexAndEdgeCount(this->db_, expected_vertices_second, expected_edges_second, std::chrono::seconds(4)))
      << "Failed to observe second TTL deletion (expected " << expected_vertices_second << " vertices and "
      << expected_edges_second << " edges)";
}

// Needs user-defined timezone
TEST(TtlInfo, TimezoneNotPersisted) {
  memgraph::utils::OnScopeExit clean_up([] { std::filesystem::remove_all(GetDataDirectory()); });
  {
    // Restores the gflags state afterwards so the second block starts like a fresh process.
    gflags::FlagSaver flag_saver;
    memgraph::utils::Settings settings(GetDataDirectory());
    memgraph::flags::run_time::Initialize(settings);
    // Default value
    EXPECT_EQ(memgraph::flags::run_time::GetTimezone()->name(), "Etc/UTC");
    // New value
    settings.SetValue("timezone", "Europe/Rome");
    EXPECT_EQ(memgraph::flags::run_time::GetTimezone()->name(), "Europe/Rome");
  }
  {
    // A run-time change does not survive a restart
    memgraph::utils::Settings settings(GetDataDirectory());
    memgraph::flags::run_time::Initialize(settings);
    EXPECT_EQ(memgraph::flags::run_time::GetTimezone()->name(), "Etc/UTC");
  }
}

// Needs user-defined timezone
TEST(TtlInfo, String) {
  memgraph::utils::OnScopeExit clean_up([] { std::filesystem::remove_all(GetDataDirectory()); });
  memgraph::utils::Settings settings(GetDataDirectory());
  memgraph::flags::run_time::Initialize(settings);

  {
    auto period = std::chrono::hours(1) + std::chrono::minutes(23) + std::chrono::seconds(59);
    auto period_str = memgraph::storage::ttl::TtlInfo::StringifyPeriod(period);
    EXPECT_EQ(period_str, "1h23m59s");
    EXPECT_EQ(period, memgraph::storage::ttl::TtlInfo::ParsePeriod(period_str));
  }
  {
    auto period = std::chrono::days(45) + std::chrono::seconds(120 + 59);
    auto period_str = memgraph::storage::ttl::TtlInfo::StringifyPeriod(period);
    EXPECT_EQ(period_str, "45d2m59s");
    EXPECT_EQ(period, memgraph::storage::ttl::TtlInfo::ParsePeriod(period_str));
  }
  {
    auto period = std::chrono::hours(25);
    auto period_str = memgraph::storage::ttl::TtlInfo::StringifyPeriod(period);
    EXPECT_EQ(period_str, "1d1h");
    EXPECT_EQ(period, memgraph::storage::ttl::TtlInfo::ParsePeriod(period_str));
  }
  {
    // Has to handle time zones (hours can differ)
    settings.SetValue("timezone", "UTC");
    auto time = memgraph::storage::ttl::TtlInfo::ParseStartTime("03:45:10");
    auto epoch = time.time_since_epoch();
    GetPart<std::chrono::hours>(epoch);  // consume and ignore
    EXPECT_EQ(GetPart<std::chrono::minutes>(epoch), 45);
    EXPECT_EQ(GetPart<std::chrono::seconds>(epoch), 10);
    auto time_str = memgraph::storage::ttl::TtlInfo::StringifyStartTime(time);
    EXPECT_EQ(time_str, "03:45:10");
  }
  {
    // Has to handle time zones (hours can differ)
    settings.SetValue("timezone", "Europe/Rome");
    auto time = memgraph::storage::ttl::TtlInfo::ParseStartTime("03:45:10");
    auto epoch = time.time_since_epoch();
    GetPart<std::chrono::hours>(epoch);  // consume and ignore
    EXPECT_EQ(GetPart<std::chrono::minutes>(epoch), 45);
    EXPECT_EQ(GetPart<std::chrono::seconds>(epoch), 10);
    auto time_str = memgraph::storage::ttl::TtlInfo::StringifyStartTime(time);
    EXPECT_EQ(time_str, "03:45:10");
  }
  {
    // Has to handle time zones (hours can differ)
    settings.SetValue("timezone", "America/Los_Angeles");
    auto time = memgraph::storage::ttl::TtlInfo::ParseStartTime("03:45:10");
    auto epoch = time.time_since_epoch();
    GetPart<std::chrono::hours>(epoch);  // consume and ignore
    EXPECT_EQ(GetPart<std::chrono::minutes>(epoch), 45);
    EXPECT_EQ(GetPart<std::chrono::seconds>(epoch), 10);
    auto time_str = memgraph::storage::ttl::TtlInfo::StringifyStartTime(time);
    EXPECT_EQ(time_str, "03:45:10");
  }
  {
    const auto time_str = "12:34:56";
    settings.SetValue("timezone", "UTC");
    auto utc = memgraph::storage::ttl::TtlInfo::ParseStartTime(time_str);
    settings.SetValue("timezone", "Europe/Rome");
    auto rome = memgraph::storage::ttl::TtlInfo::ParseStartTime(time_str);
    settings.SetValue("timezone", "America/Los_Angeles");
    auto la = memgraph::storage::ttl::TtlInfo::ParseStartTime(time_str);
    // Time is converted to local date time; so might be influenced by day-light savings
    EXPECT_TRUE(utc == rome + std::chrono::hours(2) || utc == rome + std::chrono::hours(1))
        << "[ERROR] UTC " << utc << " Rome " << rome;
    EXPECT_TRUE(utc == la - std::chrono::hours(7) || utc == la - std::chrono::hours(8))
        << "[ERROR] UTC " << utc << " LA " << la;
  }
}

// Test for user-defined check functionality
TEST(TTLUserCheckTest, UserCheckFunctionality) {
  // Create a simple storage for testing
  memgraph::storage::Config config{};
  config.salient.name = memgraph::dbms::kDefaultDB;
  config.durability.storage_directory = std::filesystem::temp_directory_path() / ("ttl_user_check_test-" + ProcessId());
  std::filesystem::remove_all(config.durability.storage_directory);

  memgraph::utils::Gatekeeper<memgraph::dbms::Database> db_gk{config};

  auto db_acc_opt = db_gk.access();
  ASSERT_TRUE(db_acc_opt) << "Failed to access db";
  auto &db_acc = *db_acc_opt;

  const memgraph::memory::DbArenaScope arena_scope{&db_acc->Arena()};

  auto *ttl = &db_acc->ttl();
  auto ttl_lbl = db_acc->storage()->NameToLabel("TTL");
  auto ttl_prop = db_acc->storage()->NameToProperty("ttl");

  // Create test vertices with TTL properties
  auto now = std::chrono::system_clock::now();
  auto older = now - std::chrono::seconds(10);
  auto older_ts = std::chrono::duration_cast<std::chrono::microseconds>(older.time_since_epoch()).count();
  auto newer = now + std::chrono::seconds(5);
  auto newer_ts = std::chrono::duration_cast<std::chrono::microseconds>(newer.time_since_epoch()).count();

  // Create vertices: 2 with TTL label and older timestamp (should be deleted), 1 with newer timestamp (should stay)
  {
    auto acc = db_acc->Access(memgraph::storage::WRITE);
    auto v1 = acc->CreateVertex();  // TTL label and older timestamp (should be deleted)
    auto v2 = acc->CreateVertex();  // TTL label and older timestamp (should be deleted)
    auto v3 = acc->CreateVertex();  // TTL label and newer timestamp (should stay)

    ASSERT_TRUE(v1.AddLabel(ttl_lbl).has_value());
    ASSERT_TRUE(v1.SetProperty(ttl_prop, memgraph::storage::PropertyValue(older_ts)).has_value());
    ASSERT_TRUE(v2.AddLabel(ttl_lbl).has_value());
    ASSERT_TRUE(v2.SetProperty(ttl_prop, memgraph::storage::PropertyValue(older_ts)).has_value());
    ASSERT_TRUE(v3.AddLabel(ttl_lbl).has_value());
    ASSERT_TRUE(v3.SetProperty(ttl_prop, memgraph::storage::PropertyValue(newer_ts)).has_value());

    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Verify initial count (should be 3 vertices)
  EXPECT_EQ(CountVisibleVertices(db_acc), 3) << "Initial vertex count should be 3";

  // Test 1: Set user check to always return false (simulating replica) - TTL should not run
  ttl->Enable();
  ttl->Configure(false);
  ttl->SetInterval(std::chrono::milliseconds(100));
  ttl->SetUserCheck([]() -> bool { return false; });
  ttl->Resume();

  // Wait a bit to ensure TTL has had chances to run (but shouldn't due to user check)
  // Verify count stays at 3 for at least 400ms
  auto no_delete_until = std::chrono::steady_clock::now() + std::chrono::milliseconds(400);
  EXPECT_TRUE(VerifyVertexCountUnchangedUntil(db_acc, 3, no_delete_until))
      << "TTL should not run when user check returns false";

  // Test 2: Set user check to always return true (simulating main) - TTL should run
  ttl->SetUserCheck([]() -> bool { return true; });

  // TTL auto-creates indices asynchronously - wait for index to be ready first
  ASSERT_TRUE(WaitForTTLIndexReady(db_acc)) << "TTL index did not become ready in time";

  // Now wait for TTL to run and delete the older vertices
  // With index ready, TTL runs every 100ms and should delete promptly
  ASSERT_TRUE(WaitForVertexCount(db_acc, 1, std::chrono::seconds(2)))
      << "Failed to observe TTL deletion when user check returns true";

  // Set user check to false - TTL should not run
  std::atomic<bool> user_bool{false};
  ttl->SetUserCheck([&user_bool]() -> bool { return user_bool.load(std::memory_order_acquire); });

  // Test 3: Test dynamic behavior - create new vertices and toggle the check
  {
    auto acc = db_acc->Access(memgraph::storage::WRITE);
    auto v4 = acc->CreateVertex();  // TTL label and older timestamp
    ASSERT_TRUE(v4.AddLabel(ttl_lbl).has_value());
    ASSERT_TRUE(v4.SetProperty(ttl_prop, memgraph::storage::PropertyValue(older_ts)).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  // Verify we now have 2 vertices
  EXPECT_EQ(CountVisibleVertices(db_acc), 2) << "Should have 2 vertices after adding new one";

  // Wait to ensure TTL doesn't run (user check is false)
  // Verify count stays at 2 for at least 400ms
  auto no_delete_until2 = std::chrono::steady_clock::now() + std::chrono::milliseconds(400);
  EXPECT_TRUE(VerifyVertexCountUnchangedUntil(db_acc, 2, no_delete_until2))
      << "TTL should not run when user check returns false";

  // Set user check back to true - TTL should run and delete the older vertex
  user_bool.store(true, std::memory_order_release);

  // Wait for TTL to delete the older vertex
  // Index is already ready from earlier, so deletion should be prompt
  ASSERT_TRUE(WaitForVertexCount(db_acc, 1, std::chrono::seconds(2)))
      << "Failed to observe TTL deletion after re-enabling user check";

  // Cleanup
  ttl->Disable();
  db_acc->StopAllBackgroundTasks();
  std::filesystem::remove_all(config.durability.storage_directory);
}
