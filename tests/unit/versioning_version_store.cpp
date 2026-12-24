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
#include <spdlog/sinks/ostream_sink.h>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <expected>
#include <filesystem>
#include <fstream>
#include <functional>
#include <latch>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "kvstore/kvstore.hpp"
#include "storage/v2/durability/retention_floor.hpp"
#include "utils/on_scope_exit.hpp"
#include "utils/uuid.hpp"
#include "versioning/branch_engine.hpp"
#include "versioning/branch_ledger.hpp"
#include "versioning/version_store.hpp"

using memgraph::versioning::Branch;
using memgraph::versioning::BranchCore;
using memgraph::versioning::BranchInfo;
using memgraph::versioning::DropResult;
using memgraph::versioning::ForkPoint;
using memgraph::versioning::VersionStore;

namespace {
constexpr uint64_t kNoRetentionFloor = memgraph::storage::durability::kNoRetentionFloor;
}  // namespace

class VersionStoreTest : public ::testing::Test {
 protected:
  void SetUp() override {
    dir_ = std::filesystem::temp_directory_path() / ("mg_version_store_" + memgraph::utils::GenerateUUID());
    kv_ = std::make_unique<memgraph::kvstore::KVStore>(dir_ / "kv");
    root_ = dir_ / "branches";
  }

  void TearDown() override {
    kv_.reset();
    std::error_code ec;
    std::filesystem::remove_all(dir_, ec);
  }

  uint64_t Acquire() {
    const std::scoped_lock lock{live_mutex_};
    const auto ts = next_ts_++;
    live_.push_back(ts);
    return ts;
  }

  void Release(uint64_t ts) {
    const std::scoped_lock lock{live_mutex_};
    const auto it = std::ranges::find(live_, ts);
    ASSERT_NE(it, live_.end()) << "released a pin that is not live";
    live_.erase(it);
  }

  std::unique_ptr<VersionStore> MakeStore(uint64_t next_branch_id = 2,
                                          std::span<const VersionStore::RestoredBranch> restored = {}) {
    return std::make_unique<VersionStore>(
        [this] {
          const auto ts = Acquire();
          return ForkPoint{.durable_fork_ts = ts,
                           .main_durable_ts = ts - 1,
                           .vertex_gid_floor = ts * 10,
                           .edge_gid_floor = ts * 10 + 1,
                           .counts = {.vertices = 4, .edges = 5}};
        },
        [this](uint64_t ts) { Release(ts); },
        [this](uint64_t floor) { floors_.push_back(floor); },
        Ledger(),
        root_,
        next_branch_id,
        restored,
        /*plan_cache_capacity=*/10);
  }

  // Branches 5 and 6 sit past next_branch_id 2, so the ledger refuses every write while both exist (standing in for a
  // failing KVStore). Their pins are live_ {100, 101}.
  std::unique_ptr<VersionStore> MakeBrokenStore() {
    const std::vector<VersionStore::RestoredBranch> restored{
        {.branch = {.name = "a", .info = {.id = 5, .fork = {.durable_fork_ts = 100}}}, .runtime_pin = Acquire()},
        {.branch = {.name = "b", .info = {.id = 6, .fork = {.durable_fork_ts = 101}}}, .runtime_pin = Acquire()}};
    return MakeStore(2, restored);
  }

  // Builds a store while capturing what it logs at warn and above.
  std::string MakeStoreCapturingLog(uint64_t next_branch_id, std::span<const VersionStore::RestoredBranch> restored) {
    std::ostringstream captured;
    auto sink = std::make_shared<spdlog::sinks::ostream_sink_mt>(captured);
    sink->set_level(spdlog::level::warn);
    auto &sinks = spdlog::default_logger()->sinks();
    sinks.push_back(sink);
    const auto previous_level = spdlog::default_logger()->level();
    memgraph::utils::OnScopeExit restore{[&] {
      spdlog::default_logger()->set_level(previous_level);
      std::erase(sinks, sink);
    }};
    spdlog::default_logger()->set_level(spdlog::level::warn);
    auto store = MakeStore(next_branch_id, restored);
    return captured.str();
  }

  memgraph::versioning::BranchLedger Ledger() const { return memgraph::versioning::BranchLedger{*kv_, rel_dir_}; }

  std::filesystem::path BranchDir(uint64_t id) const { return root_ / std::to_string(id); }

  void MakeDir(uint64_t id) const { std::filesystem::create_directories(BranchDir(id)); }

  std::filesystem::path dir_;
  std::filesystem::path root_;
  std::unique_ptr<memgraph::kvstore::KVStore> kv_;
  std::filesystem::path rel_dir_{std::filesystem::path{"databases"} / memgraph::utils::GenerateUUID()};
  uint64_t next_ts_{100};
  std::mutex live_mutex_;
  std::vector<uint64_t> live_;
  std::vector<uint64_t> floors_;
};

TEST_F(VersionStoreTest, IdsStartAtTwoAndAreNeverReused) {
  auto store = MakeStore();
  EXPECT_TRUE(store->Empty());
  auto a = store->CreateBranch("a");
  auto b = store->CreateBranch("b");
  ASSERT_TRUE(a && b);
  EXPECT_EQ(a->id, 2);
  EXPECT_EQ(b->id, 3);
  ASSERT_EQ(store->DropBranch("b"), DropResult::kDropped);
  auto c = store->CreateBranch("c");
  ASSERT_TRUE(c);
  EXPECT_EQ(c->id, 4);
  EXPECT_FALSE(store->Empty());
  EXPECT_EQ(store->Get("a")->info.id, 2);
  EXPECT_FALSE(store->Exists("b"));
}

TEST_F(VersionStoreTest, CreateRecordsForkPointAndPersistsIt) {
  auto store = MakeStore();
  auto a = store->CreateBranch("a");
  ASSERT_TRUE(a);
  EXPECT_EQ(store->Get("a")->fork_ts, 100);
  EXPECT_EQ(a->fork.durable_fork_ts, 100);
  EXPECT_EQ(a->fork.main_durable_ts, 99);
  EXPECT_EQ(a->fork.vertex_gid_floor, 1000);
  EXPECT_EQ(a->fork.edge_gid_floor, 1001);
  EXPECT_NE(a->created_at_us, 0);
  EXPECT_EQ(a->fork.counts, (memgraph::versioning::ObjectCounts{4, 5}));
  EXPECT_EQ(live_, std::vector<uint64_t>{100});

  auto read = Ledger().Read();
  ASSERT_TRUE(read);
  EXPECT_EQ(read->next_branch_id, 3);
  ASSERT_EQ(read->branches.size(), 1);
  const auto &persisted = read->branches[0];
  EXPECT_EQ(persisted.name, "a");
  EXPECT_EQ(persisted.info.id, 2);
  EXPECT_EQ(persisted.info.fork, a->fork);
}

TEST_F(VersionStoreTest, DuplicateNameIsRefusedWithoutAPin) {
  auto store = MakeStore();
  ASSERT_TRUE(store->CreateBranch("a"));
  auto dup = store->CreateBranch("a");
  ASSERT_FALSE(dup);
  EXPECT_THAT(dup.error(), testing::HasSubstr("already exists"));
  EXPECT_EQ(live_.size(), 1);
  EXPECT_EQ(store->List().size(), 1);
}

TEST_F(VersionStoreTest, LedgerWriteFailureLeavesNoPinOrBranchAndDropsNothing) {
  auto store = MakeBrokenStore();
  MakeDir(5);
  const std::vector<uint64_t> pins{100, 101};

  EXPECT_FALSE(store->CreateBranch("c"));
  EXPECT_FALSE(store->Exists("c"));
  EXPECT_EQ(live_, pins);

  EXPECT_FALSE(store->DropBranch("a"));
  EXPECT_TRUE(store->Exists("a"));
  EXPECT_EQ(live_, pins);
  EXPECT_TRUE(std::filesystem::exists(BranchDir(5)));
  EXPECT_TRUE(store->Checkout("a")) << "a failed drop leaves the branch usable";
}

TEST_F(VersionStoreTest, FailedCreateRestoresTheIdCounter) {
  const std::vector<VersionStore::RestoredBranch> restored{
      {.branch = {.name = "b", .info = {.id = 3, .fork = {.durable_fork_ts = 100}}}, .runtime_pin = Acquire()}};
  auto store = MakeStore(3, restored);  // the counter collides with b's id, so the ledger refuses the next write

  EXPECT_FALSE(store->CreateBranch("c"));
  ASSERT_EQ(store->DropBranch("b"), DropResult::kDropped);
  auto c = store->CreateBranch("c");
  ASSERT_TRUE(c);
  EXPECT_EQ(c->id, 3) << "the failed create gave its id back";
}

TEST_F(VersionStoreTest, CreateMovesADirectoryFoundUnderTheIdToOldAndMakesAFreshWal) {
  auto store = MakeStore();
  const auto stale = BranchDir(2) / "wal" / "stale_wal_file";
  std::filesystem::create_directories(stale.parent_path());
  std::ofstream{stale} << "old";
  auto a = store->CreateBranch("a");
  ASSERT_TRUE(a);
  ASSERT_EQ(a->id, 2);
  EXPECT_TRUE(std::filesystem::is_directory(BranchDir(2) / "wal"));
  EXPECT_FALSE(std::filesystem::exists(stale));

  std::vector<std::filesystem::path> moved;
  for (const auto &entry : std::filesystem::directory_iterator{root_ / ".old"}) moved.push_back(entry.path());
  ASSERT_EQ(moved.size(), 1);
  EXPECT_THAT(moved[0].filename().string(), testing::StartsWith("2-"));
  EXPECT_TRUE(std::filesystem::exists(moved[0] / "wal" / "stale_wal_file"));
  EXPECT_TRUE(std::filesystem::is_empty(BranchDir(2) / "wal"));
}

TEST_F(VersionStoreTest, CreateWithFailedLedgerWriteLeavesNoDirectoryAndNothingUnderOld) {
  auto store = MakeBrokenStore();
  ASSERT_FALSE(store->CreateBranch("c"));
  EXPECT_FALSE(std::filesystem::exists(BranchDir(2)));
  EXPECT_FALSE(std::filesystem::exists(root_ / ".old"));
}

TEST_F(VersionStoreTest, DropUnknownIsNotFound) {
  auto store = MakeStore();
  EXPECT_EQ(store->DropBranch("nope"), DropResult::kNotFound);
}

TEST_F(VersionStoreTest, DropOfIdleBranchReleasesPinAndDirectoryImmediately) {
  auto store = MakeStore();
  auto a = store->CreateBranch("a");
  ASSERT_TRUE(a);
  MakeDir(a->id);
  ASSERT_EQ(store->DropBranch("a"), DropResult::kDropped);
  EXPECT_TRUE(live_.empty());
  EXPECT_FALSE(std::filesystem::exists(BranchDir(a->id)));
  EXPECT_FALSE(store->Exists("a"));
  auto read = Ledger().Read();
  ASSERT_TRUE(read);
  EXPECT_TRUE(read->branches.empty());
}

TEST_F(VersionStoreTest, DropWithHoldersRemovesTheBranchAtOnceAndTheLastHolderDestroysIt) {
  auto store = MakeStore();
  auto a = store->CreateBranch("a");
  ASSERT_TRUE(a);
  MakeDir(a->id);
  auto h1 = *store->Checkout("a");
  auto h2 = *store->Checkout("a");
  ASSERT_EQ(store->DropBranch("a"), DropResult::kDropped);
  EXPECT_TRUE(live_.empty()) << "the pin is released at drop, holders do not keep it";

  EXPECT_FALSE(store->Exists("a"));
  EXPECT_FALSE(store->Get("a"));
  EXPECT_TRUE(store->List().empty());
  EXPECT_EQ(h1->info().id, a->id);
  EXPECT_EQ(h1->name(), "a");
  EXPECT_EQ(h1->core(), nullptr) << "created without a core factory";

  h1.reset();
  EXPECT_TRUE(live_.empty());
  EXPECT_TRUE(std::filesystem::exists(BranchDir(a->id)));
  h2.reset();
  EXPECT_TRUE(live_.empty());
  EXPECT_FALSE(std::filesystem::exists(BranchDir(a->id)));
}

TEST_F(VersionStoreTest, RecreatedNameGetsNewIdAndOldHolderIsUnaffected) {
  auto store = MakeStore();
  auto a = store->CreateBranch("a");
  ASSERT_TRUE(a);
  MakeDir(a->id);
  auto old_holder = *store->Checkout("a");
  ASSERT_EQ(store->DropBranch("a"), DropResult::kDropped);

  auto again = store->CreateBranch("a");
  ASSERT_TRUE(again);
  EXPECT_NE(again->id, a->id);
  EXPECT_EQ(old_holder->info().id, a->id);
  EXPECT_TRUE(std::filesystem::exists(BranchDir(a->id)));
  EXPECT_TRUE(std::filesystem::is_directory(BranchDir(again->id)));
  EXPECT_EQ((*store->Checkout("a"))->info().id, again->id);
  EXPECT_EQ(live_, std::vector<uint64_t>{again->fork.durable_fork_ts}) << "the dropped branch's pin is already gone";

  old_holder.reset();
  EXPECT_EQ(live_, std::vector<uint64_t>{again->fork.durable_fork_ts});
  EXPECT_FALSE(std::filesystem::exists(BranchDir(a->id)));
  EXPECT_TRUE(std::filesystem::is_directory(BranchDir(again->id)));
}

TEST_F(VersionStoreTest, UndroppedBranchKeepsItsDirectoryWhenTheStoreGoes) {
  auto store = MakeStore();
  auto a = store->CreateBranch("a");
  ASSERT_TRUE(a);
  store.reset();
  EXPECT_TRUE(live_.empty());
  EXPECT_TRUE(std::filesystem::is_directory(BranchDir(a->id)));
}

TEST_F(VersionStoreTest, CheckoutRefusesUnknownBranch) {
  auto store = MakeStore();
  auto res = store->Checkout("nope");
  ASSERT_FALSE(res);
  EXPECT_THAT(res.error(), testing::HasSubstr("does not exist"));
}

TEST_F(VersionStoreTest, CheckoutRefusesUnavailableBranchNamingReasonAndDrop) {
  auto store = MakeStore();
  auto a = store->CreateBranch("a");
  ASSERT_TRUE(a);
  store->MarkUnavailable(a->id, "files are corrupt.");
  EXPECT_EQ(store->Get("a")->unavailable_reason, "files are corrupt.");
  auto res = store->Checkout("a");
  ASSERT_FALSE(res);
  EXPECT_THAT(res.error(), testing::HasSubstr("files are corrupt"));
  EXPECT_THAT(res.error(), testing::HasSubstr("DROP BRANCH 'a'"));
  EXPECT_EQ(store->DropBranch("a"), DropResult::kDropped) << "an unavailable branch can still be dropped";
}

TEST_F(VersionStoreTest, UnavailableBranchHoldsNoPinAndDropDoesNotReleaseTwice) {
  const std::vector<VersionStore::RestoredBranch> restored{
      {.branch = {.name = "r", .info = {.id = 7, .fork = {.durable_fork_ts = 40}}},
       .runtime_pin = Acquire(),
       .unavailable = "files are corrupt."},
      {.branch = {.name = "n", .info = {.id = 8, .fork = {.durable_fork_ts = 41}}},
       .runtime_pin = std::nullopt,
       .unavailable = "main cannot be recovered."}};
  auto store = MakeStore(9, restored);
  EXPECT_TRUE(live_.empty()) << "restored unavailable branches hold no pin";
  EXPECT_EQ(store->Get("r")->fork_ts, 40) << "an unavailable branch reports its durable fork ts";

  auto a = store->CreateBranch("a");
  ASSERT_TRUE(a);
  ASSERT_EQ(live_.size(), 1);
  store->MarkUnavailable(a->id, "files are corrupt.");
  EXPECT_TRUE(live_.empty());
  EXPECT_EQ(store->Get("a")->fork_ts, store->Get("a")->info.fork.durable_fork_ts);

  EXPECT_EQ(store->DropBranch("a"), DropResult::kDropped);
  EXPECT_EQ(store->DropBranch("r"), DropResult::kDropped);
  EXPECT_EQ(store->DropBranch("n"), DropResult::kDropped);
  EXPECT_TRUE(live_.empty());
}

TEST_F(VersionStoreTest, ListIsInCreationOrder) {
  auto store = MakeStore();
  ASSERT_TRUE(store->CreateBranch("b"));
  ASSERT_TRUE(store->CreateBranch("a"));
  const auto listed = store->List();
  ASSERT_EQ(listed.size(), 2);
  EXPECT_EQ(listed[0].name, "b") << "creation order, not name order";
  EXPECT_EQ(listed[1].name, "a");
}

TEST_F(VersionStoreTest, FailedCoreBuildRegistersNothingAndReleasesPinAndDirectory) {
  auto store = MakeStore();
  std::optional<uint64_t> seen_ts;
  auto res = store->CreateBranch("a", [&](const BranchInfo &info, uint64_t fork_ts) {
    seen_ts = fork_ts;
    EXPECT_EQ(info.fork.durable_fork_ts, fork_ts);
    EXPECT_EQ(live_, std::vector<uint64_t>{fork_ts}) << "the pin is held while the core is built";
    EXPECT_TRUE(std::filesystem::is_directory(BranchDir(2))) << "the directory exists while the core is built";
    return std::expected<std::unique_ptr<BranchCore>, std::string>{std::unexpected(std::string{"boom"})};
  });
  ASSERT_FALSE(res);
  EXPECT_EQ(res.error(), "boom");
  ASSERT_TRUE(seen_ts);
  EXPECT_TRUE(store->Empty());
  EXPECT_TRUE(live_.empty());
  EXPECT_FALSE(std::filesystem::exists(BranchDir(2)));
  EXPECT_EQ(floors_.back(), kNoRetentionFloor);
  auto read = Ledger().Read();
  EXPECT_TRUE(!read || read->branches.empty()) << "nothing was persisted";

  auto retry = store->CreateBranch("a");
  ASSERT_TRUE(retry);
  EXPECT_EQ(retry->id, 2) << "a failed build does not burn the id";
}

TEST_F(VersionStoreTest, ThrowingCoreFactoryPropagatesAndLeavesNoState) {
  auto store = MakeStore();
  EXPECT_THROW(
      store->CreateBranch("a",
                          [](const BranchInfo &, uint64_t) -> std::expected<std::unique_ptr<BranchCore>, std::string> {
                            throw std::runtime_error("factory threw");
                          }),
      std::runtime_error);
  EXPECT_TRUE(store->Empty());
  EXPECT_TRUE(live_.empty());
  EXPECT_FALSE(std::filesystem::exists(BranchDir(2)));
}

TEST_F(VersionStoreTest, SetCoreOnAnUnknownBranchIsANoOp) {
  auto store = MakeStore();
  store->SetCore(99, nullptr);
  EXPECT_TRUE(store->Empty());
}

TEST_F(VersionStoreTest, RestoreInstallsBranchesTakesPinsAndPublishesFloor) {
  const auto ts_a = Acquire();
  const auto ts_b = Acquire();
  const std::vector<VersionStore::RestoredBranch> restored{
      {.branch = {.name = "a", .info = {.id = 4, .fork = {.durable_fork_ts = 50}}}, .runtime_pin = ts_a},
      {.branch = {.name = "b", .info = {.id = 7, .fork = {.durable_fork_ts = 30}}}, .runtime_pin = ts_b}};
  auto store = MakeStore(9, restored);
  EXPECT_FALSE(store->Empty());
  EXPECT_EQ(store->Get("a")->info.id, 4);
  EXPECT_EQ(store->Get("b")->info.id, 7);
  EXPECT_EQ(store->Get("a")->fork_ts, ts_a) << "the runtime pin, not durable_fork_ts";
  EXPECT_EQ(store->Get("b")->fork_ts, ts_b);
  EXPECT_EQ(floors_.back(), 29) << "min RecoverableBelow over the restored branches";

  auto fresh = store->CreateBranch("c");
  ASSERT_TRUE(fresh);
  EXPECT_EQ(fresh->id, 9);

  ASSERT_EQ(store->DropBranch("a"), DropResult::kDropped);
  EXPECT_EQ(std::ranges::count(live_, ts_a), 0) << "a restored pin is released on drop";
  store.reset();
  EXPECT_TRUE(live_.empty()) << "the store releases the pins it still owns";
}

TEST_F(VersionStoreTest, RestoreOfNothingPublishesNoFloorAndStaysEmpty) {
  auto store = MakeStore(5);
  EXPECT_TRUE(store->Empty());
  ASSERT_FALSE(floors_.empty());
  EXPECT_EQ(floors_.back(), kNoRetentionFloor);
  EXPECT_EQ(store->CreateBranch("a")->id, 5);
}

TEST_F(VersionStoreTest, StartupWarnsAboutEachDirectoryWithNoBranchAndLeavesIt) {
  const std::vector<VersionStore::RestoredBranch> restored{
      {.branch = {.name = "a", .info = {.id = 2, .fork = {.durable_fork_ts = 100}}}, .runtime_pin = Acquire()},
      {.branch = {.name = "b", .info = {.id = 4, .fork = {.durable_fork_ts = 101}}}, .runtime_pin = Acquire()},
      {.branch = {.name = "u", .info = {.id = 30, .fork = {.durable_fork_ts = 102}}},
       .runtime_pin = std::nullopt,
       .unavailable = "its files are gone"}};
  MakeDir(2);
  MakeDir(4);
  MakeDir(30);
  MakeDir(3);  // a drop's leftover: below next, not in the ledger
  {
    std::ofstream{BranchDir(3) / "leftover"} << "x";
  }
  MakeDir(31);  // a create's leftover: the next id
  const auto stray = root_ / "x";
  std::filesystem::create_directories(stray);
  std::filesystem::create_directories(root_ / ".old" / "9-1");

  const auto log = MakeStoreCapturingLog(31, restored);

  const auto quoted = [](const std::filesystem::path &p) { return "'" + p.string() + "'"; };
  const auto count = [&](const std::string &needle) {
    size_t n = 0;
    for (auto pos = log.find(needle); pos != std::string::npos; pos = log.find(needle, pos + 1)) ++n;
    return n;
  };
  EXPECT_EQ(count(quoted(BranchDir(3))), 1) << log;
  EXPECT_EQ(count(quoted(BranchDir(31))), 1) << log;
  EXPECT_EQ(count(quoted(stray)), 1) << log;
  EXPECT_EQ(count(quoted(BranchDir(2))), 0) << log;
  EXPECT_EQ(count(quoted(BranchDir(4))), 0) << log;
  EXPECT_EQ(count(quoted(BranchDir(30))), 0) << log;
  EXPECT_EQ(count(".old"), 0) << log;

  for (const auto id : {2, 3, 4, 30, 31}) EXPECT_TRUE(std::filesystem::is_directory(BranchDir(id)));
  EXPECT_TRUE(std::filesystem::exists(BranchDir(3) / "leftover"));
  EXPECT_TRUE(std::filesystem::is_directory(stray));
  EXPECT_TRUE(std::filesystem::is_directory(root_ / ".old" / "9-1"));
}

TEST_F(VersionStoreTest, StartupWithNoBranchesDirectoryIsSilentAndCreatesNothing) {
  const auto log = MakeStoreCapturingLog(2, {});
  EXPECT_TRUE(log.empty()) << log;
  EXPECT_FALSE(std::filesystem::exists(root_));
}

TEST_F(VersionStoreTest, RetentionFloorIsRepublishedAfterFailedCreate) {
  auto store = MakeBrokenStore();
  floors_.clear();
  ASSERT_FALSE(store->CreateBranch("c"));
  ASSERT_EQ(floors_.size(), 1);
  EXPECT_EQ(floors_.back(), 99) << "the failed branch's pin does not lower the floor";
}

TEST_F(VersionStoreTest, RetentionFloorIsRepublishedAfterDrop) {
  auto store = MakeStore();
  ASSERT_TRUE(store->CreateBranch("a"));
  ASSERT_TRUE(store->CreateBranch("b"));
  floors_.clear();
  ASSERT_EQ(store->DropBranch("a"), DropResult::kDropped);
  EXPECT_EQ(floors_.back(), 100) << "only b remains";
  ASSERT_EQ(store->DropBranch("b"), DropResult::kDropped);
  EXPECT_EQ(floors_.back(), kNoRetentionFloor);
}

TEST_F(VersionStoreTest, RestartRestoresWhatTheLedgerHolds) {
  auto store = MakeStore();
  ASSERT_TRUE(store->CreateBranch("a"));
  auto b = store->CreateBranch("b");
  ASSERT_TRUE(b);
  ASSERT_EQ(store->DropBranch("a"), DropResult::kDropped);
  store.reset();
  ASSERT_TRUE(live_.empty());

  auto read = Ledger().Read();
  ASSERT_TRUE(read);
  const auto fresh_pin = Acquire();
  ASSERT_NE(fresh_pin, b->fork.durable_fork_ts);
  std::vector<VersionStore::RestoredBranch> restored;
  restored.push_back({.branch = read->branches[0], .runtime_pin = fresh_pin});
  store = MakeStore(read->next_branch_id, restored);

  const auto listed = store->List();
  ASSERT_EQ(listed.size(), 1);
  EXPECT_EQ(listed[0].name, "b");
  EXPECT_EQ(listed[0].info.id, b->id);
  EXPECT_EQ(listed[0].info.fork.durable_fork_ts, b->fork.durable_fork_ts);
  EXPECT_EQ(listed[0].info.created_at_us, b->created_at_us);
  EXPECT_EQ(listed[0].fork_ts, fresh_pin) << "the fresh runtime pin, not durable_fork_ts";

  auto next = store->CreateBranch("c");
  ASSERT_TRUE(next);
  EXPECT_EQ(next->id, 4);
}

TEST_F(VersionStoreTest, ConcurrentCheckoutsAndDropsReleaseEachPinOnce) {
  auto store = MakeStore();
  constexpr int kRounds = 200;
  std::atomic<bool> stop{false};
  std::vector<std::thread> sessions;
  for (int i = 0; i < 4; ++i) {
    sessions.emplace_back([&] {
      while (!stop.load()) {
        if (auto s = store->Checkout("a")) std::this_thread::yield();
      }
    });
  }
  for (int i = 0; i < kRounds; ++i) {
    ASSERT_TRUE(store->CreateBranch("a"));
    std::this_thread::yield();
    ASSERT_EQ(store->DropBranch("a"), DropResult::kDropped);
  }
  stop = true;
  for (auto &t : sessions) t.join();
  EXPECT_TRUE(live_.empty());
  EXPECT_TRUE(store->Empty());
}
