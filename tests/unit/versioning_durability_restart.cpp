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

// Branches survive a restart of a dbms::Database on the same directory: their base state is rebuilt by recovering main
// up to the oldest fork point and replaying the rest of its WAL under per-branch fork pins.
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "dbms/database.hpp"
#include "kvstore/kvstore.hpp"
#include "license/license.hpp"
#include "memory/db_arena.hpp"
#include "storage/v2/durability/paths.hpp"
#include "storage/v2/durability/retention_floor.hpp"
#include "storage/v2/fmt.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/view.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "tests/versioning_durable_files.hpp"
#include "tests/versioning_ledger_kv.hpp"
#include "utils/scheduler.hpp"
#include "utils/uuid.hpp"
#include "versioning/branch_engine.hpp"
#include "versioning/branch_ledger.hpp"
#include "versioning/version_store.hpp"
#include "versioning_core_from_fork.hpp"

namespace ms = memgraph::storage;
namespace mv = memgraph::versioning;

namespace {
constexpr auto kTestSuite = "versioning_durability_restart";
const std::filesystem::path kStorageDirectory{std::filesystem::temp_directory_path() / kTestSuite};
const std::filesystem::path kKvDirectory{std::filesystem::temp_directory_path() / (std::string{kTestSuite} + "_kv")};

// The DBMS durability KVStore that holds the branch ledger, shared by the databases of one test.
const memgraph::utils::UUID kDbUuid;

memgraph::tests::LedgerKv ledger_kv{kKvDirectory};

ms::Config MakeConfig(bool recover_on_startup) {
  ms::Config config{
      .durability = {.storage_directory = kStorageDirectory,
                     .recover_on_startup = recover_on_startup,
                     .snapshot_wal_mode = ms::Config::Durability::SnapshotWalMode::PERIODIC_SNAPSHOT_WITH_WAL,
                     // Effectively disable periodic snapshotting so recovery is WAL-only.
                     .snapshot_interval = memgraph::utils::SchedulerInterval{std::chrono::hours(24)}},
      .experimental_versioning = true,
  };
  config.salient.uuid = kDbUuid;
  return config;
}

using TestDatabase = memgraph::tests::LedgerDatabase<ledger_kv>;

void Commit(ms::Storage::Accessor &acc) {
  ASSERT_TRUE(acc.PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
}

auto *Mem(memgraph::dbms::Database &db) { return static_cast<ms::InMemoryStorage *>(db.storage()); }

// v1(:L {p}) -e1-> v2, v3, then main moves on past each fork.
struct Gids {
  ms::Gid v1, v2, v3, e1;
  ms::Gid v4;
};

struct Names {
  ms::LabelId l;
  ms::PropertyId p;
};

Names ResolveNames(memgraph::dbms::Database &db) {
  return {db.storage()->NameToLabel("L"), db.storage()->NameToProperty("p")};
}

Gids CreateBase(memgraph::dbms::Database &db) {
  const auto [l, p] = ResolveNames(db);
  const auto edge_type = db.storage()->NameToEdgeType("T");
  Gids gids{};
  auto acc = db.Access(ms::WRITE);
  auto v1 = acc->CreateVertex();
  auto v2 = acc->CreateVertex();
  auto v3 = acc->CreateVertex();
  EXPECT_TRUE(v1.AddLabel(l).has_value());
  EXPECT_TRUE(v1.SetProperty(p, ms::PropertyValue(1)).has_value());
  auto e1 = acc->CreateEdge(&v1, &v2, edge_type);
  EXPECT_TRUE(e1.has_value());
  gids = {v1.Gid(), v2.Gid(), v3.Gid(), e1->Gid(), ms::kInvalidGid};
  Commit(*acc);
  return gids;
}

void SetV1(memgraph::dbms::Database &db, const Gids &g, int64_t value) {
  const auto p = db.storage()->NameToProperty("p");
  auto acc = db.Access(ms::WRITE);
  auto v1 = acc->FindVertex(g.v1, ms::View::OLD);
  ASSERT_TRUE(v1.has_value());
  ASSERT_TRUE(v1->SetProperty(p, ms::PropertyValue(value)).has_value());
  Commit(*acc);
}

// update v1.p, detach-delete v2, delete v3, create v4.
Gids MoveMainOn(memgraph::dbms::Database &db, Gids g) {
  SetV1(db, g, 10);
  auto acc = db.Access(ms::WRITE);
  auto v2 = acc->FindVertex(g.v2, ms::View::OLD);
  auto v3 = acc->FindVertex(g.v3, ms::View::OLD);
  EXPECT_TRUE(v2.has_value() && v3.has_value());
  EXPECT_TRUE(acc->DetachDeleteVertex(&*v2).has_value());
  EXPECT_TRUE(acc->DeleteVertex(&*v3).has_value());
  g.v4 = acc->CreateVertex().Gid();
  Commit(*acc);
  return g;
}

bool HasEdge(ms::Storage::Accessor &acc, ms::Gid from, ms::Gid edge) {
  auto v = acc.FindVertex(from, ms::View::OLD);
  if (!v) return false;
  auto out = v->OutEdges(ms::View::OLD);
  if (!out) return false;
  for (auto e : out->edges) {
    if (e.Gid() == edge) return true;
  }
  return false;
}

// The state main had when the branch was created, before MoveMainOn.
void ExpectBaseState(ms::Storage::Accessor &acc, const Names &n, const Gids &g, int64_t v1_value) {
  auto v1 = acc.FindVertex(g.v1, ms::View::OLD);
  ASSERT_TRUE(v1.has_value());
  EXPECT_EQ(*v1->GetProperty(n.p, ms::View::OLD), ms::PropertyValue(v1_value));
  EXPECT_TRUE(*v1->HasLabel(n.l, ms::View::OLD));
  EXPECT_TRUE(acc.FindVertex(g.v2, ms::View::OLD).has_value()) << "vertex deleted after the fork must be present";
  EXPECT_TRUE(acc.FindVertex(g.v3, ms::View::OLD).has_value());
  EXPECT_TRUE(HasEdge(acc, g.v1, g.e1));
  EXPECT_FALSE(acc.FindVertex(g.v4, ms::View::OLD).has_value()) << "vertex created after the fork must be absent";
}

void ExpectLatestState(ms::Storage::Accessor &acc, const Names &n, const Gids &g) {
  auto v1 = acc.FindVertex(g.v1, ms::View::OLD);
  ASSERT_TRUE(v1.has_value());
  EXPECT_EQ(*v1->GetProperty(n.p, ms::View::OLD), ms::PropertyValue(10));
  EXPECT_FALSE(acc.FindVertex(g.v2, ms::View::OLD).has_value());
  EXPECT_FALSE(acc.FindVertex(g.v3, ms::View::OLD).has_value());
  EXPECT_FALSE(HasEdge(acc, g.v1, g.e1));
  EXPECT_TRUE(acc.FindVertex(g.v4, ms::View::OLD).has_value());
}

// Reads `branch` the way a checkout does: main's history at the branch's runtime fork pin.
std::unique_ptr<ms::Storage::Accessor> ReadBranch(memgraph::dbms::Database &db, std::string_view branch) {
  auto info = db.version_store()->Get(branch);
  EXPECT_TRUE(info.has_value()) << "branch " << branch << " is not listed";
  if (!info) return nullptr;
  auto acc = Mem(db)->HistoricalAccess(info->fork_ts);
  EXPECT_TRUE(acc.has_value()) << "fork pin of branch " << branch << " is not held";
  return acc ? std::move(*acc) : nullptr;
}

std::optional<memgraph::versioning::LedgerContents> ReadLedger() {
  auto read = memgraph::versioning::BranchLedger{*ledger_kv.Get(), ledger_kv.RelDir(kStorageDirectory)}.Read();
  EXPECT_TRUE(read.has_value());
  return read.has_value() ? std::optional{*read} : std::nullopt;
}

// Flips bytes near the end of a WAL file, in the deltas rather than the header.
void CorruptTail(const std::filesystem::path &wal) {
  std::fstream f{wal, std::ios::in | std::ios::out | std::ios::binary};
  f.seekp(-48, std::ios::end);
  f.write("\xff\xff\xff\xff\xff\xff\xff\xff", 8);
}

void Snapshot(memgraph::dbms::Database &db) { ASSERT_TRUE(Mem(db)->CreateSnapshot(/*force=*/true).has_value()); }

// Builds a database whose snapshot is past its only fork and whose WAL is gone.
void MakeMainUnrecoverableUpToTheFork() {
  TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  auto gids = CreateBase(db);
  ASSERT_TRUE(db.version_store()->CreateBranch("b").has_value());
  MoveMainOn(db, gids);
  Snapshot(db);
}

void RemoveWalFiles() {
  for (const auto &entry : std::filesystem::directory_iterator(kStorageDirectory / ms::durability::kWalDirectory)) {
    std::filesystem::remove(entry.path());
  }
}
}  // namespace

class VersioningDurabilityRestartTest : public ::testing::Test {
 protected:
  void SetUp() override {
    memgraph::license::global_license_checker.EnableTesting();
    ledger_kv.Reset();
    std::filesystem::remove_all(kStorageDirectory);
  }

  void TearDown() override {
    memgraph::license::global_license_checker.DisableTesting();
    ledger_kv.Reset();
    std::filesystem::remove_all(kStorageDirectory);
  }
};

TEST_F(VersioningDurabilityRestartTest, BranchReadsMainAtItsForkAfterRestart) {
  Gids gids{};
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    gids = CreateBase(db);
    ASSERT_TRUE(db.version_store()->CreateBranch("b").has_value());
    gids = MoveMainOn(db, gids);
  }

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  const auto names = ResolveNames(db);

  ASSERT_NE(db.version_store(), nullptr);
  const auto listed = db.version_store()->List();
  ASSERT_EQ(listed.size(), 1u);
  EXPECT_EQ(listed[0].name, "b");
  EXPECT_EQ(listed[0].info.id, 2u);

  {
    auto branch = ReadBranch(db, "b");
    ASSERT_NE(branch, nullptr);
    ExpectBaseState(*branch, names, gids, 1);
  }
  {
    auto main = db.Access(ms::READ);
    ExpectLatestState(*main, names, gids);
  }

  // A commit after the restart must not collide with the replayed timestamps, and stays out of the fork's view.
  ms::Gid v5;
  {
    auto acc = db.Access(ms::WRITE);
    v5 = acc->CreateVertex().Gid();
    Commit(*acc);
  }
  EXPECT_TRUE(db.Access(ms::READ)->FindVertex(v5, ms::View::OLD).has_value());
  {
    auto branch = ReadBranch(db, "b");
    ASSERT_NE(branch, nullptr);
    EXPECT_FALSE(branch->FindVertex(v5, ms::View::OLD).has_value());
    ExpectBaseState(*branch, names, gids, 1);
  }
}

// The branch is listed as unavailable with a reason holding every fragment and cannot be checked out; its ledger entry
// is kept.
void ExpectBranchSetAside(memgraph::dbms::Database &db, std::string_view branch,
                          std::initializer_list<std::string_view> fragments) {
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  ASSERT_NE(db.version_store(), nullptr);
  const auto info = db.version_store()->Get(branch);
  ASSERT_TRUE(info.has_value());
  ASSERT_TRUE(info->unavailable_reason.has_value()) << "branch " << branch << " must be set aside";
  for (const auto fragment : fragments) {
    EXPECT_NE(info->unavailable_reason->find(fragment), std::string::npos)
        << "'" << fragment << "' missing from: " << *info->unavailable_reason;
  }
  EXPECT_FALSE(db.version_store()->Checkout(branch).has_value());
  const auto ledger = ReadLedger();
  ASSERT_TRUE(ledger.has_value());
  EXPECT_EQ(ledger->branches.size(), 1U);
}

// Reads consume timestamps, so a fork can lie past main's last commit; main must not commit below it after a restart
// that sets the branches aside, or a later restart that recovers them would include that commit.
TEST_F(VersioningDurabilityRestartTest, MainCommitsPastTheForksOfBranchesSetAsideAtStartup) {
  uint64_t newest_fork = 0;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    auto gids = CreateBase(db);
    for (int i = 0; i < 10; ++i) db.Access(ms::READ);
    ASSERT_TRUE(db.version_store()->CreateBranch("b1").has_value());
    const auto ledger = ReadLedger();
    ASSERT_TRUE(ledger.has_value());
    for (const auto &branch : ledger->branches) newest_fork = std::max(newest_fork, branch.info.fork.durable_fork_ts);
    MoveMainOn(db, gids);
    Snapshot(db);
  }
  RemoveWalFiles();

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  ASSERT_NE(db.version_store(), nullptr);
  ASSERT_TRUE(db.version_store()->Get("b1")->unavailable_reason.has_value()) << "the branch is set aside";
  {
    auto acc = db.Access(ms::WRITE);
    acc->CreateVertex();
    Commit(*acc);
  }
  EXPECT_GT(Mem(db)->repl_storage_state_.commit_ts_info_.load(std::memory_order_acquire).ldt_, newest_fork);
}

TEST_F(VersioningDurabilityRestartTest, ABranchRecordsMainsStateAtItsFork) {
  TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  const auto gids = CreateBase(db);
  const auto main_durable_ts = Mem(db)->repl_storage_state_.commit_ts_info_.load(std::memory_order_acquire).ldt_;
  ASSERT_TRUE(db.version_store()->CreateBranch("b1").has_value());
  MoveMainOn(db, gids);
  ASSERT_TRUE(db.version_store()->CreateBranch("b2").has_value());

  const auto ledger = ReadLedger();
  ASSERT_TRUE(ledger.has_value());
  ASSERT_EQ(ledger->branches.size(), 2U);
  for (const auto &[name, info] : ledger->branches) {
    if (name == "b1") {
      EXPECT_EQ(info.fork.counts, (mv::ObjectCounts{.vertices = 3, .edges = 1}));
      EXPECT_EQ(info.fork.main_durable_ts, main_durable_ts);
      EXPECT_EQ(info.fork.vertex_gid_floor, 3U);
      EXPECT_EQ(info.fork.edge_gid_floor, 1U);
      EXPECT_GT(info.fork.durable_fork_ts, main_durable_ts);
    } else {
      EXPECT_EQ(info.fork.counts.edges, 0U) << "main deleted its only edge before b2";
      EXPECT_EQ(info.fork.vertex_gid_floor, 4U);
      EXPECT_GT(info.fork.main_durable_ts, main_durable_ts);
    }
  }
}

// Main cannot be recovered up to the fork: the snapshot is past it and the WAL that reaches back is gone. Main starts
// from what it has, as without versioning; the branch is set aside. The bounded recovery runs with
// allow_recovery_failure off whatever the user set, so it also fails when the user's flag is on.
TEST_F(VersioningDurabilityRestartTest, MainStartsWhenItsHistoryDoesNotReachTheOldestFork) {
  for (const bool allow_recovery_failure : {false, true}) {
    SCOPED_TRACE(allow_recovery_failure);
    ledger_kv.Reset();
    std::filesystem::remove_all(kStorageDirectory);
    MakeMainUnrecoverableUpToTheFork();
    RemoveWalFiles();

    auto restart = MakeConfig(/*recover_on_startup=*/true);
    restart.durability.allow_recovery_failure = allow_recovery_failure;
    TestDatabase db{std::move(restart)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    EXPECT_FALSE(db.storage()->IsBroken());
    EXPECT_EQ(db.Access(ms::READ)->ApproximateVertexCount(), 2U) << "main recovers its snapshot";
    ExpectBranchSetAside(db, "b", {"recovered up to the branch's fork point"});
    EXPECT_EQ(db.version_store()->DropBranch("b"), mv::DropResult::kDropped);
  }
}

// Main's history ends before what the branch saw at its fork (here: every durable file is gone): main starts with what
// it has and the branch is unavailable, though the bounded recovery itself went through.
TEST_F(VersioningDurabilityRestartTest, ABranchIsUnavailableWhenMainRecoversLessThanItForkedFrom) {
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    CreateBase(db);
    ASSERT_TRUE(db.version_store()->CreateBranch("b").has_value());
  }
  RemoveWalFiles();

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  EXPECT_FALSE(db.storage()->IsBroken());
  EXPECT_EQ(db.Access(ms::READ)->ApproximateVertexCount(), 0U);
  ExpectBranchSetAside(db, "b", {"main recovered only up to"});
}

// A WAL that does not replay fails main's own recovery as on master (the exception of the storage), and the half-built
// storage of the bounded attempt must not write its exit snapshot over the files.
TEST_F(VersioningDurabilityRestartTest, ACorruptWalAfterTheForkFailsAsOnMaster) {
  Gids gids{};
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    gids = CreateBase(db);
    ASSERT_TRUE(db.version_store()->CreateBranch("b").has_value());
  }
  {
    // A restart starts a new WAL file, which holds only commits past the fork.
    TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    MoveMainOn(db, gids);
  }
  std::vector<std::filesystem::path> wals;
  for (const auto &entry : std::filesystem::directory_iterator(kStorageDirectory / ms::durability::kWalDirectory)) {
    wals.push_back(entry.path());
  }
  ASSERT_FALSE(wals.empty());
  std::ranges::sort(wals);
  CorruptTail(wals.back());

  auto restart = MakeConfig(/*recover_on_startup=*/true);
  restart.durability.snapshot_on_exit = true;
  const auto files_before = memgraph::tests::ImageDurableFiles(kStorageDirectory);
  try {
    TestDatabase db{std::move(restart)};
    ADD_FAILURE() << "recovery must fail";
  } catch (const std::exception &e) {
    EXPECT_EQ(std::string_view{e.what()}.find("Graph Versioning"), std::string_view::npos) << e.what();
  }
  EXPECT_EQ(memgraph::tests::ImageDurableFiles(kStorageDirectory), files_before);
}

int64_t ValueOf(memgraph::dbms::Database &db, ms::Storage::Accessor &acc, ms::Gid v1) {
  return acc.FindVertex(v1, ms::View::OLD)->GetProperty(db.storage()->NameToProperty("p"), ms::View::OLD)->ValueInt();
}

TEST_F(VersioningDurabilityRestartTest, DroppingABranchDeletesItsDirectory) {
  std::filesystem::path directory;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    CreateBase(db);
    auto *store = db.version_store();
    ASSERT_TRUE(store->CreateBranch("b").has_value());
    {
      auto branch = store->Checkout("b");
      ASSERT_TRUE(branch.has_value());
      auto const &info = (*branch)->info();
      directory = kStorageDirectory / mv::kBranchesDirectory / std::to_string(info.id);
      auto guard = ms::AcquireGuardOrThrow(Mem(db), ms::StorageAccessType::READ, std::nullopt);
      auto core = mv::BranchCore::Build(*Mem(db), info.fork, (*branch)->fork_ts(), info.id, ms::LentHold{guard});
      ASSERT_TRUE(core.has_value());
      (*branch)->AttachCore(std::move(*core));
      auto ctx = (*branch)->Access(ms::WRITE);
      ctx->CreateVertex();
      ASSERT_TRUE(ctx->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    }
    ASSERT_TRUE(std::filesystem::exists(directory / "wal"));
    ASSERT_EQ(store->DropBranch("b"), mv::DropResult::kDropped);
    EXPECT_FALSE(std::filesystem::exists(directory));
  }
  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  EXPECT_FALSE(db.version_store()->Exists("b"));
  EXPECT_FALSE(std::filesystem::exists(directory));
}

TEST_F(VersioningDurabilityRestartTest, BranchesSurviveRestartAndNewBranchesContinueTheNumbering) {
  Gids gids{};
  uint64_t b2_durable_fork_ts = 0;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    gids = CreateBase(db);
    ASSERT_TRUE(db.version_store()->CreateBranch("b1").has_value());
    SetV1(db, gids, 2);
    const auto b2 = db.version_store()->CreateBranch("b2");
    ASSERT_TRUE(b2.has_value());
    b2_durable_fork_ts = b2->fork.durable_fork_ts;
    SetV1(db, gids, 3);
  }

  uint64_t b1_pin = 0;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    ASSERT_EQ(db.version_store()->List().size(), 2u);
    EXPECT_EQ(Mem(db)->RetentionFloor(),
              ms::durability::RecoverableBelow(db.version_store()->Get("b1")->info.fork.durable_fork_ts));
    EXPECT_EQ(ValueOf(db, *ReadBranch(db, "b1"), gids.v1), 1);
    EXPECT_EQ(ValueOf(db, *ReadBranch(db, "b2"), gids.v1), 2);
    EXPECT_EQ(ValueOf(db, *db.Access(ms::READ), gids.v1), 3);

    b1_pin = db.version_store()->Get("b1")->fork_ts;
    ASSERT_EQ(db.version_store()->DropBranch("b1"), mv::DropResult::kDropped);
    EXPECT_FALSE(Mem(db)->HistoricalAccess(b1_pin).has_value()) << "the pin outlived its branch";
    const auto ledger = ReadLedger();
    ASSERT_TRUE(ledger.has_value());
    ASSERT_EQ(ledger->branches.size(), 1u);
    EXPECT_EQ(ledger->branches[0].info.fork.durable_fork_ts, b2_durable_fork_ts)
        << "the ledger must keep the original fork";

    SetV1(db, gids, 4);
    const auto b3 = db.version_store()->CreateBranch("b3");
    ASSERT_TRUE(b3.has_value());
    EXPECT_EQ(b3->id, 4u) << "branch ids are never reused";
  }

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  EXPECT_FALSE(db.version_store()->Exists("b1"));
  ASSERT_EQ(db.version_store()->List().size(), 2u);
  EXPECT_EQ(ValueOf(db, *ReadBranch(db, "b2"), gids.v1), 2);
  EXPECT_EQ(ValueOf(db, *ReadBranch(db, "b3"), gids.v1), 4);

  std::vector<uint64_t> pins;
  for (const auto *name : {"b2", "b3"}) pins.push_back(db.version_store()->Get(name)->fork_ts);
  for (const auto *name : {"b2", "b3"}) ASSERT_EQ(db.version_store()->DropBranch(name), mv::DropResult::kDropped);
  for (const auto pin : pins)
    EXPECT_FALSE(Mem(db)->HistoricalAccess(pin).has_value()) << "pin " << pin << " outlived its branch";
  EXPECT_EQ(Mem(db)->RetentionFloor(), ms::durability::kNoRetentionFloor);
}

// Without a license at startup no branch is recovered: main recovers fully on its own, the durable files and the ledger
// stay as they were, and a restart with a license brings the branch back at its fork.
TEST_F(VersioningDurabilityRestartTest, WithoutALicenseBranchesStayOnDiskAndUnavailableUntilARestartWithOne) {
  Gids gids{};
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    gids = CreateBase(db);
    ASSERT_TRUE(db.version_store()->CreateBranch("b").has_value());
    gids = MoveMainOn(db, gids);
  }
  const auto ledger_before = ReadLedger();
  ASSERT_TRUE(ledger_before.has_value());
  const auto files_before = memgraph::tests::ImageDurableFiles(kStorageDirectory);

  memgraph::license::global_license_checker.DisableTesting();
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    const auto names = ResolveNames(db);
    ExpectBranchSetAside(db, "b", {"no valid enterprise license", "restart"});
    {
      auto main = db.Access(ms::READ);
      ExpectLatestState(*main, names, gids);
    }
    {
      auto acc = db.Access(ms::WRITE);
      gids.v4 = acc->CreateVertex().Gid();
      Commit(*acc);
    }
    EXPECT_TRUE(db.Access(ms::READ)->FindVertex(gids.v4, ms::View::OLD).has_value());
    const auto ledger_after = ReadLedger();
    ASSERT_TRUE(ledger_after.has_value());
    EXPECT_EQ(ledger_after->branches.size(), ledger_before->branches.size());
    EXPECT_EQ(ledger_after->branches.front().info.fork.durable_fork_ts,
              ledger_before->branches.front().info.fork.durable_fork_ts);
  }
  // Only main's own new files may differ: everything recorded before is still there byte for byte.
  const auto files_after = memgraph::tests::ImageDurableFiles(kStorageDirectory);
  for (const auto &[path, content] : files_before) {
    if (path.starts_with("branches")) EXPECT_EQ(files_after.at(path), content) << path;
  }

  memgraph::license::global_license_checker.EnableTesting();
  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  const auto names = ResolveNames(db);
  const auto info = db.version_store()->Get("b");
  ASSERT_TRUE(info.has_value());
  EXPECT_FALSE(info->unavailable_reason.has_value());
  auto branch = ReadBranch(db, "b");
  ASSERT_NE(branch, nullptr);
  ExpectBaseState(*branch, names, gids, 1);
}
