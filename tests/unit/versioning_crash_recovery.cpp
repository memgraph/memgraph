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

// A branch WAL crash image recovers the last complete transaction; other damage sets the branch aside.
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "dbms/database.hpp"
#include "memory/db_arena.hpp"
#include "storage/v2/durability/paths.hpp"
#include "storage/v2/durability/serialization.hpp"
#include "storage/v2/durability/wal.hpp"
#include "storage/v2/property_value.hpp"
#include "utils/file.hpp"
#include "versioning/branch_engine.hpp"
#include "versioning/version_store.hpp"
#include "versioning_recovery_support.hpp"

using namespace memgraph::tests::versioning_recovery;  // NOLINT(google-build-using-namespace)

using ::testing::HasSubstr;

namespace {
// Unique per test, so concurrent runs and a planted path in a shared temp directory cannot collide.
fs::path image_directory;

// Byte-wise copy: std::filesystem::copy_file is avoided on purpose, it fails on some virtiofs mounts.
void CopyTree(const fs::path &from, const fs::path &to) {
  fs::create_directories(to);
  for (const auto &entry : fs::recursive_directory_iterator(from)) {
    const auto target = to / fs::relative(entry.path(), from);
    if (entry.is_directory()) {
      fs::create_directories(target);
    } else if (entry.is_regular_file()) {
      fs::create_directories(target.parent_path());
      WriteFile(target, ReadFile(entry.path()));
    }
  }
}

// The ledger lives in the KVStore, not under the storage directory, so the image keeps its value beside the files.
std::optional<std::string> image_ledger;

void SaveImage() {
  CopyTree(kStorageDirectory, image_directory);
  image_ledger = ReadLedger();
}

void RestoreImage() {
  ResetStorage();
  CopyTree(image_directory, kStorageDirectory);
  if (image_ledger) WriteLedger(*image_ledger);
}

fs::path MainWalDir() { return kStorageDirectory / std::string{dur::kWalDirectory}; }

fs::path NewestWalFile(const fs::path &dir) {
  const auto files = WalFilesIn(dir);
  const auto it =
      std::ranges::find_if(files.rbegin(), files.rend(), [](const fs::path &f) { return fs::file_size(f) != 0; });
  return it == files.rend() ? fs::path{} : *it;
}

struct State {
  std::string branch;
  std::string main;

  bool operator==(const State &) const = default;
};

State StateOf(memgraph::dbms::Database &db, const std::shared_ptr<mv::Branch> &branch, const Base &base) {
  return {.branch = Capture(db, branch, base).Render(), .main = DumpMain(db)};
}

struct Scenario {
  uint64_t id{0};
  Base base{};
  State before_last;  // after the last complete transaction
  State full;         // after the transaction that gets torn
};

enum class LastTxn {
  kMixed,        // a base vertex property and a native vertex
  kBaseRecords,  // a label and properties of two base vertices
};

void RunPrior(Env &e) {
  e.Txn([&](mv::BranchContext &c) {
    auto v1 = e.BaseVertex(e.base.v1);
    ASSERT_TRUE(c.SetProperty(v1, e.Prop("p"), ms::PropertyValue(2)).has_value());
    auto n1 = c.CreateVertex();
    ASSERT_TRUE(*c.AddLabel(n1, e.Label("N")));
    ASSERT_TRUE(c.SetProperty(n1, e.Prop("a"), ms::PropertyValue(1)).has_value());
    auto s4 = e.Overlay(e.base.v4);
    ASSERT_TRUE(c.CreateEdge(&s4, &n1, e.EdgeType("T")).has_value());
  });
}

void RunLast(LastTxn kind, Env &e) {
  e.Txn([&](mv::BranchContext &c) {
    switch (kind) {
      case LastTxn::kMixed: {
        auto v2 = e.BaseVertex(e.base.v2);
        ASSERT_TRUE(c.SetProperty(v2, e.Prop("p"), ms::PropertyValue(7)).has_value());
        auto nv = c.CreateVertex();
        ASSERT_TRUE(*c.AddLabel(nv, e.Label("N")));
        ASSERT_TRUE(c.SetProperty(nv, e.Prop("a"), ms::PropertyValue(42)).has_value());
        break;
      }
      case LastTxn::kBaseRecords: {
        auto v3 = e.BaseVertex(e.base.v3);
        ASSERT_TRUE(c.SetProperty(v3, e.Prop("p"), ms::PropertyValue(8)).has_value());
        ASSERT_TRUE(*c.AddLabel(v3, e.Label("X")));
        auto v2 = e.BaseVertex(e.base.v2);
        ASSERT_TRUE(c.SetProperty(v2, e.Prop("q"), ms::PropertyValue(3)).has_value());
        break;
      }
    }
  });
}

// A branch "b" with RunPrior committed and then `kind` committed, both in one WAL file; the database is closed cleanly.
void BuildScenario(LastTxn kind, Scenario &out) {
  TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  out.base = CreateBase(db);
  auto info = db.version_store()->CreateBranch("b");
  ASSERT_TRUE(info.has_value());
  out.id = info->id;
  auto ctx = Checkout(db, "b");
  ASSERT_NE(ctx, nullptr);
  Env env{db, ctx, out.base};
  RunPrior(env);
  out.before_last = StateOf(db, ctx, out.base);
  RunLast(kind, env);
  out.full = StateOf(db, ctx, out.base);
  ASSERT_NE(out.before_last.branch, out.full.branch) << "the last transaction must change the branch";
}

void ExpectRecovers(const State &want, const Base &base, std::string_view name = "b") {
  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  ASSERT_TRUE(db.version_store()->Exists(name)) << "the branch must survive the restart";
  EXPECT_FALSE(db.version_store()->Get(name)->unavailable_reason.has_value())
      << "the branch must come back available: " << db.version_store()->Get(name)->unavailable_reason.value_or("");
  bool built = false;
  auto ctx = Checkout(db, name, &built);
  ASSERT_NE(ctx, nullptr);
  EXPECT_FALSE(built) << "startup recovered the branch";
  EXPECT_EQ(StateOf(db, ctx, base), want);
}

void ExpectUnavailable(std::string_view name, std::string_view reason_part) {
  const auto files = memgraph::tests::ImageDurableFiles(kStorageDirectory);
  const auto unavailable = UnavailableAfterAStart();
  const auto reason = unavailable.find(std::string{name});
  ASSERT_NE(reason, unavailable.end()) << "branch '" << name << "' cannot be replayed, so it must be set aside";
  EXPECT_THAT(reason->second, HasSubstr(reason_part));
  EXPECT_EQ(unavailable.size(), 1U) << "only the branch that fails is set aside";
  EXPECT_EQ(memgraph::tests::ImageDurableFiles(kStorageDirectory), files) << "setting a branch aside changes no file";
}

std::string CutTrace(uint64_t cut, const TxnSpan &txn) {
  return "cut " + std::to_string(cut) + " (txn bytes [" + std::to_string(txn.begin) + ", " + std::to_string(txn.end) +
         "))";
}

uint64_t MiddleOfFirstRecord(const TxnSpan &txn) {
  const auto &first = txn.deltas.front();
  return first.begin + (first.end - first.begin) / 2;
}
}  // namespace

class VersioningCrashRecoveryTest : public RecoveryTest {
 protected:
  void SetUp() override {
    RecoveryTest::SetUp();
    auto pattern = (fs::temp_directory_path() / "versioning_crash_recovery_image_XXXXXX").string();
    ASSERT_NE(::mkdtemp(pattern.data()), nullptr);
    image_directory = pattern;
    image_ledger.reset();
  }

  void TearDown() override {
    RecoveryTest::TearDown();
    fs::remove_all(image_directory);
  }
};

// A crash image has no summary, so ScanWalDeltas counts a transaction only once its end marker passes the CRC check.
// The tear is main's rule; these cuts (start, inside a record, before the last byte) pin that replay applies the
// prefix.
TEST_F(VersioningCrashRecoveryTest, BranchWalTornInTheLastTransactionRecoversThePreviousOne) {
  Scenario s;
  ASSERT_NO_FATAL_FAILURE(BuildScenario(LastTxn::kMixed, s));
  ASSERT_NO_FATAL_FAILURE(SaveImage());

  const auto wal = NewestWalFile(BranchWalDir(s.id));
  ASSERT_FALSE(wal.empty());
  const auto txns = ReadWalSpans(wal);
  ASSERT_EQ(txns.size(), 2u) << "every committed branch transaction is one WAL transaction";
  const auto &last = txns.back();

  for (const auto cut : {last.begin, MiddleOfFirstRecord(last), last.end - 1}) {
    SCOPED_TRACE(CutTrace(cut, last));
    ASSERT_NO_FATAL_FAILURE(RestoreImage());
    ASSERT_NO_FATAL_FAILURE(CrashAt(wal, cut));
    ASSERT_NO_FATAL_FAILURE(ExpectRecovers(s.before_last, s.base));
  }

  // Control: the untorn crash image keeps the last transaction, so the cuts above lose it to the tear alone.
  SCOPED_TRACE("control: nothing torn");
  ASSERT_NO_FATAL_FAILURE(RestoreImage());
  ASSERT_NO_FATAL_FAILURE(CrashAt(wal, last.end));
  ASSERT_NO_FATAL_FAILURE(ExpectRecovers(s.full, s.base));
}

// The next run writes a new file, so the torn one becomes a middle file whose prefix replays, without a sequence gap.
TEST_F(VersioningCrashRecoveryTest, LaterWritesAfterATornTransactionSurviveRestarts) {
  Scenario s;
  ASSERT_NO_FATAL_FAILURE(BuildScenario(LastTxn::kMixed, s));
  ASSERT_NO_FATAL_FAILURE(SaveImage());
  const auto wal = NewestWalFile(BranchWalDir(s.id));
  const auto txns = ReadWalSpans(wal);
  ASSERT_EQ(txns.size(), 2u);
  ASSERT_NO_FATAL_FAILURE(RestoreImage());
  ASSERT_NO_FATAL_FAILURE(CrashAt(wal, MiddleOfFirstRecord(txns.back())));

  ASSERT_NO_FATAL_FAILURE(ExpectRecovers(s.before_last, s.base));
  EXPECT_EQ(WalFilesIn(BranchWalDir(s.id)).size(), 1u) << "a restart without writes must not add a branch WAL file";

  State after_write;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    auto ctx = Checkout(db, "b");
    ASSERT_NE(ctx, nullptr);
    Env env{db, ctx, s.base};
    env.Txn([&](mv::BranchContext &c) {
      auto v3 = env.BaseVertex(s.base.v3);
      ASSERT_TRUE(c.SetProperty(v3, env.Prop("p"), ms::PropertyValue(100)).has_value());
      auto nv = c.CreateVertex();
      ASSERT_TRUE(*c.AddLabel(nv, env.Label("N")));
    });
    after_write = StateOf(db, ctx, s.base);
    ASSERT_NE(after_write.branch, s.before_last.branch);
  }
  EXPECT_EQ(WalFilesIn(BranchWalDir(s.id)).size(), 2u) << "the new run writes a new file beside the torn one";
  ASSERT_NO_FATAL_FAILURE(ExpectRecovers(after_write, s.base));
}

// Main torn in the transaction the branch forked after: the branch is set aside, not replayed onto another base.
TEST_F(VersioningCrashRecoveryTest, MainTornAtTheTransactionABranchForkedOnSetsTheBranchAside) {
  Base base{};
  State live;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    base = CreateBase(db);
    ms::Gid late;
    {
      auto acc = db.Access(ms::WRITE);
      auto created = acc->CreateVertex();
      late = created.Gid();
      ASSERT_TRUE(created.AddLabel(db.storage()->NameToLabel("L")).has_value());
      ASSERT_TRUE(created.SetProperty(db.storage()->NameToProperty("p"), ms::PropertyValue(5)).has_value());
      Commit(*acc);
    }
    ASSERT_TRUE(db.version_store()->CreateBranch("b").has_value());
    auto ctx = Checkout(db, "b");
    ASSERT_NE(ctx, nullptr);
    Env env{db, ctx, base};
    env.Txn([&](mv::BranchContext &c) {
      auto base_vertex = env.BaseVertex(late);
      ASSERT_TRUE(c.SetProperty(base_vertex, env.Prop("p"), ms::PropertyValue(9)).has_value());
    });
    live = StateOf(db, ctx, base);
  }
  ASSERT_NO_FATAL_FAILURE(SaveImage());

  // Control: with main intact the branch recovers exactly as it was.
  ASSERT_NO_FATAL_FAILURE(ExpectRecovers(live, base));

  const auto wal = NewestWalFile(MainWalDir());
  const auto txns = ReadWalSpans(wal);
  ASSERT_GE(txns.size(), 2u);
  const auto &last = txns.back();
  SCOPED_TRACE(CutTrace(last.end - 1, last));
  ASSERT_NO_FATAL_FAILURE(RestoreImage());
  ASSERT_NO_FATAL_FAILURE(CrashAt(wal, last.end - 1));
  ASSERT_NO_FATAL_FAILURE(ExpectUnavailable("b", "recovered only up to"));
}

// The only branch WAL file, torn in its only transaction, is skipped in place and the branch recovers empty. Skipping
// an unreadable newest or only WAL file is main's GetWalFiles behaviour (BL-0277), not a branch design choice.
TEST_F(VersioningCrashRecoveryTest, TornOnlyBranchWalFileRecoversEmptyAtTheFork) {
  Scenario s;
  State before;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    s.base = CreateBase(db);
    auto info = db.version_store()->CreateBranch("b");
    ASSERT_TRUE(info.has_value());
    s.id = info->id;
    auto ctx = Checkout(db, "b");
    ASSERT_NE(ctx, nullptr);
    Env env{db, ctx, s.base};
    before = StateOf(db, ctx, s.base);
    RunLast(LastTxn::kBaseRecords, env);
    ASSERT_NE(StateOf(db, ctx, s.base).branch, before.branch);
  }
  ASSERT_NO_FATAL_FAILURE(SaveImage());
  const auto wal = NewestWalFile(BranchWalDir(s.id));
  const auto txns = ReadWalSpans(wal);
  ASSERT_EQ(txns.size(), 1u);

  ASSERT_NO_FATAL_FAILURE(RestoreImage());
  fs::path crashed;
  ASSERT_NO_FATAL_FAILURE(CrashAt(wal, txns.back().end - 1, &crashed));
  ASSERT_NO_FATAL_FAILURE(ExpectRecovers(before, s.base));
  EXPECT_TRUE(fs::exists(crashed)) << "the torn file stays in place";
}

// Each transaction's label of over 1 KiB fills a 1 KiB WAL file, so the run writes files 0, 1 and 2.
struct ChainScenario {
  uint64_t id{0};
  std::vector<fs::path> wals;  // oldest first
};

ms::Config SmallWalConfig(bool recover_on_startup) {
  auto config = MakeConfig(recover_on_startup);
  config.durability.wal_file_size_kibibytes = 1;
  return config;
}

std::string BigLabel(char c) { return std::string(1100, c); }

void BuildChainScenario(ChainScenario &out) {
  TestDatabase db{SmallWalConfig(/*recover_on_startup=*/false)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  const auto base = CreateBase(db);
  auto info = db.version_store()->CreateBranch("b");
  ASSERT_TRUE(info.has_value());
  out.id = info->id;
  auto ctx = Checkout(db, "b");
  ASSERT_NE(ctx, nullptr);
  Env env{db, ctx, base};
  const ms::Gid targets[3] = {base.v1, base.v2, base.v3};
  for (int i = 0; i < 3; ++i) {
    env.Txn([&](mv::BranchContext &c) {
      auto v = env.BaseVertex(targets[i]);
      ASSERT_TRUE(*c.AddLabel(v, env.Label(BigLabel(static_cast<char>('a' + i)))));
    });
  }
}

void ListChain(ChainScenario &s) {
  constexpr size_t count = 3;
  s.wals = WalFilesIn(BranchWalDir(s.id));
  std::ranges::sort(s.wals, {}, [](const fs::path &f) { return dur::ReadWalHeader(f).seq_num; });
  ASSERT_EQ(s.wals.size(), count) << "the transactions must land in one file each";
  for (uint64_t seq = 0; seq < count; ++seq) ASSERT_EQ(dur::ReadWalHeader(s.wals[seq]).seq_num, seq);
}

// A missing middle file is a sequence gap, which main refuses to start on.
TEST_F(VersioningCrashRecoveryTest, AGapInTheBranchWalChainSetsTheBranchAside) {
  ChainScenario s;
  ASSERT_NO_FATAL_FAILURE(BuildChainScenario(s));
  ASSERT_NO_FATAL_FAILURE(ListChain(s));
  fs::remove(s.wals[1]);
  ASSERT_NO_FATAL_FAILURE(ExpectUnavailable("b", "missing a WAL file"));
}

TEST_F(VersioningCrashRecoveryTest, AMissingBranchWalDirectorySetsTheBranchAsideUntilItIsRepaired) {
  uint64_t a_id = 0;
  Base base{};
  State a_before;
  State b_before;
  std::string main_before;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    base = CreateBase(db);
    auto a_info = db.version_store()->CreateBranch("a");
    ASSERT_TRUE(a_info.has_value());
    a_id = a_info->id;
    ASSERT_TRUE(db.version_store()->CreateBranch("b").has_value());
    auto a = Checkout(db, "a");
    auto b = Checkout(db, "b");
    ASSERT_NE(a, nullptr);
    ASSERT_NE(b, nullptr);
    Env ae{db, a, base};
    Env be{db, b, base};
    ae.Txn([&](mv::BranchContext &c) {
      auto v1 = ae.BaseVertex(base.v1);
      ASSERT_TRUE(c.SetProperty(v1, ae.Prop("p"), ms::PropertyValue(7)).has_value());
    });
    be.Txn([&](mv::BranchContext &c) {
      auto v2 = be.BaseVertex(base.v2);
      ASSERT_TRUE(c.SetProperty(v2, be.Prop("p"), ms::PropertyValue(8)).has_value());
      auto nv = c.CreateVertex();
      ASSERT_TRUE(*c.AddLabel(nv, be.Label("N")));
    });
    a_before = StateOf(db, a, base);
    b_before = StateOf(db, b, base);
    main_before = DumpMain(db);
  }
  ASSERT_NO_FATAL_FAILURE(SaveImage());

  const auto wal_dir = BranchWalDir(a_id);
  ASSERT_TRUE(fs::is_directory(wal_dir));
  fs::remove_all(wal_dir);
  ASSERT_NO_FATAL_FAILURE(ExpectUnavailable("a", "is missing"));

  CopyTree(image_directory / fs::relative(wal_dir, kStorageDirectory), wal_dir);
  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  EXPECT_EQ(DumpMain(db), main_before);
  EXPECT_EQ(UnavailableReason(db, "a"), std::nullopt);
  auto a = Checkout(db, "a");
  ASSERT_NE(a, nullptr);
  EXPECT_EQ(StateOf(db, a, base), a_before);
  auto b = Checkout(db, "b");
  ASSERT_NE(b, nullptr);
  EXPECT_EQ(StateOf(db, b, base), b_before);
}
