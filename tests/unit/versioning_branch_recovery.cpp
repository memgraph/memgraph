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

// A branch comes back after a restart by replaying its branch-storage WAL: a record on a base object is written again
// through the BranchContext write resolver, a native one is the branch storage's stock operation. Each case runs a
// workload, restarts, replays, and compares what a session reads and the branch's bookkeeping.
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <expected>
#include <filesystem>
#include <fstream>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <shared_mutex>
#include <sstream>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "dbms/database.hpp"
#include "kvstore/kvstore.hpp"
#include "memory/db_arena.hpp"
#include "storage/v2/durability/serialization.hpp"
#include "storage/v2/durability/version.hpp"
#include "storage/v2/durability/wal.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/view.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "utils/scheduler.hpp"
#include "utils/uuid.hpp"
#include "versioning/branch_engine.hpp"
#include "versioning/branch_recovery.hpp"
#include "versioning/version_store.hpp"
#include "versioning_delete_base.hpp"
#include "versioning_recovery_support.hpp"

import memgraph.storage.property_value;

namespace ms = memgraph::storage;
namespace mv = memgraph::versioning;

namespace {
using ::testing::ElementsAre;
using ::testing::HasSubstr;
using ::testing::Not;
using ::testing::UnorderedElementsAre;
using namespace memgraph::tests::versioning_recovery;  // NOLINT(google-build-using-namespace)

// The branch's WAL replayed into a core built from its recorded fork, whose gid floors are moved by `floor_shift` to
// feed the replay a misread log. The core startup recovery built is set aside and the branch ends with none.
std::expected<void, std::string> Replay(memgraph::dbms::Database &db, std::string_view name, int64_t floor_shift) {
  auto branch = db.version_store()->Checkout(name);
  if (!branch) return std::unexpected(branch.error());
  (*branch)->AttachCore(nullptr);
  auto core = BuildCore(db, **branch, floor_shift);
  if (!core) return std::unexpected(core.error());
  (*branch)->AttachCore(std::move(*core));
  auto replayed = mv::ReplayBranchWal(*branch, BranchWalDir((*branch)->info().id));
  (*branch)->AttachCore(nullptr);
  return replayed;
}

class VersioningBranchRecoveryTest : public RecoveryTest {};

std::string Joined(const std::set<std::string> &names) {
  std::string joined;
  for (const auto &name : names) joined += name + ",";
  return joined;
}
}  // namespace

// Removing, overwriting and re-setting a base property, over one and several transactions; v2 lacks "a" in the base.
TEST_F(VersioningBranchRecoveryTest, BasePropertyWritesReplay) {
  auto const r = RunRoundTrip([](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto v1 = e.BaseVertex(e.base.v1);
      ASSERT_TRUE(c.SetProperty(v1, e.Prop("p"), ms::PropertyValue()).has_value());
      ASSERT_TRUE(c.SetProperty(v1, e.Prop("q"), ms::PropertyValue()).has_value());
      ASSERT_TRUE(c.SetProperty(v1, e.Prop("q"), ms::PropertyValue(7)).has_value());
      auto v2 = e.BaseVertex(e.base.v2);
      ASSERT_TRUE(c.SetProperty(v2, e.Prop("a"), ms::PropertyValue(1)).has_value());
      ASSERT_TRUE(c.SetProperty(v2, e.Prop("a"), ms::PropertyValue()).has_value());
    });
    e.Txn([&](mv::BranchContext &c) {
      auto v1 = e.BaseVertex(e.base.v1);
      ASSERT_TRUE(c.SetProperty(v1, e.Prop("p"), ms::PropertyValue(9)).has_value());
      ASSERT_TRUE(c.SetProperty(v1, e.Prop("q"), ms::PropertyValue(6)).has_value());
      ASSERT_TRUE(c.SetProperty(v1, e.Prop("q"), ms::PropertyValue()).has_value());
    });
  });
  EXPECT_EQ(r.replayed.At(r.base.v1).props.at("p"), "9");
  EXPECT_EQ(r.replayed.At(r.base.v1).props.count("q"), 0u);
  EXPECT_TRUE(r.replayed.At(r.base.v2).props.empty());
}

// Removing, re-adding and adding labels of a base vertex, over one and several transactions.
TEST_F(VersioningBranchRecoveryTest, BaseLabelWritesReplay) {
  auto const r = RunRoundTrip([](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto v1 = e.BaseVertex(e.base.v1);
      ASSERT_TRUE(*c.RemoveLabel(v1, e.Label("L")));
      ASSERT_TRUE(*c.AddLabel(v1, e.Label("L")));
      ASSERT_TRUE(*c.RemoveLabel(v1, e.Label("M")));
      ASSERT_TRUE(*c.AddLabel(v1, e.Label("NewL")));
      ASSERT_TRUE(*c.RemoveLabel(v1, e.Label("NewL")));
    });
    e.Txn([&](mv::BranchContext &c) {
      auto v1 = e.BaseVertex(e.base.v1);
      ASSERT_TRUE(*c.AddLabel(v1, e.Label("M")));
      ASSERT_TRUE(*c.AddLabel(v1, e.Label("X")));
    });
  });
  EXPECT_EQ(Joined(r.replayed.At(r.base.v1).labels), "L,M,X,");
}

namespace {
struct DeleteCase {
  std::string_view name;
  Options options;
  std::function<void(Env &)> workload;
  std::function<void(const RoundTrip &)> check;
};

std::string EdgeOverlayLine(const RoundTrip &r) {
  return "filter e" + std::to_string(r.base.e1.AsUint()) + " overlay=1";
}

void DeleteE1(Env &e) {
  e.Txn([&](mv::BranchContext &c) { ASSERT_TRUE(*DeleteBaseEdgeOn(c, e.BaseEdge(e.base.e1, e.base.v1))); });
}

void ExpectE1Deleted(const RoundTrip &r) {
  EXPECT_TRUE(r.replayed.At(r.base.v1).out.empty());
  EXPECT_THAT(r.replayed.bookkeeping, HasSubstr(EdgeOverlayLine(r)));
}
}  // namespace

TEST_F(VersioningBranchRecoveryTest, BaseDeletesReplay) {
  const std::vector<DeleteCase> cases{
      {"a base edge", {}, DeleteE1, ExpectE1Deleted},
      {"a base edge, no edge properties", {.properties_on_edges = false}, DeleteE1, ExpectE1Deleted},
      {"a base edge, then its endpoint, after a write",
       {},
       [](Env &e) {
         e.Txn([&](mv::BranchContext &c) {
           auto v1 = e.BaseVertex(e.base.v1);
           ASSERT_TRUE(c.SetProperty(v1, e.Prop("p"), ms::PropertyValue(3)).has_value());
           ASSERT_TRUE(*DeleteBaseEdgeOn(c, e.BaseEdge(e.base.e1, e.base.v1)));
           ASSERT_TRUE(*DeleteBaseVertexOn(c, e.base.v1, true));
         });
       },
       [](const RoundTrip &r) {
         EXPECT_EQ(r.replayed.Find(r.base.v1), nullptr);
         EXPECT_THAT(r.replayed.bookkeeping, HasSubstr(EdgeOverlayLine(r)))
             << "the edge's own overlay must exist, not only the vertex's";
       }},
      {"a base vertex with its edges",
       {},
       [](Env &e) { e.Txn([&](mv::BranchContext &c) { ASSERT_TRUE(*DeleteBaseVertexOn(c, e.base.v1, true)); }); },
       [](const RoundTrip &r) {
         EXPECT_EQ(r.replayed.Find(r.base.v1), nullptr);
         EXPECT_TRUE(r.replayed.At(r.base.v3).out.empty()) << "e2 is deleted with its endpoint";
       }},
      // Native edges to a native and to a base vertex, one made and deleted in its transaction, the others in the next.
      {"a base vertex with native edges",
       {},
       [](Env &e) {
         ms::Gid to_native, to_base;
         e.Txn([&](mv::BranchContext &c) {
           auto a = e.Overlay(e.base.v2);
           auto b = e.Overlay(e.base.v3);
           auto native = c.CreateVertex();
           auto first = c.CreateEdge(&a, &native, e.EdgeType("N"));
           auto second = c.CreateEdge(&b, &a, e.EdgeType("N"));
           auto transient = c.CreateEdge(&a, &native, e.EdgeType("N"));
           ASSERT_TRUE(first.has_value() && second.has_value() && transient.has_value());
           ASSERT_TRUE(c.DeleteEdge(&*transient).has_value());
           to_native = first->Gid();
           to_base = second->Gid();
         });
         e.Txn([&](mv::BranchContext &c) {
           auto first = c.FindCreatedEdge(to_native, e.base.v2, ms::View::NEW);
           auto second = c.FindCreatedEdge(to_base, e.base.v3, ms::View::NEW);
           ASSERT_TRUE(first.has_value() && second.has_value());
           ASSERT_TRUE(c.DeleteEdge(&*first).has_value());
           ASSERT_TRUE(c.DeleteEdge(&*second).has_value());
           ASSERT_TRUE(*DeleteBaseVertexOn(c, e.base.v2, true));
         });
       },
       [](const RoundTrip &r) {
         EXPECT_EQ(r.replayed.Find(r.base.v2), nullptr);
         ASSERT_EQ(r.replayed.At(r.base.v3).out.size(), 1u);
         EXPECT_EQ(r.replayed.At(r.base.v3).out[0].gid, r.base.e2.AsUint());
       }},
      {"a base self-loop",
       {},
       [](Env &e) {
         e.Txn([&](mv::BranchContext &c) {
           auto loop = e.BaseEdge(e.base.e3, e.base.v4);
           ASSERT_TRUE(c.SetProperty(loop, e.Prop("w"), ms::PropertyValue(8)).has_value());
           ASSERT_TRUE(*DeleteBaseEdgeOn(c, loop));
         });
       },
       [](const RoundTrip &r) { EXPECT_TRUE(r.replayed.At(r.base.v4).out.empty()); }},
      {"a base vertex with a self-loop",
       {},
       [](Env &e) { e.Txn([&](mv::BranchContext &c) { ASSERT_TRUE(*DeleteBaseVertexOn(c, e.base.v4, true)); }); },
       [](const RoundTrip &r) { EXPECT_EQ(r.replayed.Find(r.base.v4), nullptr); }},
  };
  for (const auto &[name, options, workload, check] : cases) {
    SCOPED_TRACE(name);
    ResetStorage();
    check(RunRoundTrip(workload, options));
  }
}

TEST_F(VersioningBranchRecoveryTest, BaseEdgePropertyWritesReplay) {
  auto const r = RunRoundTrip([](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto e1 = e.BaseEdge(e.base.e1, e.base.v1);
      ASSERT_TRUE(c.SetProperty(e1, e.Prop("w"), ms::PropertyValue(5)).has_value());
      auto e2 = e.BaseEdge(e.base.e2, e.base.v3);
      ASSERT_TRUE(c.SetProperty(e2, e.Prop("a"), ms::PropertyValue(3)).has_value());
      auto e3 = e.BaseEdge(e.base.e3, e.base.v4);
      ASSERT_TRUE(c.SetProperty(e3, e.Prop("w"), ms::PropertyValue()).has_value());
    });
    e.Txn([&](mv::BranchContext &c) {
      auto e2 = e.BaseEdge(e.base.e2, e.base.v3);
      ASSERT_TRUE(c.SetProperty(e2, e.Prop("w"), ms::PropertyValue()).has_value());
    });
  });
  const auto &e1 = r.replayed.At(r.base.v1).out.at(0);
  EXPECT_EQ(e1.props.at("w"), "5");
  const auto &e2 = r.replayed.At(r.base.v3).out.at(0);
  EXPECT_EQ(e2.props.count("w"), 0u);
  EXPECT_EQ(e2.props.at("a"), "3");
  EXPECT_EQ(r.replayed.At(r.base.v4).out.at(0).props.count("w"), 0u);
}

// A branch build mirrors main's enums with a commit that stays out of the WAL; one in it would make the replay refuse.
TEST_F(VersioningBranchRecoveryTest, AnEnumInMainDoesNotBreakTheReplay) {
  auto const r = RunRoundTrip(
      [](Env &e) {
        e.Txn([&](mv::BranchContext &c) {
          auto v1 = e.BaseVertex(e.base.v1);
          ASSERT_TRUE(c.SetProperty(v1, e.Prop("p"), ms::PropertyValue(2)).has_value());
        });
      },
      {.main_enum = true});
  EXPECT_EQ(r.replayed.At(r.base.v1).props.at("p"), "2");
}

// ---- Native objects

namespace {
struct NativeWorkload {
  ms::Gid n1;
  ms::Gid n2;
};

// Every native record kind across two transactions, with base-object writes around them.
NativeWorkload RunNativeWorkload(Env &e) {
  NativeWorkload out{};
  ms::Gid n3;
  ms::Gid n1_to_n2;
  ms::Gid between_overlays;

  e.Txn([&](mv::BranchContext &c) {
    auto n1 = c.CreateVertex();
    auto n2 = c.CreateVertex();
    n3 = c.CreateVertex().Gid();
    out = {n1.Gid(), n2.Gid()};
    ASSERT_TRUE(*c.AddLabel(n1, e.Label("N")));
    ASSERT_TRUE(*c.AddLabel(n1, e.Label("X")));
    ASSERT_TRUE(c.SetProperty(n1, e.Prop("a"), ms::PropertyValue(1)).has_value());

    auto s4 = e.Overlay(e.base.v4);
    auto s3 = e.Overlay(e.base.v3);
    auto native = c.CreateEdge(&n1, &n2, e.EdgeType("T"));
    ASSERT_TRUE(native.has_value());
    n1_to_n2 = native->Gid();
    auto from_overlay = c.CreateEdge(&s4, &n1, e.EdgeType("T"));
    ASSERT_TRUE(from_overlay.has_value());
    ASSERT_TRUE(c.SetProperty(*from_overlay, e.Prop("w"), ms::PropertyValue(33)).has_value());
    ASSERT_TRUE(c.CreateEdge(&n2, &s3, e.EdgeType("T")).has_value());
    auto overlays = c.CreateEdge(&s4, &s3, e.EdgeType("T"));
    ASSERT_TRUE(overlays.has_value());
    between_overlays = overlays->Gid();
  });

  e.Txn([&](mv::BranchContext &c) {
    auto edge = c.FindCreatedEdge(n1_to_n2, ms::View::NEW);
    ASSERT_TRUE(edge.has_value());
    ASSERT_TRUE(c.SetProperty(*edge, e.Prop("w"), ms::PropertyValue(7)).has_value());
    auto n1 = c.FindVertex(out.n1, ms::View::NEW);
    ASSERT_TRUE(n1.has_value());
    ASSERT_TRUE(*c.RemoveLabel(*n1, e.Label("X")));
    auto overlays = c.FindCreatedEdge(between_overlays, e.base.v4, ms::View::NEW);
    ASSERT_TRUE(overlays.has_value());
    ASSERT_TRUE(c.DeleteEdge(&*overlays).has_value());
    auto vertex = c.FindVertex(n3, ms::View::NEW);
    ASSERT_TRUE(vertex.has_value());
    ASSERT_TRUE(c.DeleteVertex(&*vertex).has_value());

    auto v1 = e.BaseVertex(e.base.v1);
    ASSERT_TRUE(c.SetProperty(v1, e.Prop("p"), ms::PropertyValue(9)).has_value());
    ASSERT_TRUE(*c.RemoveLabel(v1, e.Label("L")));
  });
  return out;
}

// Changes a replayed native vertex without allocating a gid, and a base vertex.
void WriteAfterRestart(Env &e, ms::Gid native, int64_t value) {
  e.Txn([&](mv::BranchContext &c) {
    auto vertex = c.FindVertex(native, ms::View::NEW);
    ASSERT_TRUE(vertex.has_value());
    ASSERT_TRUE(c.SetProperty(*vertex, e.Prop("a"), ms::PropertyValue(value)).has_value());
    auto v2 = e.BaseVertex(e.base.v2);
    ASSERT_TRUE(c.SetProperty(v2, e.Prop("q"), ms::PropertyValue(value)).has_value());
  });
}

mv::ObjectCounts BranchCounts(const mv::Branch &branch) { return branch.core()->ApproximateCounts(); }
}  // namespace

// Main's counts at the fork come from the ledger and the branch's changes from the replay: main's write after the fork
// does not count, the deleted base vertex keeps its two base edges deleted, the native objects are the branch
// storage's.
TEST_F(VersioningBranchRecoveryTest, BranchCountsSurviveARestart) {
  // 4 + 2 native vertices; 3 + 1 native - 2 deleted edges.
  constexpr mv::ObjectCounts kForkCounts{.vertices = 4, .edges = 3};
  constexpr mv::ObjectCounts kBranchCounts{.vertices = 6, .edges = 2};
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    const auto base = CreateBase(db);
    ASSERT_TRUE(db.version_store()->CreateBranch("b").has_value());
    ASSERT_TRUE(NewMainVertex(db).has_value());
    auto ctx = Checkout(db, "b");
    ASSERT_NE(ctx, nullptr);
    EXPECT_EQ(BranchCounts(*ctx), kForkCounts);
    Env env{db, ctx, base};
    env.Txn([&](mv::BranchContext &c) {
      auto n1 = c.CreateVertex();
      auto n2 = c.CreateVertex();
      ASSERT_TRUE(c.CreateEdge(&n1, &n2, env.EdgeType("T")).has_value());
      ASSERT_TRUE(*DeleteBaseVertexOn(c, base.v1, true));
    });
    EXPECT_EQ(BranchCounts(*ctx), kBranchCounts);
  }

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  EXPECT_EQ(db.version_store()->Get("b")->info.fork.counts, kForkCounts);
  bool built = false;
  auto ctx = Checkout(db, "b", &built);
  ASSERT_NE(ctx, nullptr);
  EXPECT_FALSE(built);
  EXPECT_EQ(BranchCounts(*ctx), kBranchCounts);
}

TEST_F(VersioningBranchRecoveryTest, WritesAcrossTwoRestartsReplayTheWholeChain) {
  Base base{};
  NativeWorkload workload{};
  uint64_t id = 0;
  Captured after_first;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    base = CreateBase(db);
    auto info = db.version_store()->CreateBranch("b");
    ASSERT_TRUE(info.has_value());
    id = info->id;
    auto ctx = Checkout(db, "b");
    ASSERT_NE(ctx, nullptr);
    // Timestamps the branch storage hands out without a WAL record: after the restart its clock must still move past
    // the logged commits, or the next run's file sorts before this one.
    for (int i = 0; i < 50; ++i) ctx->core()->branch_storage().Access(ms::READ)->Abort();
    Env env{db, ctx, base};
    workload = RunNativeWorkload(env);
    after_first = Capture(db, ctx, base);
  }
  const auto first_run_files = WalFiles(id).size();
  ASSERT_GE(first_run_files, 1u);

  Captured after_second;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    bool built = false;
    auto ctx = Checkout(db, "b", &built);
    ASSERT_NE(ctx, nullptr);
    EXPECT_FALSE(built);
    const auto replayed = Capture(db, ctx, base);
    EXPECT_EQ(replayed.Render(), after_first.Render());
    EXPECT_EQ(replayed.vertices.size(), 6u) << "4 base vertices, 3 native, one of them deleted";
    EXPECT_EQ(Joined(replayed.At(workload.n1).labels), "N,");
    EXPECT_EQ(Joined(replayed.At(base.v1).labels), "M,");
    EXPECT_EQ(replayed.At(base.v1).props.at("p"), "9");

    Env env{db, ctx, base};
    WriteAfterRestart(env, workload.n2, 5);
    after_second = Capture(db, ctx, base);
    ASSERT_NE(after_second.Render(), after_first.Render());
  }
  EXPECT_GT(WalFiles(id).size(), first_run_files) << "the second run continues the WAL in a new file";

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  auto ctx = Checkout(db, "b");
  ASSERT_NE(ctx, nullptr);
  EXPECT_EQ(Capture(db, ctx, base).Render(), after_second.Render());
}

TEST_F(VersioningBranchRecoveryTest, TwoBranchesRecoverIndependently) {
  Base base{};
  Captured b_before;
  Captured c_before;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    base = CreateBase(db);
    ASSERT_TRUE(db.version_store()->CreateBranch("b").has_value());
    ASSERT_TRUE(db.version_store()->CreateBranch("c").has_value());
    auto b = Checkout(db, "b");
    auto c = Checkout(db, "c");
    ASSERT_NE(b, nullptr);
    ASSERT_NE(c, nullptr);
    Env env_b{db, b, base};
    Env env_c{db, c, base};
    RunNativeWorkload(env_b);
    env_c.Txn([&](mv::BranchContext &ctx) {
      auto native = ctx.CreateVertex();
      ASSERT_TRUE(ctx.SetProperty(native, env_c.Prop("p"), ms::PropertyValue(100)).has_value());
      auto overlay = env_c.Overlay(base.v2);
      ASSERT_TRUE(ctx.CreateEdge(&overlay, &native, env_c.EdgeType("T")).has_value());
      auto v1 = env_c.BaseVertex(base.v1);
      ASSERT_TRUE(ctx.SetProperty(v1, env_c.Prop("p"), ms::PropertyValue(2)).has_value());
    });
    b_before = Capture(db, b, base);
    c_before = Capture(db, c, base);
  }
  ASSERT_NE(b_before.Render(), c_before.Render());

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  ASSERT_EQ(db.version_store()->List().size(), 2u);
  auto b = Checkout(db, "b");
  auto c = Checkout(db, "c");
  ASSERT_NE(b, nullptr);
  ASSERT_NE(c, nullptr);
  EXPECT_EQ(Capture(db, b, base).Render(), b_before.Render());
  EXPECT_EQ(Capture(db, c, base).Render(), c_before.Render());
}

// With auto index creation on, a branch write using a new label or edge type must not make the branch storage create an
// index of its own: that index is a metadata delta in the branch WAL, which the replay refuses.
TEST_F(VersioningBranchRecoveryTest, BranchWritesWithAutoIndexCreationOnReplayAfterARestart) {
  const auto r = RunRoundTrip(
      [](Env &e) {
        Mem(e.db)->GetAsyncIndexer().CompleteRemaining();
        e.Txn([&](mv::BranchContext &c) {
          auto from = c.CreateVertex();
          auto to = c.CreateVertex();
          ASSERT_TRUE(*c.AddLabel(from, e.Label("Fresh")));
          ASSERT_TRUE(c.CreateEdge(&from, &to, e.EdgeType("FRESH_T")).has_value());
          auto v1 = e.BaseVertex(e.base.v1);
          ASSERT_TRUE(*c.AddLabel(v1, e.Label("FreshFork")));
        });
        e.branch->core()->branch_storage().GetAsyncIndexer().CompleteRemaining();
      },
      {.auto_index = true});
  EXPECT_TRUE(r.replayed.At(r.base.v1).labels.contains("FreshFork"));
}

// A build with a branch id owns that directory's files: nothing may move them aside into main's backup directory.
TEST_F(VersioningBranchRecoveryTest, ABuildOverAnExistingBranchDirectoryKeepsItsFiles) {
  TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  CreateBase(db);
  const auto info = db.version_store()->CreateBranch("b");
  ASSERT_TRUE(info.has_value());
  const auto stray = BranchWalDir(info->id) / "stray";
  std::filesystem::create_directories(stray.parent_path());
  std::ofstream{stray} << "kept";

  auto guard = ms::AcquireGuardOrThrow(Mem(db), ms::StorageAccessType::READ, std::nullopt);
  auto built =
      mv::BranchCore::Build(*Mem(db), info->fork, db.version_store()->Get("b")->fork_ts, info->id, ms::LentHold{guard});
  ASSERT_TRUE(built.has_value());
  EXPECT_TRUE(std::filesystem::exists(stray));
  EXPECT_FALSE(std::filesystem::exists(kStorageDirectory / "branches" / std::to_string(info->id) / ".backup"));
}

// ---- Refusals

TEST_F(VersioningBranchRecoveryTest, AMissingWalFileFailsTheReplayAndKeepsTheOtherFiles) {
  uint64_t id = 0;
  Base base{};
  NativeWorkload workload{};
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    base = CreateBase(db);
    auto info = db.version_store()->CreateBranch("b");
    ASSERT_TRUE(info.has_value());
    id = info->id;
    auto ctx = Checkout(db, "b");
    ASSERT_NE(ctx, nullptr);
    Env env{db, ctx, base};
    workload = RunNativeWorkload(env);
  }
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    auto ctx = Checkout(db, "b");
    ASSERT_NE(ctx, nullptr);
    Env env{db, ctx, base};
    WriteAfterRestart(env, workload.n1, 2);
  }

  auto files = WalFiles(id);
  ASSERT_EQ(files.size(), 2u);
  const auto first = std::ranges::find_if(
      files, [](const auto &path) { return memgraph::storage::durability::ReadWalInfo(path).seq_num == 0; });
  ASSERT_NE(first, files.end());
  std::filesystem::remove(*first);
  files.erase(first);

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  const auto reason = UnavailableReason(db, "b");
  ASSERT_TRUE(reason.has_value());
  EXPECT_THAT(*reason, HasSubstr("missing prefix WAL files"));
  EXPECT_THAT(*reason, HasSubstr(files.front().string()));
  EXPECT_THAT(*reason, Not(HasSubstr("!")));
  EXPECT_EQ(WalFiles(id), files) << "a failed replay leaves the branch's files as they are";
}

namespace {
// Runs `workload` on a fresh durable branch "b" and closes the database, leaving the branch's WAL behind.
void WriteBranch(const std::function<void(Env &)> &workload, Options options = {}) {
  TestDatabase db{MakeConfig(/*recover_on_startup=*/false, options)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  const auto base = CreateBase(db, options.properties_on_edges);
  if (options.key_indices) {
    {
      // v2 gets the label and a q, so the key (L, p, q) has a part there for a write to p to keep.
      auto acc = db.Access(ms::WRITE);
      auto v2 = acc->FindVertex(base.v2, ms::View::OLD);
      ASSERT_TRUE(v2.has_value());
      ASSERT_TRUE(v2->AddLabel(db.storage()->NameToLabel("L")).has_value());
      ASSERT_TRUE(v2->SetProperty(db.storage()->NameToProperty("q"), ms::PropertyValue(5)).has_value());
      Commit(*acc);
    }
    auto const label = db.storage()->NameToLabel("L");
    auto const p = db.storage()->NameToProperty("p");
    auto const q = db.storage()->NameToProperty("q");
    for (auto const &properties : {std::vector<ms::PropertyPath>{ms::PropertyPath{p}},
                                   std::vector<ms::PropertyPath>{ms::PropertyPath{p}, ms::PropertyPath{q}}}) {
      auto acc = db.storage()->UniqueAccess();
      ASSERT_TRUE(acc->CreateIndex(label, properties).has_value());
      Commit(*acc);
    }
  }
  ASSERT_TRUE(db.version_store()->CreateBranch("b").has_value());
  auto ctx = Checkout(db, "b");
  ASSERT_NE(ctx, nullptr);
  Env env{db, ctx, base};
  workload(env);
}

// Overwrites the byte at `offset` of `file` and returns what was there.
char OverwriteByte(const std::filesystem::path &file, uint64_t offset, char value) {
  std::fstream stream{file, std::ios::in | std::ios::out | std::ios::binary};
  char old{};
  stream.seekg(static_cast<std::streamoff>(offset));
  stream.get(old);
  stream.seekp(static_cast<std::streamoff>(offset));
  stream.put(value);
  EXPECT_TRUE(stream.good()) << file;
  return old;
}

// A workload and the substrings of the error its log must replay with, after the gid floors are shifted.
struct RefusalCase {
  std::vector<std::string_view> expected;
  std::function<void(Env &)> workload;
  int64_t floor_shift{0};
};
}  // namespace

// Records are routed by the gid floors: floors above the log's make a create record land on the base side, floors
// below it make a base vertex's record look native, and so find nothing.
TEST_F(VersioningBranchRecoveryTest, RecordsTheRecordedFloorsMisrouteAreRefused) {
  const std::vector<RefusalCase> cases{
      {{"creates vertex ", "a gid of the base state"},
       [](Env &e) {
         e.Txn([&](mv::BranchContext &c) {
           auto n1 = c.CreateVertex();
           auto n2 = c.CreateVertex();
           ASSERT_TRUE(c.CreateEdge(&n1, &n2, e.EdgeType("T")).has_value());
         });
       },
       1000},
      // An edge between two base vertices' overlays: the log's only create record is the edge's.
      {{"creates edge ", "a gid of the base state"},
       [](Env &e) {
         e.Txn([&](mv::BranchContext &c) {
           auto s4 = e.Overlay(e.base.v4);
           auto s3 = e.Overlay(e.base.v3);
           ASSERT_TRUE(c.CreateEdge(&s4, &s3, e.EdgeType("T")).has_value());
         });
       },
       1000},
      {{"is not in the branch"},
       [](Env &e) {
         e.Txn([&](mv::BranchContext &c) {
           auto v4 = e.BaseVertex(e.base.v4);
           ASSERT_TRUE(*c.AddLabel(v4, e.Label("X")));
         });
       },
       -1},
  };
  for (const auto &[expected, workload, floor_shift] : cases) {
    SCOPED_TRACE(expected.front());
    ResetStorage();
    WriteBranch(workload);
    TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    const auto recovered = Replay(db, "b", floor_shift);
    ASSERT_FALSE(recovered.has_value());
    for (const auto substring : expected) EXPECT_THAT(recovered.error(), HasSubstr(std::string{substring}));
  }
}

// A record the branch already holds does not apply again: replaying a log over its own result is refused.
TEST_F(VersioningBranchRecoveryTest, ReplayingALogOverItsOwnResultIsRefused) {
  const std::vector<RefusalCase> cases{
      {{"Edge 0 is not in the branch"},
       [](Env &e) {
         e.Txn([&](mv::BranchContext &c) { ASSERT_TRUE(*DeleteBaseEdgeOn(c, e.BaseEdge(e.base.e1, e.base.v1))); });
       }},
      {{"already exists in the branch"}, [](Env &e) { e.Txn([&](mv::BranchContext &c) { c.CreateVertex(); }); }},
      // The deleted edge's gid is still in the branch storage, so the second replay's create is a collision.
      {{"already exists in the branch"},
       [](Env &e) {
         ms::Gid edge;
         e.Txn([&](mv::BranchContext &c) {
           auto s4 = e.Overlay(e.base.v4);
           auto s3 = e.Overlay(e.base.v3);
           auto created = c.CreateEdge(&s4, &s3, e.EdgeType("T"));
           ASSERT_TRUE(created.has_value());
           edge = created->Gid();
         });
         e.Txn([&](mv::BranchContext &c) {
           auto created = c.FindCreatedEdge(edge, e.base.v4, ms::View::NEW);
           ASSERT_TRUE(created.has_value());
           ASSERT_TRUE(c.DeleteEdge(&*created).has_value());
         });
       }},
  };
  for (const auto &[expected, workload, floor_shift] : cases) {
    SCOPED_TRACE(expected.front());
    ResetStorage();
    WriteBranch(workload);
    TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    auto branch = db.version_store()->Checkout("b");
    ASSERT_TRUE(branch.has_value());
    ASSERT_NE((*branch)->core(), nullptr) << "startup recovery already replayed the log into it";
    const auto again = mv::ReplayBranchWal(*branch, BranchWalDir((*branch)->info().id));
    ASSERT_FALSE(again.has_value());
    EXPECT_THAT(again.error(), HasSubstr(std::string{expected.front()}));
  }
}

namespace {
// The branch's only WAL file, finalized at close, after a transaction that sets a base vertex's property.
std::filesystem::path WriteOneFinalizedFile() {
  std::filesystem::path file;
  WriteBranch([](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto v1 = e.BaseVertex(e.base.v1);
      ASSERT_TRUE(c.SetProperty(v1, e.Prop("p"), ms::PropertyValue(7)).has_value());
    });
  });
  for (const auto &entry : std::filesystem::directory_iterator(kStorageDirectory / "branches")) {
    if (!entry.is_directory()) continue;
    const auto files = WalFiles(std::stoull(entry.path().filename().string()));
    EXPECT_EQ(files.size(), 1u);
    if (files.size() == 1) file = files.front();
  }
  if (!file.empty()) {
    EXPECT_TRUE(memgraph::storage::durability::ReadWalHeader(file).summary.has_value()) << "the file is finalized";
  }
  return file;
}
}  // namespace

// As main's GetWalFiles does, an unreadable file still being written ("_current") is warned about and skipped: the
// branch starts as forked.
TEST_F(VersioningBranchRecoveryTest, AnUnreadableCurrentWalFileIsSkipped) {
  auto file = WriteOneFinalizedFile();
  ASSERT_FALSE(file.empty());
  std::filesystem::resize_file(MarkUnfinalized(file), 0);
  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  EXPECT_EQ(UnavailableReason(db, "b"), std::nullopt);
}

// A finalized file held committed transactions: skipping it would silently lose them, so the branch cannot be
// recovered, and the reason names the file.
TEST_F(VersioningBranchRecoveryTest, AnUnreadableFinalizedWalFileFailsTheReplayNamingTheFile) {
  for (const bool empty : {true, false}) {
    SCOPED_TRACE(empty);
    ResetStorage();
    const auto file = WriteOneFinalizedFile();
    ASSERT_FALSE(file.empty());
    if (empty) {
      std::filesystem::resize_file(file, 0);
    } else {
      for (uint64_t offset = 10; offset < 16; ++offset) OverwriteByte(file, offset, 'x');
    }
    TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    const auto reason = UnavailableReason(db, "b");
    ASSERT_TRUE(reason.has_value());
    EXPECT_THAT(*reason, HasSubstr("The finalized branch WAL file '" + file.string() + "' is damaged: "));
    EXPECT_THAT(*reason, Not(HasSubstr("!")));
    EXPECT_TRUE(std::filesystem::exists(file)) << "a failed replay leaves the branch's files as they are";
  }
}

// Main verifies every transaction's CRC, an uncommitted one's too: a commit flag damaged to "not committed" would
// otherwise skip a committed transaction. The file is finalized, so nothing scans it before the replay.
TEST_F(VersioningBranchRecoveryTest, ACommitFlagThatFailsItsTransactionCrcFailsTheReplay) {
  namespace dur = memgraph::storage::durability;
  const auto file = WriteOneFinalizedFile();
  ASSERT_FALSE(file.empty());
  // The first transaction opens the deltas: SECTION_DELTA, its timestamp, DELTA_TRANSACTION_START, TYPE_BOOL, the flag.
  constexpr uint64_t kTimestamp = sizeof(dur::Marker) + sizeof(uint64_t);
  constexpr uint64_t kFlagValue = sizeof(dur::Marker) + kTimestamp + 2 * sizeof(dur::Marker);
  const auto offset = dur::ReadWalHeader(file).offset_deltas + kFlagValue;
  ASSERT_EQ(OverwriteByte(file, offset, static_cast<char>(dur::Marker::VALUE_FALSE)),
            static_cast<char>(dur::Marker::VALUE_TRUE));
  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  const auto reason = UnavailableReason(db, "b");
  ASSERT_TRUE(reason.has_value());
  EXPECT_THAT(*reason, HasSubstr("CRC"));
}

namespace {
// A native vertex and an edge off it, created in the branch of `env` and returned by gid.
struct NativePair {
  uint64_t vertex{0};
  uint64_t edge{0};
};

NativePair CreateNativeLoop(Env &env) {
  NativePair out;
  env.Txn([&](mv::BranchContext &c) {
    auto n = c.CreateVertex();
    auto edge = c.CreateEdge(&n, &n, env.EdgeType("T"));
    ASSERT_TRUE(edge.has_value());
    out = {n.Gid().AsUint(), edge->Gid().AsUint()};
  });
  return out;
}
}  // namespace

// ---- Replay of a log that does not fit what the branch holds

namespace {
using WalEdit = std::function<void(std::string &bytes, const std::vector<TxnSpan> &txns)>;

// Rewrites a finalized WAL file of `expected_transactions` as an unfinalized one changed by `edit`.
void EditWal(const std::filesystem::path &file, size_t expected_transactions, const WalEdit &edit) {
  const auto spans = ReadWalSpans(file);
  ASSERT_EQ(spans.size(), expected_transactions);
  std::filesystem::path current;
  CrashAt(file, std::filesystem::file_size(file), &current);
  ASSERT_FALSE(current.empty());
  auto bytes = ReadFile(current);
  edit(bytes, spans);
  WriteFile(current, bytes);
}

WalEdit RepeatTransaction(size_t copy, size_t after) {
  return [=](std::string &bytes, const std::vector<TxnSpan> &txns) {
    bytes.insert(txns[after].end, bytes.substr(txns[copy].begin, txns[copy].end - txns[copy].begin));
  };
}

WalEdit DropTransaction(size_t index) {
  return [=](std::string &bytes, const std::vector<TxnSpan> &txns) {
    bytes.erase(txns[index].begin, txns[index].end - txns[index].begin);
  };
}

struct RejectedLog {
  std::string_view name;
  std::function<void(Env &)> workload;
  size_t transactions;
  WalEdit edit;
  std::string_view reason;
};

void ExpectOnlyTheBadBranchIsUnavailable(const RejectedLog &log) {
  uint64_t bad_id = 0;
  ms::Gid good_native;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    const auto base = CreateBase(db);
    auto bad = db.version_store()->CreateBranch("bad");
    ASSERT_TRUE(bad.has_value());
    bad_id = bad->id;
    ASSERT_TRUE(db.version_store()->CreateBranch("good").has_value());
    ASSERT_TRUE(db.version_store()->CreateBranch("never").has_value());
    for (const auto *name : {"bad", "good"}) {
      auto ctx = Checkout(db, name);
      ASSERT_NE(ctx, nullptr);
      Env env{db, ctx, base};
      if (std::string_view{name} == "bad") {
        log.workload(env);
      } else {
        env.Txn([&](mv::BranchContext &c) { good_native = c.CreateVertex().Gid(); });
      }
    }
  }
  const auto files = WalFiles(bad_id);
  ASSERT_EQ(files.size(), 1u);
  EditWal(files.front(), log.transactions, log.edit);
  // A start builds "never"'s storage, so only the bad branch's files are compared.
  const auto bad_files = [&] {
    auto image = memgraph::tests::ImageDurableFiles(kStorageDirectory);
    const auto prefix = std::filesystem::relative(BranchWalDir(bad_id).parent_path(), kStorageDirectory).string();
    std::erase_if(image, [&](const auto &file) { return !file.first.starts_with(prefix); });
    return image;
  };
  const auto image = bad_files();
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    const auto reason = UnavailableReason(db, "bad");
    ASSERT_TRUE(reason.has_value());
    EXPECT_THAT(*reason, HasSubstr(log.reason));
    EXPECT_EQ(UnavailableReason(db, "good"), std::nullopt);
    EXPECT_EQ(UnavailableReason(db, "never"), std::nullopt);
    auto good = Checkout(db, "good");
    ASSERT_NE(good, nullptr);
    EXPECT_TRUE(good->Access(ms::READ)->FindVertex(good_native, ms::View::NEW).has_value());
  }
  EXPECT_EQ(bad_files(), image) << "setting a branch aside changes none of its files";
  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  EXPECT_TRUE(NewMainVertex(db).has_value());
}

std::function<void(Env &)> CreateThen(std::function<void(Env &, mv::BranchContext &, ms::VertexAccessor &)> write) {
  return [write = std::move(write)](Env &e) {
    ms::Gid n1;
    e.Txn([&](mv::BranchContext &c) { n1 = c.CreateVertex().Gid(); });
    e.Txn([&](mv::BranchContext &c) {
      auto vertex = c.FindVertex(n1, ms::View::NEW);
      ASSERT_TRUE(vertex.has_value());
      write(e, c, *vertex);
    });
  };
}

void DeleteEdgeThenItsEndpoint(Env &e) {
  e.Txn([&](mv::BranchContext &c) { ASSERT_TRUE(*DeleteBaseEdgeOn(c, e.BaseEdge(e.base.e1, e.base.v1))); });
  e.Txn([&](mv::BranchContext &c) { ASSERT_TRUE(*DeleteBaseVertexOn(c, e.base.v2, /*detach=*/false)); });
}
}  // namespace

// Each log is one no live branch writes, since a gid is handed out once and a record names what the branch holds. A
// vertex created twice and a record on a vertex the log never created are refused with the messages that
// ReplayingALogOverItsOwnResultIsRefused and RecordsTheRecordedFloorsMisrouteAreRefused already pin.
TEST_F(VersioningBranchRecoveryTest, ALogThatDoesNotFitTheBranchMakesOnlyThatBranchUnavailable) {
  const std::vector<RejectedLog> logs{
      {"edge on vertices the log never created",
       [](Env &e) {
         ms::Gid n1;
         ms::Gid n2;
         e.Txn([&](mv::BranchContext &c) {
           n1 = c.CreateVertex().Gid();
           n2 = c.CreateVertex().Gid();
         });
         e.Txn([&](mv::BranchContext &c) {
           auto from = c.FindVertex(n1, ms::View::NEW);
           auto to = c.FindVertex(n2, ms::View::NEW);
           ASSERT_TRUE(from.has_value() && to.has_value());
           ASSERT_TRUE(c.CreateEdge(&*from, &*to, e.EdgeType("T")).has_value());
         });
       },
       2,
       DropTransaction(0),
       "attaching an edge to vertex"},
      {"label added where the vertex already has it",
       CreateThen(
           [](Env &e, mv::BranchContext &c, ms::VertexAccessor &v) { ASSERT_TRUE(*c.AddLabel(v, e.Label("N"))); }),
       2,
       RepeatTransaction(/*copy=*/1, /*after=*/1),
       "already as the WAL states it"},
      // A vertex's WAL record follows those of its edges, so one with an edge left is refused (VERTEX_HAS_EDGES).
      {"base vertex deleted with an edge left",
       DeleteEdgeThenItsEndpoint,
       2,
       DropTransaction(0),
       "Replaying the branch WAL failed: deleting base vertex"},
      {"base vertex deleted twice",
       DeleteEdgeThenItsEndpoint,
       2,
       RepeatTransaction(/*copy=*/1, /*after=*/1),
       "is already deleted in the branch"},
  };
  for (const auto &log : logs) {
    SCOPED_TRACE(log.name);
    ResetStorage();
    ASSERT_NO_FATAL_FAILURE(ExpectOnlyTheBadBranchIsUnavailable(log));
  }
}

// A replay that fails midway has already attached the natives it applied, also those of the transaction that failed:
// main's counters end above them. The failing transaction creates a native vertex and edge, then its CRC does not
// match.
TEST_F(VersioningBranchRecoveryTest, AFailedReplayStillRaisesMainsCountersAboveTheNativesItApplied) {
  mv::ForkPoint fork{};
  NativePair failing;
  uint64_t bad_id = 0;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    const auto base = CreateBase(db);
    auto info = db.version_store()->CreateBranch("bad");
    ASSERT_TRUE(info.has_value());
    bad_id = info->id;
    fork = info->fork;
    auto ctx = Checkout(db, "bad");
    ASSERT_NE(ctx, nullptr);
    Env env{db, ctx, base};
    CreateNativeLoop(env);
    failing = CreateNativeLoop(env);
  }
  ASSERT_GT(failing.vertex + 1, fork.vertex_gid_floor);
  ASSERT_GT(failing.edge + 1, fork.edge_gid_floor);
  const auto files = WalFiles(bad_id);
  ASSERT_EQ(files.size(), 1u);
  // The end of the second transaction is its CRC: damaging it fails the replay after both of its creates applied.
  const auto txns = ReadWalSpans(files.front());
  ASSERT_EQ(txns.size(), 2u);
  const auto last_byte = txns.back().end - 1;
  OverwriteByte(files.front(), last_byte, static_cast<char>(ReadFile(files.front())[last_byte] ^ 0xFF));

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  const auto reason = UnavailableReason(db, "bad");
  ASSERT_TRUE(reason.has_value());
  EXPECT_THAT(*reason, HasSubstr("CRC"));
  EXPECT_EQ(Mem(db)->vertex_id_.load(), failing.vertex + 1);
  EXPECT_EQ(Mem(db)->edge_id_.load(), failing.edge + 1);
}

// ---- Startup recovery

// Branch natives are gids main's counter handed out, which main's own recovery does not see: main must end above them,
// also when the top native was deleted.
TEST_F(VersioningBranchRecoveryTest, MainsCountersEndAboveEveryNativeGidAfterARestart) {
  uint64_t top_vertex = 0;
  uint64_t top_edge = 0;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    const auto base = CreateBase(db);
    ASSERT_TRUE(db.version_store()->CreateBranch("b").has_value());
    auto ctx = Checkout(db, "b");
    ASSERT_NE(ctx, nullptr);
    Env env{db, ctx, base};
    env.Txn([&](mv::BranchContext &c) {
      auto n1 = c.CreateVertex();
      auto n2 = c.CreateVertex();
      auto n3 = c.CreateVertex();
      ASSERT_TRUE(c.CreateEdge(&n1, &n2, env.EdgeType("T")).has_value());
      auto top = c.CreateEdge(&n2, &n3, env.EdgeType("T"));
      ASSERT_TRUE(top.has_value());
      top_vertex = n3.Gid().AsUint();
      top_edge = top->Gid().AsUint();
    });
    env.Txn([&](mv::BranchContext &c) {
      auto edge = c.FindCreatedEdge(ms::Gid::FromUint(top_edge), ms::Gid::FromUint(top_vertex - 1), ms::View::NEW);
      ASSERT_TRUE(edge.has_value());
      ASSERT_TRUE(c.DeleteEdge(&*edge).has_value());
      auto vertex = c.FindVertex(ms::Gid::FromUint(top_vertex), ms::View::NEW);
      ASSERT_TRUE(vertex.has_value());
      ASSERT_TRUE(c.DeleteVertex(&*vertex).has_value());
    });
  }

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  EXPECT_EQ(UnavailableReason(db, "b"), std::nullopt);
  EXPECT_GT(Mem(db)->vertex_id_.load(), top_vertex) << "the deleted top natives still hold their gids";
  EXPECT_GT(Mem(db)->edge_id_.load(), top_edge);

  auto ctx = Checkout(db, "b");
  ASSERT_NE(ctx, nullptr);
  Env env{db, ctx, Base{}};
  const auto created = CreateNativeLoop(env);
  EXPECT_GT(created.vertex, top_vertex);
  EXPECT_GT(created.edge, top_edge);

  auto acc = db.Access(ms::WRITE);
  auto v = acc->CreateVertex();
  EXPECT_GT(v.Gid().AsUint(), created.vertex);
  auto e = acc->CreateEdge(&v, &v, db.storage()->NameToEdgeType("T"));
  ASSERT_TRUE(e.has_value());
  EXPECT_GT(e->Gid().AsUint(), created.edge);
}

// Each branch's floors are its own; main ends at the highest of every branch's natives and floors, and a native
// created after the restart is above its own branch's.
TEST_F(VersioningBranchRecoveryTest, MainsCountersEndAtTheHighestGidOfEveryBranchAfterARestart) {
  struct Written {
    std::string name;
    mv::ForkPoint fork;
    std::vector<NativePair> natives;
  };

  Written a{.name = "a"};
  Written c{.name = "c"};
  Written never{.name = "never"};
  uint64_t main_vertex = 0;
  uint64_t main_edge = 0;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    const auto base = CreateBase(db);
    ASSERT_TRUE(db.version_store()->CreateBranch("a").has_value());
    a.fork = db.version_store()->Get("a")->info.fork;
    auto ctx_a = Checkout(db, "a");
    ASSERT_NE(ctx_a, nullptr);
    Env env_a{db, ctx_a, base};
    for (int i = 0; i < 2; ++i) a.natives.push_back(CreateNativeLoop(env_a));

    {
      auto acc = db.Access(ms::WRITE);
      auto v = acc->CreateVertex();
      ASSERT_TRUE(acc->CreateEdge(&v, &v, db.storage()->NameToEdgeType("T")).has_value());
      Commit(*acc);
    }
    ASSERT_TRUE(db.version_store()->CreateBranch("c").has_value());
    c.fork = db.version_store()->Get("c")->info.fork;
    auto ctx_c = Checkout(db, "c");
    ASSERT_NE(ctx_c, nullptr);
    Env env_c{db, ctx_c, base};
    for (int i = 0; i < 2; ++i) c.natives.push_back(CreateNativeLoop(env_c));

    // Gids no branch and no commit of main holds: only the floors of the branch forked next carry them.
    {
      auto acc = db.Access(ms::WRITE);
      auto v = acc->CreateVertex();
      ASSERT_TRUE(acc->CreateEdge(&v, &v, db.storage()->NameToEdgeType("T")).has_value());
      acc->Abort();
    }
    ASSERT_TRUE(db.version_store()->CreateBranch("never").has_value());
    never.fork = db.version_store()->Get("never")->info.fork;
    main_vertex = Mem(db)->vertex_id_.load();
    main_edge = Mem(db)->edge_id_.load();
  }
  ASSERT_LT(a.fork.vertex_gid_floor, c.fork.vertex_gid_floor) << "main wrote between the two forks";
  ASSERT_LT(a.fork.edge_gid_floor, c.fork.edge_gid_floor);
  ASSERT_GT(never.fork.vertex_gid_floor, c.natives.back().vertex + 1) << "the floor is the highest";
  ASSERT_GT(never.fork.edge_gid_floor, c.natives.back().edge + 1);
  EXPECT_EQ(main_vertex, never.fork.vertex_gid_floor);
  EXPECT_EQ(main_edge, never.fork.edge_gid_floor);

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  EXPECT_EQ(Mem(db)->vertex_id_.load(), main_vertex);
  EXPECT_EQ(Mem(db)->edge_id_.load(), main_edge);

  uint64_t highest_vertex = 0;
  uint64_t highest_edge = 0;
  for (const auto *written : {&a, &c, &never}) {
    SCOPED_TRACE(written->name);
    EXPECT_EQ(UnavailableReason(db, written->name), std::nullopt);
    auto ctx = Checkout(db, written->name);
    ASSERT_NE(ctx, nullptr);
    Env env{db, ctx, Base{}};
    const auto created = CreateNativeLoop(env);
    EXPECT_GE(created.vertex, written->fork.vertex_gid_floor);
    EXPECT_GE(created.edge, written->fork.edge_gid_floor);
    for (const auto &native : written->natives) {
      EXPECT_GT(created.vertex, native.vertex);
      EXPECT_GT(created.edge, native.edge);
    }
    highest_vertex = std::max(highest_vertex, created.vertex);
    highest_edge = std::max(highest_edge, created.edge);
  }
  auto acc = db.Access(ms::WRITE);
  auto v = acc->CreateVertex();
  EXPECT_GT(v.Gid().AsUint(), highest_vertex);
  auto e = acc->CreateEdge(&v, &v, db.storage()->NameToEdgeType("T"));
  ASSERT_TRUE(e.has_value());
  EXPECT_GT(e->Gid().AsUint(), highest_edge);
}

// CREATE BRANCH makes the branch's directory and its WAL directory, so one gone at the restart means lost writes, not a
// branch that never wrote. Such a branch still raises main to its floors, which sit above the committed gids here.
TEST_F(VersioningBranchRecoveryTest, ABranchWhoseDirectoryOrWalDirectoryIsMissingIsUnavailable) {
  uint64_t no_directory = 0;
  uint64_t no_wal = 0;
  mv::ForkPoint fork{};
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    CreateBase(db);
    ASSERT_TRUE(db.version_store()->CreateBranch("never_wrote").has_value());
    {
      auto acc = db.Access(ms::WRITE);
      auto v = acc->CreateVertex();
      ASSERT_TRUE(acc->CreateEdge(&v, &v, db.storage()->NameToEdgeType("T")).has_value());
      acc->Abort();
    }
    auto first = db.version_store()->CreateBranch("no_directory");
    auto second = db.version_store()->CreateBranch("no_wal");
    ASSERT_TRUE(first.has_value() && second.has_value());
    no_directory = first->id;
    no_wal = second->id;
    fork = second->fork;
  }
  std::filesystem::remove_all(BranchWalDir(no_directory).parent_path());
  std::filesystem::remove_all(BranchWalDir(no_wal));

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  for (const auto *name : {"no_directory", "no_wal"}) {
    const auto reason = UnavailableReason(db, name);
    ASSERT_TRUE(reason.has_value()) << name;
    EXPECT_THAT(*reason, HasSubstr("is missing")) << name;
  }
  EXPECT_EQ(UnavailableReason(db, "never_wrote"), std::nullopt);
  EXPECT_GE(Mem(db)->vertex_id_.load(), fork.vertex_gid_floor);
  EXPECT_GE(Mem(db)->edge_id_.load(), fork.edge_gid_floor);
}

// ---- Native edge lookup by source vertex

namespace {
using EdgeRow = std::tuple<uint64_t, std::string, uint64_t, std::map<std::string, std::string>>;

std::vector<EdgeRow> EdgeRows(const VertexDump &vertex) {
  std::vector<EdgeRow> rows;
  for (const auto &edge : vertex.out) rows.emplace_back(edge.gid, edge.type, edge.to, edge.props);
  return rows;
}

EdgeRow Row(ms::Gid gid, std::string type, ms::Gid to, std::string w) {
  return {gid.AsUint(), std::move(type), to.AsUint(), {{"w", std::move(w)}}};
}
}  // namespace

// Replay finds an edge through its source vertex: with parallel edges, other types, a self-loop, an edge whose source
// is a base vertex and one whose target is, only the edges the log names may change.
TEST_F(VersioningBranchRecoveryTest, ReplayChangesOnlyTheNativeEdgesTheLogNames) {
  for (const bool edges_metadata : {false, true}) {
    SCOPED_TRACE(edges_metadata ? "edges metadata index" : "no edges metadata index");
    ResetStorage();
    ms::Gid n1, n2, parallel_a, parallel_b, other_type, loop, back, from_base, to_base;
    auto const r = RunRoundTrip(
        [&](Env &e) {
          e.Txn([&](mv::BranchContext &c) {
            auto v1 = e.Overlay(e.base.v1);
            auto v2 = e.Overlay(e.base.v2);
            auto a = c.CreateVertex();
            auto b = c.CreateVertex();
            n1 = a.Gid();
            n2 = b.Gid();
            auto create = [&](ms::VertexAccessor &from, ms::VertexAccessor &to, std::string_view type, int64_t w) {
              auto edge = c.CreateEdge(&from, &to, e.EdgeType(type));
              EXPECT_TRUE(edge.has_value());
              EXPECT_TRUE(c.SetProperty(*edge, e.Prop("w"), ms::PropertyValue(w)).has_value());
              return edge->Gid();
            };
            parallel_a = create(a, b, "T", 1);
            parallel_b = create(a, b, "T", 2);
            other_type = create(a, b, "U", 3);
            loop = create(a, a, "T", 4);
            back = create(b, a, "T", 5);
            from_base = create(v1, a, "T", 6);
            to_base = create(a, v2, "T", 7);
          });
          e.Txn([&](mv::BranchContext &c) {
            auto change = [&](ms::Gid edge, ms::Gid from, std::optional<int64_t> w) {
              auto found = c.FindCreatedEdge(edge, from, ms::View::NEW);
              ASSERT_TRUE(found.has_value());
              if (w) {
                ASSERT_TRUE(c.SetProperty(*found, e.Prop("w"), ms::PropertyValue(*w)).has_value());
              } else {
                ASSERT_TRUE(c.DeleteEdge(&*found).has_value());
              }
            };
            change(parallel_b, n1, std::nullopt);
            change(loop, n1, 40);
            change(from_base, e.base.v1, 60);
            change(to_base, n1, std::nullopt);
            change(back, n2, 50);
          });
        },
        {.edges_metadata = edges_metadata});
    EXPECT_EQ(
        EdgeRows(r.replayed.At(n1)),
        (std::vector<EdgeRow>{Row(parallel_a, "T", n2, "1"), Row(other_type, "U", n2, "3"), Row(loop, "T", n1, "40")}));
    EXPECT_EQ(EdgeRows(r.replayed.At(n2)), (std::vector<EdgeRow>{Row(back, "T", n1, "50")}));
    auto const &v1_edges = EdgeRows(r.replayed.At(r.base.v1));
    ASSERT_EQ(v1_edges.size(), 2U);
    EXPECT_EQ(v1_edges.back(), Row(from_base, "T", n1, "60"));
    EXPECT_EQ(std::get<0>(v1_edges.front()), r.base.e1.AsUint()) << "the base edge is untouched";
  }
}

// An edge is found only through the vertex that owns it, whatever the edges metadata index does with the source.
TEST_F(VersioningBranchRecoveryTest, ANativeEdgeIsNotFoundThroughAVertexThatDoesNotOwnIt) {
  for (const bool edges_metadata : {false, true}) {
    SCOPED_TRACE(edges_metadata ? "edges metadata index" : "no edges metadata index");
    ResetStorage();
    WriteBranch(
        [](Env &e) {
          ms::Gid n1, n2, native, from_base;
          e.Txn([&](mv::BranchContext &c) {
            auto a = c.CreateVertex();
            auto b = c.CreateVertex();
            auto v1 = e.Overlay(e.base.v1);
            n1 = a.Gid();
            n2 = b.Gid();
            native = c.CreateEdge(&a, &b, e.EdgeType("T"))->Gid();
            from_base = c.CreateEdge(&v1, &a, e.EdgeType("T"))->Gid();
          });
          e.Txn([&](mv::BranchContext &c) {
            auto const find = [&](ms::Gid edge, ms::Gid from) { return c.FindCreatedEdge(edge, from, ms::View::NEW); };
            auto const missing = ms::Gid::FromUint(n2.AsUint() + 1000);
            ASSERT_TRUE(find(native, n1).has_value());
            EXPECT_EQ(find(native, n1)->FromVertex().Gid(), n1);
            ASSERT_TRUE(find(from_base, e.base.v1).has_value());
            EXPECT_FALSE(find(native, n2).has_value());
            EXPECT_FALSE(find(native, e.base.v1).has_value());
            EXPECT_FALSE(find(native, missing).has_value());
            EXPECT_FALSE(find(from_base, n1).has_value());
            EXPECT_FALSE(find(from_base, e.base.v2).has_value());
            EXPECT_FALSE(find(e.base.e1, e.base.v1).has_value()) << "a base edge is not a created one";
          });
        },
        {.edges_metadata = edges_metadata});
  }
}

// ---- The records a branch writes: its WAL is the stock one, so only what replay does not force is pinned here

namespace {
namespace dur = memgraph::storage::durability;

std::string Gs(ms::Gid gid) { return std::to_string(gid.AsUint()); }

// "delete_vertex:<gid>", "delete_edge:<gid>:<type>:<from>-><to>",
// "set_edge_prop:<gid>:<name>=<value>:<from>-><to>:<type>".
std::string Render(const dur::WalDeltaData &delta) {
  const auto value = [](const ms::ExternalPropertyValue &v) {
    return v.IsNull() ? "null" : std::to_string(v.ValueInt());
  };
  return std::visit(
      [&](const auto &d) -> std::string {
        using T = std::decay_t<decltype(d)>;
        if constexpr (std::is_same_v<T, dur::WalVertexDelete>) return "delete_vertex:" + Gs(d.gid);
        if constexpr (std::is_same_v<T, dur::WalVertexAddLabel>) return "add_label:" + Gs(d.gid) + ":" + d.label;
        if constexpr (std::is_same_v<T, dur::WalVertexRemoveLabel>) return "remove_label:" + Gs(d.gid) + ":" + d.label;
        if constexpr (std::is_same_v<T, dur::WalVertexSetProperty>) {
          return "set_prop:" + Gs(d.gid) + ":" + d.property + "=" + value(d.value);
        }
        if constexpr (std::is_same_v<T, dur::WalEdgeDelete>) {
          return "delete_edge:" + Gs(d.gid) + ":" + d.edge_type + ":" + Gs(d.from_vertex) + "->" + Gs(d.to_vertex);
        }
        if constexpr (std::is_same_v<T, dur::WalEdgeSetProperty>) {
          return "set_edge_prop:" + Gs(d.gid) + ":" + d.property + "=" + value(d.value) + ":" + Gs(*d.from_gid) + "->" +
                 Gs(*d.to_gid) + ":" + *d.edge_type;
        }
        return "other";
      },
      delta.data_);
}

struct WalContents {
  std::vector<std::vector<std::string>> txns;  // the records of each transaction, oldest first
  uint64_t decoded_deltas{0};
  uint64_t summarized_deltas{0};  // what the files' headers state
};

// Decodes the finalized WAL files in `wal_dir`, oldest first.
WalContents ReadWal(const std::filesystem::path &wal_dir) {
  WalContents out;
  std::vector<std::pair<uint64_t, std::filesystem::path>> ordered;
  for (const auto &entry : std::filesystem::directory_iterator(wal_dir)) {
    ordered.emplace_back(dur::ReadWalInfo(entry.path()).from_timestamp, entry.path());
  }
  std::ranges::sort(ordered);
  for (const auto &[from_ts, file] : ordered) {
    const auto header = dur::ReadWalHeader(file);
    EXPECT_TRUE(header.summary.has_value()) << file << " is not finalized";
    if (header.summary) out.summarized_deltas += header.summary->num_deltas;
    dur::Decoder wal;
    wal.Initialize(file, dur::kWalMagic);
    wal.SetPosition(header.offset_deltas);
    while (wal.GetPosition() < wal.GetSize()) {
      dur::ReadWalDeltaHeader(&wal);
      const auto delta = dur::ReadWalDeltaData(&wal);
      ++out.decoded_deltas;
      if (std::holds_alternative<dur::WalTransactionStart>(delta.data_)) {
        out.txns.emplace_back();
      } else if (!std::holds_alternative<dur::WalTransactionEnd>(delta.data_)) {
        out.txns.back().push_back(Render(delta));
      }
    }
  }
  return out;
}

// Runs `workload` on a fresh durable branch, closes the database, and decodes the branch WAL. The header's delta count
// must equal the records.
WalContents RunBranch(const std::function<void(Env &)> &workload, Base &base, Options options = {}) {
  uint64_t id = 0;
  WriteBranch(
      [&](Env &e) {
        base = e.base;
        id = e.branch->info().id;
        workload(e);
      },
      options);
  auto wal = ReadWal(BranchWalDir(id));
  EXPECT_EQ(wal.summarized_deltas, wal.decoded_deltas);
  return wal;
}
}  // namespace

// A base edge is one DELETE_EDGE, whether it goes alone or with its endpoint, and a detach logs the edges before the
// vertex, as the replay needs.
TEST_F(VersioningBranchRecoveryTest, BaseEdgeDeleteIsExactlyOneDeleteEdge) {
  Base base{};
  const auto wal = RunBranch(
      [](Env &e) {
        e.Txn([&](mv::BranchContext &c) { ASSERT_TRUE(*DeleteBaseVertexOn(c, e.base.v1, true)); });
        e.Txn([&](mv::BranchContext &c) { ASSERT_TRUE(*DeleteBaseEdgeOn(c, e.BaseEdge(e.base.e3, e.base.v4))); });
      },
      base);
  ASSERT_EQ(wal.txns.size(), 2u);
  ASSERT_EQ(wal.txns[0].size(), 3u);
  EXPECT_THAT(std::vector(wal.txns[0].begin(), wal.txns[0].begin() + 2),
              UnorderedElementsAre("delete_edge:" + Gs(base.e1) + ":T:" + Gs(base.v1) + "->" + Gs(base.v2),
                                   "delete_edge:" + Gs(base.e2) + ":T:" + Gs(base.v3) + "->" + Gs(base.v1)));
  EXPECT_EQ(wal.txns[0][2], "delete_vertex:" + Gs(base.v1));
  EXPECT_THAT(wal.txns[1], ElementsAre("delete_edge:" + Gs(base.e3) + ":T:" + Gs(base.v4) + "->" + Gs(base.v4)));
}

TEST_F(VersioningBranchRecoveryTest, BaseEdgePropertyWritesCarryEndpointsAndTypeAndPrecedeTheEdgeDelete) {
  Base base{};
  const auto wal = RunBranch(
      [](Env &e) {
        e.Txn([&](mv::BranchContext &c) {
          auto edge = e.BaseEdge(e.base.e1, e.base.v1);
          ASSERT_TRUE(c.SetProperty(edge, e.Prop("w"), ms::PropertyValue()).has_value());
        });
        e.Txn([&](mv::BranchContext &c) {
          auto edge = e.BaseEdge(e.base.e1, e.base.v1);
          ASSERT_TRUE(c.SetProperty(edge, e.Prop("w"), ms::PropertyValue(5)).has_value());
          ASSERT_TRUE(*DeleteBaseEdgeOn(c, edge));
        });
      },
      base);
  ASSERT_EQ(wal.txns.size(), 2u);
  const auto e1 = Gs(base.e1);
  const auto tail = Gs(base.v1) + "->" + Gs(base.v2);
  EXPECT_THAT(wal.txns[0], ElementsAre("set_edge_prop:" + e1 + ":w=null:" + tail + ":T"));
  EXPECT_THAT(wal.txns[1],
              ElementsAre("set_edge_prop:" + e1 + ":w=5:" + tail + ":T", "delete_edge:" + e1 + ":T:" + tail))
      << "a replay must set the property before it deletes the edge";
}

// The copies that keep an indexed key complete are base state, not user operations: the branch's WAL holds the same
// records whether or not main has the index.
TEST_F(VersioningBranchRecoveryTest, KeyPartCopiesAreNeverLogged) {
  auto const records_of = [&](bool index) {
    ResetStorage();
    Base base{};
    auto const wal = RunBranch(
        [&](Env &e) {
          auto const holds = [&](ms::Gid gid, std::string_view property) {
            auto *overlay = e.branch->core()->overlay_index().Find(gid).overlay;
            std::shared_lock guard{overlay->lock};
            return overlay->properties.HasProperty(e.Prop(property));
          };
          e.Txn([&](mv::BranchContext &c) {  // removes L: the overlay holds no property yet
            auto v1 = e.BaseVertex(e.base.v1);
            ASSERT_TRUE(c.RemoveLabel(v1, e.Label("L")).has_value());
          });
          EXPECT_FALSE(holds(e.base.v1, "p"));
          e.Txn([&](mv::BranchContext &c) {  // re-adds L: the keys' properties p and q are copied first
            auto v1 = e.BaseVertex(e.base.v1);
            ASSERT_TRUE(c.AddLabel(v1, e.Label("L")).has_value());
          });
          EXPECT_EQ(holds(e.base.v1, "p"), index);
          EXPECT_EQ(holds(e.base.v1, "q"), index);
          e.Txn([&](mv::BranchContext &c) {  // writes p: the partner q is copied first
            auto v2 = e.BaseVertex(e.base.v2);
            ASSERT_TRUE(c.SetProperty(v2, e.Prop("p"), ms::PropertyValue(9)).has_value());
          });
          EXPECT_EQ(holds(e.base.v2, "q"), index);
          e.Txn([&](mv::BranchContext &c) {  // the base vertex has no q: nothing to copy
            auto v3 = e.BaseVertex(e.base.v3);
            ASSERT_TRUE(c.SetProperty(v3, e.Prop("p"), ms::PropertyValue(7)).has_value());
          });
        },
        base,
        Options{.key_indices = index});
    std::vector<std::string> all;
    for (auto const &txn : wal.txns) all.insert(all.end(), txn.begin(), txn.end());
    return all;
  };
  auto const without_index = records_of(false);
  ASSERT_FALSE(without_index.empty());
  EXPECT_EQ(records_of(true), without_index);
}
