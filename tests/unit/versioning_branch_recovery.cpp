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
#include <fmt/format.h>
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
#include <ostream>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "dbms/database.hpp"
#include "kvstore/kvstore.hpp"
#include "memory/db_arena.hpp"
#include "storage/v2/durability/durability.hpp"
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
#include "versioning_recovery_support.hpp"

import memgraph.storage.property_value;

namespace ms = memgraph::storage;
namespace mv = memgraph::versioning;

namespace {
using ::testing::HasSubstr;
using namespace memgraph::tests::versioning_recovery;  // NOLINT(google-build-using-namespace)

// Replays every WAL file in `wal_dir` into `core`, listed as RecoverBranches does.
std::expected<void, std::string> ReplayDir(const std::shared_ptr<mv::BranchCore> &core,
                                           const std::filesystem::path &wal_dir) {
  const auto files = memgraph::storage::durability::GetWalFiles(wal_dir, "");
  if (!files) return std::unexpected("cannot list the WAL files");
  return mv::ReplayBranchWal(core, *files);
}

// The branch's WAL replayed into a standalone core built from its recorded fork, whose gid floors are moved by
// `floor_shift` to feed the replay a misread log.
std::expected<void, std::string> Replay(memgraph::dbms::Database &db, std::string_view name, int64_t floor_shift) {
  const auto listing = db.version_store()->Get(name);
  if (!listing) return std::unexpected("no such branch");
  auto fork = listing->info.fork;
  fork.vertex_gid_floor += floor_shift;
  fork.edge_gid_floor += floor_shift;
  auto built = mv::BranchCore::Build(*Mem(db), fork, listing->fork_ts, listing->info.id);
  if (!built) return std::unexpected(built.error().message);
  return ReplayDir(*built, BranchWalDir(listing->info.id));
}

class VersioningBranchRecoveryTest : public RecoveryTest {};

std::string Joined(const std::set<std::string> &names) {
  std::string joined;
  for (const auto &name : names) joined += name + ",";
  return joined;
}
}  // namespace

// ---- Properties of base vertices

TEST_F(VersioningBranchRecoveryTest, RemovingABasePropertyReplays) {
  auto const r = RunRoundTrip([](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto v1 = e.BaseVertex(e.base.v1);
      ASSERT_TRUE(c.SetProperty(v1, e.Prop("p"), ms::PropertyValue()).has_value());
    });
  });
  ASSERT_NE(r.replayed.Find(r.base.v1), nullptr);
  EXPECT_EQ(r.replayed.At(r.base.v1).props.size(), 1u);
  EXPECT_EQ(r.replayed.At(r.base.v1).props.at("q"), "5");
}

TEST_F(VersioningBranchRecoveryTest, RemovingThenSettingABasePropertyInOneTransactionReplays) {
  auto const r = RunRoundTrip([](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto v1 = e.BaseVertex(e.base.v1);
      ASSERT_TRUE(c.SetProperty(v1, e.Prop("p"), ms::PropertyValue()).has_value());
      ASSERT_TRUE(c.SetProperty(v1, e.Prop("p"), ms::PropertyValue(7)).has_value());
    });
  });
  EXPECT_EQ(r.replayed.At(r.base.v1).props.at("p"), "7");
}

TEST_F(VersioningBranchRecoveryTest, SettingThenRemovingABasePropertyReplays) {
  auto const r = RunRoundTrip([](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto v1 = e.BaseVertex(e.base.v1);
      ASSERT_TRUE(c.SetProperty(v1, e.Prop("p"), ms::PropertyValue(5)).has_value());
      ASSERT_TRUE(c.SetProperty(v1, e.Prop("p"), ms::PropertyValue()).has_value());
    });
  });
  EXPECT_EQ(r.replayed.At(r.base.v1).props.count("p"), 0u);
  EXPECT_EQ(r.replayed.At(r.base.v1).props.at("q"), "5");
}

TEST_F(VersioningBranchRecoveryTest, SettingThenRemovingAPropertyTheBaseLacksReplays) {
  auto const r = RunRoundTrip([](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto v3 = e.BaseVertex(e.base.v3);
      ASSERT_TRUE(c.SetProperty(v3, e.Prop("a"), ms::PropertyValue(1)).has_value());
      ASSERT_TRUE(c.SetProperty(v3, e.Prop("a"), ms::PropertyValue()).has_value());
    });
  });
  EXPECT_TRUE(r.replayed.At(r.base.v3).props.empty());
}

TEST_F(VersioningBranchRecoveryTest, APropertyRemovedInOneTransactionAndSetInANextReplays) {
  auto const r = RunRoundTrip([](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto v1 = e.BaseVertex(e.base.v1);
      ASSERT_TRUE(c.SetProperty(v1, e.Prop("p"), ms::PropertyValue()).has_value());
    });
    e.Txn([&](mv::BranchContext &c) {
      auto v1 = e.BaseVertex(e.base.v1);
      ASSERT_TRUE(c.SetProperty(v1, e.Prop("p"), ms::PropertyValue(9)).has_value());
      ASSERT_TRUE(c.SetProperty(v1, e.Prop("q"), ms::PropertyValue(6)).has_value());
    });
  });
  EXPECT_EQ(r.replayed.At(r.base.v1).props.at("p"), "9");
  EXPECT_EQ(r.replayed.At(r.base.v1).props.at("q"), "6");
}

// ---- Labels of base vertices

TEST_F(VersioningBranchRecoveryTest, RemovingAndReAddingABaseLabelInOneTransactionReplays) {
  auto const r = RunRoundTrip([](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto v1 = e.BaseVertex(e.base.v1);
      ASSERT_TRUE(*c.RemoveLabel(v1, e.Label("L")));
      ASSERT_TRUE(*c.AddLabel(v1, e.Label("L")));
    });
  });
  EXPECT_EQ(Joined(r.replayed.At(r.base.v1).labels), "L,M,");
}

TEST_F(VersioningBranchRecoveryTest, ReAddingALabelRemovedByAnEarlierTransactionAndAddingAnotherReplays) {
  auto const r = RunRoundTrip([](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto v1 = e.BaseVertex(e.base.v1);
      ASSERT_TRUE(*c.RemoveLabel(v1, e.Label("L")));
    });
    e.Txn([&](mv::BranchContext &c) {
      auto v1 = e.BaseVertex(e.base.v1);
      ASSERT_TRUE(*c.AddLabel(v1, e.Label("L")));
      ASSERT_TRUE(*c.AddLabel(v1, e.Label("X")));
    });
  });
  EXPECT_EQ(Joined(r.replayed.At(r.base.v1).labels), "L,M,X,");
}

TEST_F(VersioningBranchRecoveryTest, AddingThenRemovingALabelTheBaseLacksReplays) {
  auto const r = RunRoundTrip([](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto v1 = e.BaseVertex(e.base.v1);
      ASSERT_TRUE(*c.AddLabel(v1, e.Label("NewL")));
      ASSERT_TRUE(*c.RemoveLabel(v1, e.Label("NewL")));
    });
  });
  EXPECT_EQ(Joined(r.replayed.At(r.base.v1).labels), "L,M,");
}

// ---- Deletes

TEST_F(VersioningBranchRecoveryTest, DeletingABaseVertexAfterWritesReplays) {
  auto const r = RunRoundTrip([](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto v3 = e.BaseVertex(e.base.v3);
      ASSERT_TRUE(*c.AddLabel(v3, e.Label("X")));
      ASSERT_TRUE(c.SetProperty(v3, e.Prop("a"), ms::PropertyValue(2)).has_value());
      ASSERT_TRUE(*c.DeleteBaseVertex(e.base.v3, true));
    });
  });
  EXPECT_EQ(r.replayed.Find(r.base.v3), nullptr);
  EXPECT_THAT(r.replayed.bookkeeping, HasSubstr("deletes v=1\ncounts v=4 e=2"));
}

TEST_F(VersioningBranchRecoveryTest, DetachDeletingABaseVertexReplaysItsDeletedEdgesAndCounts) {
  auto const r = RunRoundTrip(
      [](Env &e) { e.Txn([&](mv::BranchContext &c) { ASSERT_TRUE(*c.DeleteBaseVertex(e.base.v1, true)); }); });
  EXPECT_EQ(r.replayed.Find(r.base.v1), nullptr);
  EXPECT_TRUE(r.replayed.At(r.base.v3).out.empty()) << "e2 is deleted with its endpoint";
  EXPECT_THAT(r.replayed.bookkeeping, HasSubstr("deletes v=1\ncounts v=4 e=1"));
}

TEST_F(VersioningBranchRecoveryTest, DeletingABaseEdgeReplays) {
  for (const bool properties_on_edges : {true, false}) {
    SCOPED_TRACE(properties_on_edges ? "properties on edges" : "no edge properties");
    ledger_kv.Reset();
    std::filesystem::remove_all(kStorageDirectory);
    auto const r = RunRoundTrip(
        [](Env &e) {
          e.Txn([&](mv::BranchContext &c) {
            auto edge = e.BaseEdge(e.base.e1, e.base.v1);
            ASSERT_TRUE(*c.DeleteBaseEdge(edge));
          });
        },
        {.properties_on_edges = properties_on_edges});
    EXPECT_TRUE(r.replayed.At(r.base.v1).out.empty());
    EXPECT_THAT(r.replayed.bookkeeping, HasSubstr("deletes v=0\ncounts v=4 e=2"));
    EXPECT_THAT(r.replayed.bookkeeping, HasSubstr("filter e" + std::to_string(r.base.e1.AsUint()) + " overlay=1"));
  }
}

// The WAL puts a base vertex's delete before the records of its transaction's edges, so each of these orders needs
// the delete applied last.
TEST_F(VersioningBranchRecoveryTest, ABaseEdgeDeletedThenItsEndpointInOneTransactionReplays) {
  auto const r = RunRoundTrip([](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto edge = e.BaseEdge(e.base.e1, e.base.v1);
      ASSERT_TRUE(*c.DeleteBaseEdge(edge));
      ASSERT_TRUE(*c.DeleteBaseVertex(e.base.v1, true));
    });
  });
  EXPECT_EQ(r.replayed.Find(r.base.v1), nullptr);
  EXPECT_THAT(r.replayed.bookkeeping, HasSubstr("deletes v=1\ncounts v=4 e=1"))
      << "e1 counted once, e2 with the vertex";
  EXPECT_THAT(r.replayed.bookkeeping, HasSubstr("filter e" + std::to_string(r.base.e1.AsUint()) + " overlay=1"))
      << "the edge's own overlay must exist, not only the vertex's";
}

TEST_F(VersioningBranchRecoveryTest, ABaseEdgeDeletedThenItsEndpointInALaterTransactionReplays) {
  auto const r = RunRoundTrip([](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto edge = e.BaseEdge(e.base.e1, e.base.v1);
      ASSERT_TRUE(*c.DeleteBaseEdge(edge));
    });
    e.Txn([&](mv::BranchContext &c) { ASSERT_TRUE(*c.DeleteBaseVertex(e.base.v1, true)); });
  });
  EXPECT_THAT(r.replayed.bookkeeping, HasSubstr("deletes v=1\ncounts v=4 e=1"));
}

TEST_F(VersioningBranchRecoveryTest, ANativeEdgeCreatedThenDetachDeletedWithItsBaseEndpointReplays) {
  auto const r = RunRoundTrip([](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto overlay = e.Overlay(e.base.v2);
      auto native = c.CreateVertex();
      auto edge = c.CreateEdge(&overlay, &native, e.EdgeType("N"));
      ASSERT_TRUE(edge.has_value());
      ASSERT_TRUE(c.DeleteEdge(&*edge).has_value());
      ASSERT_TRUE(*c.DeleteBaseVertex(e.base.v2, true));
    });
  });
  EXPECT_EQ(r.replayed.Find(r.base.v2), nullptr);
}

TEST_F(VersioningBranchRecoveryTest, DetachDeletingABaseVertexWithACommittedNativeEdgeReplays) {
  uint64_t native_edge = 0;
  auto const r = RunRoundTrip([&](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto overlay = e.Overlay(e.base.v2);
      auto native = c.CreateVertex();
      auto edge = c.CreateEdge(&overlay, &native, e.EdgeType("N"));
      ASSERT_TRUE(edge.has_value());
      native_edge = edge->Gid().AsUint();
    });
    e.Txn([&](mv::BranchContext &c) {
      auto edge = c.FindCreatedEdge(ms::Gid::FromUint(native_edge), e.base.v2, ms::View::NEW);
      ASSERT_TRUE(edge.has_value());
      ASSERT_TRUE(c.DeleteEdge(&*edge).has_value());
      ASSERT_TRUE(*c.DeleteBaseVertex(e.base.v2, true));
    });
  });
  EXPECT_EQ(r.replayed.Find(r.base.v2), nullptr);
  EXPECT_THAT(r.replayed.bookkeeping, HasSubstr("deletes v=1\ncounts v=5 e=2")) << "e1 goes with v2";
}

TEST_F(VersioningBranchRecoveryTest, DetachDeletingABaseVertexWithNativeEdgesToNativeAndBaseVerticesReplays) {
  uint64_t to_native = 0, to_base = 0;
  auto const r = RunRoundTrip([&](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto a = e.Overlay(e.base.v2);
      auto b = e.Overlay(e.base.v3);
      auto native = c.CreateVertex();
      auto first = c.CreateEdge(&a, &native, e.EdgeType("N"));
      auto second = c.CreateEdge(&b, &a, e.EdgeType("N"));
      ASSERT_TRUE(first.has_value() && second.has_value());
      to_native = first->Gid().AsUint();
      to_base = second->Gid().AsUint();
    });
    e.Txn([&](mv::BranchContext &c) {
      auto first = c.FindCreatedEdge(ms::Gid::FromUint(to_native), e.base.v2, ms::View::NEW);
      auto second = c.FindCreatedEdge(ms::Gid::FromUint(to_base), e.base.v3, ms::View::NEW);
      ASSERT_TRUE(first.has_value() && second.has_value());
      ASSERT_TRUE(c.DeleteEdge(&*first).has_value());
      ASSERT_TRUE(c.DeleteEdge(&*second).has_value());
      ASSERT_TRUE(*c.DeleteBaseVertex(e.base.v2, true));
    });
  });
  EXPECT_EQ(r.replayed.Find(r.base.v2), nullptr);
  ASSERT_NE(r.replayed.Find(r.base.v3), nullptr);
  for (auto const &edge : r.replayed.At(r.base.v3).out) EXPECT_NE(edge.gid, to_base);
}

// ---- Edges

TEST_F(VersioningBranchRecoveryTest, BaseEdgePropertyWritesReplay) {
  auto const r = RunRoundTrip([](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto e1 = e.BaseEdge(e.base.e1, e.base.v1);
      ASSERT_TRUE(c.SetProperty(e1, e.Prop("w"), ms::PropertyValue(5)).has_value());
      auto e2 = e.BaseEdge(e.base.e2, e.base.v3);
      ASSERT_TRUE(c.SetProperty(e2, e.Prop("a"), ms::PropertyValue(3)).has_value());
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
}

// ---- Self-loops

TEST_F(VersioningBranchRecoveryTest, DeletingABaseSelfLoopReplays) {
  auto const r = RunRoundTrip([](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto loop = e.BaseEdge(e.base.e3, e.base.v4);
      ASSERT_TRUE(c.SetProperty(loop, e.Prop("w"), ms::PropertyValue(8)).has_value());
      ASSERT_TRUE(*c.DeleteBaseEdge(loop));
    });
  });
  EXPECT_TRUE(r.replayed.At(r.base.v4).out.empty());
  EXPECT_THAT(r.replayed.bookkeeping, HasSubstr("deletes v=0\ncounts v=4 e=2"));
}

TEST_F(VersioningBranchRecoveryTest, DetachDeletingABaseVertexWithASelfLoopReplays) {
  auto const r = RunRoundTrip(
      [](Env &e) { e.Txn([&](mv::BranchContext &c) { ASSERT_TRUE(*c.DeleteBaseVertex(e.base.v4, true)); }); });
  EXPECT_EQ(r.replayed.Find(r.base.v4), nullptr);
  EXPECT_THAT(r.replayed.bookkeeping, HasSubstr("deletes v=1\ncounts v=4 e=2"));
}

// The live DETACH claims and deletes each edge at both endpoints in one stock delete, replay one edge at a time, so the
// recovered branch must expand every neighbour as the live one did, and leave main's hub and edges alone.
TEST_F(VersioningBranchRecoveryTest, DetachDeletingAHubReplaysEveryNeighbourExpansion) {
  constexpr int kEdges = 50;
  using Expansions = std::vector<std::pair<std::vector<uint64_t>, std::vector<uint64_t>>>;
  ms::Gid hub;
  std::vector<ms::Gid> neighbours;
  auto const expansions = [&](mv::BranchCore &core) {
    Expansions out;
    auto ctx_owner = core.Access(ms::READ);
    auto &ctx = *ctx_owner;
    for (auto const gid : neighbours) {
      auto vertex = ctx.ResolveVertex(gid, ms::View::NEW);
      EXPECT_TRUE(vertex.has_value());
      if (!vertex) continue;
      auto &sides = out.emplace_back();
      for (auto const &e : *ctx.OutEdges(*vertex, ms::View::NEW)) sides.first.push_back(e.Gid().AsUint());
      for (auto const &e : *ctx.InEdges(*vertex, ms::View::NEW)) sides.second.push_back(e.Gid().AsUint());
      std::ranges::sort(sides.first);
      std::ranges::sort(sides.second);
    }
    EXPECT_FALSE(ctx.ResolveVertex(hub, ms::View::NEW).has_value());
    return out;
  };
  auto const main_edges_of_hub = [&](TestDatabase &db) {
    auto acc = db.Access(ms::READ);
    auto vertex = acc->FindVertex(hub, ms::View::OLD);
    EXPECT_TRUE(vertex.has_value());
    if (!vertex) return std::pair<size_t, size_t>{};
    return std::pair<size_t, size_t>{vertex->OutDegree(ms::View::OLD).value_or(0),
                                     vertex->InDegree(ms::View::OLD).value_or(0)};
  };

  Expansions live;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    {
      auto acc = db.Access(ms::WRITE);
      auto h = acc->CreateVertex();
      hub = h.Gid();
      for (int i = 0; i < kEdges; ++i) {
        auto n = acc->CreateVertex();
        neighbours.push_back(n.Gid());
        auto edge = i % 2 == 0 ? acc->CreateEdge(&h, &n, db.storage()->NameToEdgeType("T"))
                               : acc->CreateEdge(&n, &h, db.storage()->NameToEdgeType("T"));
        ASSERT_TRUE(edge.has_value());
      }
      Commit(*acc);
    }
    ASSERT_TRUE(db.version_store()->CreateBranch("b").has_value());
    auto ctx = Checkout(db, "b");
    ASSERT_NE(ctx, nullptr);
    Env env{db, *ctx, Base{}};
    env.Txn([&](mv::BranchContext &c) { ASSERT_TRUE(*c.DeleteBaseVertex(hub, true)); });
    live = expansions(*ctx);
    ASSERT_EQ(live.size(), static_cast<size_t>(kEdges));
    for (auto const &[outs, ins] : live) EXPECT_TRUE(outs.empty() && ins.empty()) << "no hub edge survives live";
    EXPECT_EQ(ctx->Access(ms::READ)->DeletedBaseVertexCount(ms::View::OLD), 1U);
    EXPECT_EQ(ctx->ApproximateCounts().edges, 0U) << "every hub edge is counted down by its delete";
  }

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  EXPECT_EQ(UnavailableReason(db, "b"), std::nullopt);
  auto ctx = Checkout(db, "b");
  ASSERT_NE(ctx, nullptr);
  EXPECT_EQ(expansions(*ctx), live);
  EXPECT_EQ(ctx->Access(ms::READ)->DeletedBaseVertexCount(ms::View::OLD), 1U);
  EXPECT_EQ(ctx->ApproximateCounts().edges, 0U) << "the replay counts the edges down as the live run did";
  auto const [out_degree, in_degree] = main_edges_of_hub(db);
  EXPECT_EQ(out_degree + in_degree, static_cast<size_t>(kEdges)) << "main keeps the hub and all its edges";
}

// A removed base property stays removed, not the base's value again, after native writes around it.
TEST_F(VersioningBranchRecoveryTest, ARemovedBasePropertyStaysRemovedAcrossLaterRestartWrites) {
  auto const r = RunRoundTrip([](Env &e) {
    e.Txn([&](mv::BranchContext &c) {
      auto v1 = e.BaseVertex(e.base.v1);
      ASSERT_TRUE(c.SetProperty(v1, e.Prop("p"), ms::PropertyValue()).has_value());
      auto e1 = e.BaseEdge(e.base.e1, e.base.v1);
      ASSERT_TRUE(c.SetProperty(e1, e.Prop("w"), ms::PropertyValue()).has_value());
    });
  });
  EXPECT_EQ(r.replayed.At(r.base.v1).props.count("p"), 0u);
  EXPECT_EQ(r.replayed.At(r.base.v1).out.at(0).props.count("w"), 0u);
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
    EXPECT_EQ(db.version_store()->Get("b")->info.fork.counts, kForkCounts);
    ASSERT_TRUE(NewMainVertex(db).has_value());
    auto ctx = Checkout(db, "b");
    ASSERT_NE(ctx, nullptr);
    EXPECT_EQ(ctx->ApproximateCounts(), kForkCounts);
    Env env{db, *ctx, base};
    env.Txn([&](mv::BranchContext &c) {
      auto n1 = c.CreateVertex();
      auto n2 = c.CreateVertex();
      ASSERT_TRUE(c.CreateEdge(&n1, &n2, env.EdgeType("T")).has_value());
      ASSERT_TRUE(*c.DeleteBaseVertex(base.v1, true));
    });
    EXPECT_EQ(ctx->ApproximateCounts(), kBranchCounts);
    EXPECT_EQ(ctx->Access(ms::READ)->DeletedBaseVertexCount(ms::View::OLD), 1U);
  }

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  EXPECT_EQ(db.version_store()->Get("b")->info.fork.counts, kForkCounts);
  bool built = false;
  auto ctx = Checkout(db, "b", &built);
  ASSERT_NE(ctx, nullptr);
  EXPECT_FALSE(built);
  EXPECT_EQ(ctx->ApproximateCounts(), kBranchCounts);
  EXPECT_EQ(ctx->Access(ms::READ)->DeletedBaseVertexCount(ms::View::OLD), 1U) << "the replay deletes it again";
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
    for (int i = 0; i < 50; ++i) ctx->branch_storage().Access(ms::READ)->Abort();
    Env env{db, *ctx, base};
    workload = RunNativeWorkload(env);
    after_first = Capture(db, *ctx, base);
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
    const auto replayed = Capture(db, *ctx, base);
    EXPECT_EQ(replayed.Render(), after_first.Render());
    EXPECT_EQ(replayed.vertices.size(), 6u) << "4 base vertices, 3 native, one of them deleted";
    EXPECT_EQ(Joined(replayed.At(workload.n1).labels), "N,");
    EXPECT_EQ(Joined(replayed.At(base.v1).labels), "M,");
    EXPECT_EQ(replayed.At(base.v1).props.at("p"), "9");

    Env env{db, *ctx, base};
    WriteAfterRestart(env, workload.n2, 5);
    after_second = Capture(db, *ctx, base);
    ASSERT_NE(after_second.Render(), after_first.Render());
  }
  EXPECT_GT(WalFiles(id).size(), first_run_files) << "the second run continues the WAL in a new file";

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  auto ctx = Checkout(db, "b");
  ASSERT_NE(ctx, nullptr);
  EXPECT_EQ(Capture(db, *ctx, base).Render(), after_second.Render());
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
    Env env_b{db, *b, base};
    Env env_c{db, *c, base};
    RunNativeWorkload(env_b);
    env_c.Txn([&](mv::BranchContext &ctx) {
      auto native = ctx.CreateVertex();
      ASSERT_TRUE(ctx.SetProperty(native, env_c.Prop("p"), ms::PropertyValue(100)).has_value());
      auto overlay = env_c.Overlay(base.v2);
      ASSERT_TRUE(ctx.CreateEdge(&overlay, &native, env_c.EdgeType("T")).has_value());
      auto v1 = env_c.BaseVertex(base.v1);
      ASSERT_TRUE(ctx.SetProperty(v1, env_c.Prop("p"), ms::PropertyValue(2)).has_value());
    });
    b_before = Capture(db, *b, base);
    c_before = Capture(db, *c, base);
  }
  ASSERT_NE(b_before.Render(), c_before.Render());

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  ASSERT_EQ(db.version_store()->List().size(), 2u);
  auto b = Checkout(db, "b");
  auto c = Checkout(db, "c");
  ASSERT_NE(b, nullptr);
  ASSERT_NE(c, nullptr);
  EXPECT_EQ(Capture(db, *b, base).Render(), b_before.Render());
  EXPECT_EQ(Capture(db, *c, base).Render(), c_before.Render());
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
        e.core.branch_storage().GetAsyncIndexer().CompleteRemaining();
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

  auto built = mv::BranchCore::Build(*Mem(db), info->fork, db.version_store()->Get("b")->fork_ts, info->id);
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
    Env env{db, *ctx, base};
    workload = RunNativeWorkload(env);
  }
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    auto ctx = Checkout(db, "b");
    ASSERT_NE(ctx, nullptr);
    Env env{db, *ctx, base};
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
  EXPECT_EQ(WalFiles(id), files) << "a failed replay leaves the branch's files as they are";
}

// A branch is only replayed over the main history it forked from: a base vertex that history does not have is a
// refusal, never a skipped record.
TEST_F(VersioningBranchRecoveryTest, ABranchWhoseMainHistoryLacksABaseObjectIsRefused) {
  uint64_t id = 0;
  mv::ForkPoint fork_of_b;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    const auto base = CreateBase(db);
    auto info = db.version_store()->CreateBranch("b");
    ASSERT_TRUE(info.has_value());
    id = info->id;
    auto ctx = Checkout(db, "b");
    ASSERT_NE(ctx, nullptr);
    Env env{db, *ctx, base};
    env.Txn([&](mv::BranchContext &c) {
      auto v4 = env.BaseVertex(base.v4);
      ASSERT_TRUE(*c.AddLabel(v4, env.Label("X")));
    });
    fork_of_b = ctx->fork();
  }

  // Another main whose history has only three vertices: the branch's base vertex (gid 3) is not in it.
  TestDatabase other{MakeConfig(/*recover_on_startup=*/false, {}, kOtherStorageDirectory)};
  const memgraph::memory::DbArenaScope arena_scope{&other.Arena()};
  {
    auto acc = other.Access(ms::WRITE);
    for (int i = 0; i < 3; ++i) acc->CreateVertex();
    Commit(*acc);
  }
  auto info = other.version_store()->CreateBranch("o");
  ASSERT_TRUE(info.has_value());
  auto core = mv::BranchCore::Build(*Mem(other), fork_of_b, other.version_store()->Get("o")->fork_ts, info->id);
  ASSERT_TRUE(core.has_value());
  const auto replayed = ReplayDir(*core, BranchWalDir(id));
  ASSERT_FALSE(replayed.has_value());
  EXPECT_THAT(replayed.error(), HasSubstr("is not in the branch"));
}

namespace {
// Runs `workload` on a fresh durable branch "b" and closes the database, leaving the branch's WAL behind.
void WriteBranch(const std::function<void(Env &)> &workload) {
  TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  const auto base = CreateBase(db);
  ASSERT_TRUE(db.version_store()->CreateBranch("b").has_value());
  auto ctx = Checkout(db, "b");
  ASSERT_NE(ctx, nullptr);
  Env env{db, *ctx, base};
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

// A workload and the substring of the error its log must replay with.
struct RefusalCase {
  std::string_view expected;
  std::function<void(Env &)> workload;
};
}  // namespace

// Records are routed by the gid floors; floors that disagree with the log make a create record land on the base side.
TEST_F(VersioningBranchRecoveryTest, ACreateRecordBelowTheRecordedFloorIsRefused) {
  const std::vector<RefusalCase> cases{
      {"creates vertex",
       [](Env &e) {
         e.Txn([&](mv::BranchContext &c) {
           auto n1 = c.CreateVertex();
           auto n2 = c.CreateVertex();
           ASSERT_TRUE(c.CreateEdge(&n1, &n2, e.EdgeType("T")).has_value());
         });
       }},
      // An edge between two base vertices' overlays: the log's only create record is the edge's.
      {"creates edge",
       [](Env &e) {
         e.Txn([&](mv::BranchContext &c) {
           auto s4 = e.Overlay(e.base.v4);
           auto s3 = e.Overlay(e.base.v3);
           ASSERT_TRUE(c.CreateEdge(&s4, &s3, e.EdgeType("T")).has_value());
         });
       }},
  };
  for (const auto &[expected, workload] : cases) {
    SCOPED_TRACE(expected);
    ledger_kv.Reset();
    std::filesystem::remove_all(kStorageDirectory);
    WriteBranch(workload);
    TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    const auto recovered = Replay(db, "b", /*floor_shift=*/1000);
    ASSERT_FALSE(recovered.has_value());
    EXPECT_THAT(recovered.error(), HasSubstr(std::string{expected} + " "));
    EXPECT_THAT(recovered.error(), HasSubstr("a gid of the base state"));
  }
}

// A record the branch already holds does not apply again: replaying a log over its own result is refused.
TEST_F(VersioningBranchRecoveryTest, ReplayingALogOverItsOwnResultIsRefused) {
  const std::vector<RefusalCase> cases{
      {"Edge 0 is not in the branch",
       [](Env &e) {
         e.Txn([&](mv::BranchContext &c) {
           auto edge = e.BaseEdge(e.base.e1, e.base.v1);
           ASSERT_TRUE(*c.DeleteBaseEdge(edge));
         });
       }},
      // The log's vertex delete follows the delete of its self-loop, which is what the second replay refuses first.
      {"Edge 2 is not in the branch",
       [](Env &e) { e.Txn([&](mv::BranchContext &c) { ASSERT_TRUE(*c.DeleteBaseVertex(e.base.v4, true)); }); }},
      {"already exists in the branch", [](Env &e) { e.Txn([&](mv::BranchContext &c) { c.CreateVertex(); }); }},
      // The log's only create record is the edge's, between two base vertices' overlays.
      {"Edge",
       [](Env &e) {
         e.Txn([&](mv::BranchContext &c) {
           auto s4 = e.Overlay(e.base.v4);
           auto s3 = e.Overlay(e.base.v3);
           ASSERT_TRUE(c.CreateEdge(&s4, &s3, e.EdgeType("T")).has_value());
         });
       }},
      // The deleted edge's gid is still in the branch storage, so the second replay's create is a collision.
      {"already exists in the branch",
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
  for (const auto &[expected, workload] : cases) {
    SCOPED_TRACE(expected);
    ledger_kv.Reset();
    std::filesystem::remove_all(kStorageDirectory);
    WriteBranch(workload);
    TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    const auto listing = db.version_store()->Get("b");
    ASSERT_TRUE(listing.has_value());
    const auto id = listing->info.id;
    auto core = mv::BranchCore::Build(*Mem(db), listing->info.fork, listing->fork_ts, id);
    ASSERT_TRUE(core.has_value());
    ASSERT_TRUE(ReplayDir(*core, BranchWalDir(id)).has_value());
    const auto again = ReplayDir(*core, BranchWalDir(id));
    ASSERT_FALSE(again.has_value());
    EXPECT_THAT(again.error(), HasSubstr(expected));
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

// As main's GetWalFiles does, an unreadable file, finalized or not, is warned about and skipped: the branch starts as
// forked.
TEST_F(VersioningBranchRecoveryTest, AnUnreadableWalFileIsSkipped) {
  for (const bool finalized : {true, false}) {
    SCOPED_TRACE(finalized);
    ledger_kv.Reset();
    std::filesystem::remove_all(kStorageDirectory);
    auto file = WriteOneFinalizedFile();
    ASSERT_FALSE(file.empty());
    if (!finalized) {
      const auto name = file.filename().string();
      auto current = file.parent_path() / (name.substr(0, name.find("_from_")) + "_current");
      std::filesystem::rename(file, current);
      file = std::move(current);
    }
    std::filesystem::resize_file(file, 0);
    TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    EXPECT_EQ(UnavailableReason(db, "b"), std::nullopt);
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
  EXPECT_THAT(*reason, HasSubstr(fmt::format("The branch WAL file '{}' is damaged: ", file.string())));
  EXPECT_THAT(*reason, HasSubstr("CRC"));
}

namespace {
// The id counters of main and of a branch's storage; a branch's is the floor until it holds a native.
struct IdCounters {
  uint64_t main_vertex{0};
  uint64_t main_edge{0};
  uint64_t branch_vertex{0};
  uint64_t branch_edge{0};

  bool operator==(const IdCounters &) const = default;

  friend void PrintTo(const IdCounters &c, std::ostream *os) {
    *os << "main v=" << c.main_vertex << " e=" << c.main_edge << ", branch v=" << c.branch_vertex
        << " e=" << c.branch_edge;
  }
};

IdCounters CountersOf(memgraph::dbms::Database &db, mv::BranchCore &core) {
  const auto &branch = core.branch_storage();
  return {.main_vertex = Mem(db)->vertex_id_.load(),
          .main_edge = Mem(db)->edge_id_.load(),
          .branch_vertex = branch.vertex_id_.load(),
          .branch_edge = branch.edge_id_.load()};
}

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

// Rewrites the branch's only WAL file, which holds `expected_transactions`, as a never-finalized one that `edit` has
// changed: a log no live branch writes, as a gid is handed out once and a record names what the branch holds.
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

// Writes branches "bad" (`workload`, whose WAL then goes through `edit`), "good" (one native vertex) and "never" (no
// writes), restarts, and requires that only "bad" is unavailable, for a reason with `expected`, that the others are
// replayed, and that main takes writes.
void ExpectOnlyTheBadBranchIsUnavailable(const std::function<void(Env &)> &workload, size_t transactions,
                                         const WalEdit &edit, std::string_view expected) {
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
      Env env{db, *ctx, base};
      if (std::string_view{name} == "bad") {
        workload(env);
      } else {
        env.Txn([&](mv::BranchContext &c) { good_native = c.CreateVertex().Gid(); });
      }
    }
  }
  const auto files = WalFiles(bad_id);
  ASSERT_EQ(files.size(), 1u);
  EditWal(files.front(), transactions, edit);

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  const auto reason = UnavailableReason(db, "bad");
  ASSERT_TRUE(reason.has_value());
  EXPECT_THAT(*reason, HasSubstr(expected));
  EXPECT_EQ(UnavailableReason(db, "good"), std::nullopt);
  EXPECT_EQ(UnavailableReason(db, "never"), std::nullopt);
  auto good = Checkout(db, "good");
  ASSERT_NE(good, nullptr);
  EXPECT_TRUE(good->Access(ms::READ)->FindVertex(good_native, ms::View::NEW).has_value());
  EXPECT_TRUE(NewMainVertex(db).has_value());
}
}  // namespace

TEST_F(VersioningBranchRecoveryTest, ALogThatCreatesTheSameVertexTwiceMakesOnlyThatBranchUnavailable) {
  ExpectOnlyTheBadBranchIsUnavailable([](Env &e) { e.Txn([](mv::BranchContext &c) { c.CreateVertex(); }); },
                                      /*transactions=*/1,
                                      RepeatTransaction(/*copy=*/0, /*after=*/0),
                                      "already exists in the branch");
}

// The edge's gid is still in the branch storage after its delete, so creating it again is a collision, not a new edge.
TEST_F(VersioningBranchRecoveryTest, ALogThatCreatesAnEdgeGidAgainAfterItsDeleteMakesOnlyThatBranchUnavailable) {
  ms::Gid edge_gid;
  ExpectOnlyTheBadBranchIsUnavailable(
      [&](Env &e) {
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
          auto edge = c.CreateEdge(&*from, &*to, e.EdgeType("T"));
          ASSERT_TRUE(edge.has_value());
          edge_gid = edge->Gid();
        });
        e.Txn([&](mv::BranchContext &c) {
          auto edge = c.FindCreatedEdge(edge_gid, n1, ms::View::NEW);
          ASSERT_TRUE(edge.has_value());
          ASSERT_TRUE(c.DeleteEdge(&*edge).has_value());
        });
      },
      /*transactions=*/3,
      RepeatTransaction(/*copy=*/1, /*after=*/2),
      "already exists in the branch");
}

// A record on a native vertex the log never created is a damaged log, not a skipped record.
TEST_F(VersioningBranchRecoveryTest, ARecordOnAVertexTheLogNeverCreatedMakesOnlyThatBranchUnavailable) {
  ExpectOnlyTheBadBranchIsUnavailable(
      [](Env &e) {
        ms::Gid n1;
        e.Txn([&](mv::BranchContext &c) { n1 = c.CreateVertex().Gid(); });
        e.Txn([&](mv::BranchContext &c) {
          auto vertex = c.FindVertex(n1, ms::View::NEW);
          ASSERT_TRUE(vertex.has_value());
          ASSERT_TRUE(c.SetProperty(*vertex, e.Prop("a"), ms::PropertyValue(1)).has_value());
        });
      },
      /*transactions=*/2,
      DropTransaction(0),
      "is not in the branch");
}

// A branch that fails to replay is dropped from the recovery as it is: main's counters are raised to its floors, which
// the ledger holds, and not to the natives its log held. A broken branch is not replayable later by design, so the
// natives it did not give back are not reserved.
TEST_F(VersioningBranchRecoveryTest, MainsCountersAreRaisedOnlyToTheFloorsOfAnUnavailableBranch) {
  mv::ForkPoint fork{};
  uint64_t top_vertex = 0;
  uint64_t top_edge = 0;
  uint64_t bad_id = 0;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    const auto base = CreateBase(db);
    {
      // The gids main's own recovery cannot see, so only the floors can carry the counters to them.
      auto acc = db.Access(ms::WRITE);
      auto v = acc->CreateVertex();
      ASSERT_TRUE(acc->CreateEdge(&v, &v, db.storage()->NameToEdgeType("T")).has_value());
      acc->Abort();
    }
    auto info = db.version_store()->CreateBranch("bad");
    ASSERT_TRUE(info.has_value());
    bad_id = info->id;
    fork = info->fork;
    auto ctx = Checkout(db, "bad");
    ASSERT_NE(ctx, nullptr);
    Env env{db, *ctx, base};
    for (int i = 0; i < 4; ++i) {
      const auto created = CreateNativeLoop(env);
      top_vertex = created.vertex;
      top_edge = created.edge;
    }
  }
  ASSERT_GT(top_vertex + 1, fork.vertex_gid_floor);
  ASSERT_GT(top_edge + 1, fork.edge_gid_floor);
  const auto files = WalFiles(bad_id);
  ASSERT_EQ(files.size(), 1u);
  EditWal(files.front(), /*expected_transactions=*/4, RepeatTransaction(/*copy=*/0, /*after=*/3));

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  const auto reason = UnavailableReason(db, "bad");
  ASSERT_TRUE(reason.has_value());
  EXPECT_THAT(*reason, HasSubstr("already exists"));
  EXPECT_EQ(Mem(db)->vertex_id_.load(), fork.vertex_gid_floor);
  EXPECT_EQ(Mem(db)->edge_id_.load(), fork.edge_gid_floor);
}

// ---- Startup recovery

// Branch natives are gids main's counter handed out, which main's own recovery does not see: main must end above them,
// also when the top native was deleted, and the branch's counters and floors must come back as they were.
TEST_F(VersioningBranchRecoveryTest, MainsCountersEndAboveEveryNativeGidAfterARestart) {
  uint64_t top_vertex = 0;
  uint64_t top_edge = 0;
  mv::ForkPoint fork{};
  IdCounters before;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    const auto base = CreateBase(db);
    ASSERT_TRUE(db.version_store()->CreateBranch("b").has_value());
    fork = db.version_store()->Get("b")->info.fork;
    auto ctx = Checkout(db, "b");
    ASSERT_NE(ctx, nullptr);
    Env env{db, *ctx, base};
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
    before = CountersOf(db, *ctx);
    EXPECT_EQ(before.main_vertex, top_vertex + 1);
    EXPECT_EQ(before.main_edge, top_edge + 1);
  }

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  EXPECT_EQ(UnavailableReason(db, "b"), std::nullopt);
  const auto recovered_fork = db.version_store()->Get("b")->info.fork;
  EXPECT_EQ(recovered_fork.vertex_gid_floor, fork.vertex_gid_floor);
  EXPECT_EQ(recovered_fork.edge_gid_floor, fork.edge_gid_floor);
  auto ctx = Checkout(db, "b");
  ASSERT_NE(ctx, nullptr);
  EXPECT_EQ(CountersOf(db, *ctx), before) << "the deleted top natives still hold their gids";

  Env env{db, *ctx, Base{}};
  const auto created = CreateNativeLoop(env);
  EXPECT_GT(created.vertex, top_vertex);
  EXPECT_GE(created.vertex, fork.vertex_gid_floor);
  EXPECT_GT(created.edge, top_edge);
  EXPECT_GE(created.edge, fork.edge_gid_floor);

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
    mv::ForkPoint fork;
    std::vector<NativePair> natives;
    IdCounters before;
  };

  Written a;
  Written c;
  mv::ForkPoint never_fork{};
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
    Env env_a{db, *ctx_a, base};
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
    Env env_c{db, *ctx_c, base};
    for (int i = 0; i < 2; ++i) c.natives.push_back(CreateNativeLoop(env_c));

    // Gids no branch and no commit of main holds: only the floors of the branch forked next carry them.
    {
      auto acc = db.Access(ms::WRITE);
      auto v = acc->CreateVertex();
      ASSERT_TRUE(acc->CreateEdge(&v, &v, db.storage()->NameToEdgeType("T")).has_value());
      acc->Abort();
    }
    ASSERT_TRUE(db.version_store()->CreateBranch("never").has_value());
    never_fork = db.version_store()->Get("never")->info.fork;
    a.before = CountersOf(db, *ctx_a);
    c.before = CountersOf(db, *ctx_c);
    main_vertex = a.before.main_vertex;
    main_edge = a.before.main_edge;
  }
  ASSERT_LT(a.fork.vertex_gid_floor, c.fork.vertex_gid_floor) << "main wrote between the two forks";
  ASSERT_LT(a.fork.edge_gid_floor, c.fork.edge_gid_floor);
  ASSERT_GT(never_fork.vertex_gid_floor, c.natives.back().vertex + 1) << "the floor is the highest";
  ASSERT_GT(never_fork.edge_gid_floor, c.natives.back().edge + 1);
  EXPECT_EQ(main_vertex, never_fork.vertex_gid_floor);
  EXPECT_EQ(main_edge, never_fork.edge_gid_floor);

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  const std::vector<std::pair<std::string, mv::ForkPoint>> forks{{"a", a.fork}, {"c", c.fork}, {"never", never_fork}};
  for (const auto &[name, expected] : forks) {
    EXPECT_EQ(UnavailableReason(db, name), std::nullopt) << name;
    const auto recovered = db.version_store()->Get(name)->info.fork;
    EXPECT_EQ(recovered.vertex_gid_floor, expected.vertex_gid_floor) << name;
    EXPECT_EQ(recovered.edge_gid_floor, expected.edge_gid_floor) << name;
  }
  EXPECT_EQ(Mem(db)->vertex_id_.load(), main_vertex);
  EXPECT_EQ(Mem(db)->edge_id_.load(), main_edge);

  auto never = Checkout(db, "never");
  ASSERT_NE(never, nullptr);
  EXPECT_EQ(CountersOf(db, *never).branch_vertex, never_fork.vertex_gid_floor)
      << "a branch without writes holds its floor";
  EXPECT_EQ(CountersOf(db, *never).branch_edge, never_fork.edge_gid_floor);

  uint64_t highest_vertex = 0;
  uint64_t highest_edge = 0;
  for (auto *written : {&a, &c}) {
    auto ctx = Checkout(db, written == &a ? "a" : "c");
    ASSERT_NE(ctx, nullptr);
    EXPECT_EQ(CountersOf(db, *ctx).branch_vertex, written->before.branch_vertex);
    EXPECT_EQ(CountersOf(db, *ctx).branch_edge, written->before.branch_edge);
    Env env{db, *ctx, Base{}};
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

// Every restart continues what the earlier runs allocated: counters never go back, no gid is handed out twice, and the
// WAL goes on in a new file.
TEST_F(VersioningBranchRecoveryTest, GidsAndTheWalSequenceContinueAcrossRestartsWithWritesBetween) {
  constexpr int kRuns = 3;
  uint64_t id = 0;
  std::vector<NativePair> natives;
  std::vector<IdCounters> counters;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    const auto base = CreateBase(db);
    auto info = db.version_store()->CreateBranch("b");
    ASSERT_TRUE(info.has_value());
    id = info->id;
    auto ctx = Checkout(db, "b");
    ASSERT_NE(ctx, nullptr);
    Env env{db, *ctx, base};
    natives.push_back(CreateNativeLoop(env));
    counters.push_back(CountersOf(db, *ctx));
  }
  for (int run = 1; run < kRuns; ++run) {
    SCOPED_TRACE(run);
    TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    ASSERT_EQ(UnavailableReason(db, "b"), std::nullopt);
    auto ctx = Checkout(db, "b");
    ASSERT_NE(ctx, nullptr);
    EXPECT_EQ(CountersOf(db, *ctx), counters.back()) << "recovered as the run before left them";
    Env env{db, *ctx, Base{}};
    natives.push_back(CreateNativeLoop(env));
    counters.push_back(CountersOf(db, *ctx));
  }
  for (size_t i = 1; i < natives.size(); ++i) {
    EXPECT_GT(natives[i].vertex, natives[i - 1].vertex);
    EXPECT_GT(natives[i].edge, natives[i - 1].edge);
    EXPECT_GE(counters[i].main_vertex, counters[i - 1].main_vertex);
    EXPECT_GE(counters[i].main_edge, counters[i - 1].main_edge);
    EXPECT_GE(counters[i].branch_vertex, counters[i - 1].branch_vertex);
    EXPECT_GE(counters[i].branch_edge, counters[i - 1].branch_edge);
  }
  std::vector<uint64_t> sequence;
  for (const auto &file : WalFiles(id)) sequence.push_back(memgraph::storage::durability::ReadWalInfo(file).seq_num);
  std::ranges::sort(sequence);
  EXPECT_EQ(sequence, (std::vector<uint64_t>{0, 1, 2}));

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  ASSERT_EQ(UnavailableReason(db, "b"), std::nullopt);
  auto ctx = Checkout(db, "b");
  ASSERT_NE(ctx, nullptr);
  EXPECT_EQ(CountersOf(db, *ctx), counters.back());
  auto reader = ctx->Access(ms::READ);
  for (const auto &native : natives) {
    EXPECT_TRUE(reader->FindVertex(ms::Gid::FromUint(native.vertex), ms::View::NEW).has_value())
        << "every run's native is back";
  }
}

// Main recovers its counters from the gids it has, which can be below a branch's floors when the last gids before the
// fork went to an aborted transaction; a native created after the restart must still be above the floor.
TEST_F(VersioningBranchRecoveryTest, ANativeCreatedAfterARestartIsAboveTheFloorsWhenMainsLastGidsWereAborted) {
  mv::ForkPoint fork{};
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    CreateBase(db);
    {
      auto acc = db.Access(ms::WRITE);
      auto v = acc->CreateVertex();
      ASSERT_TRUE(acc->CreateEdge(&v, &v, db.storage()->NameToEdgeType("T")).has_value());
      acc->Abort();
    }
    ASSERT_TRUE(db.version_store()->CreateBranch("b").has_value());
    fork = db.version_store()->Get("b")->info.fork;
  }

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  ASSERT_EQ(UnavailableReason(db, "b"), std::nullopt);
  auto ctx = Checkout(db, "b");
  ASSERT_NE(ctx, nullptr);
  Env env{db, *ctx, Base{}};
  env.Txn([&](mv::BranchContext &c) {
    auto n1 = c.CreateVertex();
    EXPECT_GE(n1.Gid().AsUint(), fork.vertex_gid_floor);
    EXPECT_FALSE(c.IsBaseVertexGid(n1.Gid()));
    auto edge = c.CreateEdge(&n1, &n1, env.EdgeType("T"));
    ASSERT_TRUE(edge.has_value());
    EXPECT_GE(edge->Gid().AsUint(), fork.edge_gid_floor);
    EXPECT_FALSE(c.IsBaseEdgeGid(edge->Gid()));
  });
}

// CREATE BRANCH makes the branch's directory and its WAL directory, so one gone at the restart means lost writes, not a
// branch that never wrote.
TEST_F(VersioningBranchRecoveryTest, ABranchWhoseDirectoryOrWalDirectoryIsMissingIsUnavailable) {
  uint64_t no_directory = 0;
  uint64_t no_wal = 0;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    CreateBase(db);
    for (const auto *name : {"no_directory", "no_wal", "never_wrote"}) {
      auto info = db.version_store()->CreateBranch(name);
      ASSERT_TRUE(info.has_value());
      if (std::string_view{name} == "no_directory") no_directory = info->id;
      if (std::string_view{name} == "no_wal") no_wal = info->id;
    }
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
}

// A directory without a ledger entry (a crash before the ledger write, a drop's leftovers) is warned about and left
// alone.
TEST_F(VersioningBranchRecoveryTest, ABranchDirectoryWithoutALedgerEntryIsLeftUntouched) {
  uint64_t id = 0;
  {
    TestDatabase db{MakeConfig(/*recover_on_startup=*/false)};
    const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
    CreateBase(db);
    auto info = db.version_store()->CreateBranch("real");
    ASSERT_TRUE(info.has_value());
    id = info->id;
  }
  const auto stray = BranchWalDir(id).parent_path().parent_path() / std::to_string(id + 1000);
  std::filesystem::create_directories(stray / "wal");

  TestDatabase db{MakeConfig(/*recover_on_startup=*/true)};
  const memgraph::memory::DbArenaScope arena_scope{&db.Arena()};
  EXPECT_EQ(UnavailableReason(db, "real"), std::nullopt);
  EXPECT_TRUE(std::filesystem::is_directory(stray / "wal"));
}
