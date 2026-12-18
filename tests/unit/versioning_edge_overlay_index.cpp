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
#include <atomic>
#include <barrier>
#include <cstdint>
#include <deque>
#include <memory>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include "storage/v2/edge_ref.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/vertex.hpp"
#include "versioning/edge_overlay_index.hpp"

namespace ms = memgraph::storage;
using memgraph::versioning::BaseVertexOverlay;
using memgraph::versioning::ClaimBaseEdge;
using memgraph::versioning::EdgeOverlayIndex;

namespace {
constexpr uint64_t kGidFloor = uint64_t{1} << 20;

ms::Gid G(uint64_t gid) { return ms::Gid::FromUint(gid); }
}  // namespace

TEST(VersioningEdgeOverlayIndex, FirstCreatorsBaseStandsAndOverlayIsDeltaLess) {
  EdgeOverlayIndex index{kGidFloor};
  ms::Edge base_edge(ms::Gid::FromUint(9), nullptr);
  ms::Edge another(ms::Gid::FromUint(9), nullptr);
  EXPECT_EQ(index.Find(G(9)), nullptr);
  EXPECT_FALSE(index.FindBase(G(9)).has_value());

  auto *overlay = index.GetOrCreate(G(9), ms::EdgeRef{&base_edge});
  EXPECT_EQ(overlay->gid.AsUint(), 9U);
  EXPECT_EQ(overlay->delta(), nullptr);
  EXPECT_EQ(index.GetOrCreate(G(9), ms::EdgeRef{&another}), overlay);
  EXPECT_EQ(index.Find(G(9)), overlay);
  EXPECT_EQ(index.FindBase(G(9))->ptr, &base_edge);
  EXPECT_EQ(EdgeOverlayIndex::BaseOf(overlay).ptr, &base_edge);
}

TEST(VersioningEdgeOverlayIndex, ConcurrentGetOrCreateSameGidReturnsOneOverlay) {
  constexpr unsigned kThreads = 16;
  constexpr uint64_t kGids = 2000;
  EdgeOverlayIndex index{kGidFloor};
  std::vector<std::vector<ms::Edge *>> results(kThreads, std::vector<ms::Edge *>(kGids));
  {
    std::vector<std::jthread> threads;
    for (unsigned t = 0; t < kThreads; ++t) {
      threads.emplace_back([&, t] {
        for (uint64_t gid = 0; gid < kGids; ++gid) results[t][gid] = index.GetOrCreate(G(gid), ms::EdgeRef{G(gid)});
      });
    }
  }
  for (uint64_t gid = 0; gid < kGids; ++gid) {
    auto *expected = index.Find(G(gid));
    ASSERT_NE(expected, nullptr);
    EXPECT_EQ(expected->gid.AsUint(), gid);
    for (unsigned t = 0; t < kThreads; ++t) ASSERT_EQ(results[t][gid], expected) << "gid " << gid << " thread " << t;
  }
}

namespace {

ms::Edge *MakeEdge(EdgeOverlayIndex &edges, uint64_t gid) { return edges.GetOrCreate(G(gid), ms::EdgeRef{G(gid)}); }

}  // namespace

TEST(VersioningEdgeOverlayIndex, RacingCreatorsOfOneGidPublishExactlyOneWinnerWhoseBaseStands) {
  constexpr unsigned kThreads = 8;
  constexpr uint64_t kGids = 500;
  EdgeOverlayIndex index{kGidFloor};
  std::barrier sync{kThreads};
  std::vector<std::vector<ms::Edge *>> got(kThreads, std::vector<ms::Edge *>(kGids));
  {
    std::vector<std::jthread> threads;
    for (unsigned t = 0; t < kThreads; ++t) {
      threads.emplace_back([&, t] {
        for (uint64_t gid = 0; gid < kGids; ++gid) {
          sync.arrive_and_wait();
          // Each thread proposes its own base; the first published stands for everyone.
          got[t][gid] = index.GetOrCreate(G(gid), ms::EdgeRef{G(t)});
        }
      });
    }
  }
  for (uint64_t gid = 0; gid < kGids; ++gid) {
    auto *winner = index.Find(G(gid));
    ASSERT_NE(winner, nullptr);
    for (unsigned t = 0; t < kThreads; ++t) ASSERT_EQ(got[t][gid], winner) << gid;
    const auto base = index.FindBase(G(gid));
    ASSERT_TRUE(base.has_value());
    EXPECT_LT(base->gid.AsUint(), kThreads);
  }
}

TEST(VersioningEdgeOverlayIndex, AGidAtOrAboveTheFloorHasNoOverlayAndCannotBeCreated) {
  EdgeOverlayIndex index{10};
  EXPECT_EQ(index.Find(G(10)), nullptr);
  EXPECT_EQ(index.Find(G(1000000)), nullptr);
  EXPECT_NE(index.GetOrCreate(G(9), ms::EdgeRef{G(9)}), nullptr);
  EXPECT_DEATH((void)index.GetOrCreate(G(10), ms::EdgeRef{G(10)}), "an overlay is only for a base edge");
}

namespace {

const auto kType = ms::EdgeTypeId::FromUint(3);
const auto kOtherType = ms::EdgeTypeId::FromUint(4);

using Claimed = memgraph::versioning::BaseEdgeOverlay;

Claimed *Overlay(ms::Edge *e) { return static_cast<Claimed *>(e); }

}  // namespace

TEST(VersioningClaimBaseEdge, PushesOneEntryPerSideWithNoDeltaAndADoubleClaimIsIdempotent) {
  EdgeOverlayIndex edges{kGidFloor};
  BaseVertexOverlay from{G(1), nullptr};
  BaseVertexOverlay to{G(2), nullptr};
  auto *e = MakeEdge(edges, 5);

  ClaimBaseEdge(&from, &to, e, kType);
  ASSERT_EQ(from.out_edges.size(), 1U);
  ASSERT_EQ(to.in_edges.size(), 1U);
  EXPECT_TRUE(from.in_edges.empty());
  EXPECT_TRUE(to.out_edges.empty());
  EXPECT_EQ(std::get<ms::kEdgeTypeIdPos>(from.out_edges[0]), kType);
  EXPECT_EQ(std::get<ms::kVertexPos>(from.out_edges[0]), &to);
  EXPECT_EQ(std::get<ms::kEdgeRefPos>(from.out_edges[0]).ptr, e);
  EXPECT_EQ(std::get<ms::kEdgeTypeIdPos>(to.in_edges[0]), kType);
  EXPECT_EQ(std::get<ms::kVertexPos>(to.in_edges[0]), &from);
  EXPECT_EQ(std::get<ms::kEdgeRefPos>(to.in_edges[0]).ptr, e);
  EXPECT_EQ(from.delta(), nullptr);
  EXPECT_EQ(to.delta(), nullptr);
  EXPECT_TRUE(Overlay(e)->out_claimed.load());
  EXPECT_TRUE(Overlay(e)->in_claimed.load());

  ClaimBaseEdge(&from, &to, e, kType);
  EXPECT_EQ(from.out_edges.size(), 1U);
  EXPECT_EQ(to.in_edges.size(), 1U);
}

TEST(VersioningClaimBaseEdge, ASelfLoopIsClaimedOnceInEachDirectionUnderOneLock) {
  EdgeOverlayIndex edges{kGidFloor};
  BaseVertexOverlay v{G(1), nullptr};
  auto *loop = MakeEdge(edges, 7);

  // A nested acquisition of the one spin lock would hang here; the claim must take it once.
  ClaimBaseEdge(&v, &v, loop, kOtherType);
  ASSERT_EQ(v.out_edges.size(), 1U);
  ASSERT_EQ(v.in_edges.size(), 1U);
  EXPECT_EQ(std::get<ms::kVertexPos>(v.out_edges[0]), &v);
  EXPECT_EQ(std::get<ms::kVertexPos>(v.in_edges[0]), &v);
  EXPECT_TRUE(Overlay(loop)->out_claimed.load());
  EXPECT_TRUE(Overlay(loop)->in_claimed.load());
  EXPECT_TRUE(v.lock.try_lock()) << "the lock is released";
  v.lock.unlock();

  ClaimBaseEdge(&v, &v, loop, kOtherType);
  EXPECT_EQ(v.out_edges.size(), 1U);
  EXPECT_EQ(v.in_edges.size(), 1U);
}

TEST(VersioningClaimBaseEdge, ADeletedEndpointIsSkippedAndALaterClaimCompletesTheOtherSide) {
  EdgeOverlayIndex edges{kGidFloor};
  BaseVertexOverlay from{G(1), nullptr};
  BaseVertexOverlay to{G(2), nullptr};
  auto *e = MakeEdge(edges, 5);

  to.SetDeleted(true);
  ClaimBaseEdge(&from, &to, e, kType);
  EXPECT_EQ(from.out_edges.size(), 1U);
  EXPECT_TRUE(to.in_edges.empty());
  EXPECT_TRUE(Overlay(e)->out_claimed.load());
  EXPECT_FALSE(Overlay(e)->in_claimed.load()) << "a skipped side stays unclaimed";

  to.SetDeleted(false);  // a restore (abort of the delete)
  ClaimBaseEdge(&from, &to, e, kType);
  EXPECT_EQ(from.out_edges.size(), 1U);
  EXPECT_EQ(to.in_edges.size(), 1U);
  EXPECT_TRUE(Overlay(e)->in_claimed.load());

  auto *e2 = MakeEdge(edges, 6);
  BaseVertexOverlay gone{G(3), nullptr};
  gone.SetDeleted(true);
  ClaimBaseEdge(&gone, &gone, e2, kType);
  EXPECT_TRUE(gone.out_edges.empty());
  EXPECT_TRUE(gone.in_edges.empty());
}

TEST(VersioningClaimBaseEdge, AClaimingSideListsTheEdgeAtItsVertexAndNothingElseDoes) {
  EdgeOverlayIndex edges{kGidFloor};
  BaseVertexOverlay from{G(1), nullptr};
  BaseVertexOverlay to{G(2), nullptr};
  BaseVertexOverlay unrelated{G(3), nullptr};
  EXPECT_EQ(from.claims.load(), nullptr);
  auto *e = MakeEdge(edges, 5);

  to.SetDeleted(true);
  ClaimBaseEdge(&from, &to, e, kType);
  EXPECT_NE(from.claims.load(), nullptr);
  EXPECT_EQ(to.claims.load(), nullptr) << "a skipped side claims nothing";
  EXPECT_EQ(unrelated.claims.load(), nullptr);

  to.SetDeleted(false);
  ClaimBaseEdge(&from, &to, e, kType);
  EXPECT_NE(to.claims.load(), nullptr);
  EXPECT_EQ(unrelated.claims.load(), nullptr);
}

TEST(VersioningClaimBaseEdge, ASelfLoopIsListedInBothDirections) {
  EdgeOverlayIndex edges{kGidFloor};
  BaseVertexOverlay v{G(1), nullptr};
  auto *e = MakeEdge(edges, 7);
  ClaimBaseEdge(&v, &v, e, kType);
  ASSERT_NE(v.claims.load(), nullptr);
  EXPECT_EQ(v.claims.load()->out.size(), 1U);
  EXPECT_EQ(v.claims.load()->in.size(), 1U);
  EXPECT_EQ(v.claims.load()->out[0], e);
}

TEST(VersioningClaimBaseEdge, RacingClaimersOfOneEdgeAndOfManyEdgesAtOneHubLoseAndDuplicateNothing) {
  constexpr unsigned kThreads = 4;
  constexpr uint64_t kEdges = 300;
  EdgeOverlayIndex edges{kGidFloor};
  BaseVertexOverlay hub{G(0), nullptr};
  std::deque<BaseVertexOverlay> leaves;
  for (uint64_t i = 0; i < kEdges; ++i) leaves.emplace_back(G(i + 1), nullptr);
  std::vector<ms::Edge *> overlays;
  for (uint64_t i = 0; i < kEdges; ++i) overlays.push_back(MakeEdge(edges, i + 1));

  std::barrier sync{kThreads};
  {
    std::vector<std::jthread> threads;
    for (unsigned t = 0; t < kThreads; ++t) {
      threads.emplace_back([&] {
        for (uint64_t i = 0; i < kEdges; ++i) {
          sync.arrive_and_wait();
          ClaimBaseEdge(&hub, &leaves[i], overlays[i], kType);
        }
      });
    }
  }
  EXPECT_EQ(hub.out_edges.size(), kEdges);
  EXPECT_TRUE(hub.in_edges.empty());
  for (uint64_t i = 0; i < kEdges; ++i) {
    EXPECT_EQ(leaves[i].in_edges.size(), 1U) << i;
    const auto &entry = std::get<ms::kEdgeRefPos>(leaves[i].in_edges[0]);
    EXPECT_EQ(entry.ptr, overlays[i]) << i;
    EXPECT_EQ(
        std::ranges::count_if(hub.out_edges,
                              [&](const auto &triple) { return std::get<ms::kEdgeRefPos>(triple).ptr == overlays[i]; }),
        1)
        << i;
  }
}
