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

// Branch-aware reads through query::VertexAccessor / query::EdgeAccessor on a session's BranchContext.

#include <algorithm>
#include <array>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <initializer_list>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <variant>
#include <vector>

#include <gtest/gtest.h>

#include "flags/run_time_configurable.hpp"
#include "glue/communication.hpp"
#include "memory/db_arena.hpp"
#include "query/db_accessor.hpp"
#include "query/edge_accessor.hpp"
#include "query/graph.hpp"
#include "query/path.hpp"
#include "query/procedure/mg_procedure_impl.hpp"
#include "query/typed_value.hpp"
#include "query/vertex_accessor.hpp"
#include "storage/v2/hops_limit.hpp"
#include "storage/v2/property_value.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "utils/memory.hpp"
#include "utils/on_scope_exit.hpp"
#include "utils/settings.hpp"
#include "versioning/branch_engine.hpp"
#include "versioning_delete_base.hpp"
#include "versioning_fixture.hpp"

using memgraph::tests::versioning_fixture::ExplainText;
using memgraph::tests::versioning_fixture::IntRows;
using memgraph::tests::versioning_fixture::PlanHasOperator;

namespace {

namespace mq = memgraph::query;
namespace ms = memgraph::storage;
namespace mv = memgraph::versioning;

using PropertyMap = std::map<ms::PropertyId, ms::PropertyValue>;

class VersioningReadBase : public VersioningGatedTest {
 protected:
  // Branch commit and scan teardown run on the test thread; give it the pool scope Interpreter::Commit gives it.
  const memgraph::memory::DbArenaScope arena_scope_{&db->Arena()};

  std::unique_ptr<mv::BranchContext> OpenTxn(ms::StorageAccessType type,
                                             std::optional<ms::IsolationLevel> isolation = std::nullopt) {
    return faker.interpreter.current_db_.branch()->Access(type, isolation);
  }

  ms::Storage *Main() { return db->storage(); }

  int64_t Int(const std::string &query) {
    auto rows = IntRows(faker, query);
    MG_ASSERT(rows.size() == 1 && rows[0].size() == 1, "expected one value from {}", query);
    return rows[0][0];
  }
};

class VersioningReadTest : public VersioningReadBase {
 protected:
  // One branch transaction on the session's branch, committed when `commit`, else rolled back.
  void InBranchTxn(const std::function<void(mv::BranchContext &)> &body, bool commit = true) {
    txn_ = OpenTxn(ms::WRITE);
    body(*txn_);
    if (commit) ASSERT_TRUE(txn_->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    txn_.reset();
  }

  static mq::DbAccessor BranchDba(mv::BranchContext &ctx) { return mq::DbAccessor{&ctx}; }

  // A branch-native edge from base vertex `from` (through its overlay) to `to`, as a query-layer write creates it.
  static ms::EdgeAccessor CreateEdgeFromBase(mv::BranchContext &ctx, int64_t from, ms::VertexAccessor to,
                                             ms::EdgeTypeId type) {
    auto overlay = ctx.VertexForWrite(ms::Gid::FromInt(from));
    MG_ASSERT(overlay.has_value());
    auto edge = ctx.CreateEdge(&*overlay, &to, type);
    MG_ASSERT(edge.has_value());
    return *edge;
  }

  static mq::VertexAccessor BaseVertexOn(mv::BranchContext &ctx, int64_t gid) {
    auto base_vertex = ctx.FindBaseVertex(ms::Gid::FromInt(gid));
    MG_ASSERT(base_vertex.has_value(), "no base vertex {}", gid);
    return mq::VertexAccessor{*base_vertex};
  }

  mq::VertexAccessor BranchVertex(int64_t gid) {
    MG_ASSERT(txn_ != nullptr, "no open branch transaction");
    return BaseVertexOn(*txn_, gid);
  }

  static void WriteProperty(mv::BranchContext &ctx, int64_t gid, ms::PropertyId pid, const ms::PropertyValue &value) {
    auto base_vertex = ctx.FindBaseVertex(ms::Gid::FromInt(gid));
    ASSERT_TRUE(base_vertex.has_value());
    ASSERT_TRUE(ctx.SetProperty(*base_vertex, pid, value).has_value());
  }

  static void ToggleLabel(mv::BranchContext &ctx, int64_t gid, ms::LabelId label, bool add) {
    auto base_vertex = ctx.FindBaseVertex(ms::Gid::FromInt(gid));
    ASSERT_TRUE(base_vertex.has_value());
    ASSERT_TRUE((add ? ctx.AddLabel(*base_vertex, label) : ctx.RemoveLabel(*base_vertex, label)).has_value());
  }

  static mq::EdgeAccessor BaseEdgeOn(mv::BranchContext &ctx, int64_t edge, int64_t from) {
    auto found = ctx.FindBaseEdge(ms::Gid::FromInt(edge), ms::Gid::FromInt(from));
    MG_ASSERT(found.has_value(), "no base edge {}", edge);
    return mq::EdgeAccessor{*found};
  }

  static void DeleteBaseEdge(mv::BranchContext &ctx, int64_t edge, int64_t from) {
    auto found = ctx.FindBaseEdge(ms::Gid::FromInt(edge), ms::Gid::FromInt(from));
    ASSERT_TRUE(found.has_value());
    ASSERT_TRUE(*DeleteBaseEdgeOn(ctx, *found));
  }

  ms::PropertyValue MainProperty(int64_t gid, ms::PropertyId pid) {
    auto acc = Main()->Access(ms::READ);
    auto vertex = acc->FindVertex(ms::Gid::FromInt(gid), ms::View::OLD);
    MG_ASSERT(vertex.has_value());
    return *vertex->GetProperty(pid, ms::View::OLD);
  }

  std::unique_ptr<mv::BranchContext> txn_;
};

std::vector<int64_t> EdgeGids(const mq::ExpandedEdges &edges) {
  std::vector<int64_t> gids;
  for (auto const &edge : edges) gids.push_back(edge.Gid().AsInt());
  return gids;
}

// One edge as an expansion charges it: its gid, type and far end (To for OUT, From for IN).
struct Candidate {
  int64_t gid;
  ms::EdgeTypeId type;
  int64_t far;
};

Candidate AsCandidate(const ms::EdgeAccessor &edge, ms::EdgeDirection direction) {
  auto const far = direction == ms::EdgeDirection::OUT ? edge.ToVertex() : edge.FromVertex();
  return {edge.Gid().AsInt(), edge.EdgeType(), far.Gid().AsInt()};
}

// `vertex`'s own adjacency as storage reads it at `view`.
std::vector<Candidate> StorageCandidates(const ms::VertexAccessor &vertex, ms::EdgeDirection direction, ms::View view) {
  auto const expanded = direction == ms::EdgeDirection::OUT ? vertex.OutEdges(view) : vertex.InEdges(view);
  MG_ASSERT(expanded.has_value());
  std::vector<Candidate> candidates;
  for (auto const &edge : expanded->edges) candidates.push_back(AsCandidate(edge, direction));
  return candidates;
}

// The branch's expansion of a base vertex against the contract. `candidates` are the edges it may visit, in order
// (the base's less the deleted ones, then the native edges; main's order unless a base edge was deleted). Each is
// charged a hop before the type and destination filters; budget 0 is no limit. Checked for no filter, each type of
// `types` and all of them.
void ExpectExpansion(const mq::VertexAccessor &vertex, ms::EdgeDirection direction,
                     const std::vector<Candidate> &candidates, const std::vector<ms::EdgeTypeId> &types,
                     std::initializer_list<uint64_t> budgets, const mq::VertexAccessor *destination = nullptr) {
  std::vector<std::vector<ms::EdgeTypeId>> filters{{}, types};
  for (auto const type : types) filters.push_back({type});
  for (auto const &filter : filters) {
    for (auto const budget : budgets) {
      SCOPED_TRACE("budget " + std::to_string(budget) + ", " + std::to_string(filter.size()) + " types");
      std::optional<ms::HopsLimit> limit;
      if (budget != 0) limit.emplace(budget);
      auto *const hops = limit ? &*limit : nullptr;
      auto const got = [&] {
        if (destination == nullptr) {
          return direction == ms::EdgeDirection::OUT ? vertex.OutEdges(ms::View::NEW, filter, hops)
                                                     : vertex.InEdges(ms::View::NEW, filter, hops);
        }
        return direction == ms::EdgeDirection::OUT ? vertex.OutEdges(ms::View::NEW, filter, *destination, hops)
                                                   : vertex.InEdges(ms::View::NEW, filter, *destination, hops);
      }();
      ASSERT_TRUE(got.has_value());
      auto const charged = budget == 0 ? candidates.size() : std::min<size_t>(budget, candidates.size());
      std::vector<int64_t> expected;
      for (size_t i = 0; i < charged; ++i) {
        auto const &candidate = candidates[i];
        if (!filter.empty() && !std::ranges::contains(filter, candidate.type)) continue;
        if (destination != nullptr && candidate.far != destination->Gid().AsInt()) continue;
        expected.push_back(candidate.gid);
      }
      EXPECT_EQ(EdgeGids(got->edges), expected);
      EXPECT_EQ(got->expanded_count, static_cast<int64_t>(charged));
      if (limit) EXPECT_EQ(limit->IsLimitReached(), budget < candidates.size());
    }
  }
}

// The Compact reads on a branch decode everything: they equal the plain reads and not the base object's own.
template <typename Accessor>
void ExpectCompactReadsMerge(const Accessor &accessor, ms::PropertyId changed, const ms::PropertyValue &changed_value,
                             ms::PropertyId kept, const ms::PropertyValue &kept_value) {
  EXPECT_EQ(*accessor.PropertiesCompact(ms::View::NEW), *accessor.Properties(ms::View::NEW));
  EXPECT_NE(*accessor.PropertiesCompact(ms::View::NEW), *accessor.impl_.PropertiesCompact(ms::View::NEW));
  EXPECT_EQ(*accessor.GetPropertyCompact(ms::View::NEW, changed), changed_value);
  EXPECT_EQ(*accessor.GetPropertyCompact(ms::View::NEW, kept), kept_value);
  EXPECT_NE(*accessor.GetPropertyCompact(ms::View::NEW, changed),
            *accessor.impl_.GetPropertyCompact(changed, ms::View::NEW));
}

}  // namespace

// A base vertex the branch wrote reads as its overlay merged over the base state through every accessor read.
TEST_F(VersioningReadTest, TouchedBaseVertexReadsMergeTheOverlay) {
  faker.Interpret("CREATE (:P {x: 1, y: 2})");
  auto const v = Int("MATCH (n:P) RETURN id(n)");
  Fork();

  auto const x = Main()->NameToProperty("x");
  auto const y = Main()->NameToProperty("y");
  auto const p = Main()->NameToLabel("P");
  auto const q = Main()->NameToLabel("Q");
  auto const long_text = ms::PropertyValue{std::string(200, 'a')};
  InBranchTxn([&](mv::BranchContext &ctx) {
    WriteProperty(ctx, v, x, long_text);
    ToggleLabel(ctx, v, q, true);
    ToggleLabel(ctx, v, p, false);
  });

  InBranchTxn(
      [&](mv::BranchContext &) {
        auto vertex = BranchVertex(v);
        EXPECT_EQ(*vertex.GetProperty(ms::View::NEW, x), long_text);
        EXPECT_EQ(*vertex.GetProperty(ms::View::NEW, y), ms::PropertyValue{2});
        EXPECT_EQ(*vertex.Properties(ms::View::NEW), (PropertyMap{{x, long_text}, {y, ms::PropertyValue{2}}}));
        EXPECT_GE(*vertex.GetPropertySize(x, ms::View::NEW), 200U);
        EXPECT_EQ(*vertex.Labels(ms::View::NEW), (ms::VertexKey{q}));
        EXPECT_TRUE(*vertex.HasLabel(ms::View::NEW, q));
        EXPECT_FALSE(*vertex.HasLabel(ms::View::NEW, p));
        EXPECT_TRUE(*vertex.HasAnyLabel(ms::View::NEW));
        ExpectCompactReadsMerge(vertex, x, long_text, y, ms::PropertyValue{2});
      },
      /*commit=*/false);
  EXPECT_EQ(MainProperty(v, x), ms::PropertyValue{1});
}

// A label check answers from the base unless the branch touched that very label: untouched labels of a touched vertex
// read as the base, touched ones as the overlay, and a label added in a later command is seen.
TEST_F(VersioningReadTest, HasLabelOnABranchReadsTheBaseForLabelsTheBranchNeverTouched) {
  faker.Interpret("CREATE (:User:L), (:User), (:User:Gone)");
  auto const x = Int("MATCH (n:User) WHERE NOT n:L AND NOT n:Gone RETURN id(n)");
  auto const y = Int("MATCH (n:L) RETURN id(n)");
  auto const z = Int("MATCH (n:Gone) RETURN id(n)");
  Fork();

  auto const user = Main()->NameToLabel("User");
  auto const l = Main()->NameToLabel("L");
  auto const gone = Main()->NameToLabel("Gone");
  auto const probe = Main()->NameToLabel("Probe");
  auto const later = Main()->NameToLabel("Later");
  auto const deleted_object = std::unexpected{ms::Error::DELETED_OBJECT};
  InBranchTxn([&](mv::BranchContext &ctx) {
    ToggleLabel(ctx, x, probe, true);
    ToggleLabel(ctx, y, l, false);
  });

  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto const vx = BranchVertex(x);
        auto const vy = BranchVertex(y);
        EXPECT_TRUE(*vx.HasLabel(ms::View::NEW, user));
        EXPECT_TRUE(*vx.HasLabel(ms::View::NEW, probe));
        EXPECT_FALSE(*vx.HasLabel(ms::View::NEW, l));
        EXPECT_TRUE(*vy.HasLabel(ms::View::NEW, user));
        EXPECT_FALSE(*vy.HasLabel(ms::View::NEW, l));

        ToggleLabel(ctx, x, later, true);
        EXPECT_TRUE(*BranchVertex(x).HasLabel(ms::View::NEW, later));
        EXPECT_FALSE(*BranchVertex(x).HasLabel(ms::View::OLD, later));

        ASSERT_TRUE(*DeleteBaseVertexOn(ctx, ms::Gid::FromInt(z), true));
        EXPECT_EQ(BranchVertex(z).HasLabel(ms::View::NEW, gone), deleted_object);
        EXPECT_EQ(BranchVertex(z).HasLabel(ms::View::NEW, user), deleted_object);
      },
      /*commit=*/false);
}

// A base edge the branch wrote reads merged out of its endpoint.
TEST_F(VersioningReadTest, BaseEdgeReadsMergeTheOverlay) {
  faker.Interpret("CREATE (:P {id: 1})-[:E {w: 1, z: 3}]->(:P {id: 2})");
  auto const v = Int("MATCH (n:P {id: 1}) RETURN id(n)");
  auto const u = Int("MATCH (n:P {id: 2}) RETURN id(n)");
  auto const e = Int("MATCH ()-[e:E]->() RETURN id(e)");
  Fork();

  auto const w = Main()->NameToProperty("w");
  auto const z = Main()->NameToProperty("z");
  auto const long_text = ms::PropertyValue{std::string(200, 'w')};
  InBranchTxn([&](mv::BranchContext &ctx) {
    auto base_edge = ctx.FindBaseEdge(ms::Gid::FromInt(e), ms::Gid::FromInt(v));
    ASSERT_TRUE(base_edge.has_value());
    ASSERT_TRUE(ctx.SetProperty(*base_edge, w, long_text).has_value());
  });

  InBranchTxn(
      [&](mv::BranchContext &) {
        auto out = BranchVertex(v).OutEdges(ms::View::NEW);
        ASSERT_TRUE(out.has_value());
        ASSERT_EQ(EdgeGids(out->edges), (std::vector<int64_t>{e}));
        auto const edge = out->edges[0];
        EXPECT_EQ(*edge.GetProperty(ms::View::NEW, w), long_text);
        EXPECT_EQ(*edge.GetProperty(ms::View::NEW, z), ms::PropertyValue{3});
        EXPECT_EQ(*edge.Properties(ms::View::NEW), (PropertyMap{{w, long_text}, {z, ms::PropertyValue{3}}}));
        EXPECT_GE(*edge.GetPropertySize(w, ms::View::NEW), 200U);
        ExpectCompactReadsMerge(edge, w, long_text, z, ms::PropertyValue{3});
        EXPECT_EQ(edge.To(), BranchVertex(u));
      },
      /*commit=*/false);
}

// A branch-native edge on a base vertex hangs off its branch-storage overlay, yet its endpoint reads as the base
// vertex, never the overlay; a base edge's endpoints stay main's.
TEST_F(VersioningReadTest, BranchNativeEdgesSurfaceTheirEndpointAsTheBaseVertex) {
  faker.Interpret("CREATE (:P {id: 1})-[:E]->(:P {id: 2})");
  auto const v = Int("MATCH (n:P {id: 1}) RETURN id(n)");
  Fork();

  auto const native_type = Main()->NameToEdgeType("N");
  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto overlay = ctx.VertexForWrite(ms::Gid::FromInt(v));
        ASSERT_TRUE(overlay.has_value());
        auto native = ctx.CreateVertex();
        ASSERT_TRUE(ctx.CreateEdge(&*overlay, &native, native_type).has_value());

        auto vertex = BranchVertex(v);
        mq::VertexAccessor const native_vertex{native};
        auto const typed = vertex.OutEdges(ms::View::NEW, {native_type});
        ASSERT_TRUE(typed.has_value());
        ASSERT_EQ(typed->edges.size(), 1U);
        auto const from = typed->edges[0].From();
        EXPECT_EQ(from, vertex);
        EXPECT_EQ(typed->edges[0].To(), native_vertex);
        EXPECT_TRUE(ctx.BaseIdentity(*overlay) == vertex.impl_);
        EXPECT_TRUE(ctx.BaseIdentity(vertex.impl_) == vertex.impl_) << "a base vertex is its own identity";
        EXPECT_TRUE(ctx.BaseIdentity(native) == native) << "so is a native vertex";

        auto const base_edges = vertex.OutEdges(ms::View::NEW, {Main()->NameToEdgeType("E")});
        ASSERT_TRUE(base_edges.has_value());
        ASSERT_EQ(base_edges->edges.size(), 1U);
        EXPECT_EQ(base_edges->edges[0].From(), vertex);

        // A native edge INTO the base vertex ends at the overlay, yet To() (live or deleted) is the base vertex.
        auto into_base = ctx.CreateEdge(&native, &*overlay, native_type);
        ASSERT_TRUE(into_base.has_value());
        mq::EdgeAccessor const live{*into_base};
        EXPECT_EQ(live.To(), vertex);
        EXPECT_EQ(live.From(), native_vertex);

        ASSERT_TRUE(ctx.DeleteEdge(&*into_base).has_value());
        mq::EdgeAccessor const deleted{*into_base};
        EXPECT_EQ(deleted.DeletedEdgeToVertex(), vertex);
        EXPECT_EQ(deleted.DeletedEdgeFromVertex(), native_vertex);
      },
      /*commit=*/false);
}

// A base vertex that gained native edges but never claimed (deleted) a base edge has its native edges charged after
// the base's.
TEST_F(VersioningReadTest, BaseVertexWithOnlyNativeEdgesAddedChargesNativeAndBaseEdgesTogether) {
  faker.Interpret("CREATE (h:Hub) WITH h UNWIND range(1, 10) AS i CREATE (h)-[:NEXT]->()");
  auto const hub = Int("MATCH (h:Hub) RETURN id(h)");
  Fork();

  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto overlay = ctx.VertexForWrite(ms::Gid::FromInt(hub));
        ASSERT_TRUE(overlay.has_value());
        auto native = ctx.CreateVertex();
        ASSERT_TRUE(ctx.CreateEdge(&*overlay, &native, Main()->NameToEdgeType("N")).has_value());

        auto const vertex = BranchVertex(hub);
        auto candidates = StorageCandidates(vertex.impl_, ms::EdgeDirection::OUT, ms::View::OLD);
        ASSERT_EQ(candidates.size(), 10U);
        auto const natives = StorageCandidates(*overlay, ms::EdgeDirection::OUT, ms::View::NEW);
        ASSERT_EQ(natives.size(), 1U);
        candidates.insert(candidates.end(), natives.begin(), natives.end());
        ExpectExpansion(vertex,
                        ms::EdgeDirection::OUT,
                        candidates,
                        {Main()->NameToEdgeType("N"), Main()->NameToEdgeType("NEXT")},
                        {0, 1, 4, 11, 12});
      },
      /*commit=*/false);
}

// An untouched (or label/property-only) base vertex expands as the base does for every type, hops and destination
// filter.
TEST_F(VersioningReadTest, UntouchedBaseVertexExpandsWithTypeDestinationAndHopsRules) {
  faker.Interpret("CREATE (h:Hub) WITH h UNWIND range(1, 6) AS i CREATE (h)-[:A]->(:T)");
  faker.Interpret("MATCH (h:Hub) UNWIND range(1, 4) AS j CREATE (h)-[:B]->(:T)");
  auto const hub = Int("MATCH (h:Hub) RETURN id(h)");
  Fork();

  auto const a = Main()->NameToEdgeType("A");
  auto const b = Main()->NameToEdgeType("B");
  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto const vertex = BranchVertex(hub);
        auto const candidates = StorageCandidates(vertex.impl_, ms::EdgeDirection::OUT, ms::View::OLD);
        ASSERT_EQ(candidates.size(), 10U);
        auto const dest = BranchVertex(candidates[7].far);
        auto const check = [&](const char *state) {
          SCOPED_TRACE(state);
          ExpectExpansion(vertex, ms::EdgeDirection::OUT, candidates, {a, b}, {0, 1, 6, 11});
          ExpectExpansion(vertex, ms::EdgeDirection::OUT, candidates, {a, b}, {0, 3, 9}, &dest);
          EXPECT_EQ(vertex.InEdges(ms::View::NEW)->edges.size(), 0U);
        };
        ASSERT_EQ(ctx.core().overlay_index().Find(ms::Gid::FromInt(hub)).overlay, nullptr);
        check("untouched");

        auto base_vertex = ctx.FindBaseVertex(ms::Gid::FromInt(hub));
        ASSERT_TRUE(base_vertex.has_value());
        ASSERT_TRUE(ctx.SetProperty(*base_vertex, Main()->NameToProperty("p"), ms::PropertyValue{1}).has_value());
        ASSERT_TRUE(ctx.AddLabel(*base_vertex, Main()->NameToLabel("Extra")).has_value());
        ASSERT_NE(ctx.core().overlay_index().Find(ms::Gid::FromInt(hub)).overlay, nullptr);
        check("label and property overlay");
      },
      /*commit=*/false);
}

// With a native edge attached and a base edge deleted, the merged list (base edges, then native) is charged per edge
// before the type or destination filter.
TEST_F(VersioningReadTest, MergedExpansionChargesHopsBeforeTheTypeAndDestinationFilters) {
  faker.Interpret("CREATE (h:Hub) WITH h UNWIND range(1, 5) AS i CREATE (h)-[:A]->(:T)");
  faker.Interpret("MATCH (h:Hub) UNWIND range(1, 5) AS j CREATE (h)-[:B]->(:T)");
  auto const hub = Int("MATCH (h:Hub) RETURN id(h)");
  auto const deleted_edge = Int("MATCH (:Hub)-[e:A]->() RETURN id(e) ORDER BY id(e) LIMIT 1");
  Fork();

  auto const a = Main()->NameToEdgeType("A");
  auto const b = Main()->NameToEdgeType("B");
  auto const n = Main()->NameToEdgeType("N");
  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto const hub_gid = ms::Gid::FromInt(hub);
        auto overlay = ctx.VertexForWrite(hub_gid);
        ASSERT_TRUE(overlay.has_value());
        auto native = ctx.CreateVertex();
        ASSERT_TRUE(ctx.CreateEdge(&*overlay, &native, a).has_value());
        ASSERT_TRUE(ctx.CreateEdge(&*overlay, &native, n).has_value());
        DeleteBaseEdge(ctx, deleted_edge, hub);

        auto const vertex = BranchVertex(hub);
        std::vector<Candidate> candidates;
        for (auto const &candidate : StorageCandidates(vertex.impl_, ms::EdgeDirection::OUT, ms::View::OLD)) {
          if (candidate.gid != deleted_edge) candidates.push_back(candidate);
        }
        auto const natives = StorageCandidates(*overlay, ms::EdgeDirection::OUT, ms::View::NEW);
        ASSERT_EQ(natives.size(), 2U) << "the two native edges";
        candidates.insert(candidates.end(), natives.begin(), natives.end());
        ASSERT_EQ(candidates.size(), 11U) << "9 base edges (one deleted), two native";
        ExpectExpansion(vertex, ms::EdgeDirection::OUT, candidates, {a, b, n}, {0, 1, 5, 11, 12});
        mq::VertexAccessor const native_vertex{native};
        ExpectExpansion(vertex, ms::EdgeDirection::OUT, candidates, {n}, {1, 2, 12}, &native_vertex);
      },
      /*commit=*/false);
}

// A base vertex whose only change is committed base-edge deletes (including a self-loop) expands in both directions to
// the visible edges in base order, deleted ones uncharged; kept edges read the branch's changes to the edge and its far
// vertex.
TEST_F(VersioningReadTest, BaseVertexWhoseOnlyChangeIsDeletedBaseEdgesExpandsWithoutThem) {
  faker.Interpret("CREATE (h:Hub) WITH h UNWIND range(1, 6) AS i CREATE (h)-[:A {p: 3}]->(:T)");
  faker.Interpret("MATCH (h:Hub) UNWIND range(1, 4) AS j CREATE (h)-[:B]->(:T)");
  faker.Interpret("MATCH (h:Hub) CREATE (h)-[:S]->(h)");
  auto const hub = Int("MATCH (h:Hub) RETURN id(h)");
  std::vector<int64_t> doomed;
  for (auto const &row : IntRows(faker, "MATCH (:Hub)-[e:A]->() RETURN id(e) ORDER BY id(e) LIMIT 2")) {
    doomed.push_back(row[0]);
  }
  doomed.push_back(Int("MATCH (:Hub)-[e:S]->(:Hub) RETURN id(e)"));
  doomed.push_back(Int("MATCH (:Hub)-[e:B]->() RETURN id(e) ORDER BY id(e) LIMIT 1"));
  auto const kept_a = IntRows(faker, "MATCH (:Hub)-[e:A]->(t) RETURN id(e), id(t) ORDER BY id(e) SKIP 2 LIMIT 1")[0];
  Fork();

  auto const a = Main()->NameToEdgeType("A");
  auto const b = Main()->NameToEdgeType("B");
  auto const p = Main()->NameToProperty("p");
  auto const marked = Main()->NameToLabel("Marked");
  InBranchTxn([&](mv::BranchContext &ctx) {
    for (auto const gid : doomed) DeleteBaseEdge(ctx, gid, hub);
    auto kept = ctx.FindBaseEdge(ms::Gid::FromInt(kept_a[0]), ms::Gid::FromInt(hub));
    ASSERT_TRUE(kept.has_value());
    ASSERT_TRUE(ctx.SetProperty(*kept, p, ms::PropertyValue{100}).has_value());
    ToggleLabel(ctx, kept_a[1], marked, true);
  });

  auto const is_doomed = [&](int64_t gid) { return std::ranges::contains(doomed, gid); };
  InBranchTxn(
      [&](mv::BranchContext &) {
        auto const vertex = BranchVertex(hub);
        auto const out_all = StorageCandidates(vertex.impl_, ms::EdgeDirection::OUT, ms::View::OLD);
        ASSERT_EQ(out_all.size(), 11U);
        for (auto const direction : {ms::EdgeDirection::OUT, ms::EdgeDirection::IN}) {
          std::vector<Candidate> visible;
          for (auto const &candidate : StorageCandidates(vertex.impl_, direction, ms::View::OLD)) {
            if (!is_doomed(candidate.gid)) visible.push_back(candidate);
          }
          ASSERT_EQ(visible.size(), direction == ms::EdgeDirection::OUT ? 7U : 0U);
          ExpectExpansion(vertex, direction, visible, {a, b}, {0, 1, 7, 8});
        }

        // The far endpoint drops a deleted in-edge and keeps the others.
        for (auto const &candidate : out_all) {
          if (candidate.far == hub) continue;
          EXPECT_EQ(BranchVertex(candidate.far).InEdges(ms::View::NEW)->edges.size(),
                    is_doomed(candidate.gid) ? 0U : 1U)
              << candidate.gid;
        }

        auto const kept_edges = vertex.OutEdges(ms::View::NEW, {a});
        ASSERT_TRUE(kept_edges.has_value());
        for (auto const &edge : kept_edges->edges) {
          bool const changed = edge.Gid().AsInt() == kept_a[0];
          EXPECT_EQ(*edge.GetProperty(ms::View::NEW, p), ms::PropertyValue{changed ? 100 : 3});
          EXPECT_EQ(*edge.To().HasLabel(ms::View::NEW, marked), changed);
        }
      },
      /*commit=*/false);
}

// An aborted delete leaves the edge's claimed entry in the overlay's adjacency, and an aborted native edge its own: the
// next reader counts neither as an edge, a degree or a hop.
TEST_F(VersioningReadTest, AnAbortedDeleteAndAnAbortedNativeEdgeLeaveNoEntryInTheExpansion) {
  faker.Interpret("CREATE (h:Hub) WITH h UNWIND range(1, 3) AS i CREATE (h)-[:R]->(:T)");
  auto const hub = Int("MATCH (h:Hub) RETURN id(h)");
  auto const doomed = Int("MATCH (:Hub)-[e:R]->() RETURN id(e) ORDER BY id(e) LIMIT 1");
  Fork();

  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        DeleteBaseEdge(ctx, doomed, hub);
        auto overlay = ctx.VertexForWrite(ms::Gid::FromInt(hub));
        ASSERT_TRUE(overlay.has_value());
        auto native = ctx.CreateVertex();
        ASSERT_TRUE(ctx.CreateEdge(&*overlay, &native, Main()->NameToEdgeType("N")).has_value());
      },
      /*commit=*/false);

  InBranchTxn(
      [&](mv::BranchContext &) {
        auto const vertex = BranchVertex(hub);
        for (auto const view : {ms::View::OLD, ms::View::NEW}) {
          EXPECT_EQ(*vertex.OutDegree(view), 3U);
          ms::HopsLimit limit{10};
          auto const expanded = vertex.OutEdges(view, {}, &limit);
          ASSERT_TRUE(expanded.has_value());
          EXPECT_EQ(expanded->edges.size(), 3U);
          EXPECT_EQ(expanded->expanded_count, 3) << "one hop per edge";
        }
      },
      /*commit=*/false);
}

// Expansion drops an edge by its delete's MVCC visibility: an uncommitted delete only for its own transaction (at
// NEW), a rolled-back one for no one, a committed one for later snapshots and read-committed readers. A native edge
// deleted after a snapshot began stays in that snapshot.
TEST_F(VersioningReadTest, ExpandDropsADeletedEdgeOnlyForReadersThatSeeItsDelete) {
  faker.Interpret("CREATE (h:Hub) WITH h UNWIND range(1, 3) AS i CREATE (h)-[:R]->(:T)");
  auto const hub = Int("MATCH (h:Hub) RETURN id(h)");
  auto const doomed_row = IntRows(faker, "MATCH (:Hub)-[e:R]->(t) RETURN id(e), id(t) ORDER BY id(e) LIMIT 1");
  ASSERT_EQ(doomed_row.size(), 1U);
  auto const doomed = doomed_row[0][0];
  auto const far = doomed_row[0][1];
  Fork();
  auto const r = Main()->NameToEdgeType("R");

  auto const edges_of = [&](mv::BranchContext &ctx, ms::View view) -> size_t {
    auto const expanded = BaseVertexOn(ctx, hub).OutEdges(view);
    EXPECT_TRUE(expanded.has_value());
    return expanded ? expanded->edges.size() : 0;
  };
  auto snapshot_owner = OpenTxn(ms::READ, ms::IsolationLevel::SNAPSHOT_ISOLATION);
  auto committed_owner = OpenTxn(ms::READ, ms::IsolationLevel::READ_COMMITTED);
  auto uncommitted_owner = OpenTxn(ms::READ, ms::IsolationLevel::READ_UNCOMMITTED);
  auto &snapshot = *snapshot_owner;
  auto &committed = *committed_owner;
  auto &uncommitted = *uncommitted_owner;

  {
    auto writer_owner = OpenTxn(ms::WRITE);
    auto &writer = *writer_owner;
    auto const far_vertex = BaseVertexOn(writer, far);
    EXPECT_EQ(EdgeGids(far_vertex.InEdges(ms::View::NEW)->edges), (std::vector<int64_t>{doomed}));
    EXPECT_EQ(edges_of(writer, ms::View::NEW), 3U) << "expanded before the delete";

    DeleteBaseEdge(writer, doomed, hub);
    EXPECT_EQ(edges_of(writer, ms::View::NEW), 2U);
    EXPECT_EQ(edges_of(writer, ms::View::OLD), 3U) << "its own delete is not visible before the command advances";
    auto const hub_typed = BaseVertexOn(writer, hub).OutEdges(ms::View::NEW, {r});
    ASSERT_TRUE(hub_typed.has_value());
    EXPECT_FALSE(std::ranges::contains(EdgeGids(hub_typed->edges), doomed));
    EXPECT_EQ(far_vertex.InEdges(ms::View::NEW, {r})->edges.size(), 0U) << "gone from the far end";
    EXPECT_EQ(*far_vertex.InDegree(ms::View::NEW), 0U);
    EXPECT_EQ(edges_of(snapshot, ms::View::NEW), 3U);
    EXPECT_EQ(edges_of(committed, ms::View::NEW), 3U);
    EXPECT_EQ(edges_of(uncommitted, ms::View::NEW), 2U) << "read uncommitted sees the delete in flight";
    writer.Abort();
  }
  EXPECT_EQ(edges_of(snapshot, ms::View::NEW), 3U) << "the delete was rolled back";
  EXPECT_EQ(edges_of(committed, ms::View::NEW), 3U);
  EXPECT_EQ(edges_of(uncommitted, ms::View::NEW), 3U);

  InBranchTxn([&](mv::BranchContext &ctx) { DeleteBaseEdge(ctx, doomed, hub); });
  EXPECT_EQ(edges_of(snapshot, ms::View::NEW), 3U) << "a snapshot older than the commit";
  EXPECT_EQ(edges_of(committed, ms::View::NEW), 2U) << "read committed";
  EXPECT_EQ(edges_of(uncommitted, ms::View::NEW), 2U);
  auto later_owner = OpenTxn(ms::READ, ms::IsolationLevel::SNAPSHOT_ISOLATION);
  EXPECT_EQ(edges_of(*later_owner, ms::View::NEW), 2U);
  EXPECT_EQ(BaseVertexOn(*later_owner, far).InEdges(ms::View::NEW, {r})->edges.size(), 0U) << "and from the far end";

  ms::Gid native_gid;
  InBranchTxn([&](mv::BranchContext &ctx) {
    auto overlay = ctx.VertexForWrite(ms::Gid::FromInt(hub));
    ASSERT_TRUE(overlay.has_value());
    auto native = ctx.CreateVertex();
    auto edge = ctx.CreateEdge(&*overlay, &native, Main()->NameToEdgeType("N"));
    ASSERT_TRUE(edge.has_value());
    native_gid = edge->Gid();
  });
  auto native_snapshot_owner = OpenTxn(ms::READ, ms::IsolationLevel::SNAPSHOT_ISOLATION);
  InBranchTxn([&](mv::BranchContext &ctx) {
    auto edge = ctx.FindCreatedEdge(native_gid, ms::Gid::FromInt(hub), ms::View::NEW);
    ASSERT_TRUE(edge.has_value());
    ASSERT_TRUE(ctx.DeleteEdge(&*edge).has_value());
  });
  EXPECT_EQ(edges_of(*native_snapshot_owner, ms::View::NEW), 3U) << "the two base edges and the native one";
  auto after_owner = OpenTxn(ms::READ, ms::IsolationLevel::SNAPSHOT_ISOLATION);
  EXPECT_EQ(edges_of(*after_owner, ms::View::NEW), 2U);
}

// The degree of a vertex the branch never touched, and of a branch-native one, is the storage's own count.
TEST_F(VersioningReadTest, DegreeOfAnUntouchedBaseVertexAndOfANativeVertexIsTheStockDegree) {
  faker.Interpret("CREATE (h:Hub) WITH h UNWIND range(1, 4) AS i CREATE (h)-[:R]->(:T)");
  auto const hub = Int("MATCH (h:Hub) RETURN id(h)");
  auto const far = Int("MATCH (:Hub)-[:R]->(t:T) RETURN id(t) LIMIT 1");
  auto const far_edge = Int("MATCH (:Hub)-[e:R]->(t:T) WHERE id(t) = " + std::to_string(far) + " RETURN id(e)");
  Fork();

  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto from = ctx.CreateVertex();
        auto to = ctx.CreateVertex();
        ASSERT_TRUE(ctx.CreateEdge(&from, &to, Main()->NameToEdgeType("N")).has_value());
        EXPECT_EQ(*mq::VertexAccessor{from}.OutDegree(ms::View::NEW), 1U);
        EXPECT_EQ(*mq::VertexAccessor{to}.InDegree(ms::View::NEW), 1U);
        EXPECT_EQ(*BaseVertexOn(ctx, hub).OutDegree(ms::View::NEW), 4U);
        EXPECT_EQ(*BaseVertexOn(ctx, hub).InDegree(ms::View::NEW), 0U);
        EXPECT_EQ(*BaseVertexOn(ctx, far).InDegree(ms::View::NEW), 1U);
      },
      /*commit=*/false);

  // A branched base vertex: the degree counts its base edges less the deleted ones plus the native ones.
  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto overlay = ctx.VertexForWrite(ms::Gid::FromInt(hub));
        ASSERT_TRUE(overlay.has_value());
        auto native = ctx.CreateVertex();
        ASSERT_TRUE(ctx.CreateEdge(&*overlay, &native, Main()->NameToEdgeType("N")).has_value());
        EXPECT_EQ(*BaseVertexOn(ctx, hub).OutDegree(ms::View::NEW), 5U) << "4 base edges and a native one";
        DeleteBaseEdge(ctx, far_edge, hub);
        EXPECT_EQ(*BaseVertexOn(ctx, hub).OutDegree(ms::View::NEW), 4U) << "a base edge deleted";
        EXPECT_EQ(*BaseVertexOn(ctx, hub).InDegree(ms::View::NEW), 0U);
        EXPECT_EQ(*BaseVertexOn(ctx, far).InDegree(ms::View::NEW), 0U) << "the far end loses the deleted in-edge";
        EXPECT_EQ(*mq::VertexAccessor{native}.InDegree(ms::View::NEW), 1U);
      },
      /*commit=*/false);

  // A base vertex deleted on the branch has no degree.
  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        ASSERT_TRUE(*DeleteBaseVertexOn(ctx, ms::Gid::FromInt(hub), true));
        auto const deleted_object = std::unexpected{ms::Error::DELETED_OBJECT};
        EXPECT_EQ(BaseVertexOn(ctx, hub).OutDegree(ms::View::NEW), deleted_object);
        EXPECT_EQ(BaseVertexOn(ctx, hub).InDegree(ms::View::NEW), deleted_object);
      },
      /*commit=*/false);
}

// After a base edge is deleted the branch lists the base edges in their order less the deleted one, then the native
// edges. Main's delete swaps the last edge into the hole, so this is where the branch's order intentionally differs.
TEST_F(VersioningReadTest, ExpansionOrderAfterABaseEdgeDeleteIsTheBaseOrderThenTheNativeEdges) {
  faker.Interpret("CREATE (h:Hub) WITH h UNWIND range(1, 4) AS i CREATE (h)-[:R]->(:T)");
  auto const hub = Int("MATCH (h:Hub) RETURN id(h)");
  std::vector<int64_t> base;
  for (auto const &row : IntRows(faker, "MATCH (:Hub)-[e:R]->() RETURN id(e) ORDER BY id(e)")) base.push_back(row[0]);
  ASSERT_EQ(base.size(), 4U);
  Fork();

  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto overlay = ctx.VertexForWrite(ms::Gid::FromInt(hub));
        ASSERT_TRUE(overlay.has_value());
        auto native = ctx.CreateVertex();
        ASSERT_TRUE(ctx.CreateEdge(&*overlay, &native, Main()->NameToEdgeType("N")).has_value());
        DeleteBaseEdge(ctx, base[1], hub);

        auto const vertex = BranchVertex(hub);
        std::vector<int64_t> stored;
        for (auto const &candidate : StorageCandidates(vertex.impl_, ms::EdgeDirection::OUT, ms::View::OLD)) {
          stored.push_back(candidate.gid);
        }
        ASSERT_EQ(stored, base) << "the base's own order";
        auto const native_gid = StorageCandidates(*overlay, ms::EdgeDirection::OUT, ms::View::NEW).at(0).gid;
        EXPECT_EQ(EdgeGids(vertex.OutEdges(ms::View::NEW)->edges),
                  (std::vector<int64_t>{base[0], base[2], base[3], native_gid}));
      },
      /*commit=*/false);
}

// With more deleted edges than the linear-search limit, the expansion still keeps exactly the rest and charges only
// them.
TEST_F(VersioningReadTest, AHubWithManyDeletedBaseEdgesExpandsTheKeptOnes) {
  faker.Interpret("CREATE (h:Hub) WITH h UNWIND range(1, 14) AS i CREATE (h)-[:R {i: i}]->(:T)");
  auto const hub = Int("MATCH (h:Hub) RETURN id(h)");
  std::vector<int64_t> all;
  for (auto const &row : IntRows(faker, "MATCH (:Hub)-[e:R]->() RETURN id(e) ORDER BY e.i")) all.push_back(row[0]);
  ASSERT_EQ(all.size(), 14U);
  Fork();
  std::vector<int64_t> kept;
  InBranchTxn([&](mv::BranchContext &ctx) {
    for (size_t i = 0; i < all.size(); ++i) {
      if (i % 7 == 3) {
        kept.push_back(all[i]);
        continue;
      }
      DeleteBaseEdge(ctx, all[i], hub);
    }
  });
  ASSERT_EQ(kept.size(), 2U);
  InBranchTxn(
      [&](mv::BranchContext &) {
        auto const vertex = BranchVertex(hub);
        EXPECT_EQ(EdgeGids(vertex.OutEdges(ms::View::NEW)->edges), kept);
        ms::HopsLimit limit{1};
        auto const limited = vertex.OutEdges(ms::View::NEW, {}, &limit);
        ASSERT_TRUE(limited.has_value());
        EXPECT_EQ(EdgeGids(limited->edges), (std::vector<int64_t>{kept[0]}));
        EXPECT_EQ(limited->expanded_count, 1) << "the deleted edges are not charged";
      },
      /*commit=*/false);
}

// The expansion reads the overlay in the direction being expanded (a native in-edge is no OUT native), and the
// destination filter takes the far end of that direction.
TEST_F(VersioningReadTest, ExpansionReadsTheOverlayInTheDirectionBeingExpanded) {
  faker.Interpret("CREATE (a:A)-[:R]->(b:B), (c:C)-[:R]->(b)");
  auto const a = Int("MATCH (n:A) RETURN id(n)");
  auto const b = Int("MATCH (n:B) RETURN id(n)");
  auto const c = Int("MATCH (n:C) RETURN id(n)");
  auto const kept = Int("MATCH (:A)-[e:R]->(:B) RETURN id(e)");
  auto const deleted_edge = Int("MATCH (:C)-[e:R]->(:B) RETURN id(e)");
  Fork();

  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto const native_type = Main()->NameToEdgeType("N");
        auto const r = Main()->NameToEdgeType("R");
        auto overlay_a = ctx.VertexForWrite(ms::Gid::FromInt(a));
        auto overlay_b = ctx.VertexForWrite(ms::Gid::FromInt(b));
        ASSERT_TRUE(overlay_a.has_value() && overlay_b.has_value());
        auto native = ctx.CreateVertex();
        ASSERT_TRUE(ctx.CreateEdge(&*overlay_a, &native, native_type).has_value());  // an out-edge of a
        ASSERT_TRUE(ctx.CreateEdge(&native, &*overlay_b, native_type).has_value());  // an in-edge of b
        DeleteBaseEdge(ctx, deleted_edge, c);                                        // c -> b, an in-edge of b

        auto const va = BranchVertex(a);
        auto const vb = BranchVertex(b);
        auto const vc = BranchVertex(c);
        mq::VertexAccessor const native_vertex{native};
        constexpr auto kOut = ms::EdgeDirection::OUT;
        constexpr auto kIn = ms::EdgeDirection::IN;

        auto out_of_a = StorageCandidates(*overlay_a, kOut, ms::View::NEW);
        ASSERT_EQ(out_of_a.size(), 1U);
        out_of_a.insert(out_of_a.begin(), {kept, r, b});
        ExpectExpansion(va, kOut, out_of_a, {native_type, r}, {0, 1, 2});
        EXPECT_EQ(va.InEdges(ms::View::NEW)->edges.size(), 0U);

        auto into_b = StorageCandidates(*overlay_b, kIn, ms::View::NEW);
        ASSERT_EQ(into_b.size(), 1U);
        into_b.insert(into_b.begin(), {kept, r, a});
        ExpectExpansion(vb, kIn, into_b, {native_type, r}, {0, 1, 2});
        EXPECT_EQ(vb.OutEdges(ms::View::NEW)->edges.size(), 0U) << "the native in-edge is no OUT edge";

        ExpectExpansion(vb, kIn, into_b, {r}, {0}, &va);
        ExpectExpansion(vb, kIn, into_b, {native_type}, {0}, &native_vertex);
        ExpectExpansion(vb, kIn, into_b, {r}, {0}, &vc);

        auto const merged = [&](const mq::VertexAccessor &vertex, ms::EdgeDirection direction) {
          auto const edges =
              direction == kOut ? ctx.OutEdges(vertex.impl_, ms::View::NEW) : ctx.InEdges(vertex.impl_, ms::View::NEW);
          std::vector<int64_t> gids;
          for (auto const &edge : *edges) gids.push_back(edge.Gid().AsInt());
          return gids;
        };
        EXPECT_EQ(EdgeGids(va.OutEdges(ms::View::NEW)->edges), merged(va, kOut)) << "the context's own expansion";
        EXPECT_EQ(EdgeGids(vb.InEdges(ms::View::NEW)->edges), merged(vb, kIn));
      },
      /*commit=*/false);
}

// A subgraph's expansion on a branch lists a branch-native edge and drops a branch-deleted base edge, and still keeps
// only the edges the subgraph holds.
TEST_F(VersioningReadTest, SubgraphExpansionOnABranchFollowsTheBranchAndTheSubgraphMembership) {
  faker.Interpret("CREATE (h:Hub) WITH h UNWIND range(1, 3) AS i CREATE (h)-[:R]->(:T)");
  auto const hub = Int("MATCH (h:Hub) RETURN id(h)");
  auto const rows = IntRows(faker, "MATCH (:Hub)-[e:R]->(t) RETURN id(e), id(t) ORDER BY id(e)");
  ASSERT_EQ(rows.size(), 3U);
  Fork();

  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto overlay = ctx.VertexForWrite(ms::Gid::FromInt(hub));
        ASSERT_TRUE(overlay.has_value());
        auto native = ctx.CreateVertex();
        ASSERT_TRUE(ctx.CreateEdge(&*overlay, &native, Main()->NameToEdgeType("N")).has_value());
        DeleteBaseEdge(ctx, rows[1][0], hub);

        auto const vertex = BranchVertex(hub);
        auto const merged = vertex.OutEdges(ms::View::NEW);
        ASSERT_TRUE(merged.has_value());
        ASSERT_EQ(merged->edges.size(), 3U) << "two kept base edges and the native one";

        // The subgraph holds the first and the deleted base edge and the native one, not the third.
        mq::Graph graph{mq::Graph::allocator_type{memgraph::utils::NewDeleteResource()}};
        graph.InsertEdge(BaseEdgeOn(ctx, rows[0][0], hub));
        graph.InsertEdge(BaseEdgeOn(ctx, rows[1][0], hub));
        std::optional<mq::EdgeAccessor> native_accessor;
        for (auto const &edge : merged->edges) {
          if (edge.Gid().AsInt() != rows[0][0] && edge.Gid().AsInt() != rows[2][0]) native_accessor.emplace(edge);
        }
        ASSERT_TRUE(native_accessor.has_value());
        graph.InsertEdge(*native_accessor);

        mq::SubgraphVertexAccessor const subgraph_hub{vertex, &graph};
        EXPECT_EQ(EdgeGids(subgraph_hub.OutEdges(ms::View::NEW)->edges),
                  (std::vector<int64_t>{rows[0][0], native_accessor->Gid().AsInt()}));
        auto const base_only = subgraph_hub.OutEdges(ms::View::NEW, {Main()->NameToEdgeType("R")});
        ASSERT_TRUE(base_only.has_value());
        EXPECT_EQ(EdgeGids(base_only->edges), (std::vector<int64_t>{rows[0][0]}));
        auto const native_only = subgraph_hub.OutEdges(ms::View::NEW, {native_accessor->EdgeType()});
        ASSERT_TRUE(native_only.has_value());
        EXPECT_EQ(EdgeGids(native_only->edges), (std::vector<int64_t>{native_accessor->Gid().AsInt()}));

        auto const in_of = [&](const mq::VertexAccessor &v) {
          return EdgeGids(mq::SubgraphVertexAccessor{v, &graph}.InEdges(ms::View::NEW)->edges);
        };
        EXPECT_EQ(in_of(BranchVertex(rows[0][1])), (std::vector<int64_t>{rows[0][0]}));
        EXPECT_TRUE(in_of(BranchVertex(rows[1][1])).empty()) << "branch-deleted";
        EXPECT_TRUE(in_of(BranchVertex(rows[2][1])).empty()) << "not in the subgraph";
        EXPECT_EQ(in_of(mq::VertexAccessor{native}), (std::vector<int64_t>{native_accessor->Gid().AsInt()}));
      },
      /*commit=*/false);
}

// The procedure API's IsDeleted on a base vertex reads the branch: true once the branch deleted it, false before.
TEST_F(VersioningReadTest, ProcedureVertexIsDeletedFollowsTheBranch) {
  faker.Interpret("CREATE (:A), (:B)");
  auto const a = Int("MATCH (n:A) RETURN id(n)");
  auto const b = Int("MATCH (n:B) RETURN id(n)");
  Fork();

  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        ASSERT_TRUE(*DeleteBaseVertexOn(ctx, ms::Gid::FromInt(a), true));
        auto const is_deleted = [&](int64_t gid) {
          mgp_vertex vertex{
              BranchVertex(gid), nullptr, mgp_vertex::allocator_type{memgraph::utils::NewDeleteResource()}};
          int result = -1;
          EXPECT_EQ(mgp_vertex_is_deleted(&vertex, &result), mgp_error::MGP_ERROR_NO_ERROR);
          return result;
        };
        EXPECT_EQ(is_deleted(a), 1);
        EXPECT_EQ(is_deleted(b), 0);
      },
      /*commit=*/false);
}

// A base vertex deleted in the open transaction fails every read, as do its base edges; its neighbour no longer
// expands to it. A branch-native vertex deleted in the transaction fails its own degree and adjacency reads.
TEST_F(VersioningReadTest, ReadsOfAVertexDeletedInTheTransactionFail) {
  faker.Interpret("CREATE (:A {p: 1})-[:R {p: 1}]->(:B {p: 1})");
  auto const a = Int("MATCH (n:A) RETURN id(n)");
  auto const b = Int("MATCH (n:B) RETURN id(n)");
  auto const e = Int("MATCH ()-[e:R]->() RETURN id(e)");
  Fork();

  auto const p = Main()->NameToProperty("p");
  auto const deleted_object = std::unexpected{ms::Error::DELETED_OBJECT};
  for (auto const [deleted, other] : std::array{std::pair{a, b}, std::pair{b, a}}) {
    InBranchTxn(
        [&](mv::BranchContext &ctx) {
          ASSERT_TRUE(*DeleteBaseVertexOn(ctx, ms::Gid::FromInt(deleted), true));

          auto const gone = BranchVertex(deleted);
          auto const label = *gone.impl_.Labels(ms::View::OLD);
          EXPECT_EQ(gone.GetProperty(ms::View::NEW, p), deleted_object);
          EXPECT_EQ(gone.GetPropertySize(p, ms::View::NEW), deleted_object);
          EXPECT_EQ(gone.Properties(ms::View::NEW), deleted_object);
          EXPECT_EQ(gone.Labels(ms::View::NEW), deleted_object);
          EXPECT_EQ(gone.HasLabel(ms::View::NEW, label[0]), deleted_object);
          EXPECT_EQ(gone.HasAnyLabel(ms::View::NEW), deleted_object);
          EXPECT_EQ(gone.InDegree(ms::View::NEW), deleted_object);
          EXPECT_EQ(gone.OutEdges(ms::View::NEW).error(), ms::Error::DELETED_OBJECT);
          EXPECT_EQ(gone.InEdges(ms::View::NEW).error(), ms::Error::DELETED_OBJECT);

          auto const survivor = BranchVertex(other);
          auto const out = survivor.OutEdges(ms::View::NEW);
          auto const in = survivor.InEdges(ms::View::NEW);
          ASSERT_TRUE(out.has_value() && in.has_value());
          EXPECT_EQ(out->edges.size() + in->edges.size(), 0U) << "the edge to the deleted vertex is gone";

          auto const edge = BaseEdgeOn(ctx, e, a);
          EXPECT_EQ(edge.GetProperty(ms::View::NEW, p), deleted_object);
          EXPECT_EQ(edge.GetPropertySize(p, ms::View::NEW), deleted_object);
          EXPECT_EQ(edge.Properties(ms::View::NEW), deleted_object);
        },
        /*commit=*/false);
  }

  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto native = ctx.CreateVertex();
        mq::VertexAccessor const vertex{native};
        EXPECT_EQ(*vertex.OutDegree(ms::View::NEW), 0U);
        ASSERT_TRUE(ctx.DeleteVertex(&native).has_value());
        EXPECT_EQ(vertex.OutDegree(ms::View::NEW), deleted_object);
        EXPECT_EQ(vertex.InDegree(ms::View::NEW), deleted_object);
      },
      /*commit=*/false);
}

// ReadPropertyValues on a branch accessor returns the branch's value per key (change, removal, base value, Null),
// honours the view, and fails on a deleted object.
TEST_F(VersioningReadTest, ReadPropertyValuesOnABranchReadsTheBranchStateOfEveryKey) {
  faker.Interpret("CREATE (:P {a: 1, b: 2, c: 3})-[:E {a: 1, b: 2, c: 3}]->(:P {a: 9})");
  auto const v = Int("MATCH (n:P {a: 1}) RETURN id(n)");
  auto const e = Int("MATCH ()-[e:E]->() RETURN id(e)");
  Fork();
  auto const a = Main()->NameToProperty("a");
  auto const b = Main()->NameToProperty("b");
  auto const c = Main()->NameToProperty("c");
  auto const absent = Main()->NameToProperty("absent");
  InBranchTxn([&](mv::BranchContext &ctx) {
    WriteProperty(ctx, v, a, ms::PropertyValue{100});
    WriteProperty(ctx, v, b, ms::PropertyValue{});
    auto base_edge = ctx.FindBaseEdge(ms::Gid::FromInt(e), ms::Gid::FromInt(v));
    ASSERT_TRUE(base_edge.has_value());
    ASSERT_TRUE(ctx.SetProperty(*base_edge, a, ms::PropertyValue{100}).has_value());
    ASSERT_TRUE(ctx.SetProperty(*base_edge, b, ms::PropertyValue{}).has_value());
  });

  auto const ordered = ms::OrderedPropertyPaths::FromPropertyIds(std::array{a, b, c, absent});
  auto const read = [&](auto const &accessor, ms::View view) {
    std::array<ms::PropertyValue, 4> out;
    EXPECT_TRUE(accessor.template ReadPropertyValues<ms::EmbeddingRead::Value>(ordered, out, view).has_value());
    return out;
  };
  auto const expect_state = [&](auto const &accessor, int64_t want_a) {
    auto const out = read(accessor, ms::View::NEW);
    EXPECT_EQ(out[0], ms::PropertyValue{want_a});
    EXPECT_EQ(out[1], ms::PropertyValue{}) << "a removed key reads Null";
    EXPECT_EQ(out[2], ms::PropertyValue{3});
    EXPECT_EQ(out[3], ms::PropertyValue{}) << "an absent key reads Null";
    for (std::size_t slot = 0; slot != out.size(); ++slot) {
      EXPECT_EQ(out[slot], *accessor.GetProperty(ms::View::NEW, ordered.paths()[slot][0])) << "slot " << slot;
    }
  };

  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto const vertex = BranchVertex(v);
        auto base_edge = ctx.FindBaseEdge(ms::Gid::FromInt(e), ms::Gid::FromInt(v));
        ASSERT_TRUE(base_edge.has_value());
        mq::EdgeAccessor const edge{*base_edge};
        expect_state(vertex, 100);
        expect_state(edge, 100);

        WriteProperty(ctx, v, a, ms::PropertyValue{200});
        ASSERT_TRUE(ctx.SetProperty(*base_edge, a, ms::PropertyValue{200}).has_value());
        EXPECT_EQ(read(vertex, ms::View::NEW)[0], ms::PropertyValue{200});
        EXPECT_EQ(read(vertex, ms::View::OLD)[0], ms::PropertyValue{100});
        EXPECT_EQ(read(edge, ms::View::NEW)[0], ms::PropertyValue{200});
        EXPECT_EQ(read(edge, ms::View::OLD)[0], ms::PropertyValue{100});
      },
      /*commit=*/false);

  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        ASSERT_TRUE(*DeleteBaseVertexOn(ctx, ms::Gid::FromInt(v), true));
        std::array<ms::PropertyValue, 4> out;
        auto const vertex_read =
            BranchVertex(v).ReadPropertyValues<ms::EmbeddingRead::Value>(ordered, out, ms::View::NEW);
        ASSERT_FALSE(vertex_read.has_value());
        EXPECT_EQ(vertex_read.error(), ms::Error::DELETED_OBJECT);
        auto const edge_read =
            BaseEdgeOn(ctx, e, v).ReadPropertyValues<ms::EmbeddingRead::Value>(ordered, out, ms::View::NEW);
        ASSERT_FALSE(edge_read.has_value());
        EXPECT_EQ(edge_read.error(), ms::Error::DELETED_OBJECT);
      },
      /*commit=*/false);
}

// A branched row the branch never wrote a requested key of reads the base's values, a key it wrote reads the branch's
// value, and a row it deleted reads DELETED_OBJECT even when no requested key was written.
TEST_F(VersioningReadTest, ReadPropertyValuesTakesTheBaseReadOnlyWhereNoKeyOrDeleteIsRecorded) {
  faker.Interpret("CREATE (:Q {k: 1, a: 1, b: 2, c: 3}), (:Q {k: 2, a: 1, b: 2, c: 3}), (:Q {k: 3, a: 1, b: 2, c: 3})");
  auto const x = Int("MATCH (n:Q {k: 1}) RETURN id(n)");
  auto const y = Int("MATCH (n:Q {k: 2}) RETURN id(n)");
  auto const z = Int("MATCH (n:Q {k: 3}) RETURN id(n)");
  Fork();
  auto const a = Main()->NameToProperty("a");
  auto const b = Main()->NameToProperty("b");
  auto const c = Main()->NameToProperty("c");
  auto const ordered = ms::OrderedPropertyPaths::FromPropertyIds(std::array{a, b});
  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        // X is branched through a key the read does not ask for, as a sibling's write would leave it.
        WriteProperty(ctx, x, c, ms::PropertyValue{30});
        WriteProperty(ctx, y, a, ms::PropertyValue{100});
        ASSERT_TRUE(*DeleteBaseVertexOn(ctx, ms::Gid::FromInt(z), true));

        auto const read = [&](int64_t gid) {
          std::array<ms::PropertyValue, 2> out;
          auto const result =
              BranchVertex(gid).ReadPropertyValues<ms::EmbeddingRead::Value>(ordered, out, ms::View::NEW);
          return std::pair{result, out};
        };
        auto const [x_result, x_out] = read(x);
        ASSERT_TRUE(x_result.has_value());
        EXPECT_EQ(x_out[0], ms::PropertyValue{1});
        EXPECT_EQ(x_out[1], ms::PropertyValue{2});
        // Fails if the gate ignores the per-key filter: the stock read would give the base's 1 for a.
        auto const [y_result, y_out] = read(y);
        ASSERT_TRUE(y_result.has_value());
        EXPECT_EQ(y_out[0], ms::PropertyValue{100});
        EXPECT_EQ(y_out[1], ms::PropertyValue{2});
        // Fails if the gate skips the delete probe: no requested key was written, so the stock read would answer.
        auto const [z_result, z_out] = read(z);
        ASSERT_FALSE(z_result.has_value());
        EXPECT_EQ(z_result.error(), ms::Error::DELETED_OBJECT);
      },
      /*commit=*/false);
}

// A row the branch wrote some of the requested keys of reads the branch's value in exactly those slots and the base's
// in the others, whichever slot the written key sits in.
TEST_F(VersioningReadTest, ReadPropertyValuesPatchesOnlyTheWrittenSlots) {
  faker.Interpret("CREATE (:Q {k: 1, a: 1, b: 2, c: 3}), (:Q {k: 2, a: 1, b: 2, c: 3}), (:Q {k: 3, a: 1, b: 2, c: 3})");
  auto const middle = Int("MATCH (n:Q {k: 1}) RETURN id(n)");
  auto const removed = Int("MATCH (n:Q {k: 2}) RETURN id(n)");
  auto const all = Int("MATCH (n:Q {k: 3}) RETURN id(n)");
  Fork();
  auto const a = Main()->NameToProperty("a");
  auto const b = Main()->NameToProperty("b");
  auto const c = Main()->NameToProperty("c");
  auto const ordered = ms::OrderedPropertyPaths::FromPropertyIds(std::array{a, b, c});
  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        WriteProperty(ctx, middle, b, ms::PropertyValue{20});
        WriteProperty(ctx, removed, c, ms::PropertyValue{});
        WriteProperty(ctx, all, a, ms::PropertyValue{10});
        WriteProperty(ctx, all, b, ms::PropertyValue{20});
        WriteProperty(ctx, all, c, ms::PropertyValue{30});

        auto const read = [&](int64_t gid) {
          std::array<ms::PropertyValue, 3> out;
          auto const result =
              BranchVertex(gid).ReadPropertyValues<ms::EmbeddingRead::Value>(ordered, out, ms::View::NEW);
          EXPECT_TRUE(result.has_value());
          return out;
        };
        // Fails on a wrong slot.
        auto const m = read(middle);
        EXPECT_EQ(m[0], ms::PropertyValue{1});
        EXPECT_EQ(m[1], ms::PropertyValue{20});
        EXPECT_EQ(m[2], ms::PropertyValue{3});
        // Fails if a removed key falls back to the base's value.
        auto const r = read(removed);
        EXPECT_EQ(r[0], ms::PropertyValue{1});
        EXPECT_EQ(r[1], ms::PropertyValue{2});
        EXPECT_TRUE(r[2].IsNull());
        auto const w = read(all);
        EXPECT_EQ(w[0], ms::PropertyValue{10});
        EXPECT_EQ(w[1], ms::PropertyValue{20});
        EXPECT_EQ(w[2], ms::PropertyValue{30});
      },
      /*commit=*/false);
}

// A value holding a base object contains a deleted one when the branch deleted or hid it, not when main deleted it
// after the fork.
TEST_F(VersioningReadTest, ContainsDeletedFollowsTheBranchAndNotMain) {
  faker.Interpret("CREATE (:A)-[:R]->(:B), (:C)-[:S]->(:D), (:Gone)");
  auto const a = Int("MATCH (n:A) RETURN id(n)");
  auto const b = Int("MATCH (n:B) RETURN id(n)");
  auto const c = Int("MATCH (n:C) RETURN id(n)");
  auto const gone = Int("MATCH (n:Gone) RETURN id(n)");
  auto const e = Int("MATCH ()-[e:R]->() RETURN id(e)");
  auto const f = Int("MATCH ()-[e:S]->() RETURN id(e)");
  Fork();

  {
    auto acc = Main()->Access(ms::WRITE);
    auto gone_vertex = acc->FindVertex(ms::Gid::FromInt(gone), ms::View::OLD);
    ASSERT_TRUE(gone_vertex.has_value());
    ASSERT_TRUE(acc->DeleteVertex(&*gone_vertex).has_value());
    auto c_vertex = acc->FindVertex(ms::Gid::FromInt(c), ms::View::OLD);
    ASSERT_TRUE(c_vertex.has_value());
    auto out = c_vertex->OutEdges(ms::View::OLD);
    ASSERT_TRUE(out.has_value() && out->edges.size() == 1);
    auto edge = out->edges[0];
    ASSERT_TRUE(acc->DeleteEdge(&edge).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto const contains_deleted = [](auto const &value) { return mq::TypedValue{value}.ContainsDeleted(); };
  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        EXPECT_FALSE(contains_deleted(BranchVertex(gone))) << "main's later delete is not the branch's";
        EXPECT_FALSE(contains_deleted(BaseEdgeOn(ctx, f, c))) << "nor is main's later edge delete";
        EXPECT_FALSE(contains_deleted(BranchVertex(a)));
        EXPECT_FALSE(contains_deleted(BaseEdgeOn(ctx, e, a)));

        ASSERT_TRUE(*DeleteBaseVertexOn(ctx, ms::Gid::FromInt(a), true));
        EXPECT_TRUE(contains_deleted(BranchVertex(a)));
        EXPECT_TRUE(contains_deleted(BaseEdgeOn(ctx, e, a))) << "an edge of a deleted vertex is deleted";
        EXPECT_FALSE(contains_deleted(BranchVertex(b)));
        EXPECT_TRUE(contains_deleted(
            mq::TypedValue{mq::TypedValue::TVector{mq::TypedValue{BranchVertex(b)}, mq::TypedValue{BranchVertex(a)}}}));
        EXPECT_TRUE(contains_deleted(mq::Path{BranchVertex(b), BaseEdgeOn(ctx, e, a), BranchVertex(a)}));
        EXPECT_FALSE(contains_deleted(mq::Path{BranchVertex(b)}));
      },
      /*commit=*/false);

  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto edge = ctx.FindBaseEdge(ms::Gid::FromInt(e), ms::Gid::FromInt(a));
        ASSERT_TRUE(edge.has_value());
        ASSERT_TRUE(*DeleteBaseEdgeOn(ctx, *edge));
        EXPECT_TRUE(contains_deleted(mq::EdgeAccessor{*edge})) << "an edge deleted on its own";
        EXPECT_FALSE(contains_deleted(BranchVertex(a)));
      },
      /*commit=*/false);
}

// One reader transaction keeps a single snapshot over all its reads while another session commits on the branch and
// main commits after the fork; the next transaction sees the branch's commit and still never main's.
TEST_F(VersioningReadTest, RepeatedReadsInOneBranchTransactionStaySnapshotStableAcrossCommits) {
  faker.Interpret("CREATE (:P {id: 1, x: 1})-[:E]->(:P {id: 2})");
  auto const v = Int("MATCH (n:P {id: 1}) RETURN id(n)");
  auto const u = Int("MATCH (n:P {id: 2}) RETURN id(n)");
  auto const e = Int("MATCH ()-[e:E]->() RETURN id(e)");
  Fork();
  auto const x = Main()->NameToProperty("x");
  auto const q = Main()->NameToLabel("Q");

  auto const expect_reads = [&](int64_t want_x, bool want_q) {
    for (auto const view : {ms::View::OLD, ms::View::NEW}) {
      auto vertex = BranchVertex(v);
      EXPECT_EQ(*vertex.GetProperty(view, x), ms::PropertyValue{want_x});
      EXPECT_EQ(*vertex.HasLabel(view, q), want_q);
      EXPECT_EQ(*vertex.OutDegree(view), 1U);
      auto const out = vertex.OutEdges(view);
      ASSERT_TRUE(out.has_value());
      ASSERT_EQ(EdgeGids(out->edges), (std::vector<int64_t>{e}));
      EXPECT_EQ(out->edges[0].To().Gid().AsInt(), u);
    }
  };

  txn_ = OpenTxn(ms::READ);
  expect_reads(1, false);
  expect_reads(1, false);

  {
    auto other_session = OpenTxn(ms::WRITE);
    WriteProperty(*other_session, v, x, ms::PropertyValue{2});
    ToggleLabel(*other_session, v, q, true);
    ASSERT_TRUE(other_session->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = Main()->Access(ms::WRITE);
    auto main_v = acc->FindVertex(ms::Gid::FromInt(v), ms::View::OLD);
    ASSERT_TRUE(main_v.has_value());
    ASSERT_TRUE(main_v->SetProperty(x, ms::PropertyValue{3}).has_value());
    auto later = acc->CreateVertex();
    ASSERT_TRUE(acc->CreateEdge(&*main_v, &later, Main()->NameToEdgeType("E")).has_value());
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  expect_reads(1, false);
  txn_.reset();

  InBranchTxn([&](mv::BranchContext &) { expect_reads(2, true); }, /*commit=*/false);
}

// A variable-length undirected expansion skips self-loops by IsCycleAt(i), which must say what At(i) is for every
// index of an expansion that merges native edges with base ones, in both directions.
TEST_F(VersioningReadTest, IsCycleAtAgreesWithEachEdgeOfAMergedExpansion) {
  faker.Interpret("CREATE (a:P {id: 1})-[:E]->(:P {id: 2}), (a)-[:S]->(a)");
  auto const a = Int("MATCH (n:P {id: 1}) RETURN id(n)");
  Fork();

  auto const native_type = Main()->NameToEdgeType("N");
  InBranchTxn([&](mv::BranchContext &ctx) {
    auto overlay = ctx.VertexForWrite(ms::Gid::FromInt(a));
    ASSERT_TRUE(overlay.has_value());
    auto native = ctx.CreateVertex();
    ASSERT_TRUE(ctx.CreateEdge(&*overlay, &native, native_type).has_value());
    ASSERT_TRUE(ctx.CreateEdge(&*overlay, &*overlay, native_type).has_value());
  });

  InBranchTxn(
      [&](mv::BranchContext &) {
        auto const vertex = BranchVertex(a);
        for (auto const [direction, edges, cycles] :
             {std::tuple{ms::EdgeDirection::OUT, 4U, 2U}, std::tuple{ms::EdgeDirection::IN, 2U, 2U}}) {
          auto const expanded =
              direction == ms::EdgeDirection::OUT ? vertex.OutEdges(ms::View::NEW) : vertex.InEdges(ms::View::NEW);
          ASSERT_TRUE(expanded.has_value());
          ASSERT_EQ(expanded->edges.size(), edges);
          unsigned found = 0;
          for (std::size_t i = 0; i != expanded->edges.size(); ++i) {
            EXPECT_EQ(expanded->edges.IsCycleAt(i), expanded->edges[i].IsCycle()) << "index " << i;
            found += expanded->edges.IsCycleAt(i) ? 1U : 0U;
          }
          EXPECT_EQ(found, cycles);
        }
      },
      /*commit=*/false);
}

namespace {
// Main has properties_on_edges off (light edges).
class VersioningReadNoEdgePropertiesTest : public VersioningReadBase {
 protected:
  // Before any data exists, so every edge main holds is a bare gid.
  void SetUp() override {
    VersioningReadBase::SetUp();
    db->storage()->config_.salient.items.properties_on_edges = false;
  }
};

}  // namespace

// With properties_on_edges off a branch-deleted edge, base or native, reads like main's (empty, Null, size 0, not
// deleted), and a later unrelated vertex delete must not turn those reads into DELETED_OBJECT.
TEST_F(VersioningReadNoEdgePropertiesTest, DeletedBaseEdgeReadsLikeMainBeforeAndAfterAnUnrelatedVertexDelete) {
  faker.Interpret("CREATE (:A)-[:T]->(:B), (:C)");
  auto const a = Int("MATCH (n:A) RETURN id(n)");
  auto const c = Int("MATCH (n:C) RETURN id(n)");
  auto const e = Int("MATCH ()-[e:T]->() RETURN id(e)");
  Fork();

  auto const prop = Main()->NameToProperty("p");
  auto txn = OpenTxn(ms::WRITE);
  auto &ctx = *txn;

  auto const expect_reads_like_main = [&](const mq::EdgeAccessor &edge, std::string_view when) {
    auto props = edge.Properties(ms::View::NEW);
    ASSERT_TRUE(props.has_value()) << when << ": Properties error " << static_cast<int>(props.error());
    EXPECT_TRUE(props->empty()) << when;
    auto value = edge.GetProperty(ms::View::NEW, prop);
    ASSERT_TRUE(value.has_value()) << when << ": GetProperty error " << static_cast<int>(value.error());
    EXPECT_TRUE(value->IsNull()) << when;
    auto size = edge.GetPropertySize(prop, ms::View::NEW);
    ASSERT_TRUE(size.has_value()) << when << ": GetPropertySize error " << static_cast<int>(size.error());
    EXPECT_EQ(*size, 0U) << when;
    EXPECT_FALSE(edge.IsDeleted()) << when;
    EXPECT_FALSE(mq::TypedValue{edge}.ContainsDeleted()) << when;
  };

  auto base_edge = ctx.FindBaseEdge(ms::Gid::FromInt(e), ms::Gid::FromInt(a));
  ASSERT_TRUE(base_edge.has_value());
  auto deleted = DeleteBaseEdgeOn(ctx, *base_edge);
  ASSERT_TRUE(deleted.has_value() && *deleted);
  mq::EdgeAccessor const branch_edge{*base_edge};
  expect_reads_like_main(branch_edge, "after the edge delete");

  auto gone = DeleteBaseVertexOn(ctx, ms::Gid::FromInt(c), true);
  ASSERT_TRUE(gone.has_value() && *gone);
  expect_reads_like_main(branch_edge, "after an unrelated vertex delete");

  auto native_from = ctx.CreateVertex();
  auto native_to = ctx.CreateVertex();
  auto native_edge = ctx.CreateEdge(&native_from, &native_to, Main()->NameToEdgeType("N"));
  ASSERT_TRUE(native_edge.has_value());
  ASSERT_TRUE(ctx.DeleteEdge(&*native_edge).has_value());
  expect_reads_like_main(mq::EdgeAccessor{*native_edge}, "a deleted native edge");
}

// A full scan on a branch is the base state (never main's later commits) joined with the branch's native vertices and
// without the vertices it deleted.
TEST_F(VersioningReadTest, BranchFullScanJoinsBaseAndNativeVerticesWithoutDeletedOnes) {
  faker.Interpret("CREATE (:K {i: 1}), (:K {i: 2})");
  auto const one = Int("MATCH (n:K {i: 1}) RETURN id(n)");
  Fork();
  EXPECT_EQ(Int("MATCH (n) RETURN count(n)"), 2);
  InBranchTxn([](mv::BranchContext &ctx) { ctx.CreateVertex(); });
  EXPECT_EQ(Int("MATCH (n) RETURN count(n)"), 3) << "a branch-native vertex joins the scan";

  faker.interpreter.current_db_.SetBranch(nullptr);
  faker.Interpret("CREATE (:K {i: 3})");
  Fork("c2");
  faker.interpreter.current_db_.SetBranch(nullptr);
  faker.Interpret("CREATE (:K {i: 4})");
  Attach(faker.interpreter.current_db_, "c2");
  EXPECT_EQ(Int("MATCH (n) RETURN count(n)"), 3) << "a post-fork main vertex must not leak";

  InBranchTxn(
      [&](mv::BranchContext &ctx) { ASSERT_TRUE(*DeleteBaseVertexOn(ctx, ms::Gid::FromInt(one), /*detach=*/true)); });
  EXPECT_EQ(Int("MATCH (n) RETURN count(n)"), 2) << "a vertex deleted on the branch leaves the scan";
  EXPECT_EQ(Int("MATCH (n) WHERE n.i = 1 RETURN count(n)"), 0);

  faker.interpreter.current_db_.SetBranch(nullptr);
  EXPECT_EQ(Int("MATCH (n) RETURN count(n)"), 4) << "main is untouched";
}

// A NEW view scan sees what its own transaction creates and deletes.
TEST_F(VersioningReadTest, NewViewVertexScanSeesTheTransactionsOwnCreatesAndDeletes) {
  faker.Interpret("CREATE (:K), (:K)");
  auto const first = Int("MATCH (n:K) RETURN min(id(n))");
  Fork();

  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto dba = BranchDba(ctx);
        auto const count_new = [&] {
          int64_t count = 0;
          for ([[maybe_unused]] auto vertex : dba.Vertices(ms::View::NEW)) ++count;
          return count;
        };
        EXPECT_EQ(count_new(), 2);
        ctx.CreateVertex();
        EXPECT_EQ(count_new(), 3) << "the transaction's own vertex";
        ASSERT_TRUE(*DeleteBaseVertexOn(ctx, ms::Gid::FromInt(first), /*detach=*/true));
        EXPECT_EQ(count_new(), 2) << "the transaction's own delete";
      },
      /*commit=*/false);
}

// Lookups by id (ScanAllById and the FROM-vertex edge lookup) resolve base and branch-native objects, and miss main's
// post-fork vertices and what the branch deleted. Edges by id alone: EdgeByIdNeverYieldsAnOverlay.
TEST_F(VersioningReadTest, IdLookupsResolveBaseAndNativeObjectsOnly) {
  faker.Interpret("CREATE (:S)-[:E]->(:A)");
  auto const s_gid = Int("MATCH (n:S) RETURN id(n)");
  auto const a_gid = Int("MATCH (n:A) RETURN id(n)");
  auto const base_edge = Int("MATCH ()-[e:E]->() RETURN id(e)");
  Fork();

  int64_t later_vertex = 0;
  {
    auto acc = Main()->Access(ms::WRITE);
    later_vertex = acc->CreateVertex().Gid().AsInt();
    ASSERT_TRUE(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  int64_t native_vertex = 0;
  int64_t native_edge = 0;
  InBranchTxn([&](mv::BranchContext &ctx) {
    auto native = ctx.CreateVertex();
    native_vertex = native.Gid().AsInt();
    native_edge = CreateEdgeFromBase(ctx, a_gid, native, Main()->NameToEdgeType("F")).Gid().AsInt();
  });

  auto const vertex_by_id = [&](int64_t gid) {
    return "MATCH (n) WHERE id(n) = " + std::to_string(gid) + " RETURN count(n)";
  };
  EXPECT_EQ(Int(vertex_by_id(a_gid)), 1);
  EXPECT_EQ(Int(vertex_by_id(native_vertex)), 1);
  EXPECT_EQ(Int(vertex_by_id(later_vertex)), 0);

  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto dba = BranchDba(ctx);
        auto const by_from = dba.FindEdge(ms::Gid::FromInt(base_edge), ms::Gid::FromInt(s_gid), ms::View::NEW);
        ASSERT_TRUE(by_from.has_value());
        EXPECT_TRUE(dba.FindEdge(ms::Gid::FromInt(native_edge), ms::Gid::FromInt(a_gid), ms::View::NEW).has_value())
            << "a native edge hangs off the base vertex's overlay";
        EXPECT_FALSE(dba.FindEdge(ms::Gid::FromInt(base_edge), ms::Gid::FromInt(a_gid), ms::View::NEW).has_value())
            << "only the FROM vertex's OUT adjacency is searched";

        ASSERT_TRUE(*DeleteBaseVertexOn(ctx, ms::Gid::FromInt(s_gid), /*detach=*/true));
        EXPECT_FALSE(dba.FindVertex(ms::Gid::FromInt(s_gid), ms::View::NEW).has_value());
        EXPECT_TRUE(dba.FindVertex(ms::Gid::FromInt(s_gid), ms::View::OLD).has_value());
        auto const found = dba.FindVertex(ms::Gid::FromInt(a_gid), ms::View::NEW);
        ASSERT_TRUE(found.has_value());
      },
      /*commit=*/false);
}

// Bolt encodes what the branch reads: the overlay-merged labels and properties, and a native edge's overlay endpoint as
// the base vertex's id.
TEST_F(VersioningReadTest, BoltEncodingOfBranchAccessorsReadsTheBranchView) {
  faker.Interpret("CREATE (:P {id: 1, x: 1})-[:E {w: 1}]->(:P {id: 2})");
  auto const v = Int("MATCH (n:P {id: 1}) RETURN id(n)");
  auto const e = Int("MATCH ()-[e:E]->() RETURN id(e)");
  Fork();

  auto const x = Main()->NameToProperty("x");
  auto const w = Main()->NameToProperty("w");
  int64_t native_edge = 0;
  InBranchTxn([&](mv::BranchContext &ctx) {
    WriteProperty(ctx, v, x, ms::PropertyValue{2});
    ToggleLabel(ctx, v, Main()->NameToLabel("Q"), true);
    auto base_edge = ctx.FindBaseEdge(ms::Gid::FromInt(e), ms::Gid::FromInt(v));
    ASSERT_TRUE(base_edge.has_value());
    ASSERT_TRUE(ctx.SetProperty(*base_edge, w, ms::PropertyValue{5}).has_value());
    native_edge = CreateEdgeFromBase(ctx, v, ctx.CreateVertex(), Main()->NameToEdgeType("N")).Gid().AsInt();
  });

  InBranchTxn([&](mv::BranchContext &) {
    auto const vertex_value =
        memgraph::glue::ToBoltValue(memgraph::query::TypedValue{BranchVertex(v)}, Main(), ms::View::NEW, nullptr);
    ASSERT_TRUE(vertex_value.has_value());
    auto const &vertex = vertex_value->ValueVertex();
    auto labels = vertex.labels;
    std::ranges::sort(labels);
    EXPECT_EQ(labels, (std::vector<std::string>{"P", "Q"}));
    EXPECT_EQ(vertex.properties.at("x").ValueInt(), 2);

    auto out = BranchVertex(v).OutEdges(ms::View::NEW);
    ASSERT_TRUE(out.has_value());
    ASSERT_EQ(out->edges.size(), 2U);
    for (auto const &edge : out->edges) {
      auto const bolt_value =
          memgraph::glue::ToBoltValue(memgraph::query::TypedValue{edge}, Main(), ms::View::NEW, nullptr);
      ASSERT_TRUE(bolt_value.has_value());
      auto const &bolt = bolt_value->ValueEdge();
      EXPECT_EQ(bolt.from.AsInt(), v);
      if (edge.Gid().AsInt() == e) {
        EXPECT_EQ(bolt.properties.at("w").ValueInt(), 5);
      } else {
        EXPECT_EQ(edge.Gid().AsInt(), native_edge);
        EXPECT_EQ(bolt.type, "N");
      }
    }
  });
}

// A subgraph's in-edges of an overlaid base vertex include a native in-edge, and an endpoint's labels are the branch's.
TEST_F(VersioningReadTest, SubgraphAdjacencyOnBranchIncludesNativeInEdgesAndBranchLabels) {
  faker.Interpret("CREATE (a:A {name: 'a'})-[:R1]->(b:B {name: 'b'}), (a)-[:R2]->(c:C {name: 'c'})");
  auto const a_gid = Int("MATCH (n:A) RETURN id(n)");
  auto const b_gid = Int("MATCH (n:B) RETURN id(n)");
  auto const c_gid = Int("MATCH (n:C) RETURN id(n)");
  Fork();

  InBranchTxn([&](mv::BranchContext &ctx) {
    auto c_overlay = ctx.VertexForWrite(ms::Gid::FromInt(c_gid));
    ASSERT_TRUE(c_overlay.has_value());
    CreateEdgeFromBase(ctx, b_gid, *c_overlay, Main()->NameToEdgeType("R3"));
    ToggleLabel(ctx, a_gid, Main()->NameToLabel("X"), true);
  });

  InBranchTxn([&](mv::BranchContext &ctx) {
    auto dba = BranchDba(ctx);
    auto const name = Main()->NameToProperty("name");
    std::map<std::string, mq::VertexAccessor> by_name;
    for (auto vertex : dba.Vertices(ms::View::NEW)) {
      by_name.emplace(vertex.GetProperty(ms::View::NEW, name)->ValueString(), vertex);
    }
    ASSERT_EQ(by_name.size(), 3U);

    mq::Graph full{memgraph::utils::NewDeleteResource()};
    for (auto const &[_, vertex] : by_name) {
      full.InsertVertex(vertex);
      for (auto const &edge : vertex.OutEdges(ms::View::NEW)->edges) full.InsertEdge(edge);
    }
    ASSERT_EQ(full.edges().size(), 3U);

    mq::SubgraphVertexAccessor const sc{by_name.at("c"), &full};
    auto const in_edges = sc.InEdges(ms::View::NEW)->edges;
    std::vector<std::string> types;
    for (auto const &edge : in_edges) types.push_back(dba.EdgeTypeToName(edge.EdgeType()));
    std::ranges::sort(types);
    EXPECT_EQ(types, (std::vector<std::string>{"R2", "R3"}));
    auto const native_only = sc.InEdges(ms::View::NEW, {dba.NameToEdgeType("R3")});
    ASSERT_TRUE(native_only.has_value());
    ASSERT_EQ(native_only->edges.size(), 1U);
    EXPECT_EQ(native_only->edges[0].From().Gid().AsInt(), b_gid);

    mq::SubgraphVertexAccessor const sa{by_name.at("a"), &full};
    auto const out_edges = sa.OutEdges(ms::View::NEW)->edges;
    ASSERT_EQ(out_edges.size(), 2U);
    for (auto const &edge : out_edges) {
      EXPECT_TRUE(*edge.From().HasLabel(ms::View::NEW, Main()->NameToLabel("X")));
    }
  });
}

// An edge by id alone resolves to the base edge, or to a branch-native one, and never to the branch storage's overlay
// of a base edge; ids that name nothing on the branch resolve to nothing.
TEST_F(VersioningReadTest, EdgeByIdNeverYieldsAnOverlay) {
  faker.Interpret("CREATE (:S {i: 1})-[:E {w: 1}]->(:A), (:S {i: 2})-[:E {w: 2}]->(:A)");
  auto const s1 = Int("MATCH (n:S {i: 1}) RETURN id(n)");
  auto const s2 = Int("MATCH (n:S {i: 2}) RETURN id(n)");
  auto const overlaid_edge = Int("MATCH (:S {i: 1})-[e:E]->() RETURN id(e)");
  auto const plain_edge = Int("MATCH (:S {i: 2})-[e:E]->() RETURN id(e)");
  Fork();

  auto const w = Main()->NameToProperty("w");
  int64_t native_edge = 0;
  InBranchTxn([&](mv::BranchContext &ctx) {
    auto base_edge = ctx.FindBaseEdge(ms::Gid::FromInt(overlaid_edge), ms::Gid::FromInt(s1));
    ASSERT_TRUE(base_edge.has_value());
    ASSERT_TRUE(ctx.SetProperty(*base_edge, w, ms::PropertyValue{10}).has_value());
    native_edge = CreateEdgeFromBase(ctx, s2, ctx.CreateVertex(), Main()->NameToEdgeType("F")).Gid().AsInt();
  });

  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto dba = BranchDba(ctx);
        auto const upper = std::max({overlaid_edge, plain_edge, native_edge}) + 10;
        for (int64_t gid = 0; gid <= upper; ++gid) {
          auto const found = dba.FindEdge(ms::Gid::FromInt(gid), ms::View::NEW);
          bool const expected = gid == overlaid_edge || gid == plain_edge || gid == native_edge;
          ASSERT_EQ(found.has_value(), expected) << "edge " << gid;
          if (!found) continue;
          EXPECT_EQ(found->Gid().AsInt(), gid);
          EXPECT_EQ(found->impl_.storage_ == &ctx.branch_storage(), gid == native_edge)
              << "only a native edge is the branch storage's own object (edge " << gid << ")";
        }
        EXPECT_EQ(*dba.FindEdge(ms::Gid::FromInt(overlaid_edge), ms::View::NEW)->GetProperty(ms::View::NEW, w),
                  ms::PropertyValue{10})
            << "found by id, read through the overlay";
      },
      /*commit=*/false);
}

// A main that keeps no edge objects (no properties on edges) answers an edge-by-id lookup with nothing; the branch
// answers the same, instead of walking every vertex's adjacency for it.
TEST_F(VersioningReadNoEdgePropertiesTest, EdgeByIdOnABranchAnswersAsMainDoes) {
  faker.Interpret("CREATE (:S)-[:E]->(:A)");
  auto const edge_gid = IntRows(faker, "MATCH ()-[e:E]->() RETURN id(e)").at(0).at(0);
  auto const edge_by_id = "MATCH ()-[e]->() WHERE id(e) = " + std::to_string(edge_gid) + " RETURN count(e)";
  auto const on_main = IntRows(faker, edge_by_id).at(0).at(0);
  Fork();
  ASSERT_TRUE(PlanHasOperator(ExplainText(faker, edge_by_id), "ScanAllByEdgeId"));
  EXPECT_EQ(IntRows(faker, edge_by_id).at(0).at(0), on_main);
  EXPECT_EQ(IntRows(faker, "MATCH ()-[e:E]->() RETURN count(e)").at(0).at(0), 1) << "the edge is on the branch";
}

// A branch's approximate count is main's at the fork plus native objects, not the branch storage's alone.
TEST_F(VersioningReadTest, ApproximateCountsOnABranchCoverTheBaseState) {
  faker.Interpret("UNWIND range(1, 20) AS i CREATE (:C {i: i})-[:R]->(:D)");
  auto const main_vertices = static_cast<int64_t>(Main()->Access(ms::READ)->ApproximateVertexCount());
  auto const main_edges = static_cast<int64_t>(Main()->Access(ms::READ)->ApproximateEdgeCount());
  ASSERT_EQ(main_vertices, 40);
  ASSERT_EQ(main_edges, 20);
  Fork();

  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto dba = BranchDba(ctx);
        EXPECT_EQ(dba.VerticesCount(), main_vertices);
        EXPECT_EQ(dba.EdgesCount(), main_edges);
      },
      /*commit=*/false);

  InBranchTxn([&](mv::BranchContext &ctx) {
    auto first = ctx.CreateVertex();
    auto second = ctx.CreateVertex();
    ASSERT_TRUE(ctx.CreateEdge(&first, &second, Main()->NameToEdgeType("N")).has_value());
  });
  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto dba = BranchDba(ctx);
        EXPECT_EQ(dba.VerticesCount(), main_vertices + 2);
        EXPECT_EQ(dba.EdgesCount(), main_edges + 1);
      },
      /*commit=*/false);
}

// An edge by id alone does not resolve once the branch deleted that base edge.
TEST_F(VersioningReadTest, EdgeByIdMissesABaseEdgeTheBranchDeleted) {
  faker.Interpret("CREATE (:S)-[:E]->(:A)");
  auto const s_gid = Int("MATCH (n:S) RETURN id(n)");
  auto const edge = Int("MATCH ()-[e:E]->() RETURN id(e)");
  Fork();

  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        EXPECT_TRUE(BranchDba(ctx).FindEdge(ms::Gid::FromInt(edge), ms::View::NEW).has_value());
      },
      /*commit=*/false);
  InBranchTxn([&](mv::BranchContext &ctx) { DeleteBaseEdge(ctx, edge, s_gid); });
  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        EXPECT_FALSE(BranchDba(ctx).FindEdge(ms::Gid::FromInt(edge), ms::View::NEW).has_value());
      },
      /*commit=*/false);
}

// Bolt encodes an edge's endpoints by the base vertices' ids, and a Path's vertices and edges in the branch view.
TEST_F(VersioningReadTest, BoltEncodingOfEdgeEndpointsAndPathsOnABranchReadsTheBranchView) {
  faker.Interpret("CREATE (:P {id: 1, x: 1})-[:E {w: 1}]->(:P {id: 2, x: 1})");
  auto const a = Int("MATCH (n:P {id: 1}) RETURN id(n)");
  auto const b = Int("MATCH (n:P {id: 2}) RETURN id(n)");
  auto const e = Int("MATCH ()-[e:E]->() RETURN id(e)");
  Fork();

  auto const x = Main()->NameToProperty("x");
  auto const w = Main()->NameToProperty("w");
  int64_t native_vertex = 0;
  InBranchTxn([&](mv::BranchContext &ctx) {
    WriteProperty(ctx, a, x, ms::PropertyValue{2});
    ToggleLabel(ctx, b, Main()->NameToLabel("Q"), true);
    auto base_edge = ctx.FindBaseEdge(ms::Gid::FromInt(e), ms::Gid::FromInt(a));
    ASSERT_TRUE(base_edge.has_value());
    ASSERT_TRUE(ctx.SetProperty(*base_edge, w, ms::PropertyValue{5}).has_value());
    auto native = ctx.CreateVertex();
    native_vertex = native.Gid().AsInt();
    CreateEdgeFromBase(ctx, a, native, Main()->NameToEdgeType("N"));
  });

  InBranchTxn(
      [&](mv::BranchContext &) {
        auto const va = BranchVertex(a);
        auto out = va.OutEdges(ms::View::NEW);
        ASSERT_TRUE(out.has_value());
        ASSERT_EQ(out->edges.size(), 2U);
        std::optional<mq::EdgeAccessor> base_edge;
        for (auto const &edge : out->edges) {
          auto const bolt_value = memgraph::glue::ToBoltValue(mq::TypedValue{edge}, Main(), ms::View::NEW, nullptr);
          ASSERT_TRUE(bolt_value.has_value());
          auto const &bolt = bolt_value->ValueEdge();
          EXPECT_EQ(bolt.from.AsInt(), a);
          EXPECT_EQ(bolt.to.AsInt(), edge.Gid().AsInt() == e ? b : native_vertex);
          if (edge.Gid().AsInt() == e) base_edge.emplace(edge);
        }
        ASSERT_TRUE(base_edge.has_value());

        mq::Path const path{va, *base_edge, BranchVertex(b)};
        auto const path_value = memgraph::glue::ToBoltValue(mq::TypedValue{path}, Main(), ms::View::NEW, nullptr);
        ASSERT_TRUE(path_value.has_value());
        auto const &bolt_path = path_value->ValuePath();
        ASSERT_EQ(bolt_path.vertices.size(), 2U);
        ASSERT_EQ(bolt_path.edges.size(), 1U);
        EXPECT_EQ(bolt_path.vertices[0].id.AsInt(), a);
        EXPECT_EQ(bolt_path.vertices[0].properties.at("x").ValueInt(), 2);
        EXPECT_EQ(bolt_path.vertices[1].id.AsInt(), b);
        auto labels = bolt_path.vertices[1].labels;
        std::ranges::sort(labels);
        EXPECT_EQ(labels, (std::vector<std::string>{"P", "Q"}));
        EXPECT_EQ(bolt_path.edges[0].id.AsInt(), e);
        EXPECT_EQ(bolt_path.edges[0].properties.at("w").ValueInt(), 5);
        ASSERT_EQ(bolt_path.indices.size(), 2U) << "edge, then vertex";
        EXPECT_EQ(bolt_path.indices[0], 1) << "the edge is traversed from a to b";
        EXPECT_EQ(bolt_path.indices[1], 1);
      },
      /*commit=*/false);
}

// Index stats on a branch are main's at the fork; counts for a key with no index are the whole branch's.
TEST_F(VersioningReadTest, IndexStatsAreMainsAtTheForkAndUnindexedKeyCountsAreTheWholeBranch) {
  faker.Interpret("CREATE INDEX ON :L");
  faker.Interpret("CREATE INDEX ON :L(i)");
  faker.Interpret("UNWIND range(1, 10) AS i CREATE (:L {i: i})-[:R]->(:M)");
  faker.Interpret("ANALYZE GRAPH");
  auto const label = Main()->NameToLabel("L");
  auto const props = std::array{ms::PropertyPath{Main()->NameToProperty("i")}};
  std::optional<ms::LabelIndexStats> main_label_stats;
  std::optional<ms::LabelPropertyIndexStats> main_prop_stats;
  {
    auto acc = Main()->Access(ms::READ);
    main_label_stats = acc->GetIndexStats(label);
    main_prop_stats = acc->GetIndexStats(label, props);
  }
  ASSERT_TRUE(main_label_stats.has_value());
  ASSERT_TRUE(main_prop_stats.has_value());
  Fork();

  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto dba = BranchDba(ctx);
        auto const label_stats = dba.GetIndexStats(label);
        ASSERT_TRUE(label_stats.has_value());
        EXPECT_EQ(*label_stats, *main_label_stats);
        auto const prop_stats = dba.GetIndexStats(label, props);
        ASSERT_TRUE(prop_stats.has_value());
        EXPECT_EQ(*prop_stats, *main_prop_stats);

        EXPECT_GT(dba.VerticesCount(), 0);
        EXPECT_EQ(dba.VerticesCount(Main()->NameToLabel("M")), dba.VerticesCount());
        EXPECT_GT(dba.EdgesCount(), 0);
        EXPECT_EQ(dba.EdgesCount(Main()->NameToEdgeType("R")), dba.EdgesCount());
      },
      /*commit=*/false);
}

// An edge main deleted after the fork is still on the branch, and resolves with its FROM vertex through the base-state
// adjacency.
TEST_F(VersioningReadTest, EdgeMainDeletedSinceTheForkIsFoundWithItsFromVertex) {
  faker.Interpret("CREATE (:S)-[:E]->(:A)");
  auto const s_gid = Int("MATCH (n:S) RETURN id(n)");
  auto const edge = Int("MATCH ()-[e:E]->() RETURN id(e)");
  Fork();
  faker.interpreter.current_db_.SetBranch(nullptr);
  faker.Interpret("MATCH ()-[e:E]->() DELETE e");
  Attach(faker.interpreter.current_db_, "b");

  EXPECT_EQ(Int("MATCH ()-[e:E]->() RETURN count(e)"), 1) << "the branch still has the edge";
  InBranchTxn(
      [&](mv::BranchContext &ctx) {
        auto dba = BranchDba(ctx);
        EXPECT_TRUE(dba.FindEdge(ms::Gid::FromInt(edge), ms::Gid::FromInt(s_gid), ms::View::NEW).has_value());
      },
      /*commit=*/false);
}

// Bolt encoding on a branch hides vector-indexed properties when the flag is on: the index metadata is read from the
// base object, not redirected to the branch.
TEST_F(VersioningReadTest, BoltEncodingOnABranchOmitsVectorIndexedPropertiesWhenFlagOn) {
  auto const settings_dir = std::filesystem::temp_directory_path() / "MG_tests_unit_versioning_read_omit_vector";
  std::filesystem::remove_all(settings_dir);
  memgraph::utils::Settings settings(settings_dir);
  memgraph::flags::run_time::Initialize(settings);
  memgraph::utils::OnScopeExit reset_flag{
      [&] { settings.SetValue("storage.omit_vector_index_properties_on_return", "false"); }};

  faker.Interpret(R"(CREATE VECTOR INDEX vi ON :V(emb) WITH CONFIG {"dimension": 2, "capacity": 10})");
  faker.Interpret(R"(CREATE VECTOR EDGE INDEX ei ON :T(emb) WITH CONFIG {"dimension": 2, "capacity": 10})");
  faker.Interpret("CREATE (:V {emb: [1.0, 2.0], title: 't'})-[:T {emb: [1.0, 2.0], title: 't'}]->(:W)");
  auto const v = Int("MATCH (n:V) RETURN id(n)");
  Fork();

  InBranchTxn(
      [&](mv::BranchContext &) {
        auto const vertex = BranchVertex(v);
        auto const out = vertex.OutEdges(ms::View::NEW);
        ASSERT_TRUE(out.has_value());
        ASSERT_EQ(out->edges.size(), 1U);
        for (bool const omit : {false, true}) {
          settings.SetValue("storage.omit_vector_index_properties_on_return", omit ? "true" : "false");
          auto const bolt_vertex = memgraph::glue::ToBoltValue(mq::TypedValue{vertex}, Main(), ms::View::NEW, nullptr);
          auto const bolt_edge =
              memgraph::glue::ToBoltValue(mq::TypedValue{out->edges[0]}, Main(), ms::View::NEW, nullptr);
          ASSERT_TRUE(bolt_vertex.has_value());
          ASSERT_TRUE(bolt_edge.has_value());
          EXPECT_EQ(bolt_vertex->ValueVertex().properties.contains("emb"), !omit) << "omit=" << omit;
          EXPECT_EQ(bolt_edge->ValueEdge().properties.contains("emb"), !omit) << "omit=" << omit;
          EXPECT_TRUE(bolt_vertex->ValueVertex().properties.contains("title"));
          EXPECT_TRUE(bolt_edge->ValueEdge().properties.contains("title"));
        }
      },
      /*commit=*/false);
}
