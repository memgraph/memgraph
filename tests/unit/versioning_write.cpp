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

// Branch vertex and edge writes and deletes through Cypher: isolation from main and siblings, read-your-writes,
// rollback and conflicts between sessions on one branch.

#include <cstdint>
#include <exception>
#include <map>
#include <string>
#include <typeinfo>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "memory/db_arena.hpp"
#include "query/db_accessor.hpp"
#include "query/exceptions.hpp"
#include "query/vertex_accessor.hpp"
#include "storage/v2/property_value.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "versioning/branch_engine.hpp"
#include "versioning_fixture.hpp"

using memgraph::tests::versioning_fixture::IntRows;
using memgraph::tests::versioning_fixture::Rows;
using memgraph::tests::versioning_fixture::SortedNames;
using memgraph::tests::versioning_fixture::ThrownMessage;

namespace {

namespace mq = memgraph::query;
namespace ms = memgraph::storage;
namespace mv = memgraph::versioning;

class VersioningWriteTest : public VersioningGatedTest {
 protected:
  // Branch commit and scan teardown run on the test thread; give it the pool scope Interpreter::Commit gives it.
  const memgraph::memory::DbArenaScope arena_scope_{&db->Arena()};

  void UseMain(InterpreterFaker &session) { session.interpreter.current_db_.SetBranch(nullptr); }

  void UseMain() { UseMain(faker); }

  void Use(InterpreterFaker &session, const std::string &name) {
    UseMain(session);
    Attach(session.interpreter.current_db_, name);
  }

  void Use(const std::string &name) { Use(faker, name); }

  // A write transaction on the branch `faker` is attached to.
  std::unique_ptr<mv::BranchContext> OpenWriteTxn() {
    auto const &branch = faker.interpreter.current_db_.branch();
    return branch->Access(ms::WRITE);
  }

  // A branch of main's current state; the session stays where it is.
  void CreateBranch(const std::string &name) {
    auto created = db->version_store()->CreateBranch(name);
    ASSERT_TRUE(created) << created.error();
  }
};

// Main has properties_on_edges off (light edges).
class VersioningWriteNoEdgePropertiesTest : public VersioningWriteTest {
 protected:
  // Before any data exists, so every edge main holds is a bare gid.
  void SetUp() override {
    VersioningWriteTest::SetUp();
    db->storage()->config_.salient.items.properties_on_edges = false;
  }
};

}  // namespace

// Property and label writes stay on the branch and leave the vertex's other state to the base; the same statement's
// RETURN reads the new value.
TEST_F(VersioningWriteTest, BranchPropertyAndLabelWritesStayOnTheBranch) {
  faker.Interpret("CREATE (:User {id: 1, age: 40, name: 'a'})");
  Fork();

  EXPECT_EQ(IntRows(faker, "MATCH (n {id: 1}) SET n.age = 99 RETURN n.age"), (Rows{{99}}));
  faker.Interpret("MATCH (n {id: 1}) SET n:VIP");
  auto stream = faker.Interpret("MATCH (n {id: 1}) RETURN n.age, labels(n), n.name");
  ASSERT_EQ(stream.GetResults().size(), 1U);
  const auto &row = stream.GetResults()[0];
  EXPECT_EQ(row[0].ValueInt(), 99);
  EXPECT_EQ(SortedNames(row[1]), (std::vector<std::string>{"User", "VIP"}));
  EXPECT_EQ(row[2].ValueString(), "a") << "an unchanged property reads the base state";

  UseMain();
  EXPECT_EQ(IntRows(faker, "MATCH (n {id: 1}) RETURN n.age, toInteger('VIP' IN labels(n))"), (Rows{{40, 0}}));
}

// Every edge property write on a base edge lands in the branch only: a sibling branch and main read the base value.
TEST_F(VersioningWriteTest, BranchEdgePropertyWritesStayOnTheBranch) {
  faker.Interpret(
      "CREATE (s:S)-[:R0 {w: 1, x: 7}]->(:A), (s)-[:R1 {w: 1, x: 7}]->(:A), (s)-[:R2 {w: 1, x: 7, z: 3}]->(:A), "
      "(s)-[:R3 {w: 1, x: 7}]->(:A)");
  CreateBranch("b2");
  Fork("b1");
  constexpr auto kRead =
      "MATCH ()-[r]->() RETURN coalesce(r.w, -1), coalesce(r.x, -1), coalesce(r.y, -1), coalesce(r.z, -1) "
      "ORDER BY type(r)";
  auto const base = Rows{{1, 7, -1, -1}, {1, 7, -1, -1}, {1, 7, -1, 3}, {1, 7, -1, -1}};

  EXPECT_EQ(IntRows(faker, "MATCH ()-[r:R0]->() SET r.w = 2 RETURN r.w"), (Rows{{2}})) << "RETURN reads the write";
  faker.Interpret("MATCH ()-[r:R1]->() REMOVE r.w");
  faker.Interpret("MATCH ()-[r:R2]->() SET r = {x: 1}");
  faker.Interpret("MATCH ()-[r:R3]->() SET r.w = null");
  faker.Interpret("MATCH ()-[r:R3]->() SET r += {y: 5}");
  EXPECT_EQ(IntRows(faker, kRead), (Rows{{2, 7, -1, -1}, {-1, 7, -1, -1}, {-1, 1, -1, -1}, {-1, 7, 5, -1}}));
  Use("b2");
  EXPECT_EQ(IntRows(faker, kRead), base) << "b2 must not see b1's edge writes";
  UseMain();
  EXPECT_EQ(IntRows(faker, kRead), base);
}

TEST_F(VersioningWriteTest, BranchWholeMapPropertyWriteOnBaseVertex) {
  faker.Interpret("CREATE (:A {x:1}), (:P {id: 1, p: 7, q: 8})");
  Fork();

  faker.Interpret("MATCH (n:A) SET n += {y: 2}");
  EXPECT_EQ(IntRows(faker, "MATCH (n:A) RETURN n.x, n.y"), (Rows{{1, 2}}));

  faker.Interpret("MATCH (n:P) SET n = {x: 1}");
  auto stream = faker.Interpret("MATCH (n:P) RETURN keys(n), n.x");
  ASSERT_EQ(stream.GetResults().size(), 1U);
  EXPECT_EQ(SortedNames(stream.GetResults()[0][0]), (std::vector<std::string>{"x"}));
  EXPECT_EQ(stream.GetResults()[0][1].ValueInt(), 1);

  UseMain();
  EXPECT_EQ(IntRows(faker, "MATCH (n:A) RETURN toInteger(n.y IS NULL)"), (Rows{{1}}));
  EXPECT_EQ(IntRows(faker, "MATCH (n:P) RETURN n.id, n.p, n.q, toInteger(n.x IS NULL)"), (Rows{{1, 7, 8, 1}}));
}

TEST_F(VersioningWriteTest, BranchNativeVertexCreateSetAndDelete) {
  faker.Interpret("CREATE (), ()");
  Fork();

  faker.Interpret("CREATE (:X {id:1})");
  faker.Interpret("MATCH (n:X) SET n.id = 2, n:Y");
  EXPECT_EQ(IntRows(faker, "MATCH (n:X:Y) RETURN n.id"), (Rows{{2}}));
  faker.Interpret("MATCH (n:X) DELETE n");
  EXPECT_EQ(IntRows(faker, "MATCH (n:X) RETURN count(n)"), (Rows{{0}}));

  UseMain();
  EXPECT_EQ(IntRows(faker, "MATCH (n) RETURN count(n)"), (Rows{{2}}));
}

// A DETACH DELETE and label and property removals on one branch leave a sibling untouched, and a
// re-add after a removal restores the value.
TEST_F(VersioningWriteTest, BranchDeletesAndRemovalsDoNotAffectUntouchedSibling) {
  faker.Interpret("CREATE (:K {i:1})-[:R]->(:K {i:2})-[:R]->(:K {i:3}), (:K:Z {i:4, p:7})");
  CreateBranch("b2");
  Fork("b1");

  faker.Interpret("MATCH (n:K {i:2}) DETACH DELETE n");
  faker.Interpret("MATCH (n:K {i:4}) REMOVE n:Z, n.p");
  EXPECT_EQ(IntRows(faker, "MATCH (n:K) RETURN count(n)"), (Rows{{3}}));
  EXPECT_EQ(IntRows(faker, "MATCH ()-[r:R]->() RETURN count(r)"), (Rows{{0}}));
  EXPECT_EQ(IntRows(faker, "MATCH (n:Z) RETURN count(n)"), (Rows{{0}}));
  EXPECT_EQ(IntRows(faker, "MATCH (n:K {i:4}) RETURN toInteger(n.p IS NULL)"), (Rows{{1}}));

  faker.Interpret("MATCH (n:K {i:4}) SET n:Z, n.p = 5");
  EXPECT_EQ(IntRows(faker, "MATCH (n:Z) RETURN n.p"), (Rows{{5}}));

  Use("b2");
  EXPECT_EQ(IntRows(faker, "MATCH (n:K) RETURN count(n)"), (Rows{{4}}));
  EXPECT_EQ(IntRows(faker, "MATCH (n:Z) RETURN n.p"), (Rows{{7}}));
  EXPECT_EQ(IntRows(faker, "MATCH (:K {i:1})-[r:R]->(m) RETURN m.i"), (Rows{{2}}));
  EXPECT_EQ(IntRows(faker, "MATCH (:K {i:3})<-[r:R]-(m) RETURN m.i"), (Rows{{2}}));
}

TEST_F(VersioningWriteTest, BranchDoubleDeleteIsNoOpNotCrash) {
  faker.Interpret("CREATE (:Iso {tag:1})");
  Fork();

  faker.Interpret("MATCH (n:Iso) DETACH DELETE n DELETE n");
  EXPECT_EQ(IntRows(faker, "MATCH (n:Iso) RETURN count(n)"), (Rows{{0}}));
}

TEST_F(VersioningWriteTest, BranchDeleteOfTheSameEdgeTwiceReportsItOnce) {
  faker.Interpret("CREATE (:A)-[:R]->(:B)");
  Fork();

  auto [stream, qid] = faker.Prepare("MATCH (:A)-[r:R]->(:B) DELETE r, r");
  faker.Pull(&stream);
  auto stats = stream.GetSummary().at("stats").ValueMap();
  EXPECT_EQ(stats["relationships-deleted"].ValueInt(), 1);
  EXPECT_EQ(IntRows(faker, "MATCH ()-[r:R]->() RETURN count(r)"), (Rows{{0}}));
}

TEST_F(VersioningWriteTest, BranchBaseVertexWriteInPeriodicCommitSubqueryStaysOnTheBranch) {
  faker.Interpret("CREATE (:K {v: 1}), (:K {v: 2})");
  Fork();

  faker.Interpret("MATCH (n:K) CALL (n) { SET n.v = n.v + 10 } IN TRANSACTIONS OF 1 ROWS");
  EXPECT_EQ(IntRows(faker, "MATCH (n:K) RETURN n.v ORDER BY n.v"), (Rows{{11}, {12}}));

  UseMain();
  EXPECT_EQ(IntRows(faker, "MATCH (n:K) RETURN n.v ORDER BY n.v"), (Rows{{1}, {2}}));
}

TEST_F(VersioningWriteTest, BranchDetachDeleteBaseVertexDeletesIncidentEdgesForNeighbours) {
  faker.Interpret("CREATE (:N {n:1})-[:R]->(:X)-[:S]->(:N {n:2})");
  Fork();

  faker.Interpret("MATCH (x:X) DETACH DELETE x");
  EXPECT_EQ(IntRows(faker, "MATCH (n:N) OPTIONAL MATCH (n)-[r]-() RETURN n.n, count(r) ORDER BY n.n"),
            (Rows{{1, 0}, {2, 0}}));

  UseMain();
  EXPECT_EQ(IntRows(faker, "MATCH (n:N) OPTIONAL MATCH (n)-[r]-() RETURN n.n, count(r) ORDER BY n.n"),
            (Rows{{1, 1}, {2, 1}}));
}

TEST_F(VersioningWriteTest, BranchPlainDeleteBaseVertexWithEdgesFailsLikeMain) {
  faker.Interpret("CREATE (:A)-[:R]->(:B)");
  Fork();

  ASSERT_THROW(faker.Interpret("MATCH (a:A) DELETE a"), mq::RemoveAttachedVertexException);
  ASSERT_THROW(faker.Interpret("MATCH (b:B) DELETE b"), mq::RemoveAttachedVertexException);
  EXPECT_EQ(IntRows(faker, "MATCH (a:A)-[:R]->(:B) RETURN count(a)"), (Rows{{1}}));

  faker.Interpret("MATCH (a:A)-[r:R]->(:B) DELETE r, a");
  auto stream = faker.Interpret("MATCH (n) RETURN labels(n)");
  ASSERT_EQ(stream.GetResults().size(), 1U);
  EXPECT_EQ(SortedNames(stream.GetResults()[0][0]), (std::vector<std::string>{"B"}));
  EXPECT_EQ(IntRows(faker, "MATCH ()-[r:R]->() RETURN count(r)"), (Rows{{0}}));
}

// An unlisted edge refuses the plain DELETE of its endpoint, even when another edge of it is listed; nothing is
// deleted.
TEST_F(VersioningWriteTest, BranchPlainDeleteOfBaseVertexWithAnUnlistedEdgeIsRefusedWholesale) {
  faker.Interpret("CREATE (a:A)-[:R]->(:B), (a)-[:S]->(:C)");
  Fork();

  ASSERT_THROW(faker.Interpret("MATCH (a:A)-[r:R]->(:B) DELETE r, a"), mq::RemoveAttachedVertexException);
  EXPECT_EQ(IntRows(faker, "MATCH (:A)-[r]->() RETURN count(r)"), (Rows{{2}}));
  EXPECT_EQ(IntRows(faker, "MATCH (n) RETURN count(n)"), (Rows{{3}}));
}

// A refused DELETE records no vertex delete, so reads keep the filter's fast path.
TEST_F(VersioningWriteTest, BranchRefusedPlainDeleteLeavesTheAnyVertexDeletedFlagClear) {
  faker.Interpret("CREATE (:A)-[:R]->(:B)");
  Fork();

  ASSERT_THROW(faker.Interpret("MATCH (a:A) DELETE a"), mq::RemoveAttachedVertexException);
  EXPECT_FALSE(faker.interpreter.current_db_.branch()->core()->change_filters().MayHaveAnyVertexDeleted());
}

// The refusal of a later node leaves the flag clear even though an earlier node of the same DELETE had no edges.
TEST_F(VersioningWriteTest, BranchRefusedMultiNodePlainDeleteLeavesTheAnyVertexDeletedFlagClear) {
  faker.Interpret("CREATE (:X), (:A)-[:R]->(:B)");
  Fork();

  ASSERT_THROW(faker.Interpret("MATCH (x:X), (a:A) DELETE x, a"), mq::RemoveAttachedVertexException);
  EXPECT_FALSE(faker.interpreter.current_db_.branch()->core()->change_filters().MayHaveAnyVertexDeleted());
}

TEST_F(VersioningWriteTest, BranchDetachDeleteOfDuplicateBaseVertexRowsDeletesItOnce) {
  faker.Interpret("CREATE (a:A)-[:R]->(:B), (a)-[:S]->(:C)");
  Fork();

  auto [stream, qid] = faker.Prepare("MATCH (a:A)-[]->() DETACH DELETE a");
  faker.Pull(&stream);
  auto stats = stream.GetSummary().at("stats").ValueMap();
  EXPECT_EQ(stats["nodes-deleted"].ValueInt(), 1);
  EXPECT_EQ(stats["relationships-deleted"].ValueInt(), 2);
  EXPECT_EQ(IntRows(faker, "MATCH (n) RETURN count(n)"), (Rows{{2}}));
}

TEST_F(VersioningWriteTest, BranchBaseSelfLoopDeleteNeedsItListedOrDetach) {
  faker.Interpret("CREATE (a:A)-[:L]->(a)");
  Fork();

  ASSERT_THROW(faker.Interpret("MATCH (a:A) DELETE a"), mq::RemoveAttachedVertexException);
  faker.Interpret("MATCH (a:A)-[l:L]->(a) DELETE l, a");
  EXPECT_EQ(IntRows(faker, "MATCH (n) RETURN count(n)"), (Rows{{0}}));
  UseMain();
  EXPECT_EQ(IntRows(faker, "MATCH (:A)-[l:L]->() RETURN count(l)"), (Rows{{1}}));

  Use("b");
  faker.Interpret("MATCH (a:A) DETACH DELETE a");
  EXPECT_EQ(IntRows(faker, "MATCH (n) RETURN count(n)"), (Rows{{0}}));
}

TEST_F(VersioningWriteTest, BranchDetachDeleteOfTwoBaseVerticesSharingAnEdgeReportsItOnce) {
  faker.Interpret("CREATE (:A)-[:R]->(:B)");
  Fork();

  auto [stream, qid] = faker.Prepare("MATCH (a:A), (b:B) DETACH DELETE a, b");
  faker.Pull(&stream);
  auto stats = stream.GetSummary().at("stats").ValueMap();
  EXPECT_EQ(stats["nodes-deleted"].ValueInt(), 2);
  EXPECT_EQ(stats["relationships-deleted"].ValueInt(), 1);
  EXPECT_EQ(IntRows(faker, "MATCH (n) RETURN count(n)"), (Rows{{0}}));
}

// A read of an edge through its DETACH-DELETEd endpoint in the same query raises; the seed stays.
TEST_F(VersioningWriteTest, BranchReadOfEdgeDeletedWithItsEndpointInSameQueryRaises) {
  faker.Interpret("CREATE (:A)-[:R {p: 1}]->(:B)");
  Fork();

  try {
    faker.Interpret("MATCH (a:A)-[e:R]->(:B) DETACH DELETE a RETURN e.p");
    FAIL() << "a read of an edge deleted earlier in the same query must raise";
  } catch (const mq::QueryRuntimeException &e) {
    EXPECT_THAT(e.what(), ::testing::HasSubstr("deleted object"));
  }
  EXPECT_EQ(IntRows(faker, "MATCH (:A)-[e:R]->(:B) RETURN e.p"), (Rows{{1}}));
}

// Writing an edge deleted earlier in the same query is main's silent no-op, so the edge stays deleted; a read of it
// afterwards raises main's error and aborts the statement, so the edge stays.
TEST_F(VersioningWriteTest, BranchWriteOfAnEdgeDeletedInTheSameQueryBehavesLikeMain) {
  struct Case {
    const char *write;
    const char *outcome;
    int64_t edges_left;
  };

  constexpr const char *kNoError = "<no exception>";
  constexpr const char *kDeletedRead = "Trying to get a property from a deleted object.";
  constexpr Case cases[] = {{"SET e.w = 2", kNoError, 0},
                            {"REMOVE e.w", kNoError, 0},
                            {"SET e = {w: 2}", kNoError, 0},
                            {"SET e += {w: 2}", kNoError, 0},
                            {"SET e.w = 2 RETURN e.w", kDeletedRead, 1}};

  int index = 0;
  for (const auto &c : cases) {
    SCOPED_TRACE(c.write);
    UseMain();
    faker.Interpret("MATCH (n) DETACH DELETE n");
    faker.Interpret("CREATE (:S)-[:E {w: 1}]->(:A)");
    Fork("b" + std::to_string(index++));
    auto const query = std::string{"MATCH (:S)-[e:E]->(:A) DELETE e "} + c.write;
    constexpr auto kEdges = "MATCH ()-[e:E]->() RETURN count(e)";

    EXPECT_EQ(ThrownMessage([&] { faker.Interpret(query); }), c.outcome);
    EXPECT_EQ(IntRows(faker, kEdges), (Rows{{c.edges_left}}));
    UseMain();
    EXPECT_EQ(IntRows(faker, kEdges), (Rows{{1}})) << "main keeps its edge";
    EXPECT_EQ(ThrownMessage([&] { faker.Interpret(query); }), c.outcome) << "main";
    EXPECT_EQ(IntRows(faker, kEdges), (Rows{{c.edges_left}})) << "main";
  }
}

// The procedure-facing InitProperties on a base edge, which Cypher never reaches.
TEST_F(VersioningWriteTest, ProcedureFacingInitPropertiesOnABaseEdge) {
  faker.Interpret("CREATE (:A)-[:R]->(:B)");
  auto const edge_gid = IntRows(faker, "MATCH ()-[e:R]->() RETURN id(e)")[0][0];
  Fork();

  auto const w = db->storage()->NameToProperty("w");
  {
    auto txn = OpenWriteTxn();
    auto &ctx = *txn;
    mq::DbAccessor dba{&ctx};
    auto edge = *dba.FindEdge(ms::Gid::FromInt(edge_gid), ms::View::NEW);
    std::map<ms::PropertyId, ms::PropertyValue> init{{w, ms::PropertyValue{5}}};
    ASSERT_TRUE(edge.InitProperties(init).value());
    EXPECT_EQ(*edge.GetProperty(ms::View::NEW, w), ms::PropertyValue{5});
    ASSERT_TRUE(ctx.PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  constexpr auto kRead = "MATCH ()-[e]->() RETURN coalesce(e.w, -1)";
  EXPECT_EQ(IntRows(faker, kRead), (Rows{{5}}));
  UseMain();
  EXPECT_EQ(IntRows(faker, kRead), (Rows{{-1}}));
}

// With main keeping no edge properties a branch refuses every write of them on its own edges, as main does, and the
// refused CREATE leaves no edge.
TEST_F(VersioningWriteNoEdgePropertiesTest, BranchEdgePropertyWritesAreRefused) {
  faker.Interpret("CREATE (:S)-[:E]->(:A)");
  Fork();
  faker.Interpret("MATCH (a:A) CREATE (a)-[:E2]->(:B)");

  // Each write on the branch's own edge E2 raises main's message for the same write on main's edge E.
  for (const char *write : {"SET e.w = 1", "SET e += {w: 1}", "SET e = {}"}) {
    SCOPED_TRACE(write);
    auto const on_branch = ThrownMessage([&] { faker.Interpret(std::string{"MATCH ()-[e:E2]->() "} + write); });
    UseMain();
    auto const on_main = ThrownMessage([&] { faker.Interpret(std::string{"MATCH ()-[e:E]->() "} + write); });
    Use("b");
    EXPECT_NE(on_main, "<no exception>");
    EXPECT_EQ(on_branch, on_main);
  }
  auto const create = std::string{"MATCH (a:A) CREATE (a)-[:E3 {w: 1}]->(:B)"};
  auto const on_branch = ThrownMessage([&] { faker.Interpret(create); });
  UseMain();
  auto const on_main = ThrownMessage([&] { faker.Interpret(create); });
  Use("b");
  EXPECT_NE(on_main, "<no exception>");
  EXPECT_EQ(on_branch, on_main);
  EXPECT_EQ(IntRows(faker, "MATCH ()-[e]->() RETURN count(e)"), (Rows{{2}})) << "the failed CREATE left no edge";
}

// The WITH makes the DELETE take effect before the CREATE.
TEST_F(VersioningWriteTest, BranchCreateEdgeOnVertexDeletedEarlierInTheStatementFailsLikeMain) {
  faker.Interpret("CREATE (:K {id: 1}), (:K {id: 2})");
  Fork();
  faker.Interpret("CREATE (:K {id: 3})");

  constexpr auto kRefusal = "Trying to create an edge on a deleted node.";
  for (const char *deleted : {"DELETE b", "DETACH DELETE b"}) {
    for (int const id : {2, 3}) {  // a base vertex, then a branch-native one
      auto const query =
          "MATCH (a:K {id: 1}), (b:K {id: " + std::to_string(id) + "}) " + deleted + " WITH a, b CREATE (a)-[:N]->(b)";
      SCOPED_TRACE(query);
      EXPECT_THAT(ThrownMessage([&] { faker.Interpret(query); }), ::testing::HasSubstr(kRefusal));
      EXPECT_EQ(IntRows(faker, "MATCH (n:K) RETURN n.id ORDER BY n.id"), (Rows{{1}, {2}, {3}}));
      EXPECT_EQ(IntRows(faker, "MATCH ()-[e]->() RETURN count(e)"), (Rows{{0}}));
    }
  }
  UseMain();
  EXPECT_THAT(ThrownMessage([&] {
                faker.Interpret("MATCH (a:K {id: 1}), (b:K {id: 2}) DELETE b WITH a, b CREATE (a)-[:N]->(b)");
              }),
              ::testing::HasSubstr(kRefusal))
      << "main refuses the same way";
}

// The first query binds the target in an earlier MATCH (s-t cursor); the second leaves it unbound (single-source).
// Both must see the overlaid vertex as one identity, so the 2-hop arm wins over the 3-hop one.
TEST_F(VersioningWriteTest, BranchShortestPathsAcrossOverlaidVertexHaveConsistentIdentity) {
  faker.Interpret(
      "CREATE (s:Chain {id: 1}), (m:Chain {id: 2}), (x:Chain {id: 5}), (y:Chain {id: 6}), (t:Chain {id: 4}), "
      "(s)-[:R]->(m), (s)-[:R]->(x), (x)-[:R]->(y), (y)-[:R]->(t)");
  Fork();

  faker.Interpret("MATCH (n:Chain {id: 2}) SET n.tag = 'cowd'");
  faker.Interpret("MATCH (m:Chain {id: 2}), (t:Chain {id: 4}) CREATE (m)-[:R]->(t)");

  for (const char *query :
       {"MATCH (a:Chain {id: 1}), (d:Chain {id: 4}) MATCH p = (a)-[*bfs..10]->(d) RETURN [x IN nodes(p) | x.id]",
        "MATCH p = (a:Chain {id: 1})-[*bfs..10]->(d:Chain {id: 4}) RETURN [x IN nodes(p) | x.id]"}) {
    auto stream = faker.Interpret(query);
    ASSERT_EQ(stream.GetResults().size(), 1U) << query;
    std::vector<int64_t> ids;
    for (const auto &v : stream.GetResults()[0][0].ValueList()) ids.push_back(v.ValueInt());
    EXPECT_EQ(ids, (std::vector<int64_t>{1, 2, 4})) << query;
  }
}

// An explicit transaction's edge writes roll back to the pre-transaction values, including an explicit null.
TEST_F(VersioningWriteTest, BranchEdgePropertyWritesRollBack) {
  faker.Interpret("CREATE (s:S)-[:R {w: 1, x: 2}]->(:A), (s)-[:Q {w: 1, x: 2}]->(:A)");
  Fork();
  faker.Interpret("MATCH ()-[r:R]->() SET r.w = null");
  constexpr auto kRead =
      "MATCH ()-[r]->() RETURN coalesce(r.w, -1), coalesce(r.x, -1), coalesce(r.y, -1) ORDER BY type(r)";
  auto const before = IntRows(faker, kRead);
  ASSERT_EQ(before, (Rows{{1, 2, -1}, {-1, 2, -1}}));

  for (const char *write : {"SET r.w = 5", "SET r.w = 5, r.y = 6", "SET r += {w: 5, x: 6}", "SET r = {w: 5, y: 7}"}) {
    SCOPED_TRACE(write);
    faker.Interpret("BEGIN");
    faker.Interpret(std::string{"MATCH ()-[r]->() "} + write);
    faker.Interpret("ROLLBACK");
    EXPECT_EQ(IntRows(faker, kRead), before);
  }
  UseMain();
  EXPECT_EQ(IntRows(faker, kRead), (Rows{{1, 2, -1}, {1, 2, -1}}));
}

// The single-object paths procedures use: a refused RemoveVertex, DetachRemoveVertex, and a second delete reading as
// a no-op (nullopt) rather than an empty result.
TEST_F(VersioningWriteTest, ProcedureFacingVertexDeletesOnABranch) {
  faker.Interpret("CREATE (:A {p: 1})-[:R]->(:B)");
  auto const a = IntRows(faker, "MATCH (n:A) RETURN id(n)")[0][0];
  auto const b = IntRows(faker, "MATCH (n:B) RETURN id(n)")[0][0];
  auto const edge_gid = IntRows(faker, "MATCH ()-[e:R]->() RETURN id(e)")[0][0];
  Fork();

  {
    auto txn = OpenWriteTxn();
    auto &ctx = *txn;
    mq::DbAccessor dba{&ctx};
    auto vertex = [&](int64_t gid) { return *dba.FindVertex(ms::Gid::FromInt(gid), ms::View::NEW); };

    auto attached = vertex(a);
    auto refused = dba.RemoveVertex(&attached);
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error(), ms::Error::VERTEX_HAS_EDGES);
    auto detached = dba.DetachRemoveVertex(&attached);
    ASSERT_TRUE(detached.has_value() && detached->has_value());
    EXPECT_EQ((*detached)->first.Gid().AsInt(), a);
    ASSERT_EQ((*detached)->second.size(), 1U);
    EXPECT_EQ((*detached)->second[0].Gid().AsInt(), edge_gid);

    EXPECT_FALSE(dba.DetachRemoveVertex(&attached)->has_value()) << "a second delete is a no-op";
    ASSERT_TRUE(ctx.PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  EXPECT_EQ(IntRows(faker, "MATCH (n) RETURN id(n)"), (Rows{{b}}));
  UseMain();
  EXPECT_EQ(IntRows(faker, "MATCH (n) RETURN count(n)"), (Rows{{2}}));
}

// A branch-native vertex detach-deleted twice in one transaction: the second call is a no-op, not an empty result.
TEST_F(VersioningWriteTest, BranchNativeVertexDetachDeletedTwiceIsNoOp) {
  Fork();

  auto txn = OpenWriteTxn();
  auto &ctx = *txn;
  mq::DbAccessor dba{&ctx};
  auto native = dba.InsertVertex();
  auto first = dba.DetachRemoveVertex(&native);
  ASSERT_TRUE(first.has_value() && first->has_value());
  auto second = dba.DetachRemoveVertex(&native);
  ASSERT_TRUE(second.has_value());
  EXPECT_FALSE(second->has_value());
}

// The summary stats count each deleted object once, including an edge between two deleted vertices.
TEST_F(VersioningWriteTest, BranchDetachDeleteCountsEachDeletedObjectOnce) {
  faker.Interpret("CREATE (:A)-[:R]->(:B)-[:S]->(:C)");
  Fork();

  auto [stream, qid] = faker.Prepare("MATCH (a:A), (b:B) DETACH DELETE a, b, a");
  faker.Pull(&stream);
  auto stats = stream.GetSummary().at("stats").ValueMap();
  EXPECT_EQ(stats["nodes-deleted"].ValueInt(), 2);
  EXPECT_EQ(stats["relationships-deleted"].ValueInt(), 2);
  EXPECT_EQ(IntRows(faker, "MATCH (n) RETURN count(n)"), (Rows{{1}}));

  UseMain();
  EXPECT_EQ(IntRows(faker, "MATCH ()-[r]->() RETURN count(r)"), (Rows{{2}}));
}

// The vertices and edges a branch delete returns are the base objects the caller holds, never their overlays.
TEST_F(VersioningWriteTest, BranchDetachDeleteReturnsBaseObjectsNotOverlays) {
  faker.Interpret("CREATE (a:A)-[:R]->(:B), (c:C)-[:S]->(:D)");
  Fork();
  auto const a_gid = ms::Gid::FromInt(IntRows(faker, "MATCH (n:A) RETURN id(n)")[0][0]);
  auto const c_gid = ms::Gid::FromInt(IntRows(faker, "MATCH (n:C) RETURN id(n)")[0][0]);
  auto const s_gid = ms::Gid::FromInt(IntRows(faker, "MATCH ()-[e:S]->() RETURN id(e)")[0][0]);
  auto const r_gid = ms::Gid::FromInt(IntRows(faker, "MATCH ()-[e:R]->() RETURN id(e)")[0][0]);

  auto txn = OpenWriteTxn();
  auto &ctx = *txn;
  auto native_from = ctx.VertexForWrite(a_gid);
  auto native_to = ctx.VertexForWrite(c_gid);
  ASSERT_TRUE(native_from.has_value() && native_to.has_value());
  auto const native_edge = ctx.CreateEdge(&*native_from, &*native_to, db->storage()->NameToEdgeType("N"));
  ASSERT_TRUE(native_edge.has_value());

  auto base_a = ctx.FindBaseVertex(a_gid);
  auto base_c = ctx.FindBaseVertex(c_gid);
  ASSERT_TRUE(base_a && base_c);
  auto base_s = ctx.ResolveEdge(s_gid, c_gid, ms::View::OLD);
  ASSERT_TRUE(base_s.has_value());
  ASSERT_FALSE(ctx.InBranchStorage(*base_a));
  ASSERT_FALSE(ctx.InBranchStorage(*base_s));

  auto deleted = ctx.DetachDelete({&*base_a}, {&*base_s}, /*detach=*/true);
  ASSERT_TRUE(deleted.has_value() && deleted->has_value());
  auto const &[vertices, edges] = **deleted;
  ASSERT_EQ(vertices.size(), 1U);
  EXPECT_EQ(vertices[0].Gid(), a_gid);
  EXPECT_FALSE(ctx.InBranchStorage(vertices[0])) << "the base vertex, not its overlay";
  ASSERT_EQ(edges.size(), 3U) << "base R, listed base S, native N";
  for (auto const &edge : edges) {
    if (edge.Gid() == r_gid || edge.Gid() == s_gid) {
      EXPECT_FALSE(ctx.InBranchStorage(edge)) << "base edge " << edge.Gid().AsInt() << " came back as its overlay";
    } else {
      EXPECT_EQ(edge.Gid(), native_edge->Gid());
      EXPECT_TRUE(ctx.InBranchStorage(edge));
    }
  }
}

// Writes to a base vertex deleted earlier in the transaction are refused, not applied to its overlay.
TEST_F(VersioningWriteTest, BranchVertexWriteOfAnEarlierDeletedBaseVertexIsRefused) {
  faker.Interpret("CREATE (:P {prop: 1})");
  Fork();

  auto txn = OpenWriteTxn();
  auto &ctx = *txn;
  mq::DbAccessor dba{&ctx};
  auto vertex = *dba.Vertices(ms::View::NEW).begin();
  auto const label = db->storage()->NameToLabel("X");
  auto const prop = db->storage()->NameToProperty("prop");

  auto deleted = dba.DetachRemoveVertex(&vertex);
  ASSERT_TRUE(deleted.has_value() && deleted->has_value());
  EXPECT_EQ(vertex.AddLabel(label).error(), ms::Error::DELETED_OBJECT);
  EXPECT_EQ(vertex.RemoveLabel(label).error(), ms::Error::DELETED_OBJECT);
  EXPECT_EQ(vertex.SetProperty(prop, ms::PropertyValue{2}).error(), ms::Error::DELETED_OBJECT);
  EXPECT_EQ(vertex.ClearProperties().error(), ms::Error::DELETED_OBJECT);
  std::map<ms::PropertyId, ms::PropertyValue> properties{{prop, ms::PropertyValue{3}}};
  EXPECT_EQ(vertex.InitProperties(properties).error(), ms::Error::DELETED_OBJECT);
  EXPECT_EQ(vertex.UpdateProperties(properties).error(), ms::Error::DELETED_OBJECT);
  EXPECT_FALSE(dba.DetachRemoveVertex(&vertex)->has_value()) << "a second delete is a no-op";
}

// DETACH DELETE of a vertex whose overlay holds native edges and earlier base-edge deletes: native edges go,
// visible base edges are deleted, earlier deletes stay, each edge counts once.
TEST_F(VersioningWriteTest, BranchDetachDeleteOfABaseVertexWithNativeEdgesAndEarlierBaseEdgeDeletes) {
  faker.Interpret("CREATE (a:A)-[:R {k: 1}]->(:B), (a)-[:R {k: 2}]->(:B), (a)-[:R {k: 3}]->(:B), (:C)");
  Fork();
  auto const type = db->storage()->NameToEdgeType("N");
  auto const a = IntRows(faker, "MATCH (n:A) RETURN id(n)")[0][0];
  auto const c = IntRows(faker, "MATCH (n:C) RETURN id(n)")[0][0];

  faker.Interpret("MATCH (:A)-[r:R {k: 1}]->() DELETE r");
  {
    auto txn = OpenWriteTxn();
    auto &ctx = *txn;
    auto from = ctx.VertexForWrite(ms::Gid::FromInt(a));
    auto to = ctx.VertexForWrite(ms::Gid::FromInt(c));
    ASSERT_TRUE(from.has_value() && to.has_value());
    ASSERT_TRUE(ctx.CreateEdge(&*from, &*to, type).has_value());
    ASSERT_TRUE(ctx.CreateEdge(&*to, &*from, type).has_value());
    ASSERT_TRUE(ctx.PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  ASSERT_THROW(faker.Interpret("MATCH (a:A) DELETE a"), mq::RemoveAttachedVertexException);
  ASSERT_THROW(faker.Interpret("MATCH (c:C) DELETE c"), mq::RemoveAttachedVertexException) << "only native edges";

  auto [stream, qid] = faker.Prepare("MATCH (a:A) DETACH DELETE a");
  faker.Pull(&stream);
  auto stats = stream.GetSummary().at("stats").ValueMap();
  EXPECT_EQ(stats["nodes-deleted"].ValueInt(), 1);
  EXPECT_EQ(stats["relationships-deleted"].ValueInt(), 4) << "two base edges and the two native ones";
  EXPECT_EQ(IntRows(faker, "MATCH ()-[r]->() RETURN count(r)"), (Rows{{0}}));
  EXPECT_EQ(IntRows(faker, "MATCH (n:B) RETURN count(n)"), (Rows{{3}}));
  EXPECT_EQ(IntRows(faker, "MATCH (:B)<-[r]-() RETURN count(r)"), (Rows{{0}})) << "the neighbours lost their edges";
}

// A base vertex and a native one joined by a native edge, deleted in one statement: both and the edge go, once.
TEST_F(VersioningWriteTest, BranchDetachDeleteOfABaseVertexAndANativeVertexJoinedByANativeEdge) {
  faker.Interpret("CREATE (:A)");
  Fork();
  faker.Interpret("CREATE (:N)");
  auto const a = IntRows(faker, "MATCH (n:A) RETURN id(n)")[0][0];
  auto const n = IntRows(faker, "MATCH (n:N) RETURN id(n)")[0][0];
  {
    auto txn = OpenWriteTxn();
    auto &ctx = *txn;
    auto from = ctx.VertexForWrite(ms::Gid::FromInt(a));
    auto to = ctx.VertexForWrite(ms::Gid::FromInt(n));
    ASSERT_TRUE(from.has_value() && to.has_value());
    ASSERT_TRUE(ctx.CreateEdge(&*from, &*to, db->storage()->NameToEdgeType("E")).has_value());
    ASSERT_TRUE(ctx.PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }

  auto [stream, qid] = faker.Prepare("MATCH (a:A), (n:N) DETACH DELETE a, n");
  faker.Pull(&stream);
  auto stats = stream.GetSummary().at("stats").ValueMap();
  EXPECT_EQ(stats["nodes-deleted"].ValueInt(), 2);
  EXPECT_EQ(stats["relationships-deleted"].ValueInt(), 1);
  EXPECT_EQ(IntRows(faker, "MATCH (n) RETURN count(n)"), (Rows{{0}}));
  EXPECT_EQ(IntRows(faker, "MATCH ()-[r]->() RETURN count(r)"), (Rows{{0}}));

  UseMain();
  EXPECT_EQ(IntRows(faker, "MATCH (n) RETURN count(n)"), (Rows{{1}}));
}

// Sessions on one branch share its branch storage; A = faker, B = faker2, interleaved on one thread.
class VersioningMultiSessionTest : public VersioningWriteTest {
 protected:
  InterpreterFaker faker2{&interpreter_context, db};

  void TearDown() override {
    // faker2 is destroyed before the base members; do not leave the context pointing at its auth checker.
    interpreter_context.auth_checker = &faker.auth_checker;
    VersioningWriteTest::TearDown();
  }

  static constexpr const char *kReadAll = "MATCH (n:K) RETURN n.id, n.v ORDER BY n.id";
};

namespace {
// `a` runs a_write, then `b` runs b_write, in overlapping explicit transactions; both are rolled back. Returns the type
// name of what b's write raised, or "" on success.
std::string OverlappingWriteOutcome(InterpreterFaker &a, InterpreterFaker &b, const std::string &a_write,
                                    const std::string &b_write) {
  a.Interpret("BEGIN");
  b.Interpret("BEGIN");
  a.Interpret(a_write);
  std::string outcome;
  try {
    b.Interpret(b_write);
  } catch (const std::exception &e) {
    outcome = typeid(e).name();
  }
  b.Interpret("ROLLBACK");
  a.Interpret("ROLLBACK");
  return outcome;
}
}  // namespace

// Overlapping writes on the same base vertex or edge conflict as on main; the losing transactions leave nothing behind.
TEST_F(VersioningMultiSessionTest, OverlappingWritesConflictLikeMain) {
  faker.Interpret("CREATE (:K {id:1, v:10}), (:K {id:2, v:20}), (:A)-[:R {w:1, x:2}]->(:B)");
  CreateBranch("b");

  struct Case {
    const char *name;
    // Committed on the branch first so the edge already has an overlay; empty: the race creates it.
    const char *overlay_write;
    const char *a_write;
    const char *b_write;
  };

  static constexpr Case cases[] = {
      {"VertexSetThenDelete", "", "MATCH (n:K {id:2}) SET n.v = 21", "MATCH (n:K {id:2}) DELETE n"},
      {"EdgeFirstTouch", "", "MATCH ()-[r:R]->() SET r.w = 10", "MATCH ()-[r:R]->() SET r.x = 20"},
      {"EdgeOverlaid",
       "MATCH ()-[r:R]->() SET r.y = 0",
       "MATCH ()-[r:R]->() SET r.w = 10",
       "MATCH ()-[r:R]->() SET r.x = 20"},
      {"EdgeDeleteThenEndpointDetachDelete", "", "MATCH ()-[r:R]->() DELETE r", "MATCH (n:A) DETACH DELETE n"},
  };

  for (const auto &c : cases) {
    SCOPED_TRACE(c.name);
    Use(faker, "b");
    Use(faker2, "b");
    if (*c.overlay_write != '\0') faker.Interpret(c.overlay_write);
    const auto branch_outcome = OverlappingWriteOutcome(faker, faker2, c.a_write, c.b_write);

    UseMain(faker);
    UseMain(faker2);
    const auto main_outcome = OverlappingWriteOutcome(faker, faker2, c.a_write, c.b_write);

    EXPECT_THAT(main_outcome, ::testing::HasSubstr("TransactionSerializationException"));
    EXPECT_EQ(branch_outcome, main_outcome);
  }

  Use(faker, "b");
  EXPECT_EQ(IntRows(faker, kReadAll), (Rows{{1, 10}, {2, 20}})) << "every transaction was rolled back";
  EXPECT_EQ(IntRows(faker, "MATCH (:A)-[r:R]->(:B) RETURN r.w, r.x"), (Rows{{1, 2}}));
  Use(faker2, "b");
  EXPECT_NO_THROW(faker2.Interpret("MATCH (n:K {id:2}) SET n.v = 22")) << "a retried write succeeds";
  EXPECT_NO_THROW(faker2.Interpret("MATCH ()-[r:R]->() SET r.x = 21"));
  EXPECT_EQ(IntRows(faker, "MATCH (n:K {id:2}) RETURN n.v"), (Rows{{22}}));
  EXPECT_EQ(IntRows(faker, "MATCH ()-[r:R]->() RETURN r.w, r.x"), (Rows{{1, 21}}));
}
