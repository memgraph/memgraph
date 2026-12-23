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
#include <filesystem>
#include <initializer_list>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "versioning_fixture.hpp"

namespace {

using memgraph::communication::bolt::Value;
using memgraph::tests::versioning_fixture::SortedNames;

struct VisibleGraph {
  std::multiset<std::string> vertices;
  std::multiset<std::string> edges;
};

struct LoadedDump {
  VisibleGraph graph;
  std::vector<std::string> failed_lines;
};

std::string Canonical(const Value &labels, const Value &properties) {
  std::ostringstream out;
  out << "(";
  for (const auto &label : SortedNames(labels)) out << ":" << label;
  out << " " << properties << ")";
  return out.str();
}

VisibleGraph ReadVisibleGraph(InterpreterFaker &session) {
  VisibleGraph graph;
  for (const auto &row : session.Interpret("MATCH (n) RETURN labels(n), properties(n)").GetResults()) {
    graph.vertices.insert(Canonical(row[0], row[1]));
  }
  for (const auto &row : session
                             .Interpret("MATCH (a)-[r]->(b) RETURN labels(a), properties(a), type(r), properties(r), "
                                        "labels(b), properties(b)")
                             .GetResults()) {
    std::ostringstream edge;
    edge << Canonical(row[0], row[1]) << "-[:" << row[2].ValueString() << " " << row[3] << "]->"
         << Canonical(row[4], row[5]);
    graph.edges.insert(edge.str());
  }
  return graph;
}

LoadedDump LoadIntoFreshDatabase(const std::vector<std::string> &lines, const std::filesystem::path &directory) {
  std::filesystem::remove_all(directory);
  LoadedDump loaded;
  {
    memgraph::storage::Config config{};
    config.durability.storage_directory = directory;
    config.durability.snapshot_wal_mode = memgraph::storage::Config::Durability::SnapshotWalMode::DISABLED;
    config.salient.items.properties_on_edges = true;

    memgraph::utils::Synchronized<memgraph::replication::ReplicationState, memgraph::utils::RWSpinLock> repl_state{
        memgraph::storage::ReplicationStateRootPath(config)};
    memgraph::utils::Gatekeeper<memgraph::dbms::Database> db_gk{config};
    auto db = *db_gk.access();
    memgraph::system::System system_state;
    memgraph::query::InterpreterContext context{{},
                                                nullptr,
                                                nullptr,
                                                memgraph::tests::versioning_fixture::kNoHandler,
                                                &repl_state,
                                                system_state,
                                                nullptr,
                                                nullptr,
                                                nullptr};
    InterpreterFaker oracle{&context, db};
    for (const auto &line : lines) {
      try {
        oracle.Interpret(line);
      } catch (const std::exception &) {
        loaded.failed_lines.push_back(line);
      }
    }
    loaded.graph = ReadVisibleGraph(oracle);
  }
  std::filesystem::remove_all(directory);
  return loaded;
}

class VersioningDumpTest : public VersioningGatedTest {
 protected:
  std::vector<std::string> Dump() {
    std::vector<std::string> lines;
    for (const auto &row : faker.Interpret("DUMP DATABASE").GetResults()) lines.push_back(row[0].ValueString());
    return lines;
  }

  // The expected sizes keep an empty graph from passing vacuously.
  LoadedDump LoadDump(size_t expected_vertices, size_t expected_edges) {
    const auto visible = ReadVisibleGraph(faker);
    EXPECT_EQ(visible.vertices.size(), expected_vertices);
    EXPECT_EQ(visible.edges.size(), expected_edges);
    auto loaded = LoadIntoFreshDatabase(Dump(), data_directory.string() + "_oracle");
    EXPECT_EQ(loaded.graph.vertices, visible.vertices);
    EXPECT_EQ(loaded.graph.edges, visible.edges);
    return loaded;
  }

  static bool HasLineWithAll(const std::vector<std::string> &lines, std::initializer_list<std::string_view> parts) {
    return std::ranges::any_of(lines, [&](const auto &line) {
      return std::ranges::all_of(parts, [&](auto part) { return line.find(part) != std::string::npos; });
    });
  }

  static bool Mentions(const std::vector<std::string> &lines, std::string_view part) {
    return HasLineWithAll(lines, {part});
  }
};

}  // namespace

TEST_F(VersioningDumpTest, DumpOnABranchIsTheBranchsDataWithMainsSchema) {
  faker.Interpret("CREATE INDEX ON :Person(name)");
  faker.Interpret("CREATE TRIGGER t ON --> UPDATE AFTER COMMIT EXECUTE CREATE (:Fired)");
  faker.Interpret(R"(SET DESCRIPTION ON LABEL :Person "p")");
  faker.Interpret(R"(ENABLE TTL EVERY "1h")");
  faker.Interpret("CREATE ENUM Status VALUES { Active, Retired }");
  faker.Interpret("CREATE CONSTRAINT ON (n:Person) ASSERT EXISTS (n.name)");
  faker.Interpret("CREATE CONSTRAINT ON (n:Person) ASSERT n.id IS UNIQUE");
  faker.Interpret(
      "CREATE (:Person {name: 'a', id: 1, age: 10, status: Status::Active}), (:Person {name: 'b', id: 2}), "
      "(:Person {name: 'c', id: 3})");
  faker.Interpret("MATCH (a {name: 'a'}), (b {name: 'b'}) CREATE (a)-[:KNOWS {w: 1}]->(b), (a)-[:OLD]->(b)");

  faker.Interpret("CREATE BRANCH feature");
  faker.Interpret("USE BRANCH feature");
  faker.Interpret("MATCH (a {name: 'a'}) SET a.age = 99, a:Extra");
  faker.Interpret("MATCH (b {name: 'b'}) REMOVE b.id, b:Person SET b:Other");
  faker.Interpret("MATCH (c {name: 'c'}) DETACH DELETE c");
  faker.Interpret("MATCH ()-[o:OLD]->() DELETE o");
  faker.Interpret("MATCH (a:Extra), (b {name: 'b'}) CREATE (a)-[:NEW {x: 5}]->(b)");
  faker.Interpret("CREATE (:BranchOnly {name: 'native'})");

  const auto lines = Dump();
  EXPECT_TRUE(HasLineWithAll(lines, {"CREATE (:__mg_vertex__", ":`Person`", ":`Extra`", "`age`: 99"}));
  EXPECT_TRUE(HasLineWithAll(lines, {"CREATE (:__mg_vertex__", ":`BranchOnly`", "`name`: \"native\""}));
  EXPECT_TRUE(HasLineWithAll(lines, {":`NEW`", "`x`: 5"}));
  EXPECT_TRUE(HasLineWithAll(lines, {":`KNOWS`", "`w`: 1"}));
  EXPECT_FALSE(Mentions(lines, "`name`: \"c\""));
  EXPECT_FALSE(Mentions(lines, ":`OLD`"));

  // Main's indexes, not the label-only index the branch keeps for its own scans, and no constraints: a branch has none.
  EXPECT_TRUE(HasLineWithAll(lines, {"CREATE INDEX ON :`Person`(`name`);"}));
  EXPECT_FALSE(Mentions(lines, "CREATE CONSTRAINT"));
  EXPECT_FALSE(Mentions(lines, "CREATE INDEX ON :`Person`;"));
  EXPECT_TRUE(HasLineWithAll(lines, {"SET DESCRIPTION ON LABEL :`Person`", "\"p\""}));
  EXPECT_TRUE(Mentions(lines, "ENABLE TTL"));
  EXPECT_TRUE(Mentions(lines, "CREATE ENUM"));

  // An index created on main after the fork is not part of the branch's schema.
  faker.Interpret("USE BRANCH main");
  faker.Interpret("CREATE INDEX ON :Person(age)");
  faker.Interpret("USE BRANCH feature");
  EXPECT_FALSE(Mentions(Dump(), "CREATE INDEX ON :`Person`(`age`);"));
  faker.Interpret("USE BRANCH main");
  faker.Interpret("USE BRANCH feature");
  // The replay recreates main's enum and TTL too.
  EXPECT_THAT(LoadDump(3, 2).failed_lines, ::testing::IsEmpty());

  // Branches have no triggers: main's is not dumped on the branch, and still is on main.
  EXPECT_FALSE(Mentions(lines, "CREATE TRIGGER"));
  faker.Interpret("USE BRANCH main");
  EXPECT_TRUE(Mentions(Dump(), "CREATE TRIGGER"));
}

// Values of a vector-indexed property come from main's vector index for base vertices and from the vertex itself for
// branch-created ones.
TEST_F(VersioningDumpTest, DumpOnABranchWritesVectorIndexedValues) {
  faker.Interpret(R"(CREATE VECTOR INDEX vi ON :Emb(vec) WITH CONFIG {"dimension": 2, "capacity": 10})");
  faker.Interpret("CREATE (:Emb {vec: [1.0, 2.0], name: 'base'})");

  faker.Interpret("CREATE BRANCH feature");
  faker.Interpret("USE BRANCH feature");
  faker.Interpret("MATCH (e:Emb {name: 'base'}) SET e.tag = 1");
  faker.Interpret("CREATE (:Emb {vec: [3.0, 4.0], name: 'native'})");

  const auto lines = Dump();
  EXPECT_TRUE(HasLineWithAll(lines, {":`Emb`", "`name`: \"base\"", "`vec`: [1.0, 2.0]", "`tag`: 1"}));
  EXPECT_TRUE(HasLineWithAll(lines, {":`Emb`", "`name`: \"native\"", "`vec`: [3.0, 4.0]"}));
}

// Main's vector-index DDL after the fork changes neither the values a branch dumps nor where they are read from: a
// base vertex's value is main's at the fork, and the branch storage's (absent) index is never asked.
TEST_F(VersioningDumpTest, DumpOnABranchIgnoresMainsVectorIndexChangesAfterTheFork) {
  faker.Interpret(R"(CREATE VECTOR INDEX dropped ON :Old(vec) WITH CONFIG {"dimension": 2, "capacity": 10})");
  faker.Interpret("CREATE (:Old {vec: [1.0, 2.0]}), (:New {vec: [3.0, 4.0]})");

  faker.Interpret("CREATE BRANCH feature");
  faker.Interpret("DROP VECTOR INDEX dropped");
  faker.Interpret(R"(CREATE VECTOR INDEX created ON :New(vec) WITH CONFIG {"dimension": 2, "capacity": 10})");
  faker.Interpret("MATCH (n:New) SET n.vec = [5.0, 6.0]");
  faker.Interpret("USE BRANCH feature");

  const auto lines = Dump();
  EXPECT_TRUE(HasLineWithAll(lines, {":`Old`", "`vec`: [1.0, 2.0]"}));
  EXPECT_TRUE(HasLineWithAll(lines, {":`New`", "`vec`: [3.0, 4.0]"}));
  EXPECT_THAT(LoadDump(2, 0).failed_lines, ::testing::IsEmpty());
}
