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

// Index scans on a branch: main@fork's index merged with the branch's own changes, the mirrored index definitions, and
// the full-scan fallback for an index main did not have at the fork.

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <limits>
#include <numeric>
#include <optional>
#include <random>
#include <ranges>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "flags/run_time_configurable.hpp"
#include "utils/bound.hpp"
#include "utils/on_scope_exit.hpp"
#include "utils/settings.hpp"
#include "versioning_fixture.hpp"

using memgraph::tests::versioning_fixture::ExplainText;
using memgraph::tests::versioning_fixture::IntRows;
using memgraph::tests::versioning_fixture::PlanHasOperator;
using memgraph::tests::versioning_fixture::Rows;

namespace {

using Strings = std::vector<std::string>;

class VersioningIndexTest : public VersioningGatedTest {
 protected:
  void UseMain(InterpreterFaker &session) { session.interpreter.current_db_.SetBranch(nullptr); }

  void UseMain() { UseMain(faker); }

  void Use(InterpreterFaker &session, const std::string &name) {
    UseMain(session);
    Attach(session.interpreter.current_db_, name);
  }

  // Each InterpreterFaker ctor repoints interpreter_context.auth_checker at its own member, so it is reset to the
  // fixture's faker afterwards.
  std::vector<std::unique_ptr<InterpreterFaker>> SessionsOnBranch(int count, const std::string &name = "b") {
    std::vector<std::unique_ptr<InterpreterFaker>> sessions;
    for (int i = 0; i < count; ++i) {
      sessions.push_back(std::make_unique<InterpreterFaker>(&interpreter_context, db));
      Attach(sessions.back()->interpreter.current_db_, name);
    }
    interpreter_context.auth_checker = &faker.auth_checker;
    return sessions;
  }
};

Strings StringRows(InterpreterFaker &session, const std::string &query) {
  auto stream = session.Interpret(query);
  Strings out;
  for (const auto &row : stream.GetResults()) out.push_back(row[0].ValueString());
  return out;
}

// The value assertions only pin the branch merge if the planner really scans the index; ScanAll + Filter would satisfy
// them without touching it.
void ExpectPlanUses(InterpreterFaker &session, const std::string &query, std::string_view op) {
  const auto plan = ExplainText(session, query);
  EXPECT_TRUE(PlanHasOperator(plan, op)) << "plan of `" << query << "` does not use " << op << ":\n" << plan;
}

// The row order asserted for `query` is the index's own only if the planner dropped the explicit sort.
void ExpectNoOrderBy(InterpreterFaker &session, const std::string &query) {
  const auto plan = ExplainText(session, query);
  EXPECT_FALSE(PlanHasOperator(plan, "OrderBy")) << "plan of `" << query << "` still sorts:\n" << plan;
}

void RunStatements(InterpreterFaker &session, std::string_view script) {
  for (auto stmt : std::views::split(script, ';')) session.Interpret(std::string(std::string_view(stmt)));
}

// One random write on a fork vertex of `targets` (or a created one, named `native`), rolled back one time in five.
// Returns the statement. `doubles` allows an equal double as a key value, which only the equality lookups can read
// back.
std::string RandomWrite(InterpreterFaker &session, std::mt19937 &rng, std::vector<int> &targets, int native,
                        bool doubles) {
  auto const pick = [&](int bound) { return static_cast<int>(rng() % static_cast<uint32_t>(bound)); };
  auto const id = std::to_string(targets[static_cast<size_t>(pick(static_cast<int>(targets.size())))]);
  auto const match = "MATCH (n {id: " + id + "}) ";
  auto const a = [&] { return std::to_string(pick(7)); };
  auto const b = [&] { return std::to_string(pick(5)); };
  std::string statement;
  switch (pick(14)) {
    case 0:
      statement = match + "SET n.a = " + a();
      break;
    case 1:
      statement = match + "SET n.b = " + b();
      break;
    case 2:
      statement = match + "REMOVE n.a";
      break;
    case 3:
      statement = match + "REMOVE n.b";
      break;
    case 4:
      statement = match + "SET n:L";
      break;
    case 5:
      statement = match + "REMOVE n:L";
      break;
    case 6:
      statement = match + "SET n += {a: " + a() + ", b: " + b() + "}";
      break;
    case 7:
      statement = match + "SET n = {id: " + id + ", a: " + a() + ", b: " + b() + "}";
      break;
    case 8:
      statement = match + "DETACH DELETE n";
      break;
    case 9:
      targets.push_back(native);
      statement = "CREATE (:L {id: " + std::to_string(native) + ", a: " + a() + ", b: " + b() + "})";
      break;
    case 10:
      statement = match + "SET n:K";
      break;
    case 11:
      statement = match + "REMOVE n:K";
      break;
    case 12:
      statement = match + "SET n.a = n.a";
      break;
    default:
      statement = match + "SET n.a = " + a() + (doubles ? ".0" : "");
      break;
  }
  if (pick(5) == 0) {
    session.Interpret("BEGIN");
    session.Interpret(statement);
    session.Interpret("ROLLBACK");
  } else {
    session.Interpret(statement);
  }
  return statement;
}

}  // namespace

TEST_F(VersioningIndexTest, BranchLabelIndexScanMatchesLabelMembership) {
  faker.Interpret("CREATE INDEX ON :User");
  faker.Interpret(
      "CREATE (:User {i:1}), (:User {i:2}), (:User {i:3}), (:User {i:4}), (:User {i:5, t:1}), (:Other {i:6})");
  Fork();

  faker.Interpret("MATCH (n:User) WHERE n.i IN [1, 2] SET n:Probe");
  faker.Interpret("MATCH (n:User {i:3}) REMOVE n:User");
  faker.Interpret("MATCH (n:User {i:4}) DETACH DELETE n");
  faker.Interpret("MATCH (n:Other {i:6}) SET n:User");
  faker.Interpret("CREATE (:User {i:7})");
  faker.Interpret("MATCH (n:User {i:5}) SET n.t = 2");  // touched but keeps :User: yielded once, at its branch value

  ExpectPlanUses(faker, "MATCH (n:User) RETURN n.i", "ScanAllByLabel");
  EXPECT_EQ(IntRows(faker, "MATCH (n:User) RETURN count(n)"), (Rows{{5}}));
  EXPECT_EQ(IntRows(faker, "MATCH (n:User) RETURN n.i ORDER BY n.i"), (Rows{{1}, {2}, {5}, {6}, {7}}));
  EXPECT_EQ(IntRows(faker, "MATCH (n:User) WHERE n.t IS NOT NULL RETURN n.t"), (Rows{{2}}));

  faker.Interpret("BEGIN");
  faker.Interpret("MATCH (n:User {i:5}) REMOVE n:User");
  EXPECT_EQ(IntRows(faker, "MATCH (n:User) RETURN count(n)"), (Rows{{4}}));
  faker.Interpret("ROLLBACK");
  EXPECT_EQ(IntRows(faker, "MATCH (n:User) RETURN n.i ORDER BY n.i"), (Rows{{1}, {2}, {5}, {6}, {7}}));

  UseMain();
  EXPECT_EQ(IntRows(faker, "MATCH (n:User) RETURN n.i ORDER BY n.i"), (Rows{{1}, {2}, {3}, {4}, {5}}));
  EXPECT_EQ(IntRows(faker, "MATCH (n:User) WHERE n.t IS NOT NULL RETURN n.t"), (Rows{{1}}));
}

// Nothing touched and no deletes, yet the label-property scan still merges in branch-native vertices.
TEST_F(VersioningIndexTest, BranchIndexHitMergesUntouchedBaseAndNativeVertices) {
  faker.Interpret("CREATE INDEX ON :P(v)");
  faker.Interpret("CREATE (:P {v: 1}), (:P {v: 2}), (:P {v: 3})");
  Fork();
  faker.Interpret("CREATE (:P {v: 5})");

  const std::string query = "MATCH (n:P) WHERE n.v > 0 RETURN n.v ORDER BY n.v";
  ExpectPlanUses(faker, query, "ScanAllByLabelProperties");
  EXPECT_EQ(IntRows(faker, query), (Rows{{1}, {2}, {3}, {5}}));
  UseMain();
  EXPECT_EQ(IntRows(faker, query), (Rows{{1}, {2}, {3}}));
}

// A scan of main@fork's index without the rows the branch deleted: the first row and a run of consecutive rows in the
// middle are skipped in index order, each by the same stepping.
TEST_F(VersioningIndexTest, BranchScanSkipsADeletedFirstRowAndARunOfDeletedRowsInIndexOrder) {
  faker.Interpret("CREATE INDEX ON :L(p)");
  faker.Interpret("UNWIND range(1, 10) AS i CREATE (:L {id: i, p: i})");
  Fork();
  faker.Interpret("MATCH (n:L) WHERE n.id IN [1, 5, 6, 7] DETACH DELETE n");

  const std::string query = "MATCH (n:L) WHERE n.p >= 0 RETURN n.id";
  ExpectNoOrderBy(faker, query);
  ExpectPlanUses(faker, query, "ScanAllByLabelProperties");
  EXPECT_EQ(IntRows(faker, query), (Rows{{2}, {3}, {4}, {8}, {9}, {10}}));
  UseMain();
  EXPECT_EQ(IntRows(faker, query), (Rows{{1}, {2}, {3}, {4}, {5}, {6}, {7}, {8}, {9}, {10}}));
}

// What the planner sees: both indexes are ready on the branch, so a keyed count is main's at the fork plus the
// branch's own entries, not the whole-branch count.
TEST_F(VersioningIndexTest, BranchKeyedCountsAreMainsAtTheForkPlusTheBranchsOwnEntries) {
  faker.Interpret("CREATE INDEX ON :L");
  faker.Interpret("CREATE INDEX ON :L(v)");
  faker.Interpret("CREATE (:L {v: 1}), (:L {v: 2}), (:L {v: 3}), (:L {v: 4}), (:L {v: 5})");
  Fork();
  faker.Interpret("CREATE (:L {v: 6}), (:L {v: 7})");
  faker.Interpret("MATCH (n:L {v: 1}) DETACH DELETE n");
  faker.Interpret("MATCH (n:L {v: 2}) SET n.v = 20");

  auto const branch = db->version_store()->Checkout("b");
  ASSERT_TRUE(branch);
  auto acc = (*branch)->Access(memgraph::storage::READ);
  auto const label = db->storage()->NameToLabel("L");
  auto const property = db->storage()->NameToProperty("v");
  auto const paths = std::array{memgraph::storage::PropertyPath{property}};
  EXPECT_EQ(acc->ApproximateVertexCount(label), 7U);
  EXPECT_EQ(acc->ApproximateVertexCount(label, paths), 8U);
}

namespace {

// One write, one check, or both: `write` runs first, then `query` is answered and compared with `expected`.
struct Step {
  std::string_view write;
  std::string_view query;
  Strings expected;
  std::string_view op;        // the plan must use this operator
  std::string_view plan_has;  // the plan must contain this text
  bool sorted = false;        // `expected` is sorted and the rows' order is not asserted
  bool no_sort = false;       // the plan must not sort, so the order is the index's own
};

Step Write(std::string_view write) { return Step{write, {}, {}, {}, {}, false, false}; }

struct OverlayCase {
  const char *name;
  // Index definitions and base data, before the fork.
  std::vector<std::string_view> setup;
  std::vector<Step> steps;
};

Strings Cells(InterpreterFaker &session, const std::string &query) {
  auto stream = session.Interpret(query);
  Strings out;
  for (const auto &row : stream.GetResults()) {
    out.push_back(row[0].IsString() ? row[0].ValueString() : std::to_string(row[0].ValueInt()));
  }
  return out;
}

const std::vector<OverlayCase> kOverlayCases = {
    {"Nested",
     {"CREATE INDEX ON :P(a.b)", "CREATE (:P {n:'v1', a:{b:50}}), (:P {n:'v2', a:{b:20}}), (:P {n:'v3', a:{b:40}})"},
     {Write("MATCH (n:P {n:'v2'}) SET n.a = {b: 99}"),
      Write("MATCH (n:P {n:'v3'}) DETACH DELETE n"),
      Write("CREATE (:P {n:'v4', a:{b:25}})"),
      {"", "MATCH (n:P) WHERE n.a.b > 0 RETURN n.a.b ORDER BY n.a.b", {"25", "50", "99"}, "ScanAllByLabelProperties"}}},
    {"PointLookup",
     {"CREATE INDEX ON :L(p)",
      "CREATE (:L {p: 1, tag: 'untouched'}), (:L {p: 1, tag: 'untouched2'}), (:L {p: 2, tag: 'changed'}), "
      "(:L {p: 3, tag: 'unlabeled'}), (:M {p: 4, tag: 'gained'}), (:L {p: 5, tag: 'other'}), "
      "(:L {p: 7, tag: 'deleted'})"},
     {Write("MATCH (n:L {tag: 'changed'}) SET n.p = 20"),
      Write("MATCH (n:L {tag: 'unlabeled'}) REMOVE n:L"),
      Write("MATCH (n:M {tag: 'gained'}) SET n:L"),
      Write("MATCH (n:L {tag: 'other'}) SET n.tag = 'other2'"),
      Write("MATCH (n:L {tag: 'deleted'}) DETACH DELETE n"),
      Write("CREATE (:L {p: 6, tag: 'native'})"),
      {"", "MATCH (n:L {p: 1}) RETURN n.tag", {"untouched", "untouched2"}, "ScanAllByLabelProperties", {}, true},
      {"", "MATCH (n:L {p: 2}) RETURN n.tag", {}},  // the fork entry of a changed key must not match
      {"", "MATCH (n:L {p: 20}) RETURN n.tag", {"changed"}},
      {"", "MATCH (n:L {p: 3}) RETURN n.tag", {}},          // a removed label drops the fork hit
      {"", "MATCH (n:L {p: 4}) RETURN n.tag", {"gained"}},  // a gained label matches on the base value
      {"", "MATCH (n:L {p: 5}) RETURN n.tag", {"other2"}},  // an unrelated change keeps the vertex
      {"", "MATCH (n:L {p: 6}) RETURN n.tag", {"native"}},
      {"", "MATCH (n:L {p: 7}) RETURN n.tag", {}}}},
    {"RangeIsOrderedAcrossBaseAndBranch",
     {"CREATE INDEX ON :P(v)",
      R"(CREATE INDEX ON :P(v) WITH CONFIG {"order": "DESC"})",
      "CREATE (:P {v: 10, name: 'A'}), (:P {v: 20, name: 'B'}), (:P {v: 30, name: 'C'}), (:P {v: 40, name: 'D'}), "
      "(:P {v: 50, name: 'E'}), (:P {v: 15, name: 'G'}), (:Q {v: 25, name: 'F'})"},
     {Write("MATCH (n:P {name: 'B'}) SET n.v = 45"),      // moves within the range
      Write("MATCH (n:P {name: 'D'}) SET n.note = 'x'"),  // key unchanged
      Write("MATCH (n:P {name: 'E'}) REMOVE n:P"),
      Write("MATCH (n:Q {name: 'F'}) SET n:P"),  // gains :P at its fork key
      Write("MATCH (n:P {name: 'G'}) DETACH DELETE n"),
      Write("CREATE (:P {v: 35, name: 'N1'}), (:P {v: 5, name: 'N2'})"),
      {"",
       "MATCH (n:P) WHERE n.v >= 10 AND n.v <= 60 RETURN n.name ORDER BY n.v DESC",
       {"B", "D", "N1", "C", "F", "A"},
       "ScanAllByLabelProperties",
       "(DESC)",
       false,
       true}}},
    {"UnrelatedPropertyChangeKeepsTheRowAndOrder",
     {"CREATE INDEX ON :P(v)", "CREATE (:P {v: 10, note: 'a'}), (:P {v: 20, note: 'b'}), (:P {v: 30, note: 'c'})"},
     {{"",
       "MATCH (n:P) WHERE n.v >= 10 RETURN n.note ORDER BY n.v",
       {"a", "b", "c"},
       "ScanAllByLabelProperties",
       {},
       false,
       true},
      Write("MATCH (n:P {v: 20}) SET n.note = 'B2'"),
      {"", "MATCH (n:P) WHERE n.v >= 10 RETURN n.note ORDER BY n.v", {"a", "B2", "c"}},
      {"",
       "MATCH (n:P) WHERE n.v >= 10 RETURN n.note ORDER BY n.v DESC LIMIT 2",
       {"c", "B2"},
       "ScanAllByLabelProperties"},
      Write("MATCH (n:P {v: 20}) SET n.v = 40"),
      {"", "MATCH (n:P) WHERE n.v >= 10 RETURN n.note ORDER BY n.v", {"a", "c", "B2"}}}},
    {"CompositePrefix",
     {"CREATE INDEX ON :L(a, b)",
      "CREATE (:L {a: 1, b: 1, t: 'x1'}), (:L {a: 1, b: 2, t: 'x2'}), (:L {a: 2, b: 5, t: 'x3'}), "
      "(:L {a: 1, b: 9, t: 'x4'}), (:L {a: 1, b: 4, t: 'x5'})"},
     {Write("MATCH (n:L {t: 'x2'}) SET n.b = 0"),  // still a = 1, earlier in (a, b) order
      Write("MATCH (n:L {t: 'x3'}) SET n.a = 1"),  // newly a = 1
      Write("MATCH (n:L {t: 'x4'}) SET n.a = 7"),  // no longer a = 1
      Write("MATCH (n:L {t: 'x5'}) DETACH DELETE n"),
      Write("CREATE (:L {a: 1, b: 3, t: 'n1'})"),
      {"",
       "MATCH (n:L) WHERE n.a = 1 RETURN n.t ORDER BY n.a, n.b",
       {"x2", "x1", "n1", "x3"},
       "ScanAllByLabelProperties"},
      {"", "MATCH (n:L) WHERE n.a = 1 AND n.b = 5 RETURN n.t", {"x3"}, "ScanAllByLabelProperties"},
      {"", "MATCH (n:L) WHERE n.a = 7 RETURN n.t", {"x4"}},
      {"",
       "MATCH (n:L) WHERE n.a > 0 RETURN n.t ORDER BY n.a, n.b",
       {"x2", "x1", "n1", "x3", "x4"},
       "ScanAllByLabelProperties"}}},
    {"GlobalProperty",
     {"CREATE GLOBAL INDEX ON :(w)",
      "CREATE (:A {w: 1, t: 'a'}), (:B {w: 2, t: 'b'}), (:C {w: 3, t: 'c'}), (:D {w: 4, t: 'd'})"},
     {Write("MATCH (n {t: 'b'}) SET n.w = 10"),
      Write("MATCH (n {t: 'c'}) REMOVE n.w"),
      Write("MATCH (n {t: 'd'}) DETACH DELETE n"),
      Write("CREATE (:E {w: 2, t: 'e'})"),
      {"",
       "MATCH (n) WHERE n.w > 0 RETURN n.t ORDER BY n.w",
       {"a", "e", "b"},
       "ScanAllByVertexProperty",
       {},
       false,
       true},
      {"", "MATCH (n) WHERE n.w IS NOT NULL RETURN n.t ORDER BY n.w", {"a", "e", "b"}, "ScanAllByVertexProperty"},
      {"", "MATCH (n) WHERE n.w = 2 RETURN n.t", {"e"}, "ScanAllByVertexProperty"},
      {"", "MATCH (n) WHERE n.w IN [3, 10] RETURN n.t", {"b"}}}},
    // SET v:L on a base vertex that already has the indexed property: the key (L, p) exists on the branch only through
    // the copy of p onto the overlay, and sorts among main's rows.
    {"GainedLabelAtItsBaseValue",
     {"CREATE INDEX ON :L(p)",
      "CREATE INDEX ON :L",
      "CREATE (:L {id: 1, p: 10}), (:L {id: 2, p: 30}), (:M {id: 3, p: 20}), (:M {id: 4, p: 40})"},
     {Write("MATCH (n:M) WHERE n.id IN [3, 4] SET n:L"),
      {"",
       "MATCH (n:L) WHERE n.p >= 0 RETURN n.id ORDER BY n.p",
       {"1", "3", "2", "4"},
       "ScanAllByLabelProperties",
       {},
       false,
       true},
      {"", "MATCH (n:L) WHERE n.p >= 0 RETURN n.id ORDER BY n.p DESC", {"4", "2", "3", "1"}},
      {"", "MATCH (n:L {p: 20}) RETURN n.id", {"3"}},
      {"", "MATCH (n:L) RETURN n.id", {"1", "2", "3", "4"}, {}, {}, true}}},
    // REMOVE of one part of a composite key whose other parts are set leaves the vertex under its partial key.
    {"CompositeKeyLosingOnePart",
     {"CREATE INDEX ON :L(a, b)",
      "CREATE (:L {id: 1, a: 1, b: 1}), (:L {id: 2, a: 1, b: 2}), (:L {id: 3, a: 1, b: 3}), (:L {id: 4, a: 2, b: 1})"},
     {Write("MATCH (n:L {id: 2}) REMOVE n.b"),
      Write("MATCH (n:L {id: 3}) REMOVE n.a"),
      Write("MATCH (n:L {id: 4}) REMOVE n.a, n.b"),
      {"", "MATCH (n:L) WHERE n.a = 1 RETURN n.id", {"1", "2"}, "ScanAllByLabelProperties", {}, true},
      {"", "MATCH (n:L) WHERE n.b IS NOT NULL RETURN n.id", {"1", "3"}, {}, {}, true},
      {"",
       "MATCH (n) WHERE 'L' IN labels(n) AND (n.a IS NOT NULL OR n.b IS NOT NULL) RETURN n.id",
       {"1", "2", "3"},
       {},
       {},
       true}}},
    // Setting the indexed property copies the label onto the overlay; removing the label then leaves the copy and the
    // removal marker, so no scan yields the vertex until the label is added back.
    {"RemovedLabelHidesTheVertexUntilReadded",
     {"CREATE INDEX ON :L(p)",
      "CREATE INDEX ON :L",
      "CREATE (:L {id: 1, p: 1}), (:L {id: 2, p: 2}), (:L {id: 3, p: 3})"},
     {Write("MATCH (n:L {id: 2}) SET n.p = 20"),
      Write("MATCH (n:L {id: 2}) REMOVE n:L"),
      {"", "MATCH (n:L) WHERE n.p >= 0 RETURN n.id ORDER BY n.p", {"1", "3"}, {}, {}, false, true},
      {"", "MATCH (n:L) RETURN n.id ORDER BY n.id", {"1", "3"}},
      {"", "MATCH (n:L {p: 20}) RETURN n.id", {}},
      {"", "MATCH (n:L {p: 2}) RETURN n.id", {}},
      Write("MATCH (n {id: 2}) SET n:L"),
      {"", "MATCH (n:L) WHERE n.p >= 0 RETURN n.id ORDER BY n.p", {"1", "3", "2"}},
      {"", "MATCH (n:L) RETURN n.id ORDER BY n.id", {"1", "2", "3"}},
      {"", "MATCH (n:L {p: 20}) RETURN n.id", {"2"}}}},
};

class VersioningOverlayTest : public VersioningIndexTest, public ::testing::WithParamInterface<OverlayCase> {};
}  // namespace

// Main's index at the fork merged with the branch's own writes: each query answers as the branch's state says, through
// the index operator the planner picked.
TEST_P(VersioningOverlayTest, BranchScansMergeBaseRowsAndOwnWrites) {
  const auto &c = GetParam();
  for (auto const setup : c.setup) faker.Interpret(std::string(setup));
  Fork();
  for (auto const &step : c.steps) {
    if (!step.write.empty()) faker.Interpret(std::string(step.write));
    if (step.query.empty()) continue;
    const std::string query(step.query);
    if (!step.op.empty()) ExpectPlanUses(faker, query, step.op);
    if (!step.plan_has.empty()) {
      const auto plan = ExplainText(faker, query);
      EXPECT_THAT(plan, ::testing::HasSubstr(std::string(step.plan_has))) << query;
    }
    if (step.no_sort) ExpectNoOrderBy(faker, query);
    auto rows = Cells(faker, query);
    if (step.sorted) std::ranges::sort(rows);
    EXPECT_EQ(rows, step.expected) << query;
  }
}

INSTANTIATE_TEST_SUITE_P(Overlays, VersioningOverlayTest, ::testing::ValuesIn(kOverlayCases),
                         [](const ::testing::TestParamInfo<OverlayCase> &info) {
                           return std::string{info.param.name};
                         });

namespace {
using TagP = std::vector<std::pair<std::string, int64_t>>;

Strings Tags(const TagP &rows, std::optional<int64_t> p = std::nullopt) {
  Strings out;
  for (const auto &[tag, value] : rows) {
    if (!p || value == *p) out.push_back(tag);
  }
  std::ranges::sort(out);
  return out;
}

constexpr auto kSeedVertices =
    "CREATE (:L {p:1, t:'a'}), (:M {p:2, t:'b'}), (:L {p:3, t:'c'}), (:L {p:5, t:'e'}), (:L {p:6, t:'f'})";
constexpr auto kMainDrift =
    "MATCH (n {t:'b'}) SET n:L;"
    "MATCH (n {t:'c'}) REMOVE n:L;"
    "MATCH (n {t:'e'}) SET n.p = 50;"
    "CREATE (:L {p:9, t:'n'});"
    "MATCH (n {t:'f'}) DETACH DELETE n";
constexpr auto kBranchWrites =
    "CREATE (:L {p:7, t:'bn'});"
    "MATCH (n {t:'a'}) SET n.p = 10;"
    "MATCH (n {t:'c'}) REMOVE n:L";

struct LateVertexIndexCase {
  const char *name;
  // The :L indexes exist at the fork and are re-created on main; otherwise they are first created after it.
  bool rebuilt;
  bool branch_writes_before;  // before main drifts and the indexes are built
  bool branch_labels_b;       // with branch_writes_before: also label the base vertex 'b' as :L on the branch
  bool main_drift;
  bool branch_writes_after;  // after the indexes are built
  TagP expected;
  std::vector<int64_t> probe_p;
  bool global = false;  // the global property index on p instead of the :L indexes; every vertex with p is a row
};

const std::vector<LateVertexIndexCase> kLateVertexIndexCases = {
    {"LateMainDrift",
     false,
     false,
     false,
     true,
     false,
     {{"a", 1}, {"c", 3}, {"e", 5}, {"f", 6}},
     {1, 3, 5, 6, 9, 50, 2}},
    {"LateBranchWritesBefore",
     false,
     true,
     true,
     false,
     false,
     {{"a", 10}, {"b", 2}, {"bn", 7}, {"e", 5}, {"f", 6}},
     {1, 2, 3, 5, 6, 7, 10}},
    {"LateMainDriftAndBranchWritesBefore",
     false,
     true,
     false,
     true,
     false,
     {{"a", 10}, {"bn", 7}, {"e", 5}, {"f", 6}},
     {1, 3, 5, 6, 7, 9, 10, 50, 2}},
    {"LateBranchWritesAfter",
     false,
     false,
     false,
     true,
     true,
     {{"a", 10}, {"bn", 7}, {"e", 5}, {"f", 6}},
     {1, 3, 5, 6, 7, 9, 10, 50, 2}},
    {"RebuiltMainDrift",
     true,
     false,
     false,
     true,
     false,
     {{"a", 1}, {"c", 3}, {"e", 5}, {"f", 6}},
     {1, 3, 5, 6, 9, 50, 2}},
    {"RebuiltBranchWritesAndMainDrift",
     true,
     true,
     false,
     true,
     false,
     {{"a", 10}, {"bn", 7}, {"e", 5}, {"f", 6}},
     {1, 3, 5, 6, 7, 9, 10, 50, 2}},
    {"RebuiltGlobalMainDrift",
     true,
     false,
     false,
     true,
     false,
     {{"a", 1}, {"b", 2}, {"c", 3}, {"e", 5}, {"f", 6}},
     {1, 2, 3, 5, 6, 9, 50},
     true},
    {"RebuiltGlobalBranchWritesAndMainDrift",
     true,
     true,
     false,
     true,
     false,
     {{"a", 10}, {"b", 2}, {"bn", 7}, {"c", 3}, {"e", 5}, {"f", 6}},
     {1, 2, 3, 5, 6, 7, 9, 10, 50},
     true},
};

class VersioningLateVertexIndexTest : public VersioningIndexTest,
                                      public ::testing::WithParamInterface<LateVertexIndexCase> {};
}  // namespace

// An index main creates after the fork, or re-creates, is not visible at the fork: the branch falls back to a scan and
// reads base state plus its own writes, never main's later state.
TEST_P(VersioningLateVertexIndexTest, BranchReadsBaseStateAndOwnWrites) {
  const auto &c = GetParam();
  const std::vector<std::string> indexes = c.global ? std::vector<std::string>{"GLOBAL INDEX ON :(p)"}
                                                    : std::vector<std::string>{"INDEX ON :L", "INDEX ON :L(p)"};
  const auto each = [&](std::string_view verb) {
    for (const auto &index : indexes) faker.Interpret(std::string(verb) + " " + index);
  };
  if (c.rebuilt) each("CREATE");
  faker.Interpret(kSeedVertices);
  Fork();
  if (c.branch_writes_before) {
    RunStatements(faker, kBranchWrites);
    if (c.branch_labels_b) faker.Interpret("MATCH (n {t:'b'}) SET n:L");
  }
  UseMain();
  if (c.main_drift) RunStatements(faker, kMainDrift);
  if (c.rebuilt) each("DROP");
  each("CREATE");
  Use(faker, "b");
  if (c.branch_writes_after) RunStatements(faker, kBranchWrites);

  const auto want = Tags(c.expected);
  const std::string prop_idx = c.global ? "MATCH (n) WHERE n.p > 0 RETURN n.t AS t ORDER BY t"
                                        : "MATCH (n:L) WHERE n.p > 0 RETURN n.t AS t ORDER BY t";
  EXPECT_EQ(
      PlanHasOperator(ExplainText(faker, prop_idx), c.global ? "ScanAllByVertexProperty" : "ScanAllByLabelProperties"),
      c.rebuilt);
  EXPECT_EQ(StringRows(faker, prop_idx), want);
  if (!c.global) {
    const std::string label_idx = "MATCH (n:L) RETURN n.t AS t ORDER BY t";
    const std::string label_scan = "MATCH (n) WHERE 'L' IN labels(n) RETURN n.t AS t ORDER BY t";
    EXPECT_EQ(PlanHasOperator(ExplainText(faker, label_idx), "ScanAllByLabel"), c.rebuilt);
    EXPECT_FALSE(PlanHasOperator(ExplainText(faker, label_scan), "ScanAllByLabel"));
    EXPECT_EQ(StringRows(faker, label_scan), want) << "the scan disagrees with the hand-derived state";
    EXPECT_EQ(StringRows(faker, label_idx), want);
  }
  for (auto p : c.probe_p) {
    const auto where = std::to_string(p);
    const auto probe = c.global ? "MATCH (n) WHERE n.p = " + where + " RETURN n.t AS t ORDER BY t"
                                : "MATCH (n:L {p: " + where + "}) RETURN n.t AS t ORDER BY t";
    EXPECT_EQ(StringRows(faker, probe), Tags(c.expected, p)) << "p = " << p;
  }
}

INSTANTIATE_TEST_SUITE_P(Cases, VersioningLateVertexIndexTest, ::testing::ValuesIn(kLateVertexIndexCases),
                         [](const ::testing::TestParamInfo<LateVertexIndexCase> &info) {
                           return std::string{info.param.name};
                         });

// Main is the oracle for each range kind (list bound, IS NOT NULL, upper-only bound) on every key part.
TEST_F(VersioningIndexTest, BranchCompositeIndexAppliesEveryRangeToEveryKeyPartLikeMain) {
  faker.Interpret("CREATE INDEX ON :L(q, p)");
  faker.Interpret("UNWIND [[1], [1, 2], [1, 3], [1, null], [null, 1], [2], 5, 'a'] AS v CREATE (:L {p: v, q: 1})");
  faker.Interpret("CREATE (:L {q: 1}), (:L)");

  const std::string project =
      " WITH CASE valueType(n.p) WHEN 'LIST' THEN reduce(s = '', x IN n.p | s + coalesce(toString(x), 'n')) "
      "WHEN 'NULL' THEN 'null' ELSE 'x' + toString(n.p) END AS s ORDER BY s RETURN s";
  const std::string list_bound = "MATCH (n:L) WHERE n.q = 1 AND n.p > [1, 2]" + project;
  const std::vector<std::string> queries{
      list_bound,
      "MATCH (n:L) WHERE n.q = 1 AND n.p IS NOT NULL" + project,
      "MATCH (n:L) WHERE n.q < 5" + project,
  };

  std::vector<Strings> oracle;
  for (auto const &query : queries) {
    ExpectPlanUses(faker, query, "ScanAllByLabelProperties");
    oracle.push_back(StringRows(faker, query));
  }
  EXPECT_EQ(oracle[0], (Strings{"13", "2"})) << "main is the oracle";

  Fork();
  for (size_t i = 0; i < queries.size(); ++i) {
    EXPECT_EQ(StringRows(faker, queries[i]), oracle[i]) << "index ready on both sides: " << queries[i];
  }

  UseMain();
  faker.Interpret("DROP INDEX ON :L(q, p)");
  faker.Interpret("CREATE INDEX ON :L(q, p)");
  Use(faker, "b");
  for (size_t i = 0; i < queries.size(); ++i) {
    ExpectPlanUses(faker, queries[i], "ScanAllByLabelProperties");
    EXPECT_EQ(StringRows(faker, queries[i]), oracle[i]) << "full-scan fallback: " << queries[i];
  }
}

// Main's index fences a one-sided range to the bound's type, so a string never answers `p > 5`.
TEST_F(VersioningIndexTest, BranchRangeScanFencesOneSidedRangesToTheBoundsTypeLikeMain) {
  faker.Interpret("CREATE INDEX ON :L(p)");
  faker.Interpret("UNWIND [3, 7, 'abc', 9.5] AS v CREATE (:L {p: v})");
  const std::vector<std::string> queries{
      "MATCH (n:L) WHERE n.p > 5 RETURN toString(n.p) ORDER BY n.p",
      "MATCH (n:L) WHERE n.p <= 7 RETURN toString(n.p) ORDER BY n.p",
      "MATCH (n:L) WHERE n.p >= 'a' RETURN toString(n.p)",
  };
  std::vector<Strings> oracle;
  for (auto const &query : queries) {
    ExpectPlanUses(faker, query, "ScanAllByLabelProperties");
    oracle.push_back(StringRows(faker, query));
  }
  EXPECT_EQ(oracle[0], (Strings{"7", "9.5"})) << "main is the oracle";

  Fork();
  UseMain();
  faker.Interpret("DROP INDEX ON :L(p)");
  faker.Interpret("CREATE INDEX ON :L(p)");
  Use(faker, "b");
  for (size_t i = 0; i < queries.size(); ++i) {
    EXPECT_EQ(StringRows(faker, queries[i]), oracle[i]) << "full-scan fallback: " << queries[i];
  }
}

// Main indexes a missing nested part as null, so the branch must too.
TEST_F(VersioningIndexTest, BranchCompositeIndexWithANestedPartKeepsAVertexMissingThatPartLikeMain) {
  faker.Interpret("CREATE INDEX ON :L(a, b.c)");
  faker.Interpret(
      "CREATE (:L {id: 1, a: 1, b: {c: 2}}), (:L {id: 2, a: 1}), (:L {id: 3, a: 1, b: 5}), "
      "(:L {id: 4, a: 2, b: {c: 1}})");

  const std::string query = "MATCH (n:L) WHERE n.a = 1 RETURN n.id ORDER BY n.id";
  ExpectPlanUses(faker, query, "ScanAllByLabelProperties");
  const auto oracle = IntRows(faker, query);
  EXPECT_EQ(oracle, (Rows{{1}, {2}, {3}})) << "main is the oracle";

  Fork();
  faker.Interpret("MATCH (n:L) WHERE n.id IN [2, 3] SET n.a = 1");
  EXPECT_EQ(IntRows(faker, query), oracle) << "base rows rechecked after a write to a key part";

  UseMain();
  faker.Interpret("DROP INDEX ON :L(a, b.c)");
  faker.Interpret("CREATE INDEX ON :L(a, b.c)");
  Use(faker, "b");
  ExpectPlanUses(faker, query, "ScanAllByLabelProperties");
  EXPECT_EQ(IntRows(faker, query), oracle) << "full-scan fallback";
}

// MERGE matches with View::NEW: a base vertex whose key an earlier statement moved is matched once, at its new key.
TEST_F(VersioningIndexTest, NewViewScanYieldsABaseVertexWhoseKeyMovedOnceLikeMain) {
  faker.Interpret("CREATE INDEX ON :L(v, w)");
  faker.Interpret("CREATE (:L {id: 1, v: 3, w: 1}), (:L {id: 2, v: 3, w: 5}), (:L {id: 3, v: 4, w: 1})");

  Fork();
  const std::string move = "MATCH (n:L {id: 1}) SET n.w = 2";
  const std::string query = "MERGE (n:L {v: 3}) RETURN n.id ORDER BY n.id";
  faker.Interpret(move);
  ExpectPlanUses(faker, query, "ScanAllByLabelProperties");
  const auto branch_rows = IntRows(faker, query);
  EXPECT_EQ(branch_rows, (Rows{{1}, {2}})) << "each base vertex once";

  UseMain();
  faker.Interpret(move);
  ExpectPlanUses(faker, query, "ScanAllByLabelProperties");
  EXPECT_EQ(IntRows(faker, query), branch_rows) << "main is the oracle";
}

// The branch storage mirrors no vector index, yet a branch-created vertex or edge still omits its vector-indexed
// property when the flag is on, like a base object.
TEST_F(VersioningIndexTest, BranchObjectsOmitVectorIndexedPropertiesWhenFlagOn) {
  const auto settings_dir = data_directory / "settings";
  memgraph::utils::Settings settings(settings_dir);
  memgraph::flags::run_time::Initialize(settings);
  const auto set_omit = [&](bool enabled) {
    settings.SetValue("storage.omit_vector_index_properties_on_return", enabled ? "true" : "false");
  };
  memgraph::utils::OnScopeExit reset_flag{[&] { set_omit(false); }};

  const std::string config = R"( WITH CONFIG {"dimension": 2, "capacity": 10})";
  faker.Interpret("CREATE VECTOR INDEX vi ON :V(emb)" + config);
  faker.Interpret("CREATE VECTOR EDGE INDEX ve ON :E(emb)" + config);
  faker.Interpret("CREATE (:V {id: 1, emb: [1.0, 2.0]})-[:E {id: 1, emb: [1.0, 2.0]}]->(:V {id: 2, emb: [3.0, 4.0]})");
  Fork();
  faker.Interpret("MATCH (a:V {id: 1}) CREATE (a)-[:E {id: 2, emb: [5.0, 6.0]}]->(:V {id: 3, emb: [5.0, 6.0]})");

  set_omit(true);
  auto stream = faker.Interpret("MATCH (:V)-[e:E]->(b:V) RETURN e, b ORDER BY e.id");
  const auto &rows = stream.GetResults();
  ASSERT_EQ(rows.size(), 2U);
  for (const auto &row : rows) {
    const auto &edge = row[0].ValueEdge().properties;
    const auto &vertex = row[1].ValueVertex().properties;
    EXPECT_TRUE(edge.contains("id"));
    EXPECT_FALSE(edge.contains("emb")) << "edge " << edge.at("id").ValueInt();
    EXPECT_TRUE(vertex.contains("id"));
    EXPECT_FALSE(vertex.contains("emb")) << "vertex " << vertex.at("id").ValueInt();
  }
}

// Inside one transaction the label scan, the label-property scan and a full-scan filter agree and stay at the
// snapshot while another session commits on the branch and main commits more; they still agree after COMMIT.
TEST_F(VersioningIndexTest, IndexScansInOneTransactionStayStableWhileOthersCommit) {
  faker.Interpret("CREATE INDEX ON :User");
  faker.Interpret("CREATE INDEX ON :User(age)");
  faker.Interpret("UNWIND range(1, 20) AS i CREATE (:User {id: i, age: i % 5})");
  Fork();
  auto writers = SessionsOnBranch(1);
  auto &writer = *writers[0];
  InterpreterFaker main_session{&interpreter_context, db};
  interpreter_context.auth_checker = &faker.auth_checker;
  UseMain(main_session);

  auto const labelled = "MATCH (n:User) RETURN n.id ORDER BY n.id";
  auto const by_age = "MATCH (n:User) WHERE n.age = 2 RETURN n.id ORDER BY n.id";
  auto const full_labelled = "MATCH (n) WHERE 'User' IN labels(n) RETURN n.id ORDER BY n.id";
  auto const full_by_age = "MATCH (n) WHERE 'User' IN labels(n) AND n.age = 2 RETURN n.id ORDER BY n.id";
  ExpectPlanUses(faker, labelled, "ScanAllByLabel");
  ExpectPlanUses(faker, by_age, "ScanAllByLabelProperties");
  ExpectPlanUses(faker, full_by_age, "ScanAll");
  auto const expect_scans_agree = [&] {
    EXPECT_EQ(IntRows(faker, labelled), IntRows(faker, full_labelled));
    EXPECT_EQ(IntRows(faker, by_age), IntRows(faker, full_by_age));
  };

  faker.Interpret("BEGIN");
  auto const labelled_before = IntRows(faker, labelled);
  auto const by_age_before = IntRows(faker, by_age);
  ASSERT_EQ(labelled_before.size(), 20U);
  ASSERT_EQ(by_age_before, (Rows{{2}, {7}, {12}, {17}}));
  expect_scans_agree();

  writer.Interpret("MATCH (n:User) WHERE n.id <= 10 SET n.age = 2");
  writer.Interpret("MATCH (n:User) WHERE n.id > 15 REMOVE n:User");
  writer.Interpret("MATCH (n:User {id: 3}) DETACH DELETE n");
  writer.Interpret("MATCH (n:User {id: 12}) REMOVE n.age");
  writer.Interpret("CREATE (:User {id: 100, age: 2})");
  main_session.Interpret("MATCH (n:User) WHERE n.id > 10 SET n.age = 2");
  main_session.Interpret("CREATE (:User {id: 200, age: 2})");

  EXPECT_EQ(IntRows(faker, labelled), labelled_before);
  EXPECT_EQ(IntRows(faker, by_age), by_age_before);
  expect_scans_agree();
  faker.Interpret("COMMIT");

  expect_scans_agree();
  EXPECT_EQ(IntRows(faker, by_age), (Rows{{1}, {2}, {4}, {5}, {6}, {7}, {8}, {9}, {10}, {100}}));
  EXPECT_EQ(IntRows(faker, labelled).size(), 15U) << "main's later vertex and age writes never reach the branch";
}

// One branch writer moves a label and a flag from vertex to vertex in a transaction while main adds both to every
// vertex; each reader transaction must see one holder, the same from the label, property and full scans.
TEST_F(VersioningIndexTest, ConcurrentIndexScansSeeExactlyOneHolderOfAMovingLabelAndProperty) {
  constexpr int kVertices = 10;
  constexpr int kRounds = 150;
  faker.Interpret("CREATE INDEX ON :A");
  faker.Interpret("CREATE INDEX ON :T(flag)");
  faker.Interpret("UNWIND range(0, 9) AS i CREATE (:T {id: i, flag: 0})");
  faker.Interpret("MATCH (n:T {id: 0}) SET n:A, n.flag = 1");
  Fork();
  auto sessions = SessionsOnBranch(3);
  InterpreterFaker main_session{&interpreter_context, db};
  interpreter_context.auth_checker = &faker.auth_checker;
  UseMain(main_session);
  std::atomic<int> writers_left{2};
  std::atomic<bool> readers_agree{true};

  {
    std::vector<std::jthread> threads;
    threads.emplace_back([&session = *sessions[0], &writers_left] {
      for (int round = 0; round < kRounds; ++round) {
        session.Interpret("BEGIN");
        session.Interpret("MATCH (n:T {id: " + std::to_string(round % kVertices) + "}) REMOVE n:A SET n.flag = 0");
        session.Interpret("MATCH (n:T {id: " + std::to_string((round + 1) % kVertices) + "}) SET n:A, n.flag = 1");
        session.Interpret("COMMIT");
      }
      --writers_left;
    });
    threads.emplace_back([&session = main_session, &writers_left] {
      for (int round = 0; round < kRounds; ++round) session.Interpret("MATCH (n:T) SET n:A, n.flag = 1");
      --writers_left;
    });
    for (int r = 1; r < 3; ++r) {
      threads.emplace_back([&session = *sessions[r], &writers_left, &readers_agree] {
        do {
          session.Interpret("BEGIN");
          auto const by_label = IntRows(session, "MATCH (n:A) RETURN n.id");
          auto const by_flag = IntRows(session, "MATCH (n:T) WHERE n.flag = 1 RETURN n.id");
          auto const full = IntRows(session, "MATCH (n) WHERE 'A' IN labels(n) RETURN n.id");
          auto const again = IntRows(session, "MATCH (n:A) RETURN n.id");
          session.Interpret("COMMIT");
          if (by_label.size() != 1U || by_flag != by_label || full != by_label || again != by_label) {
            readers_agree = false;  // one holder, the same from every scan, stable inside the transaction
          }
        } while (writers_left.load() > 0);
      });
    }
  }

  EXPECT_TRUE(readers_agree) << "the label moved atomically, main's copies never leak";
  EXPECT_EQ(IntRows(faker, "MATCH (n:A) RETURN n.id"), (Rows{{kRounds % kVertices}}));
  EXPECT_EQ(IntRows(main_session, "MATCH (n:A) RETURN count(n)"), (Rows{{kVertices}}));
}

// Scans skip the merge while the touched gates are clear, so the first write of each kind to a base vertex must set its
// gate: on a fresh branch each write is the only one, and the scans must show it.
TEST_F(VersioningIndexTest, IndexScansNeverHideTheFirstOverlayWriteOfAKind) {
  faker.Interpret("CREATE INDEX ON :L");
  faker.Interpret("CREATE INDEX ON :L(p)");
  faker.Interpret("CREATE GLOBAL INDEX ON :(p)");
  faker.Interpret("UNWIND range(0, 3) AS i CREATE (:L {id: i, p: i})");
  faker.Interpret("CREATE (:K {id: 4, p: 4})");

  struct Case {
    std::string write;
    Rows label_rows;
    Rows label_property_rows;
    Rows property_rows;
  };

  std::vector<Case> const cases{
      {"MATCH (n {id: 1}) REMOVE n:L", {{0}, {2}, {3}}, {{0}, {2}, {3}}, {{0}, {1}, {2}, {3}, {4}}},
      {"MATCH (n {id: 4}) SET n:L", {{0}, {1}, {2}, {3}, {4}}, {{0}, {1}, {2}, {3}, {4}}, {{0}, {1}, {2}, {3}, {4}}},
      {"MATCH (n {id: 1}) SET n.p = -5", {{0}, {1}, {2}, {3}}, {{0}, {2}, {3}}, {{0}, {2}, {3}, {4}}},
      {"MATCH (n {id: 2}) REMOVE n.p", {{0}, {1}, {2}, {3}}, {{0}, {1}, {3}}, {{0}, {1}, {3}, {4}}},
      {"MATCH (n {id: 3}) DETACH DELETE n", {{0}, {1}, {2}}, {{0}, {1}, {2}}, {{0}, {1}, {2}, {4}}},
  };
  for (size_t i = 0; i < cases.size(); ++i) {
    auto const &c = cases[i];
    Fork("b" + std::to_string(i));
    faker.Interpret(c.write);
    EXPECT_EQ(IntRows(faker, "MATCH (n:L) RETURN n.id ORDER BY n.id"), c.label_rows) << c.write;
    EXPECT_EQ(IntRows(faker, "MATCH (n:L) WHERE n.p >= 0 RETURN n.id ORDER BY n.id"), c.label_property_rows) << c.write;
    EXPECT_EQ(IntRows(faker, "MATCH (n) WHERE n.p >= 0 RETURN n.id ORDER BY n.id"), c.property_rows) << c.write;
  }
}

namespace {

// Opens branch scans through the DbAccessor of the session's open transaction, to see how many rows the stream pulled.
class StreamProbe {
 public:
  StreamProbe(InterpreterFaker &session, std::string_view label, std::string_view property)
      : ctx_(session.interpreter.current_db_.execution_db_accessor_->branch_context()) {
    EXPECT_NE(ctx_, nullptr);
    label_ = ctx_->main().NameToLabel(label);
    edge_type_ = ctx_->main().NameToEdgeType(label);
    property_ = ctx_->main().NameToProperty(property);
    id_ = ctx_->main().NameToProperty("id");
  }

  memgraph::query::DbAccessor Dba() const { return memgraph::query::DbAccessor{ctx_}; }

  memgraph::storage::LabelId label() const { return label_; }

  // The edge type named like the label, for the edge scans.
  memgraph::storage::EdgeTypeId edge_type() const { return edge_type_; }

  memgraph::storage::PropertyId property() const { return property_; }

  // The `id` of each row `iterable` yields; `between` runs once after `steps` rows were taken.
  template <typename Iterable>
  std::vector<int64_t> Ids(Iterable &iterable, size_t limit = std::numeric_limits<size_t>::max(), size_t steps = 0,
                           std::function<void()> const &between = {}) const {
    std::vector<int64_t> out;
    for (auto it = iterable.begin(); it != iterable.end() && out.size() < limit; ++it) {
      auto id = (*it).GetProperty(memgraph::storage::View::OLD, id_);
      out.push_back(id.has_value() ? id->ValueInt() : -1);
      if (between && out.size() == steps) between();
    }
    return out;
  }

 private:
  memgraph::versioning::BranchContext *ctx_;
  memgraph::storage::LabelId label_;
  memgraph::storage::EdgeTypeId edge_type_;
  memgraph::storage::PropertyId property_;
  memgraph::storage::PropertyId id_;
};

}  // namespace

// Every row the scan yields comes from an overlay: main's index holds no row in the range at all.
TEST_F(VersioningIndexTest, StreamedRangeScanYieldsOverlaysWithNoNativeVertexOnTheBranch) {
  faker.Interpret("CREATE INDEX ON :L(p)");
  faker.Interpret(R"(CREATE INDEX ON :L(p) WITH CONFIG {"order": "DESC"})");
  faker.Interpret("UNWIND range(0, 9) AS i CREATE (:L {id: i, p: i})");
  Fork();
  faker.Interpret("MATCH (n:L) WHERE n.id IN [7, 2, 5] SET n.p = n.id + 100");

  auto const above = "MATCH (n:L) WHERE n.p >= 100 RETURN n.id, n.p ORDER BY n.p";
  auto const all = "MATCH (n:L) WHERE n.p >= 0 RETURN n.id ORDER BY n.p";
  auto const expect_rows = [&] {
    EXPECT_EQ(IntRows(faker, above), (Rows{{2, 102}, {5, 105}, {7, 107}}));
    EXPECT_EQ(IntRows(faker, std::string(above) + " DESC"), (Rows{{7, 107}, {5, 105}, {2, 102}}));
    EXPECT_EQ(IntRows(faker, all), (Rows{{0}, {1}, {3}, {4}, {6}, {8}, {9}, {2}, {5}, {7}}));
    EXPECT_EQ(IntRows(faker, std::string(all) + " DESC"), (Rows{{7}, {5}, {2}, {9}, {8}, {6}, {4}, {3}, {1}, {0}}));
  };
  ExpectPlanUses(faker, above, "ScanAllByLabelProperties");
  for (auto const *query : {above, all}) {
    ExpectNoOrderBy(faker, query);
    ExpectNoOrderBy(faker, std::string(query) + " DESC");
  }
  expect_rows();

  // Re-created indexes are not ready at the fork: the same rows through the full-scan fallback, in both directions.
  UseMain();
  faker.Interpret("DROP INDEX ON :L(p)");
  faker.Interpret(R"(DROP INDEX ON :L(p) WITH CONFIG {"order": "DESC"})");
  faker.Interpret("CREATE INDEX ON :L(p)");
  faker.Interpret(R"(CREATE INDEX ON :L(p) WITH CONFIG {"order": "DESC"})");
  Use(faker, "b");
  expect_rows();
}

namespace {
struct ScanOrderCase {
  const char *name;
  // Main's DDL after the fork.
  std::vector<std::string_view> main_ddl;
};

class VersioningScanOrderTest : public VersioningIndexTest, public ::testing::WithParamInterface<ScanOrderCase> {};
}  // namespace

// Main dropping or re-creating one order of a two-order pair after the fork must not let the other order's readiness
// stand in for it: the branch scans in the order it was asked for, from the base state.
TEST_P(VersioningScanOrderTest, BranchScansInTheOrderAskedForFromTheBaseState) {
  faker.Interpret("CREATE INDEX ON :L(p)");
  faker.Interpret(R"(CREATE INDEX ON :L(p) WITH CONFIG {"order": "DESC"})");
  faker.Interpret("UNWIND range(0, 4) AS i CREATE (:L {id: i, p: i + 1})");
  Fork();
  UseMain();
  for (auto const ddl : GetParam().main_ddl) faker.Interpret(std::string(ddl));
  Use(faker, "b");

  auto const query = "MATCH (n:L) WHERE n.p > 0 RETURN n.id ORDER BY n.p";
  EXPECT_EQ(IntRows(faker, query), (Rows{{0}, {1}, {2}, {3}, {4}}));
  EXPECT_EQ(IntRows(faker, std::string(query) + " DESC"), (Rows{{4}, {3}, {2}, {1}, {0}}));
}

INSTANTIATE_TEST_SUITE_P(
    Orders, VersioningScanOrderTest,
    ::testing::Values(ScanOrderCase{"MainRecreatesAscAndAddsARow",
                                    {"DROP INDEX ON :L(p)", "CREATE INDEX ON :L(p)", "CREATE (:L {id: 9, p: 9})"}},
                      ScanOrderCase{"MainDropsDesc", {R"(DROP INDEX ON :L(p) WITH CONFIG {"order": "DESC"})"}}),
    [](const ::testing::TestParamInfo<ScanOrderCase> &info) { return std::string{info.param.name}; });

// A key-changing write still open in another session leaves main's row where it was.
TEST_F(VersioningIndexTest, StreamedScansKeepMainsRowForAnUncommittedKeyChange) {
  faker.Interpret("CREATE INDEX ON :L(p)");
  faker.Interpret("UNWIND range(1, 4) AS i CREATE (:L {id: i, p: i})");
  Fork();
  auto writers = SessionsOnBranch(1);
  auto &writer = *writers[0];

  auto const query = "MATCH (n:L) WHERE n.p >= 0 RETURN n.id ORDER BY n.p";
  ExpectPlanUses(faker, query, "ScanAllByLabelProperties");
  ExpectNoOrderBy(faker, query);

  writer.Interpret("BEGIN");
  writer.Interpret("MATCH (n:L {id: 3}) SET n.p = 60");
  writer.Interpret("MATCH (n:L {id: 4}) REMOVE n:L");
  EXPECT_EQ(IntRows(faker, query), (Rows{{1}, {2}, {3}, {4}})) << "another session's open writes are invisible";
  writer.Interpret("COMMIT");
  EXPECT_EQ(IntRows(faker, query), (Rows{{1}, {2}, {3}}));
  EXPECT_EQ(IntRows(faker, "MATCH (n:L {p: 60}) RETURN n.id"), (Rows{{3}}));
}

// Main's branched hint is shared by every branch: a row only ANOTHER branch touched is still main's row here, and a row
// this branch deleted stays deleted although the other branch touched it too.
TEST_F(VersioningIndexTest, ScansYieldARowOnlyAnotherBranchTouchedAndSkipOneDeletedHere) {
  faker.Interpret("CREATE INDEX ON :L(p)");
  faker.Interpret("CREATE INDEX ON :L");
  faker.Interpret("UNWIND range(1, 6) AS i CREATE (:L {id: i, p: i})");
  Fork("other");  // faker is on "other" from here on
  faker.Interpret("MATCH (n:L {id: 2}) SET n.p = 20");
  faker.Interpret("MATCH (n:L {id: 3}) DETACH DELETE n");
  faker.Interpret("MATCH (n:L {id: 4}) REMOVE n:L");
  faker.Interpret("MATCH (n:L {id: 5}) SET n.q = 1");

  auto created = db->version_store()->CreateBranch("b");
  ASSERT_TRUE(created) << created.error();
  auto sessions = SessionsOnBranch(1, "b");
  auto &here = *sessions[0];

  auto const by_label = "MATCH (n:L) RETURN n.id ORDER BY n.id";
  auto const by_p = "MATCH (n:L) WHERE n.p >= 0 RETURN n.id ORDER BY n.p";
  ExpectNoOrderBy(here, by_p);
  EXPECT_EQ(IntRows(here, by_label), (Rows{{1}, {2}, {3}, {4}, {5}, {6}}))
      << "b does not see the other branch's writes";
  EXPECT_EQ(IntRows(here, by_p), (Rows{{1}, {2}, {3}, {4}, {5}, {6}}));

  here.Interpret("MATCH (n:L {id: 2}) DETACH DELETE n");  // the other branch touched row 2 as well
  EXPECT_EQ(IntRows(here, by_label), (Rows{{1}, {3}, {4}, {5}, {6}}));
  EXPECT_EQ(IntRows(here, by_p), (Rows{{1}, {3}, {4}, {5}, {6}}));
  EXPECT_EQ(IntRows(here, "MATCH (n:L) RETURN count(n)"), (Rows{{5}}));
  EXPECT_EQ(IntRows(here, "MATCH (n:L {p: 3}) RETURN n.id"), (Rows{{3}}))
      << "row 3 is deleted on the other branch only";

  EXPECT_EQ(IntRows(faker, by_label), (Rows{{1}, {2}, {5}, {6}})) << "the other branch still has its own view";
}

// The first rows of a keyed or global streamed scan come in index order, whichever side of the merge they are on.
TEST_F(VersioningIndexTest, StreamedScansYieldTheFirstRowsInIndexOrder) {
  faker.Interpret("CREATE INDEX ON :L(p)");
  faker.Interpret(R"(CREATE INDEX ON :L(p) WITH CONFIG {"order": "DESC"})");
  faker.Interpret("CREATE GLOBAL INDEX ON :(p)");
  faker.Interpret("UNWIND range(1, 300) AS i CREATE (:L {id: i, p: i})");
  Fork();
  faker.Interpret("MATCH (n:L {id: 200}) SET n.p = 500");
  faker.Interpret("MATCH (n:L {id: 250}) SET n.p = 0");

  faker.Interpret("BEGIN");
  faker.Interpret("RETURN 1");
  StreamProbe probe(faker, "L", "p");
  auto dba = probe.Dba();
  auto const view = memgraph::storage::View::OLD;
  std::array const paths{memgraph::storage::PropertyPath{probe.property()}};
  std::array const ranges{memgraph::storage::PropertyValueRange::IsNotNull()};

  auto keyed = dba.Vertices(view, probe.label(), paths, ranges);
  EXPECT_EQ(probe.Ids(keyed, 3), (std::vector<int64_t>{250, 1, 2}));

  auto descending = dba.Vertices(view, probe.label(), paths, ranges, memgraph::storage::IndexOrder::DESC);
  EXPECT_EQ(probe.Ids(descending, 1), (std::vector<int64_t>{200}));

  auto global = dba.Vertices(view, probe.property());
  EXPECT_EQ(probe.Ids(global, 1), (std::vector<int64_t>{250}));

  faker.Interpret("ROLLBACK");

  EXPECT_EQ(IntRows(faker, "MATCH (n:L) WHERE n.p >= 0 RETURN n.id ORDER BY n.p LIMIT 2"), (Rows{{250}, {1}}));
  EXPECT_EQ(IntRows(faker, "MATCH (n:L) WHERE n.p >= 0 RETURN n.id ORDER BY n.p DESC LIMIT 2"), (Rows{{200}, {300}}));
}

// A scan under way sees the rows of its start whatever other sessions commit while it steps: each row once, none lost
// to a key that moves ahead of or behind the cursor.
TEST_F(VersioningIndexTest, StreamedScanInFlightIsStableWhileAnotherSessionCommitsKeyChanges) {
  faker.Interpret("CREATE INDEX ON :L(p)");
  faker.Interpret("CREATE INDEX ON :L");
  faker.Interpret("CREATE GLOBAL INDEX ON :(p)");
  faker.Interpret("UNWIND range(1, 12) AS i CREATE (:L {id: i, p: i})");
  Fork();
  auto writers = SessionsOnBranch(1);
  auto &writer = *writers[0];
  writer.Interpret("MATCH (n:L {id: 4}) SET n.p = 40");  // before the scan opens: a branch-storage row

  faker.Interpret("BEGIN");
  faker.Interpret("RETURN 1");
  StreamProbe probe(faker, "L", "p");
  auto dba = probe.Dba();
  std::array const paths{memgraph::storage::PropertyPath{probe.property()}};
  std::array const ranges{memgraph::storage::PropertyValueRange::IsNotNull()};
  auto const view = memgraph::storage::View::OLD;

  auto reference = dba.Vertices(view, probe.label(), paths, ranges);
  auto const expected = probe.Ids(reference);
  ASSERT_EQ(expected, (std::vector<int64_t>{1, 2, 3, 5, 6, 7, 8, 9, 10, 11, 12, 4}));

  auto keyed = dba.Vertices(view, probe.label(), paths, ranges);
  auto const seen = probe.Ids(keyed, std::numeric_limits<size_t>::max(), 2, [&] {
    writer.Interpret("MATCH (n:L {id: 11}) SET n.p = -1");  // ahead of the cursor, to the front
    writer.Interpret("MATCH (n:L {id: 1}) SET n.p = 500");  // behind the cursor, to the back
    writer.Interpret("MATCH (n:L {id: 5}) REMOVE n:L");
    writer.Interpret("MATCH (n:L {id: 6}) DETACH DELETE n");
    writer.Interpret("MATCH (n:L {id: 4}) SET n.p = 4");
  });
  EXPECT_EQ(seen, expected);

  auto global = dba.Vertices(view, probe.property());
  auto const seen_global = probe.Ids(
      global, std::numeric_limits<size_t>::max(), 3, [&] { writer.Interpret("MATCH (n:L {id: 8}) SET n.p = 800"); });
  EXPECT_EQ(seen_global.size(), 12U);
  EXPECT_EQ(std::set<int64_t>(seen_global.begin(), seen_global.end()).size(), 12U);
  faker.Interpret("ROLLBACK");
}

// Under READ COMMITTED a scan re-checks every row as it reaches it, so a row another transaction deleted or moved out
// of the key after the scan opened is left out. The branch's scans must do the same, whichever path they opened on.
TEST_F(VersioningIndexTest, ReadCommittedIndexScansRecheckRowsChangedAfterTheScanOpenedLikeMain) {
  using memgraph::storage::PropertyValue;
  using memgraph::storage::PropertyValueRange;
  using Bound = memgraph::utils::Bound<PropertyValue>;
  enum class Scan { kLabel, kEquality, kRange };

  struct Case {
    Scan scan;
    std::string mutation;
  };

  std::vector<Case> const cases{{Scan::kLabel, "DETACH DELETE n"},
                                {Scan::kEquality, "SET n.p = 9"},
                                {Scan::kEquality, "DETACH DELETE n"},
                                {Scan::kRange, "DETACH DELETE n"}};
  for (size_t k = 0; k < cases.size(); ++k) {
    auto const label = "C" + std::to_string(k);
    faker.Interpret("CREATE INDEX ON :" + label);
    faker.Interpret("CREATE INDEX ON :" + label + "(p)");
    faker.Interpret("UNWIND range(1, 3) AS i CREATE (:" + label + " {id: " + std::to_string(k * 10) + " + i, p: 5})");
  }
  // A branch of its own per case: what a branch has changed switches its scans to the checked paths for good.
  for (size_t k = 0; k < cases.size(); ++k) Fork("b" + std::to_string(k));
  InterpreterFaker main_reader{&interpreter_context, db};
  InterpreterFaker main_writer{&interpreter_context, db};
  interpreter_context.auth_checker = &faker.auth_checker;
  UseMain(main_reader);
  UseMain(main_writer);

  // Rows with equal keys come in no fixed order, so the writer changes a vertex the scan has not reached, whichever it
  // is, and the rows are named by role: F the first pulled, T the changed one, O the other. Each reads "role:p", or
  // "role:" and what went wrong.
  auto const run = [&](InterpreterFaker &reader, InterpreterFaker &writer, size_t k) {
    auto const label = "C" + std::to_string(k);
    reader.Interpret("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED");
    reader.Interpret("BEGIN");
    reader.Interpret("RETURN 1");
    auto &dba = *reader.interpreter.current_db_.execution_db_accessor_;
    if (auto *branch = dba.branch_context()) {
      EXPECT_EQ(branch->GetTransaction()->isolation_level, memgraph::storage::IsolationLevel::READ_COMMITTED);
    }
    auto const label_id = dba.NameToLabel(label);
    auto const id = dba.NameToProperty("id");
    auto const property = dba.NameToProperty("p");
    std::array const paths{memgraph::storage::PropertyPath{property}};
    auto const view = memgraph::storage::View::OLD;
    std::array const equality{
        PropertyValueRange::Bounded(Bound(PropertyValue(5), memgraph::utils::BoundType::INCLUSIVE),
                                    Bound(PropertyValue(5), memgraph::utils::BoundType::INCLUSIVE))};
    std::array const range{
        PropertyValueRange::Bounded(Bound(PropertyValue(4), memgraph::utils::BoundType::EXCLUSIVE), std::nullopt)};
    auto rows = [&] {
      switch (cases[k].scan) {
        case Scan::kLabel:
          return dba.Vertices(view, label_id);
        case Scan::kEquality:
          return dba.Vertices(view, label_id, paths, equality);
        case Scan::kRange:
          break;
      }
      return dba.Vertices(view, label_id, paths, range);
    }();
    auto const first_of_label = static_cast<int64_t>(k * 10);
    int64_t first = -1;
    int64_t target = -1;
    Strings out;
    for (auto it = rows.begin(); it != rows.end(); ++it) {
      std::string text;
      int64_t row = -1;
      try {
        auto const row_id = (*it).GetProperty(view, id);
        auto const row_p = (*it).GetProperty(view, property);
        if (row_id && row_p) {
          row = row_id->ValueInt();
          text = std::to_string(row_p->ValueInt());
        } else {
          text = "error";
        }
      } catch (std::exception const &e) {
        text = std::string("threw: ") + e.what();
      }
      if (out.empty()) {
        first = row;
        target = first == first_of_label + 1 ? first_of_label + 2 : first_of_label + 1;
        out.push_back("F:" + text);
        writer.Interpret("MATCH (n:" + label + " {id: " + std::to_string(target) + "}) " + cases[k].mutation);
      } else {
        out.push_back((row == target || row < 0 ? "T:" : "O:") + text);
      }
    }
    std::ranges::sort(out);
    reader.Interpret("ROLLBACK");
    return out;
  };

  for (size_t k = 0; k < cases.size(); ++k) {
    auto const on_main = run(main_reader, main_writer, k);
    auto branch_sessions = SessionsOnBranch(2, "b" + std::to_string(k));
    auto const on_branch = run(*branch_sessions[0], *branch_sessions[1], k);
    EXPECT_FALSE(on_main.empty());
    EXPECT_EQ(on_branch, on_main) << "case " << k << " (" << cases[k].mutation << ")";
  }
}

// After each random write, some rolled back, the label, label-property (plain and composite, both orders, with ranges)
// and global-property scans must equal the same questions asked of a full scan.
TEST_F(VersioningIndexTest, StreamedScansEqualFullScansAfterRandomKeyChanges) {
  faker.Interpret("CREATE INDEX ON :L(a)");
  faker.Interpret(R"(CREATE INDEX ON :L(a) WITH CONFIG {"order": "DESC"})");
  faker.Interpret("CREATE INDEX ON :L(a, b)");
  faker.Interpret("CREATE INDEX ON :L");
  faker.Interpret("CREATE INDEX ON :K");
  faker.Interpret("CREATE GLOBAL INDEX ON :(a)");
  faker.Interpret("UNWIND range(0, 15) AS i CREATE (:L {id: i, a: i % 6, b: i % 4})");
  faker.Interpret("MATCH (n:L) WHERE n.id % 2 = 1 SET n:K");
  faker.Interpret("UNWIND range(16, 21) AS i CREATE (:M {id: i, a: i % 6})");
  Fork();

  struct Check {
    std::string indexed;
    std::string reference;
    std::string_view op;
  };

  auto const sorted_ids = [](Rows rows) {
    std::ranges::sort(rows);
    return rows;
  };
  std::vector<Check> const checks{
      {"MATCH (n:L) WHERE n.a >= 2 AND n.a <= 4 RETURN n.a ORDER BY n.a",
       "MATCH (n) WHERE 'L' IN labels(n) AND n.a >= 2 AND n.a <= 4 RETURN n.a ORDER BY n.a",
       "ScanAllByLabelProperties"},
      {"MATCH (n:L) WHERE n.a >= 0 RETURN n.a ORDER BY n.a DESC",
       "MATCH (n) WHERE 'L' IN labels(n) AND n.a >= 0 RETURN n.a ORDER BY n.a DESC",
       "ScanAllByLabelProperties"},
      {"MATCH (n:L) WHERE n.a = 3 RETURN n.id ORDER BY n.id",
       "MATCH (n) WHERE 'L' IN labels(n) AND n.a = 3 RETURN n.id ORDER BY n.id",
       "ScanAllByLabelProperties"},
      {"MATCH (n:L) WHERE n.a >= 0 AND n.b >= 0 RETURN n.a, n.b ORDER BY n.a, n.b",
       "MATCH (n) WHERE 'L' IN labels(n) AND n.a >= 0 AND n.b >= 0 RETURN n.a, n.b ORDER BY n.a, n.b",
       "ScanAllByLabelProperties"},
      {"MATCH (n:L) WHERE n.a = 1 RETURN n.id, coalesce(n.b, -1) ORDER BY n.id",
       "MATCH (n) WHERE 'L' IN labels(n) AND n.a = 1 RETURN n.id, coalesce(n.b, -1) ORDER BY n.id",
       "ScanAllByLabelProperties"},
      {"MATCH (n) WHERE n.a >= 1 RETURN n.a ORDER BY n.a",
       "MATCH (n) WHERE n.a IS NOT NULL AND n.a >= 1 RETURN n.a ORDER BY n.a",
       "ScanAllByVertexProperty"},
      {"MATCH (n:L) RETURN n.id ORDER BY n.id",
       "MATCH (n) WHERE 'L' IN labels(n) RETURN n.id ORDER BY n.id",
       "ScanAllByLabel"},
      {"MATCH (n:K) RETURN n.id ORDER BY n.id",
       "MATCH (n) WHERE 'K' IN labels(n) RETURN n.id ORDER BY n.id",
       "ScanAllByLabel"},
      {"MATCH (n:L:K) RETURN n.id ORDER BY n.id",
       "MATCH (n) WHERE 'L' IN labels(n) AND 'K' IN labels(n) RETURN n.id ORDER BY n.id",
       "ScanAllByLabel"},
  };
  for (auto const &check : checks) ExpectPlanUses(faker, check.indexed, check.op);
  EXPECT_FALSE(PlanHasOperator(ExplainText(faker, checks[0].indexed), "OrderBy")) << "the index order is main's";

  auto const expect_equal = [&](std::string const &where) {
    for (auto const &check : checks) {
      EXPECT_EQ(IntRows(faker, check.indexed), IntRows(faker, check.reference)) << where << ": " << check.indexed;
    }
    EXPECT_EQ(sorted_ids(IntRows(faker, "MATCH (n:L) WHERE n.a >= 0 RETURN n.id")),
              sorted_ids(IntRows(faker, "MATCH (n) WHERE 'L' IN labels(n) AND n.a >= 0 RETURN n.id")))
        << where;
  };

  expect_equal("at the fork");
  for (uint32_t seed = 1; seed <= 10; ++seed) {
    std::mt19937 rng(seed);
    std::vector<int> targets(26);  // the fork's vertices, then the branch-native ones as they are created
    std::iota(targets.begin(), targets.end(), 0);
    // Deterministic key histories on one fork vertex (fork value a = id % 6) and one more to delete after a move.
    {
      auto const moved = seed;
      auto const fork_a = moved % 6;
      auto const set_a = [&](uint32_t id, uint32_t a) {
        faker.Interpret("MATCH (n:L {id: " + std::to_string(id) + "}) SET n.a = " + std::to_string(a));
      };
      auto const tag = "seed " + std::to_string(seed) + " key history ";
      set_a(moved, fork_a + 1);  // move away from the fork key
      expect_equal(tag + "move");
      set_a(moved, fork_a);  // move back: the branch-storage entry's key equals the fork's, so it must still yield once
      expect_equal(tag + "move back");
      set_a(moved, fork_a + 2);
      faker.Interpret("BEGIN");
      set_a(moved, fork_a + 3);
      faker.Interpret("ROLLBACK");  // an aborted key write on a vertex that already has a committed move
      expect_equal(tag + "aborted move");
      faker.Interpret("BEGIN");
      set_a(moved, fork_a + 4);
      set_a(moved, fork_a);  // move and move back inside one transaction
      faker.Interpret("COMMIT");
      expect_equal(tag + "move and back in one transaction");
      auto const doomed = 10 + seed % 6;
      set_a(doomed, 6);
      expect_equal(tag + "move before delete");
      faker.Interpret("MATCH (n:L {id: " + std::to_string(doomed) + "}) DETACH DELETE n");
      expect_equal(tag + "delete after move");
    }
    for (int step = 0; step < 14; ++step) {
      auto const statement = RandomWrite(faker, rng, targets, 100 + static_cast<int>(seed) * 20 + step, false);
      expect_equal("seed " + std::to_string(seed) + " after `" + statement + "`");
    }
    faker.Interpret("BEGIN");
    expect_equal("seed " + std::to_string(seed) + " inside one transaction");
    faker.Interpret("COMMIT");
  }
}

class VersioningEqualityLookupTest : public VersioningIndexTest {
 protected:
  // The random-write history on a fresh branch; the number of lookups that differ from
  // the same lookup answered by a scan.
  size_t RunOracle();
};

// Full-key equality lookups of a branch, answered by main's index plus the branch's veto when the branch-storage index
// has no entry for the key, equal the same lookups answered by a scan, whatever writes the branch made: every lookup
// agrees with the reference after every write.
size_t VersioningEqualityLookupTest::RunOracle() {
  size_t mismatches = 0;
  faker.Interpret("CREATE INDEX ON :L(a)");
  faker.Interpret(R"(CREATE INDEX ON :L(a) WITH CONFIG {"order": "DESC"})");
  faker.Interpret("CREATE INDEX ON :L(a, b)");
  faker.Interpret("CREATE INDEX ON :L");
  faker.Interpret("UNWIND range(0, 23) AS i CREATE (:L {id: i, a: i % 6, b: i % 4})");
  faker.Interpret("UNWIND range(24, 27) AS i CREATE (:M {id: i, a: i % 6, b: i % 4})");
  Fork();

  auto const single = [](int a) { return "n.a = " + std::to_string(a); };
  auto const composite = [](int a, int b) { return "n.a = " + std::to_string(a) + " AND n.b = " + std::to_string(b); };
  ExpectPlanUses(faker, "MATCH (n:L) WHERE " + single(3) + " RETURN n.id", "ScanAllByLabelProperties");
  ExpectPlanUses(faker, "MATCH (n:L) WHERE " + composite(3, 1) + " RETURN n.id", "ScanAllByLabelProperties");

  auto const check_all = [&](std::string const &where) {
    {
      auto const compare = [&](std::string const &predicate) {
        auto const indexed = IntRows(faker, "MATCH (n:L) WHERE " + predicate + " RETURN n.id ORDER BY n.id");
        auto const reference =
            IntRows(faker, "MATCH (n) WHERE 'L' IN labels(n) AND " + predicate + " RETURN n.id ORDER BY n.id");
        if (indexed != reference) {
          ++mismatches;
          ADD_FAILURE() << where << ": " << predicate;
        }
      };
      for (int a = 0; a <= 7; ++a) compare(single(a));
      compare("n.a = 3.0");  // an equal double is the same key
      for (int a = 0; a <= 5; ++a) {
        for (int b = 0; b <= 3; ++b) compare(composite(a, b));
      }
    }
  };
  check_all("at the fork");

  for (uint32_t seed = 1; seed <= 6; ++seed) {
    std::mt19937 rng(seed);
    std::vector<int> targets(28);
    std::iota(targets.begin(), targets.end(), 0);
    // A base vertex that holds the key properties but not the label gains it: the branch-storage index then holds a key
    // whose value the branch never wrote.
    auto const gains_label = "MATCH (n:M {id: " + std::to_string(24 + (seed % 4)) + "}) SET n:L";
    faker.Interpret(gains_label);
    check_all("seed " + std::to_string(seed) + " after `" + gains_label + "`");
    for (int step = 0; step < 10; ++step) {
      auto const statement = RandomWrite(faker, rng, targets, 100 + static_cast<int>(seed) * 20 + step, true);
      check_all("seed " + std::to_string(seed) + " after `" + statement + "`");
    }
  }
  return mismatches;
}

TEST_F(VersioningEqualityLookupTest, EqualityLookupsEqualFullScansAfterRandomWrites) { EXPECT_EQ(RunOracle(), 0U); }

TEST_F(VersioningEqualityLookupTest, EqualityLookupsOfUntouchedDeletedMovedAbsentAndRolledBackKeys) {
  faker.Interpret("CREATE INDEX ON :L(a)");
  faker.Interpret("CREATE (:L {id: 1, a: 1}), (:L {id: 2, a: 2}), (:L {id: 3, a: 3}), (:L {id: 4, a: 5})");
  Fork();
  ExpectPlanUses(faker, "MATCH (n:L) WHERE n.a = 1 RETURN count(n)", "ScanAllByLabelProperties");
  faker.Interpret("MATCH (n:L {id: 2}) DETACH DELETE n");
  faker.Interpret("MATCH (n:L {id: 3}) SET n.a = 4");
  faker.Interpret("BEGIN");
  faker.Interpret("MATCH (n:L {id: 4}) SET n.a = 7");
  faker.Interpret("ROLLBACK");

  auto const expect_counts = [&](std::string const &view) {
    // key -> rows: a untouched, b deleted, c moved away, c' moved to, z absent everywhere, d' rolled back
    for (auto const &[key, rows] :
         std::vector<std::pair<int, int64_t>>{{1, 1}, {2, 0}, {3, 0}, {4, 1}, {9, 0}, {7, 0}}) {
      auto const where = "n.a = " + std::to_string(key);
      auto const indexed = IntRows(faker, "MATCH (n:L) WHERE " + where + " RETURN n.id ORDER BY n.id");
      auto const scan = IntRows(faker, "MATCH (n) WHERE 'L' IN labels(n) AND " + where + " RETURN n.id ORDER BY n.id");
      EXPECT_EQ(indexed, scan) << view << " key " << key;
      EXPECT_EQ(static_cast<int64_t>(indexed.size()), rows) << view << " key " << key;
    }
  };
  expect_counts("OLD");
  faker.Interpret("BEGIN");
  expect_counts("NEW, no uncommitted writes");
  faker.Interpret("ROLLBACK");
  faker.Interpret("BEGIN");
  faker.Interpret("MATCH (n:L {id: 4}) SET n.a = 8");
  expect_counts("NEW, unrelated uncommitted write");
  faker.Interpret("ROLLBACK");
  expect_counts("OLD after rollback");
}
