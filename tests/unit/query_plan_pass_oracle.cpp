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

// Holds reading a set of properties in one pass to what reading them one at a time answers, over
// generated queries rather than over the shapes somebody thought to write down.

#include <string>
#include <string_view>
#include <vector>

#include "gtest/gtest.h"

#include "query_execution_fixture.hpp"

class PassOracle : public QueryExecutionFixture {
 protected:
  std::string SuiteName() const override { return "query_plan_pass_oracle"; }
};

namespace {

std::string ForRecord(std::string_view shape, std::string_view record) {
  auto filled = std::string{};
  for (size_t at = 0; at < shape.size();) {
    if (shape.compare(at, 3, "{r}") == 0) {
      filled += record;
      at += 3;
      continue;
    }
    filled += shape[at++];
  }
  return filled;
}

/// Every query shape along the axes a pass can be wrong on: where the record comes from, what the
/// predicate asks of it, whether a later clause reads a slot the predicate filled, what the query
/// writes to the property, and what the query does with the value.
///
/// A combination this spells wrongly is kept rather than filtered. Refusing is an answer, and both
/// plans for a query have to refuse it alike.
///
/// What the predicate asks, what the query writes and what it does with the value are crossed with
/// one another in full, those being the three a pass weighs against each other. Where the record
/// comes from and what stands between are turned through their values alongside, so every one of
/// them is reached and paired with each of the three, without the whole five-way product. Under an
/// instrumented build that product takes longer than one test is allowed, and what it adds over
/// this are combinations of four axes and more at once.
std::vector<std::string> ShapesAPassCouldBeWrongOn() {
  // Two turns, so a triple is tried against more than one pattern and middle clause.
  static constexpr auto kTurns = std::size_t{2};

  static constexpr std::string_view kPatterns[] = {
      "MATCH (a)-[:E]->(b)",
      "MATCH (a)",
      // Leaves the record Null wherever the expansion found nothing, so a pass has to answer a
      // whole record's slots with Null for some rows of the same query and read for the rest.
      "MATCH (a) OPTIONAL MATCH (a)-[:E]->(b)",
  };
  static constexpr std::string_view kRecords[] = {"b", "a", "b"};
  static constexpr std::string_view kPredicates[] = {
      "",
      "WHERE {r}.p > 1 AND {r}.p < 50",
      "WHERE {r}.p > 1 AND {r}.q < 50",
      // Starts the scan at a, which leaves the predicate on the record above the expansion.
      "WHERE a.id >= 1 AND {r}.p > 1 AND {r}.p < 50",
      // Holds a whole plan branch of its own, which the predicate's other terms are tested
      // alongside. A pass hung inside that branch reads for the operators in it rather than for
      // this predicate.
      "WHERE EXISTS { MATCH ({r})-[:E]->() } AND {r}.p > 1 AND {r}.p < 50",
      "WHERE size([({r})-[:E]->() | 1]) >= 0 AND {r}.p > 1 AND {r}.p < 50",
      // Puts every lookup of the record behind a short circuit, so the rows the first term accepts
      // read nothing of it. Nothing here says the record is touched, and reading it ahead would
      // reach one the query never asked about.
      "WHERE a.id >= 1 OR {r}.p > 1",
  };
  static constexpr std::string_view kMiddles[] = {
      "",
      "WITH {r}, {r}.p AS v",
      // Orders the rows, so what reaches the clause above was rebuilt from what the ordering kept
      // rather than handed up as the pass left it.
      "WITH {r}, {r}.p AS v ORDER BY v",
      // Names a property twice in the sort key itself, which is what earns the ordering a pass of
      // its own. The clause above then reads the same property from a record the ordering did not
      // remember a slot for.
      "WITH {r} ORDER BY {r}.p + {r}.p",
  };
  static constexpr std::string_view kWrites[] = {
      "",
      "SET {r}.p = 99",
      "SET {r}.p = {r}.p + 1",
      // Reads the property twice to write it once, which is the shape that earns a pass elsewhere.
      "SET {r}.p = {r}.p + {r}.p",
      "REMOVE {r}.p",
      // Writes a property no predicate here reads, so a slot holding another one stays good.
      "SET {r}.q = 99",
      // Which properties these write is a value rather than something the plan says: the first
      // replaces every property the record holds, the second updates the ones its map names.
      "SET {r} = {p: 99}",
      "SET {r} += {p: 99}",
      // Writes no property, and changes which labels the record has between the view a predicate
      // reads and the view a clause above it does. What a label decides about a record is then one
      // thing at one view and another at the other.
      "SET {r}:Secret",
      "REMOVE {r}:Secret",
      // Takes the record away entirely, so the clauses above read one that is gone and both plans
      // have to say the same thing about it. Every write here follows the predicate, so the record
      // is still there when a pass below that predicate reads it; a pass meeting a record already
      // deleted needs the delete and the read in one clause, which is written out by hand.
      "DETACH DELETE {r}",
  };
  static constexpr std::string_view kTails[] = {
      "RETURN {r}.p AS x",
      "RETURN count(*) AS x",
      "RETURN sum({r}.p) AS x",
      // Returns what the middle clause projected rather than reading the property again, which is
      // the only way to see a value a later write would have changed. Nothing projects it without
      // that clause, and both plans then refuse the query alike.
      "RETURN v AS x ORDER BY x",
      // Groups by the property, so the value a slot holds has to survive being a grouping key.
      "RETURN {r}.p AS x, count(*) AS c ORDER BY x",
      // Reads the property twice in one aggregation, which is what earns the aggregation a pass of
      // its own above whatever the clauses below it left.
      "RETURN sum({r}.p) AS s, max({r}.p) AS m",
  };

  auto shapes = std::vector<std::string>{};
  auto triple = std::size_t{0};
  for (const auto predicate : kPredicates) {
    for (const auto write : kWrites) {
      for (const auto tail : kTails) {
        for (auto turn = std::size_t{0}; turn != kTurns; ++turn) {
          auto const which = (triple + turn) % std::size(kPatterns);
          auto const middle = kMiddles[(triple / std::size(kPatterns) + 2 * turn) % std::size(kMiddles)];
          auto parts = std::vector<std::string_view>{kPatterns[which], predicate, middle, write, tail};
          auto query = std::string{};
          for (const auto part : parts) {
            if (part.empty()) continue;
            if (!query.empty()) query += ' ';
            query += part;
          }
          shapes.push_back(ForRecord(query, kRecords[which]));
        }
        ++triple;
      }
    }
  }
  return shapes;
}

/// Shapes where a record this command created is the one whose properties are read.
///
/// Written out rather than crossed with the axes above, because a read clause following a write one
/// is given the writes already made, which puts the record back within reach of the view a
/// predicate reads and leaves the shape proving nothing. What is left is the two places that read
/// a record the same command made: the second of two merges, and a pattern the subquery of a
/// projection matches.
std::vector<std::string> ShapesReadingARecordThisCommandMade() {
  return {
      // No planted record carries this property, so the first merge creates the record the second
      // one reads twice.
      "MERGE (m {p: 150}) MERGE (n {q: m.p, s: m.p}) RETURN n.q AS x",
      // The same shape against a record the first merge finds rather than makes, so the pair says
      // whether the two arms differ over a created record or over every record.
      "MERGE (m {p: 3}) MERGE (n {q: m.p, s: m.p}) RETURN n.q AS x",
      // No planted record passes this predicate, so the only record the scan reaches with it is the
      // one this command created.
      "CREATE ({id: 9, p: 150, q: 150}) RETURN EXISTS { MATCH (m) WHERE m.p > 100 AND m.p < 200 } AS x",
      "CREATE ({id: 9, p: 150, q: 150}) RETURN COUNT { MATCH (m) WHERE m.p > 100 AND m.p < 200 } AS x",
      // Planted records pass as well, so one pass answers for both a record this command made and
      // records it found.
      "CREATE ({id: 9, p: 150, q: 150}) RETURN COUNT { MATCH (m) WHERE m.p > 1 AND m.p < 200 } AS x",
  };
}

}  // namespace

/// Reading a set of properties in one pass must answer what reading them one at a time answers, for
/// every shape of query rather than for the shapes somebody thought to write down.
TEST_F(PassOracle, OnePassAnswersWhatOneLookupAtATimeAnswers) {
  const auto shapes = ShapesAPassCouldBeWrongOn();
  ASSERT_GT(shapes.size(), 100u) << "the shapes are generated, so a drop in their number is a defect in the generator";

  for (const auto &query : shapes) {
    using Arm = PassOracle::Arm;
    const auto lookups = RunWith(Arm::kLookupAtATime, query);
    const auto pass = RunWith(Arm::kOnePass, query);

    EXPECT_EQ(lookups.rows, pass.rows) << query;
    EXPECT_EQ(lookups.graph, pass.graph) << query;
    EXPECT_EQ(lookups.refusal, pass.refusal) << query;
  }
}

/// A record this command created is absent at the view a predicate reads, and a lookup answers it
/// by reading the record again at the view the write left it in. One pass stands in for those
/// lookups, so it has to answer rather than refuse.
TEST_F(PassOracle, OnePassAnswersForARecordThisCommandMade) {
  for (const auto &query : ShapesReadingARecordThisCommandMade()) {
    using Arm = PassOracle::Arm;
    const auto lookups = RunWith(Arm::kLookupAtATime, query);
    const auto pass = RunWith(Arm::kOnePass, query);

    EXPECT_EQ(lookups.rows, pass.rows) << query;
    EXPECT_EQ(lookups.graph, pass.graph) << query;
    EXPECT_EQ(lookups.refusal, pass.refusal) << query;
    EXPECT_TRUE(pass.refusal.empty()) << "a pass refused a record this command made: " << query;
  }
}
