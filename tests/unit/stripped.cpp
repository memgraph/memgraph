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

//
// Copyright 2017 Memgraph
// Created by Florijan Stamenkovic on 07.03.17.
//

#include <bitset>
#include <cstdint>
#include <limits>
#include <unordered_map>
#include <vector>

#include "gmock/gmock.h"
#include "gtest/gtest.h"

#include "query/exceptions.hpp"
#include "query/frontend/stripped.hpp"
#include "query/frontend/stripped_lexer_constants.hpp"
#include "query/typed_value.hpp"

using namespace memgraph::query;
using namespace memgraph::query::frontend;

namespace {

using testing::Pair;
using testing::UnorderedElementsAre;

void EXPECT_PROP_TRUE(const TypedValue &a) { EXPECT_TRUE(a.type() == TypedValue::Type::Bool && a.ValueBool()); }

void EXPECT_PROP_EQ(const TypedValue &a, const TypedValue &b) { EXPECT_PROP_TRUE(a == b); }

void EXPECT_PROP_EQ(const memgraph::storage::ExternalPropertyValue &a, const TypedValue &b) {
  EXPECT_PROP_EQ(TypedValue(a), b);
}

memgraph::storage::ExternalPropertyValue SingleLiteral(const StrippedQuery &stripped) {
  EXPECT_EQ(stripped.literals().size(), 1);
  if (stripped.literals().size() != 1) return {};
  return stripped.literals().begin()->second;
}

TEST(QueryStripper, NoLiterals) {
  StrippedQuery stripped("CREATE (n)");
  EXPECT_EQ(stripped.literals().size(), 0);
  EXPECT_EQ(stripped.stripped_query().str(), "CREATE ( n )");
}

TEST(QueryStripper, ZeroInteger) {
  StrippedQuery stripped("RETURN 0");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_EQ(stripped.literals().AtTokenPosition(1).ValueInt(), 0);
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedIntToken);
}

TEST(QueryStripper, DecimalInteger) {
  StrippedQuery stripped("RETURN 42");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_EQ(stripped.literals().AtTokenPosition(1).ValueInt(), 42);
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedIntToken);
}

TEST(QueryStripper, OctalInteger) {
  StrippedQuery stripped("RETURN 010");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_EQ(SingleLiteral(stripped).ValueInt(), 8);
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedIntToken);
}

TEST(QueryStripper, HexInteger) {
  StrippedQuery stripped("RETURN 0xa");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_EQ(SingleLiteral(stripped).ValueInt(), 10);
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedIntToken);
}

TEST(QueryStripper, LeadingZeroDigitRunIsNotReal) {
  // A run of digits carries neither a fraction nor an exponent, so it is not a
  // real literal whatever it starts with.
  StrippedQuery stripped("RETURN 09");
  for (const auto &[position, literal] : stripped.literals()) {
    EXPECT_TRUE(literal.IsInt());
  }
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedIntToken + " " + kStrippedIntToken);
}

TEST(QueryStripper, LeadingZeroDigitRunKeepsIntegerRangeCheck) {
  // A digit run is checked against the 64-bit integer range whether or not it
  // has a leading zero, so an out-of-range value is an error rather than an
  // approximate double.
  EXPECT_THROW(StrippedQuery("RETURN 9223372036854775808"), SemanticException);
  EXPECT_THROW(StrippedQuery("RETURN 009223372036854775808"), SemanticException);
}

TEST(QueryStripper, DigitRunWithEightOrNineIsNotReal) {
  StrippedQuery stripped("RETURN 018");
  for (const auto &[position, literal] : stripped.literals()) {
    EXPECT_TRUE(literal.IsInt());
  }
}

TEST(QueryStripper, RealLiteralStopsAtAnIncompleteExponent) {
  // The match has to end where the last complete real ended: `1.5e` is the real
  // `1.5` followed by a name, and taking the trailing `e` would misread both.
  {
    StrippedQuery stripped("RETURN 1.5e");
    EXPECT_EQ(SingleLiteral(stripped).ValueDouble(), 1.5);
    EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedDoubleToken + " e");
  }
  {
    StrippedQuery stripped("RETURN 1.5e-");
    EXPECT_EQ(SingleLiteral(stripped).ValueDouble(), 1.5);
  }
}

TEST(QueryStripper, TrailingDotIsNotPartOfAnIntegerLiteral) {
  // `42.` has no fractional part, so it is the integer `42` and a separate dot
  // rather than a real literal.
  StrippedQuery stripped("RETURN 42.foo");
  EXPECT_EQ(SingleLiteral(stripped).ValueInt(), 42);
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedIntToken + " . foo");
}

TEST(QueryStripper, LeadingDotIsStillAReal) {
  StrippedQuery stripped("RETURN .5");
  EXPECT_EQ(SingleLiteral(stripped).ValueDouble(), 0.5);
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedDoubleToken);
}

TEST(QueryStripper, RegularDecimal) {
  StrippedQuery stripped("RETURN 42.3");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_FLOAT_EQ(SingleLiteral(stripped).ValueDouble(), 42.3);
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedDoubleToken);
}

TEST(QueryStripper, ExponentDecimal) {
  StrippedQuery stripped("RETURN 4e2");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_FLOAT_EQ(SingleLiteral(stripped).ValueDouble(), 4e2);
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedDoubleToken);
}

TEST(QueryStripper, ExponentDecimal2) {
  StrippedQuery stripped("RETURN 4e-2");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_FLOAT_EQ(SingleLiteral(stripped).ValueDouble(), 4e-2);
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedDoubleToken);
}

TEST(QueryStripper, ExponentDecimal3) {
  StrippedQuery stripped("RETURN 0.1e-2");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_FLOAT_EQ(SingleLiteral(stripped).ValueDouble(), 0.1e-2);
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedDoubleToken);
}

TEST(QueryStripper, ExponentDecimal4) {
  StrippedQuery stripped("RETURN .1e-2");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_FLOAT_EQ(SingleLiteral(stripped).ValueDouble(), .1e-2);
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedDoubleToken);
}

TEST(QueryStripper, SymbolicNameStartingWithE) {
  StrippedQuery stripped("RETURN e1");
  EXPECT_EQ(stripped.literals().size(), 0);
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN e1");
}

TEST(QueryStripper, StringLiteral) {
  StrippedQuery stripped("RETURN 'something'");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_EQ(SingleLiteral(stripped).ValueString(), "something");
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedStringToken);
}

TEST(QueryStripper, StringLiteral2) {
  StrippedQuery stripped("RETURN 'so\\'me'");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_EQ(SingleLiteral(stripped).ValueString(), "so'me");
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedStringToken);
}

TEST(QueryStripper, StringLiteral3) {
  StrippedQuery stripped("RETURN \"so\\\"me'\"");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_EQ(SingleLiteral(stripped).ValueString(), "so\"me'");
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedStringToken);
}

TEST(QueryStripper, StringLiteral4) {
  StrippedQuery stripped("RETURN '\\u1Aa4'");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_EQ(SingleLiteral(stripped).ValueString(),
            "\xE1\xAA\xA4");  // "u8"\u1Aa4
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedStringToken);
}

TEST(QueryStripper, HighSurrogateAlone) { ASSERT_THROW(StrippedQuery("RETURN '\\udeeb'"), SemanticException); }

TEST(QueryStripper, LowSurrogateAlone) { ASSERT_THROW(StrippedQuery("RETURN '\\ud83d'"), SemanticException); }

TEST(QueryStripper, Surrogates) {
  StrippedQuery stripped("RETURN '\\ud83d\\udeeb'");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_EQ(SingleLiteral(stripped).ValueString(),
            "\xF0\x9F\x9B\xAB");  // u8"\U0001f6eb"
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedStringToken);
}

TEST(QueryStripper, Utf32BasicLatin) {
  StrippedQuery stripped("RETURN '\\U00000041'");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_EQ(SingleLiteral(stripped).ValueString(), "A");
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedStringToken);
}

TEST(QueryStripper, Utf32Emoji) {
  StrippedQuery stripped("RETURN '\\U0001F600'");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_EQ(SingleLiteral(stripped).ValueString(),
            "\xF0\x9F\x98\x80");  // u8"\U0001F600" 😀
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedStringToken);
}

TEST(QueryStripper, Utf32MaxValid) {
  StrippedQuery stripped("RETURN '\\U0010FFFF'");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_EQ(SingleLiteral(stripped).ValueString(),
            "\xF4\x8F\xBF\xBF");  // Maximum valid Unicode codepoint
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedStringToken);
}

TEST(QueryStripper, Utf32WrongLength) {
  // Too few hex digits - caught by our parsing logic
  EXPECT_THROW(StrippedQuery("RETURN '\\U123'"), LexingException);
  EXPECT_THROW(StrippedQuery("RETURN '\\U12345'"), SyntaxException);
  EXPECT_THROW(StrippedQuery("RETURN '\\U1234567'"), SyntaxException);

  // Exactly 8 hex digits followed by a non-hex character is valid
  // The parser reads exactly 8 digits, so "\\U00000058X" parses as U+00000058 ('X') followed by 'X'
  StrippedQuery stripped("RETURN '\\U00000058X'");  // 'X' followed by 'X'
  EXPECT_EQ(SingleLiteral(stripped).ValueString(), "XX");
}

TEST(QueryStripper, UnicodeNull) {
  StrippedQuery stripped("RETURN '\\u0000'");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_EQ(SingleLiteral(stripped).ValueString(), std::string("\0", 1));
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedStringToken);
}

TEST(QueryStripper, UnicodeBmpMax) {
  StrippedQuery stripped("RETURN '\\uffff'");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_EQ(SingleLiteral(stripped).ValueString(),
            "\xEF\xBF\xBF");  // U+FFFF (not a character but valid codepoint)
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedStringToken);
}

TEST(QueryStripper, UnicodeUppercaseHex) {
  StrippedQuery stripped("RETURN '\\uABCD'");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_EQ(SingleLiteral(stripped).ValueString(), "\xEA\xAF\x8D");
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedStringToken);
}

TEST(QueryStripper, UnicodeLowercaseHex) {
  StrippedQuery stripped("RETURN '\\uabcd'");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_EQ(SingleLiteral(stripped).ValueString(), "\xEA\xAF\x8D");
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedStringToken);
}

TEST(QueryStripper, UnicodeMixedCase) {
  StrippedQuery stripped("RETURN '\\uAbCd'");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_EQ(SingleLiteral(stripped).ValueString(), "\xEA\xAF\x8D");
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedStringToken);
}

TEST(QueryStripper, StringLiteralIllegalEscapedSequence) {
  EXPECT_THROW(StrippedQuery("RETURN 'so\\x'"), LexingException);
  EXPECT_THROW(StrippedQuery("RETURN 'so\\uabc'"), LexingException);
}

TEST(QueryStripper, TrueLiteral) {
  StrippedQuery stripped("RETURN trUE");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_PROP_EQ(SingleLiteral(stripped), TypedValue(true));
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN trUE");
}

TEST(QueryStripper, FalseLiteral) {
  StrippedQuery stripped("RETURN fAlse");
  EXPECT_EQ(stripped.literals().size(), 1);
  EXPECT_PROP_EQ(SingleLiteral(stripped), TypedValue(false));
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN fAlse");
}

TEST(QueryStripper, BooleanKeywordAsName) {
  StrippedQuery map_key("RETURN {fAlse: 1}");
  EXPECT_EQ(map_key.literals().size(), 2);
  EXPECT_EQ(map_key.stripped_query().str(), "RETURN { fAlse : " + kStrippedIntToken + " }");

  StrippedQuery label_and_property("CREATE (n:fAlse) SET n.trUE = 1");
  EXPECT_EQ(label_and_property.stripped_query().str(), "CREATE ( n : fAlse ) SET n . trUE = " + kStrippedIntToken);
}

TEST(QueryStripper, NullLiteral) {
  StrippedQuery stripped("RETURN NuLl");
  EXPECT_EQ(stripped.literals().size(), 0);
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN NuLl");
}

TEST(QueryStripper, ListLiteral) {
  StrippedQuery stripped("MATCH (n) RETURN [n, n.prop]");
  EXPECT_EQ(stripped.literals().size(), 0);
  EXPECT_EQ(stripped.stripped_query().str(), "MATCH ( n ) RETURN [ n , n . prop ]");
}

TEST(QueryStripper, MapLiteral) {
  StrippedQuery stripped("MATCH (n) RETURN {val: n}");
  EXPECT_EQ(stripped.literals().size(), 0);
  EXPECT_EQ(stripped.stripped_query().str(), "MATCH ( n ) RETURN { val : n }");
}

TEST(QueryStripper, MapProjectionLiteral) {
  StrippedQuery stripped("WITH 0 as var MATCH (n) RETURN n {.x, var, key: 'a'}");
  EXPECT_EQ(stripped.literals().size(), 2);
  EXPECT_EQ(stripped.stripped_query().str(), "WITH 0 as var MATCH ( n ) RETURN n { . x , var , key : \"a\" }");
}

TEST(QueryStripper, RangeLiteral) {
  StrippedQuery stripped("MATCH (n)-[*2..3]-() RETURN n");
  EXPECT_EQ(stripped.literals().size(), 2);
  std::vector<int64_t> values;
  for (const auto &[position, value] : stripped.literals()) values.push_back(value.ValueInt());
  EXPECT_THAT(values, UnorderedElementsAre(2, 3));
  EXPECT_EQ(stripped.stripped_query().str(),
            "MATCH ( n ) - [ * " + kStrippedIntToken + " .. " + kStrippedIntToken + " ] - ( ) RETURN n");
}

TEST(QueryStripper, EscapedName) {
  StrippedQuery stripped("MATCH (n:`mirko``slavko`)");
  EXPECT_EQ(stripped.literals().size(), 0);
  EXPECT_EQ(stripped.stripped_query().str(), "MATCH ( n : `mirko``slavko` )");
}

TEST(QueryStripper, UnescapedName) {
  StrippedQuery stripped("MATCH (n:peropero)");
  EXPECT_EQ(stripped.literals().size(), 0);
  EXPECT_EQ(stripped.stripped_query().str(), "MATCH ( n : peropero )");
}

TEST(QueryStripper, UnescapedName2) {
  // using u8string this string is u8"\uffd5\u04c2\u04c2pero\u0078pe"
  StrippedQuery stripped("MATCH (n:\xEF\xBF\x95\xD3\x82\xD3\x82pero\x78pe)");
  EXPECT_EQ(stripped.literals().size(), 0);
  EXPECT_EQ(stripped.stripped_query().str(), "MATCH ( n : \xEF\xBF\x95\xD3\x82\xD3\x82pero\x78pe )");
}

TEST(QueryStripper, MixedCaseKeyword) {
  StrippedQuery stripped("MaTch (n:peropero)");
  EXPECT_EQ(stripped.literals().size(), 0);
  EXPECT_EQ(stripped.stripped_query().str(), "MaTch ( n : peropero )");
}

TEST(QueryStripper, BlockComment) {
  StrippedQuery stripped("MaTch (n:/**fhf/gf\n\r\n//fjhf*/peropero)");
  EXPECT_EQ(stripped.literals().size(), 0);
  EXPECT_EQ(stripped.stripped_query().str(), "MaTch ( n : peropero )");
}

TEST(QueryStripper, LineComment1) {
  StrippedQuery stripped("MaTch (n:peropero) // komentar\nreturn n");
  EXPECT_EQ(stripped.literals().size(), 0);
  EXPECT_EQ(stripped.stripped_query().str(), "MaTch ( n : peropero ) return n");
}

TEST(QueryStripper, LineComment2) {
  StrippedQuery stripped("MaTch (n:peropero) // komentar\r\nreturn n");
  EXPECT_EQ(stripped.literals().size(), 0);
  EXPECT_EQ(stripped.stripped_query().str(), "MaTch ( n : peropero ) return n");
}

TEST(QueryStripper, LineComment3) {
  StrippedQuery stripped("MaTch (n:peropero) return n // komentar");
  EXPECT_EQ(stripped.literals().size(), 0);
  EXPECT_EQ(stripped.stripped_query().str(), "MaTch ( n : peropero ) return n");
}

TEST(QueryStripper, LineComment4) {
  StrippedQuery stripped("MaTch (n:peropero) return n // komentar\r");
  EXPECT_EQ(stripped.literals().size(), 0);
  // Didn't manage to parse comment because it ends with \r.
  EXPECT_EQ(stripped.stripped_query().str(), "MaTch ( n : peropero ) return n / / komentar");
}

TEST(QueryStripper, LineComment5) {
  {
    StrippedQuery stripped("MaTch (n:peropero) return n//");
    EXPECT_EQ(stripped.literals().size(), 0);
    EXPECT_EQ(stripped.stripped_query().str(), "MaTch ( n : peropero ) return n");
  }
  {
    StrippedQuery stripped("MATCH (n) MATCH (n)-[*bfs]->(m) RETURN n;\n//");
    EXPECT_EQ(stripped.literals().size(), 0);
    EXPECT_EQ(stripped.stripped_query().str(), "MATCH ( n ) MATCH ( n ) - [ * bfs ] - > ( m ) RETURN n ;");
  }
  {
    StrippedQuery stripped("MATCH (n) MATCH (n)-[*kshortest]->(m) RETURN n;\n//");
    EXPECT_EQ(stripped.literals().size(), 0);
    EXPECT_EQ(stripped.stripped_query().str(), "MATCH ( n ) MATCH ( n ) - [ * kshortest ] - > ( m ) RETURN n ;");
  }
}

TEST(QueryStripper, Spaces) {
  // using u8string this string is u8"\u202f"
  StrippedQuery stripped("RETURN \r\n\xE2\x80\xAF\t\xE2\x80\x87  NuLl");
  EXPECT_EQ(stripped.literals().size(), 0);
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN NuLl");
}

TEST(QueryStripper, OtherTokens) {
  StrippedQuery stripped("++=...");
  EXPECT_EQ(stripped.literals().size(), 0);
  EXPECT_EQ(stripped.stripped_query().str(), "+ += .. .");
}

TEST(QueryStripper, NamedExpression) {
  StrippedQuery stripped("RETURN 2   + 3");
  EXPECT_THAT(stripped.named_expressions(), UnorderedElementsAre(Pair(1, "2   + 3")));
}

TEST(QueryStripper, AliasedNamedExpression) {
  StrippedQuery stripped("RETURN 2   + 3 AS x");
  EXPECT_THAT(stripped.named_expressions(), UnorderedElementsAre());
}

TEST(QueryStripper, MultipleNamedExpressions) {
  StrippedQuery stripped("RETURN 2   + 3, x as s, x, n.x");
  EXPECT_THAT(stripped.named_expressions(), UnorderedElementsAre(Pair(1, "2   + 3"), Pair(9, "x"), Pair(11, "n.x")));
}

TEST(QueryStripper, ReturnOrderBy) {
  StrippedQuery stripped("RETURN 2   + 3 ORDER BY n.x, x");
  EXPECT_THAT(stripped.named_expressions(), UnorderedElementsAre(Pair(1, "2   + 3")));
}

TEST(QueryStripper, ReturnSkip) {
  StrippedQuery stripped("RETURN 2   + 3 SKIP 10");
  EXPECT_THAT(stripped.named_expressions(), UnorderedElementsAre(Pair(1, "2   + 3")));
  StrippedQuery offset("RETURN 2   + 3 OFFSET 10");
  EXPECT_THAT(offset.named_expressions(), UnorderedElementsAre(Pair(1, "2   + 3")));
}

TEST(QueryStripper, ReturnLimit) {
  StrippedQuery stripped("RETURN 2   + 3 LIMIT 12");
  EXPECT_THAT(stripped.named_expressions(), UnorderedElementsAre(Pair(1, "2   + 3")));
}

TEST(QueryStripper, KeywordNamesDoNotEndReturnItem) {
  auto headers = [](const char *q) { return StrippedQuery(q).named_expressions(); };
  EXPECT_THAT(headers("MATCH (n) RETURN n.offset"), UnorderedElementsAre(Pair(5, "n.offset")));
  EXPECT_THAT(headers("MATCH (n) RETURN n.skip, n.limit"), UnorderedElementsAre(Pair(5, "n.skip"), Pair(9, "n.limit")));
  EXPECT_THAT(headers("MATCH (offset) RETURN offset.x"), UnorderedElementsAre(Pair(5, "offset.x")));
  EXPECT_THAT(headers("RETURN {skip: 1}"), UnorderedElementsAre(Pair(1, "{skip: 1}")));
  EXPECT_THAT(headers("RETURN 1 AS offset, 2 + 3"), UnorderedElementsAre(Pair(5, "2 + 3")));
  EXPECT_THAT(headers("MATCH (n) RETURN n:Order"), UnorderedElementsAre(Pair(5, "n:Order")));
  EXPECT_THAT(headers("MATCH (n) RETURN n.skip SKIP 1"), UnorderedElementsAre(Pair(5, "n.skip")));
  EXPECT_THAT(headers("RETURN * ORDER BY x"), UnorderedElementsAre(Pair(1, "*")));
  EXPECT_THAT(headers("WITH 1 AS limit RETURN 2 + limit"), UnorderedElementsAre(Pair(5, "2 + limit")));
  EXPECT_THAT(headers("WITH 1 AS limit RETURN 2 * limit"), UnorderedElementsAre(Pair(5, "2 * limit")));
  EXPECT_THAT(headers("WITH 'a' AS skip RETURN 'abc' STARTS WITH skip"),
              UnorderedElementsAre(Pair(5, "'abc' STARTS WITH skip")));
  EXPECT_THAT(headers("MATCH (n) RETURN n.in, n:With ORDER BY n.in"),
              UnorderedElementsAre(Pair(5, "n.in"), Pair(9, "n:With")));
  EXPECT_THAT(headers("MATCH (n) RETURN n.in ORDER BY n.in"), UnorderedElementsAre(Pair(5, "n.in")));
  EXPECT_THAT(headers("MATCH (n) RETURN n.not ORDER BY n.not"), UnorderedElementsAre(Pair(5, "n.not")));
  EXPECT_THAT(headers("CALL { WITH 1 AS x RETURN x } RETURN x + 1, 2 + 3"),
              UnorderedElementsAre(Pair(7, "x"), Pair(10, "x + 1"), Pair(14, "2 + 3")));
  EXPECT_THAT(headers("RETURN COLLECT { MATCH (n) RETURN n.x ORDER BY n.x LIMIT 1 }, n.a"),
              UnorderedElementsAre(Pair(1, "COLLECT { MATCH (n) RETURN n.x ORDER BY n.x LIMIT 1 }"), Pair(20, "n.a")));
  EXPECT_THAT(headers("WITH 1 AS then RETURN then LIMIT 1"), UnorderedElementsAre(Pair(5, "then")));
  EXPECT_THAT(headers("WITH 1 AS then RETURN 1 + then LIMIT 1"), UnorderedElementsAre(Pair(5, "1 + then")));
  EXPECT_THAT(headers("WITH 1 AS then RETURN true AND then LIMIT 1"), UnorderedElementsAre(Pair(5, "true AND then")));
  EXPECT_THAT(headers("CALL { WITH 1 AS then RETURN then ORDER BY then } RETURN *"),
              UnorderedElementsAre(Pair(7, "then"), Pair(13, "*")));
  EXPECT_THAT(headers("WITH true AS limit RETURN true AND NOT limit"),
              UnorderedElementsAre(Pair(5, "true AND NOT limit")));
  EXPECT_THAT(headers("WITH 1 AS limit RETURN CASE WHEN limit THEN 1 END"),
              UnorderedElementsAre(Pair(5, "CASE WHEN limit THEN 1 END")));
  EXPECT_THAT(headers("WITH 1 AS limit RETURN CASE limit WHEN 1 THEN 2 END"),
              UnorderedElementsAre(Pair(5, "CASE limit WHEN 1 THEN 2 END")));
  EXPECT_THAT(headers("WITH 1 AS limit RETURN size([1]) AND limit"),
              UnorderedElementsAre(Pair(5, "size([1]) AND limit")));
}

TEST(QueryStripper, ReturnListsAndFunctionCalls) {
  StrippedQuery stripped("RETURN [1,2,[3, 4] , 5], f(1, 2), 3");
  EXPECT_THAT(stripped.named_expressions(),
              UnorderedElementsAre(Pair(1, "[1,2,[3, 4] , 5]"), Pair(15, "f(1, 2)"), Pair(22, "3")));
}

TEST(QueryStripper, Parameters) {
  StrippedQuery stripped("RETURN $123, $pero, $`mirko ``slavko`");
  EXPECT_EQ(stripped.literals().size(), 0);
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN $123 , $pero , $`mirko ``slavko`");
  EXPECT_THAT(stripped.parameters(), UnorderedElementsAre(Pair(1, "123"), Pair(4, "pero"), Pair(7, "mirko `slavko")));
  EXPECT_THAT(stripped.named_expressions(),
              UnorderedElementsAre(Pair(1, "$123"), Pair(4, "$pero"), Pair(7, "$`mirko ``slavko`")));
}

// `$any(` and `$all(` open a dynamic label; without the parenthesis, or escaped, they stay parameters.
TEST(QueryStripper, DynamicLabelQuantifierIsNotAParameter) {
  for (const auto *query : {"MATCH (n:$any(['A'])) RETURN n",
                            "MATCH (n:$all (['A'])) RETURN n",
                            "MATCH (n:$ ANY(['A'])) RETURN n",
                            "MATCH (n:$all/*c*/(['A'])) RETURN n"}) {
    StrippedQuery stripped(query);
    EXPECT_TRUE(stripped.parameters().empty()) << query;
  }
  for (const auto *query : {"RETURN $any", "RETURN $all", "RETURN $anyx(1)", "RETURN $`any`(1)"}) {
    StrippedQuery stripped(query);
    EXPECT_EQ(stripped.parameters().size(), 1U) << query;
  }
}

TEST(QueryStripper, KeywordInNamedExpression) {
  StrippedQuery stripped("RETURN CoUnT(n)");
  EXPECT_EQ(stripped.literals().size(), 0);
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN CoUnT ( n )");
  EXPECT_THAT(stripped.named_expressions(), UnorderedElementsAre(Pair(1, "CoUnT(n)")));
}

TEST(QueryStripper, UnionMultipleReturnStatementsAliasedExpression) {
  StrippedQuery stripped("RETURN 1 AS X UNION RETURN 2 AS X");
  EXPECT_THAT(stripped.named_expressions(), UnorderedElementsAre());
}

TEST(QueryStripper, UnionMultipleReturnStatementsNamedExpressions) {
  StrippedQuery stripped("RETURN x UNION RETURN x");
  EXPECT_THAT(stripped.named_expressions(), UnorderedElementsAre(Pair(1, "x"), Pair(4, "x")));
}

TEST(QueryStripper, UnionAllMultipleReturnStatementsNamedExpressions) {
  StrippedQuery stripped("RETURN x UNION ALL RETURN x");
  EXPECT_THAT(stripped.named_expressions(), UnorderedElementsAre(Pair(1, "x"), Pair(5, "x")));
}

TEST(QueryStripper, QueryReturnMap) {
  StrippedQuery stripped("RETURN {a: 1, b: 'foo'}");
  EXPECT_THAT(stripped.named_expressions(), UnorderedElementsAre(Pair(1, "{a: 1, b: 'foo'}")));
}

TEST(QueryStripper, QueryReturnMapProjection) {
  StrippedQuery stripped("RETURN a {.prop, var, key: 2}");
  EXPECT_THAT(stripped.named_expressions(), UnorderedElementsAre(Pair(1, "a {.prop, var, key: 2}")));
}

TEST(QueryStripper, QuerySemicolonEndingQuery1) {
  StrippedQuery stripped("RETURN 1;");
  EXPECT_THAT(stripped.named_expressions(), UnorderedElementsAre(Pair(1, "1")));
}

TEST(QueryStripper, QuerySemicolonEndingQuery2) {
  StrippedQuery stripped("RETURN 42   ;");
  EXPECT_THAT(stripped.named_expressions(), UnorderedElementsAre(Pair(1, "42")));
}

TEST(QueryStripper, CreateTriggerQuery) {
  static constexpr std::string_view execute_query{
      "      MATCH  (execute:Node)    RETURN / *test comment */    execute \"test\""};
  {
    SCOPED_TRACE("Everything after EXECUTE keyword in CREATE TRIGGER should not be stripped");

    {
      SCOPED_TRACE("Query starting with CREATE keyword");
      StrippedQuery stripped(
          fmt::format("CREATE TRIGGER execute  /*test*/ ON CREATE BEFORE COMMIT EXECUTE{}", execute_query));
      EXPECT_EQ(stripped.stripped_query().str(),
                fmt::format("CREATE TRIGGER execute ON CREATE BEFORE COMMIT EXECUTE {}", execute_query));
    }

    {
      SCOPED_TRACE("Query starting with comments and spaces");
      StrippedQuery stripped(fmt::format(
          "/*comment*/    \n\n //other comment\nCREATE TRIGGER execute AFTER COMMIT EXECUTE{}", execute_query));
      EXPECT_EQ(stripped.stripped_query().str(),
                fmt::format("CREATE TRIGGER execute AFTER COMMIT EXECUTE {}", execute_query));
    }

    {
      SCOPED_TRACE("Query with comments and spaces between CREATE and TRIGGER");
      StrippedQuery stripped(fmt::format(
          "/*comment*/    \n\n //other comment\nCREATE //some comment \n   TRIGGER execute AFTER COMMIT EXECUTE{}",
          execute_query));
      EXPECT_EQ(stripped.stripped_query().str(),
                fmt::format("CREATE TRIGGER execute AFTER COMMIT EXECUTE {}", execute_query));
    }
  }
  {
    SCOPED_TRACE("Execute keyword should still be allowed in other queries");
    StrippedQuery stripped("MATCH (execute:Node)   //comment \n  RETURN  /* test comment */  execute");
    EXPECT_EQ(stripped.stripped_query().str(), "MATCH ( execute : Node ) RETURN execute");
    EXPECT_THAT(stripped.named_expressions(), UnorderedElementsAre(Pair(7, "execute")));
  }
}

TEST(QueryStripper, KeywordsCanBeUsedInStrippedQueries) {
  {
    StrippedQuery stripped("MATCH ()-[r:Resource]->() RETURN count(r)");
    EXPECT_EQ(stripped.stripped_query().str(), "MATCH ( ) - [ r : Resource ] - > ( ) RETURN count ( r )");
  }

  {
    StrippedQuery stripped("MATCH (n:Profiles) RETURN n");
    EXPECT_EQ(stripped.stripped_query().str(), "MATCH ( n : Profiles ) RETURN n");
  }

  {
    StrippedQuery stripped("MATCH (n:Constraints), (m:Indexes) RETURN n, m");
    EXPECT_EQ(stripped.stripped_query().str(), "MATCH ( n : Constraints ) , ( m : Indexes ) RETURN n , m");
  }

  {
    StrippedQuery stripped("MATCH (routing:Table) RETURN routing");
    EXPECT_EQ(stripped.stripped_query().str(), "MATCH ( routing : Table ) RETURN routing");
  }
}

TEST(QueryStripper, ShowRoutingTable) {
  StrippedQuery stripped("show   routing\n table");
  EXPECT_EQ(stripped.literals().size(), 0);
  EXPECT_EQ(stripped.stripped_query().str(), "show routing table");
}

TEST(QueryStripper, SignFoldInList) {
  {
    StrippedQuery stripped("RETURN [-42]");
    EXPECT_EQ(SingleLiteral(stripped).ValueInt(), -42);
    EXPECT_EQ(stripped.stripped_query().str(), "RETURN [ " + kStrippedIntToken + " ]");
  }
  {
    StrippedQuery stripped("RETURN [+0.5]");
    EXPECT_FLOAT_EQ(SingleLiteral(stripped).ValueDouble(), 0.5);
    EXPECT_EQ(stripped.stripped_query().str(), "RETURN [ " + kStrippedDoubleToken + " ]");
  }
  {
    StrippedQuery stripped("RETURN [-1e-3]");
    EXPECT_FLOAT_EQ(SingleLiteral(stripped).ValueDouble(), -1e-3);
    EXPECT_EQ(stripped.stripped_query().str(), "RETURN [ " + kStrippedDoubleToken + " ]");
  }
  {
    StrippedQuery stripped("RETURN [+42]");
    EXPECT_EQ(SingleLiteral(stripped).ValueInt(), 42);
    EXPECT_EQ(stripped.stripped_query().str(), "RETURN [ " + kStrippedIntToken + " ]");
  }
}

TEST(QueryStripper, SignPatternDoesNotAffectCacheKeyAndKeepsValues) {
  auto a = StrippedQuery("RETURN [-1, 2, -3]");
  auto b = StrippedQuery("RETURN [4, -5, 6]");
  auto c = StrippedQuery("RETURN [1, 2, 3]");
  EXPECT_EQ(a.stripped_query().str(), "RETURN [ 0 , 0 , 0 ]");
  EXPECT_EQ(a.stripped_query().str(), b.stripped_query().str());
  EXPECT_EQ(a.stripped_query().str(), c.stripped_query().str());
  EXPECT_EQ(a.literals().AtTokenPosition(2).ValueInt(), -1);
  EXPECT_EQ(a.literals().AtTokenPosition(4).ValueInt(), 2);
  EXPECT_EQ(a.literals().AtTokenPosition(6).ValueInt(), -3);
}

TEST(QueryStripper, SignFoldAcrossWhitespace) {
  StrippedQuery stripped("RETURN [ -   1, +  2 ]");
  EXPECT_EQ(stripped.stripped_query().str(), "RETURN [ " + kStrippedIntToken + " , " + kStrippedIntToken + " ]");
  EXPECT_EQ(stripped.literals().AtTokenPosition(2).ValueInt(), -1);
  EXPECT_EQ(stripped.literals().AtTokenPosition(4).ValueInt(), 2);
}

TEST(QueryStripper, BinaryMinusInListIsNotFolded) {
  {
    StrippedQuery stripped("RETURN [1-2, 3]");
    EXPECT_EQ(stripped.stripped_query().str(),
              "RETURN [ " + kStrippedIntToken + " - " + kStrippedIntToken + " , " + kStrippedIntToken + " ]");
  }
  {
    StrippedQuery stripped("RETURN [a-1]");
    EXPECT_EQ(SingleLiteral(stripped).ValueInt(), 1);
    EXPECT_EQ(stripped.stripped_query().str(), "RETURN [ a - " + kStrippedIntToken + " ]");
  }
  {
    StrippedQuery stripped("RETURN [CASE WHEN true THEN 2 END-1]");
    EXPECT_EQ(stripped.stripped_query().str(),
              "RETURN [ CASE WHEN true THEN " + kStrippedIntToken + " END - " + kStrippedIntToken + " ]");
  }
}

TEST(QueryStripper, StackedSignsAreNotFolded) {
  {
    StrippedQuery stripped("RETURN [--1]");
    EXPECT_EQ(SingleLiteral(stripped).ValueInt(), 1);
    EXPECT_EQ(stripped.stripped_query().str(), "RETURN [ - - " + kStrippedIntToken + " ]");
  }
  {
    StrippedQuery stripped("RETURN [-+1]");
    EXPECT_EQ(SingleLiteral(stripped).ValueInt(), 1);
    EXPECT_EQ(stripped.stripped_query().str(), "RETURN [ - + " + kStrippedIntToken + " ]");
  }
}

TEST(QueryStripper, SignFoldIntMinHexOctal) {
  {
    StrippedQuery stripped("RETURN [-9223372036854775808]");
    EXPECT_EQ(SingleLiteral(stripped).ValueInt(), std::numeric_limits<int64_t>::min());
  }
  {
    StrippedQuery stripped("RETURN [-0x1F]");
    EXPECT_EQ(SingleLiteral(stripped).ValueInt(), -31);
  }
  {
    StrippedQuery stripped("RETURN [-010]");
    EXPECT_EQ(SingleLiteral(stripped).ValueInt(), -8);
  }
}

TEST(QueryStripper, SignFoldInBracketContexts) {
  {
    StrippedQuery stripped("RETURN [[1, -2], -3]");
    EXPECT_EQ(stripped.stripped_query().str(),
              "RETURN [ [ " + kStrippedIntToken + " , " + kStrippedIntToken + " ] , " + kStrippedIntToken + " ]");
  }
  {
    StrippedQuery stripped("RETURN a[-1]");
    EXPECT_EQ(SingleLiteral(stripped).ValueInt(), -1);
    EXPECT_EQ(stripped.stripped_query().str(), "RETURN a [ " + kStrippedIntToken + " ]");
  }
  {
    StrippedQuery stripped("RETURN a[-2..-1]");
    EXPECT_EQ(stripped.stripped_query().str(), "RETURN a [ " + kStrippedIntToken + " .. - " + kStrippedIntToken + " ]");
  }
  {
    StrippedQuery stripped("RETURN [max(1, -2)]");
    EXPECT_EQ(stripped.stripped_query().str(),
              "RETURN [ max ( " + kStrippedIntToken + " , " + kStrippedIntToken + " ) ]");
  }
}

TEST(QueryStripper, NoFoldOutsideBrackets) {
  {
    StrippedQuery stripped("RETURN -42");
    EXPECT_EQ(SingleLiteral(stripped).ValueInt(), 42);
    EXPECT_EQ(stripped.stripped_query().str(), "RETURN - " + kStrippedIntToken);
  }
  {
    StrippedQuery stripped("RETURN abs(-1.5)");
    EXPECT_EQ(stripped.stripped_query().str(), "RETURN abs ( - " + kStrippedDoubleToken + " )");
  }
  {
    StrippedQuery stripped("RETURN 1, -2");
    EXPECT_EQ(stripped.stripped_query().str(), "RETURN " + kStrippedIntToken + " , - " + kStrippedIntToken);
  }
  {
    StrippedQuery stripped("RETURN [1], -2");
    EXPECT_EQ(stripped.stripped_query().str(), "RETURN [ " + kStrippedIntToken + " ] , - " + kStrippedIntToken);
  }
  {
    StrippedQuery stripped("RETURN [{k: -1}]");
    EXPECT_EQ(SingleLiteral(stripped).ValueInt(), 1);
    EXPECT_EQ(stripped.stripped_query().str(), "RETURN [ { k : - " + kStrippedIntToken + " } ]");
  }
}

TEST(Parameters, LookupByTokenPosition) {
  Parameters params;
  params.Add(3, memgraph::storage::ExternalPropertyValue(int64_t{30}));
  params.Add(7, memgraph::storage::ExternalPropertyValue(int64_t{70}));
  params.Add(5, memgraph::storage::ExternalPropertyValue(int64_t{50}));

  EXPECT_EQ(params.size(), 3);
  EXPECT_EQ(params.AtTokenPosition(3).ValueInt(), 30);
  EXPECT_EQ(params.AtTokenPosition(5).ValueInt(), 50);
  EXPECT_EQ(params.AtTokenPosition(7).ValueInt(), 70);
}

// The label operators are stripped as themselves: they carry no literal, so two queries differing only in
// a label expression must not collapse onto one cache key.
TEST(QueryStripper, LabelOperators) {
  EXPECT_EQ(StrippedQuery("MATCH (n:!A) RETURN n").stripped_query().str(), "MATCH ( n : ! A ) RETURN n");
  EXPECT_EQ(StrippedQuery("MATCH (n:A&B) RETURN n").stripped_query().str(), "MATCH ( n : A & B ) RETURN n");
  EXPECT_EQ(StrippedQuery("MATCH (n:A|B) RETURN n").stripped_query().str(), "MATCH ( n : A | B ) RETURN n");
  EXPECT_EQ(StrippedQuery("MATCH (n:%) RETURN n").stripped_query().str(), "MATCH ( n : % ) RETURN n");
  EXPECT_NE(StrippedQuery("MATCH (n:A&B) RETURN n").stripped_query().str(),
            StrippedQuery("MATCH (n:A|B) RETURN n").stripped_query().str());
}

// `!` is a token in its own right and `!=` is a longer one. The tokeniser keeps the longest match, so adding
// the shorter must not split the longer -- which would change the cache key of every inequality ever written.
TEST(QueryStripper, InequalityIsOneTokenBesideTheNegationOperator) {
  EXPECT_EQ(StrippedQuery("RETURN 1 != 2").stripped_query().str(),
            "RETURN " + kStrippedIntToken + " != " + kStrippedIntToken);
  EXPECT_EQ(StrippedQuery("RETURN !true").stripped_query().str(), "RETURN ! true");
  // Spelling the negation and the comparison next to each other pins which way the longest match ran.
  EXPECT_EQ(StrippedQuery("RETURN !(1 != 2)").stripped_query().str(),
            "RETURN ! ( " + kStrippedIntToken + " != " + kStrippedIntToken + " )");
}

// force every key into one bucket so equality must disambiguate by text
TEST(HashedString, DisambiguatesOnHashCollision) {
  struct AlwaysCollide {
    std::size_t operator()(const HashedString & /*unused*/) const { return 0; }
  };

  std::unordered_map<HashedString, int, AlwaysCollide> map;
  map.emplace(HashedString{"RETURN 0"}, 1);
  map.emplace(HashedString{"RETURN 1"}, 2);

  ASSERT_EQ(map.size(), 2U);
  EXPECT_EQ(map.at(HashedString{"RETURN 0"}), 1);
  EXPECT_EQ(map.at(HashedString{"RETURN 1"}), 2);
}

// A table that disagrees with its bit string would change which characters the
// lexer accepts, and would do it silently.
template <typename TSet>
void ExpectMatchesBitset(const TSet &set, std::string_view bits) {
  ASSERT_EQ(bits.size(), lexer_constants::kCodepointTableSize);
  const std::bitset<lexer_constants::kCodepointTableSize> reference{std::string{bits}};
  for (size_t pos = 0; pos != lexer_constants::kCodepointTableSize; ++pos) {
    ASSERT_EQ(set.Contains(pos), reference[pos]) << "codepoint " << pos;
  }
}

TEST(StrippedQuery, CodepointTablesMatchTheirBitStrings) {
  ExpectMatchesBitset(lexer_constants::kUnescapedNameAllowedStarts, lexer_constants::kUnescapedNameAllowedStartsBits);
  ExpectMatchesBitset(lexer_constants::kUnescapedNameAllowedParts, lexer_constants::kUnescapedNameAllowedPartsBits);
  ExpectMatchesBitset(lexer_constants::kSpaceParts, lexer_constants::kSpacePartsBits);
}

// Agreeing with a std::bitset built from the same literal says nothing about
// which end of the literal holds codepoint 0. These memberships do.
TEST(StrippedQuery, CodepointTablesHoldTheCodepointsTheyName) {
  EXPECT_TRUE(lexer_constants::kUnescapedNameAllowedStarts.Contains(U'A'));
  EXPECT_TRUE(lexer_constants::kUnescapedNameAllowedStarts.Contains(U'z'));
  EXPECT_TRUE(lexer_constants::kUnescapedNameAllowedStarts.Contains(U'_'));
  EXPECT_FALSE(lexer_constants::kUnescapedNameAllowedStarts.Contains(U'0'));
  EXPECT_FALSE(lexer_constants::kUnescapedNameAllowedStarts.Contains(U'-'));

  // A digit cannot start a name but may continue one.
  EXPECT_TRUE(lexer_constants::kUnescapedNameAllowedParts.Contains(U'0'));
  EXPECT_TRUE(lexer_constants::kUnescapedNameAllowedParts.Contains(U'A'));
  EXPECT_FALSE(lexer_constants::kUnescapedNameAllowedParts.Contains(U'('));

  EXPECT_TRUE(lexer_constants::kSpaceParts.Contains(U' '));
  EXPECT_TRUE(lexer_constants::kSpaceParts.Contains(U'\t'));
  EXPECT_TRUE(lexer_constants::kSpaceParts.Contains(U'\n'));
  EXPECT_FALSE(lexer_constants::kSpaceParts.Contains(U'A'));
}

// The lexer hands over whatever codepoint it decoded, including the four-byte
// ones that sit above every table.
TEST(StrippedQuery, CodepointTablesExcludeCodepointsAboveThem) {
  EXPECT_FALSE(lexer_constants::kUnescapedNameAllowedStarts.Contains(lexer_constants::kCodepointTableSize));
  EXPECT_FALSE(lexer_constants::kUnescapedNameAllowedParts.Contains(U'\U0001F600'));
  EXPECT_FALSE(lexer_constants::kSpaceParts.Contains(U'\U0010FFFF'));
}

}  // namespace
