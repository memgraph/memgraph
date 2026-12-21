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

#include "gtest/gtest.h"

#include "utils/logging.hpp"

namespace {
// The text as it would be logged: the original when nothing was redacted.
std::string Logged(std::string_view const query) {
  auto masked = memgraph::logging::MaskSensitiveInformation(query);
  return masked ? *std::move(masked) : std::string{query};
}
}  // namespace

TEST(MaskPasswords, AwsKeys) {
  EXPECT_EQ(
      Logged("LOAD PARQUET FROM 's3://deps.memgraph.io/nodes_100.parquet' WITH CONFIG {'aws_region': "
             "'random_region', 'aws_access_key': 'test', 'aws_secret_key': 'test1'} AS row CREATE (n:N {id: row.id, "
             "name: row.name, age: row.age, city: row.city});"),
      "LOAD PARQUET FROM 's3://deps.memgraph.io/nodes_100.parquet' WITH CONFIG {'aws_region': 'random_region', "
      "'aws_access_key': '****', 'aws_secret_key': '****'} AS row CREATE (n:N {id: row.id, name: row.name, age: "
      "row.age, city: row.city});");

  EXPECT_EQ(Logged("set database setting 'aws.access_key' to 'test'"),
            "set database setting 'aws.access_key' to '****'");
  EXPECT_EQ(Logged("set database setting 'aws.secret_key' to 'test'"),
            "set database setting 'aws.secret_key' to '****'");
}

TEST(MaskPasswords, GeneralCases) {
  EXPECT_EQ(Logged("CALL migrate.sql_server('example_table', {user:'memgraph', password:'password', host:'localhost', "
                   "database:'demo_db'} ) YIELD row RETURN row;"),
            "CALL migrate.sql_server('example_table', {user:'memgraph', password:'****', host:'localhost', "
            "database:'demo_db'} ) YIELD row RETURN row;");

  EXPECT_EQ(
      Logged("CALL migrate.sql_server('example_table', {user:'memgraph', password:\"password\", host:'localhost', "
             "database:'demo_db'} ) YIELD row RETURN row;"),
      "CALL migrate.sql_server('example_table', {user:'memgraph', password:\"****\", host:'localhost', "
      "database:'demo_db'} ) YIELD row RETURN row;");

  EXPECT_EQ(Logged("SET PASSWORD TO 'newpassword' REPLACE 'oldpassword'"), "SET PASSWORD TO '****' REPLACE '****'");

  EXPECT_EQ(Logged("SET PASSWORD TO \"newpassword\" REPLACE \"oldpassword\""),
            "SET PASSWORD TO \"****\" REPLACE \"****\"");

  EXPECT_EQ(Logged("CREATE USER `alice@memgraph.com` IDENTIFIED BY '0042';"),
            "CREATE USER `alice@memgraph.com` IDENTIFIED BY '****';");

  EXPECT_EQ(Logged("SET PASSWORD FOR user_name TO 'new_password';"), "SET PASSWORD FOR user_name TO '****';");

  EXPECT_EQ(Logged("SET PASSWORD FOR user_name TO \"new_password\";"), "SET PASSWORD FOR user_name TO \"****\";");

  EXPECT_EQ(Logged("SET PASWORD FOR user_name TO 'new_password';"), "SET PASWORD FOR user_name TO '****';");

  EXPECT_EQ(Logged("SET PASSWORD TO 'newpassword' RPLACE 'oldpassword'"), "SET PASSWORD TO '****' RPLACE '****'");
}

TEST(MaskPasswords, NodePropertyCases) {
  EXPECT_EQ(
      Logged("CREATE (g1:G {name: 'g1', password: 'password'}), (g2:G {name: 'g2'}), (h1:H {name: 'h1'}), (h2:H {name: "
             "'h2'}), (h3:H {name: 'h3'}), (g1)-[:CONNECTS]->(g2), (h1)-[:CONNECTS]->(h2), (h2)-[:CONNECTS]->(h3');"),
      "CREATE (g1:G {name: 'g1', password: '****'}), (g2:G {name: 'g2'}), (h1:H {name: 'h1'}), (h2:H {name: "
      "'h2'}), (h3:H {name: 'h3'}), (g1)-[:CONNECTS]->(g2), (h1)-[:CONNECTS]->(h2), (h2)-[:CONNECTS]->(h3');");

  EXPECT_EQ(
      Logged(
          "CREATE (g1:G {name: 'g1', password: \"password\"}), (g2:G {name: 'g2'}), (h1:H {name: 'h1'}), (h2:H {name: "
          "'h2'}), (h3:H {name: 'h3'}), (g1)-[:CONNECTS]->(g2), (h1)-[:CONNECTS]->(h2), (h2)-[:CONNECTS]->(h3');"),
      "CREATE (g1:G {name: 'g1', password: \"****\"}), (g2:G {name: 'g2'}), (h1:H {name: 'h1'}), (h2:H {name: "
      "'h2'}), (h3:H {name: 'h3'}), (g1)-[:CONNECTS]->(g2), (h1)-[:CONNECTS]->(h2), (h2)-[:CONNECTS]->(h3');");
}

TEST(MaskPasswords, TextWithoutACredentialIsNotCopied) {
  EXPECT_FALSE(memgraph::logging::MaskSensitiveInformation("MATCH (a), (b) CREATE (a)-[:Type]->(b)").has_value());
  EXPECT_FALSE(memgraph::logging::MaskSensitiveInformation("MATCH (n) WHERE n.name = 'Alice' RETURN n").has_value());
  EXPECT_FALSE(memgraph::logging::MaskSensitiveInformation("").has_value());
}

TEST(MaskPasswords, OrdinaryTextIsNotMistakenForACredential) {
  // REPLACE is matched loosely so a typo still redacts, but the loose form must not fire
  // on ordinary words: "fireplace'" ends in "replace'". A match there redacts from the
  // quote onwards, and when no closing quote follows it swallows the rest of the text, so
  // the record stops saying what ran.
  EXPECT_FALSE(
      memgraph::logging::MaskSensitiveInformation("MATCH (n) WHERE n.description = 'the old fireplace' RETURN n")
          .has_value());

  EXPECT_FALSE(
      memgraph::logging::MaskSensitiveInformation("MATCH (n) WHERE n.d = 'a fireplace' AND n.e = 'cozy' RETURN n")
          .has_value());

  EXPECT_FALSE(memgraph::logging::MaskSensitiveInformation("RETURN 'rpa' AS x, 'tail value' AS y").has_value());

  // Whole-word "replace" in a value is still only a value, wherever it sits in the text.
  EXPECT_FALSE(
      memgraph::logging::MaskSensitiveInformation("MATCH (n) WHERE n.op = 'search and replace' RETURN n").has_value());

  EXPECT_FALSE(memgraph::logging::MaskSensitiveInformation("RETURN 'replace' AS verb, 'tail value' AS y").has_value());
}

TEST(MaskPasswords, ChangePasswordRedactsBothValuesWithoutSeparatingSpace) {
  // changePassword is `SET PASSWORD TO literal REPLACE literal`, and the parser accepts
  // the two literals with no space around REPLACE. Both values are credentials whichever
  // way it is spelled.
  EXPECT_EQ(Logged("SET PASSWORD TO 'newpassword'REPLACE'oldpassword'"), "SET PASSWORD TO '****'REPLACE'****'");

  EXPECT_EQ(Logged("SET PASSWORD TO 'newpassword' REPLACE'oldpassword'"), "SET PASSWORD TO '****' REPLACE'****'");

  EXPECT_EQ(Logged("SET PASSWORD TO 'newpassword'REPLACE 'oldpassword'"), "SET PASSWORD TO '****'REPLACE '****'");
}

TEST(MaskPasswords, WhatTheLexerSkipsBeforeReplaceIsNotOnlySpaces) {
  // The clause's two literals are separated by whatever the lexer skips, which includes
  // comments and spacing wider than ASCII. The old password is a credential however much
  // of that sits in front of it.
  EXPECT_EQ(Logged("SET PASSWORD TO 'n3w' /* rotate */ REPLACE 'curr3nt'"),
            "SET PASSWORD TO '****' /* rotate */ REPLACE '****'");

  EXPECT_EQ(Logged("SET PASSWORD TO 'n3w' // note\n REPLACE 'curr3nt'"),
            "SET PASSWORD TO '****' // note\n REPLACE '****'");

  EXPECT_EQ(Logged("SET PASSWORD TO 'n3w' REPLACE 'curr3nt'"), "SET PASSWORD TO '****' REPLACE '****'");
}

TEST(MaskPasswords, OldPasswordIsRedactedWhenTheNewOneIsNotAString) {
  // The parser rejects these, and the error text names what it wanted, so a user who sees
  // it has already sent one. Both logs record a query before it is parsed, and the first
  // clause cannot match an unquoted new password, so the old one has to be found without
  // it.
  EXPECT_EQ(Logged("SET PASSWORD TO null REPLACE 'curr3nt'"), "SET PASSWORD TO null REPLACE '****'");

  EXPECT_EQ(Logged("SET PASSWORD TO 123 REPLACE 'curr3nt'"), "SET PASSWORD TO 123 REPLACE '****'");

  EXPECT_EQ(Logged("SET PASSWORD TO $p REPLACE 'curr3nt'"), "SET PASSWORD TO $p REPLACE '****'");
}

TEST(MaskPasswords, AnIdentifierEndingInThoseLettersIsNotAClause) {
  // Reaching the spelling must cross no quote and must start on a non-word character, so
  // a property or a function named for it reads as what it is.
  EXPECT_FALSE(memgraph::logging::MaskSensitiveInformation("MATCH (n) WHERE n.replace = 'x' RETURN n").has_value());

  EXPECT_FALSE(memgraph::logging::MaskSensitiveInformation("MATCH (n) WHERE n.myrpac = 'x' RETURN n").has_value());

  EXPECT_FALSE(memgraph::logging::MaskSensitiveInformation("RETURN replace('abc', 'a', 'b')").has_value());

  EXPECT_FALSE(memgraph::logging::MaskSensitiveInformation("RETURN myrpac'x'").has_value());
}

TEST(MaskPasswords, ValueQuoteDoesNotEndTheRedaction) {
  EXPECT_EQ(Logged(R"(CREATE USER u IDENTIFIED BY 'pa\'ss';)"), R"(CREATE USER u IDENTIFIED BY '****';)");

  EXPECT_EQ(Logged(R"(SET PASSWORD TO 'ab"cd';)"), R"(SET PASSWORD TO '****';)");

  EXPECT_EQ(Logged(R"(SET PASSWORD TO "ab'cd";)"), R"(SET PASSWORD TO "****";)");
}

TEST(MaskPasswords, UnterminatedValueIsRedactedToTheEnd) {
  EXPECT_EQ(Logged("SET PASSWORD TO 'hunter2"), "SET PASSWORD TO '****");

  EXPECT_EQ(Logged("CREATE USER u IDENTIFIED BY 'hunter2"), "CREATE USER u IDENTIFIED BY '****");

  // A trailing backslash escapes nothing, so the value still has no closing quote.
  EXPECT_EQ(Logged(R"(SET PASSWORD TO 'hunter2\)"), "SET PASSWORD TO '****");
}
