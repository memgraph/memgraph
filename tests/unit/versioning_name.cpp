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

#include <array>
#include <string>
#include <string_view>

#include "gtest/gtest.h"

#include "versioning/branch_info.hpp"

using memgraph::versioning::SplitDatabaseBranch;
using memgraph::versioning::ValidateBranchName;
using memgraph::versioning::ValidateDatabaseName;

namespace {
constexpr std::string_view kInvalidMsg = "Invalid branch name";
constexpr std::string_view kReservedMsg = "reserved branch name";
constexpr std::string_view kAtMsg = "must not contain '@'";

struct Rejection {
  std::string_view input;
  std::string_view message_part;
};
}  // namespace

TEST(VersioningName, InvalidNamesAreRejectedByTheMatchingRule) {
  const std::string too_long(64, 'x');
  const std::array<Rejection, 10> rejections{{
      {"", kInvalidMsg},
      {too_long, kInvalidMsg},
      {" a", kInvalidMsg},
      {"a ", kInvalidMsg},
      {"a\nb", kInvalidMsg},
      {"a\x7f", kInvalidMsg},
      {"main", kReservedMsg},
      {"@", kAtMsg},
      {"a@b", kAtMsg},
      {"@main", kAtMsg},
  }};
  for (const auto &[input, message_part] : rejections) {
    const auto error = ValidateBranchName(input);
    ASSERT_FALSE(error.has_value()) << "expected '" << input << "' to be rejected";
    EXPECT_NE(error.error().find(message_part), std::string::npos)
        << "input '" << input << "' got message: " << error.error();
  }
}

TEST(VersioningName, ValidNamesAreAccepted) {
  // Only exact lowercase "main" is reserved; otherwise the database-name rule applies.
  const std::string longest(63, 'x');
  for (const std::string_view input : {std::string_view{"feature-1"},
                                       std::string_view{"Main"},
                                       std::string_view{"mainly"},
                                       std::string_view{"a b"},
                                       std::string_view{".hidden"},
                                       std::string_view{"a/b"},
                                       std::string_view{"x_"},
                                       std::string_view{longest}}) {
    EXPECT_TRUE(ValidateBranchName(input).has_value()) << "input '" << input << "'";
  }
}

TEST(VersioningName, DatabaseBranchSplitsAtTheSeparator) {
  const auto split = [](std::string_view value) {
    const auto parts = SplitDatabaseBranch(value);
    EXPECT_TRUE(parts.has_value()) << value;
    if (!parts) return std::pair<std::string, std::string>{};
    return std::pair{std::string{parts->database}, parts->branch ? std::string{*parts->branch} : "<none>"};
  };
  EXPECT_EQ(split("db"), (std::pair<std::string, std::string>{"db", "<none>"}));
  EXPECT_EQ(split("db@b"), (std::pair<std::string, std::string>{"db", "b"}));
  EXPECT_EQ(split("db@main"), (std::pair<std::string, std::string>{"db", "main"}));
  for (const std::string_view bad : {"db@", "@b", "@", "a@b@c", "@@"}) {
    EXPECT_FALSE(SplitDatabaseBranch(bad).has_value()) << bad;
  }
}

TEST(VersioningName, DatabaseNameReservesTheSeparatorOnlyWithVersioningOn) {
  EXPECT_FALSE(ValidateDatabaseName("a@b", true).has_value());
  EXPECT_TRUE(ValidateDatabaseName("a@b", false).has_value());
  EXPECT_TRUE(ValidateDatabaseName("ab", true).has_value());
}
