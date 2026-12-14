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

// `Regex` accepts what ECMAScript `std::regex` accepts and agrees with it on every match, apart
// from the divergences listed in `kDivergences`.

#include <algorithm>
#include <array>
#include <optional>
#include <regex>
#include <string>
#include <string_view>
#include <utility>

#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include "flags/general.hpp"
#include "query/exceptions.hpp"
#include "query/regex.hpp"

using memgraph::query::QueryRuntimeException;
using memgraph::query::Regex;

namespace {

constexpr std::array kPatterns{
    "abc",      "a.c",     "a.b",  "a*",     "a+b?",     "a{2,3}",  "a{2,}",   "[a-c]+",    "[^a-c]+",
    "(ab|cd)+", "(?:ab)+", "a*?b", "(a)\\1", "(a)|b\\1", "a(?=b)b", "a(?!c)b", "^abc$",     ".*\\bfoo\\b.*",
    "\\d+",     "\\D+",    "\\w+", "\\W+",   "\\s+",     "\\S+",    "\\x41",   "a$\\s*",    "[]",
    "[^]*",     "\\.",     "a|",   "()",     "\\t",      ".",       "..",      "[\\s\\S]+",
};

constexpr std::array kSubjects{
    "",  "a",  "abc",  "aab",  "aaa", "ab", "abab", "cd", "foo bar",          "x foo y", "123",
    "A", "\t", "a\nb", "a\rb", "ac",  "ba", "aa",   ".",  "\xc3\xa9" /* é */, "b",       "a\n",
};

// UTF mode makes `.` one code point rather than one byte, and PCRE2's `$` also matches before a
// final newline, as Java's does.
constexpr std::array<std::pair<std::string_view, std::string_view>, 3> kDivergences{{
    {".", "\xc3\xa9"},
    {"..", "\xc3\xa9"},
    {"a$\\s*", "a\n"},
}};

bool Diverges(std::string_view pattern, std::string_view subject) {
  return std::ranges::find(kDivergences, std::pair{pattern, subject}) != kDivergences.end();
}

}  // namespace

TEST(QueryRegex, AgreesWithEcmaScript) {
  for (auto const reuse : {Regex::Reuse::kOnce, Regex::Reuse::kMany}) {
    for (std::string_view const pattern : kPatterns) {
      std::regex const ecma{std::string{pattern}};
      Regex const regex{pattern, reuse};
      for (std::string_view const subject : kSubjects) {
        auto const expected = std::regex_match(std::string{subject}, ecma);
        EXPECT_EQ(regex.Matches(subject), Diverges(pattern, subject) ? !expected : expected)
            << "pattern '" << pattern << "', subject '" << subject << "'";
      }
    }
  }
}

TEST(QueryRegex, LegacyEngineMatchesAsEcmaScriptDoes) {
  gflags::FlagSaver const saver;
  FLAGS_legacy_regex_engine = true;
  for (auto const reuse : {Regex::Reuse::kOnce, Regex::Reuse::kMany}) {
    for (std::string_view const pattern : kPatterns) {
      std::regex const ecma{std::string{pattern}};
      Regex const regex{pattern, reuse};
      for (std::string_view const subject : kSubjects) {
        EXPECT_EQ(regex.Matches(subject), std::regex_match(std::string{subject}, ecma))
            << "pattern '" << pattern << "', subject '" << subject << "'";
      }
    }
    EXPECT_THROW(Regex("(?i)a", reuse), QueryRuntimeException);
  }
}

TEST(QueryRegex, RejectsWhatEcmaScriptRejects) {
  for (std::string_view const pattern : {"*a", "[a", "(", "a{2,1}", "a)"}) {
    EXPECT_THROW(std::regex{std::string{pattern}}, std::regex_error) << pattern;
    EXPECT_THROW(Regex(pattern, Regex::Reuse::kOnce), QueryRuntimeException) << pattern;
  }
}

// ECMAScript `std::regex` reads these escaped letters as the letter itself. PCRE2 gives them a
// meaning, as Java does.
TEST(QueryRegex, EscapedLettersDivergeFromEcmaScript) {
  struct Case {
    std::string_view pattern;
    std::string_view subject;
    bool ecma;
    bool pcre2;
  };

  for (auto const &[pattern, subject, ecma, pcre2] : std::array{
           Case{"\\a", "a", true, false},
           Case{"\\e", "e", true, false},
           Case{"\\h", "h", true, false},
           Case{"\\R", "R", true, false},
           Case{"\\A", "A", true, false},
           Case{"\\z", "z", true, false},
           Case{"\\Z", "Z", true, false},
           Case{"\\K", "K", true, false},
           Case{"\\Q", "Q", true, false},
           Case{"\\G", "G", true, false},
           Case{"\\E", "E", true, false},
           Case{"\\v", "\n", false, true},
           Case{"\\cJ", "\n", false, true},
       }) {
    EXPECT_EQ(std::regex_match(std::string{subject}, std::regex{std::string{pattern}}), ecma) << pattern;
    EXPECT_EQ(Regex(pattern, Regex::Reuse::kOnce).Matches(subject), pcre2) << pattern;
  }
}

// ECMAScript `std::regex` reads these escapes as the letter itself. PCRE2 rejects them, as Java
// rejects an escaped letter with no meaning.
TEST(QueryRegex, RejectsEscapedLettersEcmaScriptReadsLiterally) {
  for (std::string_view const pattern : {"\\F", "\\I", "\\J", "\\L", "\\M", "\\O", "\\P", "\\T", "\\U", "\\Y",
                                         "\\g", "\\i", "\\j", "\\k", "\\l", "\\m", "\\o", "\\p", "\\q", "\\y"}) {
    EXPECT_TRUE(std::regex_match(std::string{pattern.substr(1)}, std::regex{std::string{pattern}})) << pattern;
    EXPECT_THROW(Regex(pattern, Regex::Reuse::kOnce), QueryRuntimeException) << pattern;
  }
  EXPECT_TRUE(std::regex_match("A", std::regex{"\\u0041"}));
  EXPECT_THROW(Regex("\\u0041", Regex::Reuse::kOnce), QueryRuntimeException);
}

TEST(QueryRegex, MatchesBracedHexEscape) {
  EXPECT_EQ(Regex("\\x{41}", Regex::Reuse::kOnce).Matches("A"), true);
  EXPECT_EQ(Regex("\\x{1F600}", Regex::Reuse::kOnce).Matches("\xf0\x9f\x98\x80"), true);
}

TEST(QueryRegex, MatchesWhenKeepOutResetsTheMatchStart) {
  for (auto const reuse : {Regex::Reuse::kOnce, Regex::Reuse::kMany}) {
    EXPECT_EQ(Regex("a\\Kfoo", reuse).Matches("afoo"), true);
  }
}

TEST(QueryRegex, MultilineAnchorsTreatCrLfAsALineEnd) {
  EXPECT_EQ(Regex("(?m)a$\\r\\n^b", Regex::Reuse::kOnce).Matches("a\r\nb"), true);
}

TEST(QueryRegex, MatchesPastTheJitStack) {
  for (auto const reuse : {Regex::Reuse::kOnce, Regex::Reuse::kMany}) {
    EXPECT_EQ(Regex("(a|b)*", reuse).Matches(std::string(10'000, 'a')), true);
  }
}

TEST(QueryRegex, GivesUpAtTheMatchLimit) {
  for (auto const reuse : {Regex::Reuse::kOnce, Regex::Reuse::kMany}) {
    EXPECT_EQ(Regex("(a|a)+\\d", reuse).Matches(std::string(30, 'a') + "x"), std::nullopt);
  }
}

TEST(QueryRegex, InvalidUtf8SubjectDoesNotMatch) {
  for (auto const reuse : {Regex::Reuse::kOnce, Regex::Reuse::kMany}) {
    EXPECT_EQ(Regex(".*", reuse).Matches("a\xff"), false);
    EXPECT_EQ(Regex(".*", reuse).Matches("\xff"), false);
    EXPECT_EQ(Regex("a.b", reuse)
                  .Matches("a\xff"
                           "b"),
              false);
    EXPECT_EQ(Regex(".*b", reuse)
                  .Matches("a\xff"
                           "b"),
              false);
  }
}
