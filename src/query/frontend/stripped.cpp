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

#include "query/frontend/stripped.hpp"

#include <algorithm>
#include <array>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "query/exceptions.hpp"
#include "query/frontend/parsing.hpp"
#include "query/frontend/stripped_lexer_constants.hpp"
import memgraph.utils.fnv;
#include "utils/logging.hpp"
#include "utils/string.hpp"

namespace memgraph::query::frontend {

using namespace lexer_constants;

namespace {
// Keywords after which the next token is an operand, so a clause keyword there is a name.
constexpr std::array<std::string_view, 13> kOperandExpectingKeywords{
    "as", "and", "or", "xor", "not", "in", "is", "contains", "with", "case", "when", "then", "else"};
}  // namespace

StrippedQuery::StrippedQuery(std::string query) : original_(std::move(query)) {
  enum class Token {
    UNMATCHED,
    KEYWORD,  // Including true, false and null.
    SPECIAL,  // +, .., +=, (, { and so on.
    STRING,
    INT,  // Decimal, octal and hexadecimal.
    REAL,
    PARAMETER,
    ESCAPED_NAME,
    UNESCAPED_NAME,
    SPACE
  };

  std::vector<std::pair<Token, std::string>> tokens;
  std::string unstripped_chunk;
  for (int i = 0; i < static_cast<int>(original_.size());) {
    Token token = Token::UNMATCHED;
    int len = 0;
    auto update = [&](int new_len, Token new_token) {
      if (new_len > len) {
        len = new_len;
        token = new_token;
      }
    };
    update(MatchKeyword(i), Token::KEYWORD);
    update(MatchSpecial(i), Token::SPECIAL);
    update(MatchString(i), Token::STRING);
    update(MatchDecimalInt(i), Token::INT);
    update(MatchOctalInt(i), Token::INT);
    update(MatchHexadecimalInt(i), Token::INT);
    update(MatchReal(i), Token::REAL);
    update(MatchParameter(i), Token::PARAMETER);
    update(MatchEscapedName(i), Token::ESCAPED_NAME);
    update(MatchUnescapedName(i), Token::UNESCAPED_NAME);
    update(MatchWhitespaceAndComments(i), Token::SPACE);
    // NOTE: To throw run, e.g. MATCH (n) RETURN n`;
    if (token == Token::UNMATCHED) {
      if (i < original_.size()) {
        throw LexingException(
            "Invalid query. There is a wrong token at position {} starting with {}. Remove that part of the query and "
            "try to rerun it.",
            i,
            original_[i]);
      }
      throw LexingException("Invalid query because of a wrong token.");
    }
    if (token == Token::PARAMETER) {
      auto ws = MatchWhitespaceAndComments(i + 1);
      tokens.emplace_back(token, "$" + original_.substr(i + 1 + ws, len - 1 - ws));
    } else {
      tokens.emplace_back(token, original_.substr(i, len));
    }
    i += len;

    // If we notice execute, we possibly create a trigger which has defined statements.
    // The statements will be parsed separately later on so we skip it for now.
    if (utils::IEquals(tokens.back().second, "execute")) {
      // check if it's CREATE TRIGGER query
      std::span token_span{tokens};

      // query could start with spaces and/or comments
      if (token_span.front().first == Token::SPACE) {
        token_span = token_span.subspan(1);
      }

      // we need to check that first and third elements are correct keywords
      // CREATE<SPACE>TRIGGER<SPACE>trigger-name...EXECUTE
      // trigger-name (5th element) can also be "execute" so we verify that the size is larger than 5
      if (token_span.size() > 5 && utils::IEquals(token_span[0].second, "create") &&
          utils::IEquals(token_span[2].second, "trigger")) {
        unstripped_chunk = original_.substr(i);
        break;
      }
    }
  }

  // a +/- after `[`, or after `,` inside brackets, can only be a unary sign:
  // fold it into the number so sign variants of a list strip to the same text
  // and share one AST cache entry
  {
    auto const is_space = [](auto const &token) { return token.first == Token::SPACE; };
    auto const is_number = [](auto const &token) { return token.first == Token::INT || token.first == Token::REAL; };
    auto const is_sign = [](auto const &token) {
      return token.first == Token::SPECIAL && (token.second == "-" || token.second == "+");
    };

    std::vector<std::pair<Token, std::string>> folded;
    folded.reserve(tokens.size());
    int bracket_depth = 0;
    bool at_list_element_start = false;
    for (std::size_t i = 0; i < tokens.size(); ++i) {
      auto const &token = tokens[i];
      if (at_list_element_start && is_sign(token)) {
        auto const number =
            std::ranges::find_if_not(tokens.begin() + static_cast<std::ptrdiff_t>(i + 1), tokens.end(), is_space);
        if (number != tokens.end() && is_number(*number)) {
          folded.emplace_back(number->first, token.second + number->second);
          i = static_cast<std::size_t>(number - tokens.begin());
          at_list_element_start = false;
          continue;
        }
      }
      if (token.first == Token::SPECIAL) {
        if (token.second == "[") {
          ++bracket_depth;
        } else if (token.second == "]" && bracket_depth > 0) {
          --bracket_depth;
        }
      }
      if (!is_space(token)) {
        at_list_element_start =
            token.first == Token::SPECIAL && (token.second == "[" || (token.second == "," && bracket_depth > 0));
      }
      folded.push_back(token);
    }
    tokens = std::move(folded);
  }

  std::vector<std::string> token_strings;
  // A helper function that stores literal and its token position in a
  // literals_. In stripped query text literal is replaced with a new_value.
  // new_value can be any value that is lexed as a literal.
  auto replace_stripped = [this, &token_strings](int position, const auto &value, const std::string &new_value) {
    literals_.Add(position, storage::ExternalPropertyValue(value));
    token_strings.push_back(new_value);
  };

  // Source of the text for unaliased named expressions.
  auto original_tokens = tokens;
  // For every token in original query remember token index in stripped query.
  std::vector<int> position_mapping(tokens.size(), -1);

  // Convert tokens to strings, perform filtering, store literals and nonaliased
  // named expressions in return.
  for (int i = 0; i < static_cast<int>(tokens.size()); ++i) {
    auto &token = tokens[i];

    // We need to shift token index for every parameter since antlr's parser
    // thinks of parameter as two tokens.
    int token_index = token_strings.size() + parameters_.size();
    switch (token.first) {
      case Token::UNMATCHED:
        LOG_FATAL("Shouldn't happen");
      case Token::KEYWORD: {
        // NULL is not stripped (IS NULL / IS NOT NULL). true/false are also valid names, so the stripped
        // text keeps their spelling; the value is still recorded in literals_.
        if (utils::IEquals(token.second, "true")) {
          replace_stripped(token_index, true, token.second);
        } else if (utils::IEquals(token.second, "false")) {
          replace_stripped(token_index, false, token.second);
        } else {
          token_strings.push_back(token.second);
        }
      } break;
      case Token::SPACE:
        break;
      case Token::STRING:
        replace_stripped(token_index, ParseStringLiteral(token.second), kStrippedStringToken);
        break;
      case Token::INT:
        replace_stripped(token_index, ParseIntegerLiteral(token.second), kStrippedIntToken);
        break;
      case Token::REAL:
        replace_stripped(token_index, ParseDoubleLiteral(token.second), kStrippedDoubleToken);
        break;
      case Token::SPECIAL:
      case Token::ESCAPED_NAME:
      case Token::UNESCAPED_NAME:
        token_strings.push_back(token.second);
        break;
      case Token::PARAMETER:
        parameters_[token_index] = ParseParameter(token.second);
        token_strings.push_back(token.second);
        break;
    }

    if (token.first != Token::SPACE) {
      position_mapping[i] = token_index;
    }
  }

  if (!unstripped_chunk.empty()) {
    token_strings.push_back(std::move(unstripped_chunk));
  }

  stripped_query_ = HashedString{utils::Join(token_strings, " ")};

  auto it = tokens.begin();
  while (it != tokens.end()) {
    // Store nonaliased named expressions in returns in named_exprs_.
    it = std::find_if(
        it, tokens.end(), [](const std::pair<Token, std::string> &a) { return utils::IEquals(a.second, "return"); });
    // There is no RETURN so there is nothing to do here.
    if (it == tokens.end()) return;
    // Skip RETURN;
    ++it;

    // Now we need to parse cypherReturn production from opencypher grammar.
    // Skip leading whitespaces and DISTINCT statemant if there is one.
    while (it != tokens.end() && it->first == Token::SPACE) {
      ++it;
    }
    if (it != tokens.end() && utils::IEquals(it->second, "distinct")) {
      ++it;
    }

    // If the query is invalid, either antlr parser or cypher_main_visitor will
    // report an error.
    // TODO: we shouldn't rely on the fact that those checks will be done
    // after this step. We should do them here.
    while (it < tokens.end()) {
      // Disregard leading whitespace
      while (it != tokens.end() && it->first == Token::SPACE) {
        ++it;
      }
      // There is only whitespace, nothing to do...
      if (it == tokens.end()) break;

      bool has_as = false;
      auto last_non_space = it;
      auto jt = it;
      // We should track number of opened braces and parantheses so that we can
      // recognize if comma is a named expression separator or part of the
      // list literal / function call.
      int num_open_braces = 0;
      int num_open_parantheses = 0;
      int num_open_brackets = 0;
      // A clause keyword ends the item only in keyword position: not first, not nested, and after a complete operand,
      // not after an operator, `.`, `:` or `AS` (where it is a name).
      auto is_stop_keyword = [&] {
        if (!utils::IEquals(jt->second, "order") && !utils::IEquals(jt->second, "skip") &&
            !utils::IEquals(jt->second, "offset") && !utils::IEquals(jt->second, "limit") &&
            !utils::IEquals(jt->second, "union") && !utils::IEquals(jt->second, "query")) {
          return false;
        }
        if (jt == it || num_open_braces > 0 || num_open_parantheses > 0 || num_open_brackets > 0) return false;
        const auto &[prev_kind, prev] = *last_non_space;
        if (prev_kind == Token::SPECIAL) {
          return prev == ")" || prev == "]" || prev == "}" || (prev == "*" && last_non_space == it);
        }
        if (prev_kind != Token::KEYWORD ||
            std::ranges::none_of(kOperandExpectingKeywords, [&](auto kw) { return utils::IEquals(prev, kw); })) {
          return true;
        }
        // P is an operator-like keyword. It is a name after `.` or `:` (`n.in`, `n:With`); otherwise S is its operand
        // name, except where P cannot be an operator: first in the item, after an operator, or `when` after `case`.
        const bool has_before = last_non_space != it;
        auto before = last_non_space;
        while (before != it) {
          --before;
          if (before->first != Token::SPACE) break;
        }
        if (has_before && (before->second == "." || before->second == ":")) return true;
        if (utils::IEquals(prev, "not") || utils::IEquals(prev, "case")) return false;
        if (!has_before) return true;
        if (before->first == Token::SPECIAL)
          return before->second != ")" && before->second != "]" && before->second != "}";
        return before->first == Token::KEYWORD &&
               std::ranges::any_of(kOperandExpectingKeywords,
                                   [&](auto kw) { return utils::IEquals(before->second, kw); }) &&
               !(utils::IEquals(prev, "when") && utils::IEquals(before->second, "case"));
      };
      for (;
           jt != tokens.end() && (jt->second != "," || num_open_braces || num_open_parantheses || num_open_brackets) &&
           jt->second != ";" && !is_stop_keyword();
           ++jt) {
        if (jt->second == "(") {
          ++num_open_parantheses;
        } else if (jt->second == ")") {
          --num_open_parantheses;
        } else if (jt->second == "[") {
          ++num_open_braces;
        } else if (jt->second == "]") {
          --num_open_braces;
        } else if (jt->second == "{") {
          ++num_open_brackets;
        } else if (jt->second == "}") {
          --num_open_brackets;
        }
        // A closing bracket without its opening one ends the subquery body this RETURN is in, and so the item.
        if (num_open_braces < 0 || num_open_parantheses < 0 || num_open_brackets < 0) break;
        has_as |= utils::IEquals(jt->second, "as");
        if (jt->first != Token::SPACE) {
          last_non_space = jt;
        }
      }
      if (!has_as) {
        // Named expression is not aliased. Save string disregarding leading and
        // trailing whitespaces.
        std::string s;
        auto begin_token = it - tokens.begin() + original_tokens.begin();
        auto end_token = last_non_space - tokens.begin() + original_tokens.begin() + 1;
        for (auto kt = begin_token; kt != end_token; ++kt) {
          s += kt->second;
        }
        named_exprs_[position_mapping[it - tokens.begin()]] = s;
      }
      if (jt != tokens.end() && jt->second == ",") {
        // There are more named expressions.
        it = jt + 1;
      } else {
        // We're done with this return statement
        break;
      }
    }
  }
}

std::string GetFirstUtf8Symbol(const char *_s) {
  // According to
  // https://stackoverflow.com/questions/16260033/reinterpret-cast-between-char-and-stduint8-t-safe
  // this checks if casting from const char * to uint8_t is undefined behaviour.
  static_assert(std::is_same_v<std::uint8_t, unsigned char>,
                "This library requires std::uint8_t to be implemented as "
                "unsigned char.");
  const uint8_t *s = reinterpret_cast<const uint8_t *>(_s);
  if ((*s >> 7) == 0x00) return std::string(_s, _s + 1);
  if ((*s >> 5) == 0x06) {
    const auto *s1 = s + 1;
    if ((*s1 >> 6) != 0x02) throw LexingException("Invalid character.");
    return std::string(_s, _s + 2);
  }
  if ((*s >> 4) == 0x0e) {
    const auto *s1 = s + 1;
    if ((*s1 >> 6) != 0x02) throw LexingException("Invalid character.");
    const auto *s2 = s + 2;
    if ((*s2 >> 6) != 0x02) throw LexingException("Invalid character.");
    return std::string(_s, _s + 3);
  }
  if ((*s >> 3) == 0x1e) {
    const auto *s1 = s + 1;
    if ((*s1 >> 6) != 0x02) throw LexingException("Invalid character.");
    const auto *s2 = s + 2;
    if ((*s2 >> 6) != 0x02) throw LexingException("Invalid character.");
    const auto *s3 = s + 3;
    if ((*s3 >> 6) != 0x02) throw LexingException("Invalid character.");
    return std::string(_s, _s + 4);
  }
  throw LexingException("Invalid character.");
}

// Return codepoint of first utf8 symbol and its encoded length.
std::pair<int, int> GetFirstUtf8SymbolCodepoint(const char *_s) {
  static_assert(std::is_same_v<std::uint8_t, unsigned char>,
                "This library requires std::uint8_t to be implemented as "
                "unsigned char.");
  const uint8_t *s = reinterpret_cast<const uint8_t *>(_s);
  if ((*s >> 7) == 0x00) return {*s & 0x7f, 1};
  if ((*s >> 5) == 0x06) {
    const auto *s1 = s + 1;
    if ((*s1 >> 6) != 0x02) throw LexingException("Invalid character.");
    return {((*s & 0x1f) << 6) | (*s1 & 0x3f), 2};
  }
  if ((*s >> 4) == 0x0e) {
    const auto *s1 = s + 1;
    if ((*s1 >> 6) != 0x02) throw LexingException("Invalid character.");
    const auto *s2 = s + 2;
    if ((*s2 >> 6) != 0x02) throw LexingException("Invalid character.");
    return {((*s & 0x0f) << 12) | ((*s1 & 0x3f) << 6) | (*s2 & 0x3f), 3};
  }
  if ((*s >> 3) == 0x1e) {
    const auto *s1 = s + 1;
    if ((*s1 >> 6) != 0x02) throw LexingException("Invalid character.");
    const auto *s2 = s + 2;
    if ((*s2 >> 6) != 0x02) throw LexingException("Invalid character.");
    const auto *s3 = s + 3;
    if ((*s3 >> 6) != 0x02) throw LexingException("Invalid character.");
    return {((*s & 0x07) << 18) | ((*s1 & 0x3f) << 12) | ((*s2 & 0x3f) << 6) | (*s3 & 0x3f), 4};
  }
  throw LexingException("Invalid character.");
}

// From here until end of file there are functions that calculate matches for
// every possible token. Functions are more or less compatible with Cypher.g4
// grammar. Unfortunately, they contain a lof of special cases and shouldn't
// be changed without good reasons.
//
// Here be dragons, do not touch!
//           ____ __
//          { --.\  |          .)%%%)%%
//           '-._\\ | (\___   %)%%(%%(%%%
//               `\\|{/ ^ _)-%(%%%%)%%;%%%
//           .'^^^^^^^  /`    %%)%%%%)%%%'
//          //\   ) ,  /       '%%%%(%%'
//    ,  _.'/  `\<-- \<
//     `^^^`     ^^   ^^
int StrippedQuery::MatchKeyword(int start) const { return kKeywords.Match<tolower>(original_.c_str() + start); }

int StrippedQuery::MatchSpecial(int start) const { return kSpecialTokens.Match(original_.c_str() + start); }

int StrippedQuery::MatchString(int start) const {
  if (original_[start] != '"' && original_[start] != '\'') return 0;
  char start_char = original_[start];
  for (const auto *p = original_.data() + start + 1; *p; ++p) {
    if (*p == start_char) return p - (original_.data() + start) + 1;
    if (*p == '\\') {
      ++p;
      if (*p == '\\' || *p == '\'' || *p == '"' || *p == 'B' || *p == 'b' || *p == 'F' || *p == 'f' || *p == 'N' ||
          *p == 'n' || *p == 'R' || *p == 'r' || *p == 'T' || *p == 't') {
        // Allowed escaped characters.
        continue;
      } else if (*p == 'U' || *p == 'u') {
        int cnt = 0;
        const auto *r = p + 1;
        while (isxdigit(*r) && cnt < 8) {
          ++cnt;
          ++r;
        }
        if (!*r) return 0;
        if (cnt < 4) return 0;
        if (cnt >= 4 && cnt < 8) {
          p += 4;
        }
        if (cnt >= 8) {
          p += 8;
        }
      } else {
        return 0;
      }
    }
  }
  return 0;
}

int StrippedQuery::MatchDecimalInt(int start) const {
  if (original_[start] == '0') return 1;
  int i = start;
  while (i < static_cast<int>(original_.size()) && isdigit(original_[i])) {
    ++i;
  }
  return i - start;
}

int StrippedQuery::MatchOctalInt(int start) const {
  if (original_[start] != '0') return 0;
  int i = start + 1;
  while (i < static_cast<int>(original_.size()) && '0' <= original_[i] && original_[i] <= '7') {
    ++i;
  }
  if (i == start + 1) return 0;
  return i - start;
}

int StrippedQuery::MatchHexadecimalInt(int start) const {
  if (original_[start] != '0') return 0;
  if (start + 1 >= static_cast<int>(original_.size())) return 0;
  if (original_[start + 1] != 'x') return 0;
  int i = start + 2;
  while (i < static_cast<int>(original_.size()) && isxdigit(original_[i])) {
    ++i;
  }
  if (i == start + 2) return 0;
  return i - start;
}

int StrippedQuery::MatchReal(int start) const {
  enum class State { START, BEFORE_DOT, DOT, AFTER_DOT, E, E_MINUS, AFTER_E };
  State state = State::START;
  auto i = start;
  // A real literal needs a fractional part or an exponent, so tracking where
  // the last complete one ended keeps a bare run of digits out of the real
  // parser. Longest match would otherwise hand it over: the decimal-integer
  // matcher stops at a leading zero, making `09` longer as a real than as an
  // integer. It also drops a partial trailing exponent, as in `1.5e`.
  auto end_of_real = start;
  while (i < static_cast<int>(original_.size())) {
    if (original_[i] == '.') {
      if (state != State::BEFORE_DOT && state != State::START) break;
      state = State::DOT;
    } else if ('0' <= original_[i] && original_[i] <= '9') {
      if (state == State::START) {
        state = State::BEFORE_DOT;
      } else if (state == State::DOT) {
        state = State::AFTER_DOT;
      } else if (state == State::E || state == State::E_MINUS) {
        state = State::AFTER_E;
      }
    } else if (original_[i] == 'e' || original_[i] == 'E') {
      if (state != State::BEFORE_DOT && state != State::AFTER_DOT) break;
      state = State::E;
    } else if (original_[i] == '-') {
      if (state != State::E) break;
      state = State::E_MINUS;
    } else {
      break;
    }
    ++i;
    if (state == State::AFTER_DOT || state == State::AFTER_E) end_of_real = i;
  }
  return end_of_real - start;
}

int StrippedQuery::MatchParameter(int start) const {
  int len = original_.size();
  if (start + 1 == len) return 0;
  if (original_[start] != '$') return 0;
  // ANTLR skips whitespace between '$' and the parameter name/number,
  // so the stripper must do the same to stay in sync.
  int const ws = MatchWhitespaceAndComments(start + 1);
  int const after_ws = start + 1 + ws;
  if (after_ws >= len) return 0;
  int max_len = 0;
  max_len = std::max(max_len, MatchUnescapedName(after_ws));
  max_len = std::max(max_len, MatchEscapedName(after_ws));
  max_len = std::max(max_len, MatchKeyword(after_ws));
  max_len = std::max(max_len, MatchDecimalInt(after_ws));
  if (max_len == 0) return 0;
  // `$all(` and `$any(` open a dynamic label, not a parameter. No valid query puts `(` straight after a
  // parameter, so neither name is lost where it is a parameter.
  if (auto const name = std::string_view{original_}.substr(after_ws, max_len);
      utils::IEquals(name, "all") || utils::IEquals(name, "any")) {
    int const next = after_ws + max_len + MatchWhitespaceAndComments(after_ws + max_len);
    if (next < len && original_[next] == '(') return 0;
  }
  return 1 + ws + max_len;
}

int StrippedQuery::MatchEscapedName(int start) const {
  int len = original_.size();
  int i = start;
  while (i < len) {
    if (original_[i] != '`') break;
    int j = i + 1;
    while (j < len && original_[j] != '`') {
      ++j;
    }
    if (j == len) break;
    i = j + 1;
  }
  return i - start;
}

int StrippedQuery::MatchUnescapedName(int start) const {
  auto i = start;
  auto got = GetFirstUtf8SymbolCodepoint(original_.data() + i);
  if (!kUnescapedNameAllowedStarts.Contains(static_cast<std::size_t>(got.first))) {
    return 0;
  }
  i += got.second;
  while (i < static_cast<int>(original_.size())) {
    got = GetFirstUtf8SymbolCodepoint(original_.data() + i);
    if (!kUnescapedNameAllowedParts.Contains(static_cast<std::size_t>(got.first))) {
      break;
    }
    i += got.second;
  }
  return i - start;
}

int StrippedQuery::MatchWhitespaceAndComments(int start) const {
  enum class State { OUT, IN_LINE_COMMENT, IN_BLOCK_COMMENT };
  State state = State::OUT;
  int i = start;
  int len = original_.size();
  // We need to remember at which position comment started because if we fail
  // to match comment finish we have a match until comment start position.
  int comment_position = -1;
  while (i < len) {
    if (state == State::OUT) {
      auto got = GetFirstUtf8SymbolCodepoint(original_.data() + i);
      if (kSpaceParts.Contains(static_cast<std::size_t>(got.first))) {
        i += got.second;
      } else if (i + 1 < len && original_[i] == '/' && original_[i + 1] == '*') {
        comment_position = i;
        state = State::IN_BLOCK_COMMENT;
        i += 2;
      } else if (i + 1 < len && original_[i] == '/' && original_[i + 1] == '/') {
        comment_position = i;
        if (i + 2 < len) {
          // Special case for an empty line comment starting right at the end of
          // the query.
          state = State::IN_LINE_COMMENT;
        }
        i += 2;
      } else {
        break;
      }
    } else if (state == State::IN_LINE_COMMENT) {
      if (original_[i] == '\n') {
        state = State::OUT;
        ++i;
      } else if (i + 1 < len && original_[i] == '\r' && original_[i + 1] == '\n') {
        state = State::OUT;
        i += 2;
      } else if (original_[i] == '\r') {
        break;
      } else if (i + 1 == len) {
        state = State::OUT;
        ++i;
      } else {
        ++i;
      }
    } else if (state == State::IN_BLOCK_COMMENT) {
      if (i + 1 < len && original_[i] == '*' && original_[i + 1] == '/') {
        i += 2;
        state = State::OUT;
      } else {
        ++i;
      }
    }
  }
  if (state != State::OUT) return comment_position - start;
  return i - start;
}

}  // namespace memgraph::query::frontend
