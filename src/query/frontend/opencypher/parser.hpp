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

#pragma once

#include <cstdio>          // Ensure EOF macro is defined
#pragma push_macro("EOF")  // hide EOF for antlr headers
#include "antlr4-runtime/antlr4-runtime.h"
#include "query/exceptions.hpp"
#include "query/frontend/opencypher/generated/MemgraphCypher.h"
#include "query/frontend/opencypher/generated/MemgraphCypherLexer.h"
#pragma pop_macro("EOF")  // bring EOF back

#include <algorithm>
#include <cstddef>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace memgraph::query::frontend::opencypher {

/// The deepest parse tree the visitor that builds the AST can walk. That visitor recurses through
/// the whole expression precedence chain per level of nesting written, so one nested parenthesis
/// costs a double-figure number of tree levels and a matching number of stack frames, whose size
/// depends on the build. This sits well below the depth that exhausts the stack on any build, and
/// far above what a written query reaches. Note it counts tree levels rather than nesting a reader
/// would count, and that a long chain of OR terms, the shape generated queries get long in, is one
/// level holding many children rather than many levels.
constexpr std::size_t kMaxNestingDepth = 10000;

/// Deepest bracket nesting a query's text may reach. The parser descends recursively as it opens
/// each bracket, so this has to be answered from the text: once the parser is running, the stack is
/// already going. Set well below the nesting the parser survives, and far above a written query.
constexpr std::size_t kMaxBracketNesting = 1000;

/// Deepest nesting of `(`, `[` and `{` in the query text. Brackets inside a quoted string do not
/// count; anything else, a comment included, does, since over-counting can only refuse a query that
/// is already absurd, while under-counting would let one through to crash the parser.
inline std::size_t BracketNestingDepth(std::string_view query) {
  std::size_t depth = 0;
  std::size_t deepest = 0;
  char quote = '\0';
  for (std::size_t i = 0; i < query.size(); ++i) {
    auto const c = query[i];
    if (quote != '\0') {
      if (c == '\\') {
        ++i;  // Whatever follows is escaped, including a closing quote.
      } else if (c == quote) {
        quote = '\0';
      }
      continue;
    }
    switch (c) {
      case '\'':
      case '"':
        quote = c;
        break;
      case '(':
      case '[':
      case '{':
        ++depth;
        deepest = std::max(deepest, depth);
        break;
      case ')':
      case ']':
      case '}':
        if (depth > 0) --depth;
        break;
      default:
        break;
    }
  }
  return deepest;
}

/// Length of the longest path through the tree. Walks with an explicit stack, so measuring a tree
/// cannot exhaust the stack that walking it recursively would.
inline std::size_t ParseTreeDepth(antlr4::tree::ParseTree *root) {
  if (root == nullptr) return 0;
  std::size_t deepest = 0;
  auto pending = std::vector<std::pair<antlr4::tree::ParseTree *, std::size_t>>{{root, 1}};
  while (!pending.empty()) {
    auto const [node, depth] = pending.back();
    pending.pop_back();
    deepest = std::max(deepest, depth);
    for (auto *child : node->children) pending.emplace_back(child, depth + 1);
  }
  return deepest;
}

/**
 * Generates openCypher AST
 * This thing must me a class since parser.cypher() returns pointer and there is
 * no way for us to get ownership over the object.
 */
class Parser {
 public:
  /**
   * @param query incoming query that has to be compiled into query plan
   *        the first step is to generate AST
   */
  explicit Parser(std::string query) : query_(std::move(query)) {
    // Checked before parsing, because the parser descends recursively per bracket and exhausts the
    // stack on its own at a depth the tree check below would never get to see.
    if (auto const nesting = BracketNestingDepth(query_); nesting > kMaxBracketNesting) {
      throw NestingTooDeepException(
          "Query is nested too deeply: brackets nest {} deep, where at most {} are supported.",
          nesting,
          kMaxBracketNesting);
    }
    // Two-stage parsing. SLL prediction ignores the parser context, so an ambiguity is resolved without the
    // full-context simulation LL runs for it. The grammar has no semantic predicates or actions, so SLL either
    // returns the tree LL would or fails. Only a failure is parsed again with LL, which also words the syntax error.
    parser_.removeErrorListeners();
    parser_.addErrorListener(&full_context_counter_);
    tree_ = ParseSLL();
    if (!tree_) tree_ = ParseLL();
    // Refused here rather than while the AST is built, because that walk is the one that runs out
    // of stack, and a stack it has already exhausted leaves nothing to report the failure with.
    if (auto const depth = ParseTreeDepth(tree_); depth > kMaxNestingDepth) {
      throw NestingTooDeepException(
          "Query is nested too deeply: {} levels, where at most {} are supported.", depth, kMaxNestingDepth);
    }
  }

  auto tree() { return tree_; }

  /// How many decisions needed full-context prediction. Only the LL pass makes one; zero means SLL parsed alone.
  size_t FullContextPredictions() const { return full_context_counter_.count_; }

 private:
  /// Returns nullptr when SLL cannot parse the query.
  antlr4::tree::ParseTree *ParseSLL() {
    parser_.getInterpreter<antlr4::atn::ParserATNSimulator>()->setPredictionMode(antlr4::atn::PredictionMode::SLL);
    parser_.setErrorHandler(std::make_shared<antlr4::BailErrorStrategy>());
    try {
      return parser_.cypher();
    } catch (const antlr4::ParseCancellationException &) {
      return nullptr;
    }
  }

  antlr4::tree::ParseTree *ParseLL() {
    parser_.reset();
    parser_.getInterpreter<antlr4::atn::ParserATNSimulator>()->setPredictionMode(antlr4::atn::PredictionMode::LL);
    parser_.setErrorHandler(std::make_shared<antlr4::DefaultErrorStrategy>());
    parser_.addErrorListener(&error_listener_);
    auto *tree = parser_.cypher();
    if (parser_.getNumberOfSyntaxErrors()) {
      throw query::SyntaxException(error_listener_.error_);
    }
    return tree;
  }

  class FirstMessageErrorListener : public antlr4::BaseErrorListener {
   public:
    explicit FirstMessageErrorListener(const std::string &query) : query_(query) {}

    void syntaxError(antlr4::Recognizer * /* unused */, antlr4::Token *token, size_t line, size_t position,
                     const std::string &message, std::exception_ptr exception) override {
      if (error_.empty()) {
        try {
          if (exception) std::rethrow_exception(exception);
        } catch (const antlr4::NoViableAltException &ex) {
          error_ = "Error on line " + std::to_string(line) + " position " + std::to_string(position + 1) +
                   " with the " + token->getText() + " token. The underlying parsing error is " + message + "." +
                   " Take a look at clauses around and try to fix the query.";
          return;
        } catch (...) {
          // Handled below
          (void)0;
        }
        error_ = "Error on line " + std::to_string(line) + " position " + std::to_string(position + 1) +
                 ". The underlying parsing error is " + message;
      }
    }

   private:
    friend class Parser;

    std::string error_{};
    std::string_view query_;
  };

  class FullContextCounter : public antlr4::BaseErrorListener {
   public:
    void reportAttemptingFullContext(antlr4::Parser * /* unused */, const antlr4::dfa::DFA & /* unused */,
                                     size_t /* unused */, size_t /* unused */, const antlrcpp::BitSet & /* unused */,
                                     antlr4::atn::ATNConfigSet * /* unused */) override {
      ++count_;
    }

    size_t count_{0};
  };

  std::string query_;
  FirstMessageErrorListener error_listener_{query_};
  FullContextCounter full_context_counter_;
  antlr4::ANTLRInputStream input_{query_};
  antlropencypher::MemgraphCypherLexer lexer_{&input_};
  antlr4::CommonTokenStream tokens_{&lexer_};

  // generate ast
  antlropencypher::MemgraphCypher parser_{&tokens_};
  antlr4::tree::ParseTree *tree_ = nullptr;
};
}  // namespace memgraph::query::frontend::opencypher
