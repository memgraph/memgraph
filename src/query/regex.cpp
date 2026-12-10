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

#include "query/regex.hpp"

#include <array>
#include <memory>

#define PCRE2_CODE_UNIT_WIDTH 8
#include <pcre2.h>

#include "query/exceptions.hpp"

namespace memgraph::query {

namespace {

// UTF matches code points, as Neo4j does. The ALT_BSUX and ALLOW_EMPTY_CLASS options keep
// ECMAScript's `\uHHHH`, `[]` and `[^]` working. A match covers the whole subject.
constexpr uint32_t kOptions =
    PCRE2_UTF | PCRE2_MATCH_INVALID_UTF | PCRE2_ALT_BSUX | PCRE2_ALLOW_EMPTY_CLASS | PCRE2_ANCHORED | PCRE2_ENDANCHORED;

// `.` excludes `\r` as well as `\n`, as ECMAScript's does, and `(?m)` anchors treat `\r` and `\r\n`
// as line ends, as Java's do. Compiling only reads the context, so threads share it.
pcre2_compile_context *CompileContext() {
  static auto const context = [] {
    auto context = std::unique_ptr<pcre2_compile_context, decltype(&pcre2_compile_context_free)>{
        pcre2_compile_context_create(nullptr), pcre2_compile_context_free};
    pcre2_set_newline(context.get(), PCRE2_NEWLINE_ANYCRLF);
    return context;
  }();
  return context.get();
}

}  // namespace

Regex::Regex(std::string_view pattern, Reuse reuse) {
  int error_code = 0;
  PCRE2_SIZE error_offset = 0;
  auto *code = pcre2_compile(reinterpret_cast<PCRE2_SPTR>(pattern.data()),
                             pattern.size(),
                             kOptions,
                             &error_code,
                             &error_offset,
                             CompileContext());
  if (!code) {
    std::array<PCRE2_UCHAR, 256> message{};
    pcre2_get_error_message(error_code, message.data(), message.size());
    throw QueryRuntimeException(
        "Regex error in '{}' at offset {}: {}", pattern, error_offset, reinterpret_cast<char const *>(message.data()));
  }
  code_ = std::shared_ptr<pcre2_code const>(code, pcre2_code_free);
  if (reuse == Reuse::kMany) pcre2_jit_compile(code, PCRE2_JIT_COMPLETE);
}

std::optional<bool> Regex::Matches(std::string_view subject) const {
  auto const match_data = std::unique_ptr<pcre2_match_data, decltype(&pcre2_match_data_free)>{
      pcre2_match_data_create(1, nullptr), pcre2_match_data_free};
  auto const match = [&](uint32_t options) {
    return pcre2_match(code_.get(),
                       reinterpret_cast<PCRE2_SPTR>(subject.data()),
                       subject.size(),
                       0,
                       options,
                       match_data.get(),
                       nullptr);
  };
  auto rc = match(0);
  // The interpreter keeps its backtracking state on the heap, so it goes past the JIT's stack.
  if (rc == PCRE2_ERROR_JIT_STACKLIMIT) rc = match(PCRE2_NO_JIT);
  if (rc == PCRE2_ERROR_NOMATCH) return false;
  if (rc < 0) return std::nullopt;
  // The interpreter does not hold PCRE2_ANCHORED and PCRE2_ENDANCHORED across an invalid UTF-8
  // sequence, so a match counts only when it spans the whole subject.
  auto const *ovector = pcre2_get_ovector_pointer(match_data.get());
  return ovector[0] == 0 && ovector[1] == subject.size();
}

}  // namespace memgraph::query
