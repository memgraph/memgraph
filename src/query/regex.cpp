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
#include <regex>
#include <string>

#define PCRE2_CODE_UNIT_WIDTH 8
#include <pcre2.h>

#include "flags/general.hpp"
#include "query/exceptions.hpp"

namespace memgraph::query {

namespace {

// UTF matches code points, as Neo4j does. ALLOW_EMPTY_CLASS keeps ECMAScript's `[]` and `[^]`
// working. A match covers the whole subject.
constexpr uint32_t kOptions = PCRE2_UTF | PCRE2_ALLOW_EMPTY_CLASS | PCRE2_ANCHORED | PCRE2_ENDANCHORED;

// `.` excludes `\r` as well as `\n`, as ECMAScript's does, and `(?m)` anchors treat `\r` and `\r\n`
// as line ends, as Java's do. Compiling only reads the context, so threads share it.
// The interpreter's backtracking frames stay with the match data and grow to fit the largest match.
constexpr PCRE2_SIZE kMaxHeapFrames = 1U << 20U;

pcre2_compile_context *CompileContext() {
  static auto const context = [] {
    auto context = std::unique_ptr<pcre2_compile_context, decltype(&pcre2_compile_context_free)>{
        pcre2_compile_context_create(nullptr), pcre2_compile_context_free};
    pcre2_set_newline(context.get(), PCRE2_NEWLINE_ANYCRLF);
    return context;
  }();
  return context.get();
}

std::string ErrorMessage(int error_code) {
  std::array<PCRE2_UCHAR, 256> message{};
  pcre2_get_error_message(error_code, message.data(), message.size());
  return reinterpret_cast<char const *>(message.data());
}

}  // namespace

// The engine of Memgraph 3.15 and earlier, used while `--legacy-regex-engine` is set.
struct Regex::Legacy {
  std::regex regex;
};

Regex::Regex(std::string_view pattern, Reuse reuse) : pattern_{pattern} {
  if (FLAGS_legacy_regex_engine) {
    try {
      legacy_ = std::make_shared<Legacy const>(Legacy{std::regex{std::string{pattern}}});
    } catch (std::regex_error const &e) {
      throw QueryRuntimeException("Regex error in '{}': {}", pattern, e.what());
    }
    return;
  }
  int error_code = 0;
  PCRE2_SIZE error_offset = 0;
  auto *code = pcre2_compile(reinterpret_cast<PCRE2_SPTR>(pattern.data()),
                             pattern.size(),
                             kOptions,
                             &error_code,
                             &error_offset,
                             CompileContext());
  if (!code) {
    throw QueryRuntimeException(
        "Regex error in '{}' at offset {}: {}", pattern, error_offset, ErrorMessage(error_code));
  }
  code_ = std::shared_ptr<pcre2_code const>(code, pcre2_code_free);
  if (reuse == Reuse::kMany) pcre2_jit_compile(code, PCRE2_JIT_COMPLETE);
}

bool Regex::Matches(std::string_view subject) const {
  if (legacy_) {
    try {
      return std::regex_match(subject.begin(), subject.end(), legacy_->regex);
    } catch (std::regex_error const &e) {
      throw QueryRuntimeException("Regex '{}' gave up: {}", pattern_, e.what());
    }
  }
  thread_local auto match_data = std::unique_ptr<pcre2_match_data, decltype(&pcre2_match_data_free)>{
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
  if (pcre2_get_match_data_heapframes_size(match_data.get()) > kMaxHeapFrames) {
    match_data.reset(pcre2_match_data_create(1, nullptr));
  }
  // A subject that is not valid UTF-8 fails with one of the PCRE2_ERROR_UTF8_ERR codes.
  if (rc == PCRE2_ERROR_NOMATCH || (PCRE2_ERROR_UTF8_ERR21 <= rc && rc <= PCRE2_ERROR_UTF8_ERR1)) return false;
  if (rc < 0) throw QueryRuntimeException("Regex '{}' gave up: {}.", pattern_, ErrorMessage(rc));
  return true;
}

}  // namespace memgraph::query
