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

#include <memory>
#include <string>
#include <string_view>

struct pcre2_real_code_8;

namespace memgraph::query {

/// The pattern of a Cypher `=~`. Immutable once built, so copies share it across threads.
class Regex {
 public:
  /// How many subjects the pattern will be matched against. Compiling to machine code pays off only
  /// for a pattern that is reused.
  enum class Reuse : bool { kOnce, kMany };

  /// Throws `QueryRuntimeException` when the pattern does not compile.
  Regex(std::string_view pattern, Reuse reuse);

  /// Whether the pattern matches the whole subject. Throws `QueryRuntimeException` naming the
  /// pattern and the reason when matching gives up, such as at the match limit.
  bool Matches(std::string_view subject) const;

 private:
  struct Legacy;

  std::string pattern_;
  std::shared_ptr<pcre2_real_code_8 const> code_;
  std::shared_ptr<Legacy const> legacy_;
};

}  // namespace memgraph::query
