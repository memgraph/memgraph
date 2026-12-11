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

// `subject =~ pattern` evaluated through `ExpressionEvaluator`, with the compiled pattern cached
// (a literal pattern) or compiled on every row (a pattern the planner cannot cache).

#include <array>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

#include <benchmark/benchmark.h>

#include "query/context.hpp"
#include "query/db_accessor.hpp"
#include "query/frame_change.hpp"
#include "query/frontend/ast/ast.hpp"
#include "query/interpret/eval.hpp"
#include "query/interpret/frame.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/storage.hpp"
#include "utils/frame_change_id.hpp"
#include "utils/memory.hpp"

namespace {

struct Case {
  std::string_view name;
  std::string_view pattern;
  std::string_view subject;
};

constexpr std::array kCases{
    Case{"literal", ".*disk full.*", "2026-12-08T10:15:42Z host-17 kernel: write failed, disk full on /var/lib"},
    Case{"prefix", "user_[0-9]+", "user_1234567890"},
    Case{"alternation", "(GET|POST|PUT|DELETE) /api/.*", "DELETE /api/v1/items/42?force=true"},
    Case{"case_insensitive", "[Ee][Rr][Rr][Oo][Rr]: .*", "ErRoR: connection reset by peer"},
};

void RunRegexMatch(benchmark::State &state, std::string const &pattern, std::string const &subject, bool cached) {
  namespace query = memgraph::query;
  query::AstStorage ast;
  auto *match = ast.Create<query::RegexMatch>(
      ast.Create<query::PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue(subject)),
      ast.Create<query::PrimitiveLiteral>(memgraph::storage::ExternalPropertyValue(pattern)));

  query::SymbolTable const symbol_table;
  query::Frame frame(symbol_table.max_position());
  std::unique_ptr<memgraph::storage::Storage> db(new memgraph::storage::InMemoryStorage());
  auto storage_dba = db->Access(memgraph::storage::WRITE);
  query::DbAccessor dba(storage_dba.get());
  query::ExecutionContext ctx;
  ctx.db_accessor = &dba;
  ctx.symbol_table = symbol_table;

  query::FrameChangeCollector collector{memgraph::utils::NewDeleteResource()};
  if (cached) collector.AddRegexKey(memgraph::utils::GetFrameChangeId(*match));
  query::ExpressionEvaluator evaluator(&frame, ctx, memgraph::storage::View::NEW, cached ? &collector : nullptr);

  if (!match->Accept(evaluator).ValueBool()) {
    state.SkipWithError("pattern does not match its subject");
    return;
  }
  for (auto _ : state) {
    benchmark::DoNotOptimize(match->Accept(evaluator));
  }
  state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(subject.size()));
}

// NOLINTNEXTLINE(google-runtime-references)
void RegexMatchCase(benchmark::State &state, bool cached) {
  auto const &c = kCases[state.range(0)];
  state.SetLabel(std::string{c.name});
  RunRegexMatch(state, std::string{c.pattern}, std::string{c.subject}, cached);
}

// NOLINTNEXTLINE(google-runtime-references)
void RegexMatchLongSubject(benchmark::State &state) {
  auto subject = std::string(state.range(0), 'a');
  subject += "needle";
  RunRegexMatch(state, ".*needle", subject, true);
}

BENCHMARK_CAPTURE(RegexMatchCase, cached, true)->DenseRange(0, kCases.size() - 1);
BENCHMARK_CAPTURE(RegexMatchCase, compiled_per_row, false)->DenseRange(0, kCases.size() - 1);
BENCHMARK(RegexMatchLongSubject)->RangeMultiplier(4)->Range(1U << 10U, 1U << 17U);

}  // namespace

BENCHMARK_MAIN();
