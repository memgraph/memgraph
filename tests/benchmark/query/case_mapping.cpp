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

// Compares toLower with a per-byte ASCII loop, which leaves non-ASCII letters unchanged, on ASCII and non-ASCII
// strings of two lengths.

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <variant>

#include <benchmark/benchmark.h>

#include "query/interpret/awesome_memgraph_functions.hpp"
#include "query/typed_value.hpp"
#include "utils/memory.hpp"
#include "utils/string.hpp"

namespace {

using memgraph::query::TypedValue;

memgraph::utils::MemoryResource *Mem() { return memgraph::utils::NewDeleteResource(); }

std::string Repeat(std::string_view const unit, std::size_t const bytes) {
  std::string out;
  while (out.size() < bytes) out += unit;
  return out;
}

std::string Input(int64_t const kind) {
  switch (kind) {
    case 0:
      return "Sibenik!";
    case 1:
      return Repeat("Lucke Uprave Sibenik ", 1024);
    case 2:
      return "\xC5\xA0ibenik";
    case 3:
      return Repeat("Lu\xC4\x8Dke Uprave \xC5\xA0ibenik ", 1024);
    default:
      return {};
  }
}

void SetCounters(benchmark::State &state, std::string const &input) {
  state.SetLabel(std::to_string(input.size()) + "B");
  state.SetBytesProcessed(static_cast<int64_t>(state.iterations() * input.size()));
}

void BM_ByteLoop(benchmark::State &state) {
  auto const input = Input(state.range(0));
  for (auto _ : state) {
    TypedValue::TString res(Mem());
    memgraph::utils::ToLowerCase(&res, input);
    benchmark::DoNotOptimize(TypedValue(std::move(res), Mem()));
  }
  SetCounters(state, input);
}

void BM_ToLower(benchmark::State &state) {
  auto const input = Input(state.range(0));
  auto const to_lower = std::get<memgraph::query::func_impl>(memgraph::query::NameToFunction("TOLOWER"));
  memgraph::query::FunctionContext const ctx{.db_accessor = nullptr, .memory = Mem()};
  TypedValue const arg(input, Mem());
  for (auto _ : state) {
    benchmark::DoNotOptimize(to_lower(&arg, 1, ctx));
  }
  SetCounters(state, input);
}

}  // namespace

BENCHMARK(BM_ByteLoop)->DenseRange(0, 3);
BENCHMARK(BM_ToLower)->DenseRange(0, 3);

BENCHMARK_MAIN();
