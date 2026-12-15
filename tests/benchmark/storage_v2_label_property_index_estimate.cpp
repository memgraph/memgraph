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

// What the planner pays for one ranged count. A plan costs a handful of these, and the query waits on
// all of them, so the figure that matters is the time for a single call rather than a throughput.
//
// The sweep covers what the descent reacts to: how many entries the index holds, how much of it the
// range admits, how wide a key is, and the case where the walk gives up.

#include <benchmark/benchmark.h>
#include <spdlog/spdlog.h>

#include "storage/v2/indices/property_path.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/property_value.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "utils/bound.hpp"
#include "utils/logging.hpp"

namespace {

using memgraph::storage::Config;
using memgraph::storage::InMemoryStorage;
using memgraph::storage::LabelId;
using memgraph::storage::PropertyId;
using memgraph::storage::PropertyPath;
using memgraph::storage::PropertyValue;
using memgraph::storage::PropertyValueRange;

struct Indexed {
  std::unique_ptr<InMemoryStorage> storage;
  LabelId label;
  std::vector<PropertyPath> paths;
};

/// @p entries vertices indexed on @p arity properties. The leading property counts up, so a range over
/// it admits a contiguous run; the rest are constant, so widening the key costs comparison work without
/// changing which entries match.
Indexed MakeIndex(int64_t entries, std::size_t arity) {
  auto indexed = Indexed{.storage = std::make_unique<InMemoryStorage>(Config{})};
  std::vector<PropertyId> props;

  {
    auto acc = indexed.storage->Access(memgraph::storage::WRITE);
    indexed.label = acc->NameToLabel("L");
    for (std::size_t at = 0; at != arity; ++at) {
      props.push_back(acc->NameToProperty(std::string{"p"} + std::to_string(at)));
      indexed.paths.push_back(PropertyPath{props.back()});
    }

    for (int64_t at = 0; at != entries; ++at) {
      auto vertex = acc->CreateVertex();
      MG_ASSERT(vertex.AddLabel(indexed.label).has_value());
      MG_ASSERT(vertex.SetProperty(props[0], PropertyValue(at)).has_value());
      for (std::size_t slot = 1; slot != arity; ++slot) {
        MG_ASSERT(vertex.SetProperty(props[slot], PropertyValue(int64_t{1})).has_value());
      }
    }
    MG_ASSERT(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  {
    auto acc = indexed.storage->ReadOnlyAccess();
    MG_ASSERT(acc->CreateIndex(indexed.label, indexed.paths).has_value());
    MG_ASSERT(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
  }
  return indexed;
}

/// The leading slot is bounded to [0, admits); trailing slots stay unbounded.
std::vector<PropertyValueRange> LeadingBelow(int64_t admits, std::size_t arity) {
  std::vector ranges{PropertyValueRange::Bounded(memgraph::utils::MakeBoundInclusive(PropertyValue(int64_t{0})),
                                                 memgraph::utils::MakeBoundExclusive(PropertyValue(admits)))};
  ranges.resize(arity, PropertyValueRange::IsNotNull());
  return ranges;
}

void Measure(benchmark::State &state, Indexed const &indexed, std::span<PropertyValueRange const> ranges) {
  auto acc = indexed.storage->Access(memgraph::storage::READ);

  auto estimate = memgraph::storage::IndexScanEstimate{};
  for (auto _ : state) {
    estimate = acc->EstimateIndexScan(indexed.label, indexed.paths, ranges);
    benchmark::DoNotOptimize(estimate);
  }

  state.counters["rows"] = static_cast<double>(estimate.rows);
  state.counters["entries"] = static_cast<double>(estimate.entries);
}

// How the call scales with the number of entries, over a range that admits all of them.
// NOLINTNEXTLINE(google-runtime-references)
void WholeIndex(benchmark::State &state) {
  auto const entries = state.range(0);
  auto const indexed = MakeIndex(entries, 1);
  auto const ranges = std::array{PropertyValueRange::IsNotNull()};
  Measure(state, indexed, ranges);
}

// A fixed index, sweeping how many entries the range admits. Below the sample threshold the walk
// reaches layer 0 and counts exactly; above it the descent stops early.
// NOLINTNEXTLINE(google-runtime-references)
void RangeWidth(benchmark::State &state) {
  auto const admits = state.range(0);
  auto const indexed = MakeIndex(1 << 20, 1);
  auto const ranges = LeadingBelow(admits, 1);
  Measure(state, indexed, ranges);
}

// A wider key costs more per entry compared, with the same entries admitted.
// NOLINTNEXTLINE(google-runtime-references)
void KeyArity(benchmark::State &state) {
  auto const arity = static_cast<std::size_t>(state.range(0));
  auto const indexed = MakeIndex(1 << 20, arity);
  auto const ranges = LeadingBelow(1 << 20, arity);
  Measure(state, indexed, ranges);
}

BENCHMARK(WholeIndex)->RangeMultiplier(8)->Range(1 << 6, 1 << 24)->Unit(benchmark::kMicrosecond);

BENCHMARK(RangeWidth)->RangeMultiplier(8)->Range(1, 1 << 20)->Unit(benchmark::kMicrosecond);

BENCHMARK(KeyArity)->DenseRange(1, 4)->Unit(benchmark::kMicrosecond);

}  // namespace

int main(int argc, char **argv) {
  spdlog::set_level(spdlog::level::off);
  benchmark::Initialize(&argc, argv);
  benchmark::RunSpecifiedBenchmarks();
  benchmark::Shutdown();
  return 0;
}
