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

// What one row costs on each kind of scan, so the planner's per-row multipliers can be set against each other
// rather than guessed. Every arm walks the same population over the same graph and touches the element it
// yields, so the figures differ only by the index the scan reads and the work a yield takes.
//
// A multiplier is this arm's nanoseconds per row divided by the unindexed vertex scan's, which the planner
// prices at one.

#include <benchmark/benchmark.h>

#include "storage/v2/indices/property_path.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/property_value.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "utils/logging.hpp"

namespace {

using memgraph::storage::Config;
using memgraph::storage::EdgeTypeId;
using memgraph::storage::InMemoryStorage;
using memgraph::storage::LabelId;
using memgraph::storage::PropertyId;
using memgraph::storage::PropertyPath;
using memgraph::storage::PropertyValue;
using memgraph::storage::PropertyValueRange;
using memgraph::storage::View;

constexpr int64_t kRows = 200'000;

struct Graph {
  std::unique_ptr<InMemoryStorage> storage;
  LabelId label;
  EdgeTypeId edge_type;
  PropertyId prop;
  PropertyId edge_prop;
};

/// Every vertex carries the label and the property, and every vertex is the source of one edge carrying the
/// edge property, so each scan below yields the same number of rows and they differ only in how they reach them.
Graph const &TheGraph() {
  static Graph graph = [] {
    auto made = Graph{.storage = std::make_unique<InMemoryStorage>(Config{})};
    {
      auto acc = made.storage->Access(memgraph::storage::WRITE);
      made.label = acc->NameToLabel("L");
      made.edge_type = acc->NameToEdgeType("T");
      made.prop = acc->NameToProperty("p");
      made.edge_prop = acc->NameToProperty("q");

      std::vector<memgraph::storage::VertexAccessor> made_vertices;
      made_vertices.reserve(kRows);
      for (int64_t at = 0; at != kRows; ++at) {
        auto vertex = acc->CreateVertex();
        MG_ASSERT(vertex.AddLabel(made.label).has_value());
        MG_ASSERT(vertex.SetProperty(made.prop, PropertyValue(at)).has_value());
        made_vertices.push_back(vertex);
      }
      for (int64_t at = 0; at != kRows; ++at) {
        auto &from = made_vertices[at];
        auto &to = made_vertices[(at + 1) % kRows];
        auto edge = acc->CreateEdge(&from, &to, made.edge_type);
        MG_ASSERT(edge.has_value());
        MG_ASSERT(edge->SetProperty(made.edge_prop, PropertyValue(at)).has_value());
      }
      MG_ASSERT(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    }
    for (auto const &create : std::initializer_list<std::function<void(memgraph::storage::Storage::Accessor &)>>{
             [&](auto &acc) { MG_ASSERT(acc.CreateIndex(made.label).has_value()); },
             [&](auto &acc) {
               MG_ASSERT(acc.CreateIndex(made.label, std::vector{PropertyPath{made.prop}}).has_value());
             },
             [&](auto &acc) { MG_ASSERT(acc.CreateGlobalVertexIndex(made.prop).has_value()); },
             [&](auto &acc) { MG_ASSERT(acc.CreateIndex(made.edge_type).has_value()); },
             [&](auto &acc) { MG_ASSERT(acc.CreateIndex(made.edge_type, made.edge_prop).has_value()); },
             [&](auto &acc) { MG_ASSERT(acc.CreateGlobalEdgeIndex(made.edge_prop).has_value()); }}) {
      auto acc = made.storage->ReadOnlyAccess();
      create(*acc);
      MG_ASSERT(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value());
    }
    return made;
  }();
  return graph;
}

/// Walks @p make's iterable to exhaustion once per iteration, reading a property off each element so a yield
/// costs what it costs in a plan: the visibility check and the read, not just the step.
template <typename TMake>
void Walk(benchmark::State &state, TMake const &make, PropertyId read) {
  auto const &graph = TheGraph();
  auto acc = graph.storage->Access(memgraph::storage::READ);

  int64_t rows = 0;
  for (auto _ : state) {
    rows = 0;
    for (auto element : make(*acc)) {
      auto value = element.GetProperty(read, View::OLD);
      benchmark::DoNotOptimize(value);
      ++rows;
    }
  }
  MG_ASSERT(rows == kRows, "an arm yielded {} rows rather than {}", rows, kRows);
  state.counters["rows"] = static_cast<double>(rows);
  state.counters["ns_per_row"] = benchmark::Counter(
      static_cast<double>(rows), benchmark::Counter::kIsIterationInvariantRate | benchmark::Counter::kInvert);
}

// NOLINTBEGIN(google-runtime-references)

void ScanAll(benchmark::State &state) {
  Walk(state, [](auto &acc) { return acc.Vertices(View::OLD); }, TheGraph().prop);
}

void ScanAllByLabel(benchmark::State &state) {
  auto const label = TheGraph().label;
  Walk(state, [label](auto &acc) { return acc.Vertices(label, View::OLD); }, TheGraph().prop);
}

void ScanAllByLabelProperties(benchmark::State &state) {
  auto const label = TheGraph().label;
  std::vector const paths{PropertyPath{TheGraph().prop}};
  std::vector const ranges{PropertyValueRange::IsNotNull()};
  Walk(state, [&](auto &acc) { return acc.Vertices(label, paths, ranges, View::OLD); }, TheGraph().prop);
}

void ScanAllByVertexProperty(benchmark::State &state) {
  auto const prop = TheGraph().prop;
  Walk(state, [prop](auto &acc) { return acc.Vertices(prop, View::OLD); }, prop);
}

void ScanAllByEdgeType(benchmark::State &state) {
  auto const edge_type = TheGraph().edge_type;
  Walk(state, [edge_type](auto &acc) { return acc.Edges(edge_type, View::OLD); }, TheGraph().edge_prop);
}

void ScanAllByEdgeTypeProperty(benchmark::State &state) {
  auto const edge_type = TheGraph().edge_type;
  auto const edge_prop = TheGraph().edge_prop;
  Walk(state, [edge_type, edge_prop](auto &acc) { return acc.Edges(edge_type, edge_prop, View::OLD); }, edge_prop);
}

void ScanAllByEdgeProperty(benchmark::State &state) {
  auto const edge_prop = TheGraph().edge_prop;
  Walk(state, [edge_prop](auto &acc) { return acc.Edges(edge_prop, View::OLD); }, edge_prop);
}

// NOLINTEND(google-runtime-references)

BENCHMARK(ScanAll)->Unit(benchmark::kMillisecond);
BENCHMARK(ScanAllByLabel)->Unit(benchmark::kMillisecond);
BENCHMARK(ScanAllByLabelProperties)->Unit(benchmark::kMillisecond);
BENCHMARK(ScanAllByVertexProperty)->Unit(benchmark::kMillisecond);
BENCHMARK(ScanAllByEdgeType)->Unit(benchmark::kMillisecond);
BENCHMARK(ScanAllByEdgeTypeProperty)->Unit(benchmark::kMillisecond);
BENCHMARK(ScanAllByEdgeProperty)->Unit(benchmark::kMillisecond);

}  // namespace

BENCHMARK_MAIN();
