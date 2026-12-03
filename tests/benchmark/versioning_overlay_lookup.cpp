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

// Lookup of an overlay by gid: GidTable<T>::Lookup against the sharded shared_mutex map it replaced (Baseline). Spans
// of one table are empty (no overlay at all), sparse (a few overlays per span: a sorted chunk) or dense (every gid has
// one: a slot array). Warm cycles over a small key set that stays in cache; cold probes random gids over the whole
// table, so each lookup misses the caches.
//   Arg(0)  span shape: 0 empty, 1 sparse, 2 dense
//   Arg(1)  0 warm, 1 cold

#include <benchmark/benchmark.h>

#include <array>
#include <cstdint>
#include <memory>
#include <mutex>
#include <random>
#include <shared_mutex>
#include <vector>

#include <boost/unordered/unordered_flat_map.hpp>

#include "storage/v2/id_types.hpp"
#include "utils/db_aware_allocator.hpp"
#include "versioning/gid_table.hpp"

namespace {

namespace ms = memgraph::storage;
namespace mv = memgraph::versioning;

enum Shape : int64_t { kEmpty = 0, kSparse = 1, kDense = 2 };

constexpr uint64_t kSpans = 256;
constexpr uint64_t kFloor = kSpans * mv::GidTable<int>::kSpanGids;
constexpr uint64_t kSparsePerSpan = 64;
constexpr size_t kWarmKeys = 256;
constexpr size_t kColdKeys = size_t{1} << 20;  // power of two: the key index wraps by mask

struct Payload {
  uint64_t gid;
};

ms::Gid G(uint64_t gid) { return ms::Gid::FromUint(gid); }

// The gids present in a table of `shape`, ascending.
std::vector<uint64_t> PresentGids(Shape shape) {
  std::vector<uint64_t> gids;
  if (shape == kEmpty) return gids;
  const uint64_t stride = shape == kDense ? 1 : mv::GidTable<Payload>::kSpanGids / kSparsePerSpan;
  for (uint64_t gid = 0; gid < kFloor; gid += stride) gids.push_back(gid);
  return gids;
}

// The gids to probe: for a populated shape only present ones, for empty any. Warm keeps a few; cold spreads over all.
std::vector<uint64_t> ProbeKeys(Shape shape, bool cold) {
  const auto present = PresentGids(shape);
  std::mt19937_64 rng{42};
  std::vector<uint64_t> keys(cold ? kColdKeys : kWarmKeys);
  for (auto &key : keys) key = present.empty() ? rng() % kFloor : present[rng() % (cold ? present.size() : kWarmKeys)];
  return keys;
}

// The sharded map GidTable replaced: a shared_mutex and a flat map per shard, taken shared on every lookup.
class Baseline {
 public:
  void Insert(uint64_t gid, Payload *payload) {
    auto &shard = shards_[gid % kShards];
    std::unique_lock guard{shard.mutex};
    shard.map.emplace(gid, payload);
  }

  Payload *Find(uint64_t gid) const {
    const auto &shard = shards_[gid % kShards];
    std::shared_lock guard{shard.mutex};
    const auto it = shard.map.find(gid);
    return it == shard.map.end() ? nullptr : it->second;
  }

 private:
  static constexpr size_t kShards = 64;

  struct alignas(64) Shard {
    mutable std::shared_mutex mutex;
    boost::unordered_flat_map<uint64_t, Payload *> map;
  };

  std::array<Shard, kShards> shards_;
};

// Owns the baseline's payloads.
struct Payloads {
  explicit Payloads(const std::vector<uint64_t> &gids) {
    store.reserve(gids.size());
    for (const uint64_t gid : gids) store.push_back(Payload{gid});
  }

  std::vector<Payload> store;
};

void GidTableLookup(benchmark::State &state) {
  const auto shape = static_cast<Shape>(state.range(0));
  const bool cold = state.range(1) != 0;
  const auto present = PresentGids(shape);
  // The table owns what it publishes.
  auto table = std::make_unique<mv::GidTable<Payload>>(kFloor);
  for (const uint64_t gid : present) {
    table->Publish(G(gid), memgraph::memory::MakeDbAwareUnique<Payload>(gid).release());
  }
  const auto keys = ProbeKeys(shape, cold);
  const size_t mask = keys.size() - 1;
  size_t i = 0;
  for (auto _ : state) {
    benchmark::DoNotOptimize(table->Lookup(G(keys[i++ & mask])));
  }
  state.SetItemsProcessed(state.iterations());
}

void BaselineLookup(benchmark::State &state) {
  const auto shape = static_cast<Shape>(state.range(0));
  const bool cold = state.range(1) != 0;
  const auto present = PresentGids(shape);
  Payloads payloads{present};
  auto map = std::make_unique<Baseline>();
  for (auto &payload : payloads.store) map->Insert(payload.gid, &payload);
  const auto keys = ProbeKeys(shape, cold);
  const size_t mask = keys.size() - 1;
  size_t i = 0;
  for (auto _ : state) {
    benchmark::DoNotOptimize(map->Find(keys[i++ & mask]));
  }
  state.SetItemsProcessed(state.iterations());
}

}  // namespace

BENCHMARK(GidTableLookup)->ArgsProduct({{kEmpty, kSparse, kDense}, {0, 1}});
BENCHMARK(BaselineLookup)->ArgsProduct({{kEmpty, kSparse, kDense}, {0, 1}});

BENCHMARK_MAIN();
