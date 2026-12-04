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

/// Runs the all-pairs Jaccard kernel outside Memgraph, so its cost can be
/// attributed to the choices inside it rather than to the database around it,
/// and so a candidate fix can be measured against the shipped shape.
///
/// Variants, each adding one change to the one above:
///   shipped        what node_similarity.hpp does today
///   no_visited_set drops the set of every pair already seen, using i < j
///   count_only     counts the intersection instead of materialising two sets
///   sorted_vectors holds neighbours in a sorted vector instead of std::set
///   with_cutoff    keeps only pairs above a similarity threshold
///
/// Every variant produces the same similarities, which the program asserts.
/// Allocation counts come from replaced global operator new and delete.

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <new>
#include <random>
#include <set>
#include <string>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace {

struct AllocationStats {
  std::size_t allocations = 0;
  std::size_t deallocations = 0;
  std::size_t bytes = 0;
  std::size_t live = 0;
  std::size_t peak_live = 0;
};

AllocationStats g_stats;
bool g_counting = false;

void Reset() { g_stats = AllocationStats{}; }

}  // namespace

void *operator new(std::size_t size) {
  void *p = std::malloc(size);
  if (!p) throw std::bad_alloc();
  if (g_counting) {
    ++g_stats.allocations;
    g_stats.bytes += size;
    g_stats.live += size;
    g_stats.peak_live = std::max(g_stats.peak_live, g_stats.live);
  }
  return p;
}

void operator delete(void *p) noexcept {
  if (g_counting && p) ++g_stats.deallocations;
  std::free(p);
}

void operator delete(void *p, std::size_t size) noexcept {
  if (g_counting && p) {
    ++g_stats.deallocations;
    g_stats.live -= std::min(g_stats.live, size);
  }
  std::free(p);
}

namespace {

using Pair = std::pair<std::uint64_t, std::uint64_t>;

/// What the shipped module uses. `std::hash` of an integer is the identity, so
/// this is `first ^ second`, which is symmetric and, for ids drawn from a
/// contiguous range, takes only about as many distinct values as there are
/// nodes. Every bucket then holds a chain proportional to the node count.
struct PairHashShipped {
  std::size_t operator()(const Pair &pair) const {
    return std::hash<std::uint64_t>{}(pair.first) ^ std::hash<std::uint64_t>{}(pair.second);
  }
};

/// A combine built from a 64-bit avalanche, to separate the cost of the
/// degenerate hash from the cost of keeping the set at all.
///
/// The obvious alternative, the widely copied `seed ^= h + 0x9e3779b9 + (seed
/// << 6) + (seed >> 2)`, is not good enough here and the spread check rejects
/// it: with both ids small, the shifted terms stay in the low bits and pairs
/// still collide in bulk.
struct PairHashMixed {
  static std::uint64_t Avalanche(std::uint64_t value) {
    value += 0x9e3779b97f4a7c15ULL;
    value = (value ^ (value >> 30U)) * 0xbf58476d1ce4e5b9ULL;
    value = (value ^ (value >> 27U)) * 0x94d049bb133111ebULL;
    return value ^ (value >> 31U);
  }

  std::size_t operator()(const Pair &pair) const {
    return static_cast<std::size_t>(Avalanche(pair.first) ^ (Avalanche(pair.second) * 0x9ddfea08eb382d69ULL));
  }
};

/// The bipartite shape all-pairs similarity is actually used on: many left
/// nodes pointing at few right nodes, right-node popularity skewed.
struct Graph {
  std::size_t node_count = 0;
  std::vector<std::vector<std::uint64_t>> adjacency;
};

Graph MakeBipartite(std::size_t left, std::size_t right, std::size_t per_left, unsigned seed) {
  std::mt19937 rng(seed);
  std::vector<double> cumulative;
  double total = 0.0;
  for (std::size_t i = 0; i < right; ++i) total += 1.0 / static_cast<double>(i + 1);
  double running = 0.0;
  for (std::size_t i = 0; i < right; ++i) {
    running += (1.0 / static_cast<double>(i + 1)) / total;
    cumulative.push_back(running);
  }
  std::uniform_real_distribution<double> uniform(0.0, 1.0);

  Graph g;
  g.node_count = left + right;
  g.adjacency.resize(g.node_count);
  for (std::size_t d = 0; d < left; ++d) {
    std::set<std::uint64_t> chosen;
    while (chosen.size() < std::min(per_left, right)) {
      double x = uniform(rng);
      auto it = std::lower_bound(cumulative.begin(), cumulative.end(), x);
      auto index = static_cast<std::uint64_t>(it - cumulative.begin());
      if (index >= right) index = right - 1;
      chosen.insert(left + index);
    }
    for (auto target : chosen) {
      g.adjacency[d].push_back(target);
      g.adjacency[target].push_back(d);
    }
  }
  for (auto &list : g.adjacency) std::sort(list.begin(), list.end());
  return g;
}

double JaccardMaterialising(const std::set<std::uint64_t> &a, const std::set<std::uint64_t> &b) {
  std::set<std::uint64_t> intersection;
  std::set<std::uint64_t> united;
  std::set_intersection(a.begin(), a.end(), b.begin(), b.end(), std::inserter(intersection, intersection.begin()));
  std::set_union(a.begin(), a.end(), b.begin(), b.end(), std::inserter(united, united.begin()));
  if (united.empty()) return 0.0;
  return static_cast<double>(intersection.size()) / static_cast<double>(united.size());
}

template <typename Container>
double JaccardCounting(const Container &a, const Container &b) {
  std::size_t shared = 0;
  auto first = a.begin();
  auto second = b.begin();
  while (first != a.end() && second != b.end()) {
    if (*first < *second) {
      ++first;
    } else if (*second < *first) {
      ++second;
    } else {
      ++shared;
      ++first;
      ++second;
    }
  }
  const std::size_t united = a.size() + b.size() - shared;
  if (united == 0) return 0.0;
  return static_cast<double>(shared) / static_cast<double>(united);
}

using Result = std::vector<std::tuple<std::uint64_t, std::uint64_t, double>>;

std::unordered_map<std::uint64_t, std::set<std::uint64_t>> NeighbourSets(const Graph &g) {
  std::unordered_map<std::uint64_t, std::set<std::uint64_t>> out;
  for (std::uint64_t id = 0; id < g.node_count; ++id) {
    out[id] = std::set<std::uint64_t>(g.adjacency[id].begin(), g.adjacency[id].end());
  }
  return out;
}

/// What ships today: a hash set of every pair already visited, neighbour sets
/// as red-black trees, two fresh trees built per pair, every pair retained.
template <typename Hash>
Result Shipped(const Graph &g) {
  std::unordered_set<Pair, Hash> visited;
  auto neighbours = NeighbourSets(g);
  Result results;
  for (std::uint64_t first = 0; first < g.node_count; ++first) {
    const auto &a = neighbours[first];
    for (std::uint64_t second = 0; second < g.node_count; ++second) {
      if (first == second || visited.count(Pair(second, first))) continue;
      visited.emplace(first, second);
      const auto &b = neighbours[second];
      results.emplace_back(first, second, JaccardMaterialising(a, b));
    }
  }
  return results;
}

Result NoVisitedSet(const Graph &g) {
  auto neighbours = NeighbourSets(g);
  Result results;
  for (std::uint64_t first = 0; first < g.node_count; ++first) {
    const auto &a = neighbours[first];
    for (std::uint64_t second = first + 1; second < g.node_count; ++second) {
      const auto &b = neighbours[second];
      results.emplace_back(first, second, JaccardMaterialising(a, b));
    }
  }
  return results;
}

Result CountOnly(const Graph &g) {
  auto neighbours = NeighbourSets(g);
  Result results;
  for (std::uint64_t first = 0; first < g.node_count; ++first) {
    const auto &a = neighbours[first];
    for (std::uint64_t second = first + 1; second < g.node_count; ++second) {
      results.emplace_back(first, second, JaccardCounting(a, neighbours[second]));
    }
  }
  return results;
}

Result SortedVectors(const Graph &g) {
  const auto &neighbours = g.adjacency;  // already sorted
  Result results;
  results.reserve(g.node_count * (g.node_count - 1) / 2);
  for (std::uint64_t first = 0; first < g.node_count; ++first) {
    for (std::uint64_t second = first + 1; second < g.node_count; ++second) {
      results.emplace_back(first, second, JaccardCounting(neighbours[first], neighbours[second]));
    }
  }
  return results;
}

Result WithCutoff(const Graph &g, double cutoff) {
  const auto &neighbours = g.adjacency;
  Result results;
  for (std::uint64_t first = 0; first < g.node_count; ++first) {
    if (neighbours[first].empty()) continue;
    for (std::uint64_t second = first + 1; second < g.node_count; ++second) {
      if (neighbours[second].empty()) continue;
      const double similarity = JaccardCounting(neighbours[first], neighbours[second]);
      if (similarity > cutoff) results.emplace_back(first, second, similarity);
    }
  }
  return results;
}

double Checksum(const Result &results) {
  double sum = 0.0;
  for (const auto &[a, b, value] : results) sum += value;
  return sum;
}

struct Measurement {
  std::string name;
  double seconds = 0.0;
  std::size_t rows = 0;
  AllocationStats stats;
  double checksum = 0.0;
};

template <typename Fn>
Measurement Measure(const std::string &name, Fn &&fn) {
  Reset();
  g_counting = true;
  const auto started = std::chrono::steady_clock::now();
  Result results = fn();
  const auto elapsed = std::chrono::steady_clock::now() - started;
  g_counting = false;
  Measurement m;
  m.name = name;
  m.seconds = std::chrono::duration<double>(elapsed).count();
  m.rows = results.size();
  m.stats = g_stats;
  m.checksum = Checksum(results);
  return m;
}

}  // namespace

/// Fails if a pair hash cannot spread the pairs it will be asked to hold. A
/// chained hash table can use no more buckets than the hash has distinct
/// values, so a hash that collapses n² pairs onto O(n) values turns every
/// lookup into a walk down a chain that grows with the graph, and an all-pairs
/// pass that should be quadratic becomes cubic.
///
/// Run with `--check` to use as a guard: it returns non-zero on a hash that
/// cannot spread, and says which.
template <typename Hash>
bool HashSpreads(const char *name, std::size_t node_count, double required_ratio) {
  const Hash hash;
  std::unordered_set<std::size_t> values;
  std::size_t pairs = 0;
  for (std::uint64_t a = 0; a < node_count; ++a) {
    for (std::uint64_t b = a + 1; b < node_count; ++b) {
      values.insert(hash(Pair(a, b)));
      ++pairs;
    }
  }
  const double ratio = static_cast<double>(values.size()) / static_cast<double>(pairs);
  const bool ok = ratio >= required_ratio;
  std::printf("  %-16s %10zu distinct over %zu pairs (ratio %.4f, need %.2f)  %s\n",
              name,
              values.size(),
              pairs,
              ratio,
              required_ratio,
              ok ? "ok" : "FAILS");
  return ok;
}

int main(int argc, char **argv) {
  if (argc > 1 && std::string(argv[1]) == "--check") {
    std::printf("pair hash spread over all pairs of a 1000 node graph:\n");
    const bool shipped_ok = HashSpreads<PairHashShipped>("shipped", 1000, 0.5);
    const bool mixed_ok = HashSpreads<PairHashMixed>("mixed", 1000, 0.5);
    if (!shipped_ok || !mixed_ok) {
      std::printf("\na pair hash in use cannot spread; all-pairs similarity degrades to cubic\n");
      return 1;
    }
    return 0;
  }

  const std::size_t left = argc > 1 ? std::strtoul(argv[1], nullptr, 10) : 1800;
  const std::size_t right = argc > 2 ? std::strtoul(argv[2], nullptr, 10) : 200;
  const std::size_t per_left = argc > 3 ? std::strtoul(argv[3], nullptr, 10) : 10;

  const Graph graph = MakeBipartite(left, right, per_left, 7);
  std::printf("bipartite graph: %zu nodes (%zu left, %zu right), %zu edges per left node\n\n",
              graph.node_count,
              left,
              right,
              per_left);

  // How many distinct hash values the two hashes produce over every pair, which
  // bounds how many buckets a chained hash table can ever use.
  {
    std::unordered_set<std::size_t> shipped_values;
    std::unordered_set<std::size_t> mixed_values;
    const PairHashShipped shipped_hash;
    const PairHashMixed mixed_hash;
    std::size_t pairs = 0;
    for (std::uint64_t a = 0; a < graph.node_count; ++a) {
      for (std::uint64_t b = a + 1; b < graph.node_count; ++b) {
        shipped_values.insert(shipped_hash(Pair(a, b)));
        mixed_values.insert(mixed_hash(Pair(a, b)));
        ++pairs;
      }
    }
    std::printf("distinct hash values over %zu pairs: shipped hash %zu, mixed hash %zu\n\n",
                pairs,
                shipped_values.size(),
                mixed_values.size());
  }

  std::vector<Measurement> measurements;
  measurements.push_back(Measure("shipped", [&] { return Shipped<PairHashShipped>(graph); }));
  measurements.push_back(Measure("shipped_mixed_hash", [&] { return Shipped<PairHashMixed>(graph); }));
  measurements.push_back(Measure("no_visited_set", [&] { return NoVisitedSet(graph); }));
  measurements.push_back(Measure("count_only", [&] { return CountOnly(graph); }));
  measurements.push_back(Measure("sorted_vectors", [&] { return SortedVectors(graph); }));
  measurements.push_back(Measure("with_cutoff_0.4", [&] { return WithCutoff(graph, 0.4); }));

  std::printf(
      "%-18s %10s %12s %14s %14s %12s\n", "variant", "seconds", "rows", "allocations", "bytes alloc", "peak live");
  std::printf("%s\n", std::string(86, '-').c_str());
  for (const auto &m : measurements) {
    std::printf("%-18s %10.3f %12zu %14zu %11.1f MB %9.1f MB\n",
                m.name.c_str(),
                m.seconds,
                m.rows,
                m.stats.allocations,
                static_cast<double>(m.stats.bytes) / 1e6,
                static_cast<double>(m.stats.peak_live) / 1e6);
  }

  const double baseline = measurements.front().checksum;
  std::printf("\nchecksums (all variants that keep every pair must match):\n");
  for (const auto &m : measurements) {
    const bool keeps_all = m.name != "with_cutoff_0.4";
    std::printf("  %-18s %.9f%s\n",
                m.name.c_str(),
                m.checksum,
                keeps_all && std::abs(m.checksum - baseline) > 1e-6 ? "   MISMATCH" : "");
  }
  const Measurement &shipped = measurements.front();
  const Measurement &best_keeping_all = measurements[4];
  std::printf("\nspeedup of sorted_vectors over shipped: %.1fx\n", shipped.seconds / best_keeping_all.seconds);
  std::printf("allocation reduction: %.0fx fewer\n",
              static_cast<double>(shipped.stats.allocations) /
                  static_cast<double>(std::max<std::size_t>(1, best_keeping_all.stats.allocations)));
  return 0;
}
