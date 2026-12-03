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

// The schema-info test that keeps several cores busy. It lives in its own binary so ctest can be
// told what it costs: the rest of the schema-info tests are a fraction of a second of one thread,
// and a reservation that fits this test would hold back slots they never use.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <string>
#include <thread>

#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include "schema_info_churn.hpp"
#include "storage/v2/property_value.hpp"
#include "utils/on_scope_exit.hpp"

// NOLINTNEXTLINE(google-build-using-namespace)
using namespace memgraph::storage;

std::filesystem::path SchemaInfoStorageDirectory() {
  return std::filesystem::temp_directory_path() / "storage_v2_schema_info_concurrency";
}

TYPED_TEST_SUITE(SchemaInfoTestWEdgeProp, StorageTypes);

namespace {

using namespace std::chrono_literals;

// Empty when every property is held by no more objects than its group counts and each instance of
// it carries one type; otherwise what did not add up.
std::string CountsThatDoNotAddUp(const nlohmann::json &schema) {
  for (const auto *group : {"nodes", "edges"}) {
    for (const auto &entry : schema.at(group)) {
      const auto count = entry.at("count").get<int64_t>();
      for (const auto &property : entry.at("properties")) {
        const auto property_count = property.at("count").get<int64_t>();
        const auto key = property.at("key").get<std::string>();
        if (property_count > count) {
          return fmt::format("{} hold property '{}' but only {} exist", property_count, key, count);
        }
        int64_t typed = 0;
        for (const auto &instances : property.at("types")) typed += instances.at("count").get<int64_t>();
        if (typed != property_count) {
          return fmt::format(
              "property '{}' is held {} times but {} instances carry a type", key, property_count, typed);
        }
      }
    }
  }
  return {};
}

}  // namespace

// Property counts are maintained by applying each transaction's schema diff, which walks version
// chains the collector is free to trim. Every snapshot must still account for each property against
// the objects that hold it, which is why a sweep runs throughout.
// NOLINTNEXTLINE(hicpp-special-member-functions)
TYPED_TEST(SchemaInfoTestWEdgeProp, PropertyCountsAddUpWhileCollecting) {
  auto *in_memory = static_cast<memgraph::storage::InMemoryStorage *>(this->storage.get());

  auto l1 = in_memory->NameToLabel("L1");
  auto l2 = in_memory->NameToLabel("L2");
  auto p1 = in_memory->NameToProperty("p1");
  auto e1 = in_memory->NameToEdgeType("E1");

  const auto pair = CreateEdgePair(*in_memory, e1);
  std::atomic<Gid> edge_gid = pair.edge;
  std::atomic_bool running = true;

  // Bounded by the clock rather than by a read count, so the cost holds across build types while
  // the writers get as many interleavings as the build allows.
  static constexpr auto kBudget = 5s;
  static constexpr auto kReadCadence = 1ms;

  // A race this test cannot provoke would pass without exercising anything, so the work done is
  // asserted at the end alongside the schema itself. The floors sit far below what the slowest
  // build manages: they catch a run that did nothing, rather than pinning a rate.
  static constexpr uint64_t kLeastCommits = 500;
  static constexpr uint64_t kLeastSweeps = 50;
  static constexpr uint64_t kLeastReads = 100;
  std::atomic_uint64_t commits = 0;
  std::atomic_uint64_t sweeps = 0;
  std::atomic_uint64_t reads = 0;

  auto commit = [&](auto &acc) {
    if (acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value()) ++commits;
  };

  // Writers race each other for the same three objects, so a conflicting operation is expected and
  // its transaction is simply dropped.
  auto modify_labels = [&]() {
    uint8_t i = 0;
    while (running) {
      ++i;
      auto acc = in_memory->Access(memgraph::storage::WRITE);
      bool can_commit = true;
      if (i % 2 == 0) {
        auto from = acc->FindVertex(pair.from, View::NEW);
        ASSERT_TRUE(from);
        can_commit &= ToggleLabel(*from, l1);
      }
      if (i % 3 == 0) {
        auto to = acc->FindVertex(pair.to, View::NEW);
        ASSERT_TRUE(to);
        can_commit &= ToggleLabel(*to, l2);
      }
      if (can_commit) commit(acc);
    }
  };

  auto add_and_remove_property = [&]() {
    while (running) {
      auto acc = in_memory->Access(memgraph::storage::WRITE);
      auto edge = acc->FindEdge(edge_gid, View::NEW);
      if (!edge) continue;
      const auto props = edge->Properties(View::NEW);
      if (!props) continue;
      const bool can_commit =
          props->empty() ? edge->SetProperty(p1, PropertyValue{""}).has_value() : edge->ClearProperties().has_value();
      if (can_commit) commit(acc);
    }
  };

  auto retype_property = [&]() {
    while (running) {
      auto acc = in_memory->Access(memgraph::storage::WRITE);
      auto edge = acc->FindEdge(edge_gid, View::NEW);
      if (!edge) continue;
      bool can_commit = edge->SetProperty(p1, PropertyValue{123}).has_value();
      if (can_commit) can_commit = edge->SetProperty(p1, PropertyValue{true}).has_value();
      if (can_commit) commit(acc);
    }
  };

  auto recreate_edge = [&]() {
    // Analytical does not support multi-threaded deletion.
    if (in_memory->storage_mode_ != memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL) return;
    while (running) {
      auto acc = in_memory->Access(memgraph::storage::WRITE);
      auto edge = acc->FindEdge(edge_gid, View::NEW);
      if (edge) {
        if (!acc->DeleteEdge(&*edge).has_value()) continue;
      } else {
        auto from = acc->FindVertex(pair.from, View::NEW);
        auto to = acc->FindVertex(pair.to, View::NEW);
        ASSERT_TRUE(from);
        ASSERT_TRUE(to);
        auto recreated = acc->CreateEdge(&*from, &*to, e1);
        if (!recreated) continue;
        edge_gid = recreated->Gid();
      }
      commit(acc);
    }
  };

  // A forced collection, taking the shared hold the periodic one takes, so the writers keep
  // running alongside it.
  auto collect_garbage = [&]() {
    while (running) {
      in_memory->FreeMemory({}, false);
      ++sweeps;
    }
  };

  auto read_schema = [&]() {
    auto stop = memgraph::utils::OnScopeExit{[&]() { running = false; }};
    const auto settled = SettledSchemas();
    const auto deadline = std::chrono::steady_clock::now() + kBudget;
    while (std::chrono::steady_clock::now() < deadline) {
      const auto json = in_memory->schema_info_.ToJson(*in_memory->name_id_mapper_, in_memory->enum_store_);
      const auto complaint = CountsThatDoNotAddUp(json);
      ASSERT_TRUE(complaint.empty()) << complaint << "\n" << json;
      ASSERT_TRUE(MatchesASettledSchema(json, settled)) << json;
      ++reads;
      std::this_thread::sleep_for(kReadCadence);
    }
  };

  {
    auto t1 = std::jthread(modify_labels);
    auto t2 = std::jthread(add_and_remove_property);
    auto t3 = std::jthread(retype_property);
    auto t4 = std::jthread(recreate_edge);
    // Two collectors, so a sweep is nearly always in flight against a commit applying its update.
    auto t5 = std::jthread(collect_garbage);
    auto t6 = std::jthread(collect_garbage);
    auto t7 = std::jthread(read_schema);
  }

  EXPECT_GT(commits, kLeastCommits) << "writers never got a transaction through, so nothing was tracked";
  EXPECT_GT(sweeps, kLeastSweeps) << "the collector never ran, so no chain was ever trimmed";
  EXPECT_GT(reads, kLeastReads) << "the schema was never read";
}
