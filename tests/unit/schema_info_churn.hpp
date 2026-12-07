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

#include <atomic>
#include <filesystem>
#include <type_traits>

#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include "dbms/constants.hpp"
#include "storage/v2/config.hpp"
#include "storage/v2/disk/storage.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/storage_mode.hpp"
#include "storage/v2/vertex_accessor.hpp"
#include "storage/v2/view.hpp"
#include "storage_test_utils.hpp"
#include "tests/test_commit_args_helper.hpp"
#include "utils/logging.hpp"

// Defined by each test binary that includes this. Two binaries sharing a directory would race,
// since ctest is free to run them at the same time.
std::filesystem::path SchemaInfoStorageDirectory();

struct InMemTransactional {};

struct InMemAnalytical {};

using StorageTypes = ::testing::Types<InMemTransactional, InMemAnalytical>;

// Schema info over a storage that keeps properties on edges, which is what lets the tests below
// watch an edge's property types.
template <typename StorageType>
class SchemaInfoTestWEdgeProp : public testing::Test {
 protected:
  void SetUp() override {
    std::filesystem::remove_all(SchemaInfoStorageDirectory());
    config_.salient.name = memgraph::dbms::kDefaultDB;
    memgraph::storage::UpdatePaths(config_, SchemaInfoStorageDirectory());
    config_.durability.snapshot_wal_mode =
        memgraph::storage::Config::Durability::SnapshotWalMode::PERIODIC_SNAPSHOT_WITH_WAL;
    config_.salient.items.properties_on_edges = true;
    config_.salient.storage_mode = mode;
    config_.salient.items.enable_schema_info = true;

    // TODO OnDisk not supported at this time
    this->storage = std::make_unique<memgraph::storage::InMemoryStorage>(config_);
  }

  void TearDown() override {
    std::filesystem::remove_all(SchemaInfoStorageDirectory());
    this->storage.reset(nullptr);
  }

  memgraph::storage::Config config_;
  std::unique_ptr<memgraph::storage::Storage> storage;
  memgraph::storage::StorageMode mode{std::is_same_v<StorageType, memgraph::storage::DiskStorage>
                                          ? memgraph::storage::StorageMode::ON_DISK_TRANSACTIONAL
                                          : (std::is_same_v<StorageType, InMemTransactional>
                                                 ? memgraph::storage::StorageMode::IN_MEMORY_TRANSACTIONAL
                                                 : memgraph::storage::StorageMode::IN_MEMORY_ANALYTICAL)};
};

// A pair of vertices joined by one edge: the fixture the stress tests churn from several threads at
// once. The edge is recreated during a run, so its id is the one that moves.
struct EdgePair {
  memgraph::storage::Gid from;
  memgraph::storage::Gid to;
  memgraph::storage::Gid edge;
};

inline EdgePair CreateEdgePair(memgraph::storage::InMemoryStorage &storage, memgraph::storage::EdgeTypeId edge_type) {
  auto acc = storage.Access(memgraph::storage::WRITE);
  auto from = acc->CreateVertex();
  auto to = acc->CreateVertex();
  auto edge = acc->CreateEdge(&from, &to, edge_type);
  MG_ASSERT(edge.has_value(), "Could not create the edge the churn runs against");
  const EdgePair pair{.from = from.Gid(), .to = to.Gid(), .edge = edge->Gid()};
  MG_ASSERT(acc->PrepareForCommitPhase(memgraph::tests::MakeMainCommitArgs()).has_value(),
            "Could not commit the edge the churn runs against");
  return pair;
}

// Adds the label where the vertex carries none and removes it where it carries one, reporting
// whether the write went through. A writer racing another for the same vertex loses sometimes.
inline bool ToggleLabel(memgraph::storage::VertexAccessor &vertex, memgraph::storage::LabelId label) {
  const auto labels = vertex.Labels(memgraph::storage::View::NEW);
  if (!labels) return false;
  return labels->empty() ? vertex.AddLabel(label).has_value() : vertex.RemoveLabel(label).has_value();
}

// Every schema the churn can settle into: either vertex may carry its label, and the edge may hold
// no property or one of the three types the writers set. Vertices with equal label sets share an
// entry, which is why an unlabelled pair is counted once as two.
inline std::vector<nlohmann::json> SettledSchemas() {
  const auto node = [](const nlohmann::json &labels, int count) {
    auto entry = nlohmann::json::object();
    entry["count"] = count;
    entry["labels"] = labels;
    entry["properties"] = nlohmann::json::array();
    return entry;
  };

  const auto sole_property_of_type = [](std::string_view type) {
    auto instances = nlohmann::json::object();
    instances["count"] = 1;
    instances["type"] = type;
    auto property = nlohmann::json::object();
    property["count"] = 1;
    property["filling_factor"] = 100.0;
    property["key"] = "p1";
    property["types"] = nlohmann::json::array({instances});
    return nlohmann::json::array({property});
  };

  std::vector<nlohmann::json> schemas;
  for (const bool from_labelled : {false, true}) {
    for (const bool to_labelled : {false, true}) {
      const auto from_labels = from_labelled ? nlohmann::json::array({"L1"}) : nlohmann::json::array();
      const auto to_labels = to_labelled ? nlohmann::json::array({"L2"}) : nlohmann::json::array();

      auto nodes = nlohmann::json::array();
      if (!from_labelled && !to_labelled) {
        nodes.push_back(node(nlohmann::json::array(), 2));
      } else {
        nodes.push_back(node(from_labels, 1));
        nodes.push_back(node(to_labels, 1));
      }

      auto properties = std::vector<nlohmann::json>{nlohmann::json::array()};
      for (const auto *type : {"String", "Integer", "Boolean"}) {
        properties.push_back(sole_property_of_type(type));
      }

      for (const auto &edge_properties : properties) {
        auto edge = nlohmann::json::object();
        edge["count"] = 1;
        edge["type"] = "E1";
        edge["start_node_labels"] = from_labels;
        edge["end_node_labels"] = to_labels;
        edge["properties"] = edge_properties;

        auto schema = nlohmann::json::object();
        schema["nodes"] = nodes;
        schema["edges"] = nlohmann::json::array({edge});
        schemas.push_back(std::move(schema));
      }
    }
  }
  return schemas;
}

// A reader can catch the moment the edge is gone, and the node counts still have to agree.
inline bool MatchesASettledSchema(const nlohmann::json &schema, const std::vector<nlohmann::json> &settled) {
  return std::ranges::any_of(settled, [&schema](const nlohmann::json &candidate) {
    if (schema.at("edges").empty()) return ConfrontJSON(schema.at("nodes"), candidate.at("nodes"));
    return ConfrontJSON(schema, candidate);
  });
}
