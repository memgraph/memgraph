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

/// @file
#pragma once

#include <cstddef>
#include <optional>
#include <ranges>
#include <span>
#include <unordered_map>
#include <utility>
#include <vector>

#include "query/db_accessor.hpp"
#include "storage/v2/enum_store.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/property_value.hpp"
#include "utils/bound.hpp"
import memgraph.utils.fnv;

namespace memgraph::query::plan {

/// A stand in class for `TDbAccessor` which provides memoized calls to
/// `VerticesCount`.
class VertexCountCache {
 public:
  explicit VertexCountCache(DbAccessor *db) : db_(db) {}

  auto NameToLabel(const std::string &name) { return db_->NameToLabel(name); }

  auto NameToProperty(const std::string &name) { return db_->NameToProperty(name); }

  auto NameToEdgeType(const std::string &name) { return db_->NameToEdgeType(name); }

  auto LabelToName(storage::LabelId id) { return db_->LabelToName(id); }

  auto PropertyToName(storage::PropertyId id) { return db_->PropertyToName(id); }

  auto EdgeTypeToName(storage::EdgeTypeId id) { return db_->EdgeTypeToName(id); }

  auto GetEnumValue(std::string_view name, std::string_view value)
      -> std::expected<storage::Enum, storage::EnumStorageError> {
    return db_->GetEnumValue(name, value);
  }

  int64_t VerticesCount() {
    if (!vertices_count_) vertices_count_ = db_->VerticesCount();
    return *vertices_count_;
  }

  int64_t VerticesCount(storage::LabelId label) {
    if (!label_vertex_count_.contains(label)) label_vertex_count_[label] = db_->VerticesCount(label);
    return label_vertex_count_.at(label);
  }

  int64_t VerticesCount(storage::LabelId label, std::span<storage::PropertyPath const> properties) {
    auto key = std::make_pair(label, std::vector(properties.begin(), properties.end()));
    if (!label_properties_vertex_count_.contains(key))
      label_properties_vertex_count_[key] = db_->VerticesCount(label, properties);
    return label_properties_vertex_count_.at(key);
  }

  int64_t VerticesCount(storage::LabelId label, std::span<storage::PropertyPath const> properties,
                        std::span<storage::PropertyValueRange const> bounds) {
    return static_cast<int64_t>(EstimateIndexScan(label, properties, bounds).rows);
  }

  /// One walk answers both questions, so both are memoized together under the one key.
  storage::IndexScanEstimate EstimateIndexScan(storage::LabelId label,
                                               std::span<storage::PropertyPath const> properties,
                                               std::span<storage::PropertyValueRange const> bounds) {
    auto key = std::make_tuple(
        label, std::vector(properties.begin(), properties.end()), std::vector(bounds.begin(), bounds.end()));
    auto it = label_properties_ranges_scan_.find(key);
    if (it != label_properties_ranges_scan_.end()) {
      return it->second;
    }
    auto const scan = db_->EstimateIndexScan(label, properties, bounds);
    label_properties_ranges_scan_[key] = scan;
    return scan;
  }

  double AverageVertexGroupSize(storage::LabelId label, std::span<storage::PropertyPath const> properties,
                                std::size_t prefix) {
    auto key = std::make_pair(LabelPropertiesKey{label, std::vector(properties.begin(), properties.end())}, prefix);
    auto it = label_properties_group_size_.find(key);
    if (it != label_properties_group_size_.end()) return it->second;
    auto const size = db_->AverageVertexGroupSize(label, properties, prefix);
    label_properties_group_size_.emplace(std::move(key), size);
    return size;
  }

  double AverageVertexGroupSize(storage::PropertyId property) {
    auto [it, inserted] = vertex_property_group_size_.try_emplace(property, 0.0);
    if (inserted) it->second = db_->AverageVertexGroupSize(property);
    return it->second;
  }

  double AverageEdgeGroupSize(storage::EdgeTypeId edge_type, storage::PropertyId property) {
    auto [it, inserted] = edge_type_property_group_size_.try_emplace(std::make_pair(edge_type, property), 0.0);
    if (inserted) it->second = db_->AverageEdgeGroupSize(edge_type, property);
    return it->second;
  }

  double AverageEdgeGroupSize(storage::PropertyId property) {
    auto [it, inserted] = edge_property_group_size_.try_emplace(property, 0.0);
    if (inserted) it->second = db_->AverageEdgeGroupSize(property);
    return it->second;
  }

  std::optional<int64_t> VerticesPointCount(storage::LabelId label, storage::PropertyId property) {
    auto key = std::make_pair(label, property);
    auto it = label_property_vertex_point_count_.find(key);
    if (it == label_property_vertex_point_count_.end()) {
      auto val = db_->VerticesPointCount(label, property);
      label_property_vertex_point_count_.emplace(key, val);
      return val;
    }
    return it->second;
  }

  int64_t EdgesCount() {
    if (!edges_count_) edges_count_ = db_->EdgesCount();
    return *edges_count_;
  }

  int64_t EdgesCount(storage::EdgeTypeId edge_type) {
    if (!edge_type_edge_count_.contains(edge_type)) edge_type_edge_count_[edge_type] = db_->EdgesCount(edge_type);
    return edge_type_edge_count_.at(edge_type);
  }

  int64_t EdgesCount(storage::EdgeTypeId edge_type, storage::PropertyId property) {
    auto key = std::make_pair(edge_type, property);
    if (!edge_type_property_edge_count_.contains(key))
      edge_type_property_edge_count_[key] = db_->EdgesCount(edge_type, property);
    return edge_type_property_edge_count_.at(key);
  }

  int64_t EdgesCount(storage::EdgeTypeId edge_type, storage::PropertyId property, const storage::PropertyValue &value) {
    auto edge_type_prop = std::make_pair(edge_type, property);
    auto &value_edge_count = property_value_edge_count_[edge_type_prop];
    if (!value_edge_count.contains(value)) value_edge_count[value] = db_->EdgesCount(edge_type, property, value);
    return value_edge_count.at(value);
  }

  int64_t EdgesCount(storage::EdgeTypeId edge_type, storage::PropertyId property,
                     const std::optional<utils::Bound<storage::PropertyValue>> &lower,
                     const std::optional<utils::Bound<storage::PropertyValue>> &upper) {
    auto edge_type_prop = std::make_pair(edge_type, property);
    auto &bounds_edge_count = property_bounds_edge_count_[edge_type_prop];
    BoundsKey bounds = std::make_pair(lower, upper);
    if (!bounds_edge_count.contains(bounds))
      bounds_edge_count[bounds] = db_->EdgesCount(edge_type, property, lower, upper);
    return bounds_edge_count.at(bounds);
  }

  int64_t EdgesCount(storage::PropertyId property) {
    if (!edge_property_edge_count_.contains(property)) edge_property_edge_count_[property] = db_->EdgesCount(property);
    return edge_property_edge_count_.at(property);
  }

  int64_t EdgesCount(storage::PropertyId property, const storage::PropertyValue &value) {
    auto &value_edge_count = edge_property_value_edge_count_[property];
    if (!value_edge_count.contains(value)) value_edge_count[value] = db_->EdgesCount(property, value);
    return value_edge_count.at(value);
  }

  int64_t EdgesCount(storage::PropertyId property, const std::optional<utils::Bound<storage::PropertyValue>> &lower,
                     const std::optional<utils::Bound<storage::PropertyValue>> &upper) {
    auto &bounds_edge_count = global_property_bounds_edge_count_[property];
    BoundsKey bounds = std::make_pair(lower, upper);
    if (!bounds_edge_count.contains(bounds)) bounds_edge_count[bounds] = db_->EdgesCount(property, lower, upper);
    return bounds_edge_count.at(bounds);
  }

  bool LabelIndexReady(storage::LabelId label) { return db_->LabelIndexReady(label); }

  bool LabelPropertyIndexReady(storage::LabelId label, std::span<storage::PropertyPath const> properties) {
    return db_->LabelPropertyIndexReady(label, properties);
  }

  auto RelevantLabelPropertiesIndicesInfo(std::span<storage::LabelId const> labels,
                                          std::span<storage::PropertyPath const> properties) const
      -> std::vector<storage::LabelPropertiesIndicesInfo> {
    return db_->RelevantLabelPropertiesIndicesInfo(labels, properties);
  }

  bool EdgeTypeIndexReady(storage::EdgeTypeId edge_type) { return db_->EdgeTypeIndexReady(edge_type); }

  bool EdgeTypePropertyIndexReady(storage::EdgeTypeId edge_type, storage::PropertyId property) {
    return db_->EdgeTypePropertyIndexReady(edge_type, property);
  }

  bool EdgePropertyIndexReady(storage::PropertyId property) { return db_->EdgePropertyIndexReady(property); }

  bool VertexPropertyIndexReady(storage::PropertyId property) { return db_->VertexPropertyIndexReady(property); }

  int64_t VerticesCount(storage::PropertyId property) {
    if (!vertex_property_count_.contains(property)) vertex_property_count_[property] = db_->VerticesCount(property);
    return vertex_property_count_.at(property);
  }

  int64_t VerticesCount(storage::PropertyId property, storage::PropertyValue const &value) {
    auto &value_count = vertex_property_value_count_[property];
    if (!value_count.contains(value)) value_count[value] = db_->VerticesCount(property, value);
    return value_count.at(value);
  }

  int64_t VerticesCount(storage::PropertyId property, std::optional<utils::Bound<storage::PropertyValue>> const &lower,
                        std::optional<utils::Bound<storage::PropertyValue>> const &upper) {
    auto &bounds_count = vertex_property_bounds_count_[property];
    BoundsKey bounds = std::make_pair(lower, upper);
    if (!bounds_count.contains(bounds)) bounds_count[bounds] = db_->VerticesCount(property, lower, upper);
    return bounds_count.at(bounds);
  }

  bool PointIndexExists(storage::LabelId label, storage::PropertyId prop) const {
    return db_->PointIndexExists(label, prop);
  }

  std::optional<storage::LabelIndexStats> GetIndexStats(const storage::LabelId &label) const {
    return db_->GetIndexStats(label);
  }

  std::optional<storage::LabelPropertyIndexStats> GetIndexStats(
      const storage::LabelId &label, std::span<storage::PropertyPath const> properties) const {
    return db_->GetIndexStats(label, properties);
  }

  operator DbAccessor const &() const { return *db_; }

  auto GetStorageAccessor() const -> storage::Storage::Accessor * { return db_->GetStorageAccessor(); }

  auto GetNameIdMapper() const -> storage::NameIdMapper * { return db_->GetNameIdMapper(); }

 private:
  using LabelPropertyKey = std::pair<storage::LabelId, storage::PropertyId>;
  using LabelPropertiesKey = std::pair<storage::LabelId, std::vector<storage::PropertyPath>>;
  using LabelPropertiesRangesKey =
      std::tuple<storage::LabelId, std::vector<storage::PropertyPath>, std::vector<storage::PropertyValueRange>>;
  using EdgeTypePropertyKey = std::pair<storage::EdgeTypeId, storage::PropertyId>;

  struct LabelPropertyHash {
    size_t operator()(const LabelPropertyKey &key) const {
      auto const &[label_id, property_id] = key;
      std::size_t seed = 0;
      boost::hash_combine(seed, std::hash<storage::LabelId>{}(label_id));
      boost::hash_combine(seed, std::hash<storage::PropertyId>{}(property_id));
      return seed;
    }
  };

  struct LabelPropertiesHash {
    size_t operator()(const LabelPropertiesKey &key) const {
      auto const &[label_id, property_ids] = key;
      std::size_t seed = 0;
      boost::hash_combine(seed, std::hash<storage::LabelId>{}(label_id));
      boost::hash_combine(
          seed, utils::FnvCollection<std::vector<storage::PropertyPath>, storage::PropertyPath>{}(property_ids));
      return seed;
    }
  };

  using LabelPropertiesPrefixKey = std::pair<LabelPropertiesKey, std::size_t>;

  struct LabelPropertiesPrefixHash {
    size_t operator()(LabelPropertiesPrefixKey const &key) const {
      std::size_t seed = LabelPropertiesHash{}(key.first);
      boost::hash_combine(seed, key.second);
      return seed;
    }
  };

  struct LabelPropertiesRangesHash {
    size_t operator()(LabelPropertiesRangesKey const &key) const noexcept {
      auto const &[label_id, property_ids, property_ranges] = key;
      std::size_t seed = 0;
      boost::hash_combine(seed, std::hash<storage::LabelId>{}(label_id));
      boost::hash_combine(
          seed, utils::FnvCollection<std::vector<storage::PropertyPath>, storage::PropertyPath>{}(property_ids));
      boost::hash_combine(seed,
                          utils::FnvCollection<std::vector<storage::PropertyValueRange>, storage::PropertyValueRange>{}(
                              property_ranges));
      return seed;
    }
  };

  struct LabelPropertiesRangesEqual {
    bool operator()(LabelPropertiesRangesKey const &lhs, LabelPropertiesRangesKey const &rhs) const noexcept {
      return lhs == rhs;
    }
  };

  struct EdgeTypePropertyHash {
    size_t operator()(const EdgeTypePropertyKey &key) const {
      auto const &[edge_type_id, property_id] = key;
      std::size_t seed = 0;
      boost::hash_combine(seed, std::hash<storage::EdgeTypeId>{}(edge_type_id));
      boost::hash_combine(seed, std::hash<storage::PropertyId>{}(property_id));
      return seed;
    }
  };

  using BoundsKey = std::pair<std::optional<utils::Bound<storage::PropertyValue>>,
                              std::optional<utils::Bound<storage::PropertyValue>>>;

  struct BoundsHash {
    size_t operator()(const BoundsKey &key) const {
      auto const &[maybe_lower, maybe_upper] = key;

      auto const lower = maybe_lower ? maybe_lower->value() : storage::PropertyValue{};
      auto const upper = maybe_upper ? maybe_upper->value() : storage::PropertyValue{};
      std::hash<storage::PropertyValue> hasher;

      std::size_t seed = 0;
      boost::hash_combine(seed, hasher(lower));
      boost::hash_combine(seed, hasher(upper));
      return seed;
    }
  };

  DbAccessor *db_;
  std::optional<int64_t> vertices_count_;
  std::unordered_map<storage::LabelId, int64_t> label_vertex_count_;
  std::unordered_map<storage::EdgeTypeId, int64_t> edge_type_edge_count_;
  std::unordered_map<LabelPropertiesKey, int64_t, LabelPropertiesHash> label_properties_vertex_count_;
  std::unordered_map<LabelPropertiesRangesKey, storage::IndexScanEstimate, LabelPropertiesRangesHash,
                     LabelPropertiesRangesEqual>
      label_properties_ranges_scan_;
  std::unordered_map<LabelPropertyKey, std::optional<int64_t>, LabelPropertyHash> label_property_vertex_point_count_;

  std::optional<int64_t> edges_count_;
  std::unordered_map<EdgeTypePropertyKey, int64_t, EdgeTypePropertyHash> edge_type_property_edge_count_;
  std::unordered_map<storage::PropertyId, int64_t> vertex_property_count_;
  std::unordered_map<storage::PropertyId, std::unordered_map<storage::PropertyValue, int64_t>>
      vertex_property_value_count_;
  std::unordered_map<storage::PropertyId, std::unordered_map<BoundsKey, int64_t, BoundsHash>>
      vertex_property_bounds_count_;
  std::unordered_map<storage::PropertyId, int64_t> edge_property_edge_count_;
  std::unordered_map<EdgeTypePropertyKey, std::unordered_map<storage::PropertyValue, int64_t>, EdgeTypePropertyHash>
      property_value_edge_count_;
  std::unordered_map<storage::PropertyId, std::unordered_map<storage::PropertyValue, int64_t>>
      edge_property_value_edge_count_;
  std::unordered_map<LabelPropertyKey, std::unordered_map<BoundsKey, int64_t, BoundsHash>, LabelPropertyHash>
      property_bounds_vertex_count_;
  std::unordered_map<EdgeTypePropertyKey, std::unordered_map<BoundsKey, int64_t, BoundsHash>, EdgeTypePropertyHash>
      property_bounds_edge_count_;
  std::unordered_map<storage::PropertyId, std::unordered_map<BoundsKey, int64_t, BoundsHash>>
      global_property_bounds_edge_count_;
  std::unordered_map<LabelPropertiesPrefixKey, double, LabelPropertiesPrefixHash> label_properties_group_size_;
  std::unordered_map<storage::PropertyId, double> vertex_property_group_size_;
  std::unordered_map<EdgeTypePropertyKey, double, EdgeTypePropertyHash> edge_type_property_group_size_;
  std::unordered_map<storage::PropertyId, double> edge_property_group_size_;
};

}  // namespace memgraph::query::plan
