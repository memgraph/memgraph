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

#include <algorithm>
#include <span>
#include <string>
#include <vector>

#include <fmt/format.h>
#include <spdlog/spdlog.h>
#include <range/v3/all.hpp>

#include "query/frontend/ast/ast.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/indices/property_path.hpp"

namespace memgraph::query::plan {

namespace {
template <class TDbAccessor>
auto property_path_converter(TDbAccessor *db) {
  return [=](PropertyIxPath const &property_path) -> storage::PropertyPath {
    return property_path.path |
           ranges::views::transform([&](auto const &prop_ix) { return db->NameToProperty(prop_ix.name); }) |
           ranges::to_vector;
  };
}
}  // namespace

/// Holds a given query's index hints after sorting them by type
struct IndexHints {
  IndexHints() = default;

  template <class TDbAccessor>
  IndexHints(std::vector<IndexHint> index_hints, TDbAccessor *db) {
    for (const auto &index_hint : index_hints) {
      const auto index_type = index_hint.index_type_;
      const auto label_name = index_hint.label_ix_.name;
      if (index_type == IndexHint::IndexType::LABEL) {
        if (!db->LabelIndexReady(db->NameToLabel(label_name))) {
          spdlog::debug("Index for label {} doesn't exist", label_name);
          continue;
        }
        label_index_hints_.emplace_back(index_hint);
      } else if (index_type == IndexHint::IndexType::LABEL_PROPERTIES) {
        auto properties =
            index_hint.property_ixs_ | ranges::views::transform(property_path_converter(db)) | ranges::to_vector;

        // Fetching the corresponding index to the hint
        if (!db->LabelPropertyIndexReady(db->NameToLabel(label_name), properties)) {
          auto property_names = index_hint.property_ixs_ |
                                ranges::views::transform([&](auto &&path) { return fmt::format("{}", path); }) |
                                ranges::views::join(", ") | ranges::to<std::string>;
          spdlog::debug("Index for label doesn't exist: {} with properties {}", label_name, property_names);
          continue;
        }
        label_property_index_hints_.emplace_back(index_hint);
      } else if (index_type == IndexHint::IndexType::POINT) {
        auto property_name = index_hint.property_ixs_[0].path[0].name;
        if (!db->PointIndexExists(db->NameToLabel(label_name), db->NameToProperty(property_name))) {
          spdlog::debug("Point index for label {} and property {} doesn't exist", label_name, property_name);
          continue;
        }
        point_index_hints_.emplace_back(index_hint);
      } else if (index_type == IndexHint::IndexType::VERTEX_PROPERTY) {
        auto property_name = index_hint.property_ixs_[0].path[0].name;
        if (!db->VertexPropertyIndexReady(db->NameToProperty(property_name))) {
          spdlog::debug("Vertex-property index for property {} doesn't exist", property_name);
          continue;
        }
        vertex_property_index_hints_.emplace_back(index_hint);
      }
    }
  }

  template <class TDbAccessor>
  bool HasLabelIndex(TDbAccessor *db, storage::LabelId label) const {
    return std::ranges::any_of(label_index_hints_,
                               [&](auto const &hint) { return db->NameToLabel(hint.label_ix_.name) == label; });
  }

  template <class TDbAccessor>
  bool HasLabelPropertiesIndex(TDbAccessor *db, storage::LabelId label,
                               std::span<storage::PropertyPath const> property_paths) const {
    for (const auto &[index_type, label_hint, properties_prefix] : label_property_index_hints_) {
      auto label_id = db->NameToLabel(label_hint.name);
      if (label_id != label) continue;

      auto property_ids = properties_prefix | ranges::views::transform(property_path_converter(db)) | ranges::to_vector;
      // Check if paths are the same
      for (const auto &path : property_paths) {
        if (std::ranges::contains(property_ids, path)) {
          return true;
        }
      }
    }
    return false;
  }

  // TODO: look into making index hints work for point indexes
  template <class TDbAccessor>
  bool HasPointIndex(TDbAccessor *db, storage::LabelId label, storage::PropertyId property) const {
    return std::ranges::any_of(point_index_hints_, [&](auto const &hint) {
      return db->NameToLabel(hint.label_ix_.name) == label &&
             db->NameToProperty(hint.property_ixs_[0].path[0].name) == property;
    });
  }

  template <class TDbAccessor>
  bool HasVertexPropertyIndex(TDbAccessor *db, storage::PropertyId property) const {
    return std::ranges::any_of(vertex_property_index_hints_, [&](auto const &hint) {
      return db->NameToProperty(hint.property_ixs_[0].path[0].name) == property;
    });
  }

  std::vector<IndexHint> label_index_hints_{};
  std::vector<IndexHint> label_property_index_hints_{};
  std::vector<IndexHint> point_index_hints_{};  // TODO: check this is used somewhere
  std::vector<IndexHint> vertex_property_index_hints_{};
};

}  // namespace memgraph::query::plan
