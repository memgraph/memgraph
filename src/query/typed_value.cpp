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

#include "query/typed_value.hpp"

#include <fmt/format.h>
#include <chrono>
#include <cmath>
#include <iosfwd>
#include <memory>
#include <nlohmann/json.hpp>
#include <string_view>
#include <utility>

#include "query/fmt.hpp"
#include "query/graph.hpp"
#include "query/relations/comparability.hpp"
#include "query/relations/equality.hpp"
#include "query/relations/equivalence.hpp"
#include "query/virtual_edge.hpp"
#include "query/virtual_graph.hpp"
#include "query/virtual_node.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/temporal.hpp"
#include "utils/logging.hpp"
#include "utils/memory.hpp"
#include "utils/temporal.hpp"

import memgraph.utils.fnv;

namespace memgraph::query {

namespace {

/// An embedding naming the index that holds its coordinates and carrying none of them. Two reads
/// leave one: a read that deliberately leaves it a reference, which only the code that made the
/// read can resolve, because answering takes a further read of the record; and a read for the
/// coordinates that the index no longer held them for. Neither leaves anything to answer a value
/// with, and a list of no elements would be indistinguishable from a vector that is genuinely
/// empty.
constexpr auto kEmbeddingWithoutItsCoordinates =
    "An embedding naming a vector index and carrying none of its coordinates cannot be read as a value";

}  // namespace

TypedValue::TypedValue(std::vector<TypedValue> &&other, allocator_type alloc)
    : alloc_{alloc},
      list_v{
          std::make_move_iterator(other.begin()),
          std::make_move_iterator(other.end()),
          alloc_,
      },
      type_(Type::List) {}

TypedValue::TypedValue(TMap &&other) : TypedValue(std::move(other), other.get_allocator()) {}

TypedValue::TypedValue(std::map<std::string, TypedValue> &&other, allocator_type alloc)
    : alloc_{alloc},
      map_v{std::make_move_iterator(other.begin()), std::make_move_iterator(other.end()), alloc_},
      type_(Type::Map) {}

TypedValue::TypedValue(TMap &&other, allocator_type alloc)
    : alloc_{alloc}, map_v{std::move(other), alloc_}, type_(Type::Map) {}

TypedValue::TypedValue(Path &&path) : TypedValue(std::move(path), path.get_allocator()) {}

TypedValue::TypedValue(Path &&path, allocator_type alloc) : alloc_{alloc}, type_(Type::Path) {
  auto *path_ptr = utils::Allocator<Path>(alloc_).new_object<Path>(std::move(path));
  alloc_trait::construct(alloc_, &path_v, path_ptr);
}

TypedValue::TypedValue(Graph &&graph) : TypedValue(std::move(graph), graph.get_allocator()) {}

TypedValue::TypedValue(Graph &&graph, allocator_type alloc) : alloc_{alloc}, type_(Type::Graph) {
  auto *graph_ptr = utils::Allocator<Graph>(alloc_).new_object<Graph>(std::move(graph));
  alloc_trait::construct(alloc_, &graph_v, graph_ptr);
}

TypedValue::TypedValue(VirtualGraph &&graph) : TypedValue(std::move(graph), graph.get_allocator()) {}

TypedValue::TypedValue(VirtualGraph &&graph, allocator_type alloc) : alloc_{alloc}, type_(Type::VirtualGraph) {
  auto *graph_ptr = utils::Allocator<VirtualGraph>(alloc_).new_object<VirtualGraph>(std::move(graph));
  alloc_trait::construct(alloc_, &virtual_graph_v, graph_ptr);
}

TypedValue::TypedValue(const VirtualEdge &ve, allocator_type alloc) : alloc_{alloc}, type_(Type::VirtualEdge) {
  auto *ptr = utils::Allocator<VirtualEdge>(alloc_).new_object<VirtualEdge>(ve);
  alloc_trait::construct(alloc_, &virtual_edge_v, ptr);
}

TypedValue::TypedValue(const VirtualNode &vn, allocator_type alloc) : alloc_{alloc}, type_(Type::VirtualNode) {
  auto *ptr = utils::Allocator<VirtualNode>(alloc_).new_object<VirtualNode>(vn);
  alloc_trait::construct(alloc_, &virtual_node_v, ptr);
}

TypedValue::TypedValue(VirtualEdge &&ve, allocator_type alloc) : alloc_{alloc}, type_(Type::VirtualEdge) {
  auto *ptr = utils::Allocator<VirtualEdge>(alloc_).new_object<VirtualEdge>(std::move(ve));
  alloc_trait::construct(alloc_, &virtual_edge_v, ptr);
}

TypedValue::TypedValue(VirtualNode &&vn, allocator_type alloc) : alloc_{alloc}, type_(Type::VirtualNode) {
  auto *ptr = utils::Allocator<VirtualNode>(alloc_).new_object<VirtualNode>(std::move(vn));
  alloc_trait::construct(alloc_, &virtual_node_v, ptr);
}

TypedValue::TypedValue(const storage::PropertyValue &value, storage::NameIdMapper *name_id_mapper)
    // TODO: MemoryResource in storage::PropertyValue
    : TypedValue(value, name_id_mapper, utils::NewDeleteResource()) {}

TypedValue::TypedValue(const storage::PropertyValue &value, storage::NameIdMapper *name_id_mapper, allocator_type alloc)
    : alloc_{alloc} {
  switch (value.type()) {
    case storage::PropertyValue::Type::Null:
      type_ = Type::Null;
      return;
    case storage::PropertyValue::Type::Bool:
      type_ = Type::Bool;
      alloc_trait::construct(alloc_, &held_inline_.bool_v, value.ValueBool());
      return;
    case storage::PropertyValue::Type::Int:
      type_ = Type::Int;
      alloc_trait::construct(alloc_, &held_inline_.int_v, value.ValueInt());
      return;
    case storage::PropertyValue::Type::Double:
      type_ = Type::Double;
      alloc_trait::construct(alloc_, &held_inline_.double_v, value.ValueDouble());
      return;
    case storage::PropertyValue::Type::String:
      type_ = Type::String;
      alloc_trait::construct(alloc_, &string_v, value.ValueString());
      return;
    case storage::PropertyValue::Type::List: {
      type_ = Type::List;
      const auto &vec = value.ValueList();
      alloc_trait::construct(alloc_, &list_v);
      for (const auto &v : vec) {
        list_v.emplace_back(v, name_id_mapper);
      }
      return;
    }
    case storage::PropertyValue::Type::NumericList: {
      type_ = Type::List;
      const auto &vec = value.ValueNumericList();
      alloc_trait::construct(alloc_, &list_v);
      for (const auto &v : vec) {
        if (std::holds_alternative<int>(v)) {
          list_v.emplace_back(std::get<int>(v));
        } else {
          list_v.emplace_back(std::get<double>(v));
        }
      }
      return;
    }
    case storage::PropertyValue::Type::IntList: {
      type_ = Type::List;
      const auto &vec = value.ValueIntList();
      alloc_trait::construct(alloc_, &list_v);
      for (const auto &v : vec) {
        list_v.emplace_back(v);
      }
      return;
    }
    case storage::PropertyValue::Type::DoubleList: {
      type_ = Type::List;
      const auto &vec = value.ValueDoubleList();
      alloc_trait::construct(alloc_, &list_v);
      for (const auto &v : vec) {
        list_v.emplace_back(v);
      }
      return;
    }
    case storage::PropertyValue::Type::Map: {
      if (!name_id_mapper) {
        throw std::runtime_error("NameIdMapper is required for TypedValue::Map");
      }
      type_ = Type::Map;
      const auto &map = value.ValueMap();
      alloc_trait::construct(alloc, &map_v);
      for (const auto &kv : map) {
        auto key = name_id_mapper->IdToName(kv.first.AsUint());
        map_v.emplace(TString(key, alloc), TypedValue(kv.second, name_id_mapper, alloc));
      }
      return;
    }
    case storage::PropertyValue::Type::TemporalData: {
      const auto &temporal_data = value.ValueTemporalData();
      switch (temporal_data.type) {
        case storage::TemporalType::Date: {
          type_ = Type::Date;
          alloc_trait::construct(alloc_, &held_inline_.date_v, std::chrono::microseconds{temporal_data.microseconds});
          break;
        }
        case storage::TemporalType::LocalTime: {
          type_ = Type::LocalTime;
          alloc_trait::construct(alloc_, &held_inline_.local_time_v, temporal_data.microseconds);
          break;
        }
        case storage::TemporalType::LocalDateTime: {
          type_ = Type::LocalDateTime;
          alloc_trait::construct(alloc_, &held_inline_.local_date_time_v, temporal_data.microseconds);
          break;
        }
        case storage::TemporalType::Duration: {
          type_ = Type::Duration;
          alloc_trait::construct(alloc_, &held_inline_.duration_v, temporal_data.microseconds);
          break;
        }
      }
      return;
    }
    case storage::PropertyValue::Type::ZonedTemporalData: {
      const auto &zoned_temporal_data = value.ValueZonedTemporalData();
      switch (zoned_temporal_data.type) {
        case storage::ZonedTemporalType::ZonedDateTime: {
          type_ = Type::ZonedDateTime;
          alloc_trait::construct(
              alloc_, &held_inline_.zoned_date_time_v, zoned_temporal_data.microseconds, zoned_temporal_data.timezone);
          break;
        }
      }
      return;
    }
    case storage::PropertyValue::Type::Enum: {
      type_ = Type::Enum;
      alloc_trait::construct(alloc_, &held_inline_.enum_v, value.ValueEnum());
      return;
    }
    case storage::PropertyValue::Type::Point2d: {
      type_ = Type::Point2d;
      alloc_trait::construct(alloc_, &held_inline_.point_2d_v, value.ValuePoint2d());
      return;
    }
    case storage::PropertyValue::Type::Point3d: {
      type_ = Type::Point3d;
      alloc_trait::construct(alloc_, &held_inline_.point_3d_v, value.ValuePoint3d());
      return;
    }
    case storage::PropertyValue::Type::VectorIndexId: {
      const auto &vec = value.ValueVectorIndexList();
      if (vec.empty()) throw TypedValueException(kEmbeddingWithoutItsCoordinates);
      type_ = Type::List;
      alloc_trait::construct(alloc_, &list_v, vec.cbegin(), vec.cend());
      return;
    }
  }
  LOG_FATAL("Unsupported type");
}

TypedValue::TypedValue(storage::PropertyValue &&other, storage::NameIdMapper *name_id_mapper) /* noexcept */
    // TODO: MemoryResource in storage::PropertyValue, so this can be noexcept
    : TypedValue(std::move(other), name_id_mapper, utils::NewDeleteResource()) {}

TypedValue::TypedValue(storage::PropertyValue &&other, storage::NameIdMapper *name_id_mapper, allocator_type alloc)
    : alloc_{alloc} {
  switch (other.type()) {
    case storage::PropertyValue::Type::Null:
      type_ = Type::Null;
      break;
    case storage::PropertyValue::Type::Bool:
      type_ = Type::Bool;
      alloc_trait::construct(alloc_, &held_inline_.bool_v, other.ValueBool());
      break;
    case storage::PropertyValue::Type::Int:
      type_ = Type::Int;
      alloc_trait::construct(alloc_, &held_inline_.int_v, other.ValueInt());
      break;
    case storage::PropertyValue::Type::Double:
      type_ = Type::Double;
      alloc_trait::construct(alloc_, &held_inline_.double_v, other.ValueDouble());
      break;
    case storage::PropertyValue::Type::String:
      type_ = Type::String;
      // PropertyValue uses std::allocator, hence copy here
      alloc_trait::construct(alloc_, &string_v, other.ValueString());
      break;
    case storage::PropertyValue::Type::List: {
      type_ = Type::List;
      auto &vec = other.ValueList();
      // PropertyValue uses std::allocator, hence copy here
      alloc_trait::construct(alloc_, &list_v);
      for (const auto &v : vec) {
        list_v.emplace_back(v, name_id_mapper);
      }
      break;
    }
    case storage::PropertyValue::Type::NumericList: {
      type_ = Type::List;
      auto &vec = other.ValueNumericList();
      alloc_trait::construct(alloc_, &list_v);
      for (const auto &v : vec) {
        if (std::holds_alternative<int>(v)) {
          list_v.emplace_back(std::get<int>(v));
        } else {
          list_v.emplace_back(std::get<double>(v));
        }
      }
      break;
    }
    case storage::PropertyValue::Type::IntList: {
      type_ = Type::List;
      auto &vec = other.ValueIntList();
      alloc_trait::construct(alloc_, &list_v);
      for (const auto &v : vec) {
        list_v.emplace_back(v);
      }
      break;
    }
    case storage::PropertyValue::Type::DoubleList: {
      type_ = Type::List;
      auto &vec = other.ValueDoubleList();
      alloc_trait::construct(alloc_, &list_v);
      for (const auto &v : vec) {
        list_v.emplace_back(v);
      }
      break;
    }
    case storage::PropertyValue::Type::Map: {
      if (!name_id_mapper) {
        throw TypedValueException("NameIdMapper is required for TypedValue::Map");
      }
      type_ = Type::Map;
      auto &map = other.ValueMap();
      alloc_trait::construct(alloc_, &map_v);
      // PropertyValue uses std::allocator, hence copy here
      for (const auto &kv : map) {
        auto key = name_id_mapper->IdToName(kv.first.AsUint());
        map_v.emplace(TString(key, alloc), TypedValue(kv.second, name_id_mapper, alloc));
      }
      break;
    }
    case storage::PropertyValue::Type::TemporalData: {
      const auto &temporal_data = other.ValueTemporalData();
      switch (temporal_data.type) {
        case storage::TemporalType::Date: {
          type_ = Type::Date;
          alloc_trait::construct(alloc_, &held_inline_.date_v, std::chrono::microseconds{temporal_data.microseconds});
          break;
        }
        case storage::TemporalType::LocalTime: {
          type_ = Type::LocalTime;
          alloc_trait::construct(alloc_, &held_inline_.local_time_v, temporal_data.microseconds);
          break;
        }
        case storage::TemporalType::LocalDateTime: {
          type_ = Type::LocalDateTime;
          alloc_trait::construct(alloc_, &held_inline_.local_date_time_v, temporal_data.microseconds);
          break;
        }
        case storage::TemporalType::Duration: {
          type_ = Type::Duration;
          alloc_trait::construct(alloc_, &held_inline_.duration_v, temporal_data.microseconds);
          break;
        }
      }
      break;
    }
    case storage::PropertyValue::Type::ZonedTemporalData: {
      const auto &zoned_temporal_data = other.ValueZonedTemporalData();
      switch (zoned_temporal_data.type) {
        case storage::ZonedTemporalType::ZonedDateTime: {
          type_ = Type::ZonedDateTime;
          alloc_trait::construct(
              alloc_, &held_inline_.zoned_date_time_v, zoned_temporal_data.microseconds, zoned_temporal_data.timezone);
          break;
        }
      }
      break;
    }
    case storage::PropertyValue::Type::Enum: {
      type_ = Type::Enum;
      alloc_trait::construct(alloc_, &held_inline_.enum_v, other.ValueEnum());
      break;
    }
    case storage::PropertyValue::Type::Point2d: {
      type_ = Type::Point2d;
      alloc_trait::construct(alloc_, &held_inline_.point_2d_v, other.ValuePoint2d());
      break;
    }
    case storage::PropertyValue::Type::Point3d: {
      type_ = Type::Point3d;
      alloc_trait::construct(alloc_, &held_inline_.point_3d_v, other.ValuePoint3d());
      break;
    }
    case storage::PropertyValue::Type::VectorIndexId: {
      const auto &vec = other.ValueVectorIndexList();
      if (vec.empty()) throw TypedValueException(kEmbeddingWithoutItsCoordinates);
      type_ = Type::List;
      alloc_trait::construct(alloc_, &list_v, vec.cbegin(), vec.cend());
      break;
    }
  }

  other = storage::PropertyValue();
}

TypedValue::TypedValue(const storage::ExternalPropertyValue &value)
    // TODO: MemoryResource in storage::ExternalPropertyValue
    : TypedValue(value, utils::NewDeleteResource()) {}

TypedValue::TypedValue(const storage::ExternalPropertyValue &value, allocator_type alloc) : alloc_{alloc} {
  switch (value.type()) {
    case storage::PropertyValue::Type::Null:
      type_ = Type::Null;
      return;
    case storage::PropertyValue::Type::Bool:
      type_ = Type::Bool;
      alloc_trait::construct(alloc_, &held_inline_.bool_v, value.ValueBool());
      return;
    case storage::PropertyValue::Type::Int:
      type_ = Type::Int;
      alloc_trait::construct(alloc_, &held_inline_.int_v, value.ValueInt());
      return;
    case storage::PropertyValue::Type::Double:
      type_ = Type::Double;
      alloc_trait::construct(alloc_, &held_inline_.double_v, value.ValueDouble());
      return;
    case storage::PropertyValue::Type::String:
      type_ = Type::String;
      alloc_trait::construct(alloc_, &string_v, value.ValueString());
      return;
    case storage::PropertyValue::Type::List: {
      type_ = Type::List;
      const auto &vec = value.ValueList();
      alloc_trait::construct(alloc_, &list_v, vec.cbegin(), vec.cend());
      return;
    }
    case storage::PropertyValue::Type::NumericList: {
      type_ = Type::List;
      const auto &vec = value.ValueNumericList();
      alloc_trait::construct(alloc_, &list_v);
      for (const auto &v : vec) {
        if (std::holds_alternative<int>(v)) {
          list_v.emplace_back(std::get<int>(v));
        } else {
          list_v.emplace_back(std::get<double>(v));
        }
      }
      return;
    }
    case storage::PropertyValue::Type::IntList: {
      type_ = Type::List;
      const auto &vec = value.ValueIntList();
      alloc_trait::construct(alloc_, &list_v);
      for (const auto &v : vec) {
        list_v.emplace_back(v);
      }
      return;
    }
    case storage::PropertyValue::Type::DoubleList: {
      type_ = Type::List;
      const auto &vec = value.ValueDoubleList();
      alloc_trait::construct(alloc_, &list_v);
      for (const auto &v : vec) {
        list_v.emplace_back(v);
      }
      return;
    }
    case storage::PropertyValue::Type::Map: {
      type_ = Type::Map;
      const auto &map = value.ValueMap();
      alloc_trait::construct(alloc_, &map_v, map.cbegin(), map.cend());
      return;
    }
    case storage::PropertyValue::Type::TemporalData: {
      const auto &temporal_data = value.ValueTemporalData();
      switch (temporal_data.type) {
        case storage::TemporalType::Date: {
          type_ = Type::Date;
          alloc_trait::construct(alloc_, &held_inline_.date_v, std::chrono::microseconds{temporal_data.microseconds});
          break;
        }
        case storage::TemporalType::LocalTime: {
          type_ = Type::LocalTime;
          alloc_trait::construct(alloc_, &held_inline_.local_time_v, temporal_data.microseconds);
          break;
        }
        case storage::TemporalType::LocalDateTime: {
          type_ = Type::LocalDateTime;
          alloc_trait::construct(alloc_, &held_inline_.local_date_time_v, temporal_data.microseconds);
          break;
        }
        case storage::TemporalType::Duration: {
          type_ = Type::Duration;
          alloc_trait::construct(alloc_, &held_inline_.duration_v, temporal_data.microseconds);
          break;
        }
      }
      return;
    }
    case storage::PropertyValue::Type::ZonedTemporalData: {
      const auto &zoned_temporal_data = value.ValueZonedTemporalData();
      switch (zoned_temporal_data.type) {
        case storage::ZonedTemporalType::ZonedDateTime: {
          type_ = Type::ZonedDateTime;
          alloc_trait::construct(
              alloc_, &held_inline_.zoned_date_time_v, zoned_temporal_data.microseconds, zoned_temporal_data.timezone);
          break;
        }
      }
      return;
    }
    case storage::PropertyValue::Type::Enum: {
      type_ = Type::Enum;
      alloc_trait::construct(alloc_, &held_inline_.enum_v, value.ValueEnum());
      return;
    }
    case storage::PropertyValue::Type::Point2d: {
      type_ = Type::Point2d;
      alloc_trait::construct(alloc_, &held_inline_.point_2d_v, value.ValuePoint2d());
      return;
    }
    case storage::PropertyValue::Type::Point3d: {
      type_ = Type::Point3d;
      alloc_trait::construct(alloc_, &held_inline_.point_3d_v, value.ValuePoint3d());
      return;
    }
    case storage::PropertyValue::Type::VectorIndexId: {
      const auto &vec = value.ValueVectorIndexList();
      if (vec.empty()) throw TypedValueException(kEmbeddingWithoutItsCoordinates);
      type_ = Type::List;
      alloc_trait::construct(alloc_, &list_v, vec.cbegin(), vec.cend());
      return;
    }
  }
  LOG_FATAL("Unsupported type");
}

TypedValue::TypedValue(storage::ExternalPropertyValue &&other) /* noexcept */
    // TODO: MemoryResource in storage::ExternalPropertyValue, so this can be noexcept
    : TypedValue(std::move(other), utils::NewDeleteResource()) {}

TypedValue::TypedValue(storage::ExternalPropertyValue &&other, allocator_type alloc) : alloc_{alloc} {
  switch (other.type()) {
    case storage::PropertyValue::Type::Null:
      type_ = Type::Null;
      break;
    case storage::PropertyValue::Type::Bool:
      type_ = Type::Bool;
      alloc_trait::construct(alloc_, &held_inline_.bool_v, other.ValueBool());
      break;
    case storage::PropertyValue::Type::Int:
      type_ = Type::Int;
      alloc_trait::construct(alloc_, &held_inline_.int_v, other.ValueInt());
      break;
    case storage::PropertyValue::Type::Double:
      type_ = Type::Double;
      alloc_trait::construct(alloc_, &held_inline_.double_v, other.ValueDouble());
      break;
    case storage::PropertyValue::Type::String:
      type_ = Type::String;
      // PropertyValue uses std::allocator, hence copy here
      alloc_trait::construct(alloc_, &string_v, other.ValueString());
      break;
    case storage::PropertyValue::Type::List: {
      type_ = Type::List;
      auto &vec = other.ValueList();
      // PropertyValue uses std::allocator, hence copy here
      alloc_trait::construct(alloc_, &list_v, vec.cbegin(), vec.cend());
      break;
    }
    case storage::PropertyValue::Type::NumericList: {
      type_ = Type::List;
      auto &vec = other.ValueNumericList();
      alloc_trait::construct(alloc_, &list_v);
      for (const auto &v : vec) {
        if (std::holds_alternative<int>(v)) {
          list_v.emplace_back(std::get<int>(v));
        } else {
          list_v.emplace_back(std::get<double>(v));
        }
      }
      break;
    }
    case storage::PropertyValue::Type::IntList: {
      type_ = Type::List;
      auto &vec = other.ValueIntList();
      alloc_trait::construct(alloc_, &list_v);
      for (const auto &v : vec) {
        list_v.emplace_back(v);
      }
      break;
    }
    case storage::PropertyValue::Type::DoubleList: {
      type_ = Type::List;
      auto &vec = other.ValueDoubleList();
      alloc_trait::construct(alloc_, &list_v);
      for (const auto &v : vec) {
        list_v.emplace_back(v);
      }
      break;
    }
    case storage::PropertyValue::Type::Map: {
      type_ = Type::Map;
      auto &map = other.ValueMap();
      // PropertyValue uses std::allocator, hence copy here
      alloc_trait::construct(alloc_, &map_v, map.cbegin(), map.cend());
      break;
    }
    case storage::PropertyValue::Type::TemporalData: {
      const auto &temporal_data = other.ValueTemporalData();
      switch (temporal_data.type) {
        case storage::TemporalType::Date: {
          type_ = Type::Date;
          alloc_trait::construct(alloc_, &held_inline_.date_v, std::chrono::microseconds{temporal_data.microseconds});
          break;
        }
        case storage::TemporalType::LocalTime: {
          type_ = Type::LocalTime;
          alloc_trait::construct(alloc_, &held_inline_.local_time_v, temporal_data.microseconds);
          break;
        }
        case storage::TemporalType::LocalDateTime: {
          type_ = Type::LocalDateTime;
          alloc_trait::construct(alloc_, &held_inline_.local_date_time_v, temporal_data.microseconds);
          break;
        }
        case storage::TemporalType::Duration: {
          type_ = Type::Duration;
          alloc_trait::construct(alloc_, &held_inline_.duration_v, temporal_data.microseconds);
          break;
        }
      }
      break;
    }
    case storage::PropertyValue::Type::ZonedTemporalData: {
      const auto &zoned_temporal_data = other.ValueZonedTemporalData();
      switch (zoned_temporal_data.type) {
        case storage::ZonedTemporalType::ZonedDateTime: {
          type_ = Type::ZonedDateTime;
          alloc_trait::construct(
              alloc_, &held_inline_.zoned_date_time_v, zoned_temporal_data.microseconds, zoned_temporal_data.timezone);
          break;
        }
      }
      break;
    }
    case storage::PropertyValue::Type::Enum: {
      type_ = Type::Enum;
      alloc_trait::construct(alloc_, &held_inline_.enum_v, other.ValueEnum());
      break;
    }
    case storage::PropertyValue::Type::Point2d: {
      type_ = Type::Point2d;
      alloc_trait::construct(alloc_, &held_inline_.point_2d_v, other.ValuePoint2d());
      break;
    }
    case storage::PropertyValue::Type::Point3d: {
      type_ = Type::Point3d;
      alloc_trait::construct(alloc_, &held_inline_.point_3d_v, other.ValuePoint3d());
      break;
    }
    case storage::PropertyValue::Type::VectorIndexId: {
      const auto &vec = other.ValueVectorIndexList();
      if (vec.empty()) throw TypedValueException(kEmbeddingWithoutItsCoordinates);
      type_ = Type::List;
      alloc_trait::construct(alloc_, &list_v, vec.cbegin(), vec.cend());
      break;
    }
  }

  other = storage::ExternalPropertyValue();
}

TypedValue::operator storage::ExternalPropertyValue() const {
  switch (type_) {
    case TypedValue::Type::Null:
      return storage::ExternalPropertyValue();
    case TypedValue::Type::Bool:
      return storage::ExternalPropertyValue(held_inline_.bool_v);
    case TypedValue::Type::Int:
      return storage::ExternalPropertyValue(held_inline_.int_v);
    case TypedValue::Type::Double:
      return storage::ExternalPropertyValue(held_inline_.double_v);
    case TypedValue::Type::String:
      return storage::ExternalPropertyValue(std::string(string_v));
    case TypedValue::Type::List:
      return storage::ExternalPropertyValue(std::vector<storage::ExternalPropertyValue>(list_v.begin(), list_v.end()));
    case TypedValue::Type::Map: {
      storage::ExternalPropertyValue::map_t map;
      for (const auto &kv : map_v) map.emplace(kv.first, kv.second);
      return storage::ExternalPropertyValue(std::move(map));
    }
    case Type::Date:
      return storage::ExternalPropertyValue(
          storage::TemporalData{storage::TemporalType::Date, held_inline_.date_v.MicrosecondsSinceEpoch()});
    case Type::LocalTime:
      return storage::ExternalPropertyValue(
          storage::TemporalData{storage::TemporalType::LocalTime, held_inline_.local_time_v.MicrosecondsSinceEpoch()});
    case Type::LocalDateTime:
      // Use generic system time (UTC)
      return storage::ExternalPropertyValue(storage::TemporalData{
          storage::TemporalType::LocalDateTime, held_inline_.local_date_time_v.SysMicrosecondsSinceEpoch()});
    case Type::ZonedDateTime:
      return storage::ExternalPropertyValue(
          storage::ZonedTemporalData{storage::ZonedTemporalType::ZonedDateTime,
                                     held_inline_.zoned_date_time_v.SysTimeSinceEpoch(),
                                     held_inline_.zoned_date_time_v.GetTimezone()});
    case Type::Duration:
      return storage::ExternalPropertyValue(
          storage::TemporalData{storage::TemporalType::Duration, held_inline_.duration_v.microseconds});
    case TypedValue::Type::Enum:
      return storage::ExternalPropertyValue(held_inline_.enum_v);
    case TypedValue::Type::Point2d:
      return storage::ExternalPropertyValue(held_inline_.point_2d_v);
    case TypedValue::Type::Point3d:
      return storage::ExternalPropertyValue(held_inline_.point_3d_v);
    case Type::VectorRef: {
      const auto floats = ReadVectorRef();
      std::vector<storage::ExternalPropertyValue> list;
      list.reserve(floats.size());
      for (const float f : floats) list.emplace_back(static_cast<double>(f));
      return storage::ExternalPropertyValue(std::move(list));
    }
    case Type::Vertex:
    case Type::Edge:
    case Type::VirtualEdge:
    case Type::VirtualNode:
    case Type::Path:
    case Type::Graph:
    case Type::VirtualGraph:
    case Type::Function:
      throw TypedValueException("Unsupported conversion from TypedValue to PropertyValue");
  }
}

void TypedValue::CopyComplexValue(TypedValue const &other) {
  // Only a type the constructor could not copy by assigning it arrives here, so the arms for the
  // ones it handles inline never run. They stay so the switch names every type, which is what makes
  // a type added to the enumeration a compile error here rather than a silently uncopied value.
  switch (other.type_) {
    case TypedValue::Type::Null:
    case TypedValue::Type::Bool:
    case Type::Int:
    case Type::Double:
      return;
    case TypedValue::Type::String:
      alloc_trait::construct(alloc_, &string_v, other.string_v);
      return;
    case Type::List:
      alloc_trait::construct(alloc_, &list_v, other.list_v);
      return;
    case Type::Map: {
      alloc_trait::construct(alloc_, &map_v, other.map_v);
      return;
    }
    case Type::Vertex:
      alloc_trait::construct(alloc_, &held_inline_.vertex_v, other.held_inline_.vertex_v);
      return;
    case Type::Edge:
      alloc_trait::construct(alloc_, &held_inline_.edge_v, other.held_inline_.edge_v);
      return;
    case Type::VirtualEdge: {
      auto *ve_ptr = utils::Allocator<VirtualEdge>(alloc_).new_object<VirtualEdge>(*other.virtual_edge_v);
      alloc_trait::construct(alloc_, &virtual_edge_v, ve_ptr);
      return;
    }
    case Type::VirtualNode: {
      auto *vn_ptr = utils::Allocator<VirtualNode>(alloc_).new_object<VirtualNode>(*other.virtual_node_v);
      alloc_trait::construct(alloc_, &virtual_node_v, vn_ptr);
      return;
    }
    case Type::Path: {
      auto *path_ptr = utils::Allocator<Path>(alloc_).new_object<Path>(*other.path_v);
      alloc_trait::construct(alloc_, &path_v, path_ptr);
      return;
    }
    case Type::Date:
      alloc_trait::construct(alloc_, &held_inline_.date_v, other.held_inline_.date_v);
      return;
    case Type::LocalTime:
      alloc_trait::construct(alloc_, &held_inline_.local_time_v, other.held_inline_.local_time_v);
      return;
    case Type::LocalDateTime:
      alloc_trait::construct(alloc_, &held_inline_.local_date_time_v, other.held_inline_.local_date_time_v);
      return;
    case Type::ZonedDateTime:
      alloc_trait::construct(alloc_, &held_inline_.zoned_date_time_v, other.held_inline_.zoned_date_time_v);
      return;
    case Type::Duration:
      alloc_trait::construct(alloc_, &held_inline_.duration_v, other.held_inline_.duration_v);
      return;
    case Type::Enum:
      alloc_trait::construct(alloc_, &held_inline_.enum_v, other.held_inline_.enum_v);
      return;
    case Type::Point2d:
      alloc_trait::construct(alloc_, &held_inline_.point_2d_v, other.held_inline_.point_2d_v);
      return;
    case Type::Point3d:
      alloc_trait::construct(alloc_, &held_inline_.point_3d_v, other.held_inline_.point_3d_v);
      return;
    case Type::Function:
      alloc_trait::construct(alloc_, &function_v, other.function_v);
      return;
    case Type::Graph: {
      auto *graph_ptr = utils::Allocator<Graph>(alloc_).new_object<Graph>(*other.graph_v);
      alloc_trait::construct(alloc_, &graph_v, graph_ptr);
      return;
    }
    case Type::VirtualGraph: {
      auto *graph_ptr = utils::Allocator<VirtualGraph>(alloc_).new_object<VirtualGraph>(*other.virtual_graph_v);
      alloc_trait::construct(alloc_, &virtual_graph_v, graph_ptr);
      return;
    }
    case Type::VectorRef:
      std::construct_at(&vector_ref_v, other.vector_ref_v);
      return;
  }
  LOG_FATAL("Unsupported TypedValue::Type");
}

TypedValue::TypedValue(TypedValue &&other) noexcept : TypedValue(std::move(other), other.alloc_) {}

TypedValue::TypedValue(TypedValue &&other, allocator_type alloc) : alloc_{alloc}, type_(other.type_) {
  switch (other.type_) {
    case TypedValue::Type::Null:
      break;
    case TypedValue::Type::Bool:
      alloc_trait::construct(alloc_, &held_inline_.bool_v, other.held_inline_.bool_v);
      break;
    case Type::Int:
      alloc_trait::construct(alloc_, &held_inline_.int_v, other.held_inline_.int_v);
      break;
    case Type::Double:
      alloc_trait::construct(alloc_, &held_inline_.double_v, other.held_inline_.double_v);
      break;
    case TypedValue::Type::String:
      alloc_trait::construct(alloc_, &string_v, std::move(other.string_v));
      break;
    case Type::List:
      alloc_trait::construct(alloc_, &list_v, std::move(other.list_v));
      break;
    case Type::Map: {
      alloc_trait::construct(alloc_, &map_v, std::move(other.map_v));
      break;
    }
    case Type::Vertex:
      alloc_trait::construct(alloc_, &held_inline_.vertex_v, other.held_inline_.vertex_v);
      break;
    case Type::Edge:
      alloc_trait::construct(alloc_, &held_inline_.edge_v, other.held_inline_.edge_v);
      break;
    case Type::VirtualEdge:
      if (other.alloc_ == alloc_) {
        alloc_trait::construct(alloc_, &virtual_edge_v, std::move(other.virtual_edge_v));
      } else {
        auto *ve_ptr = utils::Allocator<VirtualEdge>(alloc_).new_object<VirtualEdge>(std::move(*other.virtual_edge_v));
        alloc_trait::construct(alloc_, &virtual_edge_v, ve_ptr);
      }
      break;
    case Type::VirtualNode:
      if (other.alloc_ == alloc_) {
        alloc_trait::construct(alloc_, &virtual_node_v, std::move(other.virtual_node_v));
      } else {
        auto *vn_ptr = utils::Allocator<VirtualNode>(alloc_).new_object<VirtualNode>(std::move(*other.virtual_node_v));
        alloc_trait::construct(alloc_, &virtual_node_v, vn_ptr);
      }
      break;
    case Type::Path: {
      if (other.alloc_ == alloc_) {
        alloc_trait::construct(alloc_, &path_v, std::move(other.path_v));
      } else {
        auto *path_ptr = utils::Allocator<Path>(alloc_).new_object<Path>(std::move(*other.path_v));
        alloc_trait::construct(alloc_, &path_v, path_ptr);
      }
      break;
    }
    case Type::Date:
      alloc_trait::construct(alloc_, &held_inline_.date_v, other.held_inline_.date_v);
      break;
    case Type::LocalTime:
      alloc_trait::construct(alloc_, &held_inline_.local_time_v, other.held_inline_.local_time_v);
      break;
    case Type::LocalDateTime:
      alloc_trait::construct(alloc_, &held_inline_.local_date_time_v, other.held_inline_.local_date_time_v);
      break;
    case Type::ZonedDateTime:
      alloc_trait::construct(alloc_, &held_inline_.zoned_date_time_v, other.held_inline_.zoned_date_time_v);
      break;
    case Type::Duration:
      alloc_trait::construct(alloc_, &held_inline_.duration_v, other.held_inline_.duration_v);
      break;
    case Type::Enum:
      alloc_trait::construct(alloc_, &held_inline_.enum_v, other.held_inline_.enum_v);
      break;
    case Type::Point2d:
      alloc_trait::construct(alloc_, &held_inline_.point_2d_v, other.held_inline_.point_2d_v);
      break;
    case Type::Point3d:
      alloc_trait::construct(alloc_, &held_inline_.point_3d_v, other.held_inline_.point_3d_v);
      break;
    case Type::Function:
      alloc_trait::construct(alloc_, &function_v, std::move(other.function_v));
      break;
    case Type::Graph:
      if (other.alloc_ == alloc_) {
        alloc_trait::construct(alloc_, &graph_v, std::move(other.graph_v));
      } else {
        auto *graph_ptr = utils::Allocator<Graph>(alloc_).new_object<Graph>(std::move(*other.graph_v));
        alloc_trait::construct(alloc_, &graph_v, graph_ptr);
      }
      break;
    case Type::VirtualGraph:
      if (other.alloc_ == alloc_) {
        alloc_trait::construct(alloc_, &virtual_graph_v, std::move(other.virtual_graph_v));
      } else {
        auto *graph_ptr =
            utils::Allocator<VirtualGraph>(alloc_).new_object<VirtualGraph>(std::move(*other.virtual_graph_v));
        alloc_trait::construct(alloc_, &virtual_graph_v, graph_ptr);
      }
      break;
    case Type::VectorRef:
      std::construct_at(&vector_ref_v, other.vector_ref_v);
      break;
  }
}

storage::PropertyValue TypedValue::ToPropertyValue(storage::NameIdMapper *name_id_mapper) const {
  switch (type_) {
    case TypedValue::Type::Null:
      return storage::PropertyValue();
    case TypedValue::Type::Bool:
      return storage::PropertyValue(held_inline_.bool_v);
    case TypedValue::Type::Int:
      return storage::PropertyValue(held_inline_.int_v);
    case TypedValue::Type::Double:
      return storage::PropertyValue(held_inline_.double_v);
    case TypedValue::Type::String:
      return storage::PropertyValue(std::string(string_v));
    case TypedValue::Type::List: {
      storage::PropertyValue::list_t list;
      bool all_ints = true;
      bool all_doubles = true;
      bool all_numeric = true;
      list.reserve(list_v.size());
      for (const auto &v : list_v) {
        // An integer too wide for the packed form leaves the list boxed, which
        // is the only representation that holds it at the width it was given.
        auto const packable_int = v.IsInt() && storage::FitsAPackedList(v.ValueInt());
        all_ints &= packable_int;
        all_doubles &= v.IsDouble();
        all_numeric &= packable_int || v.IsDouble();
        list.emplace_back(v.ToPropertyValue(name_id_mapper));
      }
      if (all_ints) {
        return storage::PropertyValue(storage::IntListTag{}, std::move(list));
      }
      if (all_doubles) {
        return storage::PropertyValue(storage::DoubleListTag{}, std::move(list));
      }
      if (all_numeric) {
        return storage::PropertyValue(storage::NumericListTag{}, std::move(list));
      }
      return storage::PropertyValue(std::move(list));
    }
    case TypedValue::Type::Map: {
      if (!name_id_mapper) {
        throw TypedValueException("NameIdMapper is required for TypedValue::Map");
      }
      storage::PropertyValue::map_t map;
      for (const auto &kv : map_v) {
        map.emplace(storage::PropertyId::FromUint(name_id_mapper->NameToId(kv.first)),
                    kv.second.ToPropertyValue(name_id_mapper));
      }
      return storage::PropertyValue(std::move(map));
    }
    case Type::Date:
      return storage::PropertyValue(
          storage::TemporalData{storage::TemporalType::Date, held_inline_.date_v.MicrosecondsSinceEpoch()});
    case Type::LocalTime:
      return storage::PropertyValue(
          storage::TemporalData{storage::TemporalType::LocalTime, held_inline_.local_time_v.MicrosecondsSinceEpoch()});
    case Type::LocalDateTime:
      // Use generic system time (UTC)
      return storage::PropertyValue(storage::TemporalData{storage::TemporalType::LocalDateTime,
                                                          held_inline_.local_date_time_v.SysMicrosecondsSinceEpoch()});
    case Type::ZonedDateTime:
      return storage::PropertyValue(storage::ZonedTemporalData{storage::ZonedTemporalType::ZonedDateTime,
                                                               held_inline_.zoned_date_time_v.SysTimeSinceEpoch(),
                                                               held_inline_.zoned_date_time_v.GetTimezone()});
    case Type::Duration:
      return storage::PropertyValue(
          storage::TemporalData{storage::TemporalType::Duration, held_inline_.duration_v.microseconds});
    case TypedValue::Type::Enum:
      return storage::PropertyValue(held_inline_.enum_v);
    case TypedValue::Type::Point2d:
      return storage::PropertyValue(held_inline_.point_2d_v);
    case TypedValue::Type::Point3d:
      return storage::PropertyValue(held_inline_.point_3d_v);
    case Type::VectorRef: {
      // Same DoubleList a literal list of doubles stores, so a persisted copy is re-indexed like any other.
      const auto floats = ReadVectorRef();
      storage::PropertyValue::list_t list;
      list.reserve(floats.size());
      for (const float f : floats) list.emplace_back(static_cast<double>(f));
      return storage::PropertyValue(storage::DoubleListTag{}, std::move(list));
    }
    case Type::Vertex:
    case Type::Edge:
    case Type::VirtualEdge:
    case Type::VirtualNode:
    case Type::Path:
    case Type::Graph:
    case Type::VirtualGraph:
    case Type::Function:
      throw TypedValueException("Unsupported conversion from TypedValue to PropertyValue");
  }
}

__attribute__((cold, noinline)) void TypedValue::ThrowTypeMismatch(Type expected) const {
  throw TypedValueException("TypedValue is of type '{}', not '{}'", type_, expected);
}

std::vector<float> TypedValue::ReadVectorRef() const {
  MG_ASSERT(type_ == Type::VectorRef, "ReadVectorRef called on non-VectorRef TypedValue");
  std::vector<float> floats;
  const bool ok = vector_ref_v.Visit(
      [&](auto const &acc) { return acc.GetVectorInto(vector_ref_v.prop, vector_ref_v.view, floats); });
  if (!ok) floats.clear();
  return floats;
}

void TypedValue::MaterializeInPlace() const {
  if (type_ != Type::VectorRef) return;
  const auto floats = ReadVectorRef();
  TVector list(alloc_);
  list.reserve(floats.size());
  for (const float f : floats) list.emplace_back(static_cast<double>(f));
  std::destroy_at(&vector_ref_v);
  std::construct_at(&list_v, std::move(list));
  type_ = Type::List;
}

const TypedValue::TVector &TypedValue::SlowValueList() const {
  if (type_ == Type::VectorRef) {
    MaterializeInPlace();
    return list_v;
  }
  ThrowTypeMismatch(Type::List);
}

bool TypedValue::ContainsDeleted() const {
  switch (type_) {
    // Value types
    case Type::Null:
    case Type::Bool:
    case Type::Int:
    case Type::Double:
    case Type::String:
    case Type::Date:
    case Type::LocalTime:
    case Type::LocalDateTime:
    case Type::ZonedDateTime:
    case Type::Duration:
    case Type::Enum:
    case Type::Point2d:
    case Type::Point3d:
      return false;
    // Reference types
    case Type::List:
      return std::ranges::any_of(list_v, [](const auto &elem) { return elem.ContainsDeleted(); });
    case Type::Map:
      return std::ranges::any_of(map_v, [](const auto &item) { return item.second.ContainsDeleted(); });
    case Type::Vertex:
#ifdef MG_ENTERPRISE
      return held_inline_.vertex_v.IsDeleted();
#else
      return held_inline_.vertex_v.impl_.vertex_->deleted();
#endif
    case Type::Edge:
      return held_inline_.edge_v.IsDeleted();
    case Type::VirtualEdge:
    case Type::VirtualNode:
      return false;
    case Type::Path:
#ifdef MG_ENTERPRISE
      return std::ranges::any_of(path_v->vertices(), [](auto &vertex_acc) { return vertex_acc.IsDeleted(); }) ||
#else
      return std::ranges::any_of(path_v->vertices(),
                                 [](auto &vertex_acc) { return vertex_acc.impl_.vertex_->deleted(); }) ||
#endif
             std::ranges::any_of(path_v->edges(), [](auto &edge_acc) { return edge_acc.IsDeleted(); });
    case Type::Graph:
    case Type::VirtualGraph:
    case Type::Function:
      throw TypedValueException("Value of unknown type");
    case Type::VectorRef:
      return false;
  }
  return false;
}

bool TypedValue::IsNumeric() const { return IsInt() || IsDouble(); }

bool TypedValue::IsPropertyValue() const {
  switch (type_) {
    case Type::Null:
    case Type::Bool:
    case Type::Int:
    case Type::Double:
    case Type::String:
    case Type::List:
    case Type::Map:
    case Type::Date:
    case Type::LocalTime:
    case Type::LocalDateTime:
    case Type::ZonedDateTime:
    case Type::Duration:
    case Type::Enum:
    case Type::Point2d:
    case Type::Point3d:
    case Type::VectorRef:
      return true;
    case Type::Vertex:
    case Type::Edge:
    case Type::VirtualEdge:
    case Type::VirtualNode:
    case Type::Path:
    case Type::Graph:
    case Type::VirtualGraph:
    case Type::Function:
      return false;
  }
}

std::ostream &operator<<(std::ostream &os, const TypedValue::Type &type) {
  switch (type) {
    case TypedValue::Type::Null:
      return os << "null";
    case TypedValue::Type::Bool:
      return os << "bool";
    case TypedValue::Type::Int:
      return os << "int";
    case TypedValue::Type::Double:
      return os << "double";
    case TypedValue::Type::String:
      return os << "string";
    case TypedValue::Type::List:
      return os << "list";
    case TypedValue::Type::Map:
      return os << "map";
    case TypedValue::Type::Vertex:
      return os << "vertex";
    case TypedValue::Type::Edge:
      return os << "edge";
    case TypedValue::Type::VirtualEdge:
      return os << "virtual_edge";
    case TypedValue::Type::VirtualNode:
      return os << "virtual_node";
    case TypedValue::Type::Path:
      return os << "path";
    case TypedValue::Type::Date:
      return os << "date";
    case TypedValue::Type::LocalTime:
      return os << "local_time";
    case TypedValue::Type::LocalDateTime:
      return os << "local_date_time";
    case TypedValue::Type::ZonedDateTime:
      return os << "zoned_date_time";
    case TypedValue::Type::Duration:
      return os << "duration";
    case TypedValue::Type::Enum:
      return os << "enum";
    case TypedValue::Type::Point2d:
    case TypedValue::Type::Point3d:
      return os << "point";
    case TypedValue::Type::Graph:
      return os << "graph";
    case TypedValue::Type::VirtualGraph:
      return os << "virtual_graph";
    case TypedValue::Type::Function:
      return os << "function";
    case TypedValue::Type::VectorRef:
      return os << "list";
  }
  LOG_FATAL("Unsupported TypedValue::Type");
}

#define DEFINE_TYPED_VALUE_COPY_ASSIGNMENT(type_param, typed_value_type, member) \
  TypedValue &TypedValue::operator=(type_param other) {                          \
    if (this->type_ == TypedValue::Type::typed_value_type) {                     \
      this->member = other;                                                      \
    } else {                                                                     \
      *this = TypedValue(other, alloc_);                                         \
    }                                                                            \
                                                                                 \
    return *this;                                                                \
  }

DEFINE_TYPED_VALUE_COPY_ASSIGNMENT(const char *, String, string_v)
DEFINE_TYPED_VALUE_COPY_ASSIGNMENT(int, Int, held_inline_.int_v)
DEFINE_TYPED_VALUE_COPY_ASSIGNMENT(bool, Bool, held_inline_.bool_v)
DEFINE_TYPED_VALUE_COPY_ASSIGNMENT(int64_t, Int, held_inline_.int_v)
DEFINE_TYPED_VALUE_COPY_ASSIGNMENT(double, Double, held_inline_.double_v)
DEFINE_TYPED_VALUE_COPY_ASSIGNMENT(const std::string_view, String, string_v)
DEFINE_TYPED_VALUE_COPY_ASSIGNMENT(const TypedValue::TVector &, List, list_v)

TypedValue &TypedValue::operator=(const std::vector<TypedValue> &other) {
  if (type_ == Type::List) {
    list_v.reserve(other.size());
    list_v.assign(other.begin(), other.end());
  } else {
    *this = TypedValue(other, alloc_);
  }
  return *this;
}

DEFINE_TYPED_VALUE_COPY_ASSIGNMENT(const TypedValue::TMap &, Map, map_v)

TypedValue &TypedValue::operator=(const std::map<std::string, TypedValue> &other) {
  if (type_ == Type::Map) {
    map_v.clear();
    for (const auto &kv : other) map_v.emplace(TString(kv.first, alloc_), kv.second);
  } else {
    *this = TypedValue(other, alloc_);
  }
  return *this;
}

DEFINE_TYPED_VALUE_COPY_ASSIGNMENT(const VertexAccessor &, Vertex, held_inline_.vertex_v)
DEFINE_TYPED_VALUE_COPY_ASSIGNMENT(const EdgeAccessor &, Edge, held_inline_.edge_v)

TypedValue &TypedValue::operator=(const VirtualEdge &other) {
  if (this->type_ == TypedValue::Type::VirtualEdge) {
    *this->virtual_edge_v = other;
  } else {
    *this = TypedValue(other, alloc_);
  }
  return *this;
}

TypedValue &TypedValue::operator=(const VirtualNode &other) {
  if (this->type_ == TypedValue::Type::VirtualNode) {
    *this->virtual_node_v = other;
  } else {
    *this = TypedValue(other, alloc_);
  }
  return *this;
}

DEFINE_TYPED_VALUE_COPY_ASSIGNMENT(const utils::Date &, Date, held_inline_.date_v)
DEFINE_TYPED_VALUE_COPY_ASSIGNMENT(const utils::LocalTime &, LocalTime, held_inline_.local_time_v)
DEFINE_TYPED_VALUE_COPY_ASSIGNMENT(const utils::LocalDateTime &, LocalDateTime, held_inline_.local_date_time_v)
DEFINE_TYPED_VALUE_COPY_ASSIGNMENT(const utils::ZonedDateTime &, ZonedDateTime, held_inline_.zoned_date_time_v)
DEFINE_TYPED_VALUE_COPY_ASSIGNMENT(const utils::Duration &, Duration, held_inline_.duration_v)
DEFINE_TYPED_VALUE_COPY_ASSIGNMENT(const storage::Enum &, Enum, held_inline_.enum_v)

TypedValue &TypedValue::operator=(const Path &other) {
  if (type_ == Type::Path) {
    auto path = path_v.release();
    if (path) {
      utils::Allocator<Path>(alloc_).delete_object(path);
    }
    auto *path_ptr = utils::Allocator<Path>(alloc_).new_object<Path>(other);
    path_v = std::unique_ptr<Path>(path_ptr);
  } else {
    *this = TypedValue(other, alloc_);
  }
  return *this;
}

#undef DEFINE_TYPED_VALUE_COPY_ASSIGNMENT

#define DEFINE_TYPED_VALUE_MOVE_ASSIGNMENT(type_param, typed_value_type, member) \
  TypedValue &TypedValue::operator=(type_param &&other) {                        \
    if (this->type_ == TypedValue::Type::typed_value_type) {                     \
      this->member = std::move(other);                                           \
    } else {                                                                     \
      *this = TypedValue(std::move(other), alloc_);                              \
    }                                                                            \
    return *this;                                                                \
  }

DEFINE_TYPED_VALUE_MOVE_ASSIGNMENT(TypedValue::TString, String, string_v)
DEFINE_TYPED_VALUE_MOVE_ASSIGNMENT(TypedValue::TVector, List, list_v)

TypedValue &TypedValue::operator=(std::vector<TypedValue> &&other) {
  if (type_ == Type::List) {
    list_v.clear();
    list_v.reserve(other.size());
    for (auto &elem : other) {
      list_v.emplace_back(std::move(elem));
    }
  } else {
    *this = TypedValue(std::move(other), alloc_);
  }
  return *this;
}

DEFINE_TYPED_VALUE_MOVE_ASSIGNMENT(TMap, Map, map_v)

TypedValue &TypedValue::operator=(std::map<std::string, TypedValue> &&other) {
  if (type_ == Type::Map) {
    map_v.clear();
    for (auto &[key, value] : other) {
      map_v.emplace(TString(key, alloc_), TypedValue(std::move(value), alloc_));
    }
  } else {
    *this = TypedValue(std::move(other), alloc_);
  }
  return *this;
}

TypedValue &TypedValue::operator=(Path &&other) {
  if (type_ == Type::Path) {
    auto path = path_v.release();
    if (path) {
      utils::Allocator<Path>(alloc_).delete_object(path);
    }
    path_v = std::unique_ptr<Path>(utils::Allocator<Path>(alloc_).new_object<Path>(std::move(other)));
  } else {
    *this = TypedValue(std::move(other), alloc_);
  }
  return *this;
}

#undef DEFINE_TYPED_VALUE_MOVE_ASSIGNMENT

TypedValue &TypedValue::operator=(const TypedValue &other) {
  static_assert(!alloc_trait::propagate_on_container_copy_assignment::value, "Allocator propagation not implemented");
  if (this != &other) {
    if (type_ == other.type_ && alloc_ == other.alloc_) {
      // same type, copy assign value
      switch (type_) {
        case Type::Null:
          break;
        case Type::Bool:
          held_inline_.bool_v = other.held_inline_.bool_v;
          break;
        case Type::Int:
          held_inline_.int_v = other.held_inline_.int_v;
          break;
        case Type::Double:
          held_inline_.double_v = other.held_inline_.double_v;
          break;
        case Type::String:
          string_v = other.string_v;
          break;
        case Type::List:
          list_v = other.list_v;
          break;
        case Type::Map: {
          map_v = other.map_v;
          break;
        }
        case Type::Vertex:
          held_inline_.vertex_v = other.held_inline_.vertex_v;
          break;
        case Type::Edge:
          held_inline_.edge_v = other.held_inline_.edge_v;
          break;
        case Type::VirtualEdge: {
          auto *ve = virtual_edge_v.release();
          if (ve) {
            utils::Allocator<VirtualEdge>(alloc_).delete_object(ve);
          }
          if (other.virtual_edge_v) {
            auto *ve_ptr = utils::Allocator<VirtualEdge>(alloc_).new_object<VirtualEdge>(*other.virtual_edge_v);
            virtual_edge_v = std::unique_ptr<VirtualEdge>(ve_ptr);
          }
          break;
        }
        case Type::VirtualNode: {
          auto *vn = virtual_node_v.release();
          if (vn) {
            utils::Allocator<VirtualNode>(alloc_).delete_object(vn);
          }
          if (other.virtual_node_v) {
            auto *vn_ptr = utils::Allocator<VirtualNode>(alloc_).new_object<VirtualNode>(*other.virtual_node_v);
            virtual_node_v = std::unique_ptr<VirtualNode>(vn_ptr);
          }
          break;
        }
        case Type::Path: {
          auto *path = path_v.release();
          if (path) {
            utils::Allocator<Path>(alloc_).delete_object(path);
          }
          if (other.path_v) {
            auto *path_ptr = utils::Allocator<Path>(alloc_).new_object<Path>(*other.path_v);
            path_v = std::unique_ptr<Path>(path_ptr);
          }
          break;
        }
        case Type::Date:
          held_inline_.date_v = other.held_inline_.date_v;
          break;
        case Type::LocalTime:
          held_inline_.local_time_v = other.held_inline_.local_time_v;
          break;
        case Type::LocalDateTime:
          held_inline_.local_date_time_v = other.held_inline_.local_date_time_v;
          break;
        case Type::ZonedDateTime:
          held_inline_.zoned_date_time_v = other.held_inline_.zoned_date_time_v;
          break;
        case Type::Duration:
          held_inline_.duration_v = other.held_inline_.duration_v;
          break;
        case Type::Graph: {
          auto *graph = graph_v.release();
          if (graph) {
            utils::Allocator<Graph>(alloc_).delete_object(graph);
          }
          if (other.graph_v) {
            auto *graph_ptr = utils::Allocator<Graph>(alloc_).new_object<Graph>(*other.graph_v);
            graph_v = std::unique_ptr<Graph>(graph_ptr);
          }
          break;
        }
        case Type::VirtualGraph: {
          auto *graph = virtual_graph_v.release();
          if (graph) {
            utils::Allocator<VirtualGraph>(alloc_).delete_object(graph);
          }
          if (other.virtual_graph_v) {
            auto *graph_ptr = utils::Allocator<VirtualGraph>(alloc_).new_object<VirtualGraph>(*other.virtual_graph_v);
            virtual_graph_v = std::unique_ptr<VirtualGraph>(graph_ptr);
          }
          break;
        }
        case Type::Function:
          function_v = other.function_v;
          break;
        case Type::Enum:
          held_inline_.enum_v = other.held_inline_.enum_v;
          break;
        case Type::Point2d:
          held_inline_.point_2d_v = other.held_inline_.point_2d_v;
          break;
        case Type::Point3d:
          held_inline_.point_3d_v = other.held_inline_.point_3d_v;
          break;
        case Type::VectorRef:
          std::construct_at(&vector_ref_v, other.vector_ref_v);
          break;
      }
      return *this;
    }
    // The copy is made in this value's allocator before this value is destroyed, so a copy that throws (e.g. on
    // the memory limit) leaves this value intact. Moving the copy in shares the allocator and cannot throw.
    TypedValue copy(other, alloc_);
    std::destroy_at(this);
    // NOLINTNEXTLINE(cppcoreguidelines-c-copy-assignment-signature,misc-unconventional-assign-operator)
    return *std::construct_at(std::launder(this), std::move(copy));
  }
  return *this;
}

TypedValue &TypedValue::MoveAssignComplex(TypedValue &&other) {
  static_assert(!std::allocator_traits<utils::Allocator<TypedValue>>::propagate_on_container_move_assignment::value,
                "Allocator propagation not implemented");
  if (this != &other) {
    if (type_ == other.type_ && alloc_ == other.alloc_) {
      // same type, move assign value
      switch (type_) {
        case Type::Null:
          break;
        case Type::Bool:
          held_inline_.bool_v = other.held_inline_.bool_v;
          break;
        case Type::Int:
          held_inline_.int_v = other.held_inline_.int_v;
          break;
        case Type::Double:
          held_inline_.double_v = other.held_inline_.double_v;
          break;
        case Type::String:
          string_v = std::move(other.string_v);
          break;
        case Type::List:
          list_v = std::move(other.list_v);
          break;
        case Type::Map: {
          map_v = std::move(other.map_v);
          break;
        }
        case Type::Vertex:
          held_inline_.vertex_v = other.held_inline_.vertex_v;
          break;
        case Type::Edge:
          held_inline_.edge_v = other.held_inline_.edge_v;
          break;
        case Type::VirtualEdge: {
          auto *ve = virtual_edge_v.release();
          if (ve) {
            utils::Allocator<VirtualEdge>(alloc_).delete_object(ve);
          }
          virtual_edge_v = std::move(other.virtual_edge_v);
          break;
        }
        case Type::VirtualNode: {
          auto *vn = virtual_node_v.release();
          if (vn) {
            utils::Allocator<VirtualNode>(alloc_).delete_object(vn);
          }
          virtual_node_v = std::move(other.virtual_node_v);
          break;
        }
        case Type::Path: {
          auto *path = path_v.release();
          if (path) {
            utils::Allocator<Path>(alloc_).delete_object(path);
          }
          path_v = std::move(other.path_v);
          break;
        }
        case Type::Date:
          held_inline_.date_v = other.held_inline_.date_v;
          break;
        case Type::LocalTime:
          held_inline_.local_time_v = other.held_inline_.local_time_v;
          break;
        case Type::LocalDateTime:
          held_inline_.local_date_time_v = other.held_inline_.local_date_time_v;
          break;
        case Type::ZonedDateTime:
          held_inline_.zoned_date_time_v = other.held_inline_.zoned_date_time_v;
          break;
        case Type::Duration:
          held_inline_.duration_v = other.held_inline_.duration_v;
          break;
        case Type::Graph: {
          auto *graph = graph_v.release();
          if (graph) {
            utils::Allocator<Graph>(alloc_).delete_object(graph);
          }
          graph_v = std::move(other.graph_v);
          break;
        }
        case Type::VirtualGraph: {
          auto *graph = virtual_graph_v.release();
          if (graph) {
            utils::Allocator<VirtualGraph>(alloc_).delete_object(graph);
          }
          virtual_graph_v = std::move(other.virtual_graph_v);
          break;
        }
        case Type::Function:
          function_v = std::move(other.function_v);
          break;
        case Type::Enum:
          held_inline_.enum_v = other.held_inline_.enum_v;
          break;
        case Type::Point2d:
          held_inline_.point_2d_v = other.held_inline_.point_2d_v;
          break;
        case Type::Point3d:
          held_inline_.point_3d_v = other.held_inline_.point_3d_v;
          break;
        case Type::VectorRef:
          std::construct_at(&vector_ref_v, other.vector_ref_v);
          break;
      }

      return *this;
    }
    // The replacement is taken from the source before this value is destroyed, for two reasons. The source can
    // be held within this value, as an element of its list is, and destroying this value first would leave the
    // source released and read after its owner. And across allocators the value is copied rather than moved,
    // which can throw (e.g. on the memory limit), and a failure then leaves this value intact. Within one
    // allocator the replacement only takes ownership, so moving it in cannot throw.
    TypedValue moved(std::move(other), alloc_);
    std::destroy_at(this);
    // NOLINTNEXTLINE(cppcoreguidelines-c-copy-assignment-signature,misc-unconventional-assign-operator)
    return *std::construct_at(std::launder(this), std::move(moved));
  }
  return *this;
}

void TypedValue::DestroyValue() {
  // Only a type whose destructor has something to do arrives here, so the arms for the ones the
  // destructor answers inline never run. They stay so the switch names every type, which is what
  // makes a type added to the enumeration a compile error here rather than a leak.
  switch (type_) {
    case Type::Null:
    case Type::Bool:
    case Type::Int:
    case Type::Double:
      break;

      // we need to call destructors for non primitive types since we used
      // placement new
    case Type::String:
      std::destroy_at(&string_v);
      break;
    case Type::List:
      std::destroy_at(&list_v);
      break;
    case Type::Map: {
      std::destroy_at(&map_v);
      break;
    }
    case Type::Vertex:
      std::destroy_at(&held_inline_.vertex_v);
      break;
    case Type::Edge:
      std::destroy_at(&held_inline_.edge_v);
      break;
    case Type::VirtualEdge: {
      auto *ve = virtual_edge_v.release();
      std::destroy_at(&virtual_edge_v);
      if (ve) {
        utils::Allocator<VirtualEdge>(alloc_).delete_object(ve);
      }
      break;
    }
    case Type::VirtualNode: {
      auto *vn = virtual_node_v.release();
      std::destroy_at(&virtual_node_v);
      if (vn) {
        utils::Allocator<VirtualNode>(alloc_).delete_object(vn);
      }
      break;
    }
    case Type::Path: {
      auto *path = path_v.release();
      std::destroy_at(&path_v);
      if (path) {
        utils::Allocator<Path>(alloc_).delete_object(path);
      }
      break;
    }
    case Type::Date:
    case Type::LocalTime:
    case Type::LocalDateTime:
    case Type::Duration:
    case Type::Enum:
    case Type::Point2d:
    case Type::Point3d:
    case Type::ZonedDateTime:
    case Type::VectorRef:
      // Do nothing: std::chrono::time_zone* pointers reference immutable values from the external tz DB;
      // VectorRef is trivially destructible.
      break;
    case Type::Function:
      std::destroy_at(&function_v);
      break;
    case Type::Graph: {
      auto *graph = graph_v.release();
      std::destroy_at(&graph_v);
      if (graph) {
        utils::Allocator<Graph>(alloc_).delete_object(graph);
      }
      break;
    }
    case Type::VirtualGraph: {
      auto *graph = virtual_graph_v.release();
      std::destroy_at(&virtual_graph_v);
      if (graph) {
        utils::Allocator<VirtualGraph>(alloc_).delete_object(graph);
      }
      break;
    }
  }
}

/**
 * Returns the double value of a value.
 * The value MUST be either Double or Int.
 *
 * @param value
 * @return
 */
double ToDouble(const TypedValue &value) {
  switch (value.type()) {
    case TypedValue::Type::Int:
      return (double)value.ValueInt();
    case TypedValue::Type::Double:
      return value.ValueDouble();
    default:
      throw TypedValueException("Unsupported TypedValue::Type conversion to double");
  }
}

TypedValue operator==(const TypedValue &a, const TypedValue &b) {
  // Inlined here on purpose. The relation is reached through this operator by
  // every caller, and the project builds without sibling-call optimisation, so
  // forwarding to it would cost a call frame on every comparison.
  [[clang::always_inline]] return relations::equality::Equal(a, b);
}

TypedValue operator!(const TypedValue &a) {
  if (a.IsNull()) return TypedValue(a.alloc_);
  if (a.IsBool()) return TypedValue(!a.ValueBool(), a.alloc_);
  throw TypedValueException("Invalid logical not operand type (!{})", a.type());
}

TypedValue operator-(const TypedValue &a) {
  if (a.IsNull()) return TypedValue(a.alloc_);
  if (a.IsInt()) return TypedValue(-a.ValueInt(), a.alloc_);
  if (a.IsDouble()) return TypedValue(-a.ValueDouble(), a.alloc_);
  if (a.IsDuration()) return TypedValue(-a.ValueDuration(), a.alloc_);
  throw TypedValueException("Invalid unary minus operand type (-{})", a.type());
}

TypedValue operator+(const TypedValue &a) {
  if (a.IsNull()) return TypedValue(a.alloc_);
  if (a.IsInt()) return TypedValue(+a.ValueInt(), a.alloc_);
  if (a.IsDouble()) return TypedValue(+a.ValueDouble(), a.alloc_);
  throw TypedValueException("Invalid unary plus operand type (+{})", a.type());
}

/**
 * Raises a TypedValueException if the given values do not support arithmetic
 * operations. If they do, nothing happens.
 *
 * @param a First value.
 * @param b Second value.
 * @param string_ok If or not for the given operation it's valid to work with
 *  String values (typically it's OK only for sum).
 *  @param op_name Name of the operation, used only for exception description,
 *  if raised.
 */
inline void EnsureArithmeticallyOk(const TypedValue &a, const TypedValue &b, bool string_ok,
                                   const std::string &op_name) {
  auto is_legal = [string_ok](const TypedValue &value) {
    return value.IsNumeric() || (string_ok && value.type() == TypedValue::Type::String);
  };

  // Note that List and Null can also be valid in arithmetic ops. They are not
  // checked here because they are handled before this check is performed in
  // arithmetic op implementations.

  if (!is_legal(a) || !is_legal(b)) {
    throw TypedValueException("Invalid {} operand types {}, {}", op_name, a.type(), b.type());
  }
}

namespace {

/// Appends @p value to @p out as string concatenation renders it. Appends rather than returns so
/// the only buffer it passes through is the one it ends up in.
void AppendValueTo(TypedValue::TString &out, const TypedValue &value) {
  if (value.IsString()) {
    out.append(value.ValueString());
    return;
  }
  if (value.IsInt()) {
    fmt::format_to(std::back_inserter(out), "{}", value.ValueInt());
    return;
  }
  if (value.IsDouble()) {
    fmt::format_to(std::back_inserter(out), "{}", value.ValueDouble());
    return;
  }
  throw TypedValueException("Unsupported TypedValue::Type conversion to string");
}

std::optional<TypedValue> MaybeDoTemporalTypeAddition(const TypedValue &a, const TypedValue &b) {
  // Duration
  if (a.IsDuration() && b.IsDuration()) {
    return TypedValue(a.ValueDuration() + b.ValueDuration(), a.get_allocator());
  }
  // Date
  if (a.IsDate() && b.IsDuration()) {
    return TypedValue(a.ValueDate() + b.ValueDuration(), a.get_allocator());
  }
  if (a.IsDuration() && b.IsDate()) {
    return TypedValue(a.ValueDuration() + b.ValueDate(), a.get_allocator());
  }
  // LocalTime
  if (a.IsLocalTime() && b.IsDuration()) {
    return TypedValue(a.ValueLocalTime() + b.ValueDuration(), a.get_allocator());
  }
  if (a.IsDuration() && b.IsLocalTime()) {
    return TypedValue(a.ValueDuration() + b.ValueLocalTime(), a.get_allocator());
  }
  // LocalDateTime
  if (a.IsLocalDateTime() && b.IsDuration()) {
    return TypedValue(a.ValueLocalDateTime() + b.ValueDuration(), a.get_allocator());
  }
  if (a.IsDuration() && b.IsLocalDateTime()) {
    return TypedValue(a.ValueDuration() + b.ValueLocalDateTime(), a.get_allocator());
  }
  // ZonedDateTime
  if (a.IsZonedDateTime() && b.IsDuration()) {
    return TypedValue(a.ValueZonedDateTime() + b.ValueDuration(), a.get_allocator());
  }
  if (a.IsDuration() && b.IsZonedDateTime()) {
    return TypedValue(a.ValueDuration() + b.ValueZonedDateTime(), a.get_allocator());
  }
  return std::nullopt;
}

std::optional<TypedValue> MaybeDoTemporalTypeSubtraction(const TypedValue &a, const TypedValue &b) {
  // Duration
  if (a.IsDuration() && b.IsDuration()) {
    return TypedValue(a.ValueDuration() - b.ValueDuration(), a.get_allocator());
  }
  // Date
  if (a.IsDate() && b.IsDuration()) {
    return TypedValue(a.ValueDate() - b.ValueDuration(), a.get_allocator());
  }
  if (a.IsDate() && b.IsDate()) {
    return TypedValue(a.ValueDate() - b.ValueDate(), a.get_allocator());
  }
  // LocalTime
  if (a.IsLocalTime() && b.IsDuration()) {
    return TypedValue(a.ValueLocalTime() - b.ValueDuration(), a.get_allocator());
  }
  if (a.IsLocalTime() && b.IsLocalTime()) {
    return TypedValue(a.ValueLocalTime() - b.ValueLocalTime(), a.get_allocator());
  }
  // LocalDateTime
  if (a.IsLocalDateTime() && b.IsDuration()) {
    return TypedValue(a.ValueLocalDateTime() - b.ValueDuration(), a.get_allocator());
  }
  if (a.IsLocalDateTime() && b.IsLocalDateTime()) {
    return TypedValue(a.ValueLocalDateTime() - b.ValueLocalDateTime(), a.get_allocator());
  }
  // ZonedDateTime
  if (a.IsZonedDateTime() && b.IsDuration()) {
    return TypedValue(a.ValueZonedDateTime() - b.ValueDuration(), a.get_allocator());
  }
  if (a.IsZonedDateTime() && b.IsZonedDateTime()) {
    return TypedValue(a.ValueZonedDateTime() - b.ValueZonedDateTime(), a.get_allocator());
  }
  return std::nullopt;
}
}  // namespace

// TODO: move to switch
TypedValue operator+(const TypedValue &a, const TypedValue &b) {
  if (a.IsNull() || b.IsNull()) return TypedValue(a.alloc_);

  if (a.IsList() || b.IsList()) {
    TypedValue::TVector list(a.alloc_);

    size_t const new_list_size{(a.IsList() ? a.ValueList().size() : 1) + (b.IsList() ? b.ValueList().size() : 1)};
    list.reserve(new_list_size);

    auto append_list = [&list](const TypedValue &v) {
      if (v.IsList()) {
        auto list2 = v.ValueList();
        list.insert(list.end(), list2.begin(), list2.end());
      } else {
        list.push_back(v);
      }
    };
    append_list(a);
    append_list(b);
    return TypedValue(std::move(list), a.alloc_);
  }

  // Shallow merge; the right operand wins on a duplicate key.
  if (a.IsMap() && b.IsMap()) {
    TypedValue::TMap merged(a.ValueMap(), a.alloc_);
    for (const auto &[key, value] : b.ValueMap()) merged.insert_or_assign(key, value);
    return {std::move(merged), a.alloc_};
  }

  // Moved out, not copied: copying a TypedValue selects the default resource, discarding the
  // allocator the helper just gave it.
  if (auto maybe_add = MaybeDoTemporalTypeAddition(a, b); maybe_add) {
    return *std::move(maybe_add);
  }

  EnsureArithmeticallyOk(a, b, true, "addition");
  // no more Bool nor Null, summing works on anything from here onward

  if (a.IsString() || b.IsString()) {
    // Reserved and appended into, so a long accumulator is copied once. A non-string operand is a
    // number, which fits the allowance below.
    constexpr size_t kRoomForANumber = 32;
    auto const appended_size = [](TypedValue const &v) -> size_t {
      return v.IsString() ? v.ValueString().size() : kRoomForANumber;
    };
    TypedValue::TString result(a.alloc_);
    result.reserve(appended_size(a) + appended_size(b));
    AppendValueTo(result, a);
    AppendValueTo(result, b);
    return {std::move(result), a.alloc_};
  }

  // at this point we only have int and double
  if (a.IsDouble() || b.IsDouble()) {
    return TypedValue(ToDouble(a) + ToDouble(b), a.alloc_);
  }
  return TypedValue(a.ValueInt() + b.ValueInt(), a.alloc_);
}

TypedValue operator-(const TypedValue &a, const TypedValue &b) {
  if (a.IsNull() || b.IsNull()) return TypedValue(a.alloc_);
  if (auto maybe_sub = MaybeDoTemporalTypeSubtraction(a, b); maybe_sub) {
    return *std::move(maybe_sub);
  }
  EnsureArithmeticallyOk(a, b, true, "subraction");
  // at this point we only have int and double
  if (a.IsDouble() || b.IsDouble()) {
    return TypedValue(ToDouble(a) - ToDouble(b), a.alloc_);
  }
  return TypedValue(a.ValueInt() - b.ValueInt(), a.alloc_);
}

TypedValue operator/(const TypedValue &a, const TypedValue &b) {
  if (a.IsNull() || b.IsNull()) return TypedValue(a.alloc_);
  EnsureArithmeticallyOk(a, b, false, "division");

  // at this point we only have int and double
  if (a.IsDouble() || b.IsDouble()) {
    return TypedValue(ToDouble(a) / ToDouble(b), a.alloc_);
  } else {
    if (b.ValueInt() == 0LL) throw TypedValueException("Division by zero");
    return TypedValue(a.ValueInt() / b.ValueInt(), a.alloc_);
  }
}

TypedValue operator*(const TypedValue &a, const TypedValue &b) {
  if (a.IsNull() || b.IsNull()) return TypedValue(a.alloc_);
  EnsureArithmeticallyOk(a, b, false, "multiplication");

  // at this point we only have int and double
  if (a.IsDouble() || b.IsDouble()) {
    return TypedValue(ToDouble(a) * ToDouble(b), a.alloc_);
  } else {
    return TypedValue(a.ValueInt() * b.ValueInt(), a.alloc_);
  }
}

TypedValue operator%(const TypedValue &a, const TypedValue &b) {
  if (a.IsNull() || b.IsNull()) return TypedValue(a.alloc_);
  EnsureArithmeticallyOk(a, b, false, "modulo");

  // at this point we only have int and double
  if (a.IsDouble() || b.IsDouble()) {
    return TypedValue(static_cast<double>(fmod(ToDouble(a), ToDouble(b))), a.alloc_);
  } else {
    if (b.ValueInt() == 0LL) throw TypedValueException("Mod with zero");
    return TypedValue(a.ValueInt() % b.ValueInt(), a.alloc_);
  }
}

TypedValue pow(const TypedValue &a, const TypedValue &b) {
  if (a.IsNull() || b.IsNull()) return TypedValue(a.alloc_);
  EnsureArithmeticallyOk(a, b, false, "^");

  return TypedValue(std::pow(ToDouble(a), ToDouble(b)), a.alloc_);
}

inline void EnsureLogicallyOk(const TypedValue &a, const TypedValue &b, const std::string &op_name) {
  if (!((a.IsBool() || a.IsNull()) && (b.IsBool() || b.IsNull()))) {
    throw TypedValueException("Invalid {} operand types({} && {})", op_name, a.type(), b.type());
  }
}

TypedValue operator&&(const TypedValue &a, const TypedValue &b) {
  EnsureLogicallyOk(a, b, "logical AND");
  // at this point we only have null and bool
  // if either operand is false, the result is false
  if (a.IsBool() && !a.ValueBool()) return TypedValue(false, a.alloc_);
  if (b.IsBool() && !b.ValueBool()) return TypedValue(false, a.alloc_);
  if (a.IsNull() || b.IsNull()) return TypedValue(a.alloc_);
  // neither is false, neither is null, thus both are true
  return TypedValue(true, a.alloc_);
}

TypedValue operator||(const TypedValue &a, const TypedValue &b) {
  EnsureLogicallyOk(a, b, "logical OR");
  // at this point we only have null and bool
  // if either operand is true, the result is true
  if (a.IsBool() && a.ValueBool()) return TypedValue(true, a.alloc_);
  if (b.IsBool() && b.ValueBool()) return TypedValue(true, a.alloc_);
  if (a.IsNull() || b.IsNull()) return TypedValue(a.alloc_);
  // neither is true, neither is null, thus both are false
  return TypedValue(false, a.alloc_);
}

TypedValue operator^(const TypedValue &a, const TypedValue &b) {
  EnsureLogicallyOk(a, b, "logical XOR");
  // at this point we only have null and bool
  if (a.IsNull() || b.IsNull())
    return TypedValue(a.alloc_);
  else
    return TypedValue(static_cast<bool>(a.ValueBool() ^ b.ValueBool()), a.alloc_);
}

bool TypedValue::BoolEqual::operator()(const TypedValue &lhs, const TypedValue &rhs) const {
  return relations::equivalence::Equivalent(lhs, rhs);
}

size_t TypedValue::Hash::operator()(const TypedValue &value) const { return relations::equivalence::Hash(value); }

auto GetCRS(TypedValue const &tv) -> std::optional<storage::CoordinateReferenceSystem> {
  switch (tv.type()) {
    using enum TypedValue::Type;
    case Point2d: {
      return tv.held_inline_.point_2d_v.crs();
    }
    case Point3d: {
      return tv.held_inline_.point_3d_v.crs();
    }
    default: {
      return std::nullopt;
    }
  }
}

void to_json(nlohmann::json &j, TypedValue::TVector const &value) {
  j = nlohmann::json::array();
  for (const auto &item : value) {
    nlohmann::json elem;
    to_json(elem, item);
    j.push_back(std::move(elem));
  }
}

void to_json(nlohmann::json &j, TypedValue::TMap const &value) {
  j = nlohmann::json::object();
  for (const auto &[key, val] : value) {
    nlohmann::json elem;
    to_json(elem, val);
    j.emplace(std::string(key), std::move(elem));
  }
}

void to_json(nlohmann::json &j, TypedValue const &value) {
  switch (value.type()) {
    case TypedValue::Type::Null:
      j = nullptr;
      break;
    case TypedValue::Type::Bool:
      j = value.ValueBool();
      break;
    case TypedValue::Type::Int:
      j = value.ValueInt();
      break;
    case TypedValue::Type::Double:
      j = value.ValueDouble();
      break;
    case TypedValue::Type::String:
      j = value.ValueString();
      break;
    case TypedValue::Type::List:
    case TypedValue::Type::VectorRef:
      j = value.ValueList();
      break;
    case TypedValue::Type::Map:
      j = value.ValueMap();
      break;
    default:
      throw utils::BasicException("Unsupported TypedValue type for JSON serialization");
  }
}

void from_json(nlohmann::json const &j, TypedValue &value) {
  if (j.is_null()) {
    value = TypedValue{};
    return;
  }

  if (j.is_boolean()) {
    value = TypedValue(j.get<bool>());
    return;
  }

  if (j.is_number_integer()) {
    value = TypedValue(j.get<int64_t>());
    return;
  }

  if (j.is_number_float()) {
    value = TypedValue(j.get<double>());
    return;
  }

  if (j.is_string()) {
    value = TypedValue(j.get<std::string>());
    return;
  }

  if (j.is_array()) {
    value = TypedValue{j.get<std::vector<TypedValue>>()};
    return;
  }

  if (j.is_object()) {
    value = TypedValue{j.get<std::map<std::string, TypedValue>>()};
    return;
  }

  throw utils::BasicException("Unsupported JSON type for TypedValue deserialization");
}

}  // namespace memgraph::query
