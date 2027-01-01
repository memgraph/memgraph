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
/// Contains private (implementation) declarations and definitions for
/// mg_procedure.h
#pragma once

#include "mg_procedure.h"

#include <array>
#include <memory>
#include <optional>
#include <ostream>
#include <thread>

#include "integrations/kafka/consumer.hpp"
#include "integrations/pulsar/consumer.hpp"
#include "query/context.hpp"
#include "query/db_accessor.hpp"
#include "query/expanded_edges.hpp"
#include "query/frontend/ast/query/auth_query.hpp"
#include "query/frontend/ast/query/graph_access.hpp"
#include "query/procedure/cypher_type_ptr.hpp"
#include "query/typed_value.hpp"
#include "query/virtual_graph.hpp"
#include "storage/v2/point.hpp"
#include "storage/v2/view.hpp"
#include "utils/memory.hpp"
#include "utils/pmr/map.hpp"
#include "utils/pmr/string.hpp"
#include "utils/pmr/vector.hpp"
#include "utils/static_vector.hpp"
#include "utils/temporal.hpp"
#include "utils/variant_helpers.hpp"

/// Wraps memory resource used in custom procedures.
///
/// This should have been `using mgp_memory = memgraph::utils::MemoryResource`, but that's
/// not valid C++ because we have a forward declare `struct mgp_memory` in
/// mg_procedure.h
/// TODO: Make this extendable in C API, so that custom procedure writer can add
/// their own memory management wrappers.
struct mgp_memory {
  memgraph::utils::MemoryResource *impl;
};

/// Immutable container of various values that appear in openCypher.
struct mgp_value {
  /// Allocator type so that STL containers are aware that we need one.
  using allocator_type = memgraph::utils::Allocator<mgp_value>;

  // Construct MGP_VALUE_TYPE_NULL.
  explicit mgp_value(allocator_type) noexcept;

  mgp_value(bool, allocator_type) noexcept;
  mgp_value(int64_t, allocator_type) noexcept;
  mgp_value(double, allocator_type) noexcept;
  /// @throw std::bad_alloc
  mgp_value(const char *, allocator_type);
  /// Take ownership of the mgp_list, MemoryResource must match.
  mgp_value(mgp_list *, allocator_type) noexcept;
  /// Take ownership of the mgp_map, MemoryResource must match.
  mgp_value(mgp_map *, allocator_type) noexcept;
  /// Take ownership of the mgp_vertex, MemoryResource must match.
  mgp_value(mgp_vertex *, allocator_type) noexcept;
  /// Take ownership of the mgp_edge, MemoryResource must match.
  mgp_value(mgp_edge *, allocator_type) noexcept;
  /// Take ownership of the mgp_path, MemoryResource must match.
  mgp_value(mgp_path *, allocator_type) noexcept;

  mgp_value(mgp_date *, allocator_type) noexcept;
  mgp_value(mgp_local_time *, allocator_type) noexcept;
  mgp_value(mgp_local_date_time *, allocator_type) noexcept;
  mgp_value(mgp_duration *, allocator_type) noexcept;
  mgp_value(mgp_zoned_date_time *, allocator_type) noexcept;
  mgp_value(mgp_point_2d *, allocator_type) noexcept;
  mgp_value(mgp_point_3d *, allocator_type) noexcept;
  mgp_value(mgp_enum *, allocator_type) noexcept;

  /// Construct by copying memgraph::query::TypedValue using memgraph::utils::MemoryResource.
  /// mgp_graph is needed to construct mgp_vertex and mgp_edge.
  /// @throw std::bad_alloc
  mgp_value(const memgraph::query::TypedValue &, mgp_graph *, allocator_type);

  /// Construct by copying memgraph::storage::PropertyValue using memgraph::utils::MemoryResource.
  /// @throw std::bad_alloc
  mgp_value(const memgraph::storage::PropertyValue &, memgraph::storage::NameIdMapper *, allocator_type);

  /// Copy construction without memgraph::utils::MemoryResource is not allowed.
  mgp_value(const mgp_value &) = delete;

  /// Copy construct using given memgraph::utils::MemoryResource.
  /// @throw std::bad_alloc
  mgp_value(const mgp_value &, allocator_type);

  /// Move construct using given memgraph::utils::MemoryResource.
  /// @throw std::bad_alloc if MemoryResource is different, so we cannot move.
  mgp_value(mgp_value &&, allocator_type);

  /// Move construct, memgraph::utils::MemoryResource is inherited.
  mgp_value(mgp_value &&other) noexcept : mgp_value(std::move(other), other.alloc) {}

  /// Copy-assignment is not allowed to preserve immutability.
  mgp_value &operator=(const mgp_value &) = delete;

  /// Move-assignment is not allowed to preserve immutability.
  mgp_value &operator=(mgp_value &&) = delete;

  ~mgp_value() noexcept;

  memgraph::utils::MemoryResource *GetMemoryResource() const noexcept { return alloc.resource(); }

  mgp_value_type type;
  allocator_type alloc;

  union {
    bool bool_v;
    int64_t int_v;
    double double_v;
    memgraph::utils::pmr::string string_v;
    // We use pointers so that taking ownership via C API is easier. Besides,
    // mgp_map cannot use incomplete mgp_value type, because that would be
    // undefined behaviour.
    mgp_list *list_v;
    mgp_map *map_v;
    mgp_vertex *vertex_v;
    mgp_edge *edge_v;
    mgp_path *path_v;
    mgp_date *date_v;
    mgp_local_time *local_time_v;
    mgp_local_date_time *local_date_time_v;
    mgp_duration *duration_v;
    mgp_zoned_date_time *zoned_date_time_v;
    mgp_point_2d *point_2d_v;
    mgp_point_3d *point_3d_v;
    mgp_enum *enum_v;
  };
};

inline memgraph::utils::DateParameters MapDateParameters(const mgp_date_parameters *parameters) {
  return {.year = parameters->year, .month = parameters->month, .day = parameters->day};
}

struct mgp_date {
  /// Allocator type so that STL containers are aware that we need one.
  /// We don't actually need this, but it simplifies the C API, because we store
  /// the allocator which was used to allocate `this`.
  using allocator_type = memgraph::utils::Allocator<mgp_date>;

  // Hopefully memgraph::utils::Date copy constructor remains noexcept, so that we can
  // have everything noexcept here.
  static_assert(std::is_nothrow_copy_constructible_v<memgraph::utils::Date>);

  mgp_date(const memgraph::utils::Date &date, allocator_type alloc) noexcept : alloc(alloc), date(date) {}

  mgp_date(const std::string_view string, allocator_type alloc)
      : alloc(alloc), date(memgraph::utils::ParseDateParameters(string).first) {}

  mgp_date(const mgp_date_parameters *parameters, allocator_type alloc)
      : alloc(alloc), date(MapDateParameters(parameters)) {}

  mgp_date(const int64_t microseconds, allocator_type alloc) noexcept
      : alloc(alloc), date(std::chrono::microseconds{microseconds}) {}

  mgp_date(const mgp_date &other, allocator_type alloc) noexcept : alloc(alloc), date(other.date) {}

  mgp_date(mgp_date &&other, allocator_type alloc) noexcept : alloc(alloc), date(other.date) {}

  mgp_date(mgp_date &&other) noexcept : alloc(other.alloc), date(other.date) {}

  /// Copy construction without memgraph::utils::MemoryResource is not allowed.
  mgp_date(const mgp_date &) = delete;

  mgp_date &operator=(const mgp_date &) = delete;
  mgp_date &operator=(mgp_date &&) = delete;

  ~mgp_date() = default;

  memgraph::utils::MemoryResource *GetMemoryResource() const noexcept { return alloc.resource(); }

  allocator_type alloc;
  memgraph::utils::Date date;
};

inline memgraph::utils::LocalTimeParameters MapLocalTimeParameters(const mgp_local_time_parameters *parameters) {
  return {.hour = parameters->hour,
          .minute = parameters->minute,
          .second = parameters->second,
          .millisecond = parameters->millisecond,
          .microsecond = parameters->microsecond};
}

struct mgp_local_time {
  /// Allocator type so that STL containers are aware that we need one.
  /// We don't actually need this, but it simplifies the C API, because we store
  /// the allocator which was used to allocate `this`.
  using allocator_type = memgraph::utils::Allocator<mgp_local_time>;

  // Hopefully memgraph::utils::LocalTime copy constructor remains noexcept, so that we can
  // have everything noexcept here.
  static_assert(std::is_nothrow_copy_constructible_v<memgraph::utils::LocalTime>);

  mgp_local_time(const std::string_view string, allocator_type alloc)
      : alloc(alloc), local_time(memgraph::utils::ParseLocalTimeParameters(string).first) {}

  mgp_local_time(const mgp_local_time_parameters *parameters, allocator_type alloc)
      : alloc(alloc), local_time(MapLocalTimeParameters(parameters)) {}

  mgp_local_time(const memgraph::utils::LocalTime &local_time, allocator_type alloc) noexcept
      : alloc(alloc), local_time(local_time) {}

  mgp_local_time(const int64_t microseconds, allocator_type alloc) noexcept : alloc(alloc), local_time(microseconds) {}

  mgp_local_time(const mgp_local_time &other, allocator_type alloc) noexcept
      : alloc(alloc), local_time(other.local_time) {}

  mgp_local_time(mgp_local_time &&other, allocator_type alloc) noexcept : alloc(alloc), local_time(other.local_time) {}

  mgp_local_time(mgp_local_time &&other) noexcept : alloc(other.alloc), local_time(other.local_time) {}

  /// Copy construction without memgraph::utils::MemoryResource is not allowed.
  mgp_local_time(const mgp_local_time &) = delete;

  mgp_local_time &operator=(const mgp_local_time &) = delete;
  mgp_local_time &operator=(mgp_local_time &&) = delete;

  ~mgp_local_time() = default;

  memgraph::utils::MemoryResource *GetMemoryResource() const noexcept { return alloc.resource(); }

  allocator_type alloc;
  memgraph::utils::LocalTime local_time;
};

inline memgraph::utils::LocalDateTime CreateLocalDateTimeFromString(const std::string_view string) {
  const auto &[date_parameters, local_time_parameters] = memgraph::utils::ParseLocalDateTimeParameters(string);
  return memgraph::utils::LocalDateTime{date_parameters, local_time_parameters};
}

struct mgp_local_date_time {
  /// Allocator type so that STL containers are aware that we need one.
  /// We don't actually need this, but it simplifies the C API, because we store
  /// the allocator which was used to allocate `this`.
  using allocator_type = memgraph::utils::Allocator<mgp_local_date_time>;

  // Hopefully memgraph::utils::LocalDateTime copy constructor remains noexcept, so that we can
  // have everything noexcept here.
  static_assert(std::is_nothrow_copy_constructible_v<memgraph::utils::LocalDateTime>);

  mgp_local_date_time(const memgraph::utils::LocalDateTime &local_date_time, allocator_type alloc) noexcept
      : alloc(alloc), local_date_time(local_date_time) {}

  mgp_local_date_time(const std::string_view string, allocator_type alloc) noexcept
      : alloc(alloc), local_date_time(CreateLocalDateTimeFromString(string)) {}

  mgp_local_date_time(const mgp_local_date_time_parameters *parameters, allocator_type alloc)
      : alloc(alloc),
        local_date_time(MapDateParameters(parameters->date_parameters),
                        MapLocalTimeParameters(parameters->local_time_parameters)) {}

  mgp_local_date_time(const int64_t microseconds, allocator_type alloc) noexcept
      : alloc(alloc), local_date_time(microseconds) {}

  mgp_local_date_time(const mgp_local_date_time &other, allocator_type alloc) noexcept
      : alloc(alloc), local_date_time(other.local_date_time) {}

  mgp_local_date_time(mgp_local_date_time &&other, allocator_type alloc) noexcept
      : alloc(alloc), local_date_time(other.local_date_time) {}

  mgp_local_date_time(mgp_local_date_time &&other) noexcept
      : alloc(other.alloc), local_date_time(other.local_date_time) {}

  /// Copy construction without memgraph::utils::MemoryResource is not allowed.
  mgp_local_date_time(const mgp_local_date_time &) = delete;

  mgp_local_date_time &operator=(const mgp_local_date_time &) = delete;
  mgp_local_date_time &operator=(mgp_local_date_time &&) = delete;

  ~mgp_local_date_time() = default;

  memgraph::utils::MemoryResource *GetMemoryResource() const noexcept { return alloc.resource(); }

  allocator_type alloc;
  memgraph::utils::LocalDateTime local_date_time;
};

inline memgraph::utils::ZonedDateTime CreateZonedDateTimeFromString(const std::string_view string) {
  const auto &[date_parameters, zoned_time_parameters, timezone] =
      memgraph::utils::ParseZonedDateTimeParameters(string);
  return memgraph::utils::ZonedDateTime{date_parameters, zoned_time_parameters, timezone};
}

struct mgp_zoned_date_time {
  /// Allocator type so that STL containers are aware that we need one.
  /// We don't actually need this, but it simplifies the C API, because we store
  /// the allocator which was used to allocate `this`.
  using allocator_type = memgraph::utils::Allocator<mgp_zoned_date_time>;

  // Hopefully memgraph::utils::ZonedDateTime copy constructor remains noexcept, so that we can
  // have everything noexcept here.
  static_assert(std::is_nothrow_copy_constructible_v<memgraph::utils::ZonedDateTime>);

  mgp_zoned_date_time(const memgraph::utils::ZonedDateTime &zoned_date_time, allocator_type alloc) noexcept
      : alloc(alloc), zoned_date_time(zoned_date_time) {}

  mgp_zoned_date_time(const std::string_view string, allocator_type alloc) noexcept
      : alloc(alloc), zoned_date_time(CreateZonedDateTimeFromString(string)) {}

  mgp_zoned_date_time(const mgp_zoned_date_time_parameters *parameters, allocator_type alloc)
      : alloc(alloc),
        zoned_date_time(memgraph::utils::ZonedDateTimeParameters{
            MapDateParameters(parameters->date_parameters),
            MapLocalTimeParameters(parameters->local_time_parameters),
            parameters->is_named_timezone
                ? memgraph::utils::ParseTimezoneFromUserString(
                      std::string_view{parameters->timezone_info.timezone_name})
                : memgraph::utils::Timezone{std::chrono::minutes{parameters->timezone_info.offset_in_minutes}}}) {}

  mgp_zoned_date_time(const mgp_zoned_date_time &other, allocator_type alloc) noexcept
      : alloc(alloc), zoned_date_time(other.zoned_date_time) {}

  mgp_zoned_date_time(mgp_zoned_date_time &&other, allocator_type alloc) noexcept
      : alloc(alloc), zoned_date_time(other.zoned_date_time) {}

  mgp_zoned_date_time(mgp_zoned_date_time &&other) noexcept
      : alloc(other.alloc), zoned_date_time(other.zoned_date_time) {}

  /// Copy construction without memgraph::utils::MemoryResource is not allowed.
  mgp_zoned_date_time(const mgp_zoned_date_time &) = delete;

  mgp_zoned_date_time &operator=(const mgp_zoned_date_time &) = delete;
  mgp_zoned_date_time &operator=(mgp_zoned_date_time &&) = delete;

  ~mgp_zoned_date_time() = default;

  memgraph::utils::MemoryResource *GetMemoryResource() const noexcept { return alloc.resource(); }

  allocator_type alloc;
  memgraph::utils::ZonedDateTime zoned_date_time;
};

inline memgraph::utils::DurationParameters MapDurationParameters(const mgp_duration_parameters *parameters) {
  return {.day = parameters->day,
          .hour = parameters->hour,
          .minute = parameters->minute,
          .second = parameters->second,
          .millisecond = parameters->millisecond,
          .microsecond = parameters->microsecond};
}

struct mgp_duration {
  /// Allocator type so that STL containers are aware that we need one.
  /// We don't actually need this, but it simplifies the C API, because we store
  /// the allocator which was used to allocate `this`.
  using allocator_type = memgraph::utils::Allocator<mgp_duration>;

  // Hopefully memgraph::utils::Duration copy constructor remains noexcept, so that we can
  // have everything noexcept here.
  static_assert(std::is_nothrow_copy_constructible_v<memgraph::utils::Duration>);

  mgp_duration(const std::string_view string, allocator_type alloc)
      : alloc(alloc), duration(memgraph::utils::ParseDurationParameters(string)) {}

  mgp_duration(const mgp_duration_parameters *parameters, allocator_type alloc) noexcept
      : alloc(alloc), duration(MapDurationParameters(parameters)) {}

  mgp_duration(const memgraph::utils::Duration &duration, allocator_type alloc) noexcept
      : alloc(alloc), duration(duration) {}

  mgp_duration(const int64_t microseconds, allocator_type alloc) noexcept : alloc(alloc), duration(microseconds) {}

  mgp_duration(const mgp_duration &other, allocator_type alloc) noexcept : alloc(alloc), duration(other.duration) {}

  mgp_duration(mgp_duration &&other, allocator_type alloc) noexcept : alloc(alloc), duration(other.duration) {}

  mgp_duration(mgp_duration &&other) noexcept : alloc(other.alloc), duration(other.duration) {}

  /// Copy construction without memgraph::utils::MemoryResource is not allowed.
  mgp_duration(const mgp_duration &) = delete;

  mgp_duration &operator=(const mgp_duration &) = delete;
  mgp_duration &operator=(mgp_duration &&) = delete;

  ~mgp_duration() = default;

  memgraph::utils::MemoryResource *GetMemoryResource() const noexcept { return alloc.resource(); }

  allocator_type alloc;
  memgraph::utils::Duration duration;
};

struct mgp_point_2d {
  using allocator_type = memgraph::utils::Allocator<mgp_point_2d>;

  static_assert(std::is_nothrow_copy_constructible_v<memgraph::storage::Point2d>);

  mgp_point_2d(const memgraph::storage::Point2d &point, allocator_type alloc) noexcept : alloc(alloc), point(point) {}

  mgp_point_2d(const mgp_point_2d &other, allocator_type alloc) noexcept : alloc(alloc), point(other.point) {}

  mgp_point_2d(mgp_point_2d &&other, allocator_type alloc) noexcept : alloc(alloc), point(other.point) {}

  mgp_point_2d(mgp_point_2d &&other) noexcept : alloc(other.alloc), point(other.point) {}

  mgp_point_2d(const mgp_point_2d &) = delete;
  mgp_point_2d &operator=(const mgp_point_2d &) = delete;
  mgp_point_2d &operator=(mgp_point_2d &&) = delete;
  ~mgp_point_2d() = default;

  memgraph::utils::MemoryResource *GetMemoryResource() const noexcept { return alloc.resource(); }

  allocator_type alloc;
  memgraph::storage::Point2d point;
};

struct mgp_point_3d {
  using allocator_type = memgraph::utils::Allocator<mgp_point_3d>;

  static_assert(std::is_nothrow_copy_constructible_v<memgraph::storage::Point3d>);

  mgp_point_3d(const memgraph::storage::Point3d &point, allocator_type alloc) noexcept : alloc(alloc), point(point) {}

  mgp_point_3d(const mgp_point_3d &other, allocator_type alloc) noexcept : alloc(alloc), point(other.point) {}

  mgp_point_3d(mgp_point_3d &&other, allocator_type alloc) noexcept : alloc(alloc), point(other.point) {}

  mgp_point_3d(mgp_point_3d &&other) noexcept : alloc(other.alloc), point(other.point) {}

  mgp_point_3d(const mgp_point_3d &) = delete;
  mgp_point_3d &operator=(const mgp_point_3d &) = delete;
  mgp_point_3d &operator=(mgp_point_3d &&) = delete;
  ~mgp_point_3d() = default;

  memgraph::utils::MemoryResource *GetMemoryResource() const noexcept { return alloc.resource(); }

  allocator_type alloc;
  memgraph::storage::Point3d point;
};

struct mgp_enum {
  using allocator_type = memgraph::utils::Allocator<mgp_enum>;

  mgp_enum(std::string_view type_name, std::string_view value_name, allocator_type alloc)
      : alloc(alloc), type_name(type_name, alloc.resource()), value_name(value_name, alloc.resource()) {}

  mgp_enum(const mgp_enum &other, allocator_type alloc)
      : alloc(alloc), type_name(other.type_name, alloc.resource()), value_name(other.value_name, alloc.resource()) {}

  mgp_enum(mgp_enum &&other, allocator_type alloc)
      : alloc(alloc),
        type_name(std::move(other.type_name), alloc.resource()),
        value_name(std::move(other.value_name), alloc.resource()) {}

  mgp_enum(mgp_enum &&other) noexcept
      : alloc(other.alloc), type_name(std::move(other.type_name)), value_name(std::move(other.value_name)) {}

  mgp_enum(const mgp_enum &) = delete;
  mgp_enum &operator=(const mgp_enum &) = delete;
  mgp_enum &operator=(mgp_enum &&) = delete;
  ~mgp_enum() = default;

  memgraph::utils::MemoryResource *GetMemoryResource() const noexcept { return alloc.resource(); }

  allocator_type alloc;
  memgraph::utils::pmr::string type_name;
  memgraph::utils::pmr::string value_name;
};

struct mgp_list {
  /// Allocator type so that STL containers are aware that we need one.
  using allocator_type = memgraph::utils::Allocator<mgp_list>;

  explicit mgp_list(allocator_type alloc) : elems(alloc) {}

  mgp_list(memgraph::utils::pmr::vector<mgp_value> &&elems, allocator_type alloc) : elems(std::move(elems), alloc) {}

  mgp_list(const mgp_list &other, allocator_type alloc) : elems(other.elems, alloc) {}

  mgp_list(mgp_list &&other, allocator_type alloc) : elems(std::move(other.elems), alloc) {}

  mgp_list(mgp_list &&other) noexcept : elems(std::move(other.elems)) {}

  /// Copy construction without memgraph::utils::MemoryResource is not allowed.
  mgp_list(const mgp_list &) = delete;

  mgp_list &operator=(const mgp_list &) = delete;
  mgp_list &operator=(mgp_list &&) = delete;

  ~mgp_list() = default;

  memgraph::utils::MemoryResource *GetMemoryResource() const noexcept { return elems.get_allocator().resource(); }

  // C++17 vector can work with incomplete type.
  memgraph::utils::pmr::vector<mgp_value> elems;
};

struct mgp_map {
  /// Allocator type so that STL containers are aware that we need one.
  using allocator_type = memgraph::utils::Allocator<mgp_map>;

  // Transparent comparator for pmr::map
  struct transparent_string_less {
    using is_transparent = void;

    template <class LHS, class RHS>
    bool operator()(const LHS &lhs, const RHS &rhs) const noexcept {
      return std::less<>()(std::string_view(lhs), std::string_view(rhs));
    }
  };

  // Transparent hasher and equality for pmr::unordered_map
  struct transparent_string_hash {
    using is_transparent = void;

    template <class T>
    std::size_t operator()(const T &value) const noexcept {
      return std::hash<std::string_view>{}(std::string_view(value));
    }
  };

  struct transparent_string_equal {
    using is_transparent = void;

    template <class LHS, class RHS>
    bool operator()(const LHS &lhs, const RHS &rhs) const noexcept {
      return std::string_view(lhs) == rhs;
    }
  };

  using map_type = memgraph::utils::pmr::map<memgraph::utils::pmr::string, mgp_value, transparent_string_less>;
  using unordered_map_type = memgraph::utils::pmr::unordered_map<memgraph::utils::pmr::string, mgp_value,
                                                                 transparent_string_hash, transparent_string_equal>;

  static constexpr struct MapTag {
  } map_tag_t;

  static constexpr struct UnorderedMapTag {
  } unordered_map_tag_t;

  // Default to map type
  explicit mgp_map(allocator_type alloc) : items(std::in_place_type<map_type>, alloc) {}

  mgp_map(MapTag /*unused*/, allocator_type alloc) : items(std::in_place_type<map_type>, alloc) {}

  mgp_map(UnorderedMapTag /*unused*/, allocator_type alloc) : items(std::in_place_type<unordered_map_type>, alloc) {}

  mgp_map(map_type &&items, allocator_type alloc) : items(std::in_place_type<map_type>, std::move(items), alloc) {}

  mgp_map(unordered_map_type &&items, allocator_type alloc)
      : items(std::in_place_type<unordered_map_type>, std::move(items), alloc) {}

  mgp_map(const mgp_map &other, allocator_type alloc) {
    std::visit(
        [&](const auto &arg) {
          using T = std::decay_t<decltype(arg)>;
          if constexpr (std::is_same_v<T, map_type>) {
            // Reconstruct with allocator
            items.emplace<map_type>(arg, alloc);
          } else if constexpr (std::is_same_v<T, unordered_map_type>) {
            items.emplace<unordered_map_type>(arg, alloc);
          } else {
            LOG_FATAL("Invalid map type");
          }
        },
        other.items);
  }

  mgp_map(mgp_map &&other, allocator_type alloc) {
    std::visit(
        [&](auto &&arg) mutable {
          using T = std::decay_t<decltype(arg)>;
          if constexpr (std::is_same_v<T, map_type>) {
            // Reconstruct with allocator
            items.emplace<map_type>(std::forward<map_type>(arg), alloc);
          } else if constexpr (std::is_same_v<T, unordered_map_type>) {
            items.emplace<unordered_map_type>(std::forward<unordered_map_type>(arg), alloc);
          } else {
            LOG_FATAL("Invalid map type");
          }
        },
        std::move(other.items));
  }

  // TODO Should this be allowed
  mgp_map(mgp_map &&other) noexcept : items(std::move(other.items)) {}

  /// Copy construction without memgraph::utils::MemoryResource is not allowed.
  mgp_map(const mgp_map &) = delete;

  mgp_map &operator=(const mgp_map &) = delete;
  mgp_map &operator=(mgp_map &&) = delete;

  ~mgp_map() = default;

  memgraph::utils::MemoryResource *GetMemoryResource() const noexcept {
    return std::visit(memgraph::utils::Overloaded{[](const auto &arg) { return arg.get_allocator().resource(); }},
                      items);
  }

  // Unfortunately using incomplete type with map is undefined, so mgp_map
  // needs to be defined after mgp_value.
  std::variant<map_type, unordered_map_type> items;
};

struct mgp_map_item {
  const char *key;
  mgp_value *value;
};

struct mgp_map_items_iterator {
  using allocator_type = memgraph::utils::Allocator<mgp_map_items_iterator>;

  mgp_map_items_iterator(mgp_map *map, allocator_type alloc) : alloc(alloc), map(map) {
    // Initialize current item
    std::visit(
        [this](auto &items) {
          auto itr = items.begin();
          current.key = itr->first.c_str();
          current.value = &itr->second;
          current_it = itr;
        },
        map->items);
  }

  mgp_map_items_iterator(const mgp_map_items_iterator &) = delete;
  mgp_map_items_iterator(mgp_map_items_iterator &&) = delete;
  mgp_map_items_iterator &operator=(const mgp_map_items_iterator &) = delete;
  mgp_map_items_iterator &operator=(mgp_map_items_iterator &&) = delete;

  ~mgp_map_items_iterator() = default;

  memgraph::utils::MemoryResource *GetMemoryResource() const { return alloc.resource(); }

  bool IsEnd() const {
    return std::visit(memgraph::utils::Overloaded{[this](const mgp_map::map_type::const_iterator &itr) {
                                                    return itr == std::get<mgp_map::map_type>(map->items).end();
                                                  },
                                                  [this](const mgp_map::unordered_map_type::const_iterator &itr) {
                                                    return itr ==
                                                           std::get<mgp_map::unordered_map_type>(map->items).end();
                                                  }},
                      current_it);
  }

  allocator_type alloc;
  mgp_map *map;
  std::variant<typename mgp_map::map_type::const_iterator, typename mgp_map::unordered_map_type::const_iterator>
      current_it;
  mgp_map_item current;
};

struct mgp_vertex {
  using allocator_type = memgraph::utils::Allocator<mgp_vertex>;
  using VertexImpl = std::variant<memgraph::query::VertexAccessor, memgraph::query::SubgraphVertexAccessor,
                                  memgraph::query::VirtualNode>;

  // dispatches on graph->CheckedImpl(): real arms use VertexAccessor / SubgraphVertexAccessor,
  // virtual arm wraps tv.ValueVirtualNode().
  static mgp_vertex *FromTypedValue(const memgraph::query::TypedValue &tv, mgp_graph *graph, allocator_type alloc);

  mgp_vertex(memgraph::query::VertexAccessor v, mgp_graph *graph, allocator_type alloc)
      : alloc(alloc), impl(v), graph(graph) {}

  mgp_vertex(memgraph::query::SubgraphVertexAccessor v, mgp_graph *graph, allocator_type alloc)
      : alloc(alloc), impl(v), graph(graph) {}

  mgp_vertex(memgraph::query::VirtualNode v, mgp_graph *graph, allocator_type alloc)
      : alloc(alloc), impl(std::move(v)), graph(graph) {}

  mgp_vertex(const mgp_vertex &other, allocator_type alloc) : alloc(alloc), impl(other.impl), graph(other.graph) {}

  mgp_vertex(mgp_vertex &&other, allocator_type alloc)
      : alloc(alloc), impl(std::move(other.impl)), graph(other.graph) {}

  // NOLINTNEXTLINE(hicpp-noexcept-move, performance-noexcept-move-constructor)
  mgp_vertex(mgp_vertex &&other) : alloc(other.alloc), impl(std::move(other.impl)), graph(other.graph) {}

  memgraph::query::VertexAccessor getImpl() const {
    DMG_ASSERT(!IsVirtual(), "getImpl() is not available for VirtualNode");
    if (const auto *va = std::get_if<memgraph::query::VertexAccessor>(&impl)) return *va;
    return std::get<memgraph::query::SubgraphVertexAccessor>(impl).impl_;
  }

  bool IsVirtual() const noexcept { return std::holds_alternative<memgraph::query::VirtualNode>(impl); }

  const memgraph::query::VirtualNode &GetVirtualNode() const { return std::get<memgraph::query::VirtualNode>(impl); }

  memgraph::query::VirtualNode &GetVirtualNode() { return std::get<memgraph::query::VirtualNode>(impl); }

  // Visit only the two real-vertex alternatives; caller must guard IsVirtual() first.
  template <typename F>
  auto VisitReal(F &&fn) const {
    DMG_ASSERT(!IsVirtual(), "VisitReal called on VirtualNode");
    if (const auto *va = std::get_if<memgraph::query::VertexAccessor>(&impl)) return fn(*va);
    return fn(std::get<memgraph::query::SubgraphVertexAccessor>(impl));
  }

  template <typename F>
  auto VisitReal(F &&fn) {
    DMG_ASSERT(!IsVirtual(), "VisitReal called on VirtualNode");
    if (auto *va = std::get_if<memgraph::query::VertexAccessor>(&impl)) return fn(*va);
    return fn(std::get<memgraph::query::SubgraphVertexAccessor>(impl));
  }

  /// Copy construction without memgraph::utils::MemoryResource is not allowed.
  mgp_vertex(const mgp_vertex &) = delete;

  mgp_vertex &operator=(const mgp_vertex &) = delete;
  mgp_vertex &operator=(mgp_vertex &&) = delete;

  // Identity via Gid: real Gids count up from 0, synthetic count down from UINT64_MAX,
  // so mixed real/virtual naturally compares false without a special case.
  bool operator==(const mgp_vertex &other) const noexcept {
    return std::visit([](const auto &a, const auto &b) { return a.Gid() == b.Gid(); }, impl, other.impl);
  }

  bool operator!=(const mgp_vertex &other) const noexcept { return !(*this == other); };

  ~mgp_vertex() = default;

  memgraph::utils::MemoryResource *GetMemoryResource() const noexcept { return alloc.resource(); }

  allocator_type alloc;
  VertexImpl impl;
  mgp_graph *graph;
};

inline constexpr size_t kMaxMgpVertexSize = 64;
static_assert(sizeof(mgp_vertex) <= kMaxMgpVertexSize, "mgp_vertex grew beyond the expected size budget");

struct mgp_edge {
  /// Allocator type so that STL containers are aware that we need one.
  /// We don't actually need this, but it simplifies the C API, because we store
  /// the allocator which was used to allocate `this`.
  using allocator_type = memgraph::utils::Allocator<mgp_edge>;
  using EdgeImpl = std::variant<memgraph::query::EdgeAccessor, memgraph::query::VirtualEdge>;

  static mgp_edge *Copy(const mgp_edge &edge, mgp_memory &memory);

  // Counterpart to mgp_vertex::FromTypedValue for edges.
  static mgp_edge *FromTypedValue(const memgraph::query::TypedValue &tv, mgp_graph *graph, allocator_type alloc);

  mgp_edge(const memgraph::query::EdgeAccessor &impl, mgp_graph *graph, allocator_type alloc)
      : alloc(alloc), impl(impl), from(impl.From(), graph, alloc), to(impl.To(), graph, alloc) {}

  mgp_edge(const memgraph::query::EdgeAccessor &impl, const memgraph::query::VertexAccessor &from_v,
           const memgraph::query::VertexAccessor &to_v, mgp_graph *graph, allocator_type alloc)
      : alloc(alloc), impl(impl), from(from_v, graph, alloc), to(to_v, graph, alloc) {}

  mgp_edge(const memgraph::query::EdgeAccessor &impl, const memgraph::query::SubgraphVertexAccessor &from_v,
           const memgraph::query::SubgraphVertexAccessor &to_v, mgp_graph *graph, allocator_type alloc)
      : alloc(alloc), impl(impl), from(from_v, graph, alloc), to(to_v, graph, alloc) {}

  mgp_edge(const memgraph::query::VirtualEdge &ve, mgp_graph *graph, allocator_type alloc)
      : alloc(alloc), impl(ve), from(ve.From(), graph, alloc), to(ve.To(), graph, alloc) {}

  mgp_edge(const mgp_edge &other, allocator_type alloc)
      : alloc(alloc), impl(other.impl), from(other.from, alloc), to(other.to, alloc) {}

  mgp_edge(mgp_edge &&other, allocator_type alloc)
      : alloc(other.alloc),
        impl(std::move(other.impl)),
        from(std::move(other.from), alloc),
        to(std::move(other.to), alloc) {}

  // NOLINTNEXTLINE(hicpp-noexcept-move, performance-noexcept-move-constructor)
  mgp_edge(mgp_edge &&other)
      : alloc(other.alloc), impl(std::move(other.impl)), from(std::move(other.from)), to(std::move(other.to)) {}

  bool IsVirtual() const noexcept { return std::holds_alternative<memgraph::query::VirtualEdge>(impl); }

  // Identity via Gid: as with mgp_vertex, real/synthetic gid spaces are disjoint so
  // mixed real/virtual naturally compares false.
  bool operator==(const mgp_edge &other) const noexcept {
    return std::visit([](const auto &a, const auto &b) { return a.Gid() == b.Gid(); }, impl, other.impl);
  }

  bool operator!=(const mgp_edge &other) const noexcept { return !(*this == other); };

  memgraph::utils::MemoryResource *GetMemoryResource() const noexcept { return alloc.resource(); }

  /// Copy construction without memgraph::utils::MemoryResource is not allowed.
  mgp_edge(const mgp_edge &) = delete;

  mgp_edge &operator=(const mgp_edge &) = delete;
  mgp_edge &operator=(mgp_edge &&) = delete;
  ~mgp_edge() = default;

  allocator_type alloc;
  EdgeImpl impl;
  mgp_vertex from;
  mgp_vertex to;
};

inline constexpr size_t kMaxMgpEdgeSize = 192;
static_assert(sizeof(mgp_edge) <= kMaxMgpEdgeSize, "mgp_edge grew beyond the expected size budget");

struct mgp_path {
  /// Allocator type so that STL containers are aware that we need one.
  using allocator_type = memgraph::utils::Allocator<mgp_path>;

  explicit mgp_path(allocator_type alloc) : vertices(alloc), edges(alloc) {}

  mgp_path(const mgp_path &other, allocator_type alloc) : vertices(other.vertices, alloc), edges(other.edges, alloc) {}

  mgp_path(mgp_path &&other, allocator_type alloc)
      : vertices(std::move(other.vertices), alloc), edges(std::move(other.edges), alloc) {}

  mgp_path(mgp_path &&other) noexcept : vertices(std::move(other.vertices)), edges(std::move(other.edges)) {}

  /// Copy construction without memgraph::utils::MemoryResource is not allowed.
  mgp_path(const mgp_path &) = delete;

  mgp_path &operator=(const mgp_path &) = delete;
  mgp_path &operator=(mgp_path &&) = delete;

  ~mgp_path() = default;

  memgraph::utils::MemoryResource *GetMemoryResource() const noexcept { return vertices.get_allocator().resource(); }

  memgraph::utils::pmr::vector<mgp_vertex> vertices;
  memgraph::utils::pmr::vector<mgp_edge> edges;
};

struct mgp_graph {
  std::variant<memgraph::query::DbAccessor *, memgraph::query::SubgraphDbAccessor *,
               memgraph::query::VirtualGraphDbAccessor *>
      impl;
  memgraph::storage::View view;
  // TODO: Merge `mgp_graph` and `mgp_memory` into a single `mgp_context`. The
  // `ctx` field is out of place here.
  memgraph::query::ExecutionContext *ctx;
  memgraph::storage::StorageMode storage_mode;

  /// An edge type name of up to 27 bytes, NUL-terminated, and its id.
  struct NamedEdgeType {
    std::array<char, 28> name;
    memgraph::storage::EdgeTypeId id;
  };

  static constexpr size_t kMaxCachedEdgeTypes = 16;
  /// static_vector takes a size in bytes: its uint32_t count, then the entries.
  using EdgeTypeCache =
      memgraph::utils::static_vector<NamedEdgeType, sizeof(uint32_t) + (kMaxCachedEdgeTypes * sizeof(NamedEdgeType))>;
  static_assert(EdgeTypeCache::N == kMaxCachedEdgeTypes);

  /// Edge types this graph already resolved by name, so reading many vertices' edges by type looks each name up
  /// once rather than once per vertex. It lives as long as the graph: one procedure call, or a batched procedure's
  /// initializer and first batch. Only the thread that created the graph uses the cache. A module's
  /// worker threads go straight to the mapper, just as they do for other name lookups.
  /// It holds its own copies of the names, inside the graph rather than on the heap: the graph outlives the
  /// procedure's memory tracking, so a heap allocation would be charged to the procedure's memory limit and never
  /// credited back. It is set up on first use, so a graph that never reads edges by type does not clear it.
  std::thread::id edge_type_cache_owner{std::this_thread::get_id()};
  std::optional<EdgeTypeCache> edge_type_cache;

  /// The id of the edge type `name` if the database has it, from `edge_type_cache` when it is there.
  std::optional<memgraph::storage::EdgeTypeId> NameToEdgeTypeIfExists(const char *name);

  /// Null for the graph handed to a procedure that declared it needs none.
  [[nodiscard]] memgraph::query::DbAccessor *TryGetImpl() const {
    return std::visit(
        memgraph::utils::Overloaded{[](memgraph::query::DbAccessor *impl) { return impl; },
                                    [](memgraph::query::SubgraphDbAccessor *impl) { return impl->GetAccessor(); },
                                    [](memgraph::query::VirtualGraphDbAccessor *impl) { return impl->GetAccessor(); }},
        this->impl);
  }

  /// The variant itself, once there is known to be an accessor behind it. Reading `impl` directly skips
  /// that check, and most of the C API reads it directly to tell the three accessor kinds apart.
  [[nodiscard]] auto const &CheckedImpl() const {
    RequireGraph();
    return impl;
  }

  [[nodiscard]] memgraph::query::DbAccessor *getImpl() const {
    RequireGraph();
    return TryGetImpl();
  }

  void RequireGraph() const {
    if (TryGetImpl() == nullptr) [[unlikely]] {
      throw std::logic_error{"Procedure reached for the graph, but it declared that it needs none."};
    }
  }

  /// A stand-in for the graph a procedure declared it does not need, so that one can run with no storage
  /// transaction open. It is a workaround, not the shape this should have: a procedure needing no graph
  /// should not be handed one at all, which means changing what its callback is passed and so breaking
  /// the module ABI. Until that happens the argument is present but empty, and reaching through it
  /// reports a logic error rather than reading through nothing.
  static mgp_graph GraphlessGraph(memgraph::storage::View view, memgraph::query::ExecutionContext &ctx,
                                  memgraph::storage::StorageMode storage_mode) {
    return mgp_graph{static_cast<memgraph::query::DbAccessor *>(nullptr), view, &ctx, storage_mode};
  }

  static mgp_graph WritableGraph(memgraph::query::DbAccessor &acc, memgraph::storage::View view,
                                 memgraph::query::ExecutionContext &ctx) {
    return mgp_graph{&acc, view, &ctx, acc.GetStorageMode()};
  }

  static mgp_graph NonWritableGraph(memgraph::query::DbAccessor &acc, memgraph::storage::View view) {
    return mgp_graph{&acc, view, nullptr, acc.GetStorageMode()};
  }

  static mgp_graph WritableGraph(memgraph::query::SubgraphDbAccessor &acc, memgraph::storage::View view,
                                 memgraph::query::ExecutionContext &ctx) {
    return mgp_graph{&acc, view, &ctx, acc.GetStorageMode()};
  }

  static mgp_graph NonWritableGraph(memgraph::query::SubgraphDbAccessor &acc, memgraph::storage::View view) {
    return mgp_graph{&acc, view, nullptr, acc.GetStorageMode()};
  }
};

struct ResultsMetadata {
  const memgraph::query::procedure::CypherType *type;
  bool is_deprecated;
  uint32_t field_id;
};

struct mgp_result_record {
  const memgraph::utils::pmr::map<memgraph::utils::pmr::string, ResultsMetadata> *signature;
  memgraph::utils::pmr::vector<memgraph::query::TypedValue> values;
  bool ignore_deleted_values = false;
  bool has_deleted_values = false;
};

struct mgp_result {
  explicit mgp_result(memgraph::utils::MemoryResource *mem) : signature(mem), rows(mem) {}

  /// Store all needed metadata so everything is searchable using one find
  memgraph::utils::pmr::map<memgraph::utils::pmr::string, ResultsMetadata> signature;
  memgraph::utils::pmr::vector<mgp_result_record> rows;
  std::optional<memgraph::utils::pmr::string> error_msg;
  bool is_transactional = true;
};

struct mgp_func_result {
  mgp_func_result() {}

  /// Return Magic function result. If user forgets it, the error is raised
  std::optional<memgraph::query::TypedValue> value;
  /// Return Magic function result with potential error
  std::optional<memgraph::utils::pmr::string> error_msg;
};

// Prevents user to use ExecutionContext in writable callables
struct mgp_func_context {
  memgraph::query::DbAccessor *impl;
  memgraph::storage::View view;
};

struct mgp_properties_iterator {
  using allocator_type = memgraph::utils::Allocator<mgp_properties_iterator>;

  // Define members at the start because we use decltype a lot here, so members
  // need to be visible in method definitions.

  allocator_type alloc;
  mgp_graph *graph;
  std::remove_reference_t<decltype(*std::declval<memgraph::query::VertexAccessor>().Properties(graph->view))> pvs;
  decltype(pvs.begin()) current_it;
  std::optional<std::pair<memgraph::utils::pmr::string, mgp_value>> current;
  mgp_property property{nullptr, nullptr};

  // Construct with no properties.
  explicit mgp_properties_iterator(mgp_graph *graph, allocator_type alloc)
      : alloc(alloc), graph(graph), current_it(pvs.begin()) {}

  // May throw who the #$@! knows what because PropertyValueStore doesn't
  // document what it throws, and it may surely throw some piece of !@#$
  // exception because it's built on top of STL and other libraries.
  mgp_properties_iterator(mgp_graph *graph, decltype(pvs) pvs, allocator_type alloc)
      : alloc(alloc), graph(graph), pvs(std::move(pvs)), current_it(this->pvs.begin()) {
    PopulateCurrent();
  }

  // Populate pvs directly from a range of (PropertyId, PropertyValue) pairs
  mgp_properties_iterator(
      mgp_graph *graph,
      const memgraph::utils::pmr::unordered_map<memgraph::storage::PropertyId, memgraph::storage::PropertyValue> &src,
      allocator_type alloc)
      : alloc(alloc), graph(graph) {
    pvs.insert(src.begin(), src.end());
    current_it = pvs.begin();
    PopulateCurrent();
  }

  mgp_properties_iterator(const mgp_properties_iterator &) = delete;
  mgp_properties_iterator(mgp_properties_iterator &&) = delete;

  mgp_properties_iterator &operator=(const mgp_properties_iterator &) = delete;
  mgp_properties_iterator &operator=(mgp_properties_iterator &&) = delete;

  ~mgp_properties_iterator() = default;

  memgraph::utils::MemoryResource *GetMemoryResource() const { return alloc.resource(); }

 private:
  void PopulateCurrent() {
    if (current_it != pvs.end()) {
      auto value = std::visit(
          [this](const auto *impl) {
            return memgraph::utils::pmr::string(impl->PropertyToName(current_it->first), alloc);
          },
          graph->CheckedImpl());

      current.emplace(value,
                      mgp_value(current_it->second, graph->getImpl()->GetStorageAccessor()->GetNameIdMapper(), alloc));
      property.name = current->first.c_str();
      property.value = &current->second;
    }
  }
};

struct mgp_edges_iterator {
  using allocator_type = memgraph::utils::Allocator<mgp_edges_iterator>;

  // single-valued cursor; chosen once at iterator setup based on whether the source vertex is real or virtual.
  // monostate is the default; real construction assigns one of the two live arms.
  struct RealCursor {
    memgraph::query::ExpandedEdges edges;
    memgraph::query::ExpandedEdges::Iterator it;
    bool for_in{false};  // enterprise NextPermittedEdge needs to know the direction

    RealCursor(memgraph::query::ExpandedEdges edges, bool for_in)
        : edges(std::move(edges)), it(this->edges.begin()), for_in(for_in) {}

    /// `it` refers to `edges` beside it, so this has to stay where it was built, which it does:
    /// the object holding it is only ever handed out by pointer.
    RealCursor(RealCursor const &) = delete;
    RealCursor(RealCursor &&) = delete;
    RealCursor &operator=(RealCursor const &) = delete;
    RealCursor &operator=(RealCursor &&) = delete;
    ~RealCursor() = default;
  };

  struct VirtualCursor {
    /// Set only when the edges were filtered by type; `edges` then refers to it.
    std::optional<memgraph::utils::pmr::vector<const memgraph::query::VirtualEdge *>> kept;
    std::span<const memgraph::query::VirtualEdge *const> edges;
    std::span<const memgraph::query::VirtualEdge *const>::iterator it;

    explicit VirtualCursor(std::span<const memgraph::query::VirtualEdge *const> edges)
        : edges(edges), it(this->edges.begin()) {}

    explicit VirtualCursor(memgraph::utils::pmr::vector<const memgraph::query::VirtualEdge *> kept_edges)
        : kept(std::move(kept_edges)), edges(*kept), it(this->edges.begin()) {}

    /// `edges` may refer to `kept` beside it, so like RealCursor this stays where it was built.
    VirtualCursor(VirtualCursor const &) = delete;
    VirtualCursor(VirtualCursor &&) = delete;
    VirtualCursor &operator=(VirtualCursor const &) = delete;
    VirtualCursor &operator=(VirtualCursor &&) = delete;
    ~VirtualCursor() = default;
  };

  using Cursor = std::variant<std::monostate, RealCursor, VirtualCursor>;

  mgp_edges_iterator(const mgp_vertex &v, allocator_type alloc) : alloc(alloc), source_vertex(v, alloc) {}

  mgp_edges_iterator(mgp_edges_iterator &&) = default;
  mgp_edges_iterator(const mgp_edges_iterator &) = delete;
  mgp_edges_iterator &operator=(const mgp_edges_iterator &) = delete;
  mgp_edges_iterator &operator=(mgp_edges_iterator &&) = delete;

  ~mgp_edges_iterator() = default;

  memgraph::utils::MemoryResource *GetMemoryResource() const { return alloc.resource(); }

  allocator_type alloc;
  mgp_vertex source_vertex;
  Cursor cursor;
  std::optional<mgp_edge> current_e;
};

struct mgp_vertices_iterator {
  using allocator_type = memgraph::utils::Allocator<mgp_vertices_iterator>;
  using virtual_node_map_t =
      memgraph::utils::pmr::unordered_map<memgraph::storage::Gid, std::shared_ptr<const memgraph::query::VirtualNode>>;

  // single-valued cursor; chosen once at ctor based on graph->CheckedImpl()'s variant arm.
  // monostate is the default; the ctor assigns one of the two live arms.
  struct RealCursor {
    memgraph::query::VerticesIterable vertices;
    memgraph::query::VerticesIterable::Iterator it;

    explicit RealCursor(memgraph::query::VerticesIterable vertices)
        : vertices(std::move(vertices)), it(this->vertices.begin()) {}
  };

  struct VirtualCursor {
    virtual_node_map_t::const_iterator it;
    virtual_node_map_t::const_iterator end;
  };

  using Cursor = std::variant<std::monostate, RealCursor, VirtualCursor>;

  /// @throw anything VerticesIterable may throw
  mgp_vertices_iterator(mgp_graph *graph, allocator_type alloc);

  memgraph::utils::MemoryResource *GetMemoryResource() const { return alloc.resource(); }

  allocator_type alloc;
  mgp_graph *graph;
  Cursor cursor;
  std::optional<mgp_vertex> current_v;
};

struct mgp_type {
  memgraph::query::procedure::CypherTypePtr impl;
};

struct ProcedureInfo {
  memgraph::query::GraphAccess graph_access{memgraph::query::GraphAccess::Read};
  bool is_batched{false};
  std::optional<memgraph::query::AuthQuery::Privilege> required_privilege = std::nullopt;
};

struct mgp_proc {
  using allocator_type = memgraph::utils::Allocator<mgp_proc>;
  using string_t = memgraph::utils::pmr::string;

  /// @throw std::bad_alloc
  /// @throw std::length_error
  mgp_proc(const char *name, mgp_proc_cb cb, allocator_type alloc, const ProcedureInfo &info = {})
      : name(name, alloc), cb(cb), args(alloc), opt_args(alloc), results(alloc), info(info) {}

  /// @throw std::bad_alloc
  /// @throw std::length_error
  mgp_proc(const char *name, mgp_proc_cb cb, mgp_proc_initializer initializer, mgp_proc_cleanup cleanup,
           allocator_type alloc, const ProcedureInfo &info = {})
      : name(name, alloc),
        cb(cb),
        initializer(initializer),
        cleanup(cleanup),
        args(alloc),
        opt_args(alloc),
        results(alloc),
        info(info) {}

  /// @throw std::bad_alloc
  /// @throw std::length_error
  mgp_proc(const char *name, std::function<void(mgp_list *, mgp_graph *, mgp_result *, mgp_memory *)> cb,
           std::function<void(mgp_list *, mgp_graph *, mgp_memory *)> initializer, std::function<void()> cleanup,
           allocator_type alloc, const ProcedureInfo &info = {})
      : name(name, alloc),
        cb(cb),
        initializer(initializer),
        cleanup(cleanup),
        args(alloc),
        opt_args(alloc),
        results(alloc),
        info(info) {}

  /// @throw std::bad_alloc
  /// @throw std::length_error
  mgp_proc(const char *name, std::function<void(mgp_list *, mgp_graph *, mgp_result *, mgp_memory *)> cb,
           allocator_type alloc, const ProcedureInfo &info = {})
      : name(name, alloc), cb(cb), args(alloc), opt_args(alloc), results(alloc), info(info) {}

  /// @throw std::bad_alloc
  /// @throw std::length_error
  mgp_proc(const std::string_view name, std::function<void(mgp_list *, mgp_graph *, mgp_result *, mgp_memory *)> cb,
           allocator_type alloc, const ProcedureInfo &info = {})
      : name(name, alloc), cb(cb), args(alloc), opt_args(alloc), results(alloc), info(info) {}

  /// @throw std::bad_alloc
  /// @throw std::length_error
  mgp_proc(const mgp_proc &other, allocator_type alloc)
      : name(other.name, alloc),
        cb(other.cb),
        initializer(other.initializer),
        cleanup(other.cleanup),
        args(other.args, alloc),
        opt_args(other.opt_args, alloc),
        results(other.results, alloc),
        info(other.info) {}

  mgp_proc(mgp_proc &&other, allocator_type alloc)
      : name(std::move(other.name), alloc),
        cb(std::move(other.cb)),
        initializer(other.initializer),
        cleanup(other.cleanup),
        args(std::move(other.args), alloc),
        opt_args(std::move(other.opt_args), alloc),
        results(std::move(other.results), alloc),
        info(other.info) {}

  mgp_proc(const mgp_proc &other) = default;
  mgp_proc(mgp_proc &&other) = default;

  mgp_proc &operator=(const mgp_proc &) = delete;
  mgp_proc &operator=(mgp_proc &&) = delete;

  ~mgp_proc() = default;

  /// Name of the procedure.
  memgraph::utils::pmr::string name;
  /// Entry-point for the procedure.
  std::function<void(mgp_list *, mgp_graph *, mgp_result *, mgp_memory *)> cb;

  /// Initializer for batched procedure.
  std::optional<std::function<void(mgp_list *, mgp_graph *, mgp_memory *)>> initializer;

  /// Dtor for batched procedure.
  std::optional<std::function<void()>> cleanup;

  /// Required, positional arguments as a (name, type) pair.
  memgraph::utils::pmr::vector<std::pair<string_t, const memgraph::query::procedure::CypherType *>> args;
  /// Optional positional arguments as a (name, type, default_value) tuple.
  memgraph::utils::pmr::vector<
      std::tuple<string_t, const memgraph::query::procedure::CypherType *, memgraph::query::TypedValue>>
      opt_args;
  /// Fields this procedure returns, as a (name -> (type, is_deprecated)) map.
  memgraph::utils::pmr::map<string_t, std::pair<const memgraph::query::procedure::CypherType *, bool>> results;
  ProcedureInfo info;
};

struct mgp_trans {
  using allocator_type = memgraph::utils::Allocator<mgp_trans>;
  using string_t = memgraph::utils::pmr::string;

  /// @throw std::bad_alloc
  /// @throw std::length_error
  mgp_trans(const char *name, mgp_trans_cb cb, allocator_type alloc) : name(name, alloc), cb(cb), results(alloc) {}

  /// @throw std::bad_alloc
  /// @throw std::length_error
  mgp_trans(const char *name, std::function<void(mgp_messages *, mgp_graph *, mgp_result *, mgp_memory *)> cb,
            allocator_type alloc)
      : name(name, alloc), cb(cb), results(alloc) {}

  /// @throw std::bad_alloc
  /// @throw std::length_error
  mgp_trans(const mgp_trans &other, allocator_type alloc)
      : name(other.name, alloc), cb(other.cb), results(other.results) {}

  mgp_trans(mgp_trans &&other, allocator_type alloc)
      : name(std::move(other.name), alloc), cb(std::move(other.cb)), results(std::move(other.results)) {}

  mgp_trans(const mgp_trans &other) = default;
  mgp_trans(mgp_trans &&other) = default;

  mgp_trans &operator=(const mgp_trans &) = delete;
  mgp_trans &operator=(mgp_trans &&) = delete;

  ~mgp_trans() = default;

  /// Name of the transformation.
  memgraph::utils::pmr::string name;
  /// Entry-point for the transformation.
  std::function<void(mgp_messages *, mgp_graph *, mgp_result *, mgp_memory *)> cb;
  /// Fields this transformation returns.
  memgraph::utils::pmr::map<string_t, std::pair<const memgraph::query::procedure::CypherType *, bool>> results;
};

struct mgp_func {
  using allocator_type = memgraph::utils::Allocator<mgp_func>;

  /// @throw std::bad_alloc
  /// @throw std::length_error
  mgp_func(const char *name, mgp_func_cb cb, allocator_type alloc)
      : name(name, alloc), cb(cb), args(alloc), opt_args(alloc) {}

  /// @throw std::bad_alloc
  /// @throw std::length_error
  mgp_func(const char *name, std::function<void(mgp_list *, mgp_func_context *, mgp_func_result *, mgp_memory *)> cb,
           allocator_type alloc)
      : name(name, alloc), cb(cb), args(alloc), opt_args(alloc) {}

  /// @throw std::bad_alloc
  /// @throw std::length_error
  mgp_func(const mgp_func &other, allocator_type alloc)
      : name(other.name, alloc), cb(other.cb), args(other.args, alloc), opt_args(other.opt_args, alloc) {}

  mgp_func(mgp_func &&other, allocator_type alloc)
      : name(std::move(other.name), alloc),
        cb(std::move(other.cb)),
        args(std::move(other.args), alloc),
        opt_args(std::move(other.opt_args), alloc) {}

  mgp_func(const mgp_func &other) = default;
  mgp_func(mgp_func &&other) = default;

  mgp_func &operator=(const mgp_func &) = delete;
  mgp_func &operator=(mgp_func &&) = delete;

  ~mgp_func() = default;

  /// Name of the function.
  memgraph::utils::pmr::string name;
  /// Entry-point for the function.
  std::function<void(mgp_list *, mgp_func_context *, mgp_func_result *, mgp_memory *)> cb;
  /// Required, positional arguments as a (name, type) pair.
  memgraph::utils::pmr::vector<std::pair<memgraph::utils::pmr::string, const memgraph::query::procedure::CypherType *>>
      args;
  /// Optional positional arguments as a (name, type, default_value) tuple.
  memgraph::utils::pmr::vector<std::tuple<memgraph::utils::pmr::string, const memgraph::query::procedure::CypherType *,
                                          memgraph::query::TypedValue>>
      opt_args;
};

mgp_error MgpTransAddFixedResult(mgp_trans *trans) noexcept;

struct mgp_module {
  using allocator_type = memgraph::utils::Allocator<mgp_module>;

  explicit mgp_module(allocator_type alloc) : procedures(alloc), transformations(alloc), functions(alloc) {}

  mgp_module(const mgp_module &other, allocator_type alloc)
      : procedures(other.procedures, alloc),
        transformations(other.transformations, alloc),
        functions(other.functions, alloc) {}

  mgp_module(mgp_module &&other, allocator_type alloc)
      : procedures(std::move(other.procedures), alloc),
        transformations(std::move(other.transformations), alloc),
        functions(std::move(other.functions), alloc) {}

  mgp_module(const mgp_module &) = default;
  mgp_module(mgp_module &&) = default;

  mgp_module &operator=(const mgp_module &) = delete;
  mgp_module &operator=(mgp_module &&) = delete;

  ~mgp_module() = default;

  memgraph::utils::pmr::map<memgraph::utils::pmr::string, mgp_proc> procedures;
  memgraph::utils::pmr::map<memgraph::utils::pmr::string, mgp_trans> transformations;
  memgraph::utils::pmr::map<memgraph::utils::pmr::string, mgp_func> functions;
};

namespace memgraph::query::procedure {

/// @throw std::bad_alloc
/// @throw std::length_error
/// @throw anything std::ostream::operator<< may throw.
void PrintProcSignature(const mgp_proc &, std::ostream *);

/// @throw std::bad_alloc
/// @throw std::length_error
/// @throw anything std::ostream::operator<< may throw.
void PrintFuncSignature(const mgp_func &, std::ostream &);

bool IsValidIdentifierName(const char *name);

}  // namespace memgraph::query::procedure

struct mgp_message {
  explicit mgp_message(const memgraph::integrations::kafka::Message &message) : msg{&message} {}

  explicit mgp_message(const memgraph::integrations::pulsar::Message &message) : msg{message} {}

  using KafkaMessage = const memgraph::integrations::kafka::Message *;
  using PulsarMessage = memgraph::integrations::pulsar::Message;
  std::variant<KafkaMessage, PulsarMessage> msg;
};

struct mgp_messages {
  using allocator_type = memgraph::utils::Allocator<mgp_messages>;
  using storage_type = memgraph::utils::pmr::vector<mgp_message>;

  explicit mgp_messages(storage_type &&storage) : messages(std::move(storage)) {}

  mgp_messages(const mgp_messages &) = delete;
  mgp_messages &operator=(const mgp_messages &) = delete;

  mgp_messages(mgp_messages &&) = delete;
  mgp_messages &operator=(mgp_messages &&) = delete;

  ~mgp_messages() = default;

  storage_type messages;
};

bool ContainsDeleted(const mgp_value *val);

memgraph::query::TypedValue ToTypedValue(const mgp_value &val, memgraph::utils::Allocator<mgp_value> alloc);

struct mgp_execution_headers {
  using allocator_type = memgraph::utils::Allocator<mgp_execution_headers>;
  using storage_type = memgraph::utils::pmr::vector<memgraph::utils::pmr::string>;
  explicit mgp_execution_headers(storage_type &&storage);

  ~mgp_execution_headers() = default;

  storage_type headers;
};

struct mgp_execution_rows {
  explicit mgp_execution_rows(
      memgraph::utils::pmr::vector<memgraph::utils::pmr::vector<memgraph::query::TypedValue>> &&tv_rows);
  ~mgp_execution_rows() = default;

  memgraph::utils::pmr::vector<memgraph::utils::pmr::vector<memgraph::query::TypedValue>> rows;
};

struct mgp_execution_result {
  using allocator_type = memgraph::utils::Allocator<mgp_execution_result>;
  explicit mgp_execution_result(mgp_graph *graph, allocator_type alloc);
  ~mgp_execution_result();

  memgraph::utils::MemoryResource *GetMemoryResource() const noexcept { return alloc.resource(); }

  struct pImplMgpExecutionResult;
  std::unique_ptr<pImplMgpExecutionResult> pImpl;
  allocator_type alloc;
};
