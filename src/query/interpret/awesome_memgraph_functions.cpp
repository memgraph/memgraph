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

#include "query/interpret/awesome_memgraph_functions.hpp"

#include "query/interpret/property_as_value.hpp"
#include "query/name_cache.hpp"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <iterator>
#include <limits>
#include <optional>
#include <random>
#include <ranges>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <variant>

#include "query/auth_checker.hpp"
#include "query/common.hpp"
#include "query/exceptions.hpp"
#include "query/procedure/mg_procedure_impl.hpp"
#include "query/procedure/module.hpp"
#include "query/query_user.hpp"
#include "query/string_helpers.hpp"
#include "query/typed_value.hpp"
#include "storage/v2/point_functions.hpp"
#include "utils/case_insensitve_set.hpp"
#include "utils/memory_tracker.hpp"
#include "utils/pmr/string.hpp"
#include "utils/string.hpp"
#include "utils/temporal.hpp"
#include "utils/uuid.hpp"

#include <uni_algo/case.h>
#include <boost/unordered/unordered_flat_map.hpp>

namespace memgraph::query {
namespace {

/// How a function's reads of a record's properties are to hand their values back.
PropertyValueContext ValueContextOf(const FunctionContext &ctx) {
  return PropertyValueContext{
      .view = ctx.view, .names = ctx.db_accessor->GetStorageAccessor()->GetNameIdMapper(), .memory = ctx.memory};
}

/// As with an evaluator, a function knows the answer its reads were given only while running, so it
/// picks which rule to use for each value it hands back.
template <class TRecordAccessor, class TPropertyValue>
TypedValue PropertyAsValueFor(const FunctionContext &ctx, TPropertyValue &&raw, TRecordAccessor const &record,
                              storage::PropertyId property, PropertyValueContext const &value_context) {
  if (ctx.compact_property_values) {
    return PropertyAsValue<storage::EmbeddingRead::Reference>(
        std::forward<TPropertyValue>(raw), record, property, value_context);
  }
  return PropertyAsValue<storage::EmbeddingRead::Value>(
      std::forward<TPropertyValue>(raw), record, property, value_context);
}

////////////////////////////////////////////////////////////////////////////////
// eDSL using template magic for describing a type of an awesome memgraph
// function and checking if the passed in arguments match the description.
//
// To use the type checking eDSL, you should put a `FType` invocation in the
// body of your awesome Memgraph function. `FType` takes type arguments as the
// description of the function type signature. Each runtime argument will be
// checked in order corresponding to given compile time type arguments. These
// type arguments can come in two forms:
//
//   * final, primitive type descriptor and
//   * combinator type descriptor.
//
// The primitive type descriptors are defined as empty structs, they are right
// below this documentation.
//
// Combinator type descriptors are defined as structs taking additional type
// parameters, you can find these further below in the implementation. Of
// primary interest are `Or` and `Optional` type combinators.
//
// With `Or` you can describe that an argument can be any of the types listed in
// `Or`. For example, `Or<Null, Bool, Integer>` allows an argument to be either
// `Null` or a boolean or an integer.
//
// The `Optional` combinator is used to define optional arguments to a function.
// These must come as the last positional arguments. Naturally, you can use `Or`
// inside `Optional`. So for example, `Optional<Or<Null, Bool>, Integer>`
// describes that a function takes 2 optional arguments. The 1st one must be
// either a `Null` or a boolean, while the 2nd one must be an integer. The type
// signature check will succeed in the following cases.
//
//   * No optional arguments were supplied.
//   * One argument was supplied and it passes `Or<Null, Bool>` check.
//   * Two arguments were supplied, the 1st one passes `Or<Null, Bool>` check
//     and the 2nd one passes `Integer` check.
//
// Runtime arguments to `FType` are: function name, pointer to arguments and the
// number of received arguments.
//
// Full example.
//
//     FType<Or<Null, String>, NonNegativeInteger,
//           Optional<NonNegativeInteger>>("substring", args, nargs);
//
// The above will check that `substring` function received the 2 required
// arguments. Optionally, the function may take a 3rd argument. The 1st argument
// must be either a `Null` or a character string. The 2nd argument is required
// to be a non-negative integer. If the 3rd argument was supplied, it will also
// be checked that it is a non-negative integer. If any of these checks fail,
// `FType` will throw a `QueryRuntimeException` with an appropriate error
// message.
////////////////////////////////////////////////////////////////////////////////

struct Any {};

struct Null {};

struct Bool {};

struct Integer {};

struct PositiveInteger {};

struct NonZeroInteger {};

struct NonNegativeInteger {};

struct Double {};

struct Number {};

struct List {};

struct String {};

struct Map {};

struct Edge {};

struct Vertex {};

struct Path {};

struct Date {};

struct LocalTime {};

struct LocalDateTime {};

struct Duration {};

struct ZonedDateTime {};

struct Graph {};

struct Enum {};

struct Point2d {};

struct Point3d {};

template <class ArgType>
bool ArgIsType(const TypedValue &arg) {
  if constexpr (std::is_same_v<ArgType, Any> || std::is_same_v<ArgType, void>) {
    return true;
  } else if constexpr (std::is_same_v<ArgType, Null>) {
    return arg.IsNull();
  } else if constexpr (std::is_same_v<ArgType, Bool>) {
    return arg.IsBool();
  } else if constexpr (std::is_same_v<ArgType, Integer>) {
    return arg.IsInt();
  } else if constexpr (std::is_same_v<ArgType, PositiveInteger>) {
    return arg.IsInt() && arg.ValueInt() > 0;
  } else if constexpr (std::is_same_v<ArgType, NonZeroInteger>) {
    return arg.IsInt() && arg.ValueInt() != 0;
  } else if constexpr (std::is_same_v<ArgType, NonNegativeInteger>) {
    return arg.IsInt() && arg.ValueInt() >= 0;
  } else if constexpr (std::is_same_v<ArgType, Double>) {
    return arg.IsDouble();
  } else if constexpr (std::is_same_v<ArgType, Number>) {
    return arg.IsNumeric();
  } else if constexpr (std::is_same_v<ArgType, List>) {
    return arg.IsList();
  } else if constexpr (std::is_same_v<ArgType, String>) {
    return arg.IsString();
  } else if constexpr (std::is_same_v<ArgType, Map>) {
    return arg.IsMap();
  } else if constexpr (std::is_same_v<ArgType, Vertex>) {
    return arg.IsVertex() || arg.IsVirtualNode();
  } else if constexpr (std::is_same_v<ArgType, Edge>) {
    return arg.IsEdge() || arg.IsVirtualEdge();
  } else if constexpr (std::is_same_v<ArgType, Path>) {
    return arg.IsPath();
  } else if constexpr (std::is_same_v<ArgType, Date>) {
    return arg.IsDate();
  } else if constexpr (std::is_same_v<ArgType, LocalTime>) {
    return arg.IsLocalTime();
  } else if constexpr (std::is_same_v<ArgType, LocalDateTime>) {
    return arg.IsLocalDateTime();
  } else if constexpr (std::is_same_v<ArgType, Duration>) {
    return arg.IsDuration();
  } else if constexpr (std::is_same_v<ArgType, ZonedDateTime>) {
    return arg.IsZonedDateTime();
  } else if constexpr (std::is_same_v<ArgType, Graph>) {
    return arg.IsGraph() || arg.IsVirtualGraph();
  } else if constexpr (std::is_same_v<ArgType, Enum>) {
    return arg.IsEnum();
  } else if constexpr (std::is_same_v<ArgType, Point2d>) {
    return arg.IsPoint2d();
  } else if constexpr (std::is_same_v<ArgType, Point3d>) {
    return arg.IsPoint3d();
  } else {
    static_assert(std::is_same_v<ArgType, Null>, "Unknown ArgType");
  }
  return false;
}

template <class ArgType>
constexpr const char *ArgTypeName() {
  // The type names returned should be standardized openCypher type names.
  // https://github.com/opencypher/openCypher/blob/master/docs/openCypher9.pdf
  if constexpr (std::is_same_v<ArgType, Any>) {
    return "any";
  } else if constexpr (std::is_same_v<ArgType, Null>) {
    return "null";
  } else if constexpr (std::is_same_v<ArgType, Bool>) {
    return "boolean";
  } else if constexpr (std::is_same_v<ArgType, Integer>) {
    return "integer";
  } else if constexpr (std::is_same_v<ArgType, PositiveInteger>) {
    return "positive integer";
  } else if constexpr (std::is_same_v<ArgType, NonZeroInteger>) {
    return "non-zero integer";
  } else if constexpr (std::is_same_v<ArgType, NonNegativeInteger>) {
    return "non-negative integer";
  } else if constexpr (std::is_same_v<ArgType, Double>) {
    return "float";
  } else if constexpr (std::is_same_v<ArgType, Number>) {
    return "number";
  } else if constexpr (std::is_same_v<ArgType, List>) {
    return "list";
  } else if constexpr (std::is_same_v<ArgType, String>) {
    return "string";
  } else if constexpr (std::is_same_v<ArgType, Map>) {
    return "map";
  } else if constexpr (std::is_same_v<ArgType, Vertex>) {
    return "node";
  } else if constexpr (std::is_same_v<ArgType, Edge>) {
    return "relationship";
  } else if constexpr (std::is_same_v<ArgType, Path>) {
    return "path";
  } else if constexpr (std::is_same_v<ArgType, void>) {
    return "void";
  } else if constexpr (std::is_same_v<ArgType, Date>) {
    return "Date";
  } else if constexpr (std::is_same_v<ArgType, LocalTime>) {
    return "LocalTime";
  } else if constexpr (std::is_same_v<ArgType, LocalDateTime>) {
    return "LocalDateTime";
  } else if constexpr (std::is_same_v<ArgType, Duration>) {
    return "Duration";
  } else if constexpr (std::is_same_v<ArgType, ZonedDateTime>) {
    return "ZonedDateTime";
  } else if constexpr (std::is_same_v<ArgType, Graph>) {
    return "graph";
  } else if constexpr (std::is_same_v<ArgType, Enum>) {
    return "Enum";
  } else if constexpr (std::is_same_v<ArgType, Point2d> || std::is_same_v<ArgType, Point3d>) {
    return "Point";
  } else {
    static_assert(std::is_same_v<ArgType, Null>, "Unknown ArgType");
  }
  return "<unknown-type>";
}

template <class... ArgType>
struct Or;

template <class ArgType>
struct Or<ArgType> {
  static bool Check(const TypedValue &arg) { return ArgIsType<ArgType>(arg); }

  static std::string TypeNames() { return ArgTypeName<ArgType>(); }
};

template <class ArgType, class... ArgTypes>
struct Or<ArgType, ArgTypes...> {
  static bool Check(const TypedValue &arg) {
    if (ArgIsType<ArgType>(arg)) return true;
    return Or<ArgTypes...>::Check(arg);
  }

  static std::string TypeNames() {
    if constexpr (sizeof...(ArgTypes) > 1) {
      return fmt::format("'{}', {}", ArgTypeName<ArgType>(), Or<ArgTypes...>::TypeNames());
    } else {
      return fmt::format("'{}' or '{}'", ArgTypeName<ArgType>(), Or<ArgTypes...>::TypeNames());
    }
  }
};

template <class T>
struct IsOrType {
  static constexpr bool value = false;
};

template <class... ArgTypes>
struct IsOrType<Or<ArgTypes...>> {
  static constexpr bool value = true;
};

template <class... ArgTypes>
struct Optional;

template <class ArgType>
struct Optional<ArgType> {
  static constexpr size_t size = 1;

  static void Check(const char *name, const TypedValue *args, int64_t nargs, int64_t pos) {
    if (nargs == 0) return;
    const TypedValue &arg = args[0];
    if constexpr (IsOrType<ArgType>::value) {
      if (!ArgType::Check(arg)) {
        throw QueryRuntimeException(
            "Optional '{}' argument at position {} must be either {}.", name, pos, ArgType::TypeNames());
      }
    } else {
      if (!ArgIsType<ArgType>(arg))
        throw QueryRuntimeException(
            "Optional '{}' argument at position {} must be '{}'.", name, pos, ArgTypeName<ArgType>());
    }
  }
};

template <class ArgType, class... ArgTypes>
struct Optional<ArgType, ArgTypes...> {
  static constexpr size_t size = 1 + sizeof...(ArgTypes);

  static void Check(const char *name, const TypedValue *args, int64_t nargs, int64_t pos) {
    if (nargs == 0) return;
    Optional<ArgType>::Check(name, args, nargs, pos);
    Optional<ArgTypes...>::Check(name, args + 1, nargs - 1, pos + 1);
  }
};

template <class T>
struct IsOptional {
  static constexpr bool value = false;
};

template <class... ArgTypes>
struct IsOptional<Optional<ArgTypes...>> {
  static constexpr bool value = true;
};

template <class ArgType, class... ArgTypes>
constexpr size_t FTypeRequiredArgs() {
  if constexpr (IsOptional<ArgType>::value) {
    static_assert(sizeof...(ArgTypes) == 0, "Optional arguments must be last!");
    return 0;
  } else if constexpr (sizeof...(ArgTypes) == 0) {
    return 1;
  } else {
    return 1U + FTypeRequiredArgs<ArgTypes...>();
  }
}

template <class ArgType, class... ArgTypes>
constexpr size_t FTypeOptionalArgs() {
  if constexpr (IsOptional<ArgType>::value) {
    static_assert(sizeof...(ArgTypes) == 0, "Optional arguments must be last!");
    return ArgType::size;
  } else if constexpr (sizeof...(ArgTypes) == 0) {
    return 0;
  } else {
    return FTypeOptionalArgs<ArgTypes...>();
  }
}

template <class ArgType, class... ArgTypes>
void FType(const char *name, const TypedValue *args, int64_t nargs, int64_t pos = 1) {
  if constexpr (std::is_same_v<ArgType, void>) {
    if (nargs != 0) {
      throw QueryRuntimeException("'{}' requires no arguments.", name);
    }
    return;
  }
  static constexpr int64_t required_args = FTypeRequiredArgs<ArgType, ArgTypes...>();
  static constexpr int64_t optional_args = FTypeOptionalArgs<ArgType, ArgTypes...>();
  static constexpr int64_t total_args = required_args + optional_args;
  if constexpr (optional_args > 0) {
    if (nargs < required_args || nargs > total_args) {
      throw QueryRuntimeException("'{}' requires between {} and {} arguments.", name, required_args, total_args);
    }
  } else {
    if (nargs != required_args) {
      throw QueryRuntimeException(
          "'{}' requires exactly {} {}.", name, required_args, required_args == 1 ? "argument" : "arguments");
    }
  }
  const TypedValue &arg = args[0];
  if constexpr (IsOrType<ArgType>::value) {
    if (!ArgType::Check(arg)) {
      throw QueryRuntimeException("'{}' argument at position {} must be either {}.", name, pos, ArgType::TypeNames());
    }
  } else if constexpr (IsOptional<ArgType>::value) {
    static_assert(sizeof...(ArgTypes) == 0, "Optional arguments must be last!");
    ArgType::Check(name, args, nargs, pos);
  } else {
    if (!ArgIsType<ArgType>(arg)) {
      throw QueryRuntimeException("'{}' argument at position {} must be '{}'", name, pos, ArgTypeName<ArgType>());
    }
  }
  if constexpr (sizeof...(ArgTypes) > 0) {
    FType<ArgTypes...>(name, args + 1, nargs - 1, pos + 1);
  }
}

////////////////////////////////////////////////////////////////////////////////
// END function type description eDSL
////////////////////////////////////////////////////////////////////////////////

// Predicate functions.
// Neo4j has all, any, exists, none, single
// Those functions are a little bit different since they take a filterExpression
// as an argument.
// There is all, any, none and single productions in opencypher grammar, but it
// will be trivial to also add exists.
// TODO: Implement this.

// Scalar functions.
// We don't have a way to implement id function since we don't store any. If it
// is really neccessary we could probably map vlist* to id.
// TODO: Implement length (it works on a path, but we didn't define path
// structure yet).
// TODO: Implement size(pattern), for example size((a)-[:X]-()) should return
// number of results of this pattern. I don't think we will ever do this.
// TODO: Implement rest of the list functions.
// TODO: Implement degrees, haversin, radians
// TODO: Implement spatial functions

TypedValue EndNode(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, Edge>>("endNode", args, nargs);
  if (args[0].IsNull()) return TypedValue(ctx.memory);
  if (args[0].IsVirtualEdge()) return TypedValue(args[0].ValueVirtualEdge().To(), ctx.memory);
  return TypedValue(args[0].ValueEdge().To(), ctx.memory);
}

TypedValue Head(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, List>>("head", args, nargs);
  if (args[0].IsNull()) return TypedValue(ctx.memory);
  const auto &list = args[0].ValueList();
  if (list.empty()) return TypedValue(ctx.memory);
  return TypedValue(list[0], ctx.memory);
}

TypedValue Last(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, List>>("last", args, nargs);
  if (args[0].IsNull()) return TypedValue(ctx.memory);
  const auto &list = args[0].ValueList();
  if (list.empty()) return TypedValue(ctx.memory);
  return TypedValue(list.back(), ctx.memory);
}

constexpr auto allow_all_properties = [](storage::PropertyId) { return true; };

// NOTE: Denied properties appear as keys with null values. This differs from
// keys() and values(), which omit denied properties entirely. This divergence
// is by design.
TypedValue Properties(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, Vertex, Edge>>("properties", args, nargs);
  auto *dba = ctx.db_accessor;
  auto get_properties = [&](const auto &record_accessor, auto const &is_allowed) {
    TypedValue::TMap properties(ctx.memory);
    // Compact values leave an embedding a reference, so a map the query keeps holds no coordinates.
    auto maybe_props = ctx.compact_property_values ? record_accessor.PropertiesCompact(ctx.view)
                                                   : record_accessor.Properties(ctx.view);
    if (!maybe_props) {
      switch (maybe_props.error()) {
        case storage::Error::DELETED_OBJECT:
          throw QueryRuntimeException("Trying to get properties from a deleted object.");
        case storage::Error::NONEXISTENT_OBJECT:
          throw query::QueryRuntimeException("Trying to get properties from an object that doesn't exist.");
        case storage::Error::SERIALIZATION_ERROR:
        case storage::Error::VERTEX_HAS_EDGES:
        case storage::Error::PROPERTIES_DISABLED:
          throw QueryRuntimeException("Unexpected error when getting properties.");
      }
    }
    const auto value_context = ValueContextOf(ctx);
    for (const auto &property : *maybe_props) {
      auto key = TypedValue::TString(dba->PropertyToName(property.first), ctx.memory);
      if (is_allowed(property.first)) {
        properties.emplace(std::move(key),
                           PropertyAsValueFor(ctx, property.second, record_accessor, property.first, value_context));
      } else {
        properties.emplace(std::move(key), TypedValue(ctx.memory));
      }
    }
    return TypedValue(std::move(properties));
  };
  auto const *checker = ctx.auth_checker;

  const auto &value = args[0];
  if (value.IsNull()) {
    return TypedValue(ctx.memory);
  } else if (value.IsVirtualNode()) {
    auto const &vn = value.ValueVirtualNode();
    TypedValue::TMap properties(ctx.memory);
    for (auto const &[prop_id, prop_value] : vn.Properties()) {
      properties.emplace(TypedValue::TString(dba->PropertyToName(prop_id), ctx.memory),
                         TypedValue(prop_value, dba->GetStorageAccessor()->GetNameIdMapper(), ctx.memory));
    }
    return TypedValue(std::move(properties));
  } else if (value.IsVirtualEdge()) {
    auto const &ve = value.ValueVirtualEdge();
    TypedValue::TMap properties(ctx.memory);
    for (auto const &[prop_id, prop_value] : ve.Properties()) {
      properties.emplace(TypedValue::TString(dba->PropertyToName(prop_id), ctx.memory),
                         TypedValue(prop_value, dba->GetStorageAccessor()->GetNameIdMapper(), ctx.memory));
    }
    return TypedValue(std::move(properties));
  }
  if (value.IsVertex()) {
    auto const &vertex = value.ValueVertex();
    if (!checker) return get_properties(vertex, allow_all_properties);
    auto maybe_labels = vertex.Labels(ctx.view);
    if (!maybe_labels) {
      ThrowVertexLabelsReadFailure(maybe_labels.error());
    }
    return get_properties(vertex, [&](storage::PropertyId prop) {
      return checker->HasPropertyPermission(*maybe_labels, prop, AuthQuery::PropertyPermissionType::READ);
    });
  }
  auto const &edge = value.ValueEdge();
  if (!checker) return get_properties(edge, allow_all_properties);
  return get_properties(edge, [&](storage::PropertyId prop) {
    return checker->HasPropertyPermission(edge.EdgeType(), prop, AuthQuery::PropertyPermissionType::READ);
  });
}

TypedValue RandomUuid(const TypedValue * /*args*/, int64_t /*nargs*/, const FunctionContext &ctx) {
  return TypedValue(utils::GenerateUUID(), ctx.memory);
}

TypedValue Size(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, List, String, Map, Path>>("size", args, nargs);
  const auto &value = args[0];
  if (value.IsNull()) {
    return TypedValue(ctx.memory);
  } else if (value.IsList()) {
    if (value.IsVectorRef()) {
      return TypedValue(static_cast<int64_t>(value.ReadVectorRef().size()), ctx.memory);
    }
    return TypedValue(static_cast<int64_t>(value.ValueList().size()), ctx.memory);
  } else if (value.IsString()) {
    return TypedValue(static_cast<int64_t>(utils::CountUtf8CodePoints(value.ValueString())), ctx.memory);
  } else if (value.IsMap()) {
    // neo4j doesn't implement size for map, but I don't see a good reason not
    // to do it.
    return TypedValue(static_cast<int64_t>(value.ValueMap().size()), ctx.memory);
  } else {
    return TypedValue(static_cast<int64_t>(value.ValuePath().edges().size()), ctx.memory);
  }
}

TypedValue PropertySize(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, Vertex, Edge>, Or<String>>("propertySize", args, nargs);

  auto *dba = ctx.db_accessor;

  const auto &property_name = args[1].ValueString();
  const auto maybe_property_id = NameResolver{dba, ctx.name_cache}.ToPropertyIfExists(property_name);

  if (!maybe_property_id) {
    return TypedValue(0, ctx.memory);
  }

  uint64_t property_size = 0;
  const auto &graph_entity = args[0];
  if (graph_entity.IsVertex()) {
    property_size = graph_entity.ValueVertex().GetPropertySize(*maybe_property_id, ctx.view).value();
  } else if (graph_entity.IsEdge()) {
    property_size = graph_entity.ValueEdge().GetPropertySize(*maybe_property_id, ctx.view).value();
  }

  return TypedValue(static_cast<int64_t>(property_size), ctx.memory);
}

TypedValue StartNode(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, Edge>>("startNode", args, nargs);
  if (args[0].IsNull()) return TypedValue(ctx.memory);
  if (args[0].IsVirtualEdge()) return TypedValue(args[0].ValueVirtualEdge().From(), ctx.memory);
  return TypedValue(args[0].ValueEdge().From(), ctx.memory);
}

TypedValue NullIf(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Any, Any>("nullIf", args, nargs);
  // Equality, the three-valued relation `=` reads, and not equivalence: a comparison turning on a Null
  // decides nothing, so nullIf(1, null) answers 1 and nullIf([null], [null]) answers [null].
  try {
    auto const equal = args[0] == args[1];
    if (equal.IsBool() && equal.ValueBool()) return TypedValue(ctx.memory);
  } catch (const TypedValueException &) {
    // A pair `=` defines no equality over reaches the client as the query error `=` itself raises.
    // Letting the TypedValueException escape would instead reach it as a transient error, which a
    // driver is entitled to replay even though the query can never answer.
    throw QueryRuntimeException("Invalid types: {} and {} for 'nullIf'.", args[0].type(), args[1].type());
  }
  return {args[0], ctx.memory};
}

namespace {

size_t UnwrapDegreeResult(storage::Result<size_t> maybe_degree) {
  if (!maybe_degree) {
    switch (maybe_degree.error()) {
      case storage::Error::DELETED_OBJECT:
        throw QueryRuntimeException("Trying to get degree of a deleted node.");
      case storage::Error::NONEXISTENT_OBJECT:
        throw query::QueryRuntimeException("Trying to get degree of a node that doesn't exist.");
      case storage::Error::SERIALIZATION_ERROR:
      case storage::Error::VERTEX_HAS_EDGES:
      case storage::Error::PROPERTIES_DISABLED:
        throw QueryRuntimeException("Unexpected error when getting node degree.");
    }
  }
  return *maybe_degree;
}

}  // namespace

TypedValue IsEmpty(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, List, Map, String>>("isempty", args, nargs);
  auto const &arg = args[0];
  if (arg.IsNull()) return TypedValue(ctx.memory);
  switch (arg.type()) {
    using enum TypedValue::Type;
    case List:
      return TypedValue(arg.UnsafeValueList().empty(), ctx.memory);
    case VectorRef:
      return TypedValue(arg.ReadVectorRef().empty(), ctx.memory);
    case Map:
      return TypedValue(arg.UnsafeValueMap().empty(), ctx.memory);
    case String:
      return TypedValue(arg.UnsafeValueString().empty(), ctx.memory);
    default:
      return TypedValue(ctx.memory);
  }
}

TypedValue Degree(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, Vertex>>("degree", args, nargs);
  if (args[0].IsNull()) return TypedValue(ctx.memory);
  const auto &vertex = args[0].ValueVertex();
  size_t out_degree = UnwrapDegreeResult(vertex.OutDegree(ctx.view));
  size_t in_degree = UnwrapDegreeResult(vertex.InDegree(ctx.view));
  return TypedValue(static_cast<int64_t>(out_degree + in_degree), ctx.memory);
}

TypedValue InDegree(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, Vertex>>("inDegree", args, nargs);
  if (args[0].IsNull()) return TypedValue(ctx.memory);
  const auto &vertex = args[0].ValueVertex();
  size_t in_degree = UnwrapDegreeResult(vertex.InDegree(ctx.view));
  return TypedValue(static_cast<int64_t>(in_degree), ctx.memory);
}

TypedValue OutDegree(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, Vertex>>("outDegree", args, nargs);
  if (args[0].IsNull()) return TypedValue(ctx.memory);
  const auto &vertex = args[0].ValueVertex();
  size_t out_degree = UnwrapDegreeResult(vertex.OutDegree(ctx.view));
  return TypedValue(static_cast<int64_t>(out_degree), ctx.memory);
}

// Type-set shared by each strict to* and its *OrNull variant: strict throws on a rejected type, *OrNull
// returns null; a parse failure on an accepted type returns null in both.
using ToBooleanTypes = Or<Null, Bool, Integer, String>;  // Integer, not Number: toBoolean rejects floats.
using ToNumericTypes = Or<Null, Bool, Number, String>;   // shared by toFloat and toInteger.
using ToStringTypes =
    Or<Null, String, Number, Date, LocalTime, LocalDateTime, Duration, ZonedDateTime, Bool, Enum, Point2d, Point3d>;

TypedValue ToBoolean(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<ToBooleanTypes>("toBoolean", args, nargs);
  const auto &value = args[0];
  if (value.IsNull()) {
    return TypedValue(ctx.memory);
  } else if (value.IsBool()) {
    return TypedValue(value.ValueBool(), ctx.memory);
  } else if (value.IsInt()) {
    return TypedValue(value.ValueInt() != 0L, ctx.memory);
  } else {
    auto s = utils::ToUpperCase(utils::Trim(value.ValueString()));
    if (s == "TRUE" || s == "T") return TypedValue(true, ctx.memory);
    if (s == "FALSE" || s == "F") return TypedValue(false, ctx.memory);
    // I think this is just stupid and that exception should be thrown, but
    // neo4j does it this way...
    return TypedValue(ctx.memory);
  }
}

TypedValue ToFloat(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<ToNumericTypes>("toFloat", args, nargs);
  const auto &value = args[0];
  if (value.IsNull()) {
    return TypedValue(ctx.memory);
  } else if (value.IsInt()) {
    return TypedValue(static_cast<double>(value.ValueInt()), ctx.memory);
  } else if (value.IsBool()) {
    return TypedValue(value.ValueBool() ? 1.0 : 0.0, ctx.memory);
  } else if (value.IsDouble()) {
    return TypedValue(value, ctx.memory);
  } else {
    try {
      return TypedValue(utils::ParseDouble(utils::Trim(value.ValueString())), ctx.memory);
    } catch (const utils::BasicException &) {
      return TypedValue(ctx.memory);
    }
  }
}

// int64's maximum is not representable as a double, so the bound is the
// smallest double above the range, 2^63, and it is exclusive.
constexpr double kInt64UpperBoundExclusive = 9223372036854775808.0;
constexpr auto kInt64LowerBoundInclusive = static_cast<double>(std::numeric_limits<int64_t>::min());

// False for NaN, which compares false against both bounds.
bool IsWithinInt64Range(const double value) {
  return value >= kInt64LowerBoundInclusive && value < kInt64UpperBoundExclusive;
}

// Truncates toward zero, saturating at either end of the range and taking NaN
// to zero. This is how a floating point argument converts: the C++ cast is
// undefined outside the range, so the bounds are applied before it.
int64_t TruncateToInteger(const double value) {
  if (std::isnan(value)) return 0;
  if (value >= kInt64UpperBoundExclusive) return std::numeric_limits<int64_t>::max();
  if (value < kInt64LowerBoundInclusive) return std::numeric_limits<int64_t>::min();
  return static_cast<int64_t>(value);
}

// A string can fail to yield an integer in two ways that are reported
// differently: one naming no number at all is null, while one naming a number
// too large for the type is an error in toInteger and null in toIntegerOrNull.
enum class StringToInteger : std::uint8_t { kOk, kNotANumber, kOutOfRange };

std::pair<StringToInteger, int64_t> ParseInteger(std::string_view text) {
  const auto trimmed = utils::Trim(text);
  // A whole-number string is parsed as an integer directly. A double holds
  // fewer significant digits than int64, so going through one would round large
  // values onto a neighbouring integer or off the end of the range.
  int64_t parsed{};
  const auto *const begin = trimmed.data();
  const auto *const end = begin + trimmed.size();
  if (const auto [stopped_at, ec] = std::from_chars(begin, end, parsed); stopped_at == end) {
    if (ec == std::errc{}) return {StringToInteger::kOk, parsed};
    if (ec == std::errc::result_out_of_range) return {StringToInteger::kOutOfRange, 0};
    // Empty text consumes nothing, which leaves the cursor at the end as well,
    // so reaching it is not on its own a sign that a number was read.
  }

  // Anything else is only meaningful as a floating point number, and is
  // truncated toward zero. Unlike a floating point argument it does not
  // saturate: the text named an exact value, and no integer stands for it.
  double as_double{};
  try {
    as_double = utils::ParseDouble(trimmed);
  } catch (const utils::BasicException &) {
    return {StringToInteger::kNotANumber, 0};
  }
  if (!IsWithinInt64Range(as_double)) return {StringToInteger::kOutOfRange, 0};
  return {StringToInteger::kOk, static_cast<int64_t>(as_double)};
}

TypedValue ToInteger(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<ToNumericTypes>("toInteger", args, nargs);
  const auto &value = args[0];
  if (value.IsNull()) {
    return TypedValue(ctx.memory);
  } else if (value.IsBool()) {
    return TypedValue(value.ValueBool() ? 1L : 0L, ctx.memory);
  } else if (value.IsInt()) {
    return TypedValue(value, ctx.memory);
  } else if (value.IsDouble()) {
    return TypedValue(TruncateToInteger(value.ValueDouble()), ctx.memory);
  } else {
    const auto [status, parsed] = ParseInteger(value.ValueString());
    switch (status) {
      case StringToInteger::kOk:
        return TypedValue(parsed, ctx.memory);
      case StringToInteger::kNotANumber:
        return TypedValue(ctx.memory);
      case StringToInteger::kOutOfRange:
        throw QueryRuntimeException("'{}' is outside the range of an integer.", value.ValueString());
    }
  }
}

// Null-on-rejected-type wrapper: accepted types delegate to the strict fn (still null on parse failure), rest -> null.
template <typename Types, TypedValue (*StrictFn)(const TypedValue *, int64_t, const FunctionContext &)>
TypedValue ConvertOrNull(const char *name, const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  if (nargs != 1) throw QueryRuntimeException("'{}' requires exactly 1 argument.", name);
  if (!Types::Check(args[0])) return TypedValue(ctx.memory);
  return StrictFn(args, nargs, ctx);
}

TypedValue ToBooleanOrNull(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  return ConvertOrNull<ToBooleanTypes, ToBoolean>("toBooleanOrNull", args, nargs, ctx);
}

TypedValue ToFloatOrNull(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  return ConvertOrNull<ToNumericTypes, ToFloat>("toFloatOrNull", args, nargs, ctx);
}

TypedValue ToIntegerOrNull(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  if (nargs != 1) throw QueryRuntimeException("'{}' requires exactly 1 argument.", "toIntegerOrNull");
  if (!ToNumericTypes::Check(args[0])) return TypedValue(ctx.memory);
  // A string naming a value out of range is an error in the strict form but
  // null here, so the string case cannot delegate the way the rest can.
  if (args[0].IsString()) {
    const auto [status, parsed] = ParseInteger(args[0].ValueString());
    return status == StringToInteger::kOk ? TypedValue(parsed, ctx.memory) : TypedValue(ctx.memory);
  }
  return ToInteger(args, nargs, ctx);
}

TypedValue ToBooleanList(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, List>>("toBooleanList", args, nargs);
  const auto &value = args[0];
  if (value.IsNull()) {
    return TypedValue(ctx.memory);
  }
  const auto &list = value.ValueList();
  TypedValue::TVector values(ctx.memory);
  values.reserve(list.size());
  for (const auto &element : list) values.emplace_back(ToBooleanOrNull(&element, 1, ctx));
  return TypedValue(std::move(values));
}

TypedValue ToFloatList(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, List>>("toFloatList", args, nargs);
  const auto &value = args[0];
  if (value.IsNull()) {
    return TypedValue(ctx.memory);
  }
  const auto &list = value.ValueList();
  TypedValue::TVector values(ctx.memory);
  values.reserve(list.size());
  for (const auto &element : list) values.emplace_back(ToFloatOrNull(&element, 1, ctx));
  return TypedValue(std::move(values));
}

TypedValue ToIntegerList(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, List>>("toIntegerList", args, nargs);
  const auto &value = args[0];
  if (value.IsNull()) {
    return TypedValue(ctx.memory);
  }
  const auto &list = value.ValueList();
  TypedValue::TVector values(ctx.memory);
  values.reserve(list.size());
  for (const auto &element : list) values.emplace_back(ToIntegerOrNull(&element, 1, ctx));
  return TypedValue(std::move(values));
}

TypedValue Type(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, Edge>>("type", args, nargs);
  auto *dba = ctx.db_accessor;
  if (args[0].IsNull()) return TypedValue(ctx.memory);
  if (args[0].IsVirtualEdge()) return {args[0].ValueVirtualEdge().EdgeTypeName(), ctx.memory};
  return TypedValue(dba->EdgeTypeToName(args[0].ValueEdge().EdgeType()), ctx.memory);
}

TypedValue ValueType(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null,
           Bool,
           Integer,
           Double,
           String,
           List,
           Map,
           Vertex,
           Edge,
           Path,
           Date,
           LocalTime,
           LocalDateTime,
           ZonedDateTime,
           Duration,
           Graph,
           Enum,
           Point2d,
           Point3d>>("type", args, nargs);
  // The type names returned should be standardized openCypher type names.
  // https://github.com/opencypher/openCypher/blob/master/docs/openCypher9.pdf
  switch (args[0].type()) {
    case TypedValue::Type::Null:
      return TypedValue("NULL", ctx.memory);
    case TypedValue::Type::Bool:
      return TypedValue("BOOLEAN", ctx.memory);
    case TypedValue::Type::Int:
      return TypedValue("INTEGER", ctx.memory);
    case TypedValue::Type::Double:
      return TypedValue("FLOAT", ctx.memory);
    case TypedValue::Type::String:
      return TypedValue("STRING", ctx.memory);
    case TypedValue::Type::List:
    case TypedValue::Type::VectorRef:  // a lazy embedding is semantically a list of floats
      return TypedValue("LIST", ctx.memory);
    case TypedValue::Type::Map:
      return TypedValue("MAP", ctx.memory);
    case TypedValue::Type::Vertex:
      return TypedValue("NODE", ctx.memory);
    case TypedValue::Type::Edge:
      return TypedValue("RELATIONSHIP", ctx.memory);
    case TypedValue::Type::VirtualEdge:
      return TypedValue("VIRTUAL_RELATIONSHIP", ctx.memory);
    case TypedValue::Type::VirtualNode:
      return TypedValue("VIRTUAL_NODE", ctx.memory);
    case TypedValue::Type::Path:
      return TypedValue("PATH", ctx.memory);
    case TypedValue::Type::Date:
      return TypedValue("DATE", ctx.memory);
    case TypedValue::Type::LocalTime:
      return TypedValue("LOCAL_TIME", ctx.memory);
    case TypedValue::Type::LocalDateTime:
      return TypedValue("LOCAL_DATE_TIME", ctx.memory);
    case TypedValue::Type::Duration:
      return TypedValue("DURATION", ctx.memory);
    case TypedValue::Type::Enum:
      return TypedValue("ENUM", ctx.memory);
    case TypedValue::Type::Point2d:
    case TypedValue::Type::Point3d:
      return TypedValue("POINT", ctx.memory);
    case TypedValue::Type::ZonedDateTime:
      return TypedValue("ZONED_DATE_TIME", ctx.memory);
    case TypedValue::Type::Graph:
      return TypedValue("GRAPH", ctx.memory);
    case TypedValue::Type::VirtualGraph:
      return TypedValue("VIRTUAL_GRAPH", ctx.memory);
    case TypedValue::Type::Function:
      throw QueryRuntimeException("Unknown value type! Please report an issue!");
  }
}

// TODO: How is Keys different from Properties function?
TypedValue Keys(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, Vertex, Edge, Map>>("keys", args, nargs);
  auto *dba = ctx.db_accessor;
  auto get_keys = [&](const auto &record_accessor, auto const &is_allowed) {
    TypedValue::TVector keys(ctx.memory);
    // Only the property names are read below, so a value left as a reference is never looked at.
    auto maybe_props = record_accessor.PropertiesCompact(ctx.view);
    if (!maybe_props) {
      switch (maybe_props.error()) {
        case storage::Error::DELETED_OBJECT:
          throw QueryRuntimeException("Trying to get keys from a deleted object.");
        case storage::Error::NONEXISTENT_OBJECT:
          throw query::QueryRuntimeException("Trying to get keys from an object that doesn't exist.");
        case storage::Error::SERIALIZATION_ERROR:
        case storage::Error::VERTEX_HAS_EDGES:
        case storage::Error::PROPERTIES_DISABLED:
          throw QueryRuntimeException("Unexpected error when getting keys.");
      }
    }
    for (const auto &property : *maybe_props) {
      if (is_allowed(property.first)) keys.emplace_back(dba->PropertyToName(property.first));
    }
    return TypedValue(std::move(keys));
  };
  auto const *checker = ctx.auth_checker;

  const auto &value = args[0];
  if (value.IsNull()) {
    return TypedValue(ctx.memory);
  }
  if (value.IsVertex()) {
    auto const &vertex = value.ValueVertex();
    if (!checker) return get_keys(vertex, allow_all_properties);
    auto maybe_labels = vertex.Labels(ctx.view);
    if (!maybe_labels) {
      ThrowVertexLabelsReadFailure(maybe_labels.error());
    }
    return get_keys(vertex, [&](storage::PropertyId prop) {
      return checker->HasPropertyPermission(*maybe_labels, prop, AuthQuery::PropertyPermissionType::READ);
    });
  }
  if (value.IsEdge()) {
    auto const &edge = value.ValueEdge();
    if (!checker) return get_keys(edge, allow_all_properties);
    return get_keys(edge, [&](storage::PropertyId prop) {
      return checker->HasPropertyPermission(edge.EdgeType(), prop, AuthQuery::PropertyPermissionType::READ);
    });
  }
  if (value.IsVirtualNode()) {
    TypedValue::TVector keys(ctx.memory);
    for (auto const &[prop_id, prop_value] : value.ValueVirtualNode().Properties()) {
      keys.emplace_back(dba->PropertyToName(prop_id));
    }
    return TypedValue(std::move(keys));
  }
  if (value.IsVirtualEdge()) {
    TypedValue::TVector keys(ctx.memory);
    for (auto const &[prop_id, prop_value] : value.ValueVirtualEdge().Properties()) {
      keys.emplace_back(dba->PropertyToName(prop_id));
    }
    return TypedValue(std::move(keys));
  }

  // map
  TypedValue::TVector keys(ctx.memory);
  for (const auto &[string_key, value] : value.ValueMap()) {
    keys.emplace_back(string_key);
  }
  return TypedValue(std::move(keys));
}

TypedValue Values(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, Vertex, Edge, Map>>("values", args, nargs);

  auto get_values = [&](const auto &record_accessor, auto const &is_allowed) {
    TypedValue::TVector values(ctx.memory);
    // Like properties(n): compact values leave an embedding a reference.
    auto maybe_props = ctx.compact_property_values ? record_accessor.PropertiesCompact(ctx.view)
                                                   : record_accessor.Properties(ctx.view);
    if (!maybe_props) {
      switch (maybe_props.error()) {
        case storage::Error::DELETED_OBJECT:
          throw QueryRuntimeException("Trying to get keys from a deleted object.");
        case storage::Error::NONEXISTENT_OBJECT:
          throw query::QueryRuntimeException("Trying to get keys from an object that doesn't exist.");
        case storage::Error::SERIALIZATION_ERROR:
        case storage::Error::VERTEX_HAS_EDGES:
        case storage::Error::PROPERTIES_DISABLED:
          throw QueryRuntimeException("Unexpected error when getting keys.");
      }
    }
    const auto value_context = ValueContextOf(ctx);
    for (const auto &[key, value] : *maybe_props) {
      if (is_allowed(key)) values.emplace_back(PropertyAsValueFor(ctx, value, record_accessor, key, value_context));
    }
    return TypedValue(std::move(values));
  };

  auto const *checker = ctx.auth_checker;

  const auto &value = args[0];
  if (value.IsNull()) {
    return TypedValue(ctx.memory);
  }
  if (value.IsVertex()) {
    auto const &vertex = value.ValueVertex();
    if (!checker) return get_values(vertex, allow_all_properties);
    auto maybe_labels = vertex.Labels(ctx.view);
    if (!maybe_labels) {
      ThrowVertexLabelsReadFailure(maybe_labels.error());
    }
    return get_values(vertex, [&](storage::PropertyId prop) {
      return checker->HasPropertyPermission(*maybe_labels, prop, AuthQuery::PropertyPermissionType::READ);
    });
  }
  if (value.IsEdge()) {
    auto const &edge = value.ValueEdge();
    if (!checker) return get_values(edge, allow_all_properties);
    return get_values(edge, [&](storage::PropertyId prop) {
      return checker->HasPropertyPermission(edge.EdgeType(), prop, AuthQuery::PropertyPermissionType::READ);
    });
  }
  auto *dba = ctx.db_accessor;
  if (value.IsVirtualNode()) {
    TypedValue::TVector values(ctx.memory);
    for (auto const &[prop_id, prop_value] : value.ValueVirtualNode().Properties()) {
      // NOLINTNEXTLINE(modernize-use-emplace)
      values.emplace_back(TypedValue(prop_value, dba->GetStorageAccessor()->GetNameIdMapper(), ctx.memory));
    }
    return TypedValue(std::move(values));
  }
  if (value.IsVirtualEdge()) {
    TypedValue::TVector values(ctx.memory);
    for (auto const &[prop_id, prop_value] : value.ValueVirtualEdge().Properties()) {
      // NOLINTNEXTLINE(modernize-use-emplace)
      values.emplace_back(TypedValue(prop_value, dba->GetStorageAccessor()->GetNameIdMapper(), ctx.memory));
    }
    return TypedValue(std::move(values));
  }

  // map
  TypedValue::TVector values(ctx.memory);
  for (const auto &[string_key, value] : value.ValueMap()) {
    values.emplace_back(value);
  }

  return TypedValue(std::move(values));
}

TypedValue Labels(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, Vertex>>("labels", args, nargs);
  auto *dba = ctx.db_accessor;
  if (args[0].IsNull()) return TypedValue(ctx.memory);
  if (args[0].IsVirtualNode()) {
    const auto &node_labels = args[0].ValueVirtualNode().Labels();
    TypedValue::TVector labels(ctx.memory);
    labels.reserve(node_labels.size());
    std::ranges::transform(
        node_labels, std::back_inserter(labels), [&](const auto &label) { return TypedValue(label, ctx.memory); });
    return TypedValue(std::move(labels));
  }
  TypedValue::TVector labels(ctx.memory);
  auto maybe_labels = args[0].ValueVertex().Labels(ctx.view);
  if (!maybe_labels) {
    ThrowVertexLabelsReadFailure(maybe_labels.error());
  }
  for (const auto &label : *maybe_labels) {
    labels.emplace_back(dba->LabelToName(label));
  }
  return TypedValue(std::move(labels));
}

TypedValue Nodes(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, Path>>("nodes", args, nargs);
  if (args[0].IsNull()) return TypedValue(ctx.memory);
  const auto &vertices = args[0].ValuePath().vertices();
  TypedValue::TVector values(ctx.memory);
  values.reserve(vertices.size());
  for (const auto &v : vertices) values.emplace_back(v);
  return TypedValue(std::move(values));
}

TypedValue Relationships(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, Path>>("relationships", args, nargs);
  if (args[0].IsNull()) return TypedValue(ctx.memory);
  const auto &edges = args[0].ValuePath().edges();
  TypedValue::TVector values(ctx.memory);
  values.reserve(edges.size());
  for (const auto &e : edges) values.emplace_back(e);
  return TypedValue(std::move(values));
}

TypedValue Range(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, Integer>, Or<Null, Integer>, Optional<Or<Null, NonZeroInteger>>>("range", args, nargs);
  for (int64_t i = 0; i < nargs; ++i)
    if (args[i].IsNull()) return TypedValue(ctx.memory);
  auto lbound = args[0].ValueInt();
  auto rbound = args[1].ValueInt();
  int64_t step = nargs == 3 ? args[2].ValueInt() : 1;
  TypedValue::TVector list(ctx.memory);
  if (lbound <= rbound && step > 0) {
    int64_t n = ((rbound - lbound + 1) + (step - 1)) / step;
    list.reserve(n);
    for (auto i = lbound; i <= rbound; i += step) {
      list.emplace_back(i);
    }
    MG_ASSERT(list.size() == n);
  } else if (lbound >= rbound && step < 0) {
    int64_t n = ((lbound - rbound + 1) + (-step - 1)) / -step;
    list.reserve(n);
    for (auto i = lbound; i >= rbound; i += step) {
      list.emplace_back(i);
    }
    MG_ASSERT(list.size() == n);
  }
  return TypedValue(std::move(list));
}

TypedValue Tail(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, List>>("tail", args, nargs);
  if (args[0].IsNull()) return TypedValue(ctx.memory);
  TypedValue::TVector list(args[0].ValueList(), ctx.memory);
  if (list.empty()) return TypedValue(std::move(list));
  list.erase(list.begin());
  return TypedValue(std::move(list));
}

TypedValue ToSet(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, List>>("toSet", args, nargs);
  const auto &value = args[0];
  if (value.IsNull()) {
    return TypedValue(ctx.memory);
  }
  const auto &elements = value.ValueList();
  using unique_collection = utils::pmr::unordered_set<TypedValue, TypedValue::Hash, TypedValue::BoolEqual>;
  auto unique_elements = unique_collection(
      elements.cbegin(), elements.cend(), elements.size() * 2, TypedValue::Hash{}, TypedValue::BoolEqual{}, ctx.memory);
  return TypedValue{TypedValue::TVector(
      std::make_move_iterator(unique_elements.begin()), std::make_move_iterator(unique_elements.end()), ctx.memory)};
}

TypedValue UniformSample(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, List>, Or<Null, NonNegativeInteger>>("uniformSample", args, nargs);
  static thread_local std::mt19937 pseudo_rand_gen_{std::random_device{}()};
  if (args[0].IsNull() || args[1].IsNull()) return TypedValue(ctx.memory);
  const auto &population = args[0].ValueList();
  auto population_size = population.size();
  if (population_size == 0) return TypedValue(ctx.memory);
  auto desired_length = args[1].ValueInt();
  std::uniform_int_distribution<uint64_t> rand_dist{0, population_size - 1};
  TypedValue::TVector sampled(ctx.memory);
  sampled.reserve(desired_length);
  for (int64_t i = 0; i < desired_length; ++i) {
    sampled.emplace_back(population[rand_dist(pseudo_rand_gen_)]);
  }
  return TypedValue(std::move(sampled));
}

TypedValue Abs(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, Number>>("abs", args, nargs);
  const auto &value = args[0];
  if (value.IsNull()) {
    return TypedValue(ctx.memory);
  } else if (value.IsInt()) {
    return TypedValue(std::abs(value.ValueInt()), ctx.memory);
  } else {
    return TypedValue(std::abs(value.ValueDouble()), ctx.memory);
  }
}

#define WRAP_CMATH_FLOAT_FUNCTION(name, lowercased_name)                               \
  TypedValue name(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) { \
    FType<Or<Null, Number>>(#lowercased_name, args, nargs);                            \
    const auto &value = args[0];                                                       \
    if (value.IsNull()) {                                                              \
      return TypedValue(ctx.memory);                                                   \
    } else if (value.IsInt()) {                                                        \
      return TypedValue(lowercased_name(value.ValueInt()), ctx.memory);                \
    } else {                                                                           \
      return TypedValue(lowercased_name(value.ValueDouble()), ctx.memory);             \
    }                                                                                  \
  }

WRAP_CMATH_FLOAT_FUNCTION(Ceil, ceil)
WRAP_CMATH_FLOAT_FUNCTION(Floor, floor)
// We are not completely compatible with neoj4 in this function because,
// neo4j rounds -0.5, -1.5, -2.5... to 0, -1, -2...
WRAP_CMATH_FLOAT_FUNCTION(Round, round)
WRAP_CMATH_FLOAT_FUNCTION(Exp, exp)
WRAP_CMATH_FLOAT_FUNCTION(Log, log)
WRAP_CMATH_FLOAT_FUNCTION(Log10, log10)
WRAP_CMATH_FLOAT_FUNCTION(Sqrt, sqrt)
WRAP_CMATH_FLOAT_FUNCTION(Acos, acos)
WRAP_CMATH_FLOAT_FUNCTION(Asin, asin)
WRAP_CMATH_FLOAT_FUNCTION(Atan, atan)
WRAP_CMATH_FLOAT_FUNCTION(Cos, cos)
WRAP_CMATH_FLOAT_FUNCTION(Sin, sin)
WRAP_CMATH_FLOAT_FUNCTION(Tan, tan)

#undef WRAP_CMATH_FLOAT_FUNCTION

TypedValue Atan2(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, Number>, Or<Null, Number>>("atan2", args, nargs);
  if (args[0].IsNull() || args[1].IsNull()) return TypedValue(ctx.memory);
  auto to_double = [](const TypedValue &t) -> double {
    if (t.IsInt()) {
      return t.ValueInt();
    } else {
      return t.ValueDouble();
    }
  };
  double y = to_double(args[0]);
  double x = to_double(args[1]);
  return TypedValue(atan2(y, x), ctx.memory);
}

TypedValue Sign(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, Number>>("sign", args, nargs);
  auto sign = [&](auto x) { return TypedValue((0 < x) - (x < 0), ctx.memory); };
  const auto &value = args[0];
  if (value.IsNull()) {
    return TypedValue(ctx.memory);
  } else if (value.IsInt()) {
    return sign(value.ValueInt());
  } else {
    return sign(value.ValueDouble());
  }
}

TypedValue E(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<void>("e", args, nargs);
  return TypedValue(M_E, ctx.memory);
}

TypedValue Pi(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<void>("pi", args, nargs);
  return TypedValue(M_PI, ctx.memory);
}

TypedValue Rand(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<void>("rand", args, nargs);
  static thread_local std::mt19937 pseudo_rand_gen_{std::random_device{}()};
  static thread_local std::uniform_real_distribution<> rand_dist_{0, 1};
  return TypedValue(rand_dist_(pseudo_rand_gen_), ctx.memory);
}

template <class TPredicate>
TypedValue StringMatchOperator(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  // A non-string on either side compares to Null rather than raising. An index scan narrows the
  // subject to the string type segment before any filter runs, so raising would let the presence
  // of an index decide whether the query errors at all: it would raise on a property that holds a
  // string and stay silent on one that holds none. Null keeps the answer the same either way, and
  // makes the whole predicate answerable from the index alone.
  if (nargs != 2) {
    throw QueryRuntimeException("'{}' requires exactly 2 arguments.", TPredicate::name);
  }
  if (!args[0].IsString() || !args[1].IsString()) return TypedValue(ctx.memory);
  const auto &s1 = args[0].ValueString();
  const auto &s2 = args[1].ValueString();
  return TypedValue(TPredicate{}(s1, s2), ctx.memory);
}

// Check if s1 starts with s2.
struct StartsWithPredicate {
  static constexpr const char *name = "startsWith";

  bool operator()(const TypedValue::TString &s1, const TypedValue::TString &s2) const {
    if (s1.size() < s2.size()) return false;
    return std::equal(s2.begin(), s2.end(), s1.begin());
  }
};

auto StartsWith = StringMatchOperator<StartsWithPredicate>;

// Check if s1 ends with s2.
struct EndsWithPredicate {
  static constexpr const char *name = "endsWith";

  bool operator()(const TypedValue::TString &s1, const TypedValue::TString &s2) const {
    if (s1.size() < s2.size()) return false;
    return std::equal(s2.rbegin(), s2.rend(), s1.rbegin());
  }
};

auto EndsWith = StringMatchOperator<EndsWithPredicate>;

// Check if s1 contains s2.
struct ContainsPredicate {
  static constexpr const char *name = "contains";

  bool operator()(const TypedValue::TString &s1, const TypedValue::TString &s2) const {
    if (s1.size() < s2.size()) return false;
    return s1.contains(s2);
  }
};

auto Contains = StringMatchOperator<ContainsPredicate>;

TypedValue Assert(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Bool, Optional<String>>("assert", args, nargs);
  if (!args[0].ValueBool()) {
    std::string message("Assertion failed");
    if (nargs == 2) {
      message += ": ";
      message += args[1].ValueString();
    }
    message += ".";
    throw QueryRuntimeException(message);
  }
  return TypedValue(args[0], ctx.memory);
}

TypedValue Counter(const TypedValue *args, int64_t nargs, const FunctionContext &context) {
  FType<String, Integer, Optional<NonZeroInteger>>("counter", args, nargs);
  int64_t step = 1;
  if (nargs == 3) {
    step = args[2].ValueInt();
  }

  auto [it, inserted] = context.counters->emplace(args[0].ValueString(), args[1].ValueInt());
  auto value = it->second;
  it->second += step;

  return TypedValue(value, context.memory);
}

TypedValue IdOf(const TypedValue &arg, const FunctionContext &ctx) {
  if (arg.IsNull()) {
    return TypedValue(ctx.memory);
  } else if (arg.IsVirtualNode()) {
    return TypedValue(arg.ValueVirtualNode().CypherId(), ctx.memory);
  } else if (arg.IsVertex()) {
    return TypedValue(arg.ValueVertex().CypherId(), ctx.memory);
  } else if (arg.IsVirtualEdge()) {
    return TypedValue(arg.ValueVirtualEdge().Gid().AsInt(), ctx.memory);
  } else {
    return TypedValue(arg.ValueEdge().CypherId(), ctx.memory);
  }
}

TypedValue Id(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, Vertex, Edge>>("id", args, nargs);
  return IdOf(args[0], ctx);
}

// Returns the id as a string for compatibility with external integrations.
TypedValue ElementId(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, Vertex, Edge>>("elementId", args, nargs);
  auto id = IdOf(args[0], ctx);
  if (id.IsNull()) return id;
  return TypedValue(std::to_string(id.ValueInt()), ctx.memory);
}

// Conversion core shared by toString and toStringOrNull; nullopt iff the enum can't be resolved to a name.
std::optional<TypedValue> TryToString(const TypedValue &arg, const FunctionContext &ctx) {
  using enum TypedValue::Type;
  switch (arg.type()) {
    case Null: {
      return TypedValue(ctx.memory);
    }

    case String: {
      return TypedValue(arg, ctx.memory);
    }

    case Int: {
      // TODO: This is making a pointless copy of std::string, we may want to
      // use a different conversion to string
      return TypedValue(std::to_string(arg.ValueInt()), ctx.memory);
    }

    case Double: {
      return TypedValue(memgraph::utils::DoubleToString(arg.ValueDouble()), ctx.memory);
    }

    case Date: {
      return TypedValue(arg.ValueDate().ToString(), ctx.memory);
    }

    case LocalTime: {
      return TypedValue(arg.ValueLocalTime().ToString(), ctx.memory);
    }

    case LocalDateTime: {
      return TypedValue(arg.ValueLocalDateTime().ToString(), ctx.memory);
    }

    case Duration: {
      return TypedValue(arg.ValueDuration().ToString(), ctx.memory);
    }

    case ZonedDateTime: {
      return TypedValue(arg.ValueZonedDateTime().ToString(), ctx.memory);
    }

    case Enum: {
      auto opt_str = ctx.db_accessor->EnumToName(arg.ValueEnum());
      if (!opt_str) return std::nullopt;
      return TypedValue(*opt_str, ctx.memory);
    }

    case Bool: {
      return TypedValue(arg.ValueBool() ? "true" : "false", ctx.memory);
    }

    case Point2d: {
      return TypedValue(CypherConstructionFor(arg.ValuePoint2d()), ctx.memory);
    }

    case Point3d: {
      return TypedValue(CypherConstructionFor(arg.ValuePoint3d()), ctx.memory);
    }

    case List:
    case VectorRef:
    case Map:
    case Vertex:
    case Edge:
    case VirtualEdge:
    case VirtualNode:
    case Path:
    case Graph:
    case VirtualGraph:
    case Function: {
      MG_ASSERT(false, "unexpected TypedValue::Type");
    }
  }
}

TypedValue ToString(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<ToStringTypes>("toString", args, nargs);
  auto converted = TryToString(args[0], ctx);
  if (!converted) throw QueryRuntimeException("'toString' the given enum can't be converted to a string");
  return *std::move(converted);
}

TypedValue ToStringOrNull(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  if (nargs != 1) {
    throw QueryRuntimeException("'toStringOrNull' requires exactly 1 argument.");
  }
  // Rejected type or unconvertible value -> null.
  if (!ToStringTypes::Check(args[0])) return TypedValue(ctx.memory);
  auto converted = TryToString(args[0], ctx);
  return converted ? *std::move(converted) : TypedValue(ctx.memory);
}

TypedValue ToStringList(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, List>>("toStringList", args, nargs);
  const auto &value = args[0];
  if (value.IsNull()) {
    return TypedValue(ctx.memory);
  }
  const auto &list = value.ValueList();
  TypedValue::TVector values(ctx.memory);
  values.reserve(list.size());
  // Per-element via ToStringOrNull (not ToString): non-stringifiable elements become null.
  for (const auto &element : list) values.emplace_back(ToStringOrNull(&element, 1, ctx));
  return TypedValue(std::move(values));
}

// edited by Pat

TypedValue ToIntegerOrNull(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  if (nargs != 1) {
    throw QueryRuntimeException("'toIntegerOrNull' requires exactly 1 argument.");
  }

  const auto &arg = args[0];
  using enum TypedValue::Type;
  switch (arg.type()) {
    case Int: {
      return {arg, ctx.memory};
    }

    case String: {
      return TypedValue(std::stoi(arg.ValueString()), ctx.memory);
    }

    case Double: {
      return TypedValue((int64_t)(arg.ValueDouble() < 0 ? arg.ValueDouble() - 0.5 : arg.ValueDouble() + 0.5), ctx.memory);
    }

	/*
	returns as YYYYMMDD in one big integer, since years are 0-9999. e.g. 1947/07/30 -> 19470730
	I did this because it's impossible to convert the YYYYMMDD format into days in an integer without rounding errors,
	so this is more of a visual representation in integer form.
	*/
    case Date: {
      return TypedValue((int64_t)(arg.ValueDate().year * 10000 + arg.ValueDate().month * 100 + arg.ValueDate().day), ctx.memory);
    }

    case LocalTime: { //Returns time in seconds since 00:00
      return TypedValue((int64_t)(arg.ValueLocalTime().hour * 3600 + arg.ValueLocalTime().minute * 60 + arg.ValueLocalTime().second), ctx.memory);
    }

//    case LocalDateTime: {
//      return TypedValue((arg.ValueLocalDateTime()), ctx.memory);
//    }

    case Duration: { //returns duration in microseconds
      return TypedValue((int64_t)(arg.ValueDuration().microseconds), ctx.memory);
    }

//    case ZonedDateTime: {
//      return TypedValue((arg.ValueZonedDateTime()), ctx.memory);
//    }

// Not really possible to represent different status strings as a set of ints
//    case Enum: {
//      auto opt_str = ctx.db_accessor->EnumToName(arg.ValueEnum());
//      if (opt_str.HasError()) throw QueryRuntimeException("'toString' the given enum can't be converted to a string");
//      return TypedValue(*opt_str, ctx.memory);
//    }

    case Bool: {
      return TypedValue(arg.ValueBool() ? 1 : 0, ctx.memory);
    }

    case ZonedDateTime: //timezone returned as string
    case LocalDateTime: //moved LocalDateTime because it's very difficult to represent the whole date and time in a single integer
    case Enum:
    case Null:
    case List:
    case Map:
    case Vertex:
    case Edge:
    case Path:
    case Graph:
    case Function:
    case Point2d:
    case Point3d: {
      return TypedValue(ctx.memory);
    }
  }
}

TypedValue ToFloatOrNull(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  if (nargs != 1) {
    throw QueryRuntimeException("'toFloatOrNull' requires exactly 1 argument.");
  }

  const auto &arg = args[0];
  using enum TypedValue::Type;
  switch (arg.type()) {
    case Double: {
      return {arg, ctx.memory};
    }

    case String: {
      return TypedValue(std::stod(arg.ValueString(), ctx.memory);
    }

    case Int: {
      return TypedValue((double)(arg.ValueInt()), ctx.memory);
    }

    case Date: { //returns year since 0000 in number of days (very big double)
      return TypedValue((double)(arg.ValueDate().year * 365.25 + arg.ValueDate().month * 30.4375 + arg.ValueDate().day), ctx.memory);
    }

     case LocalTime: { //Returns time in seconds since 00:00
      return TypedValue((double)(arg.ValueLocalTime().hour * 3600 + arg.ValueLocalTime().minute * 60 + arg.ValueLocalTime().second), ctx.memory);
    }

    case LocalDateTime: { // combines Date and LocalTime, where LocalTime is appended after the decimal as a percentage of the progression of the day
      return TypedValue((double)(arg.ValueDate().year * 365.25 + arg.ValueDate().month * 30.4375 + arg.ValueDate().day +
                                 arg.ValueLocalTime().hour/24 + arg.ValueLocalTime().minute/1440 + arg.ValueLocalTime().second/86400), ctx.memory);
    }

    case Duration: { //returns duration in microseconds
      return TypedValue((double)(arg.ValueDuration().microseconds), ctx.memory);
    }
//	  returns timezone as string
//    case ZonedDateTime: {
//      return TypedValue(arg.ValueZonedDateTime(), ctx.memory);
//    }

// Not really possible to represent different status strings as a set of floats
//    case Enum: {
//      auto opt_str = ctx.db_accessor->EnumToName(arg.ValueEnum());
//      if (opt_str.HasError()) throw QueryRuntimeException("'toString' the given enum can't be converted to a string");
//      return TypedValue(*opt_str, ctx.memory);
//    }

    case Bool: {
      return TypedValue(arg.ValueBool() ? 1.0 : 0.0, ctx.memory);
    }
	case ZonedDateTime:
    case Enum:
    case Null:
    case List:
    case Map:
    case Vertex:
    case Edge:
    case Path:
    case Graph:
    case Function:
    case Point2d:
    case Point3d: {
      return TypedValue(ctx.memory);
    }
  }
}

//edited by Pat

TypedValue Timestamp(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Optional<Or<Date, LocalTime, LocalDateTime, ZonedDateTime, Duration>>>("timestamp", args, nargs);

  if (nargs == 0) {
    return TypedValue(ctx.timestamp, ctx.memory);
  }

  const auto &arg = *args;
  if (arg.IsDate()) {
    return TypedValue(arg.ValueDate().MicrosecondsSinceEpoch(), ctx.memory);
  }
  if (arg.IsLocalTime()) {
    return TypedValue(arg.ValueLocalTime().MicrosecondsSinceEpoch(), ctx.memory);
  }
  if (arg.IsLocalDateTime()) {
    // Timestamps need to be in system time (UTC)
    return TypedValue(arg.ValueLocalDateTime().SysMicrosecondsSinceEpoch(), ctx.memory);
  }
  if (arg.IsDuration()) {
    return TypedValue(arg.ValueDuration().microseconds, ctx.memory);
  }
  if (arg.IsZonedDateTime()) {
    return TypedValue(arg.ValueZonedDateTime().SysMicrosecondsSinceEpoch().count(), ctx.memory);
  }
  return TypedValue(ctx.timestamp, ctx.memory);
}

TypedValue Left(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, String>, Or<Null, NonNegativeInteger>>("left", args, nargs);
  if (args[0].IsNull() || args[1].IsNull()) return TypedValue(ctx.memory);
  return TypedValue(utils::SubstrUtf8(args[0].ValueString(), 0, args[1].ValueInt()), ctx.memory);
}

TypedValue Right(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, String>, Or<Null, NonNegativeInteger>>("right", args, nargs);
  if (args[0].IsNull() || args[1].IsNull()) return TypedValue(ctx.memory);
  const auto &str = args[0].ValueString();
  auto len = args[1].ValueInt();
  return TypedValue(std::string_view{str}.substr(utils::Utf8OffsetOfLastCodePoints(str, len)), ctx.memory);
}

TypedValue CallStringFunction(const TypedValue *args, int64_t nargs, utils::MemoryResource *memory, const char *name,
                              std::function<TypedValue::TString(const TypedValue::TString &)> fun) {
  FType<Or<Null, String>>(name, args, nargs);
  if (args[0].IsNull()) return TypedValue(memory);
  return TypedValue(fun(args[0].ValueString()), memory);
}

TypedValue LTrim(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  return CallStringFunction(args, nargs, ctx.memory, "lTrim", [&](const auto &str) {
    return TypedValue::TString(utils::LTrim(str), ctx.memory);
  });
}

TypedValue RTrim(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  return CallStringFunction(args, nargs, ctx.memory, "rTrim", [&](const auto &str) {
    return TypedValue::TString(utils::RTrim(str), ctx.memory);
  });
}

TypedValue Trim(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  return CallStringFunction(args, nargs, ctx.memory, "trim", [&](const auto &str) {
    return TypedValue::TString(utils::Trim(str), ctx.memory);
  });
}

TypedValue Reverse(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, String, List>>("reverse", args, nargs);
  if (args[0].IsList()) {
    const auto &list = args[0].ValueList();
    return TypedValue(TypedValue::TVector(list.rbegin(), list.rend(), ctx.memory));
  }
  return CallStringFunction(args, nargs, ctx.memory, "reverse", [&](const auto &str) {
    TypedValue::TString res(ctx.memory);
    utils::ReverseUtf8(&res, str);
    return res;
  });
}

TypedValue ToLower(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  return CallStringFunction(args, nargs, ctx.memory, "toLower", [&](const auto &str) {
    return una::cases::to_lowercase_utf8<char>(str, TypedValue::TString::allocator_type{ctx.memory});
  });
}

TypedValue ToUpper(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  return CallStringFunction(args, nargs, ctx.memory, "toUpper", [&](const auto &str) {
    return una::cases::to_uppercase_utf8<char>(str, TypedValue::TString::allocator_type{ctx.memory});
  });
}

TypedValue Replace(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, String>, Or<Null, String>, Or<Null, String>>("replace", args, nargs);
  if (args[0].IsNull() || args[1].IsNull() || args[2].IsNull()) {
    return TypedValue(ctx.memory);
  }
  TypedValue::TString replaced(ctx.memory);
  utils::Replace(&replaced, args[0].ValueString(), args[1].ValueString(), args[2].ValueString());
  return TypedValue(std::move(replaced));
}

TypedValue Split(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, String>, Or<Null, String>>("split", args, nargs);
  if (args[0].IsNull() || args[1].IsNull()) {
    return TypedValue(ctx.memory);
  }
  const auto &input = args[0].ValueString();
  TypedValue::TVector result(ctx.memory);
  if (input.empty()) {
    // utils::Split yields no fields at all for an empty input, but splitting a
    // non-null string must always produce at least one field.
    result.emplace_back("");
  } else {
    utils::Split(&result, input, args[1].ValueString());
  }
  return TypedValue(std::move(result));
}

TypedValue Substring(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, String>, NonNegativeInteger, Optional<NonNegativeInteger>>("substring", args, nargs);
  if (args[0].IsNull()) return TypedValue(ctx.memory);
  const auto &str = args[0].ValueString();
  auto start = args[1].ValueInt();
  if (nargs == 2) return TypedValue(utils::SubstrUtf8(str, start), ctx.memory);
  auto len = args[2].ValueInt();
  return TypedValue(utils::SubstrUtf8(str, start, len), ctx.memory);
}

TypedValue ToByteString(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<String>("toByteString", args, nargs);
  const auto &str = args[0].ValueString();
  if (str.empty()) return TypedValue("", ctx.memory);
  if (!utils::StartsWith(str, "0x") && !utils::StartsWith(str, "0X")) {
    throw QueryRuntimeException("'toByteString' argument must start with '0x'");
  }
  const auto &hex_str = utils::Substr(str, 2);
  auto read_hex = [](const char ch) -> unsigned char {
    if (ch >= '0' && ch <= '9') return ch - '0';
    if (ch >= 'a' && ch <= 'f') return ch - 'a' + 10;
    if (ch >= 'A' && ch <= 'F') return ch - 'A' + 10;
    throw QueryRuntimeException("'toByteString' argument has an invalid character '{}'", ch);
  };
  utils::pmr::string bytes(ctx.memory);
  bytes.reserve((1 + hex_str.size()) / 2);
  size_t i = 0;
  // Treat odd length hex string as having a leading zero.
  if (hex_str.size() % 2) bytes.append(1, read_hex(hex_str[i++]));
  for (; i < hex_str.size(); i += 2) {
    unsigned char byte = read_hex(hex_str[i]) * 16U + read_hex(hex_str[i + 1]);
    // MemcpyCast in case we are converting to a signed value, so as to avoid
    // undefined behaviour.
    bytes.append(1, std::bit_cast<decltype(bytes)::value_type>(byte));
  }
  return TypedValue(std::move(bytes));
}

TypedValue FromByteString(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<String, Optional<PositiveInteger>>("fromByteString", args, nargs);
  const auto &bytes = args[0].ValueString();
  if (bytes.empty()) return TypedValue("", ctx.memory);
  size_t min_length = bytes.size();
  if (nargs == 2) min_length = std::max(min_length, static_cast<size_t>(args[1].ValueInt()));
  utils::pmr::string str(ctx.memory);
  str.reserve(min_length * 2 + 2);
  str.append("0x");
  for (size_t pad = 0; pad < min_length - bytes.size(); ++pad) str.append(2, '0');
  // Convert the bytes to a character string in hex representation.
  // Unfortunately, we don't know whether the default `char` is signed or
  // unsigned, so we have to work around any potential undefined behaviour when
  // conversions between the 2 occur. That's why this function is more
  // complicated than it should be.
  auto to_hex = [](const unsigned char val) -> char {
    unsigned char ch = val < 10U ? static_cast<unsigned char>('0') + val : static_cast<unsigned char>('a') + val - 10U;
    return std::bit_cast<char>(ch);
  };
  for (unsigned char byte : bytes) {
    str.append(1, to_hex(byte / 16U));
    str.append(1, to_hex(byte % 16U));
  }
  return TypedValue(std::move(str));
}

template <typename T>
concept IsNumberOrInteger = utils::SameAsAnyOf<T, Number, Integer>;

template <IsNumberOrInteger ArgType>
bool MapNumericParameters(auto &parameter_mappings, const auto &input_parameters) {
  bool has_mapped_any_field{false};
  for (const auto &[key, value] : input_parameters) {
    if (auto it = parameter_mappings.find(key); it != parameter_mappings.end()) {
      has_mapped_any_field = true;
      if (value.IsInt()) {
        *it->second = value.ValueInt();
      } else if (std::is_same_v<ArgType, Number> && value.IsDouble()) {
        *it->second = value.ValueDouble();
      } else {
        std::string_view error = std::is_same_v<ArgType, Integer> ? "an integer." : "a numeric value.";
        throw QueryRuntimeException("Invalid value for key '{}'. Expected {}", key, error);
      }
    } else {
      throw QueryRuntimeException("Unknown key '{}'.", key);
    }
  }

  return has_mapped_any_field;
}

TypedValue Date(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Optional<Or<Null, String, Map, struct Date, LocalDateTime, ZonedDateTime>>>("date", args, nargs);
  if (nargs == 0) {
    return TypedValue(utils::LocalDateTime(ctx.timestamp).date(), ctx.memory);
  }

  if (args[0].IsNull()) {
    return TypedValue(ctx.memory);
  }

  if (args[0].IsDate()) {
    return args[0];
  }

  if (args[0].IsLocalDateTime()) {
    return TypedValue(utils::Date{args[0].ValueLocalDateTime().date()}, ctx.memory);
  }

  if (args[0].IsZonedDateTime()) {
    auto const &zdt{args[0].ValueZonedDateTime()};
    return TypedValue(
        utils::Date{{zdt.LocalYear(), static_cast<int64_t>(zdt.LocalMonth()), static_cast<int64_t>(zdt.LocalDay())}},
        ctx.memory);
  }

  if (args[0].IsString()) {
    const auto &[date_parameters, is_extended] = utils::ParseDateParameters(args[0].ValueString());
    return TypedValue(utils::Date(date_parameters), ctx.memory);
  }

  utils::DateParameters date_parameters;

  using namespace std::literals;
  std::unordered_map parameter_mappings = {std::pair{"year"sv, &date_parameters.year},
                                           std::pair{"month"sv, &date_parameters.month},
                                           std::pair{"day"sv, &date_parameters.day}};

  MapNumericParameters<Integer>(parameter_mappings, args[0].ValueMap());
  return TypedValue(utils::Date(date_parameters), ctx.memory);
}

TypedValue LocalTime(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Optional<Or<Null, String, Map, struct LocalTime, LocalDateTime, ZonedDateTime>>>("localtime", args, nargs);

  if (nargs == 0) {
    return TypedValue(utils::LocalDateTime(ctx.timestamp).local_time(), ctx.memory);
  }

  if (args[0].IsNull()) {
    return TypedValue(ctx.memory);
  }

  if (args[0].IsLocalTime()) {
    return args[0];
  }

  if (args[0].IsLocalDateTime()) {
    return TypedValue(utils::LocalTime{args[0].ValueLocalDateTime().local_time()}, ctx.memory);
  }

  if (args[0].IsZonedDateTime()) {
    auto const &zdt{args[0].ValueZonedDateTime()};
    return TypedValue(utils::LocalTime{{.hour = zdt.LocalHour(),
                                        .minute = zdt.LocalMinute(),
                                        .second = zdt.LocalSecond(),
                                        .millisecond = zdt.LocalMillisecond(),
                                        .microsecond = zdt.LocalMicrosecond()}},
                      ctx.memory);
  }

  if (args[0].IsString()) {
    const auto &[local_time_parameters, is_extended] = utils::ParseLocalTimeParameters(args[0].ValueString());
    return TypedValue(utils::LocalTime(local_time_parameters), ctx.memory);
  }

  utils::LocalTimeParameters local_time_parameters;

  using namespace std::literals;
  std::unordered_map parameter_mappings{
      std::pair{"hour"sv, &local_time_parameters.hour},
      std::pair{"minute"sv, &local_time_parameters.minute},
      std::pair{"second"sv, &local_time_parameters.second},
      std::pair{"millisecond"sv, &local_time_parameters.millisecond},
      std::pair{"microsecond"sv, &local_time_parameters.microsecond},
  };

  MapNumericParameters<Integer>(parameter_mappings, args[0].ValueMap());
  return TypedValue(utils::LocalTime(local_time_parameters), ctx.memory);
}

TypedValue LocalDateTime(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Optional<Or<Null, String, Map, struct LocalDateTime, ZonedDateTime>>>("localdatetime", args, nargs);

  if (nargs == 0) {
    return TypedValue(utils::LocalDateTime(ctx.timestamp), ctx.memory);
  }

  if (args[0].IsNull()) {
    return TypedValue(ctx.memory);
  }

  if (args[0].IsLocalDateTime()) {
    return args[0];
  }

  if (args[0].IsZonedDateTime()) {
    auto const &zdt{args[0].ValueZonedDateTime()};
    return TypedValue(
        utils::LocalDateTime{
            {zdt.LocalYear(), static_cast<int64_t>(zdt.LocalMonth()), static_cast<int64_t>(zdt.LocalDay())},
            {zdt.LocalHour(), zdt.LocalMinute(), zdt.LocalSecond(), zdt.LocalMillisecond(), zdt.LocalMicrosecond()}},
        ctx.memory);
  }

  if (args[0].IsString()) {
    const auto &[date_parameters, local_time_parameters] = utils::ParseLocalDateTimeParameters(args[0].ValueString());
    return TypedValue(utils::LocalDateTime(date_parameters, local_time_parameters), ctx.memory);
  }

  utils::DateParameters date_parameters;
  utils::LocalTimeParameters local_time_parameters;
  using namespace std::literals;
  std::unordered_map parameter_mappings{
      std::pair{"year"sv, &date_parameters.year},
      std::pair{"month"sv, &date_parameters.month},
      std::pair{"day"sv, &date_parameters.day},
      std::pair{"hour"sv, &local_time_parameters.hour},
      std::pair{"minute"sv, &local_time_parameters.minute},
      std::pair{"second"sv, &local_time_parameters.second},
      std::pair{"millisecond"sv, &local_time_parameters.millisecond},
      std::pair{"microsecond"sv, &local_time_parameters.microsecond},
  };

  MapNumericParameters<Integer>(parameter_mappings, args[0].ValueMap());
  return TypedValue(utils::LocalDateTime(date_parameters, local_time_parameters), ctx.memory);
}

TypedValue Duration(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Null, String, Map>>("duration", args, nargs);

  if (args[0].IsNull()) {
    return TypedValue(ctx.memory);
  }

  if (args[0].IsString()) {
    return TypedValue(utils::Duration(utils::ParseDurationParameters(args[0].ValueString())), ctx.memory);
  }

  utils::DurationParameters duration_parameters;
  using namespace std::literals;
  std::unordered_map parameter_mappings{std::pair{"day"sv, &duration_parameters.day},
                                        std::pair{"hour"sv, &duration_parameters.hour},
                                        std::pair{"minute"sv, &duration_parameters.minute},
                                        std::pair{"second"sv, &duration_parameters.second},
                                        std::pair{"millisecond"sv, &duration_parameters.millisecond},
                                        std::pair{"microsecond"sv, &duration_parameters.microsecond}};
  MapNumericParameters<Number>(parameter_mappings, args[0].ValueMap());
  return TypedValue(utils::Duration(duration_parameters), ctx.memory);
}

utils::Timezone GetTimezone(const memgraph::query::TypedValue::TMap &input_parameters, const FunctionContext &ctx) {
  const utils::pmr::string timezone("timezone", ctx.memory);
  if (!input_parameters.contains(timezone)) {
    return utils::DefaultTimezone();
  }
  const auto &value = input_parameters.at(timezone);
  if (value.IsString()) {
    return utils::ParseTimezoneFromUserString(value.ValueString());
  }
  if (value.IsInt()) {
    return utils::Timezone(std::chrono::minutes{value.ValueInt()});
  }
  throw QueryRuntimeException("Invalid value for key 'timezone'. Expected an integer or a string");
}

// Refers to ZonedDateTime; called DateTime for compatibility with Cypher
TypedValue DateTime(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Optional<Or<Null, String, Map, ZonedDateTime>>>("datetime", args, nargs);

  if (nargs == 0) {
    return TypedValue(utils::ZonedDateTime(utils::AsSysTime(ctx.timestamp), utils::DefaultTimezone()), ctx.memory);
  }

  if (args[0].IsNull()) {
    return TypedValue(ctx.memory);
  }

  if (args[0].IsZonedDateTime()) {
    return args[0];
  }

  if (args[0].IsString()) {
    const auto &zoned_date_time_parameters = utils::ParseZonedDateTimeParameters(args[0].ValueString());
    return TypedValue(utils::ZonedDateTime(zoned_date_time_parameters), ctx.memory);
  }

  utils::DateParameters date_parameters{};
  utils::LocalTimeParameters time_parameters{};
  using namespace std::literals;
  std::unordered_map date_parameter_mappings{
      std::pair{"year"sv, &date_parameters.year},
      std::pair{"month"sv, &date_parameters.month},
      std::pair{"day"sv, &date_parameters.day},
      std::pair{"hour"sv, &time_parameters.hour},
      std::pair{"minute"sv, &time_parameters.minute},
      std::pair{"second"sv, &time_parameters.second},
      std::pair{"millisecond"sv, &time_parameters.millisecond},
      std::pair{"microsecond"sv, &time_parameters.microsecond},
  };

  auto fields = args[0].ValueMap();
  const auto timezone = GetTimezone(fields, ctx);
  const utils::pmr::string timezone_key("timezone", ctx.memory);
  fields.erase(timezone_key);

  bool const has_mapped_numeric_fields = MapNumericParameters<Integer>(date_parameter_mappings, fields);
  if (!has_mapped_numeric_fields) {
    return TypedValue(utils::ZonedDateTime(utils::AsSysTime(ctx.timestamp), timezone), ctx.memory);
  }
  auto zoned_date_time_parameters = utils::ZonedDateTimeParameters{date_parameters, time_parameters, timezone};
  return TypedValue(utils::ZonedDateTime(zoned_date_time_parameters), ctx.memory);
}

TypedValue ToEnum(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<String, Optional<String>>("toEnum", args, nargs);

  auto const &s1 = args[0].ValueString();
  if (nargs == 1) {
    auto enum_val = ctx.db_accessor->GetEnumValue(s1);
    if (!enum_val) throw QueryRuntimeException("Invalid enum '{}'", s1);
    return TypedValue(*enum_val, ctx.memory);
  }
  auto const &s2 = args[1].ValueString();
  auto enum_val = ctx.db_accessor->GetEnumValue(s1, s2);
  if (!enum_val) throw QueryRuntimeException("Invalid enum '{}::{}'", s1, s2);
  return TypedValue(*enum_val, ctx.memory);
}

TypedValue Point(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Map>("point", args, nargs);

  auto const &input = args[0].ValueMap();

  for (auto const &[k, v] : input) {
    if (v.IsNull()) {
      return TypedValue(ctx.memory);
    }
  }

  auto numeric_as_double = [](TypedValue const &value, std::string_view arg_name) -> double {
    if (value.IsDouble()) {
      return value.ValueDouble();
    }
    if (value.IsInt()) {
      return static_cast<double>(value.ValueInt());
    }
    throw QueryRuntimeException("Argument {} is not numeric.", arg_name);
  };

  auto [x, from_longitude] = std::invoke([&]() -> std::pair<double, bool> {
    auto it_x = input.find("x");
    if (it_x != input.end()) {
      return {numeric_as_double(it_x->second, "longitude/x"), false};
    }
    auto it_longitude = input.find("longitude");
    if (it_longitude != input.end()) {
      return {numeric_as_double(it_longitude->second, "longitude/x"), true};
    }
    throw QueryRuntimeException("Argument longitude/x is missing.");
  });

  auto [y, from_latitude] = std::invoke([&]() -> std::pair<double, bool> {
    auto it_y = input.find("y");
    if (it_y != input.end()) {
      return {numeric_as_double(it_y->second, "latitude/y"), false};
    }
    auto it_latitude = input.find("latitude");
    if (it_latitude != input.end()) {
      return {numeric_as_double(it_latitude->second, "latitude/y"), true};
    }
    throw QueryRuntimeException("Argument latitude/y is missing.");
  });

  using z_type = std::optional<std::pair<double, bool>>;
  auto z_opt = std::invoke([&]() -> z_type {
    auto it_z = input.find("z");
    if (it_z != input.end()) {
      return z_type{std::in_place, numeric_as_double(it_z->second, "height/z"), false};
    }
    auto it_height = input.find("height");
    if (it_height != input.end()) {
      return z_type{std::in_place, numeric_as_double(it_height->second, "height/z"), true};
    }
    return std::nullopt;
  });

  if (from_longitude != from_latitude) {
    throw QueryRuntimeException("Use either x, y, z or longitude, latitude, height.");
  }

  auto crs = std::invoke([&]() -> std::optional<std::string_view> {
    auto value = input.find("crs");
    if (value == input.end() || !value->second.IsString()) {
      return std::nullopt;
    }
    return value->second.ValueString();
  });

  auto srid = std::invoke([&]() -> std::optional<int> {
    auto value = input.find("srid");
    if (value == input.end() || !value->second.IsInt()) {
      return std::nullopt;
    }
    return value->second.ValueInt();
  });

  if (crs.has_value() && srid.has_value()) {
    throw QueryRuntimeException("Cannot specify both CRS and SRID.");
  }

  std::optional<storage::CoordinateReferenceSystem> mg_crs;
  if (crs) {
    mg_crs = storage::StringToCrs(*crs);
    if (!mg_crs) {
      throw QueryRuntimeException("Invalid CRS.");
    }
  } else if (srid) {
    mg_crs = storage::SridToCrs(static_cast<storage::Srid>(*srid));
    if (!mg_crs) {
      throw QueryRuntimeException("Invalid SRID.");
    }
  }

  auto inferred_as_wgs = (from_longitude || from_latitude);
  if (mg_crs && storage::IsCartesian(*mg_crs) && inferred_as_wgs) {
    throw QueryRuntimeException("Cartesian points must be constructed with x, y, z not longitude, latitude, height");
  }

  using enum storage::CoordinateReferenceSystem;
  if (!mg_crs) {
    if (!z_opt) {
      mg_crs = inferred_as_wgs ? WGS84_2d : Cartesian_2d;
    } else {
      mg_crs = inferred_as_wgs ? WGS84_3d : Cartesian_3d;
    }
  }

  auto check_point_ranges = [](auto const &x, auto const &y) {
    return (x >= -180.0 && x <= 180.0 && y >= -90.0 && y <= 90.0);
  };

  if (storage::IsWGS(*mg_crs) && !check_point_ranges(x, y)) {
    throw QueryRuntimeException(
        "Longitude/x [-180, 180] and latitude/y [-90, 90] must be in the given range for WGS point types.");
  }

  if (!z_opt) {
    if (!storage::valid2d(*mg_crs)) {
      throw QueryRuntimeException("Concluded point type is 2D but CRS/SRID says it is 3D.");
    }
    return TypedValue(storage::Point2d{*mg_crs, x, y}, ctx.memory);
  }

  if (!storage::valid3d(*mg_crs)) {
    throw QueryRuntimeException("Concluded point type is 3D but CRS/SRID says it is 2D.");
  }
  return TypedValue(storage::Point3d{*mg_crs, x, y, z_opt->first}, ctx.memory);
}

TypedValue Distance(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Point2d, Point3d, Null>, Or<Point2d, Point3d, Null>>("distance", args, nargs);

  if (args[0].IsNull() || args[1].IsNull()) {
    return TypedValue(ctx.memory);
  }

  auto type1 = args[0].type();
  auto type2 = args[1].type();

  if (type1 != type2) {
    return TypedValue(ctx.memory);
  }

  auto distance_func = [&]<typename T>(T const &point1, T const &point2) {
    if (point1.crs() != point2.crs()) {
      return TypedValue(ctx.memory);
    }
    return TypedValue{storage::Distance(point1, point2), ctx.memory};
  };

  return (type1 == TypedValue::Type::Point2d)
             ? std::invoke(distance_func, args[0].ValuePoint2d(), args[1].ValuePoint2d())
             : std::invoke(distance_func, args[0].ValuePoint3d(), args[1].ValuePoint3d());
}

TypedValue WithinBBox(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Or<Point2d, Point3d, Null>, Or<Point2d, Point3d, Null>, Or<Point2d, Point3d, Null>>("withinbbox", args, nargs);

  if (args[0].IsNull() || args[1].IsNull() || args[2].IsNull()) {
    return TypedValue(ctx.memory);
  }

  auto type1 = args[0].type();
  auto type2 = args[1].type();
  auto type3 = args[2].type();

  if (type1 != type2 || type1 != type3) {
    return TypedValue(ctx.memory);
  }

  auto within_bbox_func = [&ctx]<typename T>(T const &point, T const &lower_left, T const &upper_right) {
    if (point.crs() != lower_left.crs() || point.crs() != upper_right.crs()) {
      return TypedValue(ctx.memory);
    }

    return TypedValue(storage::WithinBBox(point, lower_left, upper_right), ctx.memory);
  };

  return (type1 == TypedValue::Type::Point2d)
             ? std::invoke(within_bbox_func, args[0].ValuePoint2d(), args[1].ValuePoint2d(), args[2].ValuePoint2d())
             : std::invoke(within_bbox_func, args[0].ValuePoint3d(), args[1].ValuePoint3d(), args[2].ValuePoint3d());
}

// Returns the current hops limit if set, otherwise null.
TypedValue GetHopsCounter(const TypedValue * /*args*/, int64_t /*nargs*/, const FunctionContext &ctx) {
  return TypedValue(ctx.hops_counter, ctx.memory);
}

TypedValue Username(const TypedValue * /*args*/, int64_t /*nargs*/, const FunctionContext &ctx) {
  FType<void>("username", /*args*/ nullptr, /*nargs*/ 0);
  // In triggers, use triggering_user (invoker), otherwise use user_or_role
  const auto &user = ctx.triggering_user ? ctx.triggering_user : ctx.user_or_role;
  if (!user) {
    return TypedValue(ctx.memory);
  }
  const auto &username = user->username();
  if (!username) {
    return TypedValue(ctx.memory);
  }
  return TypedValue(*username, ctx.memory);
}

TypedValue Roles(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<Optional<String>>("db_name", args, nargs);
  // In triggers, use triggering_user (invoker), otherwise use user_or_role
  const auto &user = ctx.triggering_user ? ctx.triggering_user : ctx.user_or_role;
  if (!user) {
    return TypedValue(TypedValue::TVector(ctx.memory));
  }

  std::optional<std::string> db_name;
  if (nargs > 0) {
    db_name.emplace(args[0].ValueString());
  }

  // nullopt = show all roles
  auto const rolenames = user->GetRolenames(db_name);
  TypedValue::TVector roles_list(ctx.memory);
  roles_list.reserve(rolenames.size());
  for (auto const &rolename : rolenames) {
    roles_list.emplace_back(TypedValue::TString(rolename, ctx.memory));  // string to pmr string
  }
  return TypedValue(std::move(roles_list));
}

TypedValue Description(const TypedValue *args, int64_t nargs, const FunctionContext &ctx) {
  FType<String, Or<Null, Bool, Integer, Double, String, List, Map>>("description", args, nargs);
  if (args[1].IsNull()) return TypedValue(ctx.memory);
  auto const desc = ctx.db_accessor->GetPropertyValueDescription(args[0].ValueString(),
                                                                 static_cast<storage::ExternalPropertyValue>(args[1]));
  if (!desc) return TypedValue(ctx.memory);
  return TypedValue(TypedValue::TString(*desc, ctx.memory));
}

auto BuiltinFunctions() -> boost::unordered_flat_map<std::string, func_info> const & {
  static auto const instance = boost::unordered_flat_map<std::string, func_info>{
      // Predicate functions
      {"ISEMPTY", func_info{.func_ = IsEmpty, .is_pure_ = true}},

      // Reads mutable catalog state (server-side descriptions) -> not cacheable.
      {"DESCRIPTION", func_info{.func_ = Description, .is_pure_ = false}},

      // Scalar functions
      {"DEGREE", func_info{.func_ = Degree, .is_pure_ = true}},
      {"INDEGREE", func_info{.func_ = InDegree, .is_pure_ = true}},
      {"OUTDEGREE", func_info{.func_ = OutDegree, .is_pure_ = true}},
      {"ENDNODE", func_info{.func_ = EndNode, .is_pure_ = true}},
      {"HEAD", func_info{.func_ = Head, .is_pure_ = true}},
      {kId, func_info{.func_ = Id, .is_pure_ = true}},
      {kElementId, func_info{.func_ = ElementId, .is_pure_ = true}},
      {"LAST", func_info{.func_ = Last, .is_pure_ = true}},
      {"NULLIF", func_info{.func_ = NullIf, .is_pure_ = true}},
      {"PROPERTIES", func_info{.func_ = Properties, .is_pure_ = true}},
      {"RANDOMUUID", func_info{.func_ = RandomUuid, .is_pure_ = false}},
      {"SIZE", func_info{.func_ = Size, .is_pure_ = true}},
      {"LENGTH", func_info{.func_ = Size, .is_pure_ = true}},
      {"PROPERTYSIZE", func_info{.func_ = PropertySize, .is_pure_ = true}},
      {"STARTNODE", func_info{.func_ = StartNode, .is_pure_ = true}},
      {"TIMESTAMP", func_info{.func_ = Timestamp, .is_pure_ = false}},
      {"TOBOOLEAN", func_info{.func_ = ToBoolean, .is_pure_ = true}},
      {"TOFLOAT", func_info{.func_ = ToFloat, .is_pure_ = true}},
      {"TOINTEGER", func_info{.func_ = ToInteger, .is_pure_ = true}},
      {"TOBOOLEANORNULL", func_info{.func_ = ToBooleanOrNull, .is_pure_ = true}},
      {"TOFLOATORNULL", func_info{.func_ = ToFloatOrNull, .is_pure_ = true}},
      {"TOINTEGERORNULL", func_info{.func_ = ToIntegerOrNull, .is_pure_ = true}},
      {"TOBOOLEANLIST", func_info{.func_ = ToBooleanList, .is_pure_ = true}},
      {"TOFLOATLIST", func_info{.func_ = ToFloatList, .is_pure_ = true}},
      {"TOINTEGERLIST", func_info{.func_ = ToIntegerList, .is_pure_ = true}},
      {"TYPE", func_info{.func_ = Type, .is_pure_ = true}},
      {"VALUETYPE", func_info{.func_ = ValueType, .is_pure_ = true}},

      // List, map functions
      {"KEYS", func_info{.func_ = Keys, .is_pure_ = true}},
      {"LABELS", func_info{.func_ = Labels, .is_pure_ = true}},
      {"NODES", func_info{.func_ = Nodes, .is_pure_ = true}},
      {"RANGE", func_info{.func_ = Range, .is_pure_ = true}},
      {"RELATIONSHIPS", func_info{.func_ = Relationships, .is_pure_ = true}},
      {"TAIL", func_info{.func_ = Tail, .is_pure_ = true}},
      {"TOSET", func_info{.func_ = ToSet, .is_pure_ = true}},
      {"UNIFORMSAMPLE", func_info{.func_ = UniformSample, .is_pure_ = false}},
      {"VALUES", func_info{.func_ = Values, .is_pure_ = true}},

      // Mathematical functions - numeric
      {"ABS", func_info{.func_ = Abs, .is_pure_ = true}},
      {"CEIL", func_info{.func_ = Ceil, .is_pure_ = true}},
      {"FLOOR", func_info{.func_ = Floor, .is_pure_ = true}},
      {"RAND", func_info{.func_ = Rand, .is_pure_ = false}},
      {"ROUND", func_info{.func_ = Round, .is_pure_ = true}},
      {"SIGN", func_info{.func_ = Sign, .is_pure_ = true}},

      // Mathematical functions - logarithmic
      {"E", func_info{.func_ = E, .is_pure_ = true}},
      {"EXP", func_info{.func_ = Exp, .is_pure_ = true}},
      {"LOG", func_info{.func_ = Log, .is_pure_ = true}},
      {"LOG10", func_info{.func_ = Log10, .is_pure_ = true}},
      {"SQRT", func_info{.func_ = Sqrt, .is_pure_ = true}},

      // Mathematical functions - trigonometric
      {"ACOS", func_info{.func_ = Acos, .is_pure_ = true}},
      {"ASIN", func_info{.func_ = Asin, .is_pure_ = true}},
      {"ATAN", func_info{.func_ = Atan, .is_pure_ = true}},
      {"ATAN2", func_info{.func_ = Atan2, .is_pure_ = true}},
      {"COS", func_info{.func_ = Cos, .is_pure_ = true}},
      {"PI", func_info{.func_ = Pi, .is_pure_ = true}},
      {"SIN", func_info{.func_ = Sin, .is_pure_ = true}},
      {"TAN", func_info{.func_ = Tan, .is_pure_ = true}},

      // String functions
      {kContains, func_info{.func_ = Contains, .is_pure_ = true}},
      {kEndsWith, func_info{.func_ = EndsWith, .is_pure_ = true}},
      {"LEFT", func_info{.func_ = Left, .is_pure_ = true}},
      {"LTRIM", func_info{.func_ = LTrim, .is_pure_ = true}},
      {"REPLACE", func_info{.func_ = Replace, .is_pure_ = true}},
      {"REVERSE", func_info{.func_ = Reverse, .is_pure_ = true}},
      {"RIGHT", func_info{.func_ = Right, .is_pure_ = true}},
      {"RTRIM", func_info{.func_ = RTrim, .is_pure_ = true}},
      {"SPLIT", func_info{.func_ = Split, .is_pure_ = true}},
      {kStartsWith, func_info{.func_ = StartsWith, .is_pure_ = true}},
      {"SUBSTRING", func_info{.func_ = Substring, .is_pure_ = true}},
      {"TOLOWER", func_info{.func_ = ToLower, .is_pure_ = true}},
      {"TOSTRING", func_info{.func_ = ToString, .is_pure_ = true}},
      {"TOSTRINGORNULL", func_info{.func_ = ToStringOrNull, .is_pure_ = true}},
      {"TOSTRINGLIST", func_info{.func_ = ToStringList, .is_pure_ = true}},
      {"TOUPPER", func_info{.func_ = ToUpper, .is_pure_ = true}},
      {"TRIM", func_info{.func_ = Trim, .is_pure_ = true}},

      // Memgraph specific functions
      {"ASSERT", func_info{.func_ = Assert, .is_pure_ = false}},
      {"COUNTER", func_info{.func_ = Counter, .is_pure_ = false}},
      {"TOBYTESTRING", func_info{.func_ = ToByteString, .is_pure_ = true}},
      {"FROMBYTESTRING", func_info{.func_ = FromByteString, .is_pure_ = true}},
      {"DATE", func_info{.func_ = Date, .is_pure_ = false}},
      {"LOCALTIME", func_info{.func_ = LocalTime, .is_pure_ = false}},
      {"LOCALDATETIME", func_info{.func_ = LocalDateTime, .is_pure_ = false}},
      {"DATETIME", func_info{.func_ = DateTime, .is_pure_ = false}},
      {"DURATION", func_info{.func_ = Duration, .is_pure_ = true}},

      // Functions for enum types
      {"TOENUM", func_info{.func_ = ToEnum, .is_pure_ = true}},

      // Functions for point types
      {"POINT", func_info{.func_ = Point, .is_pure_ = true}},
      {"POINT.DISTANCE", func_info{.func_ = Distance, .is_pure_ = true}},
      {"POINT.WITHINBBOX", func_info{.func_ = WithinBBox, .is_pure_ = true}},

      // Functions for internal objects
      {"GETHOPSCOUNTER", func_info{.func_ = GetHopsCounter, .is_pure_ = false}},

      // User and role functions
      {"USERNAME", func_info{.func_ = Username, .is_pure_ = false}},
      {"ROLES", func_info{.func_ = Roles, .is_pure_ = false}},
  };
  return instance;
}

auto UserFunction(const mgp_func &func, const std::string &fully_qualified_name) -> func_impl {
  return [func, fully_qualified_name](const TypedValue *args, int64_t nargs, const FunctionContext &ctx) -> TypedValue {
    procedure::ValidateArguments(std::span(args, args + nargs), func, fully_qualified_name);

    auto graph = mgp_graph::NonWritableGraph(*ctx.db_accessor, ctx.view);
    auto function_argument_list = mgp_list(ctx.memory);
    procedure::ConstructArguments(std::span(args, args + nargs), func, function_argument_list, graph);

    auto functx = mgp_func_context{ctx.db_accessor, ctx.view};
    auto maybe_res = mgp_func_result{};
    auto memory = mgp_memory{ctx.memory};
    {
      const utils::MemoryTracker::RefusalHandledScope refusal_handled;
      func.cb(&function_argument_list, &functx, &maybe_res, &memory);
    }
    if (maybe_res.error_msg) [[unlikely]] {
      throw QueryRuntimeException(*maybe_res.error_msg);
    }

    if (!maybe_res.value) [[unlikely]] {
      throw QueryRuntimeException(
          "Function '{}' didn't set the result nor the error message. Please either set the result by using "
          "mgp_func_result_set_value or the error by using mgp_func_result_set_error_msg.",
          fully_qualified_name);
    }

    return {*std::move(maybe_res.value), ctx.memory};
  };
}

std::optional<user_func> TryResolveUserFunction(const std::string &name) {
  auto maybe_found = procedure::FindFunction(procedure::gModuleRegistry, name);
  if (!maybe_found) {
    return std::nullopt;
  }
  auto module_ptr = std::move(maybe_found->first);
  const auto *func = maybe_found->second;
  return user_func{UserFunction(*func, name), std::move(module_ptr)};
}

}  // namespace

// There are some builtin functions that look like modules but are not. To ensure user defined functions don't conflict
// we maintain a list of reserved modules names.
auto ReservedBuiltInModuleNames() -> ::memgraph::utils::CaseInsensitiveSet const & {
  static auto const instance = memgraph::utils::CaseInsensitiveSet{"POINT"};
  return instance;
}

auto NameToFunction(const std::string &function_name) -> std::variant<std::monostate, func_impl, user_func> {
  // First lookup for built-in functions
  auto upper_case = utils::ToUpperCase(function_name);
  auto buildin_it = BuiltinFunctions().find(upper_case);
  if (buildin_it != BuiltinFunctions().cend()) {
    return buildin_it->second.func_;
  }

  // Next lookup for user-defined function from a module
  if (auto user_function = TryResolveUserFunction(function_name)) {
    return std::move(*user_function);
  }

  // Does not exist
  return std::monostate{};
}

auto ResolveUserFunction(const std::string &name) -> user_func {
  auto user_function = TryResolveUserFunction(name);
  if (!user_function) {
    throw QueryRuntimeException("Function '{}' doesn't exist.", name);
  }
  return std::move(*user_function);
}

auto ResolveUserFunctions(const std::vector<std::string> &names) -> std::shared_ptr<ResolvedUserFunctions> {
  if (names.empty()) {
    return nullptr;
  }
  auto resolved = std::make_shared<ResolvedUserFunctions>();
  resolved->functions.reserve(names.size());
  for (const auto &name : names) {
    resolved->functions.push_back(ResolveUserFunction(name));
  }
  return resolved;
}

bool IsFunctionPure(std::string_view function_name) {
  // Lookup in builtin functions
  auto upper_case = utils::ToUpperCase(function_name);
  auto buildin_it = BuiltinFunctions().find(upper_case);

  if (buildin_it != BuiltinFunctions().cend()) {
    // Found a builtin function, return its purity status
    return buildin_it->second.is_pure_;
  }

  // Not a builtin function (could be user-defined or non-existent)
  // Currently, all non-builtin functions are considered not pure.
  // This may change in the future when we have a mechanism to mark
  // user-provided functions as pure.
  return false;
}

}  // namespace memgraph::query
