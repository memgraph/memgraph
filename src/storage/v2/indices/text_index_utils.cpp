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

#include <spdlog/spdlog.h>
#include <filesystem>
#include <range/v3/all.hpp>

#include <mgcxx_text_search.hpp>
#include <nlohmann/json.hpp>
#include "storage/v2/indices/ordered_property_paths.hpp"
#include "storage/v2/indices/property_path.hpp"
#include "storage/v2/indices/text_index_utils.hpp"
#include "storage/v2/name_id_mapper.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/vertex.hpp"
#include "utils/string.hpp"

namespace r = ranges;
namespace rv = r::views;

namespace memgraph::storage {

std::string ToLowerCasePreservingBooleanOperators(std::string_view input) {
  if (input.empty()) return {};

  std::string result;
  result.reserve(input.length());

  const auto *it = input.cbegin();
  while (it != input.cend()) {
    if (std::isspace(*it)) {
      result += *it++;
      continue;
    }

    const auto *word_start = it;
    it = r::find_if(word_start, input.cend(), [](char c) { return std::isspace(c); });

    // Extract the word
    auto word = input.substr(word_start - input.cbegin(), it - word_start);
    auto uppercase_word = utils::ToUpperCase(word);

    // Check if it's a boolean operator (case-insensitive)
    if (uppercase_word == kBooleanAnd || uppercase_word == kBooleanOr || uppercase_word == kBooleanNot) {
      // Preserve the boolean operator in uppercase
      result += uppercase_word;
    } else {
      result += utils::ToLowerCase(word);
    }
  }

  return result;
}

std::string MakeIndexPath(const std::string &base_path, std::string_view index_name) {
  return (std::filesystem::path(base_path) / index_name).string();
}

void DropTantivyIndex(mgcxx::text_search::Context &context, std::string_view index_kind) {
  try {
    mgcxx::text_search::drop_index(std::move(context));
  } catch (...) {
    spdlog::error("Failed to drop {} during deferred cleanup", index_kind);
  }
}

namespace {
// Property types that are indexed in Tantivy are Bool, Int, Double, and String. A value of any
// other type, Null among them, contributes nothing to a document.
void SerializeOne(nlohmann::json &into, NameIdMapper *name_id_mapper, PropertyId prop_id,
                  PropertyValue const &prop_value) {
  switch (prop_value.type()) {
    case PropertyValue::Type::Bool:
      into[name_id_mapper->IdToName(prop_id.AsUint())] = prop_value.ValueBool();
      break;
    case PropertyValue::Type::Int:
      into[name_id_mapper->IdToName(prop_id.AsUint())] = prop_value.ValueInt();
      break;
    case PropertyValue::Type::Double:
      into[name_id_mapper->IdToName(prop_id.AsUint())] = prop_value.ValueDouble();
      break;
    case PropertyValue::Type::String:
      into[name_id_mapper->IdToName(prop_id.AsUint())] = prop_value.ValueString();
      break;
    case PropertyValue::Type::Null:
    case PropertyValue::Type::List:
    case PropertyValue::Type::Map:
    case PropertyValue::Type::TemporalData:
    case PropertyValue::Type::ZonedTemporalData:
    default:
      break;
  }
}

void StringifyOne(std::vector<std::string> &into, PropertyValue const &prop_value) {
  switch (prop_value.type()) {
    case PropertyValue::Type::Bool:
      into.emplace_back(prop_value.ValueBool() ? "true" : "false");
      break;
    case PropertyValue::Type::Int:
      into.push_back(std::to_string(prop_value.ValueInt()));
      break;
    case PropertyValue::Type::Double:
      into.push_back(std::to_string(prop_value.ValueDouble()));
      break;
    case PropertyValue::Type::String:
      into.push_back(prop_value.ValueString());
      break;
    case PropertyValue::Type::Null:
    case PropertyValue::Type::List:
    case PropertyValue::Type::Map:
    case PropertyValue::Type::TemporalData:
    case PropertyValue::Type::ZonedTemporalData:
    default:
      break;
  }
}

nlohmann::json SerializeProperties(const std::map<PropertyId, PropertyValue> &properties,
                                   NameIdMapper *name_id_mapper) {
  nlohmann::json serialized_properties = nlohmann::json::value_t::object;
  for (const auto &[prop_id, prop_value] : properties) {
    SerializeOne(serialized_properties, name_id_mapper, prop_id, prop_value);
  }
  return serialized_properties;
}

nlohmann::json SerializeProperties(std::span<PropertyPath const> paths, std::span<PropertyValue const> values,
                                   NameIdMapper *name_id_mapper) {
  nlohmann::json serialized_properties = nlohmann::json::value_t::object;
  for (auto const &[path, prop_value] : rv::zip(paths, values)) {
    SerializeOne(serialized_properties, name_id_mapper, path.back(), prop_value);
  }
  return serialized_properties;
}

std::string StringifyProperties(const std::map<PropertyId, PropertyValue> &properties) {
  std::vector<std::string> indexable_properties_as_string;
  for (const auto &[_, prop_value] : properties) StringifyOne(indexable_properties_as_string, prop_value);
  return utils::Join(indexable_properties_as_string, " ");
}

std::string StringifyProperties(std::span<PropertyValue const> values) {
  std::vector<std::string> indexable_properties_as_string;
  indexable_properties_as_string.reserve(values.size());
  for (auto const &prop_value : values) StringifyOne(indexable_properties_as_string, prop_value);
  return utils::Join(indexable_properties_as_string, " ");
}

}  // namespace

TextIndexFields TextFieldsOf(const std::map<PropertyId, PropertyValue> &properties, NameIdMapper *name_id_mapper) {
  return {.properties = SerializeProperties(properties, name_id_mapper),
          .all_property_values = StringifyProperties(properties)};
}

TextIndexFields TextFieldsOf(std::span<PropertyPath const> paths, std::span<PropertyValue const> values,
                             NameIdMapper *name_id_mapper) {
  return {.properties = SerializeProperties(paths, values, name_id_mapper),
          .all_property_values = StringifyProperties(values)};
}

void TrackTextIndexChange(TextIndexChangeCollector &collector, std::span<TextIndexData *> indices, const Vertex *vertex,
                          TextIndexOp op) {
  if (!vertex) return;
  for (auto *idx : indices) {
    auto &entry = collector[idx];
    if (op == TextIndexOp::ADD) {
      entry.to_remove.erase(vertex);
      entry.to_add.insert(vertex);
    } else if (op == TextIndexOp::UPDATE) {
      // On update we have to firstly remove the vertex from index and then add it back
      entry.to_remove.insert(vertex);
      entry.to_add.insert(vertex);
    } else {  // REMOVE
      entry.to_add.erase(vertex);
      entry.to_remove.insert(vertex);
    }
  }
}

void TrackTextEdgeIndexChange(TextEdgeIndexChangeCollector &collector, std::span<TextEdgeIndexData *> indices,
                              const Edge *edge, const Vertex *from_vertex, const Vertex *to_vertex, TextIndexOp op) {
  if (!edge || !from_vertex || !to_vertex) return;
  const EdgeWithVertices edge_with_vertices(edge, from_vertex, to_vertex);
  for (auto *idx : indices) {
    auto &entry = collector[idx];
    if (op == TextIndexOp::ADD) {
      entry.to_remove.erase(edge);
      entry.to_add.insert(edge_with_vertices);
    } else if (op == TextIndexOp::UPDATE) {
      // On update we have to firstly remove the edge from index and then add it back
      entry.to_remove.insert(edge);
      entry.to_add.insert(edge_with_vertices);
    } else {  // REMOVE
      entry.to_add.erase(edge_with_vertices);
      entry.to_remove.insert(edge);
    }
  }
}

bool IndexPropertiesMatch(std::span<const PropertyId> index_properties,
                          std::span<const PropertyId> properties_to_check) {
  if (index_properties.empty()) {
    return true;
  }
  return r::any_of(properties_to_check, [&](auto property_id) { return r::contains(index_properties, property_id); });
}

struct TextSearchSession::Impl {
  boost::unordered_flat_map<TextIndexKey, rust::Box<mgcxx::text_search::SearcherContext>, absl::Hash<TextIndexKey>>
      searchers;
};

TextSearchSession::TextSearchSession() : impl_(std::make_unique<Impl>()) {}

TextSearchSession::~TextSearchSession() = default;
TextSearchSession::TextSearchSession(TextSearchSession &&) noexcept = default;
TextSearchSession &TextSearchSession::operator=(TextSearchSession &&) noexcept = default;

mgcxx::text_search::SearcherContext *TextSearchSession::GetOrAcquire(TextIndexKey index_key,
                                                                     mgcxx::text_search::Context &ctx) {
  auto it = impl_->searchers.find(index_key);
  if (it != impl_->searchers.end()) return &*it->second;
  auto [inserted, _] = impl_->searchers.emplace(index_key, mgcxx::text_search::acquire_searcher(ctx));
  return &*inserted->second;
}

}  // namespace memgraph::storage
