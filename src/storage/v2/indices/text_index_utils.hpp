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
#include <map>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include <boost/unordered/unordered_flat_map.hpp>
#include <boost/unordered/unordered_flat_set.hpp>
#include <nlohmann/json.hpp>
#include "absl/hash/hash.h"
#include "storage/v2/id_types.hpp"
#include "storage/v2/property_store.hpp"
#include "storage/v2/property_value.hpp"
#include "text_search_config.hpp"

namespace mgcxx::text_search {
struct Context;
struct SearcherContext;
}  // namespace mgcxx::text_search

namespace memgraph::storage {

class NameIdMapper;
struct Vertex;
struct Edge;
struct TextIndexData;
struct TextEdgeIndexData;

using TextIndexKey = std::variant<const TextIndexData *, const TextEdgeIndexData *>;

// Caches pinned tantivy searchers per index for snapshot-consistent reads within a transaction
class TextSearchSession {
  struct Impl;
  std::unique_ptr<Impl> impl_;

 public:
  TextSearchSession();
  ~TextSearchSession();
  TextSearchSession(TextSearchSession &&) noexcept;
  TextSearchSession &operator=(TextSearchSession &&) noexcept;

  mgcxx::text_search::SearcherContext *GetOrAcquire(TextIndexKey index_key, mgcxx::text_search::Context &ctx);
};

inline constexpr std::string_view kTextIndicesDirectory = "text_indices";
inline constexpr bool kDoSkipCommit = true;

// Tantivy schema field names; must stay in sync across index creation, document construction and search.
inline constexpr const char *kDataField = "data";  // per-property JSON values
inline constexpr const char *kAllField = "all";    // space-joined values for full-text search
inline constexpr const char *kGidField = "gid";    // node gid
inline constexpr const char *kEdgeGidField = "edge_gid";
inline constexpr const char *kFromVertexGidField = "from_vertex_gid";
inline constexpr const char *kToVertexGidField = "to_vertex_gid";

// Boolean operators that should be preserved in uppercase for Tantivy
inline constexpr std::string_view kBooleanAnd = "AND";
inline constexpr std::string_view kBooleanOr = "OR";
inline constexpr std::string_view kBooleanNot = "NOT";

// Convert text to lowercase while preserving boolean operators
std::string ToLowerCasePreservingBooleanOperators(std::string_view input);

// Make index path from base directory and index name
std::string MakeIndexPath(const std::string &base_path, std::string_view index_name);

/// Unlinks the on-disk tantivy index `context` owns. For use from a destructor, so a failure is
/// logged rather than reported: `index_kind` names the index in that log line.
void DropTantivyIndex(mgcxx::text_search::Context &context, std::string_view index_kind);

/// The two forms a text index holds a record's properties in: the properties, and all their values
/// run together as the one string a search matches against.
///
/// One call gives both because both must come from one read: from two they could disagree, and the
/// document would answer for a record that never held what it says.
struct TextIndexFields {
  nlohmann::json properties;
  std::string all_property_values;
};

/// For an index that names no properties, and so holds every property the record carries.
TextIndexFields TextFieldsOf(const std::map<PropertyId, PropertyValue> &properties, NameIdMapper *name_id_mapper);

/// For an index that names the properties it holds. `values` holds one entry per path, in `paths`
/// order, as reading a set of them in one pass gives them.
TextIndexFields TextFieldsOf(std::span<PropertyPath const> paths, std::span<PropertyValue const> values,
                             NameIdMapper *name_id_mapper);

// Check if index properties match the given properties
bool IndexPropertiesMatch(std::span<const PropertyId> index_properties,
                          std::span<const PropertyId> properties_to_check);

// Text index change tracking
enum class TextIndexOp { ADD, UPDATE, REMOVE };

using TextSearchConfig = mgp::TextSearchConfig;

struct TextIndexSpec {
  bool operator==(const TextIndexSpec &other) const = default;

  std::string index_name;
  LabelId label;
  /// Naming none means indexing every property the entity carries.
  std::vector<PropertyId> properties;
};

struct TextEdgeIndexSpec {
  bool operator==(const TextEdgeIndexSpec &other) const = default;

  std::string index_name;
  EdgeTypeId edge_type;
  /// Naming none means indexing every property the entity carries.
  std::vector<PropertyId> properties;
};

struct TextIndexPending {
  boost::unordered_flat_set<const Vertex *, absl::Hash<const Vertex *>> to_add;
  boost::unordered_flat_set<const Vertex *, absl::Hash<const Vertex *>> to_remove;
};

struct EdgeWithVertices {
  const Edge *edge;
  const Vertex *from_vertex;
  const Vertex *to_vertex;

  EdgeWithVertices(const Edge *e, const Vertex *from, const Vertex *to) : edge(e), from_vertex(from), to_vertex(to) {}

  friend bool operator==(const EdgeWithVertices &a, const EdgeWithVertices &b) { return a.edge == b.edge; }

  template <typename H>
  friend H AbslHashValue(H h, const EdgeWithVertices &edge_with_vertices) {
    return H::combine(std::move(h), edge_with_vertices.edge);
  }
};

struct TextEdgeIndexPending {
  boost::unordered_flat_set<EdgeWithVertices, absl::Hash<EdgeWithVertices>> to_add;
  boost::unordered_flat_set<const Edge *, absl::Hash<const Edge *>> to_remove;
};

// Text index change collector for transaction-level batching
using TextIndexChangeCollector =
    boost::unordered_flat_map<TextIndexData *, TextIndexPending, absl::Hash<TextIndexData *>>;
using TextEdgeIndexChangeCollector =
    boost::unordered_flat_map<TextEdgeIndexData *, TextEdgeIndexPending, absl::Hash<TextEdgeIndexData *>>;

void TrackTextIndexChange(TextIndexChangeCollector &collector, std::span<TextIndexData *> indices, const Vertex *vertex,
                          TextIndexOp op);
void TrackTextEdgeIndexChange(TextEdgeIndexChangeCollector &collector, std::span<TextEdgeIndexData *> indices,
                              const Edge *edge, const Vertex *from_vertex, const Vertex *to_vertex, TextIndexOp op);

}  // namespace memgraph::storage
