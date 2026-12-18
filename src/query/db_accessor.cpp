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

#include "query/db_accessor.hpp"
#include <cppitertools/filter.hpp>
#include <cppitertools/imap.hpp>
#include <memory>
#include <variant>
#include "query/graph.hpp"
#include "query/virtual_graph.hpp"
#include "storage/v2/exceptions.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/indices/point_index.hpp"
#include "storage/v2/indices/text_index.hpp"
#include "storage/v2/indices/text_index_utils.hpp"
#include "storage/v2/indices/vector_edge_index.hpp"
#include "storage/v2/indices/vector_index.hpp"
#include "storage/v2/storage_mode.hpp"
#include "versioning/refusals.hpp"
#ifdef MG_ENTERPRISE
#include "versioning/branch_engine.hpp"
#include "versioning/branch_index_scan.hpp"
#endif

namespace memgraph::query {

#ifdef MG_ENTERPRISE
std::string DbAccessor::BranchDatabaseName() const { return branch_ctx_->main().name(); }

DbAccessor::NameView DbAccessor::BranchDatabaseNameView() const { return branch_ctx_->main().name_view(); }
#endif

SubgraphDbAccessor::SubgraphDbAccessor(query::DbAccessor db_accessor, Graph *graph)
    : db_accessor_(db_accessor), graph_(graph) {}

void SubgraphDbAccessor::TrackCurrentThreadAllocations() { return db_accessor_.TrackCurrentThreadAllocations(); }

void SubgraphDbAccessor::UntrackCurrentThreadAllocations() { return db_accessor_.UntrackCurrentThreadAllocations(); }

storage::PropertyId SubgraphDbAccessor::NameToProperty(const std::string_view name) {
  return db_accessor_.NameToProperty(name);
}

storage::LabelId SubgraphDbAccessor::NameToLabel(const std::string_view name) { return db_accessor_.NameToLabel(name); }

storage::EdgeTypeId SubgraphDbAccessor::NameToEdgeType(const std::string_view name) {
  return db_accessor_.NameToEdgeType(name);
}

const std::string &SubgraphDbAccessor::PropertyToName(storage::PropertyId prop) const {
  return db_accessor_.PropertyToName(prop);
}

const std::string &SubgraphDbAccessor::LabelToName(storage::LabelId label) const {
  return db_accessor_.LabelToName(label);
}

const std::string &SubgraphDbAccessor::EdgeTypeToName(storage::EdgeTypeId type) const {
  return db_accessor_.EdgeTypeToName(type);
}

storage::Result<std::optional<EdgeAccessor>> SubgraphDbAccessor::RemoveEdge(EdgeAccessor *edge) {
  if (!this->graph_->ContainsEdge(*edge)) {
    throw std::logic_error{"Projected graph must contain edge!"};
  }
  auto result = db_accessor_.RemoveEdge(edge);
  if (!result || !*result) {
    return result;
  }
  return this->graph_->RemoveEdge(*edge);
}

storage::Result<EdgeAccessor> SubgraphDbAccessor::InsertEdge(SubgraphVertexAccessor *from, SubgraphVertexAccessor *to,
                                                             const storage::EdgeTypeId &edge_type) {
  VertexAccessor *from_impl = &from->impl_;
  VertexAccessor *to_impl = &to->impl_;
  if (!this->graph_->ContainsVertex(*from_impl) || !this->graph_->ContainsVertex(*to_impl)) {
    throw std::logic_error{"Projected graph must contain both vertices to insert edge!"};
  }
  auto result = db_accessor_.InsertEdge(from_impl, to_impl, edge_type);
  if (!result) {
    return result;
  }
  this->graph_->InsertEdge(*result);
  return result;
}

storage::Result<std::optional<std::pair<VertexAccessor, std::vector<EdgeAccessor>>>>
SubgraphDbAccessor::DetachRemoveVertex(  // NOLINT(readability-convert-member-functions-to-static)
    SubgraphVertexAccessor *) {          // NOLINT(hicpp-named-parameter)
  throw std::logic_error{
      "Vertex holds only partial information about edges. Cannot detach delete safely while using projected graph."};
}

storage::Result<std::optional<VertexAccessor>> SubgraphDbAccessor::RemoveVertex(
    SubgraphVertexAccessor *subgraphvertex_accessor) {
  VertexAccessor *vertex_accessor = &subgraphvertex_accessor->impl_;
  if (!this->graph_->ContainsVertex(*vertex_accessor)) {
    throw std::logic_error{"Projected graph must contain vertex!"};
  }
  auto result = db_accessor_.RemoveVertex(vertex_accessor);
  if (!result || !*result) {
    return result;
  }
  return this->graph_->RemoveVertex(*vertex_accessor);
}

SubgraphVertexAccessor SubgraphDbAccessor::InsertVertex() {
  VertexAccessor vertex = db_accessor_.InsertVertex();
  this->graph_->InsertVertex(vertex);
  return SubgraphVertexAccessor(vertex, this->getGraph());
}

VerticesIterable SubgraphDbAccessor::Vertices(storage::View) {  // NOLINT(hicpp-named-parameter)
  return VerticesIterable(&graph_->vertices());
}

std::optional<VertexAccessor> SubgraphDbAccessor::FindVertex(storage::Gid gid, storage::View view) {
  std::optional<VertexAccessor> maybe_vertex = db_accessor_.FindVertex(gid, view);
  if (maybe_vertex && this->graph_->ContainsVertex(*maybe_vertex)) {
    return *maybe_vertex;
  }
  return std::nullopt;
}

std::optional<EdgeAccessor> SubgraphDbAccessor::FindEdge(storage::Gid edge_gid, storage::Gid from_vertex_gid,
                                                         storage::View view) {
  std::optional<EdgeAccessor> maybe_edge = db_accessor_.FindEdge(edge_gid, from_vertex_gid, view);
  if (maybe_edge && this->graph_->ContainsEdge(*maybe_edge)) {
    return maybe_edge;
  }
  return std::nullopt;
}

VirtualGraphDbAccessor::VirtualGraphDbAccessor(query::DbAccessor db_accessor, VirtualGraph *graph)
    : db_accessor_(db_accessor), graph_(graph) {}

void VirtualGraphDbAccessor::TrackCurrentThreadAllocations() { db_accessor_.TrackCurrentThreadAllocations(); }

void VirtualGraphDbAccessor::
    UntrackCurrentThreadAllocations() {  // NOLINT(readability-convert-member-functions-to-static)
  query::DbAccessor::UntrackCurrentThreadAllocations();
}

storage::PropertyId VirtualGraphDbAccessor::NameToProperty(const std::string_view name) {
  return db_accessor_.NameToProperty(name);
}

storage::LabelId VirtualGraphDbAccessor::NameToLabel(const std::string_view name) {
  return db_accessor_.NameToLabel(name);
}

storage::EdgeTypeId VirtualGraphDbAccessor::NameToEdgeType(const std::string_view name) {
  return db_accessor_.NameToEdgeType(name);
}

const std::string &VirtualGraphDbAccessor::PropertyToName(storage::PropertyId prop) const {
  return db_accessor_.PropertyToName(prop);
}

const std::string &VirtualGraphDbAccessor::LabelToName(storage::LabelId label) const {
  return db_accessor_.LabelToName(label);
}

const std::string &VirtualGraphDbAccessor::EdgeTypeToName(storage::EdgeTypeId type) const {
  return db_accessor_.EdgeTypeToName(type);
}

std::shared_ptr<const VirtualNode> VirtualGraphDbAccessor::FindNode(storage::Gid synthetic_gid) const {
  return graph_->FindNode(synthetic_gid);
}

VertexAccessor SubgraphVertexAccessor::GetVertexAccessor() const { return impl_; }

storage::Result<storage::PropertyValue> SubgraphVertexAccessor::GetProperty(storage::View view,
                                                                            storage::PropertyId key) const {
  return impl_.GetProperty(view, key);
}

namespace {

/// Narrows an expansion to the edges `graph` holds, keeping it a range that builds its accessors
/// when they are looked at.
auto KeptIn(Graph const *graph) {
  return [graph](storage::EdgesVertexAccessorResult &&result) -> ExpandedEdgesResult {
    auto const &graph_edges = graph->edges();
    auto kept = result.edges.Filtered(
        [&graph_edges](storage::EdgeAccessor const &edge) { return graph_edges.contains(EdgeAccessor{edge}); });
    return ExpandedEdgesResult{.edges = ExpandedEdges{std::move(kept)}, .expanded_count = result.expanded_count};
  };
}

// The expansion in storage's types, which `KeptIn` narrows; the branch's own on a branch.
storage::Result<storage::EdgesVertexAccessorResult> Expand(VertexAccessor const &vertex,
                                                           storage::EdgeDirection direction, storage::View view) {
#ifdef MG_ENTERPRISE
  if (auto *const branch = vertex.branch_ctx(); branch != nullptr) [[unlikely]]
    return branch->Expand(vertex.impl_, direction, view);
#endif
  return direction == storage::EdgeDirection::OUT ? vertex.impl_.OutEdges(view, {}) : vertex.impl_.InEdges(view, {});
}

}  // namespace

storage::Result<ExpandedEdgesResult> SubgraphVertexAccessor::OutEdges(storage::View view) const {
  return Expand(impl_, storage::EdgeDirection::OUT, view).transform(KeptIn(graph_));
}

storage::Result<ExpandedEdgesResult> SubgraphVertexAccessor::InEdges(storage::View view) const {
  return Expand(impl_, storage::EdgeDirection::IN, view).transform(KeptIn(graph_));
}

#ifdef MG_ENTERPRISE
storage::Storage::Accessor &DbAccessor::SchemaAccessor() const {
  return branch_ctx_ != nullptr ? branch_ctx_->historical() : *accessor_;
}

std::optional<VertexAccessor> DbAccessor::BranchFindVertex(storage::Gid gid, storage::View view) {
  auto maybe_vertex = branch_ctx_->ResolveVertex(gid, view);
  if (maybe_vertex) return VertexAccessor(*maybe_vertex);
  return std::nullopt;
}

std::optional<EdgeAccessor> DbAccessor::BranchFindEdge(storage::Gid gid, storage::View view) {
  if (auto edge = branch_ctx_->ResolveEdge(gid, view)) return EdgeAccessor(*edge);
  return std::nullopt;
}

std::optional<EdgeAccessor> DbAccessor::BranchFindEdge(storage::Gid edge_gid, storage::Gid from_vertex_gid,
                                                       storage::View view) {
  if (auto edge = branch_ctx_->ResolveEdge(edge_gid, from_vertex_gid, view)) return EdgeAccessor(*edge);
  return std::nullopt;
}

class VerticesIterable::BranchIterator::Impl {
 public:
  explicit Impl(versioning::VertexScan::Iterator it) : it_(std::move(it)) {}

  versioning::VertexScan::Iterator it_;
};

namespace {
VerticesIterable Wrap(versioning::VertexScanResult &&scan) {
  return std::visit(utils::Overloaded{[](storage::VerticesIterable &&main_stream) {
                                        return VerticesIterable(std::move(main_stream));
                                      },
                                      [](std::shared_ptr<versioning::VertexScan> &&branch_scan) {
                                        return VerticesIterable(std::move(branch_scan));
                                      }},
                    std::move(scan));
}
}  // namespace

VerticesIterable::BranchIterator::BranchIterator(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}

VerticesIterable::BranchIterator::BranchIterator(const BranchIterator &other)
    : impl_(other.impl_ ? std::make_unique<Impl>(*other.impl_) : nullptr) {}

VerticesIterable::BranchIterator &VerticesIterable::BranchIterator::operator=(const BranchIterator &other) {
  impl_ = other.impl_ ? std::make_unique<Impl>(*other.impl_) : nullptr;
  return *this;
}

VerticesIterable::BranchIterator::BranchIterator(BranchIterator &&) noexcept = default;

VerticesIterable::BranchIterator &VerticesIterable::BranchIterator::operator=(BranchIterator &&) noexcept = default;

VerticesIterable::BranchIterator::~BranchIterator() = default;

VerticesIterable::BranchIterator VerticesIterable::BranchIterator::Begin(versioning::VertexScan &scan) {
  return BranchIterator(std::make_unique<Impl>(scan.begin()));
}

VerticesIterable::BranchIterator VerticesIterable::BranchIterator::End(versioning::VertexScan &scan) {
  return BranchIterator(std::make_unique<Impl>(scan.end()));
}

VertexAccessor VerticesIterable::BranchIterator::operator*() const { return VertexAccessor(*impl_->it_); }

VerticesIterable::BranchIterator &VerticesIterable::BranchIterator::operator++() {
  ++impl_->it_;
  return *this;
}

bool VerticesIterable::BranchIterator::operator==(const BranchIterator &other) const {
  return impl_->it_ == other.impl_->it_;
}

VerticesIterable VerticesIterable::OfBranch(versioning::BranchContext &ctx, storage::View view) {
  return Wrap(versioning::ScanBranchVertices(ctx, view));
}

VerticesIterable VerticesIterable::OfBranch(versioning::BranchContext &ctx, storage::View view,
                                            storage::LabelId label) {
  return Wrap(versioning::ScanBranchVertices(ctx, view, label));
}

VerticesIterable VerticesIterable::OfBranch(versioning::BranchContext &ctx, storage::View view, storage::LabelId label,
                                            std::span<storage::PropertyPath const> properties,
                                            std::span<storage::PropertyValueRange const> property_ranges,
                                            storage::IndexOrder order) {
  return Wrap(versioning::ScanBranchVertices(ctx, view, label, properties, property_ranges, order));
}

VerticesIterable VerticesIterable::OfBranch(versioning::BranchContext &ctx, storage::View view,
                                            storage::PropertyId property) {
  return Wrap(versioning::ScanBranchVertices(ctx, view, property));
}

VerticesIterable VerticesIterable::OfBranch(versioning::BranchContext &ctx, storage::View view,
                                            storage::PropertyId property,
                                            std::optional<utils::Bound<storage::PropertyValue>> const &lower,
                                            std::optional<utils::Bound<storage::PropertyValue>> const &upper) {
  return Wrap(versioning::ScanBranchVertices(ctx, view, property, lower, upper));
}

VerticesIterable VerticesIterable::OfBranch(versioning::BranchContext &ctx, storage::View view,
                                            storage::PropertyId property, storage::PropertyValueRange const &range) {
  return Wrap(versioning::ScanBranchVertices(ctx, view, property, range));
}

class EdgesIterable::BranchIterator::Impl {
 public:
  explicit Impl(versioning::EdgeScan::Iterator it) : it_(std::move(it)) {}

  versioning::EdgeScan::Iterator it_;
};

EdgesIterable::BranchIterator::BranchIterator(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}

EdgesIterable::BranchIterator::BranchIterator(const BranchIterator &other)
    : impl_(other.impl_ ? std::make_unique<Impl>(*other.impl_) : nullptr) {}

EdgesIterable::BranchIterator &EdgesIterable::BranchIterator::operator=(const BranchIterator &other) {
  impl_ = other.impl_ ? std::make_unique<Impl>(*other.impl_) : nullptr;
  return *this;
}

EdgesIterable::BranchIterator::BranchIterator(BranchIterator &&) noexcept = default;

EdgesIterable::BranchIterator &EdgesIterable::BranchIterator::operator=(BranchIterator &&) noexcept = default;

EdgesIterable::BranchIterator::~BranchIterator() = default;

EdgesIterable::BranchIterator EdgesIterable::BranchIterator::Begin(versioning::EdgeScan &scan) {
  return BranchIterator(std::make_unique<Impl>(scan.begin()));
}

EdgesIterable::BranchIterator EdgesIterable::BranchIterator::End(versioning::EdgeScan &scan) {
  return BranchIterator(std::make_unique<Impl>(scan.end()));
}

EdgeAccessor EdgesIterable::BranchIterator::operator*() const { return EdgeAccessor(*impl_->it_); }

EdgesIterable::BranchIterator &EdgesIterable::BranchIterator::operator++() {
  ++impl_->it_;
  return *this;
}

bool EdgesIterable::BranchIterator::operator==(const BranchIterator &other) const {
  return impl_->it_ == other.impl_->it_;
}

EdgesIterable EdgesIterable::OfBranch(versioning::BranchContext &ctx, storage::View view,
                                      storage::EdgeTypeId edge_type) {
  return EdgesIterable(versioning::ScanBranchEdges(ctx, view, edge_type));
}

EdgesIterable EdgesIterable::OfBranch(versioning::BranchContext &ctx, storage::View view, storage::EdgeTypeId edge_type,
                                      storage::PropertyId property, storage::PropertyValueRange const &range) {
  return EdgesIterable(versioning::ScanBranchEdges(ctx, view, edge_type, property, range));
}

EdgesIterable EdgesIterable::OfBranch(versioning::BranchContext &ctx, storage::View view, storage::PropertyId property,
                                      storage::PropertyValueRange const &range) {
  return EdgesIterable(versioning::ScanBranchEdges(ctx, view, property, range));
}

#endif

bool DbAccessor::TextIndexExists(const std::string &index_name) const { return accessor_->TextIndexExists(index_name); }

std::vector<storage::TextSearchResult> DbAccessor::TextIndexSearch(const std::string &index_name,
                                                                   const std::string &search_query,
                                                                   text_search_mode search_mode,
                                                                   const storage::TextSearchConfig &config) const {
  if (OnBranch()) throw storage::TextSearchException(versioning::kTextSearchOnBranch);
  return accessor_->TextIndexSearch(index_name, search_query, search_mode, config);
}

std::string DbAccessor::TextIndexAggregate(const std::string &index_name, const std::string &search_query,
                                           const std::string &aggregation_query) const {
  if (OnBranch()) throw storage::TextSearchException(versioning::kTextSearchOnBranch);
  return accessor_->TextIndexAggregate(index_name, search_query, aggregation_query);
}

std::string DbAccessor::TextEdgeIndexAggregate(const std::string &index_name, const std::string &search_query,
                                               const std::string &aggregation_query) {
  if (OnBranch()) throw storage::TextSearchException(versioning::kTextSearchOnBranch);
  return accessor_->TextEdgeIndexAggregate(index_name, search_query, aggregation_query);
}

std::vector<storage::TextEdgeSearchResult> DbAccessor::SearchEdgeTextIndex(
    const std::string &index_name, const std::string &search_query, text_search_mode search_mode,
    const storage::TextSearchConfig &config) const {
  if (OnBranch()) throw storage::TextSearchException(versioning::kTextSearchOnBranch);
  return accessor_->SearchEdgeTextIndex(index_name, search_query, search_mode, config);
}

bool DbAccessor::PointIndexExists(storage::LabelId label, storage::PropertyId prop) const {
  return accessor_->PointIndexExists(label, prop);
}

std::vector<std::tuple<storage::VertexAccessor, double, double>> DbAccessor::VectorIndexSearchOnNodes(
    const std::string &index_name, uint64_t number_of_results, const std::vector<float> &vector) {
  if (OnBranch()) throw storage::VectorSearchException(versioning::kVectorSearchOnBranch);
  return accessor_->VectorIndexSearchOnNodes(index_name, number_of_results, vector);
}

std::vector<std::tuple<storage::EdgeAccessor, double, double>> DbAccessor::VectorIndexSearchOnEdges(
    const std::string &index_name, uint64_t number_of_results, const std::vector<float> &vector) {
  if (OnBranch()) throw storage::VectorSearchException(versioning::kVectorSearchOnBranch);
  return accessor_->VectorIndexSearchOnEdges(index_name, number_of_results, vector);
}

std::vector<storage::VectorIndexInfo> DbAccessor::ListAllVectorIndices() const {
#ifdef MG_ENTERPRISE
  return SchemaAccessor().ListAllVectorIndices();
#else
  return accessor_->ListAllVectorIndices();
#endif
}

std::vector<storage::VectorEdgeIndexInfo> DbAccessor::ListAllVectorEdgeIndices() const {
#ifdef MG_ENTERPRISE
  return SchemaAccessor().ListAllVectorEdgeIndices();
#else
  return accessor_->ListAllVectorEdgeIndices();
#endif
}

auto DbAccessor::PointVertices(storage::LabelId label, storage::PropertyId property,
                               storage::CoordinateReferenceSystem crs, TypedValue const &point_value,
                               TypedValue const &boundary_value, plan::PointDistanceCondition condition)
    -> PointIterable {
  return PointIterable(accessor_->PointVertices(label,
                                                property,
                                                crs,
                                                point_value.ToPropertyValue(accessor_->GetNameIdMapper()),
                                                boundary_value.ToPropertyValue(accessor_->GetNameIdMapper()),
                                                condition));
}

auto DbAccessor::PointVertices(storage::LabelId label, storage::PropertyId property,
                               storage::CoordinateReferenceSystem crs, TypedValue const &bottom_left,
                               TypedValue const &top_right, plan::WithinBBoxCondition condition) -> PointIterable {
  return PointIterable(accessor_->PointVertices(label,
                                                property,
                                                crs,
                                                bottom_left.ToPropertyValue(accessor_->GetNameIdMapper()),
                                                top_right.ToPropertyValue(accessor_->GetNameIdMapper()),
                                                condition));
}
}  // namespace memgraph::query
