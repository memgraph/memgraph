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

#include <mutex>
#include <nlohmann/json_fwd.hpp>

#include "mg_procedure.h"
#include "storage/v2/common_function_signatures.hpp"
#include "storage/v2/edge_ref.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/indices/text_index_base.hpp"
#include "storage/v2/indices/text_index_utils.hpp"
#include "storage/v2/name_id_mapper.hpp"
#include "storage/v2/vertices_iterable.hpp"
#include "text_search.hpp"

namespace memgraph::storage {

struct Transaction;

struct ActiveIndicesUpdater;

struct TextEdgeIndexData {
  mutable mgcxx::text_search::Context context;
  EdgeTypeId scope;
  std::vector<PropertyId> properties;
  std::mutex write_mutex;  // Only used for exclusive locking during writes. IndexReader and IndexWriter are
                           // independent, so no lock is required when reading.

  /// When true, the destructor will call drop_index to clean up the tantivy index.
  /// Set by DropIndex so the context stays valid for existing snapshots until
  /// the last reference is released.
  bool deferred_drop{false};

  TextEdgeIndexData(mgcxx::text_search::Context context, EdgeTypeId scope, std::vector<PropertyId> properties)
      : context(std::move(context)), scope(scope), properties(std::move(properties)) {}

  ~TextEdgeIndexData();

  TextEdgeIndexData(const TextEdgeIndexData &) = delete;
  TextEdgeIndexData &operator=(const TextEdgeIndexData &) = delete;
  TextEdgeIndexData(TextEdgeIndexData &&) = delete;
  TextEdgeIndexData &operator=(TextEdgeIndexData &&) = delete;
};

struct TextEdgeSearchResult {
  Gid edge_gid;
  Gid from_vertex_gid;
  Gid to_vertex_gid;
  double score;
};

/// Abstract interface for text edge index operations accessed through ActiveIndices snapshots.
struct TextEdgeIndexActiveIndices {
  virtual ~TextEdgeIndexActiveIndices() = default;

  virtual void RemoveEdge(const Edge *edge, const Vertex *from_vertex, const Vertex *to_vertex, EdgeTypeId edge_type,
                          Transaction &tx) = 0;
  virtual void UpdateOnSetProperty(const Edge *edge, const Vertex *from_vertex, const Vertex *to_vertex,
                                   EdgeTypeId edge_type, Transaction &tx, PropertyId property) = 0;

  virtual std::vector<TextEdgeSearchResult> Search(const std::string &index_name, const std::string &search_query,
                                                   text_search_mode search_mode, const TextSearchConfig &config,
                                                   const Transaction &tx) = 0;
  virtual std::string Aggregate(const std::string &index_name, const std::string &search_query,
                                const std::string &aggregation_query) = 0;

  virtual bool IndexExists(const std::string &index_name) const = 0;
  virtual std::vector<TextEdgeIndexSpec> ListIndices() const = 0;
  virtual std::optional<uint64_t> ApproximateEdgesTextCount(std::string_view index_name) const = 0;

  virtual void ApplyTrackedChanges(Transaction &tx, NameIdMapper *name_id_mapper) = 0;
};

using TextEdgeIndexActiveIndicesPtr = std::shared_ptr<TextEdgeIndexActiveIndices>;

class TextEdgeIndex : public TextIndexStore<TextEdgeIndexSpec, TextEdgeIndexData> {
 public:
  /// Concrete ActiveIndices implementation holding an immutable snapshot of the index container.
  struct ActiveIndices : TextIndexSnapshot<TextEdgeIndexActiveIndices, TextEdgeIndexSpec, TextEdgeIndexData> {
    explicit ActiveIndices(std::shared_ptr<IndexContainer const> container = std::make_shared<IndexContainer>())
        : TextIndexSnapshot(std::move(container)) {}

    void RemoveEdge(const Edge *edge, const Vertex *from_vertex, const Vertex *to_vertex, EdgeTypeId edge_type,
                    Transaction &tx) override;
    void UpdateOnSetProperty(const Edge *edge, const Vertex *from_vertex, const Vertex *to_vertex, EdgeTypeId edge_type,
                             Transaction &tx, PropertyId property) override;

    std::vector<TextEdgeSearchResult> Search(const std::string &index_name, const std::string &search_query,
                                             text_search_mode search_mode, const TextSearchConfig &config,
                                             const Transaction &tx) override;

    std::optional<uint64_t> ApproximateEdgesTextCount(std::string_view index_name) const override {
      return ApproximateTextCount(index_name);
    }

    void ApplyTrackedChanges(Transaction &tx, NameIdMapper *name_id_mapper) override;

   private:
    std::vector<TextEdgeIndexData *> EdgeTypeApplicableTextIndices(EdgeTypeId edge_type) const;
  };

  using TextIndexStore::TextIndexStore;

  /// Returns the current active indices snapshot for use in transactions.
  auto GetActiveIndices() -> std::shared_ptr<TextEdgeIndexActiveIndices> {
    return std::make_shared<ActiveIndices>(index_);
  }

  /// Creates the index and populates it. Caller is responsible for publishing
  /// the resulting ActiveIndices snapshot via PublishActiveIndices — typically
  /// deferred through Transaction::commit_callbacks_ so the snapshot is only
  /// observable after the DDL transaction commits.
  void CreateIndex(const TextEdgeIndexSpec &index_info, VerticesIterable vertices, NameIdMapper *name_id_mapper,
                   ProgressCallback const &on_progress = {});

  void RecoverIndex(const TextEdgeIndexSpec &index_info, utils::SkipListDb<Vertex>::Accessor vertices,
                    NameIdMapper *name_id_mapper, ActiveIndicesUpdater const &updater,
                    ProgressCallback const &on_progress = {});

  /// Publishes the current index container as the new ActiveIndices snapshot.
  /// Safe to call any time; read operations see the latest published snapshot.
  void PublishActiveIndices(ActiveIndicesUpdater const &updater);

 private:
  void CreateTantivyIndex(const std::string &index_path, const TextEdgeIndexSpec &index_info);

  static void AddEdgeToTextIndex(std::int64_t edge_gid, std::int64_t from_vertex_gid, std::int64_t to_vertex_gid,
                                 nlohmann::json properties, std::string all_property_values,
                                 mgcxx::text_search::Context &context);
};

}  // namespace memgraph::storage
