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

#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "storage/v2/exceptions.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/indices/text_index_utils.hpp"
#include "text_search.hpp"

namespace memgraph::storage {

/// The half of a text index that does not depend on what it indexes. `Data` is the per-index state
/// (a tantivy context, the scope it covers and the properties it holds); `Spec` is the description
/// of one index, constructible from a name, a scope and a property list in that order.
///
/// Templates rather than virtual calls because `GetIndicesMatchingProperties` below runs once per
/// vertex or edge a transaction touches.

/// The live container of named indices, owned by the index and only mutated under UNIQUE storage
/// access. Mutations are copy-on-write so that snapshots already handed out keep the map they were
/// built from.
template <typename Spec, typename Data>
class TextIndexStore {
 public:
  using IndexContainer = std::map<std::string, std::shared_ptr<Data>, std::less<>>;

  explicit TextIndexStore(const std::filesystem::path &storage_dir)
      : text_index_storage_dir_(storage_dir / kTextIndicesDirectory), index_(std::make_shared<IndexContainer>()) {}

  TextIndexStore(const TextIndexStore &) = delete;
  TextIndexStore(TextIndexStore &&) = delete;
  TextIndexStore &operator=(const TextIndexStore &) = delete;
  TextIndexStore &operator=(TextIndexStore &&) = delete;
  ~TextIndexStore() = default;

  /// Removes the index from the live container and returns the evicted entry. The caller MUST keep
  /// the returned shared_ptr until commit time and only then flip its `deferred_drop` flag — doing
  /// so earlier (or here) would destroy the on-disk tantivy directory if the DDL transaction later
  /// aborts, because existing ActiveIndices snapshots still alias the same entry.
  [[nodiscard]] std::shared_ptr<Data> DropIndex(const std::string &index_name) {
    auto it = index_->find(index_name);
    if (it == index_->end()) {
      throw TextSearchException("Text index {} doesn't exist.", index_name);
    }
    auto evicted = it->second;  // Keep alive until the caller's commit callback.

    auto new_map = std::make_shared<IndexContainer>(*index_);
    new_map->erase(index_name);
    index_ = std::move(new_map);

    // deferred_drop stays false here on purpose. The caller flips it only after the DDL transaction
    // commits; if the transaction aborts, the flag stays false and the entry's destructor leaves
    // the on-disk tantivy directory intact.
    return evicted;
  }

  /// Re-installs an entry previously evicted by DropIndex. Used by abort rollback of DROP TEXT
  /// INDEX when the evicted shared_ptr was captured in the abort closure. No-op if a re-created
  /// entry with the same name already exists.
  void RestoreIndex(std::string const &index_name, std::shared_ptr<Data> data) {
    if (!data) return;
    if (index_->contains(index_name)) return;
    auto new_map = std::make_shared<IndexContainer>(*index_);
    new_map->emplace(index_name, std::move(data));
    index_ = std::move(new_map);
  }

  bool IndexExists(const std::string &index_name) const { return index_->contains(index_name); }

  /// ListIndices on the owning class (for snapshot creation, outside transaction context).
  std::vector<Spec> ListIndices() const {
    std::vector<Spec> ret;
    ret.reserve(index_->size());
    for (const auto &[index_name, data_ptr] : *index_) {
      ret.emplace_back(index_name, data_ptr->scope, data_ptr->properties);
    }
    return ret;
  }

  /// Empties the live container and returns the evicted entries. The caller owns the
  /// flip-and-publish contract: match DropIndex and only flip `deferred_drop` on each returned
  /// entry when it's safe to unlink the on-disk tantivy directory (i.e. from a commit callback, or
  /// from IN_MEMORY_ANALYTICAL DropGraph where aborts can't happen), so a Clear() from a
  /// transactional caller would not unlink anything before the transaction commits. Readers holding
  /// older ActiveIndices snapshots continue to alias the same entries safely. Does NOT publish to
  /// ActiveIndicesStore — the caller is responsible for that too.
  [[nodiscard]] std::vector<std::shared_ptr<Data>> Clear() {
    std::vector<std::shared_ptr<Data>> evicted;
    evicted.reserve(index_->size());
    for (auto &[_, data_ptr] : *index_) {
      evicted.push_back(data_ptr);
    }
    index_ = std::make_shared<IndexContainer>();
    return evicted;
  }

 protected:
  std::filesystem::path text_index_storage_dir_;
  // Invariant: `index_` is only mutated under UNIQUE storage access (see the MG_ASSERTs in
  // Storage::Accessor::CreateTextIndex / CreateTextEdgeIndex / DropTextIndex and in
  // DropGraphClearIndices). Reads from other contexts (regular READ/WRITE accessors,
  // DatabaseInfoQuery) MUST go through the published snapshot in `ActiveIndicesStore` -- UNIQUE
  // excludes READ/WRITE, which is what makes direct access to `index_` from commit-time hot paths
  // race-free.
  std::shared_ptr<IndexContainer> index_;
};

/// The read side: an immutable snapshot of a TextIndexStore's container, taken when a transaction
/// starts. `Interface` is the abstract type the transaction holds it through, which this derives
/// from so that the shared operations satisfy its pure virtuals directly.
template <typename Interface, typename Spec, typename Data>
struct TextIndexSnapshot : Interface {
  using IndexContainer = typename TextIndexStore<Spec, Data>::IndexContainer;

  explicit TextIndexSnapshot(std::shared_ptr<IndexContainer const> container)
      : index_container_(std::move(container)) {}

  bool IndexExists(const std::string &index_name) const override { return index_container_->contains(index_name); }

  std::vector<Spec> ListIndices() const override {
    std::vector<Spec> ret;
    ret.reserve(index_container_->size());
    for (const auto &[index_name, data_ptr] : *index_container_) {
      ret.emplace_back(index_name, data_ptr->scope, data_ptr->properties);
    }
    return ret;
  }

  std::string Aggregate(const std::string &index_name, const std::string &search_query,
                        const std::string &aggregation_query) override {
    auto &context = std::invoke([&]() -> mgcxx::text_search::Context & {
      if (const auto it = index_container_->find(index_name); it != index_container_->end()) {
        return it->second->context;
      }
      throw TextSearchException("Text index {} doesn't exist.", index_name);
    });
    mgcxx::text_search::DocumentOutput aggregation_result;
    try {
      aggregation_result = mgcxx::text_search::aggregate(
          context,
          mgcxx::text_search::SearchInput{
              .search_fields = {kDataField}, .search_query = search_query, .aggregation_query = aggregation_query});

    } catch (const std::exception &e) {
      throw TextSearchException("Tantivy error: {}", e.what());
    }
    // The CXX .data() method (https://cxx.rs/binding/string.html) may overestimate string length, causing JSON parsing
    // errors downstream. We prevent this by resizing the converted string with the correctly-working .length() method.
    std::string result_string(aggregation_result.data.data(), aggregation_result.data.length());
    return result_string;
  }

 protected:
  /// The derived type exposes this under the name its interface declares.
  std::optional<uint64_t> ApproximateTextCount(std::string_view index_name) const {
    if (const auto it = index_container_->find(index_name); it != index_container_->end()) {
      return mgcxx::text_search::get_num_docs(it->second->context);
    }
    return std::nullopt;
  }

  /// Narrows indices already known to cover the record's scope down to those that also hold at
  /// least one of `properties`. Runs per record a transaction touches.
  static std::vector<Data *> GetIndicesMatchingProperties(std::span<Data *const> scope_indices,
                                                          std::span<const PropertyId> properties) {
    std::vector<Data *> result;
    for (const auto &index_data : scope_indices) {
      if (IndexPropertiesMatch(index_data->properties, properties)) {
        result.push_back(index_data);
      }
    }
    return result;
  }

  std::shared_ptr<IndexContainer const> index_container_;
};

}  // namespace memgraph::storage
