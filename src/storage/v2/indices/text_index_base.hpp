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

namespace detail {
/// Builds one `Spec` per index in `container`. `Spec` is constructed positionally, so its first
/// three members must be the name, the scope and the property list in that order.
template <typename Spec, typename Container>
std::vector<Spec> ListIndicesOf(Container const &container) {
  std::vector<Spec> ret;
  ret.reserve(container.size());
  for (const auto &[index_name, data_ptr] : container) {
    ret.emplace_back(index_name, data_ptr->scope, data_ptr->properties);
  }
  return ret;
}
}  // namespace detail

/// The half of a text index that does not depend on what it indexes. `Data` is one index's state;
/// `Spec` describes one index.
///
/// Templates rather than virtual calls: `GetIndicesMatchingProperties` runs per record a
/// transaction touches.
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

  /// Evicts the index and returns it. The caller must hold the returned pointer until its DDL
  /// transaction commits and flip `deferred_drop` only then: flipping earlier unlinks the on-disk
  /// tantivy directory, which an abort would need back and which live snapshots still alias.
  [[nodiscard]] std::shared_ptr<Data> DropIndex(const std::string &index_name) {
    auto it = index_->find(index_name);
    if (it == index_->end()) {
      throw TextSearchException("Text index {} doesn't exist.", index_name);
    }
    auto evicted = it->second;

    auto new_map = std::make_shared<IndexContainer>(*index_);
    new_map->erase(index_name);
    index_ = std::move(new_map);

    return evicted;
  }

  /// Re-installs an entry evicted by DropIndex, for the abort rollback of DROP TEXT INDEX, which
  /// captured the evicted pointer in its closure.
  void RestoreIndex(std::string const &index_name, std::shared_ptr<Data> data) {
    if (!data) return;
    if (index_->contains(index_name)) return;
    auto new_map = std::make_shared<IndexContainer>(*index_);
    new_map->emplace(index_name, std::move(data));
    index_ = std::move(new_map);
  }

  bool IndexExists(const std::string &index_name) const { return index_->contains(index_name); }

  /// For snapshot creation, outside a transaction.
  std::vector<Spec> ListIndices() const { return detail::ListIndicesOf<Spec>(*index_); }

  /// Evicts every index and returns them, under DropIndex's contract: the caller flips
  /// `deferred_drop` only where no abort can follow, such as a commit callback or an
  /// IN_MEMORY_ANALYTICAL DropGraph. Publishing to ActiveIndicesStore is the caller's too.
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
  // `index_` is mutated only under UNIQUE storage access, and copy-on-write, so snapshots already
  // handed out keep the map they were built from. UNIQUE excludes READ/WRITE, which is what makes
  // direct access race-free at commit time; every other context must read the published snapshot
  // in `ActiveIndicesStore`.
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

  std::vector<Spec> ListIndices() const override { return detail::ListIndicesOf<Spec>(*index_container_); }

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
    // CXX's .data() may overestimate the length, and an overlong string breaks JSON parsing
    // downstream; .length() is correct.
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

  /// Runs per record a transaction touches, so it must stay a compile-time call.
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
