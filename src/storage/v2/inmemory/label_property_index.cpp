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

#include <algorithm>
#include <array>
#include <concepts>
#include <cstdint>
#include <iterator>
#include <numeric>
#include <optional>
#include <range/v3/all.hpp>
#include <span>
#include <tuple>
#include <type_traits>
#include <variant>
#include <vector>

#include "metrics/prometheus_metrics.hpp"
#include "storage/v2/id_types.hpp"
#include "storage/v2/indices/active_indices_updater.hpp"
#include "storage/v2/indices/indices_utils.hpp"
#include "storage/v2/indices/label_property_index.hpp"
#include "storage/v2/inmemory/label_property_index.hpp"
#include "storage/v2/inmemory/storage.hpp"
#include "storage/v2/property_constants.hpp"
#include "storage/v2/property_value.hpp"
#include "storage/v2/property_value_utils.hpp"
#include "storage/v2/vertex_info_helpers.hpp"
#include "storage/v2/vertices_chunked_iterable.hpp"
#include "storage/v2/vertices_iterable.hpp"
#include "utils/bound.hpp"
#include "utils/counter.hpp"
#include "utils/logging.hpp"

namespace r = ranges;
namespace rv = r::views;

namespace memgraph::storage {

namespace {

auto PropertyValueMatch_ActionMethod(std::vector<bool> &match, PropertiesPermutationHelper const &helper,
                                     IndexOrderedValuesView cmp_values) {
  using enum Delta::Action;
  return ActionMethod<SET_PROPERTY>([&match, &helper, cmp_values](Delta const &delta) {
    for (auto &&[pos, matches] : helper.MatchesValue(delta.property.key, *delta.property.value, cmp_values)) {
      match[pos] = matches;
    }
  });
}

auto PropertyValuesUpdate_ActionMethod(PropertiesPermutationHelper const &helper, std::vector<PropertyValue> &values) {
  using enum Delta::Action;
  return ActionMethod<SET_PROPERTY>(
      [&](Delta const &delta) { helper.Update(delta.property.key, *delta.property.value, values); });
}

/** Converts a span of `PropertyPaths` into a comma-separated string.
 */
[[maybe_unused]]  // Currently only used in DMG_ASSERT, maybe_unused to get rid of warning
auto JoinPropertiesAsString(std::span<PropertyPath const> properties) -> std::string {
  auto const make_nested = [](std::span<PropertyId const> path) {
    return utils::Join(path | ranges::views::transform(&PropertyId::AsUint) |
                           ranges::views::transform([](uint64_t id) { return std::to_string(id); }),
                       ".");
  };

  return utils::Join(properties | rv::transform([&](auto &&path) { return make_nested(path); }), ", ");
}

bool AnyNonNull(auto const &values) {
  return r::any_of(values, [](auto &&v) { return !v.IsNull(); });
}

// Produces the index-ordered values for a new entry of type EntryT directly
// from the property store, or nullopt when all-null (a vertex with none of the
// indexed properties set takes no entry). A fixed-arity entry fills and
// permutes a stack array - no heap traffic on the value path; the dynamic entry
// uses the vector. The all-null check runs before permutation (order-agnostic).
template <typename EntryT>
auto BuildEntryValues(PropertiesPermutationHelper const &helper, PropertyStore const &store)
    -> std::optional<typename EntryT::ValuesType> {
  if constexpr (EntryT::kArity == std::dynamic_extent) {
    auto values = helper.Extract(store);
    if (!AnyNonNull(values)) return std::nullopt;
    return helper.ApplyPermutation(std::move(values));
  } else {
    std::array<PropertyValue, EntryT::kArity> values{};
    helper.ExtractInto(store, values);
    if (!AnyNonNull(values)) return std::nullopt;
    helper.ApplyPermutationInPlace(std::span{values});
    return typename EntryT::ValuesType{std::move(values)};
  }
}

// Erase the contiguous run of skiplist entries for `vertex` at the given key.
// Entries are sorted by (values, vertex, timestamp), so all entries with this
// (values, vertex) pair are adjacent regardless of ASC/DESC ordering (the
// reversal only affects the values comparison, not equal-key neighbours).
template <typename Acc>
void EraseEntriesAtKey(Acc &acc, IndexOrderedValuesVector const &values, Vertex *vertex) {
  using EntryT = typename Acc::value_type;
  for (auto it = acc.find_equal_or_greater(EntryT{values, vertex, 0});
       it != acc.end() && it->vertex == vertex && std::ranges::equal(it->values, values);) {
    auto const next_it = std::next(it);
    acc.remove(*it);
    it = next_it;
  }
}

// Helper function for iterating through label-property index. Returns true if
// this transaction can see the given vertex, and the visible version has the
// given label and properties.
bool CurrentVersionHasLabelProperties(const Vertex &vertex, LabelId label, PropertiesPermutationHelper const &helper,
                                      IndexOrderedValuesView values, Transaction *transaction, View view,
                                      std::vector<bool> &scratch, bool use_cache = true) {
  bool exists = true;
  bool deleted = false;
  bool has_label = false;
  auto &current_values_equal_to_value = scratch;
  const Delta *delta = nullptr;
  auto guard = std::shared_lock{vertex.lock};
  delta = vertex.delta();
  deleted = vertex.deleted();
  if (!delta && deleted) return false;
  has_label = std::ranges::contains(vertex.labels, label);
  if (!delta && !has_label) return false;
  helper.MatchesValues(vertex.properties, values, current_values_equal_to_value);

  // If vertex has non-sequential deltas, hold lock while applying them
  if (!vertex.has_uncommitted_non_sequential_deltas()) {
    guard.unlock();
  }

  // Checking cache has a cost, only do it if we have any deltas
  // if we have no deltas then what we already have from the vertex is correct.
  if (delta && transaction->isolation_level != IsolationLevel::READ_UNCOMMITTED) {
    // IsolationLevel::READ_COMMITTED would be tricky to propagate invalidation to
    // so for now only cache for IsolationLevel::SNAPSHOT_ISOLATION
    auto const useCache = use_cache && transaction->UseCache();
    if (useCache) {
      auto const &cache = transaction->manyDeltasCache;
      if (auto resError = HasError(view, cache, &vertex, false); resError) return false;
      auto resLabel = cache.GetHasLabel(view, &vertex, label);
      if (resLabel && *resLabel) {
        bool all_matched = true;
        bool all_exist = true;

        for (auto &&[pos, property_path, value] : helper.WithPropertyId(values)) {
          auto resProp = cache.GetProperty(view, &vertex, property_path.get()[0]);
          if (resProp) {
            // Only test if so far everything has already matched
            if (all_matched) {
              auto const read = helper.ReadPath(pos, *resProp);
              if ((read && *read != value.get()) || (!read && !value.get().IsNull())) {
                all_matched = false;
              }
            }
          } else {
            // We can only use the cache as a result if we can validate all properties
            all_exist = false;
            break;
          }
        }
        if (all_exist) return all_matched;
      }
    }

    auto const n_processed = ApplyDeltasForRead(transaction, delta, view, [&](const Delta &delta) {
      // clang-format off
          DeltaDispatch(delta, utils::ChainedOverloaded{
            Deleted_ActionMethod(deleted),
            Exists_ActionMethod(exists),
            HasLabel_ActionMethod(has_label, label),
            PropertyValueMatch_ActionMethod(current_values_equal_to_value, helper, values)
          });
      // clang-format on
    });

    // Unlock if we still hold the lock (i.e., vertex had non-sequential deltas)
    if (guard.owns_lock()) {
      guard.unlock();
    }

    if (useCache && n_processed >= FLAGS_delta_chain_cache_threshold) {
      auto &cache = transaction->manyDeltasCache;
      cache.StoreExists(view, &vertex, exists);
      cache.StoreDeleted(view, &vertex, deleted);
      cache.StoreHasLabel(view, &vertex, label, has_label);

      // Caching does not work with nested property indices, because at
      // this point we've discarded the map except for the bottom-most
      // value. We cannot cache the map `a` if all we have is the value
      // `a.b.c`.
      for (auto &&[pos, property_path, value] : helper.WithPropertyId(values)) {
        if (property_path.get().size() == 1 && current_values_equal_to_value[pos]) {
          cache.StoreProperty(view, &vertex, property_path.get()[0], value.get());
        }
      }
    }
  }

  return exists && !deleted && has_label && std::ranges::all_of(current_values_equal_to_value, std::identity{});
}

/// Helper function for label-properties index garbage collection. Returns true if
/// there is a reachable version of the vertex that has the given label and
/// properties values.
inline bool AnyVersionHasLabelProperties(const Vertex &vertex, LabelId label, std::span<PropertyPath const> key,
                                         PropertiesPermutationHelper const &helper, IndexOrderedValuesView values,
                                         uint64_t timestamp, std::vector<bool> &scratch) {
  Delta const *delta;
  bool exists = true;
  bool deleted;
  bool has_label;
  auto &current_values_equal_to_value = scratch;
  {
    auto guard = std::shared_lock{vertex.lock};
    delta = vertex.delta();
    deleted = vertex.deleted();
    if (delta == nullptr && deleted) return false;
    has_label = std::ranges::contains(vertex.labels, label);
    if (delta == nullptr && !has_label) return false;
    helper.MatchesValues(vertex.properties, values, current_values_equal_to_value);
  }

  if (exists && !deleted && has_label && std::ranges::all_of(current_values_equal_to_value, std::identity{})) {
    return true;
  }

  constexpr auto handled_actions = details::ActionSet<Delta::Action::ADD_LABEL,
                                                      Delta::Action::REMOVE_LABEL,
                                                      Delta::Action::SET_PROPERTY,
                                                      Delta::Action::RECREATE_OBJECT,
                                                      Delta::Action::DELETE_DESERIALIZED_OBJECT,
                                                      Delta::Action::DELETE_OBJECT>{};
  return details::AnyVersionSatisfiesPredicate<handled_actions>(timestamp, delta, [&](const Delta &delta) {
    // clang-format off
    DeltaDispatch(delta, utils::ChainedOverloaded{
                             Deleted_ActionMethod(deleted),
                             Exists_ActionMethod(exists),
                             HasLabel_ActionMethod(has_label, label),
                             PropertyValueMatch_ActionMethod(current_values_equal_to_value, helper, values)
                         });
    // clang-format on
    return exists && !deleted && has_label && std::ranges::all_of(current_values_equal_to_value, std::identity{});
  });
}

enum class AdvanceOutcome : uint8_t { Found, AtEnd, Rejected };

enum class InBoundResult : uint8_t { UNDER, IN_BOUNDS, IN_BOUNDS_AT_UB, OVER };

InBoundResult ClassifyAgainstBounds(std::optional<utils::Bound<PropertyValue>> const &lb,
                                    std::optional<utils::Bound<PropertyValue>> const &ub,
                                    PropertyValue const &cmp_value) {
  if (lb) {
    auto const lb_cmp_res = cmp_value <=> lb->value();
    if (is_lt(lb_cmp_res) || (lb->IsExclusive() && is_eq(lb_cmp_res))) {
      return InBoundResult::UNDER;
    }
  }
  if (ub) {
    auto const ub_cmp_res = cmp_value <=> ub->value();
    if (is_gt(ub_cmp_res)) {
      return InBoundResult::OVER;
    }
    if (is_eq(ub_cmp_res)) {
      return ub->IsExclusive() ? InBoundResult::OVER : InBoundResult::IN_BOUNDS_AT_UB;
    }
  }
  return InBoundResult::IN_BOUNDS;
}

// An entry whose bounded prefix is all null has none of the properties; the scan never returns it.
bool IsPrefixAllNull(auto const &values, std::size_t prefix_size) {
  if (prefix_size == 0) return false;
  return ranges::all_of(values | ranges::views::take(prefix_size), [](PropertyValue const &pv) { return pv.IsNull(); });
}

// How many leading slots a seek over these bounds already decides, so that a walk inside that seek range need not
// check them again.
//
// An entry is compared against a seek key over the key's length alone, so a key carrying a bound value in a slot
// decides that slot for every entry the seek admits. Both seek keys hold the bound values of every leading slot
// pinned to a single value, and they hold the bound values of the first slot after that prefix as well, so that
// slot is decided too. Nothing beyond it is: the seek keys there carry the lowest and highest value rather than a
// bound, and an exclusive bound truncates its key at that slot and drops whatever followed.
//
// Exclusivity needs no special case. A truncated exclusive key ends exactly at the slot it came from, and
// comparing over the key's length makes an entry equal on that slot equal to the key, which the exclusive seek
// then rejects. A slot with no bound on one side has nothing to decide on that side, and a side holding any bound
// at all produces a seek key, so a bound is never left unenforced.
std::size_t SeekGuaranteedPrefix(std::vector<std::optional<utils::Bound<PropertyValue>>> const &lower_bound,
                                 std::vector<std::optional<utils::Bound<PropertyValue>>> const &upper_bound) {
  for (std::size_t level = 0; level != lower_bound.size(); ++level) {
    auto const &lb = lower_bound[level];
    auto const &ub = upper_bound[level];
    auto const pinned = lb && ub && lb->IsInclusive() && ub->IsInclusive() && is_eq(lb->value() <=> ub->value());
    if (!pinned) return level + 1;
  }
  return lower_bound.size();
}

// The accept rule of AdvanceUntilValid_'s bounds_checker, on values alone: keep the two in step. Slots below
// @p from_level are already decided by the caller's seek range; a caller walking the whole index passes 0.
bool IsEntryWithinBounds(std::vector<std::optional<utils::Bound<PropertyValue>>> const &lower_bound,
                         std::vector<std::optional<utils::Bound<PropertyValue>>> const &upper_bound, auto const &values,
                         std::size_t from_level = 0) {
  if (IsPrefixAllNull(values, lower_bound.size())) return false;
  for (auto level = from_level; level < lower_bound.size(); ++level) {
    auto const res = ClassifyAgainstBounds(lower_bound[level], upper_bound[level], values[level]);
    if (res == InBoundResult::UNDER || res == InBoundResult::OVER) return false;
  }
  return true;
}

// The row count a planner should work from, given what the descent measured.
//
// An exact count is the answer, zero included: the range really is empty. A sampled one cannot tell a few passing
// entries from none, and reading an unresolved range as empty would zero a product of cardinalities and make every
// plan cost the same, so it reports at least one row. That understates a range holding up to `resolution()` passing
// entries, which is the cost of a sample this size rather than a choice this function can fix.
uint64_t RowsFromCount(utils::FilteredRangeCount const &count, uint64_t entries_held) {
  // Even a walk that visited every entry describes the index at the moment the plan was made, and the
  // scan runs later against whatever is there then. So a satisfiable range never reports none, however
  // closely it was counted. Reading one as empty would also zero a product of cardinalities, which
  // costs every plan the same and leaves the planner nothing to choose on. A range no value can satisfy
  // is a different thing and still answers zero, above, without reaching a walk at all.
  //
  // Scaling a sample by its layer can also land above the number of entries the sample was drawn from. The
  // index knows how many it holds, so the cap comes first and the floor second: one bounds the present, the
  // other allows for the future.
  auto const counted = count.exact ? count.sampled : count.estimate();
  return std::max<uint64_t>(std::min(counted, entries_held), 1);
}

// The seek key of one end of a range: absent slots take `absent`. It ends at the first exclusive slot and is then
// exclusive: an entry equal to it up to that slot fails that slot's bound.
std::optional<utils::Bound<std::vector<PropertyValue>>> SeekBound(
    std::vector<std::optional<utils::Bound<PropertyValue>>> const &slots, PropertyValue const &absent) {
  auto values = GenerateBounds(slots, absent);
  if (!values) return std::nullopt;
  auto const exclusive = std::ranges::find_if(slots, [](auto const &bound) { return bound && bound->IsExclusive(); });
  if (exclusive == slots.end()) return utils::MakeBoundInclusive(std::move(*values));
  values->resize(static_cast<std::size_t>(std::distance(slots.begin(), exclusive)) + 1);
  return utils::MakeBoundExclusive(std::move(*values));
}

/// Why AdvanceUntilValid_ stopped. On Rejected, `rejected_at` is the position of
/// the property whose predicate failed. Every entry with the same values at
/// positions 0..rejected_at fails too, and the index keeps those entries
/// adjacent, so a caller that can seek skips them all at once.
struct Advance {
  AdvanceOutcome outcome;
  std::size_t rejected_at{0};
};

// Advances the index iterator to the next valid entry within [lower_bound, upper_bound].
// Bounds always refer to *value* ordering (lower_bound <= upper_bound), regardless of
// iteration direction. For DESC indices, the caller sets reverse_iteration=true which
// flips the UNDER/OVER early-termination semantics: in ASC iteration values increase so
// UNDER means "skip, will reach range" and OVER means "stop"; in DESC iteration values
// decrease so UNDER means "stop, past range" and OVER means "skip, will reach range".
Advance AdvanceUntilValid_(auto &index_iterator, const auto &end, auto *&current_vertex, auto &current_vertex_accessor,
                           auto *storage, auto *transaction, auto view, auto label, const auto &lower_bound,
                           const auto &upper_bound, auto &permutation_helper, memgraph::storage::Gid max_gid,
                           std::vector<bool> &match_scratch, auto const &predicates, bool use_cache = true,
                           bool reverse_iteration = false) {
  for (; index_iterator != end; ++index_iterator) {
    if (index_iterator->vertex == current_vertex) {
      continue;
    }

    if (IsPrefixAllNull(index_iterator->values, lower_bound.size())) continue;

    enum class Result : uint8_t { Skip, NoMoreValidEntries, WithAllBounds };

    // In ASC iteration: values increase, so UNDER → skip (will reach range), OVER → stop (past range).
    // In DESC iteration: values decrease, so UNDER → stop (past range), OVER → skip (will reach range).
    auto const out_of_range_below = reverse_iteration ? Result::NoMoreValidEntries : Result::Skip;
    auto const out_of_range_above_all_at_boundary = reverse_iteration ? Result::Skip : Result::NoMoreValidEntries;
    auto const out_of_range_above_not_at_boundary = Result::Skip;

    auto bounds_checker = [&]() {
      auto at_boundary_counter = 0;
      for (auto level = 0U; level < lower_bound.size(); ++level) {
        switch (ClassifyAgainstBounds(lower_bound[level], upper_bound[level], index_iterator->values[level])) {
          case InBoundResult::UNDER: {
            // At level 0, out_of_range_below is direction-dependent: ASC→Skip, DESC→NoMoreValidEntries.
            // At level >= 1, a secondary property below range doesn't mean all remaining entries are invalid
            // (the next entry may have a different primary value), so always Skip.
            return level == 0 ? out_of_range_below : Result::Skip;
          }
          case InBoundResult::IN_BOUNDS: {
            break;
          }
          case InBoundResult::IN_BOUNDS_AT_UB: {
            ++at_boundary_counter;
            break;
          }
          case InBoundResult::OVER: {
            auto const all_preceeding_levels_at_boundary = at_boundary_counter == level;
            return all_preceeding_levels_at_boundary ? out_of_range_above_all_at_boundary
                                                     : out_of_range_above_not_at_boundary;
          }
        }
      }
      return Result::WithAllBounds;
    };

    auto const res = bounds_checker();
    if (res == Result::Skip) {
      continue;
    }
    if (res == Result::NoMoreValidEntries) {
      index_iterator = end;
      break;
    }

    // Predicates run on the index entry, before the visibility check, so a rejection
    // costs one call. Rejecting on the stored value is sound: a vertex whose current
    // value passes has its own entry for that value.
    // Any property can carry one, not only the leading one: a list bound needs a
    // predicate wherever it sits in a composite index.
    auto const asked = std::min(predicates.size(), index_iterator->values.size());
    for (auto at = std::size_t{0}; at != asked; ++at) {
      if (predicates[at] && !(*predicates[at])(index_iterator->values[at])) {
        return {.outcome = AdvanceOutcome::Rejected, .rejected_at = at};
      }
    }

    // Visibility filters run after the value-bounds check: bounds depend only on the
    // entry value, so checking them first lets the scan stop at the bound instead of
    // walking past entries invisible to this transaction.
    if (index_iterator->vertex->gid >= max_gid) {
      continue;
    }

    if (!CanSeeEntityWithTimestamp(index_iterator->timestamp, transaction, view)) {
      continue;
    }

    if (CurrentVersionHasLabelProperties(*index_iterator->vertex,
                                         label,
                                         *permutation_helper,
                                         index_iterator->values.as_view(),
                                         transaction,
                                         view,
                                         match_scratch,
                                         use_cache)) {
      current_vertex = index_iterator->vertex;
      current_vertex_accessor = VertexAccessor(current_vertex, storage, transaction);
      return {.outcome = AdvanceOutcome::Found};
    }
  }
  return {.outcome = AdvanceOutcome::AtEnd};
}

}  // namespace

namespace {
template <IndexOrder Order, typename Range, typename Values>
bool EntryLessThan(Values const &values, Range const &rhs) {
  auto const prefix = values | std::views::take(std::min(std::ranges::size(rhs), values.size()));
  if constexpr (Order == IndexOrder::DESC) {
    return std::ranges::lexicographical_compare(rhs, prefix);
  } else {
    return std::ranges::lexicographical_compare(prefix, rhs);
  }
}

template <typename Range, typename Values>
bool EntryEqual(Values const &values, Range const &rhs) {
  return std::ranges::equal(values | std::views::take(std::min(std::ranges::size(rhs), values.size())), rhs);
}
}  // namespace

template <IndexOrder Order, std::size_t N>
bool InMemoryLabelPropertyIndex::BasicEntry<Order, N>::operator<(std::vector<PropertyValue> const &rhs) const {
  return EntryLessThan<Order>(values, rhs);
}

template <IndexOrder Order, std::size_t N>
bool InMemoryLabelPropertyIndex::BasicEntry<Order, N>::operator<(std::span<PropertyValue const> rhs) const {
  return EntryLessThan<Order>(values, rhs);
}

template <IndexOrder Order, std::size_t N>
bool InMemoryLabelPropertyIndex::BasicEntry<Order, N>::operator==(std::vector<PropertyValue> const &rhs) const {
  return EntryEqual(values, rhs);
}

template <IndexOrder Order, std::size_t N>
bool InMemoryLabelPropertyIndex::BasicEntry<Order, N>::operator==(std::span<PropertyValue const> rhs) const {
  return EntryEqual(values, rhs);
}

template <IndexOrder Order, std::size_t N>
bool InMemoryLabelPropertyIndex::BasicEntry<Order, N>::operator<=(std::vector<PropertyValue> const &rhs) const {
  return *this < rhs || *this == rhs;
}

template <IndexOrder Order, std::size_t N>
bool InMemoryLabelPropertyIndex::BasicEntry<Order, N>::operator<=(std::span<PropertyValue const> rhs) const {
  return *this < rhs || *this == rhs;
}

inline void TryInsertLabelPropertiesIndex(Vertex &vertex, LabelId label, PropertiesPermutationHelper const &props,
                                          auto &&index_accessor, ProgressCallback const &on_progress) {
  // observe regardless
  if (on_progress) on_progress();

  if (vertex.deleted() || !std::ranges::contains(vertex.labels, label)) {
    return;
  }

  using EntryT = typename std::remove_cvref_t<decltype(index_accessor)>::value_type;
  auto values = BuildEntryValues<EntryT>(props, vertex.properties);
  if (!values) return;

  // Using 0 as a timestamp is fine because the index is created at timestamp x
  // and any query using the index will be > x.
  index_accessor.insert({std::move(*values), &vertex, 0});
}

inline void TryInsertLabelPropertiesIndex(Vertex &vertex, LabelId label, PropertiesPermutationHelper const &props,
                                          auto &&index_accessor, ProgressCallback const &on_progress,
                                          Transaction const &tx) {
  // observe regardless
  if (on_progress) on_progress();

  bool exists = true;
  bool deleted = false;
  Delta *delta = nullptr;
  bool has_label = false;
  std::vector<PropertyValue> properties;
  {
    auto guard = std::shared_lock{vertex.lock};
    deleted = vertex.deleted();
    delta = vertex.delta();
    has_label = std::ranges::contains(vertex.labels, label);
    properties = props.Extract(vertex.properties);

    // If vertex has non-sequential deltas, hold lock while applying them
    if (!vertex.has_uncommitted_non_sequential_deltas()) {
      guard.unlock();
    }

    // Create and drop index will always use snapshot isolation
    if (delta) {
      ApplyDeltasForRead(&tx, delta, View::OLD, [&](const Delta &delta) {
        // clang-format off
        DeltaDispatch(delta, utils::ChainedOverloaded{
          Exists_ActionMethod(exists),
          Deleted_ActionMethod(deleted),
          HasLabel_ActionMethod(has_label, label),
          PropertyValuesUpdate_ActionMethod(props, properties)
        });
        // clang-format on
      });
    }
  }
  if (!exists || deleted || !has_label) {
    return;
  }

  // If extracted values are all null, then no index entry required
  if (r::all_of(properties, [](auto const &each) { return each.IsNull(); })) {
    return;
  }

  index_accessor.insert({props.ApplyPermutation(std::move(properties)), &vertex, tx.start_timestamp});
}

bool InMemoryLabelPropertyIndex::CreateIndexOnePass(
    LabelId label, PropertiesPaths const &properties, utils::SkipListDb<Vertex>::Accessor vertices,
    const std::optional<durability::ParallelizedSchemaCreationInfo> &parallel_exec_info,
    ActiveIndicesUpdater const &updater, NameIdMapper *name_id_mapper, ProgressCallback const &on_progress,
    IndexOrder order) {
  auto res = RegisterIndex(label, properties, updater, name_id_mapper, order);
  if (!res) return false;
  auto res2 = PopulateIndex(label, properties, std::move(vertices), parallel_exec_info, updater, on_progress, order);
  if (!res2) {
    MG_ASSERT(false,
              "CreateIndexOnePass never cancels: population only fails via a cancel check, and this entry point "
              "passes none. The trailing callback reports progress and cannot stop the build.");
  }
  return PublishIndex(label, properties, 0, order);
}

namespace {
// Applies f to the IndividualIndex inside an index-pointer variant, hiding the
// visit-and-dereference repeated at each deref site.
template <typename Variant, typename F>
decltype(auto) WithIndex(Variant &&variant, F &&f) {
  return std::visit([&](auto &&ptr) -> decltype(auto) { return f(*ptr); }, std::forward<Variant>(variant));
}

// Single source of truth for the arity -> entry-type policy: arity 1 and 2 are
// array-backed, anything else the dynamic vector-backed alternative. Adding an
// arity is a one-line change here.
template <IndexOrder Order, typename F>
decltype(auto) DispatchByArity(std::size_t arity, F &&f) {
  if (arity == 1) return f.template operator()<InMemoryLabelPropertyIndex::BasicEntry<Order, 1>>();
  if (arity == 2) return f.template operator()<InMemoryLabelPropertyIndex::BasicEntry<Order, 2>>();
  return f.template operator()<InMemoryLabelPropertyIndex::BasicEntry<Order, std::dynamic_extent>>();
}

// Lifts a runtime sort order to the same value as a compile-time template argument.
template <typename F>
decltype(auto) DispatchByOrder(IndexOrder order, F &&f) {
  if (order == IndexOrder::ASC) return std::forward<F>(f).template operator()<IndexOrder::ASC>();
  return std::forward<F>(f).template operator()<IndexOrder::DESC>();
}

// Lifts the sort order and arity together to the concrete entry type.
template <typename F>
decltype(auto) DispatchByEntry(IndexOrder order, std::size_t arity, F &&f) {
  return DispatchByOrder(order, [&]<IndexOrder Order>() -> decltype(auto) { return DispatchByArity<Order>(arity, f); });
}

template <IndexOrder Order>
auto MakeIndexVariant(std::size_t arity, PropertiesPermutationHelper helper)
    -> InMemoryLabelPropertyIndex::IndexPtrVariant<Order> {
  return DispatchByArity<Order>(arity, [&]<typename E>() -> InMemoryLabelPropertyIndex::IndexPtrVariant<Order> {
    return std::make_shared<InMemoryLabelPropertyIndex::IndividualIndex<E>>(std::move(helper));
  });
}

// Inserts a new index into indices_map, updates the all_indices tracking list,
// and populates the reverse lookup. Returns false if the index already exists.
// Caller must hold the all_indices_ lock when passing all_indexes.
template <IndexOrder Order, typename IndicesMap, typename AllIndicesVec, typename ReverseLookup>
bool RegisterIntoIndicesMap(IndicesMap &indices_map, AllIndicesVec &all_indexes, ReverseLookup &reverse_lookup,
                            LabelId label, PropertiesPaths const &properties, NameIdMapper *name_id_mapper) {
  auto [it1, _] = indices_map.try_emplace(label);
  auto &properties_map = it1->second;
  if (properties_map.find(properties) != properties_map.end()) {
    return false;
  }
  auto helper = name_id_mapper != nullptr
                    ? PropertiesPermutationHelper{properties, *name_id_mapper}
                    : PropertiesPermutationHelper{properties, PropertiesPermutationHelper::WithoutNames{}};
  auto [it3, _2] = properties_map.emplace(properties, MakeIndexVariant<Order>(properties.size(), std::move(helper)));
  auto new_all_indexes = *all_indexes;
  new_all_indexes.emplace_back(it3->second, label, properties);
  using Vec = std::decay_t<decltype(*all_indexes)>;
  all_indexes = std::make_shared<Vec>(std::move(new_all_indexes));
  using EntryDetailT = typename ReverseLookup::mapped_type::mapped_type;
  auto const de = EntryDetailT{&it3->first, &it3->second};
  for (auto &&property_path : properties) {
    reverse_lookup[property_path[0]].insert({label, de});
  }
  return true;
}
}  // namespace

bool InMemoryLabelPropertyIndex::RegisterIndex(LabelId label, PropertiesPaths const &properties,
                                               ActiveIndicesUpdater const &updater, NameIdMapper *name_id_mapper,
                                               IndexOrder order) {
  return index_.WithLock([&](std::shared_ptr<const IndexContainer> &index) {
    auto new_index = std::make_shared<IndexContainer>(*index);

    const bool registered = all_indices_.WithLock([&](AllIndicesData &data) {
      return DispatchByOrder(order, [&]<IndexOrder Order>() {
        return RegisterIntoIndicesMap<Order>(new_index->Indices<Order>(),
                                             data.Entries<Order>(),
                                             new_index->ReverseLookup<Order>(),
                                             label,
                                             properties,
                                             name_id_mapper);
      });
    });
    if (!registered) return false;

    index = std::move(new_index);
    updater(std::make_shared<ActiveIndices>(index));
    return true;
  });
}

auto InMemoryLabelPropertyIndex::PopulateIndex(
    LabelId label, PropertiesPaths const &properties, utils::SkipListDb<Vertex>::Accessor vertices,
    const std::optional<durability::ParallelizedSchemaCreationInfo> &parallel_exec_info,
    ActiveIndicesUpdater const &updater, ProgressCallback const &on_progress, IndexOrder order, Transaction const *tx,
    CheckCancelFunction cancel_check) -> std::expected<void, IndexPopulateError> {
  auto populate = [&](auto index) {
    if (!index) {
      MG_ASSERT(false, "It should not be possible to remove the index before populating it.");
    }

    spdlog::trace("Vertices size when creating index: {}", vertices.size());

    auto const accessor_factory = [&] { return index->skiplist.access(); };

    if (tx) {
      auto const insert_function = [&](Vertex &vertex, auto &index_accessor) {
        TryInsertLabelPropertiesIndex(vertex, label, index->permutations_helper, index_accessor, on_progress, *tx);
      };
      PopulateIndexDispatch(vertices, accessor_factory, insert_function, std::move(cancel_check), parallel_exec_info);
    } else {
      auto const insert_function = [&](Vertex &vertex, auto &index_accessor) {
        TryInsertLabelPropertiesIndex(vertex, label, index->permutations_helper, index_accessor, on_progress);
      };
      PopulateIndexDispatch(vertices, accessor_factory, insert_function, std::move(cancel_check), parallel_exec_info);
    }
  };

  auto const populate_for = [&]<typename E>() { populate(GetIndividualIndex<E>(label, properties)); };
  try {
    DispatchByEntry(order, properties.size(), populate_for);
  } catch (const PopulateCancel &) {
    std::ignore = DropIndex(label, properties, updater, order);
    return std::unexpected{IndexPopulateError::Cancellation};
  } catch (const utils::OutOfMemoryException &) {
    std::ignore = DropIndex(label, properties, updater, order);
    throw;
  }

  return {};
}

bool InMemoryLabelPropertyIndex::PublishIndex(LabelId label, PropertiesPaths const &properties,
                                              uint64_t commit_timestamp, IndexOrder order) {
  auto publish = [&](auto const &index) {
    if (!index) return false;
    index->Publish(commit_timestamp, gauge_);
    return true;
  };
  auto const publish_for = [&]<typename E>() { return publish(GetIndividualIndex<E>(label, properties)); };
  return DispatchByEntry(order, properties.size(), publish_for);
}

template <typename EntryT>
void InMemoryLabelPropertyIndex::IndividualIndex<EntryT>::Publish(uint64_t commit_timestamp,
                                                                  metrics::GaugeHandle gauge) {
  status.Commit(commit_timestamp);
  gauge_ = metrics::ScopedGauge{gauge.gauge};
}

template <typename EntryT>
auto InMemoryLabelPropertyIndex::GetIndividualIndex(LabelId const &label, PropertiesPaths const &properties) const
    -> std::shared_ptr<IndividualIndex<EntryT>> {
  return index_.WithReadLock(
      [&](std::shared_ptr<IndexContainer const> const &index) -> std::shared_ptr<IndividualIndex<EntryT>> {
        auto const &indices_map = [&]() -> auto const & {
          if constexpr (EntryT::kOrder == IndexOrder::DESC) {
            return index->desc_indices_;
          } else {
            return index->asc_indices_;
          }
        }();
        auto it1 = indices_map.find(label);
        if (it1 == indices_map.cend()) [[unlikely]]
          return {};
        auto &properties_map = it1->second;
        auto it2 = properties_map.find(properties);
        if (it2 == properties_map.cend()) [[unlikely]]
          return {};
        if (auto const *ptr = std::get_if<std::shared_ptr<IndividualIndex<EntryT>>>(&it2->second)) {
          return *ptr;
        }
        return {};
      });
}

void InMemoryLabelPropertyIndex::ActiveIndices::UpdateOnAddLabel(LabelId added_label, Vertex *vertex_after_update,
                                                                 const Transaction &tx) {
  // Decoded on first use: extracting the ids walks the whole property store, and a label
  // with no index on it never reaches the filter below.
  auto prop_ids = std::optional<std::vector<PropertyId>>{};

  auto const relevant_index = [&](auto &&each) {
    auto &[index_props, _] = each;
    if (!prop_ids) prop_ids = vertex_after_update->properties.ExtractPropertyIds();
    auto vector_has_property = [&](PropertyId index_prop) { return r::binary_search(*prop_ids, index_prop); };
    return r::any_of(index_props[0], vector_has_property);
  };

  auto const insert_into = [&](auto &indices_map) {
    auto const it = indices_map.find(added_label);
    if (it == indices_map.cend()) return;
    for (auto &[props, index_variant] : it->second | rv::filter(relevant_index)) {
      WithIndex(index_variant, [&](auto &index) {
        using EntryT = typename std::decay_t<decltype(index)>::EntryType;
        auto values = BuildEntryValues<EntryT>(index.permutations_helper, vertex_after_update->properties);
        if (!values) return;
        auto acc = index.skiplist.access();
        acc.insert({std::move(*values), vertex_after_update, tx.start_timestamp});
      });
    }
  };

  index_container_->ForEachIndicesMap(insert_into);
}

void InMemoryLabelPropertyIndex::ActiveIndices::UpdateOnRemoveLabel(LabelId removed_label, Vertex *vertex_before_update,
                                                                    const Transaction &tx) {
  // In transactional mode the stale entry is reclaimed by CollectGarbage's
  // skiplist-cleanup sweep once oldest_active_start_timestamp advances past
  // the removal. In IN_MEMORY_ANALYTICAL no MVCC reader could observe it, and
  // that sweep is gated on vertex deletions — so reclaim eagerly here.
  if (tx.storage_mode != StorageMode::IN_MEMORY_ANALYTICAL) return;

  // Decoded on first use; see UpdateOnAddLabel.
  auto prop_ids = std::optional<std::vector<PropertyId>>{};

  auto const relevant_index = [&](auto &&each) {
    auto &[index_props, _] = each;
    if (!prop_ids) prop_ids = vertex_before_update->properties.ExtractPropertyIds();
    auto vector_has_property = [&](PropertyId index_prop) { return r::binary_search(*prop_ids, index_prop); };
    return r::any_of(index_props[0], vector_has_property);
  };

  auto const remove_from = [&](auto &indices_map) {
    auto const it = indices_map.find(removed_label);
    if (it == indices_map.cend()) return;
    for (auto &[props, index_variant] : it->second | rv::filter(relevant_index)) {
      WithIndex(index_variant, [&](auto &index) {
        auto values = index.permutations_helper.Extract(vertex_before_update->properties);
        if (!AnyNonNull(values)) return;
        auto acc = index.skiplist.access();
        EraseEntriesAtKey(acc, index.permutations_helper.ApplyPermutation(std::move(values)), vertex_before_update);
      });
    }
  };

  index_container_->ForEachIndicesMap(remove_from);
}

void InMemoryLabelPropertyIndex::ActiveIndices::UpdateOnSetProperty(PropertyId property, const PropertyValue &old_value,
                                                                    const PropertyValue & /*new_value*/, Vertex *vertex,
                                                                    const Transaction &tx) {
  auto const has_label = [&](auto &&each) { return r::contains(vertex->labels, each.first); };

  // IN_MEMORY_ANALYTICAL has no MVCC visibility to preserve, so reclaim the
  // stale entry eagerly. CollectGarbage's sweep is gated on vertex deletions
  // and never runs for a pure property overwrite.
  const bool analytical = tx.storage_mode == StorageMode::IN_MEMORY_ANALYTICAL;

  auto const update_from_reverse_lookup = [&](auto &reverse_lookup) {
    auto const it = reverse_lookup.find(property);
    if (it == reverse_lookup.end()) return;

    auto const has_property = [&](auto &&each) {
      auto &ids = *std::get<PropertiesPaths const *>(each.second);
      return r::find_if(ids, [&](auto &&path) { return path[0] == property; }) != ids.cend();
    };
    auto const relevant_index = [&](auto &&each) { return has_label(each) && has_property(each); };

    for (auto &lookup : it->second | rv::filter(relevant_index)) {
      auto &[property_ids, index_variant] = lookup.second;
      WithIndex(*index_variant, [&](auto &index) {
        using EntryT = typename std::decay_t<decltype(index)>::EntryType;
        auto const &helper = index.permutations_helper;

        // Defer accessor construction (an AllocateId / ReleaseId pair) until we
        // know we'll touch the skiplist. The all-null overwrite path skips it.
        using AccT = decltype(index.skiplist.access());
        std::optional<AccT> acc;
        auto with_acc = [&]() -> AccT & {
          if (!acc) acc.emplace(index.skiplist.access());
          return *acc;
        };

        if (analytical) [[unlikely]] {
          // Erase the pre-update entry. This rebuilds the old key as a vector
          // (the key-from-value path), kept separate from the hot insert below.
          auto old_values = helper.Extract(vertex->properties);
          helper.Update(property, old_value, old_values);
          if (AnyNonNull(old_values)) {
            EraseEntriesAtKey(with_acc(), helper.ApplyPermutation(std::move(old_values)), vertex);
          }
        }

        if (auto values = BuildEntryValues<EntryT>(helper, vertex->properties); values) {
          with_acc().insert({std::move(*values), vertex, tx.start_timestamp});
        }
      });
    }
  };

  index_container_->ForEachReverseLookup(update_from_reverse_lookup);
}

namespace {
// Helper to drop an index from a specific indices map and reverse lookup.
// Returns true if the index was found and dropped.
template <typename IndicesMap, typename ReverseLookup>
bool DropFromIndicesMap(IndicesMap &indices_map_for_label, ReverseLookup &reverse_lookup,
                        std::vector<PropertyPath> const &properties, LabelId label) {
  auto properties_it = indices_map_for_label.find(properties);
  if (properties_it == indices_map_for_label.end()) return false;

  // Erase the reverse lookup before removing the index entry
  for (auto const &prop_selector : properties) {
    auto property_it = reverse_lookup.find(prop_selector[0]);
    if (property_it == reverse_lookup.cend()) continue;
    auto &label_map = property_it->second;
    auto [entry_it, entries_end] = label_map.equal_range(label);
    while (entry_it != entries_end) {
      auto const &[props_key_ptr, _] = entry_it->second;
      if (props_key_ptr == &properties_it->first) {
        entry_it = label_map.erase(entry_it);
      } else {
        ++entry_it;
      }
    }
    if (label_map.empty()) {
      reverse_lookup.erase(property_it);
    }
  }

  indices_map_for_label.erase(properties_it);
  return true;
}
}  // namespace

namespace {
// Drops the index for (label, properties) from indices_map + reverse_lookup.
// Also erases the label key from indices_map if it becomes empty.
// Returns true if the index was found and dropped.
template <typename IndicesMap, typename ReverseLookup>
bool DropFromOrder(IndicesMap &indices_map, ReverseLookup &reverse_lookup, LabelId label,
                   std::vector<PropertyPath> const &properties) {
  auto label_it = indices_map.find(label);
  if (label_it == indices_map.end()) return false;
  auto &properties_map = label_it->second;
  const bool ok = DropFromIndicesMap(properties_map, reverse_lookup, properties, label);
  if (ok && properties_map.empty()) {
    indices_map.erase(label_it);
  }
  return ok;
}
}  // namespace

void InMemoryLabelPropertyIndex::CleanupStatsForDrop(IndexContainer const &new_index, LabelId label,
                                                     std::vector<PropertyPath> const &properties) {
  auto const make_props_subspan = [&](std::size_t length) {
    return std::span{properties.cbegin(), properties.cbegin() + static_cast<std::ptrdiff_t>(length + 1)};
  };
  auto const count_prefix_usage = [&](auto &label_indices, std::size_t prefix_len) -> std::size_t {
    auto const prefix = make_props_subspan(prefix_len);
    return ranges::count_if(label_indices, [&](auto &&each) {
      auto &&[index_properties, _] = each;
      return ranges::starts_with(index_properties, prefix);
    });
  };

  auto stats_ptr = stats_.Lock();
  auto it1 = stats_ptr->find(label);
  if (it1 == stats_ptr->end()) return;

  auto &stats_properties_map = it1->second;
  for (std::size_t prefix_len = 0; prefix_len < properties.size(); ++prefix_len) {
    std::size_t total_usage = 0;
    if (auto ait = new_index.asc_indices_.find(label); ait != new_index.asc_indices_.end()) {
      total_usage += count_prefix_usage(ait->second, prefix_len);
    }
    if (auto dit = new_index.desc_indices_.find(label); dit != new_index.desc_indices_.end()) {
      total_usage += count_prefix_usage(dit->second, prefix_len);
    }
    if (total_usage != 0) continue;

    auto it2 = stats_properties_map.find(make_props_subspan(prefix_len));
    if (it2 == stats_properties_map.end()) continue;
    stats_properties_map.erase(it2);
    if (stats_properties_map.empty()) {
      stats_ptr->erase(it1);
      break;
    }
  }
}

auto InMemoryLabelPropertyIndex::OrdersPresent(LabelId label, std::vector<PropertyPath> const &properties,
                                               std::optional<IndexOrder> order) const -> DropResult {
  return index_.WithReadLock([&](std::shared_ptr<IndexContainer const> const &index) -> DropResult {
    bool const try_asc = !order || *order == IndexOrder::ASC;
    bool const try_desc = !order || *order == IndexOrder::DESC;
    auto const present = [&](auto const &per_label) {
      auto const lit = per_label.find(label);
      return lit != per_label.end() && lit->second.find(properties) != lit->second.end();
    };
    return {.dropped_asc = try_asc && present(index->asc_indices_),
            .dropped_desc = try_desc && present(index->desc_indices_)};
  });
}

auto InMemoryLabelPropertyIndex::DropIndex(LabelId label, std::vector<PropertyPath> const &properties,
                                           ActiveIndicesUpdater const &updater, std::optional<IndexOrder> order)
    -> DropResult {
  auto result = index_.WithLock([&](std::shared_ptr<IndexContainer const> &index) -> DropResult {
    bool const try_asc = !order || *order == IndexOrder::ASC;
    bool const try_desc = !order || *order == IndexOrder::DESC;

    auto new_index = std::make_shared<IndexContainer>(*index);
    bool const dropped_asc =
        try_asc && DropFromOrder(new_index->asc_indices_, new_index->asc_reverse_lookup_, label, properties);
    bool const dropped_desc =
        try_desc && DropFromOrder(new_index->desc_indices_, new_index->desc_reverse_lookup_, label, properties);
    if (!dropped_asc && !dropped_desc) return {};

    updater(std::make_shared<ActiveIndices>(new_index));
    CleanupStatsForDrop(*new_index, label, properties);
    index = std::move(new_index);
    return {.dropped_asc = dropped_asc, .dropped_desc = dropped_desc};
  });
  CleanupAllIndices();
  return result;
}

bool InMemoryLabelPropertyIndex::ActiveIndices::IndexExists(LabelId label,
                                                            std::span<PropertyPath const> properties) const {
  auto check = [&](auto &indices_map) {
    auto it = indices_map.find(label);
    if (it != indices_map.end()) {
      auto it2 = it->second.find(properties);
      return it2 != it->second.end();
    }
    return false;
  };
  return check(index_container_->asc_indices_) || check(index_container_->desc_indices_);
}

bool InMemoryLabelPropertyIndex::ActiveIndices::IndexReady(LabelId label,
                                                           std::span<PropertyPath const> properties) const {
  auto check = [&](auto &indices_map) {
    auto it = indices_map.find(label);
    if (it != indices_map.end()) {
      auto it2 = it->second.find(properties);
      if (it2 != it->second.end()) {
        return WithIndex(it2->second, [](auto const &index) { return index.status.IsReady(); });
      }
    }
    return false;
  };
  return check(index_container_->asc_indices_) || check(index_container_->desc_indices_);
}

auto InMemoryLabelPropertyIndex::ActiveIndices::RelevantLabelPropertiesIndicesInfo(
    std::span<LabelId const> labels, std::span<PropertyPath const> properties) const
    -> std::vector<LabelPropertiesIndicesInfo> {
  auto res = std::vector<LabelPropertiesIndicesInfo>{};
  auto ppos_indices = rv::iota(size_t{}, properties.size()) | r::to<std::vector>();
  auto properties_vec = properties | ranges::to_vector;

  // For each index with a matching label, this computes the position of the
  // index's composite property keys within the given properties, where
  // -1 is used as a sentinel to indicate that the property isn't found in the
  // given properties vector.
  //
  // For example, having the following two indices:
  //   - :L1(a, b, c) and :L1(b, c, d)
  //
  // Scenario 1:
  //   Input:
  //     - labels = [:L1] (at position 0)
  //     - properties = [b, c, e]
  //   Expected output (property position vectors):
  //     - For properties (a, b, c): [-1, 0, 1]   // a not found, b at pos 0, c at pos 1
  //     - For properties (b, c, d): [0, 1, -1]   // b at pos 0, c at pos 1, d not found
  //
  // Scenario 2:
  //   Input:
  //     - properties = [c, b]
  //   Expected output (property position vectors):
  //     - For properties (a, b, c): [-1, 1, 0]   // a not found, b at pos 1, c at pos 0
  //     - For properties (b, c, d): [1, 0, -1]   // b at pos 1, c at pos 0, d not found

  r::sort(rv::zip(properties_vec, ppos_indices), std::less{}, [](auto const &val) -> PropertyPath const & {
    return std::get<0>(val);
  });

  auto const collect_from = [&](auto &indices_map, IndexOrder order) {
    for (auto [l_pos, label] : ranges::views::enumerate(labels)) {
      auto it = indices_map.find(label);
      if (it == indices_map.end()) continue;

      for (const auto &[nested_props, index_variant] : it->second) {
        if (!WithIndex(index_variant, [](auto const &index) { return index.status.IsReady(); })) continue;

        bool has_matching_property = false;
        auto positions = std::vector<int64_t>();
        for (auto const &prop_path : nested_props) {
          auto it = r::lower_bound(properties_vec, prop_path);
          if (it != properties_vec.end() && *it == prop_path) {
            auto distance = std::distance(properties_vec.begin(), it);
            positions.emplace_back(static_cast<int64_t>(ppos_indices[distance]));
            has_matching_property = true;
          } else {
            positions.emplace_back(-1);
          }
        }
        if (has_matching_property) {
          auto &info = res.emplace_back(l_pos, std::move(positions), label, nested_props);
          info.order_ = order;
        }
      }
    }
  };

  collect_from(index_container_->asc_indices_, IndexOrder::ASC);
  collect_from(index_container_->desc_indices_, IndexOrder::DESC);

  return res;
}

auto InMemoryLabelPropertyIndex::ActiveIndices::ListIndicesImpl(uint64_t start_timestamp,
                                                                std::optional<IndexOrder> order) const
    -> std::vector<LabelPropertyIndexEntry> {
  std::vector<LabelPropertyIndexEntry> ret;
  auto const count_from = [](auto &indices_map) {
    return r::fold_left(
        indices_map, size_t{}, [](auto sum, auto const &label_map) { return sum + label_map.second.size(); });
  };
  auto const collect_from = [&](auto const &indices_map, IndexOrder o) {
    for (auto const &[label, indices] : indices_map) {
      for (auto const &[props, index_variant] : indices) {
        if (WithIndex(index_variant, [&](auto const &index) { return index.status.IsVisible(start_timestamp); })) {
          ret.emplace_back(label, props, o);
        }
      }
    }
  };
  bool const include_asc = !order || *order == IndexOrder::ASC;
  bool const include_desc = !order || *order == IndexOrder::DESC;
  ret.reserve((include_asc ? count_from(index_container_->asc_indices_) : 0) +
              (include_desc ? count_from(index_container_->desc_indices_) : 0));
  if (include_asc) collect_from(index_container_->asc_indices_, IndexOrder::ASC);
  if (include_desc) collect_from(index_container_->desc_indices_, IndexOrder::DESC);
  return ret;
}

uint64_t InMemoryLabelPropertyIndex::RemoveObsoleteEntries(Storage *storage, uint64_t oldest_active_start_timestamp,
                                                           std::stop_token token, IndexArming const &arming) {
  auto maybe_stop = utils::ResettableCounter(2048);

  CleanupAllIndices();

  auto const preserve_recent_entries = SweepPreservesRecentEntries(storage->GetStorageMode());

  uint64_t swept = 0;
  auto const remove_from = [&](auto const &all_indexes) {
    swept += SweepArmedIndexes(
        arming,
        token,
        *all_indexes,
        [](auto const &all_entry) {
          return LabelPropertiesKey{.label = all_entry.label_, .properties = all_entry.properties_};
        },
        [&](auto const &all_entry) {
          auto const &label_id = all_entry.label_;
          auto const &property_paths = all_entry.properties_;
          bool const stop = WithIndex(all_entry.index_, [&](auto &index) -> bool {
            auto const &permutationHelper = index.permutations_helper;
            auto index_acc = index.skiplist.access();
            auto it = index_acc.begin();
            auto end_it = index_acc.end();
            if (it == end_it) return false;
            auto match_scratch = std::vector<bool>{};
            while (true) {
              if (maybe_stop() && token.stop_requested()) return true;

              auto next_it = it;
              ++next_it;

              const bool has_next = next_it != end_it;
              if (!preserve_recent_entries || it->timestamp < oldest_active_start_timestamp) {
                // Redundant only once the newer entry is visible to every reader; before that a reader
                // older than it sees neither.
                const bool redundant_duplicate =
                    has_next && it->vertex == next_it->vertex && it->values == next_it->values &&
                    (!preserve_recent_entries || next_it->timestamp < oldest_active_start_timestamp);
                if (redundant_duplicate || !AnyVersionHasLabelProperties(*it->vertex,
                                                                         label_id,
                                                                         property_paths,
                                                                         permutationHelper,
                                                                         it->values.as_view(),
                                                                         oldest_active_start_timestamp,
                                                                         match_scratch)) {
                  index_acc.remove(*it);
                }
              }
              if (!has_next) break;
              it = next_it;
            }
            return false;
          });
          return stop ? SweepOutcome::STOPPED : SweepOutcome::COMPLETED;
        });
  };

  auto data = all_indices_.ReadCopy();
  if (data.asc->empty() && data.desc->empty()) return 0;

  // Pin vertices_ while sweeping: the loop dereferences raw Vertex* the epoch GC could free.
  auto const vertex_pin = static_cast<InMemoryStorage const *>(storage)->MakeVertexPin();

  data.ForEach(remove_from);
  return swept;
}

template <typename EntryT>
InMemoryLabelPropertyIndex::Iterable<EntryT>::Iterator::Iterator(
    Iterable *self, typename utils::SkipListDb<EntryT>::Iterator index_iterator)
    : self_(self),
      index_iterator_(index_iterator),
      current_vertex_accessor_(nullptr, self_->storage_, nullptr),
      current_vertex_(nullptr) {
  AdvanceUntilValid();
}

template <typename EntryT>
typename InMemoryLabelPropertyIndex::Iterable<EntryT>::Iterator &
InMemoryLabelPropertyIndex::Iterable<EntryT>::Iterator::operator++() {
  ++index_iterator_;
  AdvanceUntilValid();
  return *this;
}

template <typename EntryT>
void InMemoryLabelPropertyIndex::Iterable<EntryT>::Iterator::AdvanceUntilValid() {
  constexpr bool is_desc = EntryT::kOrder == IndexOrder::DESC;
  auto const &predicates = self_->predicates_;

  for (;;) {
    auto const advance = AdvanceUntilValid_(index_iterator_,
                                            self_->index_accessor_.end(),
                                            current_vertex_,
                                            current_vertex_accessor_,
                                            self_->storage_,
                                            self_->transaction_,
                                            self_->view_,
                                            self_->label_,
                                            self_->lower_bound_,
                                            self_->upper_bound_,
                                            self_->permutation_helper_,
                                            self_->max_gid_,
                                            match_scratch_,
                                            predicates,
                                            /*use_cache=*/true,
                                            /*reverse_iteration=*/is_desc);

    if (advance.outcome != AdvanceOutcome::Rejected) break;

    // Every entry sharing values 0..rejected_at is rejected too, and those entries are adjacent.
    auto const shared = index_iterator_->values.as_view().prefix(advance.rejected_at + 1);

    // Seek only if the next entry is in the same run; for a one-entry run the step is cheaper.
    ++index_iterator_;
    if (index_iterator_ != self_->index_accessor_.end() && *index_iterator_ == shared) {
      index_iterator_ = self_->index_accessor_.find_greater(shared);
    }
    current_vertex_ = nullptr;
  }
}

template <typename EntryT>
InMemoryLabelPropertyIndex::Iterable<EntryT>::Iterable(typename utils::SkipListDb<EntryT>::Accessor index_accessor,
                                                       utils::SkipListDb<Vertex>::ConstAccessor vertices_accessor,
                                                       LabelId label, PropertiesPaths const *properties,
                                                       PropertiesPermutationHelper const *permutation_helper,
                                                       std::span<PropertyValueRange const> ranges, View view,
                                                       Storage *storage, Transaction *transaction, Gid max_gid)
    : pin_accessor_(std::move(vertices_accessor)),
      index_accessor_(std::move(index_accessor)),
      label_(label),
      properties_(properties),
      permutation_helper_{permutation_helper},
      view_(view),
      storage_(storage),
      transaction_(transaction),
      max_gid_(max_gid) {
  bounds_valid_ = ValidateBounds(ranges, lower_bound_, upper_bound_);  // NOLINT
  predicates_.reserve(ranges.size());
  for (auto const &range : ranges) predicates_.push_back(range.GetValuePredicate());
}

template <typename EntryT>
typename InMemoryLabelPropertyIndex::Iterable<EntryT>::Iterator InMemoryLabelPropertyIndex::Iterable<EntryT>::begin() {
  if (!bounds_valid_) return {this, index_accessor_.end()};
  auto index_iterator = index_accessor_.begin();
  // A DESC index runs from high to low values, so it starts at the upper bound.
  auto const start = EntryT::kOrder == IndexOrder::DESC ? SeekBound(upper_bound_, kLargestProperty)
                                                        : SeekBound(lower_bound_, kSmallestProperty);
  if (start) {
    index_iterator = start->IsExclusive() ? index_accessor_.find_greater(start->value())
                                          : index_accessor_.find_equal_or_greater(start->value());
  }
  return {this, index_iterator};
}

template <typename EntryT>
typename InMemoryLabelPropertyIndex::Iterable<EntryT>::Iterator InMemoryLabelPropertyIndex::Iterable<EntryT>::end() {
  return {this, index_accessor_.end()};
}

uint64_t InMemoryLabelPropertyIndex::ActiveIndices::ApproximateVertexCount(
    LabelId label, std::span<PropertyPath const> properties) const {
  auto result = WithFoundIndex(label, properties, [](auto &index) -> uint64_t { return index.skiplist.size(); });
  DMG_ASSERT(
      result, "Index for label {} and properties {} doesn't exist", label.AsUint(), JoinPropertiesAsString(properties));
  return *result;
}

uint64_t InMemoryLabelPropertyIndex::ActiveIndices::ApproximateVertexCount(
    LabelId label, std::span<PropertyPath const> properties, std::span<PropertyValue const> values) const {
  auto result = WithFoundIndex(label, properties, [&](auto &index) -> uint64_t {
    auto acc = index.skiplist.access();
    if (!ranges::all_of(values, [](auto &&prop) { return prop.IsNull(); })) {
      // NOLINTNEXTLINE(bugprone-narrowing-conversions,cppcoreguidelines-narrowing-conversions)
      const std::vector v(values.begin(), values.end());
      return acc.estimate_count(v, utils::SkipListLayerForCountEstimation(acc.size()));
    }
    // An entry with all values being `Null` won't ever appear in the index,
    // because it indicates that the properties shouldn't exist. Instead, this
    // is used as an indicator to estimate the average number of equal elements in
    // the list (for any given value).
    return acc.estimate_average_number_of_equals(
        [](const auto &first, const auto &second) { return first.values == second.values; },
        // NOLINTNEXTLINE(bugprone-narrowing-conversions,cppcoreguidelines-narrowing-conversions)
        utils::SkipListLayerForAverageEqualsEstimation(acc.size()));
  });
  DMG_ASSERT(
      result, "Index for label {} and properties {} doesn't exist", label.AsUint(), JoinPropertiesAsString(properties));
  return *result;
}

uint64_t InMemoryLabelPropertyIndex::ActiveIndices::ApproximateVertexCount(
    LabelId label, std::span<PropertyPath const> properties, std::span<PropertyValueRange const> bounds) const {
  return EstimateIndexScan(label, properties, bounds).rows;
}

auto InMemoryLabelPropertyIndex::ActiveIndices::EstimateIndexScan(LabelId label,
                                                                  std::span<PropertyPath const> properties,
                                                                  std::span<PropertyValueRange const> bounds) const
    -> IndexScanEstimate {
  auto result = WithFoundIndex(label, properties, [&](auto &index) -> IndexScanEstimate {
    std::vector<std::optional<utils::Bound<PropertyValue>>> lower;
    std::vector<std::optional<utils::Bound<PropertyValue>>> upper;
    if (!ValidateBounds(bounds, lower, upper)) return IndexScanEstimate{.rows = 0, .entries = 0};
    // A DESC index runs from high to low values, so it starts at the upper bound.
    constexpr bool kDesc = std::remove_cvref_t<decltype(index)>::EntryType::kOrder == IndexOrder::DESC;
    auto const begin_bound = kDesc ? SeekBound(upper, kLargestProperty) : SeekBound(lower, kSmallestProperty);
    auto const end_bound = kDesc ? SeekBound(lower, kSmallestProperty) : SeekBound(upper, kLargestProperty);
    // The scan's bound check; the estimate ignores value predicates and visibility. The walk stays inside the seek
    // range, so the slots that range already decides are not compared again on every entry.
    auto const guaranteed = SeekGuaranteedPrefix(lower, upper);
    auto const accepts = [&](auto const &entry) { return IsEntryWithinBounds(lower, upper, entry.values, guaranteed); };
    auto acc = index.skiplist.access();
    auto const count = acc.estimate_filtered_range_count(begin_bound, end_bound, accepts);
    auto const entries_held = acc.size();
    // A row cannot come from an entry the scan never walked, so the work is at least the rows.
    auto const rows = RowsFromCount(count, entries_held);
    return IndexScanEstimate{.rows = rows, .entries = std::max(rows, std::min(count.range_estimate(), entries_held))};
  });
  DMG_ASSERT(
      result, "Index for label {} and properties {} doesn't exist", label.AsUint(), JoinPropertiesAsString(properties));
  return *result;
}

std::vector<std::pair<LabelId, std::vector<PropertyPath>>> InMemoryLabelPropertyIndex::ClearIndexStats() {
  std::vector<std::pair<LabelId, std::vector<PropertyPath>>> deleted_indexes;
  auto locked_stats = stats_.Lock();

  auto const num_stats =
      std::accumulate(locked_stats->cbegin(), locked_stats->cend(), size_t{}, [](auto sum, auto const &label_map) {
        return sum + label_map.second.size();
      });

  deleted_indexes.reserve(num_stats);

  for (auto &[label, properties_indices_stats] : *locked_stats) {
    for (auto const &properties : properties_indices_stats | rv::keys) {
      deleted_indexes.emplace_back(label, properties);
    }
  }

  locked_stats->clear();

  return deleted_indexes;
}

// TODO(composite-index) Seems suspicious to me that this deletes all stats
// based on the just the label. Why do properties not matter?
std::vector<std::pair<LabelId, std::vector<PropertyPath>>> InMemoryLabelPropertyIndex::DeleteIndexStats(
    const storage::LabelId &label) {
  std::vector<std::pair<LabelId, std::vector<PropertyPath>>> deleted_indexes;
  auto locked_stats = stats_.Lock();

  auto const it = locked_stats->find(label);
  if (it == locked_stats->cend()) {
    return {};
  }
  for (auto const &properties : it->second | rv::keys) {
    deleted_indexes.emplace_back(label, properties);
  }
  locked_stats->erase(it);
  return deleted_indexes;
}

void InMemoryLabelPropertyIndex::SetIndexStats(storage::LabelId label,
                                               std::span<storage::PropertyPath const> properties,
                                               storage::LabelPropertyIndexStats const &stats) {
  auto locked_stats = stats_.Lock();
  auto &inner_map = (*locked_stats)[label];
  auto it = inner_map.find(properties);
  if (it == inner_map.end()) {
    auto [it2, _] = inner_map.emplace(std::vector(properties.begin(), properties.end()), LabelPropertyIndexStats{});
    it = it2;
  }
  it->second = stats;
}

std::optional<storage::LabelPropertyIndexStats> InMemoryLabelPropertyIndex::GetIndexStats(
    const std::pair<storage::LabelId, std::span<storage::PropertyPath const>> &key) const {
  auto locked_stats = stats_.ReadLock();
  if (auto it = locked_stats->find(key.first); it != locked_stats->end()) {
    if (auto it2 = it->second.find(key.second); it2 != it->second.end()) {
      return it2->second;
    }
  }
  return std::nullopt;
}

void InMemoryLabelPropertyIndex::RunGC() {
  CleanupAllIndices();

  auto const run_gc = [](auto const &all_indexes) {
    for (auto &all_entry : *all_indexes) {
      WithIndex(all_entry.index_, [](auto &index) { index.skiplist.run_gc(); });
    }
  };
  auto data = all_indices_.ReadCopy();
  data.ForEach(run_gc);
}

namespace {
// Locates the (label, properties) entry in the right-ordered indices map and asserts existence.
// Returns the map iterator so callers can access the stored key (for stable pointer into the map).
template <typename IndicesMap>
auto FindIndexOrDie(IndicesMap const &indices_map, LabelId label, std::span<PropertyPath const> properties) {
  auto it = indices_map.find(label);
  DMG_ASSERT(it != indices_map.end(),
             "Index for label {} and properties {} doesn't exist",
             label.AsUint(),
             JoinPropertiesAsString(properties));
  auto it2 = it->second.find(properties);
  DMG_ASSERT(it2 != it->second.end(),
             "Index for label {} and properties {} doesn't exist",
             label.AsUint(),
             JoinPropertiesAsString(properties));
  return it2;
}
}  // namespace

template <typename EntryT>
auto InMemoryLabelPropertyIndex::ActiveIndices::Vertices(LabelId label, std::span<PropertyPath const> properties,
                                                         std::span<PropertyValueRange const> range, View view,
                                                         Storage *storage, Transaction *transaction)
    -> Iterable<EntryT> {
  auto vertices_acc = static_cast<InMemoryStorage const *>(storage)->vertices_.access();
  return Vertices<EntryT>(label, properties, range, std::move(vertices_acc), view, storage, transaction);
}

template <typename EntryT>
auto InMemoryLabelPropertyIndex::ActiveIndices::Vertices(LabelId label, std::span<PropertyPath const> properties,
                                                         std::span<PropertyValueRange const> range,
                                                         utils::SkipListDb<Vertex>::ConstAccessor vertices_acc,
                                                         View view, Storage *storage, Transaction *transaction)
    -> Iterable<EntryT> {
  auto it = FindIndexOrDie(IndicesMap<EntryT>(), label, properties);
  auto const &index_ptr = std::get<std::shared_ptr<IndividualIndex<EntryT>>>(it->second);
  const auto max_gid = Gid::FromUint(storage->vertex_id_.load(std::memory_order_acquire));
  return {index_ptr->skiplist.access(),
          std::move(vertices_acc),
          label,
          &it->first,
          &index_ptr->permutations_helper,
          range,
          view,
          storage,
          transaction,
          max_gid};
}

template <typename EntryT>
InMemoryLabelPropertyIndex::ChunkedIterable<EntryT> InMemoryLabelPropertyIndex::ActiveIndices::ChunkedVertices(
    LabelId label, std::span<PropertyPath const> properties, std::span<PropertyValueRange const> range,
    utils::SkipListDb<Vertex>::ConstAccessor vertices_acc, View view, Storage *storage, Transaction *transaction,
    size_t num_chunks) {
  auto it = FindIndexOrDie(IndicesMap<EntryT>(), label, properties);
  auto const &index_ptr = std::get<std::shared_ptr<IndividualIndex<EntryT>>>(it->second);
  const auto max_gid = Gid::FromUint(storage->vertex_id_.load(std::memory_order_acquire));
  return {index_ptr->skiplist.access(),
          std::move(vertices_acc),
          label,
          &it->first,
          &index_ptr->permutations_helper,
          range,
          view,
          storage,
          transaction,
          num_chunks,
          max_gid};
}

// NOLINTNEXTLINE(readability-convert-member-functions-to-static): `this` used via Vertices<E> in `build`.
auto InMemoryLabelPropertyIndex::ActiveIndices::Vertices(LabelId label, std::span<PropertyPath const> properties,
                                                         std::span<PropertyValueRange const> range, View view,
                                                         Storage *storage, Transaction *transaction, IndexOrder order)
    -> VerticesIterable {
  auto build = [&]<typename E>() -> VerticesIterable {
    return VerticesIterable(Vertices<E>(label, properties, range, view, storage, transaction));
  };
  return DispatchByEntry(order, properties.size(), build);
}

// NOLINTNEXTLINE(readability-convert-member-functions-to-static): `this` used via ChunkedVertices<E> in `build`.
auto InMemoryLabelPropertyIndex::ActiveIndices::ChunkedVertices(LabelId label, std::span<PropertyPath const> properties,
                                                                std::span<PropertyValueRange const> range,
                                                                utils::SkipListDb<Vertex>::ConstAccessor vertices_acc,
                                                                View view, Storage *storage, Transaction *transaction,
                                                                size_t num_chunks, IndexOrder order)
    -> VerticesChunkedIterable {
  auto build = [&]<typename E>() -> VerticesChunkedIterable {
    return VerticesChunkedIterable(
        ChunkedVertices<E>(label, properties, range, std::move(vertices_acc), view, storage, transaction, num_chunks));
  };
  return DispatchByEntry(order, properties.size(), build);
}

void InMemoryLabelPropertyIndex::DropGraphClearIndices() {
  index_.WithLock([](auto &idx) { idx = std::make_shared<IndexContainer>(); });
  stats_->clear();
  all_indices_.WithLock([](AllIndicesData &data) {
    data.ForEach([](auto &indices) {
      using Vec = std::decay_t<decltype(*indices)>;
      indices = std::make_shared<Vec>();
    });
  });
}

auto InMemoryLabelPropertyIndex::ActiveIndices::GetAbortProcessor() const -> LabelPropertyIndex::AbortProcessor {
  std::call_once(abort_lookup_built_, [this] { abort_lookup_ = BuildAbortLookup(); });
  return LabelPropertyIndex::AbortProcessor{.lookup = &abort_lookup_};
}

auto InMemoryLabelPropertyIndex::ActiveIndices::BuildAbortLookup() const -> LabelPropertyIndexAbortLookup {
  auto res = LabelPropertyIndexAbortLookup{};

  auto const collect_from = [&](auto &indices_map) {
    for (const auto &[label, per_properties] : indices_map) {
      for (auto const &[props, index_variant] : per_properties) {
        auto const *helper = WithIndex(index_variant, [](auto const &index) -> PropertiesPermutationHelper const * {
          return &index.permutations_helper;
        });
        auto const unique_props = std::invoke(
            [](auto props) {
              auto root_props = props | rv::transform([](auto &&el) { return el[0]; }) | r::to<std::vector>();
              r::sort(root_props);
              return rv::unique(root_props) | r::to<std::vector>();
            },
            props);

        for (auto const &root_prop : unique_props) {
          res.l2p[label][root_prop].emplace_back(&props, helper);
          res.p2l[root_prop][label].emplace_back(&props, helper);
        }
      }
    }
  };

  index_container_->ForEachIndicesMap(collect_from);
  return res;
}

auto InMemoryLabelPropertyIndex::GetActiveIndices() const -> std::shared_ptr<LabelPropertyIndex::ActiveIndices> {
  return std::make_shared<ActiveIndices>(index_.ReadCopy());
}

void InMemoryLabelPropertyIndex::ActiveIndices::AbortEntries(AbortableInfo const &info, uint64_t start_timestamp) {
  // AbortableInfo is keyed by label+properties and spans both index orders.
  // An entry to abort may only exist in ASC, DESC, or both — soft lookup is intentional.
  // `info` is const, so entries are always copied into EntryT.
  auto const abort_from = [&](auto const &indices_map) {
    for (auto const &[label, by_properties] : info) {
      auto it = indices_map.find(label);
      if (it == indices_map.end()) continue;
      for (auto const &[prop, to_remove] : by_properties) {
        auto it2 = it->second.find(*prop);
        if (it2 == it->second.end()) continue;
        WithIndex(it2->second, [&](auto &index) {
          using EntryT = typename std::decay_t<decltype(index)>::EntryType;
          auto acc = index.skiplist.access();
          // NOLINTNEXTLINE(clang-analyzer-core.uninitialized.Assign): to_remove holds fully-constructed pairs.
          for (auto const &[values, vertex] : to_remove) {
            acc.remove(EntryT{values, vertex, start_timestamp});
          }
        });
      }
    }
  };
  abort_from(index_container_->asc_indices_);
  abort_from(index_container_->desc_indices_);
}

// Not the shared CleanupAllIndices: this holds two vectors behind ForEach, and the refcount sits
// behind a variant rather than a plain member.
void InMemoryLabelPropertyIndex::CleanupAllIndices() {
  auto const cleanup = [](auto &indices) {
    auto keep_condition = [](auto const &entry) {
      return std::visit([](auto const &index_ptr) { return index_ptr.use_count(); }, entry.index_) != 1;
    };
    if (!r::all_of(*indices, keep_condition)) {
      using Vec = std::decay_t<decltype(*indices)>;
      indices = std::make_shared<Vec>(*indices | rv::filter(keep_condition) | r::to<std::vector>());
    }
  };
  all_indices_.WithLock([&](AllIndicesData &data) { data.ForEach(cleanup); });
}

template <typename EntryT>
void InMemoryLabelPropertyIndex::ChunkedIterable<EntryT>::Iterator::AdvanceUntilValid() {
  constexpr bool is_desc = EntryT::kOrder == IndexOrder::DESC;
  auto const end = typename utils::SkipListDb<EntryT>::ChunkedIterator{};

  // Stepping is all this iterator can do about a rejected entry. It walks the lowest level so that
  // it never passes a node another thread has marked, which a seek over the skip list would, and it
  // has a chunk end to stay within that a seek does not know about.
  while (AdvanceUntilValid_(index_iterator_,
                            end,
                            current_vertex_,
                            current_vertex_accessor_,
                            self_->storage_,
                            self_->transaction_,
                            self_->view_,
                            self_->label_,
                            self_->lower_bound_,
                            self_->upper_bound_,
                            self_->permutation_helper_,
                            self_->max_gid_,
                            match_scratch_,
                            self_->predicates_,
                            /*use_cache=*/false,
                            /*reverse_iteration=*/is_desc)
             .outcome == AdvanceOutcome::Rejected) {
    ++index_iterator_;
    current_vertex_ = nullptr;
  }
}

template <typename EntryT>
InMemoryLabelPropertyIndex::ChunkedIterable<EntryT>::ChunkedIterable(
    typename utils::SkipListDb<EntryT>::Accessor index_accessor,
    utils::SkipListDb<Vertex>::ConstAccessor vertices_accessor, LabelId label, PropertiesPaths const *properties,
    PropertiesPermutationHelper const *permutation_helper, std::span<PropertyValueRange const> ranges, View view,
    Storage *storage, Transaction *transaction, size_t num_chunks, Gid max_gid)
    : pin_accessor_(std::move(vertices_accessor)),
      index_accessor_(std::move(index_accessor)),
      label_(label),
      properties_(properties),
      permutation_helper_(permutation_helper),
      view_(view),
      storage_(storage),
      transaction_(transaction),
      max_gid_(max_gid) {
  bounds_valid_ = ValidateBounds(ranges, lower_bound_, upper_bound_);  // NOLINT
  if (!bounds_valid_) return;

  predicates_.reserve(ranges.size());
  for (auto const &range : ranges) predicates_.push_back(range.GetValuePredicate());

  if constexpr (EntryT::kOrder == IndexOrder::DESC) {
    chunks_ = index_accessor_.create_chunks(
        num_chunks, GenerateBounds(upper_bound_, kLargestProperty), GenerateBounds(lower_bound_, kSmallestProperty));
  } else {
    chunks_ = index_accessor_.create_chunks(
        num_chunks, GenerateBounds(lower_bound_, kSmallestProperty), GenerateBounds(upper_bound_, kLargestProperty));
  }
  RechunkIndex<utils::SkipListDb<EntryT>>(
      chunks_, [](const auto &a, const auto &b) { return a.vertex == b.vertex && a.values == b.values; });
}

// Explicit template instantiations.

// Entry storage structs. The alias templates Entry<>/DescEntry<> cannot name an
// explicit instantiation, so the underlying BasicEntry is spelled out here.
template struct InMemoryLabelPropertyIndex::BasicEntry<IndexOrder::ASC>;
template struct InMemoryLabelPropertyIndex::BasicEntry<IndexOrder::DESC>;
template struct InMemoryLabelPropertyIndex::BasicEntry<IndexOrder::ASC, 1>;
template struct InMemoryLabelPropertyIndex::BasicEntry<IndexOrder::DESC, 1>;
template struct InMemoryLabelPropertyIndex::BasicEntry<IndexOrder::ASC, 2>;
template struct InMemoryLabelPropertyIndex::BasicEntry<IndexOrder::DESC, 2>;

using AscEntry1 = InMemoryLabelPropertyIndex::Entry<1>;
using DescEntry1 = InMemoryLabelPropertyIndex::DescEntry<1>;
using AscEntry2 = InMemoryLabelPropertyIndex::Entry<2>;
using DescEntry2 = InMemoryLabelPropertyIndex::DescEntry<2>;

// The array-backed entry must stay free of indirection: a vertex pointer, a
// timestamp, and N values inlined directly (no vector header, no heap block).
// Regression guard - if an entry regrows a vector, the size breaks.
template <std::size_t N>
consteval std::size_t ExpectedInlineEntrySize() {
  return sizeof(Vertex *) + sizeof(std::uint64_t) + sizeof(std::array<PropertyValue, N>);
}

static_assert(sizeof(AscEntry1) == ExpectedInlineEntrySize<1>());
static_assert(sizeof(DescEntry1) == ExpectedInlineEntrySize<1>());
static_assert(sizeof(AscEntry2) == ExpectedInlineEntrySize<2>());
static_assert(sizeof(DescEntry2) == ExpectedInlineEntrySize<2>());

// The query surface instantiated for every concrete entry type.
// NOLINTBEGIN(bugprone-macro-parentheses): EntryT is a template type argument, parenthesising it is not valid syntax.
#define MG_INSTANTIATE_LABEL_PROPERTY_INDEX_QUERY(EntryT)                                                              \
  template struct InMemoryLabelPropertyIndex::IndividualIndex<EntryT>;                                                 \
  template class InMemoryLabelPropertyIndex::Iterable<EntryT>;                                                         \
  template class InMemoryLabelPropertyIndex::ChunkedIterable<EntryT>;                                                  \
  template auto InMemoryLabelPropertyIndex::GetIndividualIndex<EntryT>(LabelId const &, PropertiesPaths const &) const \
      -> std::shared_ptr<IndividualIndex<EntryT>>;                                                                     \
  template auto InMemoryLabelPropertyIndex::ActiveIndices::Vertices<EntryT>(                                           \
      LabelId, std::span<PropertyPath const>, std::span<PropertyValueRange const>, View, Storage *, Transaction *)     \
      -> Iterable<EntryT>;                                                                                             \
  template auto InMemoryLabelPropertyIndex::ActiveIndices::Vertices<EntryT>(                                           \
      LabelId,                                                                                                         \
      std::span<PropertyPath const>,                                                                                   \
      std::span<PropertyValueRange const>,                                                                             \
      memgraph::utils::SkipListDb<memgraph::storage::Vertex>::ConstAccessor,                                           \
      View,                                                                                                            \
      Storage *,                                                                                                       \
      Transaction *) -> Iterable<EntryT>;                                                                              \
  template InMemoryLabelPropertyIndex::ChunkedIterable<EntryT>                                                         \
  InMemoryLabelPropertyIndex::ActiveIndices::ChunkedVertices<EntryT>(                                                  \
      LabelId,                                                                                                         \
      std::span<PropertyPath const>,                                                                                   \
      std::span<PropertyValueRange const>,                                                                             \
      memgraph::utils::SkipListDb<memgraph::storage::Vertex>::ConstAccessor,                                           \
      View,                                                                                                            \
      Storage *,                                                                                                       \
      Transaction *,                                                                                                   \
      size_t);
// NOLINTEND(bugprone-macro-parentheses)

MG_INSTANTIATE_LABEL_PROPERTY_INDEX_QUERY(InMemoryLabelPropertyIndex::Entry<>)
MG_INSTANTIATE_LABEL_PROPERTY_INDEX_QUERY(InMemoryLabelPropertyIndex::DescEntry<>)
MG_INSTANTIATE_LABEL_PROPERTY_INDEX_QUERY(AscEntry1)
MG_INSTANTIATE_LABEL_PROPERTY_INDEX_QUERY(DescEntry1)
MG_INSTANTIATE_LABEL_PROPERTY_INDEX_QUERY(AscEntry2)
MG_INSTANTIATE_LABEL_PROPERTY_INDEX_QUERY(DescEntry2)

#undef MG_INSTANTIATE_LABEL_PROPERTY_INDEX_QUERY
}  // namespace memgraph::storage
