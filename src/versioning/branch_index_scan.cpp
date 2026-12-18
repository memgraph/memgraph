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

#include "versioning/branch_index_scan.hpp"

#include <algorithm>
#include <array>
#include <compare>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <unordered_set>
#include <utility>
#include <vector>

#include "storage/v2/edges_iterable.hpp"
#include "storage/v2/key_bloom.hpp"
#include "storage/v2/lazy_gid_filter.hpp"
#include "storage/v2/vertex.hpp"
#include "utils/variant_helpers.hpp"

namespace memgraph::versioning {

namespace {

using storage::VertexAccessor;

// A vertex's index key: one value per indexed property path (empty for a label scan).
using BranchKey = std::vector<storage::PropertyValue>;

using ScanOut = VertexScanResult;

ScanOut ScanOf(VertexScan::Filtered &&filtered) { return std::make_shared<VertexScan>(std::move(filtered)); }

bool HasLabel(BranchContext &ctx, VertexAccessor const &vertex, storage::View view, storage::LabelId label) {
  auto has_label = ctx.HasLabel(vertex, label, view);
  return has_label.has_value() && *has_label;
}

// A clear branched bit proves the branch never wrote the row; it is tested before any hook, filter or overlay lookup.
// An edge's bit exists only with properties_on_edges, so edges have no such proof.
inline bool NeverBranched(VertexAccessor const &raw) { return !raw.vertex_->branched(); }

inline bool NeverBranched(storage::EdgeAccessor const &) { return false; }

// Whether the branch may have deleted base vertex `gid`, changed its labels (when a label is part of the key) or
// written a property of the key: the rows whose match or key it can have changed. A filter probe: false is exact, true
// is not.
bool MayHaveKeyChange(BranchChangeFilters const &filters, storage::Gid gid, bool label_in_key,
                      std::span<storage::PropertyId const> key_properties) {
  return filters.MayHaveVertexDeleted(gid) || (label_in_key && filters.MayHaveLabelChange(gid)) ||
         std::ranges::any_of(key_properties, [&](auto key) { return filters.MayHavePropertyFieldChange(gid, key); });
}

// A key from `get_property` (a vertex's value of a property, or an error), one value per indexed path. A missing part
// (top-level or nested) is null, as in main's index; none only if a read fails (the vertex is deleted on the branch).
template <typename GetProperty>
std::optional<BranchKey> ReadKeyWith(GetProperty &&get_property, std::span<storage::PropertyPath const> properties) {
  BranchKey key;
  key.reserve(properties.size());
  for (auto const &path : properties) {
    auto top = get_property(path.front());
    if (!top.has_value()) return std::nullopt;
    if (path.size() == 1) {
      key.push_back(std::move(*top));
      continue;
    }
    auto const *nested = storage::ReadNestedPropertyValue(*top, path.as_span().subspan(1));
    key.push_back(nested == nullptr ? storage::PropertyValue() : *nested);
  }
  return key;
}

// `range` as the storage index reads it: a Null bound dropped, a one-sided bound fenced to its type, incomparable
// bounds admitting nothing. Normalised once per scan; the value predicate is kept.
storage::PropertyValueRange NormalizeRange(storage::PropertyValueRange const &range) {
  if (range.type_ != storage::PropertyRangeType::BOUNDED) return range;
  auto [lower, upper, valid] = storage::MakeBoundsFromRange(range);
  auto result = valid ? storage::PropertyValueRange::Bounded(std::move(lower), std::move(upper))
                      : storage::PropertyValueRange::Empty();
  result.SetValuePredicate(range.GetValuePredicate());
  return result;
}

// A single-property range as the storage scan applies it: bounds, IS_NOT_NULL and the planner's value predicate.
bool BranchValueInRange(storage::PropertyValueRange const &range, storage::PropertyValue const &value) {
  if (!range.IsValueInRange(value)) return false;
  if (range.type_ == storage::PropertyRangeType::IS_NOT_NULL && value.IsNull()) return false;
  auto const &pred = range.GetValuePredicate();
  return !pred || (*pred)(value);
}

// As the storage index: the ranges constrain a leading prefix of the key, each with its value predicate; an all-null
// key is never indexed.
bool BranchKeyInRange(BranchKey const &key, std::span<storage::PropertyValueRange const> property_ranges) {
  for (size_t i = 0; i < property_ranges.size() && i < key.size(); ++i) {
    if (!BranchValueInRange(property_ranges[i], key[i])) return false;
  }
  return !std::ranges::all_of(key, [](auto const &value) { return value.IsNull(); });
}

// The full-scan fallback's matches, in scan order. View::NEW re-checks each one as the scan steps onto it
// (see IndexStream).
template <typename Row>
class VectorStream final : public RowStream<Row> {
 public:
  VectorStream(std::vector<Row> rows, std::function<bool(Row const &)> still_matches)
      : rows_(std::move(rows)), still_matches_(std::move(still_matches)) {}

  bool Next(std::optional<Row> &slot) override {
    while (still_matches_ && next_ < rows_.size() && !still_matches_(rows_[next_])) ++next_;
    if (next_ >= rows_.size()) return false;
    slot = rows_[next_++];
    return true;
  }

 private:
  std::vector<Row> rows_;
  std::function<bool(Row const &)> still_matches_;
  size_t next_{0};
};

// The fallback scans' tail: `keyed` rows in key order (ties keep their input order), re-checked by `key_of` under
// View::NEW as the stream steps onto them.
template <typename Row, typename Key, typename KeyOf>
std::unique_ptr<RowStream<Row>> SortedStream(std::vector<std::pair<Key, Row>> keyed, storage::View view,
                                             storage::IndexOrder order, KeyOf key_of) {
  bool const asc = order == storage::IndexOrder::ASC;
  std::ranges::stable_sort(keyed,
                           [asc](auto const &a, auto const &b) { return asc ? a.first < b.first : b.first < a.first; });
  std::vector<Row> rows;
  rows.reserve(keyed.size());
  for (auto &entry : keyed) rows.push_back(entry.second);
  std::function<bool(Row const &)> still_matches;
  if (view == storage::View::NEW) still_matches = [key_of](Row const &row) { return key_of(row).has_value(); };
  return std::make_unique<VectorStream<Row>>(std::move(rows), std::move(still_matches));
}

// Full scan, O(V log V): the fallback when the index is not ready on main@fork or the branch storage. `key_of` owns
// what it uses, as the scan keeps a copy. Matches come back in key order (the planner elides ORDER BY over an index);
// ties keep ctx.BranchVertices order (base vertices, then the branch storage's native ones).
template <typename KeyOf>
ScanOut FallbackScan(BranchContext &ctx, storage::View view, KeyOf key_of,
                     storage::IndexOrder order = storage::IndexOrder::ASC) {
  std::vector<std::pair<BranchKey, VertexAccessor>> keyed;
  for (auto raw : ctx.BranchVertices(view)) {
    if (auto key = key_of(raw)) keyed.emplace_back(std::move(*key), raw);
  }
  return std::make_shared<VertexScan>(SortedStream<VertexAccessor>(std::move(keyed), view, order, std::move(key_of)));
}

// An index scan on a branch: the base side is main@fork's index (View::OLD), merged lazily with the branch side, the
// branch storage's index (branch-native objects, plus overlays of base objects whose key the branch changed). Each
// object has one owner, by its key on the branch (the branch key) and at the fork (the base key): the base side yields
// it iff it matches and the two keys are equal; the branch side yields a native hit iff it matches, an overlay hit iff
// it matches and the keys differ. A keyed scan merges by (key, direction), the base side first on ties; a keyless one
// (label) yields the base side, then the branch side.
//
// View::NEW instead reads the branch side in full on open and the base side skips its gids, then re-checks the branch
// side's rows and the branch-written base rows as it steps: a row the running statement deleted or moved out is
// skipped, one moved in is not yielded. View::OLD checks nothing. Under READ_COMMITTED a commit moving a key mid-scan
// can yield an object twice or not at all, as main's index does.
template <typename Row, typename Iterable>
class IndexStream final : public RowStream<Row> {
 public:
  struct Spec {
    storage::View view;
    bool keyed;
    storage::IndexOrder order;
    // The key of a row on the branch at `view` if it matches the scan, else none. Owns what it uses.
    std::function<std::optional<BranchKey>(Row const &)> branch_key;
    // The key of a base row at the fork (not range-checked), none if it has no key there.
    std::function<std::optional<BranchKey>(Row const &)> base_key;
    // Whether the branch may have changed a base row's match or key.
    std::function<bool(Row const &)> may_have_changed;
    // Whether a base row may have been written by the branch since the scan opened (View::NEW re-checks such rows).
    std::function<bool(Row const &)> written;
    // Whether `gid` can name a base object; `base_identity` is the base row a branch side hit stands for.
    std::function<bool(storage::Gid)> is_base_candidate;
    std::function<std::optional<Row>(Row const &)> base_identity;

    // Whether the base side keeps yielding `raw`: the branch neither deleted it nor moved its key.
    bool BaseRowKept(Row const &raw) const {
      if (!may_have_changed(raw)) return true;
      auto const branch = branch_key(raw);
      if (!branch) return false;
      auto const base = base_key(raw);
      return base && *base == *branch;
    }
  };

  // `branch_side` is empty when the caller knows the branch storage's index has no entry for the scan (its size counts
  // uncommitted and un-GC'd entries too), which saves building the scan.
  IndexStream(Spec spec, Iterable base, std::optional<Iterable> branch_side)
      : spec_(std::move(spec)),
        base_(std::move(base)),
        branch_side_(std::move(branch_side)),
        base_it_(base_.begin()),
        base_end_(base_.end()) {
    if (branch_side_) {
      branch_it_.emplace(branch_side_->begin());
      branch_end_.emplace(branch_side_->end());
    }
    if (spec_.view == storage::View::NEW) {
      CollectBranchHits();
      branch_done_ = branch_hits_.empty();
    } else {
      branch_done_ = !branch_side_ || *branch_it_ == *branch_end_;
    }
  }

  bool Next(std::optional<Row> &slot) override {
    // Base rows go straight through while the branch side cannot interleave: it is exhausted, or (a keyless scan) not
    // due until the base is done. A row costs main's own iterator step plus the ownership check.
    while (BaseOnly()) {
      if (base_it_ == base_end_) {
        base_done_ = true;
        break;
      }
      Row const raw = *base_it_;
      ++base_it_;
      if (!BaseRowOwned(raw)) continue;
      slot.emplace(raw);
      if (spec_.view == storage::View::NEW && spec_.written(raw) && !spec_.branch_key(*slot)) continue;
      return true;
    }
    for (;;) {
      if (!base_head_ && !base_done_) PullBase();
      if (!branch_head_ && !branch_done_ && (spec_.keyed || base_done_)) PullBranch();
      bool take_branch = false;
      if (!base_head_ && !branch_head_) return false;
      if (!base_head_) {
        take_branch = true;
      } else if (branch_head_ && spec_.keyed) {
        take_branch = BranchBeforeBase();
      }
      auto &head = take_branch ? branch_head_ : base_head_;
      auto item = std::move(head->item);
      auto const base_row = spec_.view == storage::View::NEW && head->base.has_value() && spec_.written(*head->base);
      head.reset();
      // Only a row the branch wrote can have changed since the scan opened.
      if (spec_.view == storage::View::NEW && (take_branch || base_row) && !spec_.branch_key(item)) continue;
      slot = std::move(item);
      return true;
    }
  }

 private:
  struct Head {
    Row item;
    std::optional<Row> base;  // set for a base side row
    std::optional<BranchKey> key;
  };

  bool BaseOnly() const { return !base_head_ && !branch_head_ && (branch_done_ || (!spec_.keyed && !base_done_)); }

  [[gnu::always_inline]] bool BaseRowOwned(Row const &raw) {
    if (spec_.view == storage::View::NEW) return !branch_owned_.contains(raw.Gid());
    return NeverBranched(raw) || spec_.BaseRowKept(raw);
  }

  std::optional<Head> BranchHit(Row const &raw) {
    if (!spec_.is_base_candidate(raw.Gid())) {
      auto key = spec_.branch_key(raw);
      if (!key) return std::nullopt;
      return Head{raw, std::nullopt, std::move(key)};
    }
    auto base = spec_.base_identity(raw);
    if (!base) return std::nullopt;
    auto key = spec_.branch_key(*base);
    if (!key) return std::nullopt;
    if (auto const base_key = spec_.base_key(*base); base_key && *base_key == *key) return std::nullopt;
    return Head{std::move(*base), std::nullopt, std::move(key)};
  }

  void PullBase() {
    while (base_it_ != base_end_) {
      Row const raw = *base_it_;
      ++base_it_;
      if (!BaseRowOwned(raw)) continue;
      base_head_.emplace(Head{raw, raw, std::nullopt});
      return;
    }
    base_done_ = true;
  }

  void PullBranch() {
    if (spec_.view == storage::View::NEW) {
      if (branch_pos_ < branch_hits_.size()) {
        branch_head_ = std::move(branch_hits_[branch_pos_++]);
      } else {
        branch_done_ = true;
      }
      return;
    }
    while (*branch_it_ != *branch_end_) {
      Row const raw = **branch_it_;
      ++*branch_it_;
      if (auto hit = BranchHit(raw)) {
        branch_head_ = std::move(hit);
        return;
      }
    }
    branch_done_ = true;
  }

  void CollectBranchHits() {
    if (!branch_side_) return;
    for (; *branch_it_ != *branch_end_; ++*branch_it_) {
      auto hit = BranchHit(**branch_it_);
      if (!hit) continue;
      if (spec_.is_base_candidate(hit->item.Gid())) branch_owned_.insert(hit->item.Gid());
      branch_hits_.push_back(std::move(*hit));
    }
  }

  bool BranchBeforeBase() {
    if (!base_head_->key) base_head_->key = spec_.base_key(*base_head_->base).value_or(BranchKey{});
    return spec_.order == storage::IndexOrder::ASC ? *branch_head_->key < *base_head_->key
                                                   : *base_head_->key < *branch_head_->key;
  }

  Spec spec_;
  // Their iterators point into them, so they are never moved.
  Iterable base_;
  std::optional<Iterable> branch_side_;
  typename Iterable::Iterator base_it_;
  typename Iterable::Iterator base_end_;
  std::optional<typename Iterable::Iterator> branch_it_;
  std::optional<typename Iterable::Iterator> branch_end_;
  std::optional<Head> base_head_;
  std::optional<Head> branch_head_;
  bool base_done_{false};
  bool branch_done_{false};
  // View::NEW: the branch side's hits at the scan's start, and the base gids among them.
  std::vector<Head> branch_hits_;
  size_t branch_pos_{0};
  std::unordered_set<storage::Gid> branch_owned_;
};

using VertexIndexStream = IndexStream<VertexAccessor, storage::VerticesIterable>;
using EdgeIndexStream = IndexStream<storage::EdgeAccessor, storage::EdgesIterable>;

// The vertex scan's hooks: `label_in_key` says whether a label's membership is part of the key, `key_properties` are
// the root properties of the key's parts.
VertexIndexStream::Spec VertexStreamSpec(BranchContext &ctx, storage::View view, bool keyed, storage::IndexOrder order,
                                         bool label_in_key, std::vector<storage::PropertyId> key_properties,
                                         std::function<std::optional<BranchKey>(VertexAccessor const &)> branch_key,
                                         std::function<std::optional<BranchKey>(VertexAccessor const &)> base_key) {
  auto const *const filters = &ctx.core().change_filters();
  return {.view = view,
          .keyed = keyed,
          .order = order,
          .branch_key = std::move(branch_key),
          .base_key = std::move(base_key),
          .may_have_changed =
              [filters, label_in_key, key_properties = std::move(key_properties)](VertexAccessor const &raw) {
                return raw.vertex_->branched() && MayHaveKeyChange(*filters, raw.Gid(), label_in_key, key_properties);
              },
          .written = [](VertexAccessor const &raw) { return raw.vertex_->branched(); },
          .is_base_candidate = [&ctx](storage::Gid gid) { return ctx.IsBaseVertexGid(gid); },
          .base_identity = [&ctx](VertexAccessor const &raw) -> std::optional<VertexAccessor> {
            return ctx.BaseIdentity(raw);
          }};
}

// The base-row veto main@fork's index iterator applies in its own skip loop (see storage::VertexRowFilter): the
// stream's ownership test, reached for a branched row only.
class VertexScanFilter final : public storage::VertexRowFilter {
 public:
  VertexScanFilter(storage::GidBloomProbe may_hide, VertexIndexStream::Spec spec)
      : VertexRowFilter(may_hide), spec_(std::move(spec)) {}

 protected:
  bool HidesSlow(VertexAccessor const &row) const override { return !spec_.BaseRowKept(row); }

 private:
  VertexIndexStream::Spec spec_;
};

ScanOut StreamScan(VertexIndexStream::Spec spec, storage::VerticesIterable base,
                   std::optional<storage::VerticesIterable> branch_side) {
  return std::make_shared<VertexScan>(
      std::make_unique<VertexIndexStream>(std::move(spec), std::move(base), std::move(branch_side)));
}

// The branch storage scan, or none when the branch storage's index has no entry for it (`branch_entries`).
template <typename BranchStorageScan>
std::optional<storage::VerticesIterable> BranchStorageScanIfAny(uint64_t branch_entries,
                                                                BranchStorageScan &&branch_scan) {
  if (branch_entries == 0) return std::nullopt;
  return branch_scan();
}

// A View::OLD scan with no branch storage entry: main@fork's own index iterator with the branch's row veto inside its
// skip loop is the whole scan. Empty if the index scan cannot take a filter (the caller then streams).
std::optional<ScanOut> FilteredBaseScan(BranchContext &ctx, VertexIndexStream::Spec spec,
                                        storage::VerticesIterable base) {
  auto const &filters = ctx.core().change_filters();
  auto const may_hide = spec.keyed ? filters.VertexChangeProbe() : filters.VertexDroppedProbe();
  auto filtered = storage::FilteredVerticesIterable::Make(
      std::move(base), std::make_shared<VertexScanFilter>(may_hide, std::move(spec)));
  if (!filtered) return std::nullopt;
  return ScanOf(std::move(*filtered));
}

// Nothing relevant changed on the branch (the caller checked): main@fork's index stream, lazily, unless the branch
// storage's index has a hit. `index_size()` is the branch storage index's skiplist size, which counts uncommitted and
// un-GC'd entries too, so 0 means no hit for anyone; otherwise the branch scan is opened and decides. View::OLD only:
// the stream is never re-checked, and a NEW scan sees the running statement's writes.
template <typename IndexSize, typename BranchStorageScan, typename BaseScan>
std::optional<ScanOut> LazyBaseOnlyScan(BranchContext &ctx, IndexSize &&index_size, BranchStorageScan &&branch_scan,
                                        BaseScan &&base_scan) {
  if (ctx.BranchStorageVertexCount() != 0 && index_size() != 0) {
    auto hits = branch_scan();
    if (hits.begin() != hits.end()) return std::nullopt;
  }
  return ScanOut(base_scan());
}

// Global vertex-property scan, ascending by value, over the values `range` admits.
template <typename BaseScan, typename BranchStorageScan>
ScanOut BranchPropertyScan(BranchContext &ctx, storage::View view, storage::PropertyId property,
                           storage::PropertyValueRange const &range, BaseScan &&base_scan,
                           BranchStorageScan &&branch_scan) {
  auto read_key =
      [&ctx, view, property, range = NormalizeRange(range)](VertexAccessor const &v) -> std::optional<BranchKey> {
    auto value = ctx.GetProperty(v, property, view);
    if (!value.has_value() || value->IsNull() || !BranchValueInRange(range, *value)) return std::nullopt;
    return BranchKey{std::move(*value)};
  };
  if (!ctx.ForkVertexPropertyIndex(property) || !ctx.VertexPropertyIndexReady(property)) {
    return FallbackScan(ctx, view, read_key);
  }
  auto const index_size = [&] { return ctx.BranchStorageVertexCount(property); };
  auto const &filters = ctx.core().change_filters();
  if (view == storage::View::OLD && !filters.MayHavePropertyTouched(property) && !filters.MayHaveAnyVertexDeleted()) {
    if (auto lazy = LazyBaseOnlyScan(ctx, index_size, branch_scan, base_scan)) return std::move(*lazy);
  }
  auto base_key = [property](VertexAccessor const &v) -> std::optional<BranchKey> {
    auto value = v.GetProperty(property, storage::View::OLD);
    if (!value.has_value() || value->IsNull()) return std::nullopt;
    return BranchKey{std::move(*value)};
  };
  auto spec = VertexStreamSpec(
      ctx, view, true, storage::IndexOrder::ASC, false, {property}, std::move(read_key), std::move(base_key));
  return StreamScan(std::move(spec), base_scan(), BranchStorageScanIfAny(index_size(), branch_scan));
}

// Unsorted: main@fork's rows, then the branch storage's (see IndexStream).
ScanOut LabelScan(BranchContext &ctx, storage::View view, storage::LabelId label) {
  auto &historical = ctx.historical();
  auto has_label = [&ctx, view, label](VertexAccessor const &v) -> std::optional<BranchKey> {
    if (!HasLabel(ctx, v, view, label)) return std::nullopt;
    return BranchKey{};
  };
  if (!ctx.ForkLabelIndex(label) || !ctx.LabelIndexReady(label)) {
    return FallbackScan(ctx, view, has_label);
  }

  auto const base_scan = [&] { return historical.Vertices(label, storage::View::OLD); };
  auto const branch_scan = [&] { return ctx.Vertices(label, view); };

  auto const index_size = [&] { return ctx.BranchStorageVertexCount(label); };
  auto base_has_label = [label](VertexAccessor const &v) -> std::optional<BranchKey> {
    auto has = v.HasLabel(label, storage::View::OLD);
    if (!has.has_value() || !*has) return std::nullopt;
    return BranchKey{};
  };
  auto const make_spec = [&] {
    return VertexStreamSpec(ctx, view, false, storage::IndexOrder::ASC, true, {}, has_label, base_has_label);
  };
  if (view == storage::View::OLD) {
    // Nothing a row filter could hide: main@fork's index iterator as is.
    auto const &filters = ctx.core().change_filters();
    if (!filters.MayHaveLabelTouched(label) && !filters.MayHaveAnyVertexDeleted()) {
      if (auto lazy = LazyBaseOnlyScan(ctx, index_size, branch_scan, base_scan)) return std::move(*lazy);
    }
    if (index_size() == 0) {
      if (auto filtered = FilteredBaseScan(ctx, make_spec(), base_scan())) return std::move(*filtered);
    }
  }
  return StreamScan(make_spec(), base_scan(), BranchStorageScanIfAny(index_size(), branch_scan));
}

// What a label+property lookup's hooks read, copied once: the plan's paths and the evaluated ranges do not outlive the
// call, the stream does.
struct LookupKey {
  std::vector<storage::PropertyPath> properties;
  std::vector<storage::PropertyValueRange> ranges;
};

// The branch key of a label+property lookup; owns the lookup's key, as the scan keeps a copy of the functor.
struct LookupMatch {
  BranchContext *ctx;
  storage::View view;
  storage::LabelId label;
  std::shared_ptr<LookupKey const> key;

  std::optional<BranchKey> operator()(VertexAccessor const &v) const {
    if (!HasLabel(*ctx, v, view, label)) return std::nullopt;
    auto result = ReadKeyWith([&](storage::PropertyId id) { return ctx->GetProperty(v, id, view); }, key->properties);
    if (!result || !BranchKeyInRange(*result, key->ranges)) return std::nullopt;
    return result;
  }
};

// The base key of a label+property lookup.
struct LookupBaseKey {
  storage::LabelId label;
  std::shared_ptr<LookupKey const> key;

  std::optional<BranchKey> operator()(VertexAccessor const &v) const {
    auto has = v.HasLabel(label, storage::View::OLD);
    if (!has.has_value() || !*has) return std::nullopt;
    return ReadKeyWith([&](storage::PropertyId id) { return v.GetProperty(id, storage::View::OLD); }, key->properties);
  }
};

constexpr size_t kMaxProbedKeyParts = 4;

// An equality range: both bounds inclusive and equal.
bool IsPointRange(storage::PropertyValueRange const &range) {
  return range.type_ == storage::PropertyRangeType::BOUNDED && range.lower_ && range.upper_ &&
         !range.lower_->IsExclusive() && !range.upper_->IsExclusive() && range.lower_->value() == range.upper_->value();
}

// The base-row veto of a full-key equality lookup whose key no entry of the branch storage's index carries (see
// LabelPropertyScan): main@fork's row for the key is vetoed if the branch deleted it, took the label off it or moved
// its key. Nothing else is built for the lookup: the rows it can reach are this branch's own changes, tested through
// the per-branch change probe first.
class EqualityLookupFilter final : public storage::VertexRowFilter {
 public:
  // `paths` are single-property paths and `values` equal them in number, at most kMaxProbedKeyParts (the caller
  // checked).
  EqualityLookupFilter(BranchContext &ctx, storage::LabelId label, std::span<storage::PropertyPath const> paths,
                       std::span<storage::PropertyValue const> values)
      : VertexRowFilter(ctx.core().change_filters().VertexChangeProbe()),
        ctx_(&ctx),
        label_(label),
        parts_(static_cast<uint8_t>(paths.size())) {
    for (size_t i = 0; i < paths.size(); ++i) {
      properties_[i] = paths[i][0];
      values_[i] = values[i];
    }
  }

 protected:
  bool HidesSlow(VertexAccessor const &row) const override {
    std::span const key_properties{properties_.data(), parts_};
    if (!MayHaveKeyChange(ctx_->core().change_filters(), row.Gid(), true, key_properties)) return false;
    if (!HasLabel(*ctx_, row, storage::View::OLD, label_)) return true;
    for (size_t i = 0; i < parts_; ++i) {
      auto const value = ctx_->GetProperty(row, properties_[i], storage::View::OLD);
      if (!value || std::is_neq(*value <=> values_[i])) return true;
    }
    return false;
  }

 private:
  BranchContext *ctx_;
  storage::LabelId label_;
  uint8_t parts_;
  std::array<storage::PropertyId, kMaxProbedKeyParts> properties_;
  std::array<storage::PropertyValue, kMaxProbedKeyParts> values_;
};

ScanOut LabelPropertyScan(BranchContext &ctx, storage::View view, storage::LabelId label,
                          std::span<storage::PropertyPath const> properties,
                          std::span<storage::PropertyValueRange const> property_ranges, storage::IndexOrder order) {
  auto &core = ctx.core();
  auto const &filters = core.change_filters();
  auto &historical = ctx.historical();
  std::vector<storage::PropertyValueRange> normalized_ranges;
  normalized_ranges.reserve(property_ranges.size());
  for (auto const &range : property_ranges) normalized_ranges.push_back(NormalizeRange(range));
  auto const make_key = [&] {
    return std::make_shared<LookupKey const>(
        LookupKey{.properties = std::vector<storage::PropertyPath>(properties.begin(), properties.end()),
                  .ranges = normalized_ranges});
  };
  if (!ctx.ForkLabelPropertyIndex(label, properties, order) || !ctx.LabelPropertyIndexReady(label, properties)) {
    return FallbackScan(ctx, view, LookupMatch{.ctx = &ctx, .view = view, .label = label, .key = make_key()}, order);
  }

  auto const index_size = [&] { return ctx.BranchStorageVertexCount(label, properties); };
  auto const branch_scan = [&] { return ctx.Vertices(label, properties, property_ranges, view, order); };
  auto const base_scan = [&] {
    return historical.Vertices(label, properties, property_ranges, storage::View::OLD, order);
  };

  bool maybe_touched = filters.MayHaveLabelTouched(label) || filters.MayHaveAnyVertexDeleted();
  for (auto it = properties.begin(); !maybe_touched && it != properties.end(); ++it) {
    maybe_touched = filters.MayHavePropertyTouched(it->front());
  }
  // Nothing a row filter could hide: main@fork's index iterator as is.
  if (view == storage::View::OLD && !maybe_touched) {
    if (auto lazy = LazyBaseOnlyScan(ctx, index_size, branch_scan, base_scan)) return std::move(*lazy);
  }

  // A full-key equality lookup of a key the branch's key bloom has never seen (so the branch storage's index holds no
  // entry for it) is main's index scan with the branch's veto inside it: no branch storage scan, no stream.
  if (view == storage::View::OLD && properties.size() == property_ranges.size() &&
      properties.size() <= kMaxProbedKeyParts && std::ranges::all_of(property_ranges, IsPointRange) &&
      std::ranges::all_of(properties, [](auto const &path) { return path.size() == 1; })) {
    std::array<storage::PropertyValue, kMaxProbedKeyParts> values;
    bool probe = true;
    for (size_t i = 0; i < property_ranges.size(); ++i) {
      values[i] = property_ranges[i].lower_->value();
      probe = probe && !values[i].IsNull();
    }
    if (probe) {
      std::span<storage::PropertyValue const> const key_values{values.data(), property_ranges.size()};
      bool const in_branch = core.MayHaveBranchKey(storage::KeyHash(label, properties, key_values));
      if (!in_branch) {
        auto filter = std::make_shared<EqualityLookupFilter>(ctx, label, properties, key_values);
        if (auto filtered = storage::FilteredVerticesIterable::Make(base_scan(), std::move(filter))) {
          return ScanOf(std::move(*filtered));
        }
      }
    }
  }

  std::vector<storage::PropertyId> key_properties;
  key_properties.reserve(properties.size());
  for (auto const &path : properties) key_properties.push_back(path.front());

  auto const make_spec = [&] {
    auto key = make_key();
    return VertexStreamSpec(ctx,
                            view,
                            true,
                            order,
                            true,
                            key_properties,
                            LookupMatch{.ctx = &ctx, .view = view, .label = label, .key = key},
                            LookupBaseKey{.label = label, .key = key});
  };
  auto const branch_entries = index_size();
  // A lookup of one key returns about one row, so building the filter costs more than the stream it would replace.
  auto const point_lookup = std::ranges::all_of(property_ranges, IsPointRange);
  if (view == storage::View::OLD && branch_entries == 0 && !point_lookup) {
    if (auto filtered = FilteredBaseScan(ctx, make_spec(), base_scan())) return std::move(*filtered);
  }
  return StreamScan(make_spec(), base_scan(), BranchStorageScanIfAny(branch_entries, branch_scan));
}

// Full scan of the branch's edges, O(V + E log E): the fallback when the index is not usable on both engines. `key_of`
// owns what it uses.
template <typename KeyOf>
std::shared_ptr<EdgeScan> FallbackEdgeScan(BranchContext &ctx, storage::View view, KeyOf key_of) {
  std::vector<std::pair<storage::PropertyValue, storage::EdgeAccessor>> keyed;
  for (auto vertex : ctx.BranchVertices(view)) {
    auto edges = ctx.OutEdges(vertex, view);
    if (!edges) continue;
    for (auto const &edge : *edges) {
      if (auto key = key_of(edge)) keyed.emplace_back(std::move(*key), edge);
    }
  }
  return std::make_shared<EdgeScan>(
      SortedStream<storage::EdgeAccessor>(std::move(keyed), view, storage::IndexOrder::ASC, std::move(key_of)));
}

// A base edge is deleted by its own overlay's deleted flag (deleting a vertex deletes its edges first), so having an
// overlay decides.
EdgeIndexStream::Spec EdgeStreamSpec(BranchContext &ctx, storage::View view, bool keyed,
                                     std::function<std::optional<BranchKey>(storage::EdgeAccessor const &)> branch_key,
                                     std::function<std::optional<BranchKey>(storage::EdgeAccessor const &)> base_key) {
  auto const *const overlays = &ctx.core().edge_overlay_index();
  auto const has_overlay = [overlays](storage::EdgeAccessor const &raw) {
    return overlays->Find(raw.Gid()) != nullptr;
  };
  return {.view = view,
          .keyed = keyed,
          .order = storage::IndexOrder::ASC,
          .branch_key = std::move(branch_key),
          .base_key = std::move(base_key),
          .may_have_changed = has_overlay,
          .written = has_overlay,
          .is_base_candidate = [&ctx](storage::Gid gid) { return ctx.IsBaseEdgeGid(gid); },
          .base_identity = [&ctx](storage::EdgeAccessor const &raw) { return ctx.BaseEdgeOf(raw); }};
}

std::shared_ptr<EdgeScan> StreamEdgeScan(EdgeIndexStream::Spec spec, storage::EdgesIterable base,
                                         storage::EdgesIterable branch_side) {
  return std::make_shared<EdgeScan>(
      std::make_unique<EdgeIndexStream>(std::move(spec), std::move(base), std::move(branch_side)));
}

// The branch storage's index holds branch-native edges and the overlays of base edges that gained a value.
template <typename BaseScan, typename BranchStorageScan>
std::shared_ptr<EdgeScan> BranchEdgePropertyScan(BranchContext &ctx, storage::View view, storage::PropertyId property,
                                                 std::optional<storage::EdgeTypeId> edge_type,
                                                 storage::PropertyValueRange const &range, bool index_usable,
                                                 BaseScan &&base_scan, BranchStorageScan &&branch_scan) {
  auto const key_of = [ctx = &ctx, view, property, edge_type, range = NormalizeRange(range)](
                          storage::EdgeAccessor const &e) -> std::optional<storage::PropertyValue> {
    if (edge_type && e.EdgeType() != *edge_type) return std::nullopt;
    auto value = ctx->GetProperty(e, property, view);
    if (!value.has_value() || value->IsNull() || !BranchValueInRange(range, *value)) return std::nullopt;
    return std::move(*value);
  };
  if (!index_usable) return FallbackEdgeScan(ctx, view, key_of);

  auto branch_key = [key_of](storage::EdgeAccessor const &e) -> std::optional<BranchKey> {
    auto value = key_of(e);
    if (!value) return std::nullopt;
    return BranchKey{std::move(*value)};
  };
  auto base_key = [property](storage::EdgeAccessor const &raw) -> std::optional<BranchKey> {
    auto value = raw.GetProperty(property, storage::View::OLD);
    if (!value.has_value() || value->IsNull()) return std::nullopt;
    return BranchKey{std::move(*value)};
  };
  return StreamEdgeScan(
      EdgeStreamSpec(ctx, view, true, std::move(branch_key), std::move(base_key)), base_scan(), branch_scan());
}

bool BranchEdgeOfType(BranchContext &ctx, storage::EdgeAccessor const &e, storage::View view,
                      storage::EdgeTypeId edge_type) {
  if (e.EdgeType() != edge_type) return false;
  // The scan collects its branch-native edges up front; check again, as main's scan checks the edge it steps onto.
  if (ctx.InBranchStorage(e)) return view != storage::View::NEW || e.IsVisible(view);
  return !ctx.IsBaseEdgeDeleted(e, view);
}

// The branch storage's edge-type index is filled by edge creation only, so it never holds an overlay.
std::shared_ptr<EdgeScan> EdgeTypeScan(BranchContext &ctx, storage::View view, storage::EdgeTypeId edge_type) {
  auto of_type = [ctx = &ctx, view, edge_type](storage::EdgeAccessor const &e) {
    return BranchEdgeOfType(*ctx, e, view, edge_type);
  };
  if (!ctx.ForkEdgeTypeIndex(edge_type) || !ctx.EdgeTypeIndexReady(edge_type)) {
    return FallbackEdgeScan(
        ctx, view, [of_type](storage::EdgeAccessor const &e) -> std::optional<storage::PropertyValue> {
          if (!of_type(e)) return std::nullopt;
          return storage::PropertyValue{};
        });
  }
  auto branch_key = [of_type](storage::EdgeAccessor const &e) -> std::optional<BranchKey> {
    if (!of_type(e)) return std::nullopt;
    return BranchKey{};
  };
  auto base_key = [](storage::EdgeAccessor const &) -> std::optional<BranchKey> { return BranchKey{}; };
  return StreamEdgeScan(EdgeStreamSpec(ctx, view, false, std::move(branch_key), std::move(base_key)),
                        ctx.historical().Edges(edge_type, storage::View::OLD),
                        ctx.Edges(edge_type, view));
}

}  // namespace

storage::VertexAccessor VertexScan::Iterator::operator*() const {
  return std::visit([](auto const &it) -> storage::VertexAccessor { return *it; }, it_);
}

VertexScan::Iterator &VertexScan::Iterator::operator++() {
  std::visit([](auto &it) { ++it; }, it_);
  return *this;
}

bool VertexScan::Iterator::operator==(Iterator const &other) const { return it_ == other.it_; }

VertexScan::Iterator VertexScan::begin() {
  return std::visit([](auto &scan) { return Iterator::Of(scan.begin()); }, source_);
}

VertexScan::Iterator VertexScan::end() {
  return std::visit([](auto &scan) { return Iterator::Of(scan.end()); }, source_);
}

VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view) {
  return std::visit(utils::Overloaded{[](storage::VerticesIterable &&main_stream) -> VertexScanResult {
                                        return std::move(main_stream);
                                      },
                                      [](VertexScan::Union &&union_scan) -> VertexScanResult {
                                        return std::make_shared<VertexScan>(std::move(union_scan));
                                      }},
                    ctx.ScanVertices(view));
}

VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view, storage::LabelId label) {
  return LabelScan(ctx, view, label);
}

VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view, storage::LabelId label,
                                    std::span<storage::PropertyPath const> properties,
                                    std::span<storage::PropertyValueRange const> property_ranges,
                                    storage::IndexOrder order) {
  return LabelPropertyScan(ctx, view, label, properties, property_ranges, order);
}

VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view, storage::PropertyId property) {
  return BranchPropertyScan(
      ctx,
      view,
      property,
      storage::PropertyValueRange::IsNotNull(),
      [&] { return ctx.historical().Vertices(property, storage::View::OLD); },
      [&] { return ctx.Vertices(property, view); });
}

VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view, storage::PropertyId property,
                                    std::optional<utils::Bound<storage::PropertyValue>> const &lower,
                                    std::optional<utils::Bound<storage::PropertyValue>> const &upper) {
  return BranchPropertyScan(
      ctx,
      view,
      property,
      storage::PropertyValueRange::Bounded(lower, upper),
      [&] { return ctx.historical().Vertices(property, lower, upper, storage::View::OLD); },
      [&] { return ctx.Vertices(property, lower, upper, view); });
}

VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view, storage::PropertyId property,
                                    storage::PropertyValueRange const &range) {
  return BranchPropertyScan(
      ctx,
      view,
      property,
      range,
      [&] { return ctx.historical().Vertices(property, range, storage::View::OLD); },
      [&] { return ctx.Vertices(property, range, view); });
}

std::shared_ptr<EdgeScan> ScanBranchEdges(BranchContext &ctx, storage::View view, storage::EdgeTypeId edge_type) {
  return EdgeTypeScan(ctx, view, edge_type);
}

std::shared_ptr<EdgeScan> ScanBranchEdges(BranchContext &ctx, storage::View view, storage::EdgeTypeId edge_type,
                                          storage::PropertyId property, storage::PropertyValueRange const &range) {
  auto &historical = ctx.historical();
  return BranchEdgePropertyScan(
      ctx,
      view,
      property,
      edge_type,
      range,
      ctx.ForkEdgeTypePropertyIndex(edge_type, property) && ctx.EdgeTypePropertyIndexReady(edge_type, property),
      [&] { return historical.Edges(edge_type, property, range, storage::View::OLD); },
      [&] { return ctx.Edges(edge_type, property, range, view); });
}

std::shared_ptr<EdgeScan> ScanBranchEdges(BranchContext &ctx, storage::View view, storage::PropertyId property,
                                          storage::PropertyValueRange const &range) {
  auto &historical = ctx.historical();
  return BranchEdgePropertyScan(
      ctx,
      view,
      property,
      std::nullopt,
      range,
      ctx.ForkEdgePropertyIndex(property) && ctx.EdgePropertyIndexReady(property),
      [&] { return historical.Edges(property, range, storage::View::OLD); },
      [&] { return ctx.Edges(property, range, view); });
}

}  // namespace memgraph::versioning
