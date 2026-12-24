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
#include <compare>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include "storage/v2/value_field.hpp"
#include "storage/v2/vertex.hpp"
#include "versioning/branch_change_filter.hpp"

namespace memgraph::versioning {

namespace {

using storage::EdgeAccessor;
using storage::VertexAccessor;

// A vertex's index key: one value per indexed property path (empty for a label scan).
using BranchKey = std::vector<storage::PropertyValue>;

template <typename Row>
using ScanOut = std::shared_ptr<RowScan<Row>>;

bool HasLabel(BranchContext &ctx, VertexAccessor const &vertex, storage::View view, storage::LabelId label) {
  auto has_label = ctx.HasLabel(vertex, label, view);
  return has_label.has_value() && *has_label;
}

// Whether the branch may have deleted base vertex `gid`, changed its labels (if a label is in the key, and the branch
// ever changed that label) or written a key property. A filter probe: false is exact, true is not.
bool MayHaveKeyChange(BranchChangeFilters const &filters, storage::Gid gid, std::optional<storage::LabelId> key_label,
                      std::span<storage::PropertyId const> key_properties) {
  return filters.MayHaveVertexDeleted(gid) ||
         (key_label && filters.MayHaveLabelTouched(*key_label) && filters.MayHaveLabelChange(gid)) ||
         std::ranges::any_of(key_properties, [&](auto key) { return filters.MayHavePropertyFieldChange(gid, key); });
}

// A key read through `get_property`, as main's index reads it (`ReadPropertyPath`). A missing part is null; none only
// if a read fails (the vertex is deleted on the branch). `fields[i]` is the field named by path i's last segment.
template <typename GetProperty>
std::optional<BranchKey> ReadKeyWith(GetProperty &&get_property, std::span<storage::PropertyPath const> properties,
                                     std::span<std::optional<storage::ValueField> const> fields) {
  BranchKey key;
  key.reserve(properties.size());
  for (auto const [pos, path] : std::views::enumerate(properties)) {
    auto top = get_property(path.front());
    if (!top.has_value()) return std::nullopt;
    if (path.size() == 1) {
      key.push_back(std::move(*top));
      continue;
    }
    auto read = storage::ReadPropertyPath(*top, path.as_span(), fields[static_cast<size_t>(pos)]);
    key.push_back(read ? *std::move(read) : storage::PropertyValue());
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

// Whether `value` lies within `range`'s bounds. An INVALID range admits nothing, whatever its bounds are: an empty one
// carries none, and reading those as unbounded would admit every value.
bool WithinBounds(storage::PropertyValueRange const &range, storage::PropertyValue const &value) {
  if (range.type_ == storage::PropertyRangeType::INVALID) return false;
  if (range.lower_) {
    if (range.lower_->IsInclusive() ? value < range.lower_->value() : value <= range.lower_->value()) return false;
  }
  if (range.upper_) {
    if (range.upper_->IsInclusive() ? range.upper_->value() < value : range.upper_->value() <= value) return false;
  }
  return true;
}

// A single-property range as the storage scan applies it: bounds, IS_NOT_NULL, the planner's value predicate.
bool BranchValueInRange(storage::PropertyValueRange const &range, storage::PropertyValue const &value) {
  if (!WithinBounds(range, value)) return false;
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

// The full-scan fallback's matches, in scan order. Each is re-read as the scan steps onto it and yielded only if it
// still matches under the key it was sorted by.
template <typename Row>
class VectorStream final : public RowStream<Row> {
 public:
  using KeyOf = std::function<std::optional<BranchKey>(Row const &)>;

  VectorStream(std::vector<std::pair<BranchKey, Row>> rows, KeyOf key_of)
      : rows_(std::move(rows)), key_of_(std::move(key_of)) {}

  bool Next(std::optional<Row> &slot) override {
    while (next_ < rows_.size()) {
      auto const &[key, row] = rows_[next_++];
      auto const now = key_of_(row);
      if (!now || *now != key) continue;
      slot = row;
      return true;
    }
    return false;
  }

 private:
  std::vector<std::pair<BranchKey, Row>> rows_;
  KeyOf key_of_;
  size_t next_{0};
};

// Full scan, O(R log R), for an index not ready on main@fork or the branch storage. `key_of` owns what it uses. Key
// order (the planner elides ORDER BY over an index), ties in `rows` order. Candidates are fixed at open: a row gaining
// the match mid-scan is not yielded (a v1 limit; main's index would yield it).
template <typename Row, typename Rows, typename KeyOf>
ScanOut<Row> FallbackScan(Rows &&rows, KeyOf key_of, storage::IndexOrder order = storage::IndexOrder::ASC) {
  std::vector<std::pair<BranchKey, Row>> keyed;
  for (auto const &raw : rows) {
    if (auto key = key_of(raw)) keyed.emplace_back(std::move(*key), raw);
  }
  bool const asc = order == storage::IndexOrder::ASC;
  std::ranges::stable_sort(keyed,
                           [asc](auto const &a, auto const &b) { return asc ? a.first < b.first : b.first < a.first; });
  return std::make_shared<RowScan<Row>>(std::make_unique<VectorStream<Row>>(std::move(keyed), std::move(key_of)));
}

ScanOut<VertexAccessor> FullScan(BranchContext &ctx, storage::View view);

template <typename KeyOf>
ScanOut<VertexAccessor> FallbackVertexScan(BranchContext &ctx, storage::View view, KeyOf key_of,
                                           storage::IndexOrder order = storage::IndexOrder::ASC) {
  auto const all = FullScan(ctx, view);
  return FallbackScan<VertexAccessor>(*all, std::move(key_of), order);
}

// The branch's edges at `view`, out-edge by out-edge of its vertices.
std::vector<storage::EdgeAccessor> BranchEdges(BranchContext &ctx, storage::View view) {
  std::vector<storage::EdgeAccessor> edges;
  auto const all = FullScan(ctx, view);
  for (auto vertex : *all) {
    auto out = ctx.OutEdges(vertex, view);
    if (!out) continue;
    for (auto const &edge : *out) edges.push_back(edge);
  }
  return edges;
}

template <typename Row>
struct IndexSpec {
  bool keyed;
  storage::IndexOrder order;
  // The key of a row on the branch at the scan's view if it matches the scan, else none. Owns what it uses.
  std::function<std::optional<BranchKey>(Row const &)> branch_key;
  // The key of a base row at the fork (not range-checked), none if it has no key there.
  std::function<std::optional<BranchKey>(Row const &)> base_key;
  // Whether the branch may have changed a base row's match or key.
  std::function<bool(Row const &)> may_have_changed;
  // Whether `gid` can name a base object; `base_identity` is the base object a branch side hit stands for, none if it
  // has none.
  std::function<bool(storage::Gid)> is_base_candidate;
  std::function<std::optional<Row>(Row const &)> base_identity;
  // The branch storage's own scan, and the branch whose index epoch tells a keyed scan to re-open it.
  std::function<typename RowTraits<Row>::Iterable()> open_branch_side;
  BranchCore const *core;

  // Whether the base side keeps yielding `raw`: the branch neither deleted it nor moved its key.
  bool BaseRowKept(Row const &raw) const {
    if (!may_have_changed(raw)) return true;
    auto const branch = branch_key(raw);
    if (!branch) return false;
    auto const base = base_key(raw);
    return base && *base == *branch;
  }
};

// An index scan on a branch: the base side is main@fork's index (View::OLD), merged lazily with the branch side, the
// branch storage's index (native objects, plus overlays of base objects whose key the branch changed). Each object has
// one owner by its branch key and base key: the base side yields it iff it matches and the keys are equal; the branch
// side yields a native hit iff it matches, an overlay hit iff it matches and the keys differ. A keyed scan merges by
// (key, direction), base first on ties; a keyless (label) one yields the base side, then the branch side.
//
// A row is decided when the scan steps onto it, at the scan's view for the transaction's current command, and again
// when a held head is taken: a base row is yielded only if the branch has not changed its match or key, a branch-side
// row only if it still has the key it was queued under. The branch side is opened lazily and read as it goes, so rows
// written ahead of the merged cursor are found. A keyless scan opens it once the base side is done; a keyed one
// re-opens it (dropping a queued branch row) when the branch's index epoch moved since it was opened, or when a
// queued row moved to another key, skipping what is not past the last row yielded. The epoch is read once per step:
// an entry written during the step that returns a row is found by the next.
// A row that changes mid-scan can be missed or yielded twice, as on main; under READ_COMMITTED so can a commit that
// moves a key.
template <typename Row>
class IndexStream final : public RowStream<Row> {
 public:
  using Spec = IndexSpec<Row>;
  using Iterable = RowTraits<Row>::Iterable;

  // The branch side is built now, so it holds the rows created before the scan opened and no later ones, as main's
  // iterators do; it is begun when needed. A keyed scan on a branch whose index epoch is 0 starts as if it had opened
  // the side and found it empty: every write that adds a keyed entry bumps the epoch, so the first one re-opens it.
  IndexStream(Spec spec, Iterable base)
      : spec_(std::move(spec)),
        base_(std::move(base)),
        branch_side_(spec_.open_branch_side()),
        base_it_(base_.begin()),
        base_end_(base_.end()) {
    if (spec_.keyed && RowTraits<Row>::IndexEpoch(*spec_.core) == 0) seen_epoch_ = 0;
  }

  bool Next(std::optional<Row> &slot) override {
    // The scan's inline base rows left `last_` to us: `slot` is the last of them.
    if (std::exchange(this->lane_.yielded, false) && spec_.keyed) {
      floor_gids_.clear();
      last_.emplace(Head{.item = *slot, .base = slot, .key = std::nullopt});
    }
    bool const more = NextRow(slot);
    // The lane is open while the fast loop below would run: no head queued, branch side idle. Only this stream changes
    // those (an epoch move, which the lane checks per row, also reopens a keyed branch side).
    this->lane_ = {.it = &base_it_,
                   .end = &base_end_,
                   .core = spec_.keyed ? spec_.core : nullptr,
                   .may_have_changed = &spec_.may_have_changed,
                   .epoch = seen_epoch_.value_or(0),
                   .open = !base_head_ && !branch_head_ && BranchSideIdle()};
    return more;
  }

 private:
  bool NextRow(std::optional<Row> &slot) {
    if (!base_head_ && !branch_head_ && BranchSideIdle()) {
      while (base_it_ != base_end_) {
        Row const raw = *base_it_;
        ++base_it_;
        if (!BaseRowOwned(raw)) continue;
        slot = raw;
        if (spec_.keyed) {
          floor_gids_.clear();
          last_.emplace(Head{.item = raw, .base = raw, .key = std::nullopt});
        }
        return true;
      }
      base_done_ = true;
    }
    return NextMerged(slot);
  }

  struct Head {
    Row item;
    std::optional<Row> base;  // set for a base side row
    std::optional<BranchKey> key;
  };

  // Whether PullBranch would return without a head: a keyless branch side starts after the base side, a keyed one is
  // exhausted and no index write has happened since it was opened (or, for epoch 0 at construction, since the scan
  // began).
  bool BranchSideIdle() const {
    if (base_done_) return false;
    if (!spec_.keyed) return true;
    return branch_exhausted_ && !branch_head_moved_ && seen_epoch_ &&
           *seen_epoch_ == RowTraits<Row>::IndexEpoch(*spec_.core);
  }

  bool NextMerged(std::optional<Row> &slot) {
    for (;;) {
      if (!base_head_ && !base_done_) PullBase();
      // The iterator rests on the held head, ahead of the merged cursor: an entry written since lands behind it and is
      // only found by opening it again, from the last row yielded.
      if (branch_head_ && spec_.keyed && seen_epoch_ != RowTraits<Row>::IndexEpoch(*spec_.core)) {
        branch_head_.reset();
        branch_head_moved_ = true;
      }
      if (!branch_head_ && (spec_.keyed || base_done_)) PullBranch();
      if (!base_head_ && !branch_head_) return false;
      bool const take_branch = !base_head_ || (branch_head_ && spec_.keyed && BranchBeforeBase());
      auto head = std::exchange(take_branch ? branch_head_ : base_head_, std::nullopt);
      if (!take_branch) {
        if (!BaseRowOwned(head->item)) continue;
      } else {
        auto const now = spec_.branch_key(head->item);
        if (!now || *now != *head->key) {
          // The branch iterator rests on this row's entry for its old key; stepping off it would skip the new one.
          branch_head_moved_ = now.has_value();
          continue;
        }
      }
      slot = head->item;
      if (spec_.keyed) RememberYielded(std::move(*head), take_branch);
      return true;
    }
  }

  [[gnu::always_inline]] bool BaseRowOwned(Row const &raw) const {
    return !RowTraits<Row>::MaybeBranched(raw) || spec_.BaseRowKept(raw);
  }

  // What a re-opened branch side must not yield again: the last key yielded and the branch rows yielded at it.
  void RememberYielded(Head head, bool from_branch) {
    bool const same_key = from_branch && last_ && !last_->base && *last_->key == *head.key;
    if (!same_key) floor_gids_.clear();
    if (from_branch) floor_gids_.push_back(head.item.Gid());
    last_ = std::move(head);
  }

  std::optional<Head> BranchHit(Row const &raw) {
    if (!spec_.is_base_candidate(raw.Gid())) {
      auto key = spec_.branch_key(raw);
      if (!key) return std::nullopt;
      return Head{.item = raw, .base = std::nullopt, .key = std::move(key)};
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
      base_head_.emplace(Head{.item = raw, .base = raw, .key = std::nullopt});
      return;
    }
    base_done_ = true;
  }

  void PullBranch() {
    if (std::exchange(branch_head_moved_, false)) {
      OpenBranchSide();
    } else if (branch_exhausted_) {
      if (seen_epoch_ && (!spec_.keyed || *seen_epoch_ == RowTraits<Row>::IndexEpoch(*spec_.core))) return;
      OpenBranchSide();
    }
    // The iterator rests on the head's entry until the head is taken, as main's does, so entries written ahead of it
    // meanwhile are found.
    if (on_taken_head_) ++*branch_it_;
    on_taken_head_ = false;
    for (; branch_it_ && *branch_it_ != *branch_end_; ++*branch_it_) {
      auto hit = BranchHit(**branch_it_);
      if (!hit || (floor_ && !PastFloor(*hit))) continue;
      branch_head_ = std::move(hit);
      on_taken_head_ = true;
      return;
    }
    branch_exhausted_ = true;
  }

  void OpenBranchSide() {
    branch_it_.reset();
    branch_end_.reset();
    branch_exhausted_ = false;
    on_taken_head_ = false;
    // Read before the iterator is opened: a write that lands meanwhile bumps it again, and the scan re-opens.
    seen_epoch_ = RowTraits<Row>::IndexEpoch(*spec_.core);
    if (last_) floor_ = last_->key ? *last_->key : spec_.base_key(*last_->base).value_or(BranchKey{});
    branch_it_.emplace(branch_side_.begin());
    branch_end_.emplace(branch_side_.end());
  }

  // Whether a branch row is still to come after the last row yielded: its key is past the floor, or equal to it and the
  // row is not one already yielded there.
  bool PastFloor(Head const &hit) const {
    if (*hit.key == *floor_) return !std::ranges::contains(floor_gids_, hit.item.Gid());
    return spec_.order == storage::IndexOrder::ASC ? *floor_ < *hit.key : *hit.key < *floor_;
  }

  bool BranchBeforeBase() {
    if (!base_head_->key) base_head_->key = spec_.base_key(*base_head_->base).value_or(BranchKey{});
    return spec_.order == storage::IndexOrder::ASC ? *branch_head_->key < *base_head_->key
                                                   : *base_head_->key < *branch_head_->key;
  }

  Spec spec_;
  // Their iterators point into them, so they are never moved.
  Iterable base_;
  Iterable branch_side_;
  Iterable::Iterator base_it_;
  Iterable::Iterator base_end_;
  std::optional<typename Iterable::Iterator> branch_it_;
  std::optional<typename Iterable::Iterator> branch_end_;
  std::optional<Head> base_head_;
  std::optional<Head> branch_head_;
  std::optional<Head> last_;              // keyed scans: what was yielded last
  std::optional<BranchKey> floor_;        // keyed scans: the branch side, once re-opened, skips keys not past this
  std::vector<storage::Gid> floor_gids_;  // keyed scans: the branch rows yielded at the last yielded key
  std::optional<uint64_t> seen_epoch_;    // the branch's index epoch when the branch side was last opened
  bool base_done_{false};
  bool branch_exhausted_{true};
  bool branch_head_moved_{false};  // the last branch head taken had moved to another key: re-open the branch side
  bool on_taken_head_{false};      // the branch iterator rests on the entry of a head already pulled
};

// `key_label`: the label whose membership is part of the key, if any; `key_properties`: the root properties of its
// parts. `open_branch_side` outlives the call, so it owns what it uses.
IndexSpec<VertexAccessor> VertexStreamSpec(BranchContext &ctx, bool keyed, storage::IndexOrder order,
                                           std::optional<storage::LabelId> key_label,
                                           std::vector<storage::PropertyId> key_properties,
                                           std::function<std::optional<BranchKey>(VertexAccessor const &)> branch_key,
                                           std::function<std::optional<BranchKey>(VertexAccessor const &)> base_key,
                                           std::function<storage::VerticesIterable()> open_branch_side) {
  auto const *const filters = &ctx.core().change_filters();
  return {.keyed = keyed,
          .order = order,
          .branch_key = std::move(branch_key),
          .base_key = std::move(base_key),
          .may_have_changed =
              [filters, key_label, key_properties = std::move(key_properties)](VertexAccessor const &raw) {
                return RowTraits<VertexAccessor>::MaybeBranched(raw) &&
                       MayHaveKeyChange(*filters, raw.Gid(), key_label, key_properties);
              },
          .is_base_candidate = [&ctx](storage::Gid gid) { return ctx.IsBaseVertexGid(gid); },
          .base_identity = [&ctx](VertexAccessor const &raw) { return std::optional{ctx.BaseIdentity(raw)}; },
          .open_branch_side = std::move(open_branch_side),
          .core = &ctx.core()};
}

template <typename Row>
ScanOut<Row> StreamScan(IndexSpec<Row> spec, typename RowTraits<Row>::Iterable base) {
  return std::make_shared<RowScan<Row>>(std::make_unique<IndexStream<Row>>(std::move(spec), std::move(base)));
}

// Global vertex-property scan, ascending by value, over the values `range` admits. `branch_scan` is kept by the scan.
template <typename BaseScan>
ScanOut<VertexAccessor> BranchPropertyScan(BranchContext &ctx, storage::View view, storage::PropertyId property,
                                           storage::PropertyValueRange const &range, BaseScan &&base_scan,
                                           std::function<storage::VerticesIterable()> branch_scan) {
  auto read_key =
      [&ctx, view, property, range = NormalizeRange(range)](VertexAccessor const &v) -> std::optional<BranchKey> {
    auto value = ctx.GetProperty(v, property, view);
    if (!value.has_value() || value->IsNull() || !BranchValueInRange(range, *value)) return std::nullopt;
    return BranchKey{std::move(*value)};
  };
  if (!ctx.ForkVertexPropertyIndex(property) || !ctx.VertexPropertyIndexReady(property)) {
    return FallbackVertexScan(ctx, view, read_key);
  }
  auto base_key = [property](VertexAccessor const &v) -> std::optional<BranchKey> {
    auto value = v.GetProperty(property, storage::View::OLD);
    if (!value.has_value() || value->IsNull()) return std::nullopt;
    return BranchKey{std::move(*value)};
  };
  auto spec = VertexStreamSpec(ctx,
                               true,
                               storage::IndexOrder::ASC,
                               std::nullopt,
                               {property},
                               std::move(read_key),
                               std::move(base_key),
                               std::move(branch_scan));
  return StreamScan(std::move(spec), base_scan());
}

// Plain ScanAll, unsorted: main@fork's rows minus those the branch deleted at `view`, then the branch storage's (see
// IndexStream). No index is involved, so the only key change a base row can have is its deletion.
ScanOut<VertexAccessor> FullScan(BranchContext &ctx, storage::View view) {
  auto live = [&ctx, view](VertexAccessor const &v) -> std::optional<BranchKey> {
    if (ctx.IsBaseVertexGid(v.Gid()) && ctx.IsBaseVertexDeleted(v, view)) return std::nullopt;
    return BranchKey{};
  };
  auto base_live = [](VertexAccessor const &) -> std::optional<BranchKey> { return BranchKey{}; };
  auto spec = VertexStreamSpec(
      ctx, false, storage::IndexOrder::ASC, std::nullopt, {}, std::move(live), std::move(base_live), [&ctx, view] {
        return ctx.Vertices(view);
      });
  return StreamScan(std::move(spec), ctx.historical().Vertices(storage::View::OLD));
}

// Unsorted: main@fork's rows, then the branch storage's (see IndexStream).
ScanOut<VertexAccessor> LabelScan(BranchContext &ctx, storage::View view, storage::LabelId label) {
  auto has_label = [&ctx, view, label](VertexAccessor const &v) -> std::optional<BranchKey> {
    if (!HasLabel(ctx, v, view, label)) return std::nullopt;
    return BranchKey{};
  };
  if (!ctx.ForkLabelIndex(label) || !ctx.LabelIndexReady(label)) {
    return FallbackVertexScan(ctx, view, has_label);
  }
  auto base_has_label = [label](VertexAccessor const &v) -> std::optional<BranchKey> {
    auto has = v.HasLabel(label, storage::View::OLD);
    if (!has.has_value() || !*has) return std::nullopt;
    return BranchKey{};
  };
  auto spec = VertexStreamSpec(ctx,
                               false,
                               storage::IndexOrder::ASC,
                               label,
                               {},
                               std::move(has_label),
                               std::move(base_has_label),
                               [&ctx, view, label] { return ctx.Vertices(label, view); });
  return StreamScan(std::move(spec), ctx.historical().Vertices(label, storage::View::OLD));
}

// What a label+property lookup reads, built once per lookup: the plan's paths and the evaluated ranges do not outlive
// the call, the scans do. Every hook points at it, so the scans must not outlive it (`OpenBranchLookup`'s closure owns
// it).
struct LookupKey {
  BranchContext *ctx;
  storage::View view;
  storage::LabelId label;
  storage::IndexOrder order;
  std::vector<storage::PropertyPath> properties;
  std::vector<std::optional<storage::ValueField>> fields;  // per path, as ReadKeyWith needs
  std::vector<storage::PropertyValueRange> ranges;         // normalised, for the in-range check
  std::vector<storage::PropertyValueRange> open_ranges;    // as given, for re-opening the branch side
  std::vector<storage::PropertyId> key_properties;         // root property of each path
};

struct LookupMatch {
  LookupKey const *key;

  std::optional<BranchKey> operator()(VertexAccessor const &v) const {
    if (!HasLabel(*key->ctx, v, key->view, key->label)) return std::nullopt;
    auto result = ReadKeyWith(
        [&](storage::PropertyId id) { return key->ctx->GetProperty(v, id, key->view); }, key->properties, key->fields);
    if (!result || !BranchKeyInRange(*result, key->ranges)) return std::nullopt;
    return result;
  }
};

struct LookupBaseKey {
  LookupKey const *key;

  std::optional<BranchKey> operator()(VertexAccessor const &v) const {
    auto has = v.HasLabel(key->label, storage::View::OLD);
    if (!has.has_value() || !*has) return std::nullopt;
    return ReadKeyWith(
        [&](storage::PropertyId id) { return v.GetProperty(id, storage::View::OLD); }, key->properties, key->fields);
  }
};

struct LookupOpenBranchSide {
  LookupKey const *key;

  storage::VerticesIterable operator()() const {
    return key->ctx->Vertices(key->label, key->properties, key->open_ranges, key->view, key->order);
  }
};

// One pointer each, trivially copyable: std::function keeps them in its local buffer, with no allocation per lookup.
static_assert(sizeof(LookupMatch) <= 2 * sizeof(void *) && std::is_trivially_copyable_v<LookupMatch>);
static_assert(sizeof(LookupBaseKey) <= 2 * sizeof(void *) && std::is_trivially_copyable_v<LookupBaseKey>);
static_assert(sizeof(LookupOpenBranchSide) <= 2 * sizeof(void *) && std::is_trivially_copyable_v<LookupOpenBranchSide>);

ScanOut<VertexAccessor> LabelPropertyScan(LookupKey const &key) {
  auto &ctx = *key.ctx;
  if (!ctx.ForkLabelPropertyIndex(key.label, key.properties, key.order) ||
      !ctx.LabelPropertyIndexReady(key.label, key.properties)) {
    return FallbackVertexScan(ctx, key.view, LookupMatch{.key = &key}, key.order);
  }

  auto spec = VertexStreamSpec(ctx,
                               true,
                               key.order,
                               key.label,
                               key.key_properties,
                               LookupMatch{.key = &key},
                               LookupBaseKey{.key = &key},
                               LookupOpenBranchSide{.key = &key});
  return StreamScan(
      std::move(spec),
      ctx.historical().Vertices(key.label, key.properties, key.open_ranges, storage::View::OLD, key.order));
}

// A base edge is deleted by its own overlay's deleted flag (deleting a vertex deletes its edges first), so having an
// overlay decides. `open_branch_side` outlives the call, so it owns what it uses.
IndexSpec<EdgeAccessor> EdgeStreamSpec(BranchContext &ctx, bool keyed,
                                       std::function<std::optional<BranchKey>(EdgeAccessor const &)> branch_key,
                                       std::function<std::optional<BranchKey>(EdgeAccessor const &)> base_key,
                                       std::function<storage::EdgesIterable()> open_branch_side) {
  auto const *const overlays = &ctx.core().edge_overlay_index();
  return {.keyed = keyed,
          .order = storage::IndexOrder::ASC,
          .branch_key = std::move(branch_key),
          .base_key = std::move(base_key),
          .may_have_changed = [overlays](EdgeAccessor const &raw) { return overlays->Find(raw.Gid()) != nullptr; },
          .is_base_candidate = [&ctx](storage::Gid gid) { return ctx.IsBaseEdgeGid(gid); },
          .base_identity = [&ctx](EdgeAccessor const &raw) { return ctx.BaseEdgeOf(raw); },
          .open_branch_side = std::move(open_branch_side),
          .core = &ctx.core()};
}

// Global or edge-type+property scan, ascending by value, over the values `range` admits (`edge_type` set for the
// latter). The branch storage's index holds branch-native edges and the overlays of base edges that gained a value.
template <typename BaseScan>
ScanOut<EdgeAccessor> BranchEdgePropertyScan(BranchContext &ctx, storage::View view, storage::PropertyId property,
                                             std::optional<storage::EdgeTypeId> edge_type,
                                             storage::PropertyValueRange const &range, bool index_usable,
                                             BaseScan &&base_scan,
                                             std::function<storage::EdgesIterable()> branch_scan) {
  auto read_key = [&ctx, view, property, edge_type, range = NormalizeRange(range)](
                      EdgeAccessor const &e) -> std::optional<BranchKey> {
    if (edge_type && e.EdgeType() != *edge_type) return std::nullopt;
    auto value = ctx.GetProperty(e, property, view);
    if (!value.has_value() || value->IsNull() || !BranchValueInRange(range, *value)) return std::nullopt;
    return BranchKey{std::move(*value)};
  };
  if (!index_usable) return FallbackScan<EdgeAccessor>(BranchEdges(ctx, view), std::move(read_key));
  auto base_key = [property](EdgeAccessor const &raw) -> std::optional<BranchKey> {
    auto value = raw.GetProperty(property, storage::View::OLD);
    if (!value.has_value() || value->IsNull()) return std::nullopt;
    return BranchKey{std::move(*value)};
  };
  return StreamScan(EdgeStreamSpec(ctx, true, std::move(read_key), std::move(base_key), std::move(branch_scan)),
                    base_scan());
}

// The branch storage's edge-type index is filled by edge creation only, so it never holds an overlay.
ScanOut<EdgeAccessor> EdgeTypeScan(BranchContext &ctx, storage::View view, storage::EdgeTypeId edge_type) {
  // A native edge is read again as the scan steps onto it: the branch side is collected when the scan opens.
  auto of_type = [&ctx, view, edge_type](EdgeAccessor const &e) -> std::optional<BranchKey> {
    if (e.EdgeType() != edge_type) return std::nullopt;
    bool const live = ctx.InBranchStorage(e) ? e.IsVisible(view) : !ctx.IsBaseEdgeDeleted(e, view);
    if (!live) return std::nullopt;
    return BranchKey{};
  };
  if (!ctx.ForkEdgeTypeIndex(edge_type) || !ctx.EdgeTypeIndexReady(edge_type)) {
    return FallbackScan<EdgeAccessor>(BranchEdges(ctx, view), std::move(of_type));
  }
  auto base_of_type = [](EdgeAccessor const &) -> std::optional<BranchKey> { return BranchKey{}; };
  return StreamScan(EdgeStreamSpec(ctx,
                                   false,
                                   std::move(of_type),
                                   std::move(base_of_type),
                                   [&ctx, view, edge_type] { return ctx.Edges(edge_type, view); }),
                    ctx.historical().Edges(edge_type, storage::View::OLD));
}

}  // namespace

VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view) { return FullScan(ctx, view); }

VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view, storage::LabelId label) {
  return LabelScan(ctx, view, label);
}

ReopenableScan<storage::VertexAccessor>::Open OpenBranchLookup(BranchContext &ctx, storage::View view,
                                                               storage::LabelId label,
                                                               std::span<storage::PropertyPath const> properties,
                                                               std::span<storage::PropertyValueRange const> ranges,
                                                               storage::IndexOrder order) {
  auto key = std::make_shared<LookupKey>();
  key->ctx = &ctx;
  key->view = view;
  key->label = label;
  key->order = order;
  key->properties.assign(properties.begin(), properties.end());
  key->open_ranges.assign(ranges.begin(), ranges.end());
  key->ranges.reserve(ranges.size());
  for (auto const &range : ranges) key->ranges.push_back(NormalizeRange(range));
  // Once per lookup: finding a path's field needs the name behind a property id.
  key->fields.reserve(properties.size());
  key->key_properties.reserve(properties.size());
  for (auto const &path : properties) {
    key->fields.push_back(path.size() > 1 ? storage::FieldNamed(ctx.PropertyToName(path.back())) : std::nullopt);
    key->key_properties.push_back(path.front());
  }
  return [key = std::shared_ptr<LookupKey const>(std::move(key))] { return LabelPropertyScan(*key); };
}

VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view, storage::PropertyId property) {
  return BranchPropertyScan(
      ctx,
      view,
      property,
      storage::PropertyValueRange::IsNotNull(),
      [&] { return ctx.historical().Vertices(property, storage::View::OLD); },
      [&ctx, property, view] { return ctx.Vertices(property, view); });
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
      [&ctx, property, lower, upper, view] { return ctx.Vertices(property, lower, upper, view); });
}

VertexScanResult ScanBranchVertices(BranchContext &ctx, storage::View view, storage::PropertyId property,
                                    storage::PropertyValueRange const &range) {
  return BranchPropertyScan(
      ctx,
      view,
      property,
      range,
      [&] { return ctx.historical().Vertices(property, range, storage::View::OLD); },
      [&ctx, property, range, view] { return ctx.Vertices(property, range, view); });
}

EdgeScanResult ScanBranchEdges(BranchContext &ctx, storage::View view, storage::EdgeTypeId edge_type) {
  return EdgeTypeScan(ctx, view, edge_type);
}

EdgeScanResult ScanBranchEdges(BranchContext &ctx, storage::View view, storage::EdgeTypeId edge_type,
                               storage::PropertyId property, storage::PropertyValueRange const &range) {
  return BranchEdgePropertyScan(
      ctx,
      view,
      property,
      edge_type,
      range,
      ctx.ForkEdgeTypePropertyIndex(edge_type, property) && ctx.EdgeTypePropertyIndexReady(edge_type, property),
      [&] { return ctx.historical().Edges(edge_type, property, range, storage::View::OLD); },
      [&ctx, edge_type, property, range, view] { return ctx.Edges(edge_type, property, range, view); });
}

EdgeScanResult ScanBranchEdges(BranchContext &ctx, storage::View view, storage::PropertyId property,
                               storage::PropertyValueRange const &range) {
  return BranchEdgePropertyScan(
      ctx,
      view,
      property,
      std::nullopt,
      range,
      ctx.ForkEdgePropertyIndex(property) && ctx.EdgePropertyIndexReady(property),
      [&] { return ctx.historical().Edges(property, range, storage::View::OLD); },
      [&ctx, property, range, view] { return ctx.Edges(property, range, view); });
}

}  // namespace memgraph::versioning
