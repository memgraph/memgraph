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
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <memory>

#include "absl/hash/hash.h"
#include "storage/v2/id_types.hpp"
#include "storage/v2/lazy_gid_filter.hpp"

namespace memgraph::versioning {

// Per-kind gid bloom filters of one branch, shared by its sessions. A miss means the branch never changed that kind on
// that base object, so every mutation site must Record before writing. Insert-only; a rolled-back write leaves its bit.
// Each filter's words are allocated on its first Insert, so every Record* can throw when out of memory, with no overlay
// write done yet; a branch that changed nothing holds none of them.
class BranchChangeFilters {
 public:
  // A read-only view of one of the per-vertex filters below; it re-reads the filter's words on every probe, so one
  // taken before the filter's first insert sees later ones.
  class VertexProbe {
   public:
    explicit VertexProbe(storage::LazyGidFilter const &filter) noexcept : filter_(&filter) {}

    [[nodiscard]] bool MayContain(storage::Gid gid) const noexcept { return filter_->MayContain(gid); }

   private:
    storage::LazyGidFilter const *filter_;
  };

  // 32 KiB per filter; power of two.
  static constexpr size_t kFilterWords = 4096;
  static_assert((kFilterWords & (kFilterWords - 1)) == 0, "kFilterWords must be a power of two");

  // The property-field filter is the one that grows with the graph: it holds one entry per (vertex, property) written.
  static constexpr size_t kMaxPropertyFieldWords = size_t{1} << 20;  // 8 MiB
  static_assert((kMaxPropertyFieldWords & (kMaxPropertyFieldWords - 1)) == 0,
                "kMaxPropertyFieldWords must be a power of two");
  static_assert(kMaxPropertyFieldWords >= kFilterWords);

  explicit BranchChangeFilters(uint64_t base_vertex_count)
      : property_(kFilterWords),
        label_(kFilterWords),
        property_field_(PropertyFieldWords(base_vertex_count)),
        deleted_(kFilterWords),
        vertex_change_(kFilterWords),
        vertex_dropped_(kFilterWords) {}

  BranchChangeFilters(const BranchChangeFilters &) = delete;
  BranchChangeFilters &operator=(const BranchChangeFilters &) = delete;
  BranchChangeFilters(BranchChangeFilters &&) = delete;
  BranchChangeFilters &operator=(BranchChangeFilters &&) = delete;
  ~BranchChangeFilters() = default;

  void RecordLabelChange(storage::Gid gid) {
    label_.Insert(gid);
    vertex_change_.Insert(gid);
    vertex_dropped_.Insert(gid);
  }

  void RecordPropertyChange(storage::Gid gid) { property_.Insert(gid); }

  // Gate (id mod 256, no gid): the label was added to or removed from some base vertex; both must record it. A clear
  // bit lets label scans and HasLabel skip the per-gid work.
  void RecordLabelTouched(storage::LabelId label) noexcept {
    label_touched_gate_[GateWord(label.AsUint())].fetch_or(GateBit(label.AsUint()), std::memory_order_release);
  }

  [[nodiscard]] bool MayHaveLabelTouched(storage::LabelId label) const noexcept {
    return (label_touched_gate_[GateWord(label.AsUint())].load(std::memory_order_acquire) & GateBit(label.AsUint())) !=
           0;
  }

  void RecordPropertyField(storage::Gid gid, storage::PropertyId pid) {
    property_field_.Insert(storage::Gid::FromUint(CombineGidProp(gid, pid)));
    pid_gate_[PidWord(pid)].fetch_or(PidBit(pid), std::memory_order_release);
    vertex_change_.Insert(gid);
  }

  // False if no property field `pid` was ever recorded on this branch.
  [[nodiscard]] bool MayHavePropertyTouched(storage::PropertyId pid) const noexcept {
    return (pid_gate_[PidWord(pid)].load(std::memory_order_acquire) & PidBit(pid)) != 0;
  }

  [[nodiscard]] bool MayHavePropertyFieldChange(storage::Gid gid, storage::PropertyId pid) const noexcept {
    if (!MayHavePropertyTouched(pid)) return false;
    return property_field_.MayContain(storage::Gid::FromUint(CombineGidProp(gid, pid)));
  }

  void RecordVertexDeleted(storage::Gid gid) {
    deleted_.Insert(gid);
    vertex_change_.Insert(gid);
    vertex_dropped_.Insert(gid);
    any_vertex_deleted_.store(true, std::memory_order_release);
  }

  [[nodiscard]] bool MayHaveVertexDeleted(storage::Gid gid) const noexcept {
    return any_vertex_deleted_.load(std::memory_order_acquire) && deleted_.MayContain(gid);
  }

  [[nodiscard]] bool MayHaveAnyVertexDeleted() const noexcept {
    return any_vertex_deleted_.load(std::memory_order_acquire);
  }

  // Probes for an index scan. Dropped: false if the branch never deleted the base vertex nor changed its labels,
  // the rows a label scan can lose (a property write does not feed it, so it stays sparse when a branch only rewrites
  // properties). Change: false if the branch also never wrote any of its properties; one probe that stands in for the
  // deleted, label and property-field filters. Both are insert-only, like them.
  [[nodiscard]] VertexProbe VertexDroppedProbe() const noexcept { return VertexProbe(vertex_dropped_); }

  [[nodiscard]] VertexProbe VertexChangeProbe() const noexcept { return VertexProbe(vertex_change_); }

  [[nodiscard]] bool MayHaveLabelChange(storage::Gid gid) const noexcept { return label_.MayContain(gid); }

  [[nodiscard]] bool MayHavePropertyChange(storage::Gid gid) const noexcept { return property_.MayContain(gid); }

 private:
  using LazyGidFilter = storage::LazyGidFilter;

  [[nodiscard]] static constexpr size_t PropertyFieldWords(uint64_t base_vertex_count) noexcept {
    size_t const wanted = std::bit_ceil(static_cast<size_t>(base_vertex_count / 2) | 1U);
    return std::clamp(wanted, kFilterWords, kMaxPropertyFieldWords);
  }

  // A real hash, not an XOR: XOR of small structured integers collides systematically.
  [[nodiscard]] static uint64_t CombineGidProp(storage::Gid gid, storage::PropertyId pid) noexcept {
    return absl::HashOf(gid.AsUint(), pid.AsUint());
  }

  // Aliased ids (id mod 256) only yield false positives.
  static constexpr size_t kPidGateBits = 256;

  [[nodiscard]] static size_t GateWord(uint64_t id) noexcept { return (id % kPidGateBits) >> 6U; }

  [[nodiscard]] static uint64_t GateBit(uint64_t id) noexcept { return 1ULL << (id & 63U); }

  [[nodiscard]] static size_t PidWord(storage::PropertyId pid) noexcept { return GateWord(pid.AsUint()); }

  [[nodiscard]] static uint64_t PidBit(storage::PropertyId pid) noexcept { return GateBit(pid.AsUint()); }

  std::array<std::atomic<uint64_t>, kPidGateBits / 64> pid_gate_{};
  std::array<std::atomic<uint64_t>, kPidGateBits / 64> label_touched_gate_{};
  std::atomic<bool> any_vertex_deleted_{false};
  LazyGidFilter property_;
  LazyGidFilter label_;
  LazyGidFilter property_field_;
  LazyGidFilter deleted_;
  LazyGidFilter vertex_change_;
  LazyGidFilter vertex_dropped_;
};

}  // namespace memgraph::versioning
