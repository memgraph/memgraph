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

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>

#include "utils/logging.hpp"
#include "utils/skip_list.hpp"

namespace memgraph::storage {

class NameIdMapper {
 private:
  struct MapNameToId {
    std::string name;
    uint64_t id;

    bool operator<(const MapNameToId &other) const { return name < other.name; }

    bool operator==(const MapNameToId &other) const { return name == other.name; }

    bool operator<(const std::string_view other) const { return name < other; }

    bool operator==(const std::string_view other) const { return name == other; }
  };

  struct MapIdToName {
    uint64_t id;
    std::string name;

    bool operator<(const MapIdToName &other) const { return id < other.id; }

    bool operator==(const MapIdToName &other) const { return id == other.id; }

    bool operator<(uint64_t other) const { return id < other; }

    bool operator==(uint64_t other) const { return id == other; }
  };

 public:
  explicit NameIdMapper() = default;

  NameIdMapper(const NameIdMapper &) = delete;
  NameIdMapper &operator=(const NameIdMapper &) = delete;
  NameIdMapper(NameIdMapper &&) = delete;
  NameIdMapper &operator=(NameIdMapper &&) = delete;

  virtual ~NameIdMapper() = default;

  /// @throw std::bad_alloc if unable to insert a new mapping
  virtual uint64_t NameToId(const std::string_view name) {
    auto &slot = SlotOf(name);
    if (const auto id = CachedId(slot, name)) return *id;
    auto name_to_id_acc = name_to_id_.access();
    auto found = name_to_id_acc.find(name);
    if (found == name_to_id_acc.end()) {
      const uint64_t new_id = counter_.fetch_add(1, std::memory_order_acq_rel);
      // id->name goes in first, so a visible name->id entry has its id->name entry.
      // If another thread inserts the name first, `insert` returns its id; `new_id` and its id->name entry go unused.
      id_to_name_.access().insert({.id = new_id, .name = std::string(name)});
      found = name_to_id_acc.insert({.name = std::string(name), .id = new_id}).first;
      finished_inserts_.fetch_add(1, std::memory_order_release);  // also on a lost race: it took a counter_ step too
    }
    slot.store(&*found, std::memory_order_release);
    return found->id;
  }

  /// The id of a name the mapper holds, or nullopt; unlike NameToId it inserts nothing.
  virtual std::optional<uint64_t> NameToIdIfExists(const std::string_view name) const {
    auto &slot = SlotOf(name);
    if (const auto id = CachedId(slot, name)) return id;
    auto name_to_id_acc = name_to_id_.access();
    auto found = name_to_id_acc.find(name);
    // A miss is not cached: a later NameToId may insert the name.
    if (found == name_to_id_acc.end()) return std::nullopt;
    slot.store(&*found, std::memory_order_release);
    return found->id;
  }

  /// Read before a lookup that misses. While NoInsertStartedSince(it) holds, no vertex can carry the missed name.
  uint64_t FinishedInserts() const { return finished_inserts_.load(std::memory_order_acquire); }

  /// counter_ counts started inserts, so equality means none was in flight at `finished` and none began after.
  bool NoInsertStartedSince(uint64_t finished) const { return counter_.load(std::memory_order_acquire) == finished; }

  // NOTE: Currently this function returns a `const std::string &` instead of a
  // `std::string` to avoid making unnecessary copies of the string.
  // Usually, this wouldn't be correct because the accessor to the
  // `utils::SkipList` is destroyed in this function and that removes the
  // guarantee that the reference to the value contained in the list will be
  // valid.
  // Currently, we never delete anything from the `utils::SkipList` so the
  // references will always be valid. If you change this class to remove unused
  // names, be sure to change the signature of this function.
  virtual const std::string &IdToName(uint64_t id) {
    auto maybe_name = MaybeIdToName(id);
    MG_ASSERT(maybe_name.has_value(), "Trying to get a name for an invalid ID!");
    return maybe_name.value();
  }

  // Resets the mapper to empty, e.g. to scrub a storage after a failed recovery.
  // Must not run concurrently with a lookup or while IdToName references are held.
  virtual void Clear() {
    for (auto &slot : hit_cache_) slot.store(nullptr, std::memory_order_release);
    name_to_id_.clear();
    id_to_name_.clear();
    counter_.store(0, std::memory_order_release);
    finished_inserts_.store(0, std::memory_order_release);
  }

  // Frees accessor-id blocks. Readers use const accessors, which never free them; storage GC calls this.
  void RunGc() {
    name_to_id_.run_gc();
    id_to_name_.run_gc();
  }

  uint64_t IdBlockCount() { return name_to_id_.gc_block_count() + id_to_name_.gc_block_count(); }

 protected:
  std::optional<std::reference_wrapper<const std::string>> MaybeIdToName(uint64_t id) const {
    auto id_to_name_acc = id_to_name_.access();
    auto result = id_to_name_acc.find(id);
    if (result == id_to_name_acc.end()) {
      return std::nullopt;
    }
    return result->name;
  }

  static constexpr size_t kHitCacheSlots = 4096;
  using HitSlot = std::atomic<const MapNameToId *>;

  HitSlot &SlotOf(std::string_view name) const {
    return hit_cache_[std::hash<std::string_view>{}(name) % kHitCacheSlots];
  }

  static std::optional<uint64_t> CachedId(const HitSlot &slot, std::string_view name) {
    const auto *entry = slot.load(std::memory_order_acquire);
    if (entry == nullptr || entry->name != name) return std::nullopt;
    return entry->id;
  }

  std::atomic<uint64_t> counter_{0};
  std::atomic<uint64_t> finished_inserts_{0};  // trails counter_; equal once every started insert is in name_to_id_
  // Points at name->id entries, freed only by Clear(); a hit needs no SkipList accessor. Reads fill it (mutable).
  // Own cache lines: a SkipList miss writes accessor counters in the members around it.
  alignas(64) mutable std::array<HitSlot, kHitCacheSlots> hit_cache_{};
  utils::SkipListDb<MapNameToId> name_to_id_;
  utils::SkipListDb<MapIdToName> id_to_name_;
};
}  // namespace memgraph::storage
