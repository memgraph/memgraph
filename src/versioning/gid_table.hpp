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

#include <atomic>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <thread>
#include <utility>

#include <boost/container/small_vector.hpp>

#include "storage/v2/id_types.hpp"
#include "utils/db_aware_allocator.hpp"

namespace memgraph::versioning {

// A lock-free table of heap-allocated `T` keyed by gid, for gids below a floor fixed at construction. One entry per
// kSpanGids gids, 0 if empty. Low bits tag the entry: kLocked while a writer holds the span, kDense if it points at
// kSpanGids slots instead of a Chunk. A sparse span is a sorted Chunk, grown by doubling; a full chunk of kDenseCap
// entries switches the span, one way, to the slot array. Lookups take no lock but retry while a writer shifts entries
// in the same span. Entries are never removed. Replaced chunks are freed at destruction, as readers may still be
// inside them. Owns the `T`s (deleted through ArenaAwareDeleter<T>).
template <typename T>
class GidTable {
 public:
  static constexpr unsigned kSpanLog2 = 12;
  static constexpr size_t kSpanGids = size_t{1} << kSpanLog2;  // gids per table entry
  static constexpr size_t kDenseCap = 1024;  // a full chunk of this capacity switches its span to a dense array
  static_assert(kDenseCap < kSpanGids);

  // `gid_floor`: every gid published is below it. The span array is allocated and zeroed eagerly, ceil(floor / 4096)
  // entries of 8 B per table (2 MB per billion gids, a tiny fraction of what main holds for them), and each branch
  // holds a vertex and an edge table.
  explicit GidTable(uint64_t gid_floor) : floor_(gid_floor), span_count_((gid_floor + kSpanGids - 1) >> kSpanLog2) {
    if (span_count_ == 0) return;
    spans_ = static_cast<std::atomic<uintptr_t> *>(memory::DbAllocateBytes(span_count_ * sizeof(std::atomic<uintptr_t>),
                                                                           memory::tls_db_arena_state.arena,
                                                                           alignof(std::atomic<uintptr_t>)));
    for (size_t i = 0; i < span_count_; ++i) std::construct_at(&spans_[i], uintptr_t{0});
  }

  GidTable(const GidTable &) = delete;
  GidTable &operator=(const GidTable &) = delete;

  ~GidTable() {
    for (size_t i = 0; i < span_count_; ++i) {
      const uintptr_t entry = spans_[i].load(std::memory_order_relaxed);
      if (Pointer(entry) == 0) continue;
      if (IsDense(entry)) {
        auto *slots = Slots(entry);
        for (size_t k = 0; k < kSpanGids; ++k) {
          memory::ArenaAwareDeleter<T>{}(slots[k].load(std::memory_order_relaxed));
        }
        memory::DbDeallocateBytes(slots, kSpanGids * sizeof(void *), alignof(void *));
        continue;
      }
      Chunk *chunk = AsChunk(entry);
      for (size_t k = 0, n = chunk->count.load(std::memory_order_relaxed); k < n; ++k) {
        memory::ArenaAwareDeleter<T>{}(chunk->Ptrs()[k].load(std::memory_order_relaxed));
      }
      Free(chunk);
    }
    for (const Chunk *chunk = retired_.load(std::memory_order_relaxed); chunk != nullptr;) {
      const Chunk *next = chunk->next_retired;
      Free(chunk);
      chunk = next;
    }
    if (spans_ != nullptr) {
      memory::DbDeallocateBytes(spans_, span_count_ * sizeof(std::atomic<uintptr_t>), alignof(std::atomic<uintptr_t>));
    }
  }

  uint64_t Floor() const noexcept { return floor_; }

  // The `T` published for `gid`, or null.
  T *Lookup(storage::Gid gid) const noexcept {
    const uint64_t g = gid.AsUint();
    if (g >= floor_) return nullptr;
    const uintptr_t entry = spans_[g >> kSpanLog2].load(std::memory_order_acquire);
    if (Pointer(entry) == 0) return nullptr;
    const auto offset = static_cast<unsigned>(g & (kSpanGids - 1));
    if (IsDense(entry)) return Slots(entry)[offset].load(std::memory_order_acquire);
    return LookupIn(AsChunk(entry), offset);
  }

  // Makes `value` the one for `gid` (below the floor) unless one exists; returns the one that stands. The caller keeps
  // ownership of `value` unless the result equals it. A throw publishes nothing.
  // @throw utils::OutOfMemoryException, std::bad_alloc
  T *Publish(storage::Gid gid, T *value) {
    const uint64_t g = gid.AsUint();
    auto &entry = spans_[g >> kSpanLog2];
    const auto offset = static_cast<unsigned>(g & (kSpanGids - 1));

    // Spin on the entry's lock bit; the unlock stores the entry's new value (a bigger chunk after growth). The holder
    // runs one publish into this span: no nested lock, at most one allocation.
    uintptr_t current = entry.load(std::memory_order_relaxed);
    for (;;) {
      if ((current & kLocked) != 0) {
        std::this_thread::yield();
        current = entry.load(std::memory_order_relaxed);
      } else if (entry.compare_exchange_weak(
                     current, current | kLocked, std::memory_order_acquire, std::memory_order_relaxed)) {
        break;
      }
    }

    struct Unlock {
      std::atomic<uintptr_t> &entry;
      uintptr_t value;

      ~Unlock() { entry.store(value, std::memory_order_release); }
    } unlock{entry, current};

    if (IsDense(current)) {
      auto &slot = Slots(current)[offset];
      if (auto *existing = slot.load(std::memory_order_relaxed); existing != nullptr) return existing;
      slot.store(value, std::memory_order_release);
      return value;
    }
    Chunk *chunk = AsChunk(current);
    unsigned n = 0;
    unsigned index = 0;
    if (chunk != nullptr) {
      n = chunk->count.load(std::memory_order_relaxed);
      index = LowerBound(chunk, n, offset);
      if (index < n && chunk->Keys()[index].load(std::memory_order_relaxed) == offset) {
        return chunk->Ptrs()[index].load(std::memory_order_relaxed);
      }
    }
    if (chunk != nullptr && n == chunk->cap && n >= kDenseCap) {
      unlock.value = reinterpret_cast<uintptr_t>(BuildDense(chunk, offset, value)) | kDense;
      Retire(chunk);
      return value;
    }
    if (chunk == nullptr || n == chunk->cap) {
      Chunk *grown = BuildChunk(chunk, chunk == nullptr ? 1 : size_t{chunk->cap} * 2, index, offset, value);
      unlock.value = reinterpret_cast<uintptr_t>(grown);
      if (chunk != nullptr) Retire(chunk);
      return value;
    }
    auto *ptrs = chunk->Ptrs();
    auto *keys = chunk->Keys();
    const bool middle = index < n;
    if (middle) {
      chunk->seq.store(chunk->seq.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
      std::atomic_thread_fence(std::memory_order_release);
      for (unsigned i = n; i > index; --i) {
        keys[i].store(keys[i - 1].load(std::memory_order_relaxed), std::memory_order_relaxed);
        ptrs[i].store(ptrs[i - 1].load(std::memory_order_relaxed), std::memory_order_relaxed);
      }
    }
    keys[index].store(static_cast<uint16_t>(offset), std::memory_order_relaxed);
    ptrs[index].store(value, std::memory_order_relaxed);
    chunk->count.store(static_cast<uint16_t>(n + 1), std::memory_order_release);
    if (middle) chunk->seq.store(chunk->seq.load(std::memory_order_relaxed) + 1, std::memory_order_release);
    return value;
  }

  // Calls `fn(value)` for every published `T` in ascending gid order until it returns false. Concurrent publishers may
  // or may not be visited. Returns true if every `T` was visited.
  template <std::predicate<T *> Fn>
  bool ForEach(Fn &&fn) const {
    boost::container::small_vector<T *, 64> snapshot;
    for (size_t i = 0; i < span_count_; ++i) {
      const uintptr_t entry = spans_[i].load(std::memory_order_acquire);
      if (Pointer(entry) == 0) continue;
      snapshot.clear();
      if (IsDense(entry)) {
        for (size_t k = 0; k < kSpanGids; ++k) {
          if (auto *value = Slots(entry)[k].load(std::memory_order_acquire); value != nullptr) {
            snapshot.push_back(value);
          }
        }
      } else {
        const Chunk *chunk = AsChunk(entry);
        SeqRead(chunk, [&] {
          snapshot.clear();
          for (size_t k = 0, n = chunk->count.load(std::memory_order_acquire); k < n; ++k) {
            snapshot.push_back(chunk->Ptrs()[k].load(std::memory_order_relaxed));
          }
          return true;
        });
      }
      for (auto *value : snapshot) {
        if (!fn(value)) return false;
      }
    }
    return true;
  }

 private:
  static_assert(kSpanLog2 <= 16, "offsets are 16-bit");
  static_assert(std::atomic<uintptr_t>::is_always_lock_free && std::atomic<T *>::is_always_lock_free &&
                std::atomic<uint16_t>::is_always_lock_free && std::atomic<uint32_t>::is_always_lock_free);
  static constexpr uintptr_t kLocked = 1;
  static constexpr uintptr_t kDense = 2;

  struct Chunk {
    std::atomic<uint32_t> seq{0};  // odd while an in-place middle insert shifts entries
    std::atomic<uint16_t> count{0};
    uint16_t cap{0};
    const Chunk *next_retired{nullptr};  // while on `retired_`

    // `cap` value pointers (this + 1), then `cap` offsets; the first `count` of each are live, sorted by offset.

    std::atomic<T *> *Ptrs() const noexcept {
      return reinterpret_cast<std::atomic<T *> *>(const_cast<Chunk *>(this) + 1);
    }

    std::atomic<uint16_t> *Keys() const noexcept { return reinterpret_cast<std::atomic<uint16_t> *>(Ptrs() + cap); }

    static size_t BytesFor(size_t cap) noexcept { return sizeof(Chunk) + cap * (sizeof(void *) + sizeof(uint16_t)); }

    size_t Bytes() const noexcept { return BytesFor(cap); }
  };

  static_assert(sizeof(Chunk) == 16 && alignof(Chunk) == alignof(void *));

  static uintptr_t Pointer(uintptr_t entry) noexcept { return entry & ~(kLocked | kDense); }

  static bool IsDense(uintptr_t entry) noexcept { return (entry & kDense) != 0; }

  static Chunk *AsChunk(uintptr_t entry) noexcept { return reinterpret_cast<Chunk *>(Pointer(entry)); }

  static std::atomic<T *> *Slots(uintptr_t entry) noexcept {
    return reinterpret_cast<std::atomic<T *> *>(Pointer(entry));
  }

  static void Free(const Chunk *chunk) noexcept {
    memory::DbDeallocateBytes(const_cast<Chunk *>(chunk), chunk->Bytes(), alignof(Chunk));
  }

  // Readers may still be inside `chunk` (a lock-free Lookup holds no lock), so a replaced chunk or dense array is
  // freed only at destruction. Never free on replace or compact: that would be a use-after-free for a stale reader.
  void Retire(Chunk *chunk) noexcept {
    chunk->next_retired = retired_.load(std::memory_order_relaxed);
    while (!retired_.compare_exchange_weak(
        chunk->next_retired, chunk, std::memory_order_release, std::memory_order_relaxed)) {
    }
  }

  // Runs `read` on `chunk` until no in-place middle insert overlapped it.
  template <typename Read>
  static auto SeqRead(const Chunk *chunk, Read &&read) noexcept(noexcept(read())) {
    for (;;) {
      const uint32_t seq = chunk->seq.load(std::memory_order_acquire);
      if ((seq & 1) == 0) {
        auto result = read();
        std::atomic_thread_fence(std::memory_order_acquire);
        if (chunk->seq.load(std::memory_order_relaxed) == seq) return result;
      } else {
        std::this_thread::yield();
      }
    }
  }

  static unsigned LowerBound(const Chunk *chunk, unsigned n, unsigned offset) noexcept {
    const auto *keys = chunk->Keys();
    unsigned lo = 0;
    unsigned hi = n;
    while (lo < hi) {
      const unsigned mid = (lo + hi) / 2;
      if (keys[mid].load(std::memory_order_relaxed) < offset) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    return lo;
  }

  // preserve_most keeps the callers' fast path free of register saves.
  [[gnu::noinline, clang::preserve_most]] static T *LookupIn(const Chunk *chunk, unsigned offset) noexcept {
    return SeqRead(chunk, [&]() noexcept -> T * {
      const unsigned n = chunk->count.load(std::memory_order_acquire);
      const unsigned i = LowerBound(chunk, n, offset);
      if (i < n && chunk->Keys()[i].load(std::memory_order_relaxed) == offset) {
        return chunk->Ptrs()[i].load(std::memory_order_relaxed);
      }
      return nullptr;
    });
  }

  // A chunk of capacity `cap` holding `old`'s entries (may be null) plus `value` inserted at `index`.
  // @throw utils::OutOfMemoryException, std::bad_alloc
  static Chunk *BuildChunk(const Chunk *old, size_t cap, unsigned index, unsigned offset, T *value) {
    auto *chunk = static_cast<Chunk *>(
        memory::DbAllocateBytes(Chunk::BytesFor(cap), memory::tls_db_arena_state.arena, alignof(Chunk)));
    std::construct_at(chunk);
    chunk->cap = static_cast<uint16_t>(cap);
    auto *ptrs = chunk->Ptrs();
    auto *keys = chunk->Keys();
    for (size_t i = 0; i < cap; ++i) {
      std::construct_at(&ptrs[i], nullptr);
      std::construct_at(&keys[i], uint16_t{0});
    }
    const unsigned n = old != nullptr ? old->count.load(std::memory_order_relaxed) : 0;
    for (unsigned i = 0; i < index; ++i) {
      keys[i].store(old->Keys()[i].load(std::memory_order_relaxed), std::memory_order_relaxed);
      ptrs[i].store(old->Ptrs()[i].load(std::memory_order_relaxed), std::memory_order_relaxed);
    }
    keys[index].store(static_cast<uint16_t>(offset), std::memory_order_relaxed);
    ptrs[index].store(value, std::memory_order_relaxed);
    for (unsigned i = index; i < n; ++i) {
      keys[i + 1].store(old->Keys()[i].load(std::memory_order_relaxed), std::memory_order_relaxed);
      ptrs[i + 1].store(old->Ptrs()[i].load(std::memory_order_relaxed), std::memory_order_relaxed);
    }
    chunk->count.store(static_cast<uint16_t>(n + 1), std::memory_order_relaxed);
    return chunk;
  }

  // A dense array holding `old`'s entries plus `value` at `offset`.
  // @throw utils::OutOfMemoryException, std::bad_alloc
  static std::atomic<T *> *BuildDense(const Chunk *old, unsigned offset, T *value) {
    auto *slots = static_cast<std::atomic<T *> *>(
        memory::DbAllocateBytes(kSpanGids * sizeof(void *), memory::tls_db_arena_state.arena, alignof(void *)));
    for (size_t i = 0; i < kSpanGids; ++i) std::construct_at(&slots[i], nullptr);
    for (unsigned i = 0, n = old->count.load(std::memory_order_relaxed); i < n; ++i) {
      slots[old->Keys()[i].load(std::memory_order_relaxed)].store(old->Ptrs()[i].load(std::memory_order_relaxed),
                                                                  std::memory_order_relaxed);
    }
    slots[offset].store(value, std::memory_order_relaxed);
    return slots;
  }

  uint64_t floor_;
  size_t span_count_;
  std::atomic<uintptr_t> *spans_{nullptr};
  std::atomic<const Chunk *> retired_{nullptr};
};

}  // namespace memgraph::versioning
