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

#include <spdlog/spdlog.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <boost/container/container_fwd.hpp>
#include <cmath>
#include <compare>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <random>
#include <utility>
#include <vector>

#include "utils/bound.hpp"
#include "utils/counter.hpp"
#include "utils/db_aware_allocator.hpp"
#include "utils/linux.hpp"
#include "utils/logging.hpp"
#include "utils/math.hpp"
#include "utils/memory.hpp"
#include "utils/memory_tracker.hpp"
#include "utils/on_scope_exit.hpp"
#include "utils/rw_spin_lock.hpp"
#include "utils/spin_lock.hpp"
#include "utils/stack.hpp"

// This code heavily depends on atomic operations. For a more detailed
// description of how exactly atomic operations work, see:
// https://www.codeproject.com/Articles/1183423/We-make-a-std-shared-mutex-times-faster
// How the specified memory fences influence the generated assembler
// instructions, see: https://www.cl.cam.ac.uk/~pes20/cpp/cpp0xmappings.html

namespace memgraph::utils {

enum class GCPolicy : uint8_t { Random, DoNotRun };

/// This is the maximum height of the list. This value shouldn't be changed from
/// this value because it isn't practical to have skip lists that have larger
/// heights than 32. The probability of heights larger than 32 gets extremely
/// small. Also, the internal implementation can handle a maximum height of 32
/// primarily becase of the height generator (see the `gen_height` function).
constexpr uint64_t kSkipListMaxHeight = 32;

/// Bitmask controlling how often `clear()` reports progress: one call per 2^12 destroyed nodes. Sized for the worst
/// case rather than the typical one -- node teardown cost varies with what the node owns and with allocator pressure,
/// and a caller reporting liveness to a peer needs the guarantee to hold under load, not just on a good day. Lowering
/// it does not change the per-node cost, which is an increment, a mask and a predicted-not-taken branch either way;
/// it only makes the (already amortised) callback fire more often.
constexpr uint64_t kClearProgressMask = (1UL << 12) - 1;

/// This is the height that a node that is accessed from the list has to have in
/// order for garbage collection to be triggered. This causes the garbage
/// collection to be probabilistically triggered on each operation with the
/// list. Each thread that accesses the list can perform garbage collection. The
/// level is determined empirically using benchmarks. A smaller height means
/// that the garbage collection will be triggered more often.
constexpr uint64_t kSkipListGcHeightTrigger = 16;

/// This is the highest layer that will be used by default for item count
/// estimation. It was determined empirically using benchmarks to have an
/// optimal trade-off between performance and accuracy. The function will have
/// an expected maximum error of less than 20% when the key matches 100k
/// elements.
constexpr int kSkipListCountEstimateDefaultLayer = 10;

/// These variables define the storage sizes for the SkipListGc. The internal
/// storage of the GC and the Stack storage used within the GC are all
/// optimized to have block sizes that are a whole multiple of the memory page
/// size.
constexpr uint64_t kSkipListGcBlockSize = 8189;
constexpr uint64_t kSkipListGcStackSize = 8190;

namespace detail {

bool &SkipListGcRunning();
bool IsSkipListGcRunning();

class SkipListGcMarker {
 public:
  SkipListGcMarker() { SkipListGcRunning() = true; }

  ~SkipListGcMarker() { SkipListGcRunning() = false; }
};

auto thread_local_mt19937() -> std::mt19937 &;

struct SkipListNode_base {
  // This function generates a binomial distribution using the same technique
  // described here: http://ticki.github.io/blog/skip-lists-done-right/ under
  // "O(1) level generation". The only exception in this implementation is that
  // the special case of 0 is handled correctly. When 0 is passed to `ffs` it
  // returns 0 which is an invalid height. To make the distribution binomial
  // this value is then mapped to `kSkipListMaxSize`.
  static uint8_t gen_height() {
    static_assert(kSkipListMaxHeight <= 32,
                  "utils::SkipList::gen_height is implemented only for heights "
                  "up to 32!");
    uint32_t value = thread_local_mt19937()();
    if (value < 1UL << (32 - kSkipListMaxHeight)) return kSkipListMaxHeight;
    // The value should have exactly `kSkipListMaxHeight` bits.
    value >>= (32 - kSkipListMaxHeight);
    // ffs = find first set
    //       ^    ^     ^
    return static_cast<uint8_t>(__builtin_ffs(value));
  }
};

template <typename Alloc>
void *allocate_bytes(Alloc &alloc, size_t size, size_t align) {
  if constexpr (requires { alloc.allocate_bytes(size, align); }) {
    return alloc.allocate_bytes(size, align);
  } else {
    return alloc.resource()->allocate(size, align);
  }
}

template <typename Alloc>
void deallocate_bytes(Alloc &alloc, void *ptr, size_t size, size_t align) {
  if constexpr (requires { alloc.deallocate_bytes(ptr, size, align); }) {
    alloc.deallocate_bytes(ptr, size, align);
  } else {
    alloc.resource()->deallocate(ptr, size, align);
  }
}
}  // namespace detail

/// This is the Node object that represents each element stored in the list. The
/// array of pointers to the next nodes is declared here to a size of 0 so that
/// we can dynamically allocate different sizes of memory for nodes of different
/// heights. Because the array is of length 0 its size is also 0. That means
/// that `sizeof(SkipListNode<TObj>)` is equal to the size of all members
/// without the `nexts` member. When we allocate memory for the node we allocate
/// `sizeof(SkipListNode<TObj>) + height * sizeof(std::atomic<SkipListNode<TObj>
/// *>)`.
///
/// The allocated memory is then used like this:
/// [      Node      ][Node*][Node*][Node*]...[Node*]
///         |            |      |      |         |
///         |            0      1      2      height-1
/// |----------------||-----------------------------|
///   space for the         space for pointers
///   Node structure         to the next Node
template <typename TObj>
struct SkipListNode {
  template <typename TObjUniv>
  SkipListNode(uint8_t height, TObjUniv &&object) : obj(std::forward<TObjUniv>(object)), height(height) {}

  // The items here are carefully placed to minimize padding gaps.

  TObj obj;
  SpinLock lock{};
  std::atomic<bool> marked{false};
  std::atomic<bool> fully_linked{false};
  static_assert(std::numeric_limits<uint8_t>::max() >= kSkipListMaxHeight, "Maximum height doesn't fit in uint8_t");
  uint8_t height;
  // uint8_t PAD;
  std::atomic<SkipListNode *> nexts[0];
};

/// Maximum size of a single SkipListNode instance.
///
/// This can be used to tune the pool allocator for SkipListNode instances.
template <typename TObj>
constexpr size_t MaxSkipListNodeSize() {
  return sizeof(SkipListNode<TObj>) + kSkipListMaxHeight * sizeof(std::atomic<SkipListNode<TObj> *>);
}

template <typename TObj>
constexpr size_t SkipListNodeAlign() {
  return std::max(alignof(SkipListNode<TObj>), alignof(std::atomic<SkipListNode<TObj> *>));
}

/// Get the size in bytes of the given SkipListNode instance.
template <typename TObj>
size_t SkipListNodeSize(const SkipListNode<TObj> &node) {
  return sizeof(node) + node.height * sizeof(std::atomic<SkipListNode<TObj> *>);
}

/// The filtered range count stops on the first layer sampling this many matches, enough to scale up tightly...
constexpr uint64_t kSkipListCountSampleMatches = 64;
/// ...or this many range nodes, so a sparse filter's walk stays bounded.
constexpr uint64_t kSkipListCountSampleRange = 1024;
/// A group counted for an average group size is exact up to this many entries, and a layer estimate past it.
constexpr uint64_t kSkipListGroupSampleMatches = 16;
/// An average group size walks a list of up to this many entries whole, and samples a layer of about this many past it.
constexpr uint64_t kSkipListGroupSampleNodes = 64;
/// A layer walk, layer 0's included, aborts past this many range nodes: twice the stop, as the layer above held fewer.
constexpr uint64_t kSkipListCountMaxLayerWalk = 2 * kSkipListCountSampleRange;

/// What a filtered range count measured, rather than what a caller should believe. `sampled` items passed the filter
/// on `layer`, which holds a 1-in-2^layer sample of the range, so the count is `estimate()` and nothing below
/// `resolution()` can be told from nothing at all. A caller that must not read an unresolved range as empty applies
/// its own floor.
struct FilteredRangeCount {
  uint64_t sampled{};
  /// Items on `layer` between the bounds, whether they passed the filter or not. A walk reaching them is work a
  /// caller pays for, and it is resolved better than `sampled`, since the range can never be sparser than itself.
  uint64_t visited{};
  uint8_t layer{};
  /// Every item in the range was visited, so `sampled` is the count itself and a zero means the range really is empty.
  bool exact{};

  uint64_t estimate() const { return sampled << layer; }

  uint64_t range_estimate() const { return visited << layer; }

  uint64_t resolution() const { return uint64_t{1} << layer; }

  friend bool operator==(FilteredRangeCount const &, FilteredRangeCount const &) = default;
};

/// A helper function for determining the skip list layer used for estimating
/// the number of elements in, e.g. a database index. The lower layer we use,
/// the better approximation we get (if we use the lowest layer, we get the
/// exact numbers). However, lower skip list layers contain more elements so we
/// must iterate through more items to get the estimate.
///
/// Our goal is to achieve balance between execution time and approximation
/// precision. The expected number of elements at the k-th skip list layer is N
/// * (1/2)^(k-1), where N is the skip-list size. We choose to iterate through
/// no more than sqrt(N) items for large N when calculating the estimate, so we
/// need to choose the skip-list layer such that N * (1/2)^(k-1) <= sqrt(N).
/// That is equivalent to k >= 1 + 1/2 * log2(N), so we choose k to be 1 +
/// ceil(log2(N) / 2).
///
/// For N small enough (arbitrarily chosen to be 500), we will just use the
/// lowest layer to get the exact numbers. Mostly because this makes writing
/// tests easier.
constexpr uint8_t SkipListLayerForCountEstimation(const uint64_t N) {
  if (N <= 500) return 1;
  return static_cast<uint8_t>(std::min(1 + (utils::Log2(N) + 1) / 2, utils::kSkipListMaxHeight));
}

/// The layer a sample of about @p target_samples items is taken from. Layer 0 holds every item and each layer up
/// holds about half of the one below, so the highest layer whose expected population still reaches the target is the
/// one that visits fewest nodes for the resolution asked for. A target the list cannot meet walks layer 0, which
/// samples every item.
constexpr uint8_t SkipListLayerForSampleCount(const uint64_t N, const uint64_t target_samples) {
  if (target_samples == 0 || N <= target_samples) return 0;
  return static_cast<uint8_t>(std::min<uint64_t>(utils::Log2(N / target_samples), utils::kSkipListMaxHeight - 1));
}

/// This function is written with the same intent as the function above except
/// that it uses slightly higher layers for estimation because the
/// `average_number_of_equals` estimate has a larger time complexity than the
/// `*count` estimates.
constexpr uint8_t SkipListLayerForAverageEqualsEstimation(const uint64_t N) {
  if (N <= 500) return 1;
  return static_cast<uint8_t>(std::min(1 + ((utils::Log2(N) * 2) / 3 + 1), utils::kSkipListMaxHeight));
}

/// Returns the expected number of elements at the k-th layer of a skip list.
/// The formula is N * (1/2)^(k-1), where N is the total number of elements
/// and k is the layer (1-indexed, where layer 1 is the bottom layer).
///
/// @param N Total number of elements in the skip list
/// @param k Layer number (1-indexed, where 1 is the bottom layer)
/// @return Expected number of elements at the k-th layer
constexpr uint64_t ExpectedSizeAtLayer(const uint64_t N, const uint8_t k) {
  if (k <= 1) return N;  // Bottom layer contains all elements
  if (N == 0) return 0;  // Empty skip list

  // Calculate (1/2)^(k-1) using bit shifting for efficiency
  // (1/2)^(k-1) = 1 / (2^(k-1))
  const uint8_t power = k - 1;
  if (power >= 64) return 0;  // Result would be too small to represent

  return N >> power;
}

/// The skip list doesn't have built-in reclamation of removed nodes (objects).
/// This class handles all operations necessary to remove the nodes safely.
///
/// Each accessor is given a monotonically increasing ID. When a node is
/// collected (after the skip list has already unlinked it so no new accessor
/// can reach it) the ID of the newest currently-alive accessor is recorded.
/// The node can be freed once that accessor has been destroyed; older ones
/// must have been destroyed too (ReleaseId records a strict prefix of dead ids).
///
/// Released IDs are stored in a doubly-linked list of Blocks, each holding
/// alive/dead bits for ~500k accessors. ReleaseId is lock-free (atomic
/// fetch_or). GC walks the blocks to find `live_horizon` (one past the last
/// released id) and frees every pending node whose tag is < live_horizon.
/// Fully-dead interior blocks are destroyed in the same pass; the most recent
/// block is kept so the head pointer stays valid for concurrent ReleaseId.
template <typename TObj, typename Alloc = utils::Allocator<char>>
class SkipListGc final {
 private:
  using TNode = SkipListNode<TObj>;
  using TDeleted = std::pair<uint64_t, TNode *>;
  using TLocalStack = Stack<TDeleted, kSkipListGcStackSize>;

  static constexpr uint64_t kIdsInField = sizeof(uint64_t) * 8;
  static constexpr uint64_t kIdsInBlock = kSkipListGcBlockSize * kIdsInField;

  struct Block {
    std::atomic<Block *> prev;
    std::atomic<Block *> succ;
    uint64_t first_id;
    std::atomic<uint64_t> field[kSkipListGcBlockSize];
  };

  // Allocate a new head block if the caller's snapshot of head_ still matches.
  // Otherwise another thread already extended the chain; return that new head.
  Block *AllocateBlock(Block *expected_head) noexcept {
    // Suppress the tracked-OOM path here: ReleaseId runs from noexcept Accessor
    // destructors / move-assignment, and a tracked OutOfMemoryException escaping a
    // destructor would std::terminate. (A genuine system bad_alloc still terminates
    // via the noexcept boundary; this only guards the Memgraph memory-tracker path.)
    utils::MemoryTracker::OutOfMemoryExceptionBlocker oom_blocker;
    auto guard = std::lock_guard{lock_};
    Block *curr_head = head_.load(std::memory_order_acquire);
    if (curr_head != expected_head) return curr_head;

    using BlockAlloc = typename std::allocator_traits<Alloc>::template rebind_alloc<Block>;
    BlockAlloc block_allocator(alloc_);
    Block *block = block_allocator.allocate(1);
    // `calloc` would be faster, but the API has no such call.
    memset(block, 0, sizeof(Block));
    // Block constructor should not throw.
    new (block) Block{};
    block->prev.store(curr_head, std::memory_order_release);
    block->succ.store(nullptr, std::memory_order_release);
    block->first_id = last_id_;
    last_id_ += kIdsInBlock;
    if (curr_head == nullptr) {
      tail_.store(block, std::memory_order_release);
    } else {
      curr_head->succ.store(block, std::memory_order_release);
    }
    head_.store(block, std::memory_order_release);
    return block;
  }

 public:
  explicit SkipListGc(Alloc alloc = Alloc{}) noexcept : alloc_(alloc) {
    static_assert(sizeof(Block) % kLinuxPageSize == 0,
                  "It is recommended that you set the kSkipListGcBlockSize "
                  "constant so that the size of SkipListGc::Block is a "
                  "multiple of the page size.");
  }

  Alloc get_allocator() const noexcept { return alloc_; }

  SkipListGc(const SkipListGc &) = delete;
  SkipListGc &operator=(const SkipListGc &) = delete;
  SkipListGc(SkipListGc &&other) = delete;
  SkipListGc &operator=(SkipListGc &&other) = delete;

  ~SkipListGc() { Clear(); }

#ifndef NDEBUG
  uint64_t AliveAccessors() const { return alive_accessors_.load(std::memory_order_acquire); }
#endif

  // Id blocks currently held; tests use it to check that Run() frees them.
  uint64_t BlockCount() {
    std::unique_lock guard(lock_);
    const Block *tail = tail_.load(std::memory_order_acquire);
    return tail == nullptr ? 0 : (last_id_ - tail->first_id) / kIdsInBlock;
  }

  uint64_t AllocateId() {
#ifndef NDEBUG
    alive_accessors_.fetch_add(1, std::memory_order_acq_rel);
#endif
    return accessor_id_.fetch_add(1, std::memory_order_acq_rel);
  }

  void ReleaseId(uint64_t id) noexcept {
    // This function only needs to acquire a lock when allocating a new block
    // (in the `AllocateBlock` function), but otherwise doesn't need to acquire
    // a lock because it iterates over the linked list and atomically sets its
    // 'dead' bit in the block field. The structure of the linked list can be
    // accessed without a lock because all of the pointers in the list are
    // atomic and their modification is done so that the access is always
    // correct.
    Block *block = head_.load(std::memory_order_acquire);
    if (block == nullptr) {
      block = AllocateBlock(block);
    }
    while (true) {
      MG_ASSERT(block != nullptr, "Missing SkipListGc block!");
      if (id < block->first_id) {
        block = block->prev.load(std::memory_order_acquire);
      } else if (id >= block->first_id + kIdsInBlock) {
        block = AllocateBlock(block);
      } else {
        id -= block->first_id;
        uint64_t field = id / kIdsInField;
        uint64_t bit = id % kIdsInField;
        uint64_t value = 1;
        value <<= bit;
        auto ret = block->field[field].fetch_or(value, std::memory_order_acq_rel);
        MG_ASSERT(!(ret & value), "A SkipList Accessor was released twice!");
        break;
      }
    }
#ifndef NDEBUG
    alive_accessors_.fetch_add(-1, std::memory_order_acq_rel);
#endif
  }

  void Collect(TNode *node) {
    std::unique_lock guard(lock_);
    // Tag with the newest alive accessor id. accessor_id_ is the next-to-
    // allocate id; Collect is only called from an Accessor so load() >= 1.
    deleted_.Push({accessor_id_.load(std::memory_order_acquire) - 1, node});
  }

  void Run() {
    detail::SkipListGcMarker marker;  // mark when gc is running
    // This method can be called after any skip list method, including the add method
    // which could have OOMException enabled in its thread so to ensure no exception
    // is thrown while cleaning the skip list, we add the blocker.
    utils::MemoryTracker::OutOfMemoryExceptionBlocker oom_blocker;
    auto guard = std::unique_lock{lock_, std::defer_lock};
    if (!guard.try_lock()) return;
    Block *tail = tail_.load(std::memory_order_acquire);
    // Smallest still-alive accessor id: dead set = [0, live_horizon),
    // alive set = [live_horizon, inf). Nodes tagged with id < live_horizon
    // are safe to free (their owning accessor has been released).
    uint64_t live_horizon = 0;
    bool remove_block = true;
    while (tail != nullptr && remove_block) {
      for (uint64_t pos = 0; pos < kSkipListGcBlockSize; ++pos) {
        uint64_t field = tail->field[pos].load(std::memory_order_acquire);
        if (field != std::numeric_limits<uint64_t>::max()) {
          if (field != 0) {
            // Here we find the position of the least significant zero bit
            // (using a inverted value and the `ffs` function to find the
            // position of the first set bit). That position is `where_alive`,
            // i.e., the first ID that is still alive. The dead prefix ends
            // exclusively at that ID.
            int where_alive = __builtin_ffsl(~field) - 1;
            if (where_alive > 0) {
              live_horizon = tail->first_id + pos * kIdsInField + where_alive;
            }
          }
          remove_block = false;
          break;
        } else {
          live_horizon = tail->first_id + (pos + 1) * kIdsInField;
        }
      }
      Block *next = tail->succ.load(std::memory_order_acquire);
      // Here we also check whether the next block isn't a `nullptr`. If it is
      // `nullptr` that means that this is the last existing block. We don't
      // want to destroy it because we would need to change the `head_` to point
      // to `nullptr`. We can't do that because we can't guarantee that some
      // thread doesn't have a pointer to the block that it got from reading
      // `head_`. We bail out here, this block will be freed next time.
      if (remove_block && next != nullptr) {
        using BlockAlloc = typename std::allocator_traits<Alloc>::template rebind_alloc<Block>;
        BlockAlloc block_allocator(alloc_);
        MG_ASSERT(tail == tail_.load(std::memory_order_acquire),
                  "Can't remove SkipListGc block that is in the middle!");
        next->prev.store(nullptr, std::memory_order_release);
        tail_.store(next, std::memory_order_release);
        // Destroy the block.
        tail->~Block();
        block_allocator.deallocate(tail, 1);
      }
      tail = next;
    }
    deleted_.EraseIf([live_horizon](const TDeleted &item) { return item.first < live_horizon; },
                     [this](const TDeleted &item) {
                       size_t bytes = SkipListNodeSize(*item.second);
                       item.second->~TNode();
                       detail::deallocate_bytes(alloc_, item.second, bytes, SkipListNodeAlign<TObj>());
                     });
  }

  void Clear() {
    using BlockAlloc = typename std::allocator_traits<Alloc>::template rebind_alloc<Block>;
    // Delete all allocated blocks.
    Block *block = head_.load(std::memory_order_acquire);
    while (block != nullptr) {
      BlockAlloc block_allocator(alloc_);
      Block *prev = block->prev.load(std::memory_order_acquire);
      block->~Block();
      block_allocator.deallocate(block, 1);
      block = prev;
    }

    // Delete all items that have to be garbage collected.
    {
      std::optional<TDeleted> item;
      std::unique_lock guard(lock_);
      while ((item = deleted_.Pop())) {
        size_t bytes = SkipListNodeSize(*item->second);
        item->second->~TNode();
        detail::deallocate_bytes(alloc_, item->second, bytes, SkipListNodeAlign<TObj>());
      }
    }

    // Reset all variables.
    accessor_id_ = 0;
    head_ = nullptr;
    tail_ = nullptr;
    last_id_ = 0;
  }

 private:
  [[no_unique_address]] Alloc alloc_;
  RWSpinLock lock_;
  std::atomic<uint64_t> accessor_id_{0};
  std::atomic<Block *> head_{nullptr};
  std::atomic<Block *> tail_{nullptr};
  uint64_t last_id_{0};
  TLocalStack deleted_;
#ifndef NDEBUG
  std::atomic<uint64_t> alive_accessors_{0};
#endif
};

/// Concurrent skip list. It is mostly lock-free and fine-grained locking is
/// used for conflict resolution.
///
/// The implementation is based on the work described in the paper
/// "A Provably Correct Scalable Concurrent Skip List"
/// http://people.csail.mit.edu/shanir/publications/OPODIS2006-BA.pdf
///
/// The proposed implementation is in Java so the authors don't worry about
/// garbage collection. This implementation uses the garbage collector that is
/// described previously in this file. The garbage collection is triggered
/// occasionally on each operation that is executed on the list through an
/// accessor.
///
/// The implementation has an interface which mimics the interface of STL
/// containers like `std::set` and `std::map`.
///
/// When getting iterators to contained objects it is guaranteed that the
/// iterator will point to a living object while the accessor that produced it
/// is alive. So to say it differently, you *MUST* keep the accessor to the list
/// alive while you still have some iterators to items that are contained in the
/// list. That is the only usage in which the list guarantees that the item that
/// is pointed to by the iterator doesn't get deleted (freed) by another thread.
///
///
/// The first use-case for the skip list is when you want to use the list as a
/// `std::set`. The items are stored sorted and duplicates aren't permitted.
///
///   utils::SkipList<uint64_t> list;
///   {
///     auto accessor = list.access();
///
///     // Inserts item into the skiplist and returns an <Iterator, bool> pair.
///     // The Iterator points to the newly created node and the boolean is
///     // `true` indicating that the item was inserted.
///     accessor.insert(42);
///
///     // Nothing gets inserted because 42 already exist in the list. The
///     // returned iterator points to the existing item in the list and the
///     // boolean is `false` indicating that the insertion failed (an existing
///     // item was returned).
///     accessor.insert(42);
///
///     // Returns an iterator to the element 42.
///     auto it = accessor.find(42);
///
///     // Returns an empty iterator. The iterator is equal to `accessor.end()`.
///     auto it = accessor.find(99);
///
///     // Iterate over all items in the list.
///     for (auto it = accessor.begin(); it != accessor.end(); ++it) {
///       std::cout << *it << std::endl;
///     }
///
///     // The loop can also be range based.
///     for (auto &e : accessor) {
///       std::cout << e << std::endl;
///     }
///
///     // This removes the existing element from the list and returns `true`
///     // indicating that the removal was successful.
///     accessor.remove(42);
///
///     // This returns `false` indicating that the removal failed because the
///     // item doesn't exist in the list.
///     accessor.remove(42);
///   }
///
///   // The accessor is out-of-scope and the 42 object can be deleted (freed)
///   // from main memory now that there is no alive accessor that can
///   // reach it anymore.
///
///
/// In order to use a custom type for the set use-case you have to implement the
/// following operators:
///
///   bool operator==(const custom &a, const custom &b);
///   bool operator<(const custom &a, const custom &b);
///
///
/// Another use-case for the skip list is when you want to use the list as a
/// `std::map`. The items are stored sorted and duplicates aren't permitted.
///
///   struct MapObject {
///     uint64_t key;
///     std::string value;
///   };
///
///   bool operator==(const MapObject &a, const MapObject &b) {
///     return a.key == b.key;
///   }
///   bool operator<(const MapObject &a, const MapObject &b) {
///     return a.key < b.key;
///   }
///
///
/// When using the list as a map it is recommended that the object stored in the
/// list has a single field that is the "key" of the map. It is also recommended
/// that the key field is the first field in the object. The comparison
/// operators should then only use the key field for comparison.
///
///   utils::SkipList<MapObject> list;
///   {
///     auto accessor = list.access();
///
///     // Inserts an object into the list.
///     accessor.insert(MapObject{5, "hello world"});
///
///     // This operation will return an iterator that isn't equal to
///     // `accessor.end()`. This is because the comparison operators only use
///     // the key field for comparison, the value field is ignored.
///     accessor.find(MapObject{5, "this probably isn't desired"});
///
///     // This will also succeed in removing the object.
///     accessor.remove(MapObject{5, "not good"});
///   }
///
///
/// If you want to be able to query the list using only the key field you have
/// to implement two more comparison operators. Those are:
///
///   bool operator==(const MapObject &a, const uint64_t &b) {
///     return a.key == b;
///   }
///   bool operator<(const MapObject &a, const uint64_t &b) {
///     return a.key < b;
///   }
///
///
/// Now you can use the list in a more intuitive way (as a map):
///
///   {
///     auto accessor = list.access();
///
///     // Inserts an object into the list.
///     accessor.insert({5, "hello world"});
///
///     // This successfully finds the inserted object.
///     accessor.find(5);
///
///     // This successfully removes the inserted object.
///     accessor.remove(5);
///   }
///
///
/// For detailed documentation about the operations available, see the
/// documentation in the Accessor class.
///
/// Note: When using the SkipList as a replacement for `std::set` and searching
/// for some object in the list with `find` you will get an `Iterator` to the
/// object that will allow you to change the contents to the object. Do *not*
/// change the contents of the object! If you change the contents of the object
/// the structure of the SkipList will be compromised!
///
/// Note: When using the SkipList as a replacement for `std::map` and searching
/// for some object in the list the same restriction applies as for the
/// `std::set` use-case. The only difference here is that you must *not* change
/// the key of the object. The value can be modified, but you must have in mind
/// that the change can be done from multiple threads simultaneously so the
/// change must be implemented thread-safe inside the object.
///
/// @tparam TObj object type that is stored in the list
template <typename TObj, typename Alloc = utils::Allocator<char>>
class SkipList final : detail::SkipListNode_base {
 private:
  using TNode = SkipListNode<TObj>;

 public:
  /// Allocator type so that STL containers are aware that we need one.
  using allocator_type = Alloc;

  class ConstIterator;

  class Iterator final {
   private:
    friend class SkipList;
    friend class ConstIterator;

    explicit Iterator(TNode *node) : node_(node) {}

   public:
    using value_type = TObj;
    using difference_type = std::ptrdiff_t;

    Iterator() = default;
    Iterator(Iterator const &) = default;
    Iterator(Iterator &&) = default;
    Iterator &operator=(Iterator const &) = default;
    Iterator &operator=(Iterator &&) = default;

    value_type &operator*() const { return node_->obj; }

    value_type *operator->() const { return &node_->obj; }

    friend bool operator==(Iterator const &lhs, Iterator const &rhs) { return lhs.node_ == rhs.node_; }

    Iterator &operator++() {
      auto current = node_;
      while (true) {
        current = current->nexts[0].load(std::memory_order_acquire);
        if (current != nullptr && current->marked.load(std::memory_order_acquire)) [[unlikely]] {
          continue;
        } else {
          node_ = current;
          return *this;
        }
      }
    }

    Iterator operator++(int) {
      Iterator old = *this;
      ++(*this);
      return old;
    }

   private:
    TNode *node_{nullptr};
  };

  class ConstIterator final {
   private:
    friend class SkipList;

    explicit ConstIterator(TNode *node) : node_(node) {}

   public:
    using value_type = TObj const;
    using difference_type = std::ptrdiff_t;

    ConstIterator() = default;
    ConstIterator(ConstIterator const &) = default;
    ConstIterator(ConstIterator &&) = default;
    ConstIterator &operator=(ConstIterator const &) = default;
    ConstIterator &operator=(ConstIterator &&) = default;

    ConstIterator(const Iterator &it) : node_(it.node_) {}

    value_type &operator*() const { return node_->obj; }

    value_type *operator->() const { return &node_->obj; }

    friend bool operator==(ConstIterator const &lhs, ConstIterator const &rhs) { return lhs.node_ == rhs.node_; }

    ConstIterator &operator++() {
      while (true) {
        node_ = node_->nexts[0].load(std::memory_order_acquire);
        if (node_ != nullptr && node_->marked.load(std::memory_order_acquire)) [[unlikely]] {
          continue;
        } else {
          return *this;
        }
      }
    }

    ConstIterator operator++(int) {
      ConstIterator old = *this;
      ++(*this);
      return old;
    }

   private:
    TNode *node_{};
  };

  class ChunkedIterator final {
   private:
    friend class SkipList;

    ChunkedIterator(TNode *node) : node_(node) {}

   public:
    using value_type = TObj;
    using difference_type = std::ptrdiff_t;

    ChunkedIterator() = default;

    value_type &operator*() const { return node_->obj; }

    value_type *operator->() const { return &node_->obj; }

    // Chunked version needs to use the order of nodes to avoid skipping nodes that are marked or not fully linked.
    ChunkedIterator &operator++() {
      if (node_ == nullptr) {
        return *this;  // Already at end
      }

      TNode *next = node_->nexts[0].load(std::memory_order_acquire);
      while (true) {
        if (next == nullptr) [[unlikely]] {
          node_ = nullptr;
          return *this;
        }

        // Node is inside the chunk and valid
        if (!next->marked.load(std::memory_order_acquire)) [[likely]] {
          node_ = next;
          return *this;
        }

        // Skip invalid nodes
        next = next->nexts[0].load(std::memory_order_acquire);
      }
    }

    ChunkedIterator operator++(int) {
      ChunkedIterator old = *this;
      ++(*this);
      return old;
    }

    // More complex because the end node can be removed from the skiplist, we check the order and stop if past end node
    bool operator!=(const ChunkedIterator &other) const {
      if (!node_) return false;       // end of skiplist (stop)
      if (!other.node_) return true;  // continue till the end of the skiplist
      return node_ != other.node_ &&
             (node_->obj < other.node_->obj);  // run until we hit the other node OR our node is greater than the other
    }

    bool operator==(const ChunkedIterator &other) const { return !(*this != other); }

   private:
    TNode *node_{nullptr};
  };

  class Chunk {
    ChunkedIterator begin_;
    ChunkedIterator end_;

   public:
    Chunk(TNode *begin, TNode *end) : begin_{begin}, end_{end} {}

    Chunk(ChunkedIterator begin, ChunkedIterator end) : begin_{begin}, end_{end} {}

    ChunkedIterator begin() { return begin_; }

    ChunkedIterator end() { return end_; }
  };

  /// Collection of chunks for parallel processing.
  /// Provides access to all chunks and allows iteration over them.
  using ChunkCollection = std::vector<Chunk>;

  /// The next node along a layer that is not on its way out of the list. A marked node is still linked and
  /// still reachable, so a walk that means to see live items has to step past it.
  static TNode *next_live(TNode *node, uint32_t layer) {
    do {
      node = node->nexts[layer].load(std::memory_order_acquire);
    } while (node != nullptr && node->marked.load(std::memory_order_acquire));
    return node;
  }

  /// A walk over one skip-list layer, in list order. A node sits on layer L with probability 2^-L independently of
  /// its value, so the walk is a uniform sample of the list whatever the values do, and each item stands for about
  /// `1 << level()` items. Reading a value needs no wait on `fully_linked`: `insert` constructs the value before it
  /// links the node into any layer.
  class SamplingIterator final {
   private:
    friend class SkipList;

    explicit SamplingIterator(TNode *node, uint32_t level) : node_{node}, level_{level} {}

   public:
    using value_type = TObj;
    using difference_type = std::ptrdiff_t;

    SamplingIterator() = default;

    TObj const &operator*() const { return node_->obj; }

    TObj const *operator->() const { return &node_->obj; }

    /// The layer this walk is taken from.
    uint32_t level() const { return level_; }

    friend bool operator==(SamplingIterator const &lhs, SamplingIterator const &rhs) { return lhs.node_ == rhs.node_; }

    SamplingIterator &operator++() {
      node_ = next_live(node_, level_);
      return *this;
    }

    SamplingIterator operator++(int) {
      SamplingIterator old = *this;
      ++(*this);
      return old;
    }

   private:
    TNode *node_{};
    uint32_t level_{};
  };

  static_assert(std::forward_iterator<SamplingIterator>);

  class SamplingRange {
   public:
    SamplingRange(SamplingIterator begin, SamplingIterator end) : begin_{begin}, end_{end} {}

    auto begin() const -> SamplingIterator { return begin_; }

    auto end() const -> SamplingIterator { return end_; }

    /// The layer the walk is taken from.
    uint32_t level() const { return begin_.level(); }

    /// How many items of the list one sampled item stands for, so a walk of n samples spans about n * this.
    uint64_t items_per_sample() const { return uint64_t{1} << begin_.level(); }

   private:
    SamplingIterator begin_;
    SamplingIterator end_;
  };

  class Accessor final {
   private:
    friend class SkipList;

    explicit Accessor(SkipList *skiplist) : skiplist_(skiplist), id_(skiplist->gc_.AllocateId()) {}

   public:
    using value_type = TObj;
    using iterator = Iterator;
    using const_iterator = ConstIterator;

    ~Accessor() {
      if (skiplist_ != nullptr) {
        skiplist_->gc_.ReleaseId(id_);
        thread_local auto gc_run_interval = utils::ResettableCounter(1024);
        if (gc_run_interval()) {
          skiplist_->run_gc();
        }
      }
    }

    Accessor(const Accessor &) = delete;
    Accessor &operator=(const Accessor &) = delete;

    Accessor(Accessor &&other) noexcept : skiplist_(other.skiplist_), id_(other.id_) { other.skiplist_ = nullptr; }

    Accessor &operator=(Accessor &&other) noexcept {
      if (this != &other) {
        if (skiplist_ != nullptr) {
          skiplist_->gc_.ReleaseId(id_);
        }
        skiplist_ = other.skiplist_;
        id_ = other.id_;
        other.skiplist_ = nullptr;
      }
      return *this;
    }

    /// Functions that return an Iterator (or ConstIterator) to the beginning of
    /// the list.
    Iterator begin() { return Iterator{skiplist_->head_->nexts[0].load(std::memory_order_acquire)}; }

    ConstIterator begin() const { return ConstIterator{skiplist_->head_->nexts[0].load(std::memory_order_acquire)}; }

    ConstIterator cbegin() const { return ConstIterator{skiplist_->head_->nexts[0].load(std::memory_order_acquire)}; }

    /// Functions that return an Iterator (or ConstIterator) to the end of the
    /// list.
    Iterator end() { return Iterator{nullptr}; }

    ConstIterator end() const { return ConstIterator{nullptr}; }

    ConstIterator cend() const { return ConstIterator{nullptr}; }

    /// A walk over about @p target_samples items spread through the list. See SkipList::sampling_range.
    SamplingRange sampling_range(uint64_t target_samples) const { return skiplist_->sampling_range(target_samples); }

    /// Creates chunks for parallel processing of the skip list.
    /// Each chunk contains approximately equal number of elements.
    /// This method is thread-safe and can be called concurrently.
    ///
    /// @param num_chunks The number of chunks to create
    /// @return ChunkCollection containing the chunks
    ChunkCollection create_chunks(size_t num_chunks) const { return skiplist_->create_chunks(num_chunks); }

    /// Creates chunks for parallel processing of the skip list within a specified range.
    /// Each chunk contains approximately equal number of elements within the range.
    /// This method is thread-safe and can be called concurrently.
    ///
    /// @param num_chunks The number of chunks to create
    /// @param lower_bound Optional lower bound for the range
    /// @param upper_bound Optional upper bound for the range
    /// @return ChunkCollection containing the chunks
    template <typename TKey>
    ChunkCollection create_chunks(size_t num_chunks, const std::optional<TKey> &lower_bound,
                                  const std::optional<TKey> &upper_bound) const {
      return skiplist_->create_chunks(num_chunks, lower_bound, upper_bound);
    }

    std::pair<Iterator, bool> insert(const TObj &object) { return skiplist_->insert(object); }

    /// Inserts an object into the list. It returns an iterator to the item that
    /// is in the list. If the item already exists in the list no insertion is
    /// done and an iterator to the existing item is returned.
    ///
    /// @return Iterator to the item that is in the list
    ///         bool indicates whether the item was inserted into the list
    std::pair<Iterator, bool> insert(TObj &&object) { return skiplist_->insert(std::move(object)); }

    /// Checks whether the key exists in the list.
    ///
    /// @return bool indicating whether the item exists
    template <typename TKey>
    bool contains(const TKey &key) const {
      return skiplist_->contains(key);
    }

    /// Finds the key in the list and returns an iterator to the item.
    ///
    /// @return Iterator to the item in the list, will be equal to `end()` when
    ///                  the key isn't found
    template <typename TKey>
    Iterator find(const TKey &key) {
      return skiplist_->find(key);
    }

    /// Finds the key in the list and returns an iterator to the item.
    ///
    /// @return ConstIterator to the item in the list, will be equal to `cend()` when
    ///                  the key isn't found
    template <typename TKey>
    ConstIterator find(const TKey &key) const {
      return skiplist_->find(key);
    }

    /// Finds the key or the first larger key in the list and returns an
    /// iterator to the item.
    ///
    /// @return Iterator to the item in the list, will be equal to `end()` when
    ///                  no items match the search
    template <typename TKey>
    Iterator find_equal_or_greater(const TKey &key) {
      return skiplist_->find_equal_or_greater(key);
    }

    /// Finds the key or the first larger key in the list and returns an
    /// iterator to the item.
    ///
    /// @return ConstIterator to the item in the list, will be equal to `end()` when
    ///                  no items match the search
    template <typename TKey>
    ConstIterator find_equal_or_greater(const TKey &key) const {
      return skiplist_->find_equal_or_greater(key);
    }

    /// Finds the first key strictly greater than the given key.
    template <typename TKey>
    Iterator find_greater(const TKey &key) {
      return skiplist_->find_greater(key);
    }

    /// Finds the first key strictly greater than the given key.
    template <typename TKey>
    ConstIterator find_greater(const TKey &key) const {
      return skiplist_->find_greater(key);
    }

    /// Estimates the number of items that are contained in the list that are
    /// identical to the key determined using the equality operator. The default
    /// layer is chosen to optimize duration vs. precision. The lower the layer
    /// used for estimation the higher the duration of the count operation. If
    /// you set the maximum layer for estimation to 1 you will get an exact
    /// count.
    ///
    /// @return uint64_t estimated count of identical items in the list
    template <typename TKey>
    uint64_t estimate_count(const TKey &key, int max_layer_for_estimation = kSkipListCountEstimateDefaultLayer) const {
      return skiplist_->estimate_count(key, max_layer_for_estimation);
    }

    /// Estimates the number of items that are contained in the list that are
    /// between the lower and upper bounds using the less and equality operator.
    /// The default layer is chosen to optimize duration vs. precision. The
    /// lower the layer used for estimation the higher the duration of the count
    /// operation. If you set the maximum layer for estimation to 1 you will get
    /// an exact count.
    ///
    /// @return uint64_t estimated count of items in the range in the list
    template <typename TKey>
    uint64_t estimate_range_count(const std::optional<utils::Bound<TKey>> &lower,
                                  const std::optional<utils::Bound<TKey>> &upper,
                                  int max_layer_for_estimation = kSkipListCountEstimateDefaultLayer) const {
      return skiplist_->estimate_range_count(lower, upper, max_layer_for_estimation);
    }

    /// Counts how many items from `begin_bound` to `end_bound` (list order; absent = open end) pass `filter`.
    /// Exact on small lists, and whenever every layer above 0 holds under kSkipListCountSampleRange range nodes and
    /// under kSkipListCountSampleMatches passing ones. Otherwise sampled; see FilteredRangeCount for what the
    /// sample does and does not establish.
    template <typename TKey, typename TFilter>
      requires std::predicate<TFilter const &, TObj const &>
    FilteredRangeCount estimate_filtered_range_count(const std::optional<utils::Bound<TKey>> &begin_bound,
                                                     const std::optional<utils::Bound<TKey>> &end_bound,
                                                     const TFilter &filter) const {
      return skiplist_->estimate_filtered_range_count(begin_bound, end_bound, filter);
    }

    /// The whole list, for which no key type can be deduced from an absent bound.
    template <typename TFilter>
      requires std::predicate<TFilter const &, TObj const &>
    FilteredRangeCount estimate_filtered_count(const TFilter &filter) const {
      auto const unbounded = std::optional<utils::Bound<TObj>>{};
      return skiplist_->estimate_filtered_range_count(unbounded, unbounded, filter);
    }

    /// Estimates the average number of objects in the list that have the same
    /// value using the provided equality operator. E.g., if the objects are:
    /// 1, 2, 2, 3, 3, 3; the average number of equals is 2.
    ///
    /// The items in the list must already be ordered by the field that is used
    /// in the equality operator. The default layer is chosen to optimize
    /// duration vs. precision. The lower the layer used for estimation the
    /// higher the duration of the count operation. If you set the maximum layer
    /// for estimation to 1 you will get an exact average number.
    ///
    /// @return uint64_t estimated average number of equal items in the list
    template <typename TCallable>
    uint64_t estimate_average_number_of_equals(
        const TCallable &equal_cmp, int max_layer_for_estimation = kSkipListCountEstimateDefaultLayer) const {
      return skiplist_->estimate_average_number_of_equals(equal_cmp, max_layer_for_estimation);
    }

    /// The mean number of entries per group, where `key_of(entry)` is the group key and groups are runs of equal
    /// keys in list order. 0 for an empty list. See SkipList::estimate_average_group_size.
    template <typename TKeyOf>
      requires std::invocable<TKeyOf const &, TObj const &>
    double estimate_average_group_size(const TKeyOf &key_of) const {
      return skiplist_->estimate_average_group_size(key_of);
    }

    /// Removes the key from the list.
    ///
    /// @return bool indicating whether the removal was successful
    template <typename TKey>
    bool remove(const TKey &key) {
      return skiplist_->remove(key);
    }

    /// Returns the number of items contained in the list.
    ///
    /// @return size of the list
    uint64_t size() const { return skiplist_->size(); }

   private:
    SkipList *skiplist_{nullptr};
    uint64_t id_{0};
  };

  class ConstAccessor final {
   private:
    friend class SkipList;

    explicit ConstAccessor(const SkipList *skiplist) : skiplist_(skiplist), id_(skiplist->gc_.AllocateId()) {}

   public:
    using value_type = TObj;
    using iterator = ConstIterator;
    using const_iterator = ConstIterator;

    ~ConstAccessor() {
      if (skiplist_ != nullptr) skiplist_->gc_.ReleaseId(id_);
    }

    ConstAccessor(const ConstAccessor &) = delete;
    ConstAccessor &operator=(const ConstAccessor &) = delete;

    ConstAccessor(ConstAccessor &&other) noexcept : skiplist_(other.skiplist_), id_(other.id_) {
      other.skiplist_ = nullptr;
    }

    ConstAccessor &operator=(ConstAccessor &&other) noexcept {
      if (this != &other) {
        if (skiplist_ != nullptr) {
          skiplist_->gc_.ReleaseId(id_);
        }
        skiplist_ = other.skiplist_;
        id_ = other.id_;
        other.skiplist_ = nullptr;
      }
      return *this;
    }

    ConstIterator begin() const { return ConstIterator{skiplist_->head_->nexts[0].load(std::memory_order_acquire)}; }

    ConstIterator cbegin() const { return ConstIterator{skiplist_->head_->nexts[0].load(std::memory_order_acquire)}; }

    ConstIterator end() const { return ConstIterator{nullptr}; }

    ConstIterator cend() const { return ConstIterator{nullptr}; }

    /// A walk over about @p target_samples items spread through the list. See SkipList::sampling_range.
    SamplingRange sampling_range(uint64_t target_samples) const { return skiplist_->sampling_range(target_samples); }

    /// Creates chunks for parallel processing of the skip list.
    /// Each chunk contains approximately equal number of elements.
    /// This method is thread-safe and can be called concurrently.
    ///
    /// @param num_chunks The number of chunks to create
    /// @return ChunkCollection containing the chunks
    ChunkCollection create_chunks(size_t num_chunks) const { return skiplist_->create_chunks(num_chunks); }

    /// Creates chunks for parallel processing of the skip list within a specified range.
    /// Each chunk contains approximately equal number of elements within the range.
    /// This method is thread-safe and can be called concurrently.
    ///
    /// @param num_chunks The number of chunks to create
    /// @param lower_bound Optional lower bound for the range
    /// @param upper_bound Optional upper bound for the range
    /// @return ChunkCollection containing the chunks
    template <typename TKey>
    ChunkCollection create_chunks(size_t num_chunks, const std::optional<TKey> &lower_bound,
                                  const std::optional<TKey> &upper_bound) const {
      return skiplist_->create_chunks(num_chunks, lower_bound, upper_bound);
    }

    template <typename TKey>
    bool contains(const TKey &key) const {
      return skiplist_->contains(key);
    }

    template <typename TKey>
    ConstIterator find(const TKey &key) const {
      return skiplist_->find(key);
    }

    template <typename TKey>
    ConstIterator find_equal_or_greater(const TKey &key) const {
      return skiplist_->find_equal_or_greater(key);
    }

    template <typename TKey>
    ConstIterator find_greater(const TKey &key) const {
      return skiplist_->find_greater(key);
    }

    template <typename TKey>
    uint64_t estimate_count(const TKey &key, int max_layer_for_estimation = kSkipListCountEstimateDefaultLayer) const {
      return skiplist_->estimate_count(key, max_layer_for_estimation);
    }

    template <typename TKey>
    uint64_t estimate_range_count(const std::optional<utils::Bound<TKey>> &lower,
                                  const std::optional<utils::Bound<TKey>> &upper,
                                  int max_layer_for_estimation = kSkipListCountEstimateDefaultLayer) const {
      return skiplist_->estimate_range_count(lower, upper, max_layer_for_estimation);
    }

    template <typename TCallable>
    uint64_t estimate_average_number_of_equals(
        const TCallable &equal_cmp, int max_layer_for_estimation = kSkipListCountEstimateDefaultLayer) const {
      return skiplist_->estimate_average_number_of_equals(equal_cmp, max_layer_for_estimation);
    }

    /// The mean number of entries per group, where `key_of(entry)` is the group key and groups are runs of equal
    /// keys in list order. 0 for an empty list. See SkipList::estimate_average_group_size.
    template <typename TKeyOf>
      requires std::invocable<TKeyOf const &, TObj const &>
    double estimate_average_group_size(const TKeyOf &key_of) const {
      return skiplist_->estimate_average_group_size(key_of);
    }

    uint64_t size() const { return skiplist_->size(); }

   private:
    const SkipList *skiplist_{nullptr};
    uint64_t id_{0};
  };

  SkipList() : SkipList(Alloc{}) {}

  explicit SkipList(Alloc alloc) : gc_(alloc) {
    static_assert(kSkipListMaxHeight <= 32, "The SkipList height must be less or equal to 32!");
    void *ptr = detail::allocate_bytes(alloc, MaxSkipListNodeSize<TObj>(), SkipListNodeAlign<TObj>());
    // `calloc` would be faster, but the API has no such call.
    memset(ptr, 0, MaxSkipListNodeSize<TObj>());
    // Here we don't call the `SkipListNode` constructor so that the `TObj`
    // doesn't have to have a default constructor. The initialization of the
    // `height` and `lock` variables is done manually.
    // NOTE: The `head_` node doesn't have a valid `TObj` (because we didn't
    // call the constructor), so you mustn't perform any comparisons using its
    // value.
    head_ = reinterpret_cast<TNode *>(ptr);
    head_->height = kSkipListMaxHeight;
    new (&head_->lock) utils::SpinLock();
  }

  SkipList(SkipList &&other) noexcept : head_(other.head_), gc_(other.gc_.get_allocator()), size_(other.size_.load()) {
    other.head_ = nullptr;
  }

  SkipList &operator=(SkipList &&other) noexcept {
    auto alloc = gc_.get_allocator();
    TNode *head = head_;
    while (head != nullptr) {
      TNode *succ = head->nexts[0].load(std::memory_order_acquire);
      size_t bytes = SkipListNodeSize(*head);
      head->~TNode();
      detail::deallocate_bytes(alloc, head, bytes, SkipListNodeAlign<TObj>());
      head = succ;
    }
    head_ = other.head_;
    size_ = other.size_.load();
    other.head_ = nullptr;
    return *this;
  }

  SkipList(const SkipList &) = delete;
  SkipList &operator=(const SkipList &) = delete;

  ~SkipList() {
    if (head_ != nullptr) {
      // Remove all items from the list.
      clear();

      // We need to free the `head_` node manually because we didn't call its
      // constructor (see the note in the `SkipList` constructor). We mustn't
      // call the `TObj` destructor because we didn't call its constructor.
      head_->lock.~SpinLock();
      auto alloc = gc_.get_allocator();
      detail::deallocate_bytes(alloc, head_, SkipListNodeSize(*head_), SkipListNodeAlign<TObj>());
    }
  }

  /// Functions that return an accessor to the list. All operations on the list
  /// must be done through the Accessor (or ConstAccessor) proxy object.
  Accessor access() { return Accessor{this}; }

  ConstAccessor access() const { return ConstAccessor{this}; }

  /// The size of the list can be read directly from the list because it is an
  /// atomic operation.
  uint64_t size() const { return size_.load(std::memory_order_acquire); }

  Alloc get_allocator() const noexcept { return gc_.get_allocator(); }

  /// This function removes all elements from the list.
  /// NOTE: The function *isn't* thread-safe. It must be called only if there are
  /// no more active accessors using the list.
  /// `on_progress`, when set, is invoked every kClearProgressMask+1 nodes. Tearing down a large list takes minutes
  /// and reports nothing on its own -- `size_` is only reset once the walk below completes -- so a caller that owes
  /// liveness to somebody else has no other way to observe that this is still advancing.
  void clear(std::function<void()> const &on_progress = {}) {
#ifndef NDEBUG
    auto const alive = gc_.AliveAccessors();
    DMG_ASSERT(alive == 0, "SkipList::clear() called with {} live accessor(s)", alive);
#endif
    auto alloc = gc_.get_allocator();
    TNode *curr = head_->nexts[0].load(std::memory_order_acquire);
    uint64_t destroyed = 0;
    while (curr != nullptr) {
      TNode *succ = curr->nexts[0].load(std::memory_order_acquire);
      size_t bytes = SkipListNodeSize(*curr);
      curr->~TNode();
      detail::deallocate_bytes(alloc, curr, bytes, SkipListNodeAlign<TObj>());
      curr = succ;
      // Mask first so the common path is an increment and a predicted-not-taken branch.
      if (((++destroyed & kClearProgressMask) == 0) && on_progress) on_progress();
    }
    for (int layer = 0; layer < kSkipListMaxHeight; ++layer) {
      head_->nexts[layer] = nullptr;
    }
    size_ = 0;
    gc_.Clear();
  }

  void run_gc() { gc_.Run(); }

  uint64_t gc_block_count() { return gc_.BlockCount(); }

 private:
  template <GCPolicy policy = GCPolicy::Random, typename TKey>
  int find_node(const TKey &key, std::array<TNode *, kSkipListMaxHeight> &preds,
                std::array<TNode *, kSkipListMaxHeight> &succs) const {
    int layer_found = -1;
    TNode *pred = head_;
    for (int layer = kSkipListMaxHeight - 1; layer >= 0; --layer) {
      TNode *curr = pred->nexts[layer].load(std::memory_order_acquire);
      // Existence test is missing in the paper.

      if constexpr (std::three_way_comparable_with<TObj, TKey>) {
        while (curr != nullptr) {
          auto cmp_res = curr->obj <=> key;
          if (cmp_res == std::weak_ordering::less) {
            pred = curr;
            curr = pred->nexts[layer].load(std::memory_order_acquire);
          } else if (cmp_res == std::weak_ordering::equivalent) {
            // Existence test is missing in the paper.
            if (layer_found == -1) {
              layer_found = layer;
            }
            break;
          } else if (cmp_res == std::weak_ordering::greater) {
            break;
          }
        }
      } else {
        while (curr != nullptr && curr->obj < key) {
          pred = curr;
          curr = pred->nexts[layer].load(std::memory_order_acquire);
        }
        // Existence test is missing in the paper.
        if (layer_found == -1 && curr && curr->obj == key) {
          layer_found = layer;
        }
      }
      preds[layer] = pred;
      succs[layer] = curr;
    }
    if constexpr (policy == GCPolicy::Random) {
      if (layer_found + 1 >= kSkipListGcHeightTrigger) gc_.Run();
    }
    return layer_found;
  }

  template <typename TObjUniv>
  std::pair<Iterator, bool> insert(TObjUniv &&object) {
    int top_layer = gen_height();
    std::array<TNode *, kSkipListMaxHeight> preds{};
    std::array<TNode *, kSkipListMaxHeight> succs{};
    if (top_layer >= kSkipListGcHeightTrigger) gc_.Run();
    while (true) {
      int layer_found = find_node(object, preds, succs);
      if (layer_found != -1) {
        TNode *node_found = succs[layer_found];
        if (!node_found->marked.load(std::memory_order_acquire)) {
          while (!node_found->fully_linked.load(std::memory_order_acquire));
          return {Iterator{node_found}, false};
        }
        continue;
      }

      TNode *new_node;
      {
        TNode *previous_locked = nullptr;
        bool valid = true;

        auto locked_count = 0;
        TNode *locked[kSkipListMaxHeight];
        auto guard = OnScopeExit{[&] {
          for (auto i = 0; i != locked_count; ++i) {
            locked[i]->lock.unlock();
          }
        }};

        // The paper has a wrong condition here. In the paper it states that this
        // loop should have `(layer <= top_layer)`, but that isn't correct.
        for (int layer = 0; valid && (layer < top_layer); ++layer) {
          TNode *pred = preds[layer];
          TNode *succ = succs[layer];
          if (pred != previous_locked) {
            pred->lock.lock();
            locked[locked_count] = pred;
            ++locked_count;
            previous_locked = pred;
          }
          // Existence test is missing in the paper.
          valid = !pred->marked.load(std::memory_order_acquire) &&
                  pred->nexts[layer].load(std::memory_order_acquire) == succ &&
                  (succ == nullptr || !succ->marked.load(std::memory_order_acquire));
        }

        if (!valid) continue;

        size_t node_bytes = sizeof(TNode) + top_layer * sizeof(std::atomic<TNode *>);
        auto alloc = gc_.get_allocator();
        void *raw = detail::allocate_bytes(alloc, node_bytes, SkipListNodeAlign<TObj>());
        new_node = reinterpret_cast<TNode *>(raw);

        // Construct through allocator traits so it propagates if needed.
        using TNodeAlloc = typename std::allocator_traits<Alloc>::template rebind_alloc<TNode>;
        TNodeAlloc node_allocator(alloc);
        std::allocator_traits<TNodeAlloc>::construct(
            node_allocator, new_node, top_layer, std::forward<TObjUniv>(object));

        // The paper is also wrong here. It states that the loop should go up to
        // `top_layer` which is wrong.
        for (int layer = 0; layer < top_layer; ++layer) {
          new_node->nexts[layer].store(succs[layer], std::memory_order_release);
        }
        for (int layer = 0; layer < top_layer; ++layer) {
          preds[layer]->nexts[layer].store(new_node, std::memory_order_release);
        }
      }

      new_node->fully_linked.store(true, std::memory_order_release);
      size_.fetch_add(1, std::memory_order_acq_rel);
      return {Iterator{new_node}, true};
    }
  }

  template <typename TKey>
  SkipListNode<TObj> *find_(const TKey &key) const {
    std::array<TNode *, kSkipListMaxHeight> preds{};
    std::array<TNode *, kSkipListMaxHeight> succs{};
    while (true) {
      int layer_found = find_node(key, preds, succs);
      if (layer_found == -1) [[unlikely]] {
        // not found
        return nullptr;
      }
      bool valid = succs[layer_found]->fully_linked.load(std::memory_order_acquire) &&
                   !succs[layer_found]->marked.load(std::memory_order_acquire);
      if (valid) {
        return succs[layer_found];
      }
      // found entry no longer valid, try again
    }
  }

  template <typename TKey>
  bool contains(const TKey &key) const {
    return find_(key) != nullptr;
  }

  template <typename TKey>
  Iterator find(const TKey &key) {
    return Iterator{find_(key)};
  }

  template <typename TKey>
  ConstIterator find(const TKey &key) const {
    return ConstIterator{find_(key)};
  }

  template <typename TKey>
  void find_node_strict_greater(const TKey &key, std::array<TNode *, kSkipListMaxHeight> &preds,
                                std::array<TNode *, kSkipListMaxHeight> &succs) const {
    TNode *pred = head_;
    for (int layer = kSkipListMaxHeight - 1; layer >= 0; --layer) {
      TNode *curr = pred->nexts[layer].load(std::memory_order_acquire);
      while (curr != nullptr && curr->obj <= key) {
        pred = curr;
        curr = pred->nexts[layer].load(std::memory_order_acquire);
      }
      preds[layer] = pred;
      succs[layer] = curr;
    }
  }

  template <typename TKey>
  Iterator find_greater_(const TKey &key) const {
    std::array<TNode *, kSkipListMaxHeight> preds{};
    std::array<TNode *, kSkipListMaxHeight> succs{};
    find_node_strict_greater(key, preds, succs);
    while (true) {
      if (!succs[0]) return Iterator{nullptr};
      auto valid =
          succs[0]->fully_linked.load(std::memory_order_acquire) && !succs[0]->marked.load(std::memory_order_acquire);
      if (valid) return Iterator{succs[0]};
      // Entry was marked/not fully linked; advance linearly to the next valid node
      succs[0] = succs[0]->nexts[0].load(std::memory_order_acquire);
    }
  }

  template <typename TKey>
  Iterator find_equal_or_greater_(const TKey &key, std::array<TNode *, kSkipListMaxHeight> &preds,
                                  std::array<TNode *, kSkipListMaxHeight> &succs) const {
    while (true) {
      find_node(key, preds, succs);
      if (!succs[0]) {
        // not found
        return Iterator{nullptr};
      }
      auto valid =
          succs[0]->fully_linked.load(std::memory_order_acquire) && !succs[0]->marked.load(std::memory_order_acquire);
      if (valid) {
        return Iterator{succs[0]};
      }
      // found entry no longer valid, try again
    }
  }

  template <typename TKey>
  Iterator find_equal_or_greater_(const TKey &key) const {
    std::array<TNode *, kSkipListMaxHeight> preds{};
    std::array<TNode *, kSkipListMaxHeight> succs{};
    return find_equal_or_greater_(key, preds, succs);
  }

  template <typename TKey>
  Iterator find_equal_or_greater(const TKey &key) {
    return Iterator{find_equal_or_greater_(key)};
  }

  template <typename TKey>
  ConstIterator find_equal_or_greater(const TKey &key) const {
    return ConstIterator{find_equal_or_greater_(key)};
  }

  template <typename TKey>
  Iterator find_greater(const TKey &key) {
    return Iterator{find_greater_(key)};
  }

  template <typename TKey>
  ConstIterator find_greater(const TKey &key) const {
    return ConstIterator{find_greater_(key)};
  }

  template <typename TKey>
  uint64_t estimate_count(const TKey &key, int max_layer_for_estimation) const {
    MG_ASSERT(max_layer_for_estimation >= 1 && max_layer_for_estimation <= kSkipListMaxHeight,
              "Invalid layer for SkipList count estimation!");

    std::array<TNode *, kSkipListMaxHeight> preds{};
    std::array<TNode *, kSkipListMaxHeight> succs{};
    int layer_found = find_node(key, preds, succs);
    if (layer_found == -1) {
      return 0;
    }

    uint64_t count = 0;
    TNode *pred = preds[layer_found];
    for (int layer = std::min(layer_found, max_layer_for_estimation - 1); layer >= 0; --layer) {
      uint64_t nodes_traversed = 0;
      TNode *curr = pred->nexts[layer].load(std::memory_order_acquire);
      while (curr != nullptr && curr->obj < key) {
        pred = curr;
        curr = pred->nexts[layer].load(std::memory_order_acquire);
      }
      while (curr != nullptr && curr->obj == key) {
        pred = curr;
        curr = pred->nexts[layer].load(std::memory_order_acquire);
        ++nodes_traversed;
      }
      // Here we assume that the list is perfectly balanced and that each upper
      // layer will have two times less items than the layer below it.
      count += (1ULL << layer) * nodes_traversed;
    }

    return count;
  }

  template <typename TKey>
  uint64_t estimate_range_count(const std::optional<utils::Bound<TKey>> &lower,
                                const std::optional<utils::Bound<TKey>> &upper, int max_layer_for_estimation) const {
    MG_ASSERT(max_layer_for_estimation >= 1 && max_layer_for_estimation <= kSkipListMaxHeight,
              "Invalid layer for SkipList count estimation!");

    std::array<TNode *, kSkipListMaxHeight> preds{};
    std::array<TNode *, kSkipListMaxHeight> succs{};
    int layer_found = -1;
    if (lower) {
      // find_node reports the layer holding the key, or -1 when the list has no such key. It fills
      // the predecessors either way, and those -- the last node before the bound at each layer --
      // are all the walk below needs. A range is described by where its bounds fall between the
      // keys, so a bound matching no element still has elements above it to count.
      layer_found = find_node(lower->value(), preds, succs);
      if (layer_found == -1) {
        layer_found = kSkipListMaxHeight - 1;
      }
    } else {
      for (auto &pred : preds) {
        pred = head_;
      }
      layer_found = kSkipListMaxHeight - 1;
    }

    uint64_t count = 0;
    TNode *pred = preds[layer_found];
    for (int layer = std::min(layer_found, max_layer_for_estimation - 1); layer >= 0; --layer) {
      uint64_t nodes_traversed = 0;
      TNode *curr = pred->nexts[layer].load(std::memory_order_acquire);
      if (lower) {
        while (curr != nullptr && curr->obj < lower->value()) {
          pred = curr;
          curr = pred->nexts[layer].load(std::memory_order_acquire);
        }
        if (lower->IsExclusive()) {
          while (curr != nullptr && curr->obj == lower->value()) {
            pred = curr;
            curr = pred->nexts[layer].load(std::memory_order_acquire);
          }
        }
      }
      if (upper) {
        while (curr != nullptr && curr->obj < upper->value()) {
          pred = curr;
          curr = pred->nexts[layer].load(std::memory_order_acquire);
          ++nodes_traversed;
        }
        if (upper->IsInclusive()) {
          while (curr != nullptr && curr->obj == upper->value()) {
            pred = curr;
            curr = pred->nexts[layer].load(std::memory_order_acquire);
            ++nodes_traversed;
          }
        }
      } else {
        while (curr != nullptr) {
          pred = curr;
          curr = pred->nexts[layer].load(std::memory_order_acquire);
          ++nodes_traversed;
        }
      }
      // Here we assume that the list is perfectly balanced and that each upper
      // layer will have two times less items than the layer below it.
      count += (1ULL << layer) * nodes_traversed;
    }

    return count;
  }

  // Descends from the top layer and stops on the first layer with enough matches or range nodes.
  template <typename TKey, typename TFilter>
    requires std::predicate<TFilter const &, TObj const &>
  FilteredRangeCount estimate_filtered_range_count(const std::optional<utils::Bound<TKey>> &begin_bound,
                                                   const std::optional<utils::Bound<TKey>> &end_bound,
                                                   const TFilter &filter) const {
    std::array<TNode *, kSkipListMaxHeight> preds{};
    if (begin_bound) {
      std::array<TNode *, kSkipListMaxHeight> succs{};
      if (begin_bound->IsExclusive()) {
        find_node_strict_greater(begin_bound->value(), preds, succs);
      } else {
        find_node<GCPolicy::DoNotRun>(begin_bound->value(), preds, succs);
      }
    } else {
      preds.fill(head_);
    }
    auto const before_end = [&](TObj const &obj) {
      if (!end_bound) return true;
      return end_bound->IsExclusive() ? obj < end_bound->value() : obj <= end_bound->value();
    };
    return count_filtered_from(preds, before_end, filter, kSkipListCountSampleMatches);
  }

  // Walks each layer from `preds` while `before_end` holds, from the top layer down, and stops on the first layer
  // sampling `match_threshold` passing items or kSkipListCountSampleRange range nodes.
  template <typename TBeforeEnd, typename TFilter>
  FilteredRangeCount count_filtered_from(std::array<TNode *, kSkipListMaxHeight> const &preds,
                                         const TBeforeEnd &before_end, const TFilter &filter,
                                         uint64_t match_threshold) const {
    // A list small enough for layer 1 is walked exactly on layer 0.
    int const top_layer = SkipListLayerForCountEstimation(size()) == 1 ? 0 : static_cast<int>(kSkipListMaxHeight) - 1;
    uint64_t filtered_above = 0;
    uint64_t in_range_above = 0;
    for (int layer = top_layer;; --layer) {  // Layer 0 always returns.
      uint64_t in_range = 0;
      uint64_t filtered = 0;
      for (TNode *curr = next_live(preds[layer], static_cast<uint32_t>(layer));
           curr != nullptr && before_end(curr->obj);
           curr = next_live(curr, static_cast<uint32_t>(layer))) {
        ++in_range;
        if (filter(curr->obj)) ++filtered;
        if (in_range > kSkipListCountMaxLayerWalk) break;
      }
      auto const above = static_cast<uint8_t>(layer + 1);
      if (in_range > kSkipListCountMaxLayerWalk) {
        // The layer above is the finest complete sample, low by selection; this layer's partial count also bounds it.
        if ((filtered << layer) > (filtered_above << above)) {
          return {.sampled = filtered, .visited = in_range, .layer = static_cast<uint8_t>(layer), .exact = false};
        }
        return {.sampled = filtered_above, .visited = in_range_above, .layer = above, .exact = false};
      }
      if (layer == 0) return {.sampled = filtered, .visited = in_range, .layer = 0, .exact = true};
      if (filtered >= match_threshold || in_range >= kSkipListCountSampleRange) {
        return {.sampled = filtered, .visited = in_range, .layer = static_cast<uint8_t>(layer), .exact = false};
      }
      filtered_above = filtered;
      in_range_above = in_range;
    }
  }

  /// Exact up to kSkipListGroupSampleNodes entries. Above, each node of a sampled layer hits its group in proportion
  /// to the group's size, so the mean of 1 / size over the hits is distinct / entries without bias.
  template <typename TKeyOf>
  double estimate_average_group_size(const TKeyOf &key_of) const {
    auto const n = size();
    if (n == 0) return 0.0;
    if (n <= kSkipListGroupSampleNodes) {
      uint64_t entries = 0;
      uint64_t distinct = 0;
      TNode *prev = nullptr;
      for (TNode *curr = next_live(head_, 0); curr != nullptr; prev = curr, curr = next_live(curr, 0)) {
        ++entries;
        if (prev == nullptr || !(key_of(prev->obj) == key_of(curr->obj))) ++distinct;
      }
      return distinct == 0 ? 0.0 : static_cast<double>(entries) / static_cast<double>(distinct);
    }
    auto const top =
        std::min<uint32_t>(SkipListLayerForSampleCount(n, kSkipListGroupSampleNodes) + 1U, kSkipListMaxHeight - 1);
    // A layer emptied by concurrent removals hands the sample to the layer below.
    for (auto layer = top;; --layer) {
      double inverse_sum = 0.0;
      uint64_t samples = 0;
      TNode *memo = nullptr;  // Repeats of a group are adjacent, so the previous sample's count is the memo.
      double memo_size = 0.0;
      for (TNode *sample = next_live(head_, layer); sample != nullptr; sample = next_live(sample, layer)) {
        if (memo == nullptr || !(key_of(memo->obj) == key_of(sample->obj))) {
          memo = sample;
          memo_size = count_group_of(key_of, sample);
        }
        inverse_sum += 1.0 / memo_size;
        ++samples;
      }
      if (samples != 0) return static_cast<double>(samples) / inverse_sum;
      if (layer == 0) return 0.0;
    }
  }

  // The entries sharing `sample`'s key: exact up to kSkipListGroupSampleMatches, a layer estimate past it.
  template <typename TKeyOf>
  double count_group_of(const TKeyOf &key_of, TNode *sample) const {
    decltype(auto) key = key_of(sample->obj);
    auto const in_group = [&](TObj const &obj) { return key_of(obj) == key; };
    // The group head follows the last node, per layer, that precedes `sample` in the list with another key.
    std::array<TNode *, kSkipListMaxHeight> preds{};
    TNode *pred = head_;
    for (int layer = kSkipListMaxHeight - 1; layer >= 0; --layer) {
      TNode *curr = pred->nexts[layer].load(std::memory_order_acquire);
      while (curr != nullptr && curr->obj < sample->obj && !in_group(curr->obj)) {
        pred = curr;
        curr = pred->nexts[layer].load(std::memory_order_acquire);
      }
      preds[layer] = pred;
    }
    auto const count =
        count_filtered_from(preds, in_group, [](TObj const &) { return true; }, kSkipListGroupSampleMatches);
    // The sample is in its group even if it was removed since it was read.
    return static_cast<double>(std::max<uint64_t>(count.estimate(), 1));
  }

  template <typename TCallable>
  uint64_t estimate_average_number_of_equals(const TCallable &equal_cmp, int max_layer_for_estimation) const {
    MG_ASSERT(max_layer_for_estimation >= 1 && max_layer_for_estimation <= kSkipListMaxHeight,
              "Invalid layer for SkipList count estimation!");

    // We need to traverse some nodes to make the calculation correct, so find
    // the first layer that has some nodes, starting from the hinted layer.
    TNode *curr = nullptr;
    int layer = max_layer_for_estimation;
    while (curr == nullptr && layer > 0) {
      layer -= 1;
      curr = head_->nexts[layer].load(std::memory_order_acquire);
    }
    if (curr == nullptr) {
      // There are no elements in the list.
      return 0;
    }

    // Traverse the chain of nodes and count how many of them are unique and how
    // many have been visited in total. The traversal is initiated from the
    // determined layer. Then, equality is checked using layer 1 and a return to
    // the desired layer is performed. The traversal over layers looks as
    // follows ("+" are counted nodes, "*" are visited nodes):
    //
    //  10: *              *--*     *-- ...
    //   9: |              |  |     |
    //   8: |           *--*  |     |
    //   7: |           |     |     |
    //   6: |           |     |  *--*
    //   5: |     *--*--*     |  |
    //   4: |     |           |  |
    //   3: |     |           |  |
    //   2: |     |           |  |
    //   1: +--+--+           +--+
    uint64_t unique_count = 0;
    uint64_t nodes_traversed = 0;
    uint64_t traversal_limit = size_.load(std::memory_order_acquire);
    if (layer != 0) {
      // If the layer isn't 0 we don't want to traverse all of the equal items
      // because the whole list can be the same item. That is why we limit the
      // traversal to at most `sqrt(list_size)` items which is a good balance
      // between general correctness and time complexity.
      traversal_limit = static_cast<uint64_t>(std::sqrt(size_.load(std::memory_order_acquire)));
    }
    while (curr != nullptr) {
      // First, traverse the bottom layer to count the items.
      ++unique_count;
      TNode *pred = nullptr;
      uint64_t current_traversed = 0;
      while (curr != nullptr && current_traversed < traversal_limit) {
        if (pred) {
          const auto &pred_obj = pred->obj;
          const auto &curr_obj = curr->obj;
          if (!equal_cmp(pred_obj, curr_obj)) {
            break;
          }
        }
        pred = curr;
        curr = pred->nexts[0].load(std::memory_order_acquire);
        ++current_traversed;
      }
      nodes_traversed += current_traversed;
      // Second, find a node that has the necessary hight to return to the
      // desired layer.
      while (curr != nullptr && curr->height - 1 < layer) {
        curr = curr->nexts[curr->height - 1].load(std::memory_order_acquire);
      }
    }

    MG_ASSERT(unique_count > 0);

    return nodes_traversed / unique_count;
  }

  bool ok_to_delete(TNode *candidate, int layer_found) {
    // The paper has an incorrect check here. It expects the `layer_found`
    // variable to be 1-indexed, but in fact it is 0-indexed.
    return (candidate->fully_linked.load(std::memory_order_acquire) && candidate->height == layer_found + 1 &&
            !candidate->marked.load(std::memory_order_acquire));
  }

  template <typename TKey>
  bool remove(const TKey &key) {
    TNode *node_to_delete = nullptr;
    bool is_marked = false;
    int top_layer = -1;
    std::array<TNode *, kSkipListMaxHeight> preds{};
    std::array<TNode *, kSkipListMaxHeight> succs{};
    std::unique_lock<SpinLock> node_guard;
    while (true) {
      int layer_found = find_node<GCPolicy::DoNotRun>(key, preds, succs);
      if (is_marked || (layer_found != -1 && ok_to_delete(succs[layer_found], layer_found))) {
        if (!is_marked) {
          node_to_delete = succs[layer_found];
          top_layer = node_to_delete->height;
          node_guard = std::unique_lock{node_to_delete->lock};
          if (node_to_delete->marked.load(std::memory_order_acquire)) {
            return false;
          }
          node_to_delete->marked.store(true, std::memory_order_release);
          is_marked = true;
        }

        std::unique_lock<SpinLock> guards[kSkipListMaxHeight];
        TNode *pred, *succ, *prev_pred = nullptr;
        bool valid = true;
        // The paper has a wrong condition here. In the paper it states that
        // this loop should have `(layer <= top_layer)`, but that isn't correct.
        for (int layer = 0; valid && (layer < top_layer); ++layer) {
          pred = preds[layer];
          succ = succs[layer];
          if (pred != prev_pred) {
            guards[layer] = std::unique_lock{pred->lock};
            prev_pred = pred;
          }
          valid = !pred->marked.load(std::memory_order_acquire) &&
                  pred->nexts[layer].load(std::memory_order_acquire) == succ;
        }

        if (!valid) continue;

        // The paper is also wrong here. It states that the loop should start
        // from `top_layer` which is wrong.
        for (int layer = top_layer - 1; layer >= 0; --layer) {
          preds[layer]->nexts[layer].store(node_to_delete->nexts[layer].load(std::memory_order_acquire),
                                           std::memory_order_release);
        }
        gc_.Collect(node_to_delete);
        size_.fetch_add(-1, std::memory_order_acq_rel);
        return true;
      } else {
        return false;
      }
    }
  }

  /// A walk over about `target_samples` items spread through the list, for a caller wanting the shape of the
  /// list rather than its contents: fenceposts for a parallel split, or a distribution. See SamplingRange.
  SamplingRange sampling_range(uint64_t target_samples) const {
    auto const level = SkipListLayerForSampleCount(size(), target_samples);
    // head_ is never marked, so stepping from it is what reaches the first live node.
    return SamplingRange{SamplingIterator{next_live(head_, level), level}, SamplingIterator{}};
  }

  /// Creates chunks for parallel processing of the skip list.
  /// Uses the maximum layer for efficient chunking, splitting based on max-height elements.
  /// Ensures complete coverage by making first chunk start from beginning and last chunk end at end.
  /// This method is thread-safe and can be called concurrently.
  ///
  /// @param num_chunks The number of chunks to create
  /// @return ChunkCollection containing the chunks
  ChunkCollection create_chunks(size_t num_chunks) const {
    if (head_ == nullptr) {
      // Return one empty chunk for empty list
      return {{Chunk{nullptr, nullptr}}};
    }

    std::array<TNode *, kSkipListMaxHeight> start{};
    std::array<TNode *, kSkipListMaxHeight> end{};
    for (int layer = 0; layer < kSkipListMaxHeight; ++layer) {
      start[layer] = head_->nexts[layer].load(std::memory_order_acquire);
    }
    return create_chunks_(num_chunks, start, end);
  }

  template <typename TKey>
  ChunkCollection create_chunks(size_t num_chunks, const std::optional<TKey> &lower_bound,
                                const std::optional<TKey> &upper_bound) const {
    if (head_ == nullptr) {
      // Return one empty chunk for empty list
      return {{Chunk{nullptr, nullptr}}};
    }

    if (lower_bound && upper_bound && lower_bound.value() > upper_bound.value()) {
      // Invalid range
      return {{Chunk{nullptr, nullptr}}};
    }

    std::array<TNode *, kSkipListMaxHeight> preds{};
    std::array<TNode *, kSkipListMaxHeight> succs{};
    std::array<TNode *, kSkipListMaxHeight> start{};
    std::array<TNode *, kSkipListMaxHeight> end{};

    if (lower_bound) {
      auto found_layer = find_node<GCPolicy::DoNotRun>(lower_bound.value(), preds, start);
      // Lower bound not found
      if (found_layer == -1 && start[0] == nullptr) {
        return {{Chunk{nullptr, nullptr}}};
      }
    } else {
      for (int layer = 0; layer < kSkipListMaxHeight; ++layer) {
        start[layer] = head_->nexts[layer].load(std::memory_order_acquire);
      }
    }

    if (upper_bound) {
      find_node<GCPolicy::DoNotRun>(upper_bound.value(), end, succs);
      for (int layer = 0; layer < kSkipListMaxHeight; ++layer) {
        // end is preds which are defaulted to head_, but head_ is not a valid node, so we must use nexts
        auto *current = end[layer] == head_ ? head_->nexts[layer].load(std::memory_order_acquire) : end[layer];
        // Find the first element over the bound
        while (current != nullptr && current->obj <= upper_bound.value()) {
          if (!current->marked.load(std::memory_order_acquire)) {
            while (!current->fully_linked.load(std::memory_order_acquire));
          }
          current = current->nexts[layer].load(std::memory_order_acquire);
        }
        end[layer] = current;
      }
    }

    return create_chunks_(num_chunks, start, end);
  }

  /// Creates chunks for parallel processing of the skip list.
  ChunkCollection create_chunks_(size_t num_chunks, std::array<TNode *, kSkipListMaxHeight> &start,
                                 std::array<TNode *, kSkipListMaxHeight> &end) const {
    if (num_chunks == 0) {
      return ChunkCollection{};
    }

    // Find the highest layer with enough elements for chunking
    std::vector<TNode *> cached_layer_nodes;
    int layer = SkipListLayerForCountEstimation(size()) - 1;
    for (; layer >= 0; --layer) {
      cached_layer_nodes.clear();
      cached_layer_nodes.reserve(ExpectedSizeAtLayer(size(), layer + 1));
      // Count max-height elements (elements that appear at this layer)
      TNode *current = start[layer];
      TNode *layer_end = end[layer];
      while (current != layer_end) {
        // Only count nodes that are both fully_linked and not marked
        if (!current->marked.load(std::memory_order_acquire)) {
          cached_layer_nodes.push_back(current);
          while (!current->fully_linked.load(std::memory_order_acquire));
        }
        current = current->nexts[layer].load(std::memory_order_acquire);
      }

      if (cached_layer_nodes.size() >= num_chunks) {
        break;  // Found the layer with enough elements
      }
    }

    if (cached_layer_nodes.empty()) {
      // If there are no max-height elements, return the complete list as one chunk
      return {{Chunk{start[0], end[0]}}};
    }

    // If we have fewer max-height elements than chunks, adjust
    if (cached_layer_nodes.size() < num_chunks) {
      layer = 0;  // We got to the bottom layer
      num_chunks = cached_layer_nodes.size();
    }

    std::vector<Chunk> chunks(num_chunks, Chunk{nullptr, nullptr});

    uint64_t elements_per_chunk = cached_layer_nodes.size() / num_chunks;
    uint64_t remainder = cached_layer_nodes.size() % num_chunks;

    // First chunk starts from the very beginning of the list (head_->nexts[0])
    // This ensures we capture any newly inserted elements at the beginning
    TNode *current_start = start[0];
    for (size_t i = 0; i < num_chunks; ++i) {
      TNode *range_end = end[0];
      const auto next_pos = (i + 1);
      const auto end_pos = next_pos * elements_per_chunk + (next_pos < remainder ? next_pos : remainder);
      if (end_pos < cached_layer_nodes.size()) {
        range_end = cached_layer_nodes[end_pos];
      }
      chunks[i] = Chunk{current_start, range_end};
      current_start = range_end;
    }

    return ChunkCollection{std::move(chunks)};
  }

 private:
  TNode *head_{nullptr};
  mutable SkipListGc<TObj, Alloc> gc_;

  std::atomic<uint64_t> size_{0};
};

template <typename TObj>
using SkipListDb = SkipList<TObj, memory::DbAwareAllocator<char>>;

template <typename TObj>
using SkipListGcDb = SkipListGc<TObj, memory::DbAwareAllocator<char>>;
}  // namespace memgraph::utils
