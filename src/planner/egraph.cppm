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

module;

#include <algorithm>
#include <cassert>

#include "utils/small_vector.hpp"

// When fuzzing we always want assert regardless of Debug vs Release
#ifdef ASSERT_FUZZ

#undef assert

#define assert(expr)                                                                                   \
  ((expr) ? (void)0                                                                                    \
          : throw std::runtime_error(std::string("Assertion failed: ") + #expr + " at " __FILE__ ":" + \
                                     std::to_string(__LINE__)))

#endif

#include <bit>
#include <limits>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include <boost/container/flat_set.hpp>
#include <boost/container/small_vector.hpp>
#include <boost/unordered/unordered_flat_map.hpp>
#include <boost/unordered/unordered_flat_set.hpp>
#include <strong_type/strong_type.hpp>

export module memgraph.planner.core.egraph;

// Export standalone modules (part of public API)
export import memgraph.planner.core.eids;
export import memgraph.planner.core.concepts;

// Export partitions
export import :enode;
export import :eclass;

// Internal dependencies (not exported to consumers)
import memgraph.planner.core.constants;
import memgraph.planner.core.union_find;

export namespace memgraph::planner::core {

inline auto canonical_eclass(UnionFind &uf, EClassId id) -> EClassId { return EClassId{uf.Find(id.value_of())}; }

inline auto canonical_eclass(UnionFind &uf, ENodeId id) -> EClassId { return EClassId{uf.Find(id.value_of())}; }

/// Set of e-class IDs with O(1) add, remove, and contains operations.
/// Uses swap-with-last removal and dense index tracking.
class EClassSet {
 public:
  static constexpr std::size_t kNotPresent = std::numeric_limits<std::size_t>::max();

  void clear() {
    buffer_.clear();
    id_to_index_.clear();
  }

  void add(EClassId id) {
    assert(static_cast<std::size_t>(id.value_of()) == id_to_index_.size());
    id_to_index_.emplace_back(buffer_.size());
    buffer_.push_back(id);
  }

  void remove(EClassId id) {
    assert(contains(id) && "removing an EClassId not present in the set");
    auto idx = static_cast<std::size_t>(id.value_of());
    std::size_t const buf_idx = id_to_index_[idx];

    if (buf_idx != buffer_.size() - 1) {
      EClassId moved = buffer_.back();
      buffer_[buf_idx] = moved;
      id_to_index_[static_cast<std::size_t>(moved.value_of())] = buf_idx;
    }

    buffer_.pop_back();
    id_to_index_[idx] = kNotPresent;
  }

  [[nodiscard]] auto contains(EClassId id) const -> bool {
    auto idx = static_cast<std::size_t>(id.value_of());
    return idx < id_to_index_.size() && id_to_index_[idx] != kNotPresent;
  }

  [[nodiscard]] inline auto data() const -> std::span<EClassId const> { return buffer_; }

  [[nodiscard]] inline auto size() const -> std::size_t { return buffer_.size(); }

  [[nodiscard]] inline auto empty() const -> bool { return buffer_.empty(); }

 private:
  std::vector<EClassId> buffer_;
  std::vector<std::size_t> id_to_index_;  // indexed by EClassId value, kNotPresent = not in buffer
};

namespace detail {
struct EGraphBase {
  /**
   * @brief Find canonical representative of an e-class
   */
  inline auto find(EClassId id) const -> EClassId { return canonical_eclass(union_find_, id); }

  inline auto find(ENodeId id) const -> EClassId { return canonical_eclass(union_find_, id); }

  /**
   * @brief Get the total number of e-nodes ever created
   */
  inline auto num_nodes() const -> size_t { return union_find_.Size(); }

  /**
   * @brief Get the number of dead (duplicate) e-nodes removed during rebuild
   */
  inline auto num_dead_nodes() const -> size_t { return num_dead_nodes_; }

  /**
   * @brief Get the number of live e-nodes (total - dead)
   */
  inline auto num_live_nodes() const -> size_t { return num_nodes() - num_dead_nodes_; }

  /**
   * @brief Check if rebuilding is needed
   */
  [[nodiscard]] inline auto needs_rebuild() const -> bool { return !rebuild_worklist_.empty(); }

  /**
   * @brief Get the number of e-classes awaiting rebuilding
   */
  [[nodiscard]] inline auto worklist_size() const -> size_t { return rebuild_worklist_.size(); }

  /**
   * @brief Canonical e-classes changed since the last clear_touched().
   *
   * Every newly-inserted e-class, every merge target, and every e-class whose
   * facts an analysis refresh widened, canonicalized and de-duplicated on read.
   * Cascade merges during rebuild go through merge()/merge_all(), which also
   * record here, so the set is complete. Survives rebuild(); drain per pass with
   * clear_touched().
   */
  void touched_eclasses_into(boost::unordered_flat_set<EClassId> &out) const {
    out.clear();
    out.reserve(touched_.size());
    for (auto id : touched_) out.insert(find(id));
  }

  /// Forget the touched-set; the next pass starts from empty.
  inline void clear_touched() { touched_.clear(); }

  /**
   * @brief E-class ids that stopped naming a class since the last clear_retired().
   *
   * The counterpart of the touched-set, for a consumer holding its own
   * id-keyed structures: a merge leaves the absorbed id naming nothing, and
   * only the merge sees which id that was. Cascade merges during rebuild record
   * here too. Survives rebuild(); drain per pass with clear_retired().
   *
   * Each id appears once: an absorbed id never names a class again, so no
   * later merge can absorb it a second time.
   */
  [[nodiscard]] inline auto retired_eclasses() const -> std::span<EClassId const> { return retired_; }

  /// Forget the retired-set; the next pass starts from empty.
  void clear_retired() { retired_.clear(); }

 protected:
  /// Record that `id` was absorbed by a merge and no longer names a class.
  void mark_retired(EClassId id) { retired_.push_back(id); }

 protected:
  /// Record that `id` is new or newly merged. Both arming and the analysis
  /// refresh want both cases, so one entry point keeps a change site from
  /// feeding only one of them.
  void mark_changed(EClassId id) {
    touched_.push_back(id);
    // Nothing reads the list unless some symbol recomputes facts, and this runs
    // on every e-class created and every merge.
    if (tracks_analysis_) analysis_dirty_.push_back(id);
  }

 public:
  /// Declare whether any symbol recomputes facts from its children. Set once by
  /// the typed wrapper, which is the layer that knows the symbols' traits.
  ///
  /// Recording is the default, so a graph built straight through `emplace` is
  /// safe without saying anything: recording when nothing derives facts wastes
  /// a visit the refresh discards, while failing to record strands a fact a
  /// rewrite may already have been allowed to read.
  inline void set_tracks_analysis(bool tracks) { tracks_analysis_ = tracks; }

 protected:
  mutable UnionFind union_find_;
  boost::unordered_flat_set<EClassId> rebuild_worklist_;
  // Raw (pre-canonicalization) ids of e-classes changed since clear_touched(),
  // repeats included; see touched_eclasses_into() for the read contract.
  // Vectors here and below, as each is only appended to, read whole and
  // cleared: a flat set's clear() costs its capacity, which construction
  // grows to the size of the graph, and every refresh and pass would pay it.
  std::vector<EClassId> touched_;
  // Ids absorbed by a merge since clear_retired(); see retired_eclasses().
  std::vector<EClassId> retired_;
  // Changes awaiting an analysis refresh. Separate from the touched set because
  // a driver may hold that one across passes or clear it each pass, which would
  // leave the refresh's result depending on the driver in use. Repeats are
  // allowed; the refresh canonicalises and dedupes before walking.
  std::vector<EClassId> analysis_dirty_;
  bool tracks_analysis_ = true;
  size_t num_dead_nodes_ = 0;
  // Indexed by e-node id: ParentList::kDead once rebuild finds the e-node
  // duplicates another. Parent lists drop such e-nodes lazily, when rebuild
  // compacts them. ParentList::compact also uses the byte as scratch.
  std::vector<std::uint8_t> dead_enodes_;
  // Children of e-nodes that died since the last compaction.
  std::vector<EClassId> parents_to_compact_;
};
}  // namespace detail

/// Result of emplace operation
struct EmplaceResult {
  EClassId eclass_id;  // current e-class ID (can be invalidated by merges)
  ENodeId enode_id;    // e-node identifier, valid until next rebuild() which may remove duplicates
  bool did_insert;     // true if a new e-node was created
};

/// Result of merge operation
struct MergeResult {
  EClassId eclass_id;  // canonical e-class ID after merge
  bool did_merge;      // true if merge was performed (false if already equivalent)
};

/// Internal type for hashcons storage: the e-node holding a canonical form.
/// Its e-class is not stored. An e-node's id is the id of the e-class it was
/// created in, and merges only ever join its e-class to others, so the
/// union-find finds its current e-class from its own id; storing the e-class
/// would need updating on every merge, for every e-node of the merged class.
struct ENodeInfo {
  [[nodiscard]] auto eclass(UnionFind &uf) const -> EClassId { return canonical_eclass(uf, enode_id); }

  ENodeId enode_id;
};

/**
 * Contains reusable buffers and state that don't depend on Symbol type.
 */
struct BaseProcessingContext {
  ENodeContext enode_context;
  UnionFindContext union_find_context;
  std::vector<strong::underlying_type_t<EClassId>> canonical_eclass_ids;
  boost::container::flat_set<EClassId> canonicalized_chunk;

  /// Deferred duplicate removals for repair_hashcons_eclass.
  std::vector<ENodeId> pending_duplicate_removals;

  /// The parents process_parents repairs, copied out of the class first.
  std::vector<ENodeId> parents_snapshot;

  /// A byte per e-class id, zero between uses: the refresh marks each class it
  /// has queued, and clears its marks before returning.
  std::vector<std::uint8_t> class_marks;

  /// The analysis refresh's worklist, kept here so a pass reuses the storage a
  /// previous one grew instead of building the buffer again each time.
  auto analysis_worklist_container() -> std::vector<ENodeId> & {
    analysis_worklist.clear();
    return analysis_worklist;
  }

 private:
  std::vector<ENodeId> analysis_worklist;
};

/**
 * Contains reusable buffers and state
 */
template <typename Symbol>
struct ProcessingContext : BaseProcessingContext {
  ProcessingContext() { canonicalized_chunk.reserve(REBUILD_BATCH_SIZE); }

  auto rebuild_canonicalized_chunk_container() -> boost::container::flat_set<EClassId> & {
    canonicalized_chunk.clear();
    return canonicalized_chunk;
  }
};

/**
 * A vector whose elements never move. Elements live in segments that double
 * in size, the first holding 2^FirstSegmentBits: a reference stays valid as the
 * vector grows, the way std::deque keeps one, while an index costs a few bit
 * operations instead of the division and block-map read std::deque pays for
 * its small fixed blocks, and neighbouring ids share a segment.
 */
template <typename T, std::size_t FirstSegmentBits = 4>
class StableVector {
  static constexpr std::size_t kFirst = std::size_t{1} << FirstSegmentBits;

 public:
  StableVector() = default;
  StableVector(StableVector const &) = delete;
  auto operator=(StableVector const &) -> StableVector & = delete;

  StableVector(StableVector &&other) noexcept
      : segments_(std::exchange(other.segments_, {})), size_(std::exchange(other.size_, 0)) {}

  auto operator=(StableVector &&other) noexcept -> StableVector & {
    if (this != &other) {
      release();
      segments_ = std::exchange(other.segments_, {});
      size_ = std::exchange(other.size_, 0);
    }
    return *this;
  }

  ~StableVector() { release(); }

  [[nodiscard]] inline auto operator[](std::size_t index) -> T & { return *slot(index); }

  [[nodiscard]] inline auto operator[](std::size_t index) const -> T const & { return *slot(index); }

  [[nodiscard]] inline auto size() const -> std::size_t { return size_; }

  template <typename... Args>
  auto emplace_back(Args &&...args) -> T & {
    if (size_ == capacity()) {
      segments_.push_back(std::allocator<T>{}.allocate(kFirst << segments_.size()));
    }
    auto *element = std::construct_at(slot(size_), std::forward<Args>(args)...);
    ++size_;
    return *element;
  }

  /// Allocates the segments `capacity` elements need, constructing nothing.
  void reserve(std::size_t capacity) {
    while (this->capacity() < capacity) {
      segments_.push_back(std::allocator<T>{}.allocate(kFirst << segments_.size()));
    }
  }

  /// Destroys every element and keeps the segments for reuse.
  void clear() {
    for (std::size_t index = 0; index < size_; ++index) std::destroy_at(slot(index));
    size_ = 0;
  }

 private:
  /// Element `index` is at offset `index + kFirst - 2^k` of segment
  /// `k - FirstSegmentBits`, where 2^k is the largest power of two not above
  /// `index + kFirst`.
  [[nodiscard]] inline auto slot(std::size_t index) const -> T * {
    auto const shifted = index + kFirst;
    auto const top = static_cast<std::size_t>(std::bit_width(shifted)) - 1;
    return segments_[top - FirstSegmentBits] + (shifted - (std::size_t{1} << top));
  }

  [[nodiscard]] inline auto capacity() const -> std::size_t { return (kFirst << segments_.size()) - kFirst; }

  void release() {
    clear();
    for (std::size_t segment = 0; segment < segments_.size(); ++segment) {
      std::allocator<T>{}.deallocate(segments_[segment], kFirst << segment);
    }
    segments_.clear();
  }

  std::vector<T *> segments_;
  std::size_t size_ = 0;
};

/**
 * E-classes by id. Ids are dense, handed out one per e-node by the union-find,
 * so a vector indexed by id finds a class without hashing. A slot is empty
 * once its class has been merged into another. Classes are held in place, in
 * storage that never moves, so a reference to one stays valid while others
 * are added and reaching one costs no extra indirection.
 */
template <typename Analysis>
class ClassTable {
 public:
  auto find(EClassId id) const -> EClass<Analysis> * {
    auto const index = static_cast<std::size_t>(id.value_of());
    if (index >= slots_.size()) return nullptr;
    auto &slot = const_cast<std::optional<EClass<Analysis>> &>(slots_[index]);
    return slot ? &*slot : nullptr;
  }

  [[nodiscard]] inline auto contains(EClassId id) const -> bool { return find(id) != nullptr; }

  template <typename... Args>
  void emplace(EClassId id, Args &&...args) {
    auto const index = static_cast<std::size_t>(id.value_of());
    while (slots_.size() <= index) slots_.emplace_back();
    assert(!slots_[index] && "e-class id already in use");
    slots_[index].emplace(std::forward<Args>(args)...);
    ++size_;
  }

  void erase(EClassId id) {
    auto &slot = slots_[static_cast<std::size_t>(id.value_of())];
    assert(slot && "erasing an absent e-class");
    slot.reset();
    --size_;
  }

  [[nodiscard]] inline auto size() const -> std::size_t { return size_; }

  [[nodiscard]] inline auto empty() const -> bool { return size_ == 0; }

  inline void reserve(std::size_t capacity) { slots_.reserve(capacity); }

  void clear() {
    slots_.clear();
    size_ = 0;
  }

  /// The live classes in id order, as (id, class) pairs.
  auto entries() const {
    return std::views::iota(std::size_t{0}, slots_.size()) |
           std::views::filter([this](std::size_t index) { return slots_[index].has_value(); }) |
           std::views::transform([this](std::size_t index) {
             return std::make_pair(EClassId{static_cast<uint32_t>(index)}, std::cref(*slots_[index]));
           });
  }

 private:
  StableVector<std::optional<EClass<Analysis>>> slots_;
  std::size_t size_ = 0;
};

/**
 * @brief e-graph with defered invariant maintenance
 *
 * @tparam Symbol The type used for operation symbols in expressions
 * @tparam Analysis Analysis type for domain-specific data
 */
template <typename Symbol, typename Analysis>
struct EGraph : private detail::EGraphBase {
  EGraph() : EGraph(256 /*an ok default capacity*/) {}

  explicit EGraph(size_t capacity) {
    classes_.reserve(capacity);
    hashcons_.reserve(capacity);
  }

  EGraph(EGraph &&) noexcept = default;
  auto operator=(EGraph &&) noexcept -> EGraph & = default;

  using EGraphBase::clear_retired;
  using EGraphBase::clear_touched;
  using EGraphBase::find;
  using EGraphBase::needs_rebuild;
  using EGraphBase::num_dead_nodes;
  using EGraphBase::num_live_nodes;
  using EGraphBase::num_nodes;
  using EGraphBase::retired_eclasses;
  using EGraphBase::set_tracks_analysis;
  using EGraphBase::touched_eclasses_into;
  using EGraphBase::worklist_size;

  /// Symbol and analysis recovered from the graph type alone, so generic engine
  /// code (the rewrite engine) needs only a single graph type parameter.
  using symbol_type = Symbol;
  using analysis_type = Analysis;

  /**
   * @brief Emplace an e-node, or find the identical one
   *
   * Children may be stale ids; each is canonicalised before the e-node is
   * looked up.
   * @return EmplaceResult - (eclass_id, enode_id, did_insert)
   */
  auto emplace(Symbol symbol, utils::small_vector<EClassId> children, uint64_t disambiguator = 0,
               Analysis seed = Analysis{}) -> EmplaceResult;

  /**
   * @brief Emplace leaf nodes with optional disambiguator
   * @return EmplaceResult - (eclass_id, enode_id, did_insert)
   */
  auto emplace(Symbol symbol, uint64_t disambiguator = 0, Analysis seed = Analysis{}) -> EmplaceResult;

  /**
   * @brief Convenience overload accepting initializer list for children
   *
   * Allows inline specification of children without explicit vector construction.
   * Example: egraph.emplace(Symbol::Plus, {a, b})
   * @return EmplaceResult - (eclass_id, enode_id, did_insert)
   */
  auto emplace(Symbol symbol, std::initializer_list<EClassId> children, uint64_t disambiguator = 0,
               Analysis seed = Analysis{}) -> EmplaceResult {
    return emplace(std::move(symbol), utils::small_vector(children), disambiguator, std::move(seed));
  }

  /**
   * @brief Merge two e-classes
   * @return MergeResult with canonical e-class ID and whether merge was performed
   *         If both IDs were already in the same e-class, returns {canonical, false}
   * @note The two classes are joined in the union-find before their analyses
   *       merge. If Analysis::merge throws, the e-graph is left inconsistent
   *       and may only be destroyed.
   */
  auto merge(EClassId a, EClassId b) -> MergeResult;

  /**
   * @brief Get e-class by canonical ID
   */
  auto eclass(EClassId id) -> EClass<Analysis> & {
    assert(classes_.contains(id) && "id needs to be canonical");
    return *classes_.find(id);
  }

  /**
   * @brief Get e-class by canonical ID
   */
  auto eclass(EClassId id) const -> EClass<Analysis> const & {
    assert(classes_.contains(id) && "id needs to be canonical");
    return *classes_.find(id);
  }

  /**
   * @brief Analysis of `id`'s e-class, canonicalising first.
   *
   * The one place "canonicalise then fetch analysis" lives; a fact-gated read
   * takes the arm it needs off the returned Analysis.
   */
  inline auto analysis_of(EClassId id) const -> Analysis const & { return eclass(find(id)).analysis(); }

  /// Which e-classes an analysis refresh starts from. `Everything` reaches the
  /// same fixpoint by definition, so it is the reference a harness holds the
  /// incremental walk to; too costly for a pass, which is why `Changed` exists.
  enum class AnalysisScope : std::uint8_t {
    Changed,
    Everything,
  };

  /**
   * @brief Recompute analysis facts, reporting how many updates widened a
   *        class - a caller only asks whether anything moved at all.
   *
   * `update_node(enode, facts)` widens `facts` from the e-node's children and
   * answers whether it changed anything.
   *
   * Propagation is congruence's shape: widening a class's facts can widen those
   * of every class reading it as a child, so the work walks up parent edges and
   * reaches an e-node only when one of its children moved. An e-node's id
   * canonicalises to the class holding it, so a parent needs no lookup beyond
   * `find`.
   *
   * A class whose facts moved joins the touched set, which is the only thing
   * incremental arming reads: a fact that moved unannounced leaves every rule
   * gated on it unarmed, and the next pass would skip a rewrite full saturation
   * performs.
   */
  template <AnalysisScope Scope = AnalysisScope::Changed, typename UpdateNode>
  auto refresh_analysis(BaseProcessingContext &ctx, UpdateNode &&update_node) -> std::size_t {
    auto &worklist = ctx.analysis_worklist_container();
    if constexpr (Scope == AnalysisScope::Changed) {
      // Both the class's own e-nodes and the e-nodes reading it: a new class
      // holds facts only `update` can establish, and a merged class can make
      // its readers' facts derivable.
      //
      // Canonicalise and dedupe before queueing any of it. The change set holds
      // the root each merge produced, so a congruence cascade leaves an entry
      // per merge having collapsed them into far fewer surviving classes, and
      // queueing per entry pushes a class's e-nodes once for every merge that
      // reached it. Deduped by marking a byte per class id, which is linear in
      // the change set where sorting it was not, and the change set after a
      // cascade is the size of everything the cascade merged.
      auto &canonical_ids = ctx.canonical_eclass_ids;
      auto &marks = ctx.class_marks;
      // Grown with headroom: a pass adds classes before every refresh, and
      // growing to the exact size each time would copy the whole array then.
      if (marks.size() < union_find_.Size()) marks.resize(std::bit_ceil(union_find_.Size()));
      canonical_ids.clear();
      for (auto const id : analysis_dirty_) {
        auto const canonical = find(id).value_of();
        if (marks[canonical] != 0) continue;
        marks[canonical] = 1;
        canonical_ids.push_back(canonical);
      }
      for (auto const raw_id : canonical_ids) marks[raw_id] = 0;

      for (auto const raw_id : canonical_ids) {
        auto const *found = classes_.find(EClassId{raw_id});
        if (found == nullptr) continue;
        auto const &eclass = *found;
        worklist.insert(worklist.end(), eclass.nodes().begin(), eclass.nodes().end());
        worklist.insert(worklist.end(), eclass.parents().begin(), eclass.parents().end());
      }
    } else {
      for (auto const id : canonical_eclass_ids()) {
        auto const &eclass = this->eclass(id);
        worklist.insert(worklist.end(), eclass.nodes().begin(), eclass.nodes().end());
      }
    }
    // Either scope leaves nothing pending: the sweep covers every class the
    // change set names, so keeping the set would buy a later walk that revisits
    // what this one settled, and nothing would ever bound its size.
    analysis_dirty_.clear();

    // Per e-node rather than per e-class is what keeps a change cheap: an
    // e-class gathers every equivalent form of an expression, and only the form
    // whose child moved has anything to say.
    std::size_t changed_total = 0;
    while (!worklist.empty()) {
      auto const enode_id = worklist.back();
      worklist.pop_back();

      auto const canonical = find(enode_id);
      auto *found = classes_.find(canonical);
      if (found == nullptr) continue;  // merged away since it was queued
      auto &eclass = *found;

      if (!update_node(get_enode(enode_id), eclass.analysis_for_refresh())) continue;

      // What termination rests on: `update` is a pure function of the
      // children's facts, so applying it again adds nothing. An update that
      // answers yes a second time reported a change it never made, and the
      // walk would revisit this e-node without bound once a merge has made its
      // class its own ancestor.
      assert(!update_node(get_enode(enode_id), eclass.analysis_for_refresh()) &&
             "an analysis update reported a change without widening the facts");

      ++changed_total;
      // Announced to arming only. The e-nodes reading this class are queued
      // right here, so re-dirtying it would buy a repeat walk finding nothing.
      touched_.push_back(canonical);
      worklist.insert(worklist.end(), eclass.parents().begin(), eclass.parents().end());
    }
    return changed_total;
  }

  /**
   * @brief Check if an e-class exists and is canonical
   */
  auto has_class(EClassId id) const -> bool;

  /**
   * @brief Get the number of distinct e-classes
   */
  inline auto num_classes() const -> size_t { return classes_.size(); }

  /**
   * @brief Check if the e-graph contains no e-classes
   */
  inline auto empty() const -> bool { return classes_.empty(); }

  /**
   * @brief Remove all e-classes and reset to empty state
   */
  void clear();

  /**
   * @brief Get span of all canonical e-class IDs
   *
   * Returns a contiguous span suitable for efficient iteration.
   * Maintained incrementally during emplace() and merge operations.
   */
  inline auto canonical_eclass_ids() const -> std::span<EClassId const> { return canonical_eclasses_.data(); }

  /**
   * @brief Get range of all canonical e-classes
   *
   * Uses std::views instead of range-v3 so ADL works with C++20 modules.
   */
  inline auto canonical_classes() const { return classes_.entries(); }

  /**
   * @brief Reserve capacity for expected number of e-classes
   */
  void reserve(size_t num_classes) {
    classes_.reserve(num_classes);
    hashcons_.reserve(num_classes);
  }

  /**
   * @brief Get e-node by ID with reference access
   *
   * @note Accessing a dead (duplicate-removed) e-node is memory-safe but logically
   * incorrect - the e-node's data still exists in storage but is no longer part of
   * any e-class. Always re-obtain ENodeIds from eclass.nodes() after rebuild().
   *
   * Safe usage pattern:
   * @code
   *   for (auto enode_id : eclass.nodes()) {
   *     auto const& enode = egraph.get_enode(enode_id);  // Always valid
   *   }
   * @endcode
   */
  auto get_enode(ENodeId id) -> ENode<Symbol> & {
    assert(id.value_of() < enode_storage_.size());
    return enode_storage_[id.value_of()];
  }

  /// @copydoc get_enode(ENodeId)
  auto get_enode(ENodeId id) const -> ENode<Symbol> const & {
    assert(id.value_of() < enode_storage_.size());
    return enode_storage_[id.value_of()];
  }

  /**
   * @brief Restore all e-graph invariants using rebuilding algorithm
   *
   * @note Invalidation: This operation may remove duplicate e-nodes (e-nodes with
   * identical canonical form). ENodeIds obtained before rebuild may refer to dead
   * storage after this call. Re-obtain ENodeIds from eclass.nodes() after rebuilding.
   *
   * @note Rebuild merges congruent classes through merge(), so an exception from
   *       Analysis::merge here leaves the e-graph as merge() does: it may only be
   *       destroyed.
   */
  void rebuild(ProcessingContext<Symbol> &ctx);

  /**
   * @brief checks if a rebuild is required
   */
  inline auto needs_rebuild() const -> bool { return !rebuild_worklist_.empty(); }

  /**
   * @brief Checks that congruence has been maintained post rebuild. Only used in test code.
   */
  bool ValidateCongruenceClosure();

 protected:
  /**
   * @brief Repair hashcons entries for all e-nodes in an e-class
   * @return The canonical e-class ID after any merges (may differ from eclass_id if
   *         duplicates were found that required merging with other e-classes)
   */
  auto repair_hashcons_eclass(EClass<Analysis> const &eclass, EClassId eclass_id, BaseProcessingContext &ctx)
      -> EClassId;

  struct RepairResult {
    std::optional<EClassId> merge_target;
    std::optional<ENodeId> duplicate_enode;
  };

  /**
   * @brief Repair hashcons entry for a single e-node
   *
   * Canonicalizes the enode and updates hashcons. If the canonical form already
   * exists, returns the duplicate enode ID. Caller handles removal.
   */
  auto repair_hashcons_enode(ENodeId enode_id, EClassId eclass_id) -> RepairResult;

  void process_parents(EClass<Analysis> &eclass, ProcessingContext<Symbol> &ctx);

  /// Bulk merge multiple e-classes. Takes sorted, deduplicated canonical IDs.
  /// Returns the merged canonical e-class ID.
  auto merge_all(std::span<const uint32_t> canonical_ids, UnionFindContext &uf_ctx) -> EClassId;

  void merge_eclasses(EClass<Analysis> &destination, EClassId other_id);

  void remove_duplicate_enode(ENode<Symbol> const &enode, ENodeId enode_id, EClassId eclass_id);

  /// Drops repeated and dead e-nodes from `parents`.
  void compact_parents(detail::ParentList &parents) { parents.compact(dead_enodes_); }

  /// Compacts the parent lists of every class that lost a parent this rebuild.
  void compact_disturbed_parents();

  auto intern_enode(ENode<Symbol> enode) -> ENodeRef<Symbol>;

  ClassTable<Analysis> classes_;
  boost::unordered_flat_map<ENodeRef<Symbol>, ENodeInfo, ENodeRefHash<Symbol>> hashcons_;
  StableVector<ENode<Symbol>> enode_storage_;
  EClassSet canonical_eclasses_;
};

// ========================================================================
// Egraph methods
// ========================================================================

template <typename Symbol, typename Analysis>
auto EGraph<Symbol, Analysis>::emplace(Symbol symbol, uint64_t disambiguator, Analysis seed) -> EmplaceResult {
  // construct leaf e-node with disambiguator
  auto canonical_node = ENode{std::move(symbol), {}, disambiguator};

  auto it = hashcons_.find(ENodeRef{canonical_node});
  if (it != hashcons_.end()) {
    auto const existing_eclass = it->second.eclass(union_find_);
    // Seed-purity check (see SymbolMakeTraits): merge the kept analysis into the
    // discarded seed - no-op on agreement, throws if a trait broke the contract.
    // Catches a mismatch only when the kept class already holds the fact.
    // Fact-free analyses (e.g. NoAnalysis) supply a no-op merge.
    seed.merge(eclass(existing_eclass).analysis());
    return {.eclass_id = existing_eclass, .enode_id = it->second.enode_id, .did_insert = false};
  }

  auto new_id = union_find_.MakeSet();
  auto new_eclass_id = EClassId{new_id};
  auto new_enode_id = ENodeId{new_id};

  auto enode_ref = intern_enode(std::move(canonical_node));
  hashcons_[enode_ref] = ENodeInfo{.enode_id = new_enode_id};
  classes_.emplace(new_eclass_id, new_enode_id, std::move(seed));
  canonical_eclasses_.add(new_eclass_id);
  mark_changed(new_eclass_id);

  return {.eclass_id = new_eclass_id, .enode_id = new_enode_id, .did_insert = true};
}

template <typename Symbol, typename Analysis>
auto EGraph<Symbol, Analysis>::emplace(Symbol symbol, utils::small_vector<EClassId> children, uint64_t disambiguator,
                                       Analysis seed) -> EmplaceResult {
  for (auto &child_id : children) {
    child_id = canonical_eclass(union_find_, child_id);
  }
  auto canonical_node = ENode{std::move(symbol), std::move(children), disambiguator};

  auto it = hashcons_.find(ENodeRef{canonical_node});
  if (it != hashcons_.end()) {
    auto const existing_eclass = it->second.eclass(union_find_);
    // Same seed-purity check as the leaf overload above.
    seed.merge(eclass(existing_eclass).analysis());
    return {.eclass_id = existing_eclass, .enode_id = it->second.enode_id, .did_insert = false};
  }

  auto new_id = union_find_.MakeSet();
  auto new_eclass_id = EClassId{new_id};
  auto new_enode_id = ENodeId{new_id};

  auto enode_ref = intern_enode(std::move(canonical_node));
  hashcons_[enode_ref] = ENodeInfo{.enode_id = new_enode_id};
  classes_.emplace(new_eclass_id, new_enode_id, std::move(seed));

  // Update parent lists for children - ESSENTIAL for congruence closure
  for (EClassId child_id : enode_ref.value().children()) {
    assert(canonical_eclass(union_find_, child_id) == child_id);
    auto *child = classes_.find(child_id);
    assert(child != nullptr);
    child->add_parent(new_enode_id);
  }

  canonical_eclasses_.add(new_eclass_id);
  mark_changed(new_eclass_id);

  return {.eclass_id = new_eclass_id, .enode_id = new_enode_id, .did_insert = true};
}

template <typename Symbol, typename Analysis>
auto EGraph<Symbol, Analysis>::intern_enode(ENode<Symbol> enode) -> ENodeRef<Symbol> {
  dead_enodes_.push_back(0);
  return ENodeRef{enode_storage_.emplace_back(std::move(enode))};
}

template <typename Symbol, typename Analysis>
auto EGraph<Symbol, Analysis>::merge(EClassId a, EClassId b) -> MergeResult {
  auto canonical_a = union_find_.Find(a.value_of());
  auto canonical_b = union_find_.Find(b.value_of());

  if (canonical_a == canonical_b) {
    return {.eclass_id = EClassId{canonical_a}, .did_merge = false};
  }

  auto merged_result = union_find_.UnionSets(canonical_a, canonical_b);
  auto merged_id = EClassId{merged_result};
  auto other_id = EClassId{(merged_result == canonical_a) ? canonical_b : canonical_a};

  // defer hashcons and congruence processing
  rebuild_worklist_.insert(merged_id);
  // Record the change for the per-pass touched-set. Cascade merges during
  // rebuild re-enter here, so this captures the full cascade.
  mark_changed(merged_id);

  merge_eclasses(*classes_.find(merged_id), other_id);

  return {.eclass_id = merged_id, .did_merge = true};
}

template <typename Symbol, typename Analysis>
auto EGraph<Symbol, Analysis>::has_class(EClassId id) const -> bool {
  // Check if the ID is valid in union-find first
  // NOTE: This code AFAICT should not be used in a production usecase, only exists for tests and fuzzing
  //       The bounds checking inefficency is acceptable there.
  if (id.value_of() >= union_find_.Size()) {
    return false;
  }

  return classes_.contains(id);
}

template <typename Symbol, typename Analysis>
void EGraph<Symbol, Analysis>::clear() {
  union_find_.Clear();
  rebuild_worklist_.clear();
  touched_.clear();
  retired_.clear();
  analysis_dirty_.clear();
  classes_.clear();
  hashcons_.clear();
  enode_storage_.clear();
  canonical_eclasses_.clear();
  num_dead_nodes_ = 0;
  dead_enodes_.clear();
  parents_to_compact_.clear();
}

// ========================================================================
// Rebuilding Algorithm Implementation
// ========================================================================

template <typename Symbol, typename Analysis>
void EGraph<Symbol, Analysis>::rebuild(ProcessingContext<Symbol> &ctx) {
  if (rebuild_worklist_.empty()) [[unlikely]]
    return;

  auto &canonicalized_chunk = ctx.rebuild_canonicalized_chunk_container();

  auto const chunk_processor = [&] {
    for (EClassId eclass_id : canonicalized_chunk) {
      auto *found = classes_.find(eclass_id);
      if (found == nullptr) [[unlikely]] {
        // This is possible if during process_parents we have merged
        // eclass_id with another eclass. In that case the merged eclass will exist
        // in the rebuild_worklist_ for the next iteration of todos
        continue;
      }
      auto const &eclass = *found;
      auto canonical_after_repair = repair_hashcons_eclass(eclass, eclass_id, ctx);

      // Re-lookup the class since it might have been merged during repair
      if (canonical_after_repair != eclass_id) {
        found = classes_.find(canonical_after_repair);
        assert(found != nullptr);
      }
      process_parents(*found, ctx);
    }
  };

  while (!rebuild_worklist_.empty()) {
    auto todo = std::exchange(rebuild_worklist_, {});
    for (EClassId eclass_id : todo) {
      // canonical + deduplication
      auto canonical = canonical_eclass(union_find_, eclass_id);
      auto [_, inserted] = canonicalized_chunk.insert(canonical);

      if (inserted && canonicalized_chunk.size() == REBUILD_BATCH_SIZE) [[unlikely]] {
        chunk_processor();
        canonicalized_chunk.clear();
      }
    }
    // ensure we process remaining incomplete chunk
    chunk_processor();
  }
  compact_disturbed_parents();
}

template <typename Symbol, typename Analysis>
void EGraph<Symbol, Analysis>::compact_disturbed_parents() {
  // Deduped by marking each class once, where sorting the list cost more than
  // the compaction it guards: a cascade queues a child per duplicate it kills.
  auto kept = std::size_t{0};
  for (auto const queued : parents_to_compact_) {
    auto const id = canonical_eclass(union_find_, queued);
    auto &mark = dead_enodes_[id.value_of()];
    if ((mark & detail::ParentList::kQueued) != 0) continue;
    mark |= detail::ParentList::kQueued;
    parents_to_compact_[kept++] = id;
  }
  parents_to_compact_.resize(kept);
  for (auto const id : parents_to_compact_) {
    dead_enodes_[id.value_of()] &= ~detail::ParentList::kQueued;
    if (auto *eclass = classes_.find(id); eclass != nullptr) compact_parents(eclass->parents_for_rebuild());
  }
  parents_to_compact_.clear();
}

template <typename Symbol, typename Analysis>
auto EGraph<Symbol, Analysis>::repair_hashcons_eclass(EClass<Analysis> const &eclass, EClassId eclass_id,
                                                      BaseProcessingContext &ctx) -> EClassId {
  auto &canonical_ids = ctx.canonical_eclass_ids;
  canonical_ids.clear();

  auto &pending_removals = ctx.pending_duplicate_removals;
  pending_removals.clear();

  for (auto const &enode_id : eclass.nodes()) {
    auto result = repair_hashcons_enode(enode_id, eclass_id);
    if (result.duplicate_enode) {
      pending_removals.push_back(*result.duplicate_enode);
    }
    if (result.merge_target) {
      canonical_ids.push_back(result.merge_target->value_of());
    }
  }

  for (auto dup_enode_id : pending_removals) {
    remove_duplicate_enode(get_enode(dup_enode_id), dup_enode_id, eclass_id);
  }

  if (canonical_ids.empty()) {
    return eclass_id;
  }

  // Add eclass_id, deduplicate, and merge
  canonical_ids.push_back(eclass_id.value_of());
  std::ranges::sort(canonical_ids);
  auto [first, last] = std::ranges::unique(canonical_ids);
  canonical_ids.erase(first, last);

  return merge_all(canonical_ids, ctx.union_find_context);
}

template <typename Symbol, typename Analysis>
auto EGraph<Symbol, Analysis>::repair_hashcons_enode(ENodeId enode_id, EClassId eclass_id) -> RepairResult {
  auto &enode = get_enode(enode_id);
  assert(canonical_eclass(union_find_, eclass_id) == eclass_id);

  // An e-node whose children are all canonical keeps its hashcons entry as it
  // is: the entry names the e-node, not its e-class, so a merge of the e-node's
  // own e-class changes nothing there. That is every e-node of a merged class
  // whose children did not move, so this check is most of what repair costs.
  auto const moved = std::ranges::any_of(
      enode.children(), [this](EClassId child) { return canonical_eclass(union_find_, child) != child; });
  if (!moved) return {};

  // The entry is keyed by the e-node itself, so it leaves before the children
  // change under it.
  auto const old_it = hashcons_.find(ENodeRef{enode});
  assert(old_it != hashcons_.end() && "canonical e-node must exist in hashcons");
  hashcons_.erase(old_it);
  enode.canonicalize_in_place(union_find_);

  // Enter the canonical form, or find the e-node that already holds it, in one
  // probe.
  auto const [existing_it, inserted] = hashcons_.try_emplace(ENodeRef{enode}, ENodeInfo{.enode_id = enode_id});
  if (!inserted) {
    // Duplicate: the e-node canonicalises to a form another e-node already
    // holds, so the two e-classes merge and this e-node is dropped.
    auto const existing_eclass = existing_it->second.eclass(union_find_);
    auto merge_target = (existing_eclass != eclass_id) ? std::optional{existing_eclass} : std::nullopt;
    return {.merge_target = merge_target, .duplicate_enode = enode_id};
  }
  return {};
}

template <typename Symbol, typename Analysis>
void EGraph<Symbol, Analysis>::process_parents(EClass<Analysis> &eclass, ProcessingContext<Symbol> &ctx) {
  // Repairing a dead e-node would re-point its hashcons entry, which belongs
  // to the e-node it duplicates.
  compact_parents(eclass.parents_for_rebuild());

  // The hashcons groups congruent parents by itself: the first of a group
  // re-enters it in canonical form, and each later one finds that entry, merges
  // its class into the entry's and is dropped as a duplicate. Copied first,
  // since a merge below can grow or move this class's own list.
  auto &parents = ctx.parents_snapshot;
  parents.assign(eclass.parents().begin(), eclass.parents().end());
  for (auto const parent_enode_id : parents) {
    auto const current_eclass = canonical_eclass(union_find_, parent_enode_id);
    auto const result = repair_hashcons_enode(parent_enode_id, current_eclass);
    if (result.duplicate_enode) {
      remove_duplicate_enode(get_enode(*result.duplicate_enode), *result.duplicate_enode, current_eclass);
    }
    if (result.merge_target) {
      merge(current_eclass, *result.merge_target);
    }
  }
}

template <typename Symbol, typename Analysis>
void EGraph<Symbol, Analysis>::merge_eclasses(EClass<Analysis> &destination, EClassId other_id) {
  assert(canonical_eclass(union_find_, other_id) != other_id &&
         "other_id must be non-canonical (already unioned away)");
  auto *other = classes_.find(other_id);
  assert(other != nullptr);
  destination.merge_with(std::move(*other));
  classes_.erase(other_id);
  canonical_eclasses_.remove(other_id);
  mark_retired(other_id);
}

template <typename Symbol, typename Analysis>
auto EGraph<Symbol, Analysis>::merge_all(std::span<const uint32_t> canonical_ids, UnionFindContext &uf_ctx)
    -> EClassId {
  assert(!canonical_ids.empty());

  if (canonical_ids.size() == 1) {
    return EClassId{canonical_ids[0]};
  }

  auto merged_root = EClassId{union_find_.UnionSets(canonical_ids, uf_ctx)};
  rebuild_worklist_.insert(merged_root);
  mark_changed(merged_root);

  auto *merged = classes_.find(merged_root);
  assert(merged != nullptr);
  auto &merged_eclass = *merged;
  for (auto id : canonical_ids) {
    if (EClassId{id} != merged_root) {
      merge_eclasses(merged_eclass, EClassId{id});
    }
  }

  return merged_root;
}

template <typename Symbol, typename Analysis>
void EGraph<Symbol, Analysis>::remove_duplicate_enode(ENode<Symbol> const &enode, ENodeId enode_id,
                                                      EClassId eclass_id) {
  // This e-node is a duplicate (same canonical form as another e-node in hashcons).
  // Remove it from the e-class and from children's parent sets.
  // Note: enode has already been canonicalized via canonicalize_in_place(), so children are canonical.

  // Children drop it from their parent lists when rebuild compacts them.
  dead_enodes_[enode_id.value_of()] |= detail::ParentList::kDead;
  for (auto child_id : enode.children()) {
    assert(child_id == canonical_eclass(union_find_, child_id) && "enode children must be canonical");
    parents_to_compact_.push_back(child_id);
  }

  // Remove from the e-class's nodes list
  auto *eclass = classes_.find(eclass_id);
  assert(eclass != nullptr);
  eclass->remove_node(enode_id);

  ++num_dead_nodes_;
}

// ========================================================================================
// Test Validation helpers
// ========================================================================================

template <typename Symbol, typename Analysis>
bool EGraph<Symbol, Analysis>::ValidateCongruenceClosure() {
  std::unordered_map<ENode<Symbol>, EClassId> canonical_forms;

  for (auto const &[class_id, eclass] : canonical_classes()) {
    for (auto enode_id : eclass.nodes()) {
      auto canonical_enode = get_enode(enode_id).canonicalize(union_find_);
      auto [it, inserted] = canonical_forms.try_emplace(canonical_enode, class_id);
      if (!inserted && it->second != class_id) {
        return false;  // Same canonical form in different e-classes
      }
    }
  }
  return true;
}

}  // namespace memgraph::planner::core
