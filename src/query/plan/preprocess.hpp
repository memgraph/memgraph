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

/// @file
#pragma once

#include <optional>
#include <set>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

// TODO: remove once ast is split over multiple files
#include "frontend/ast/query/pattern_comprehension.hpp"
#include "query/frontend/ast/ast.hpp"

#include "query/frontend/ast/ast_visitor.hpp"
#include "query/frontend/ast/query/identifier.hpp"
#include "query/frontend/semantic/symbol_table.hpp"
#include "query/plan/point_distance_condition.hpp"
#include "utils/on_scope_exit.hpp"
#include "utils/transparent_compare.hpp"

namespace memgraph::query::plan {

/// Collects symbols from identifiers found in visited AST nodes.
class UsedSymbolsCollector : public HierarchicalTreeVisitor {
 public:
  explicit UsedSymbolsCollector(const SymbolTable &symbol_table) : symbol_table_(symbol_table) {}

  using HierarchicalTreeVisitor::PostVisit;
  using HierarchicalTreeVisitor::PreVisit;
  using HierarchicalTreeVisitor::Visit;

  bool PostVisit(All &all) override {
    // Remove the symbol which is bound by all, because we are only interested
    // in free (unbound) symbols.
    symbols_.erase(symbol_table_.at(*all.identifier_));
    return true;
  }

  bool PostVisit(Single &single) override {
    // Remove the symbol which is bound by single, because we are only
    // interested in free (unbound) symbols.
    symbols_.erase(symbol_table_.at(*single.identifier_));
    return true;
  }

  bool PostVisit(Any &any) override {
    // Remove the symbol which is bound by any, because we are only interested
    // in free (unbound) symbols.
    symbols_.erase(symbol_table_.at(*any.identifier_));
    return true;
  }

  bool PostVisit(None &none) override {
    // Remove the symbol which is bound by none, because we are only interested
    // in free (unbound) symbols.
    symbols_.erase(symbol_table_.at(*none.identifier_));
    return true;
  }

  bool PostVisit(Reduce &reduce) override {
    // Remove the symbols bound by reduce, because we are only interested
    // in free (unbound) symbols.
    symbols_.erase(symbol_table_.at(*reduce.accumulator_));
    symbols_.erase(symbol_table_.at(*reduce.identifier_));
    return true;
  }

  bool PostVisit(Extract &extract) override {
    // Remove the symbol bound by extract, because we are only interested
    // in free (unbound) symbols.
    symbols_.erase(symbol_table_.at(*extract.identifier_));
    return true;
  }

  bool PostVisit(ListComprehension &list_comprehension) override {
    // Remove the symbol which is bound by list comprehension, because we are only interested
    // in free (unbound) symbols.
    symbols_.erase(symbol_table_.at(*list_comprehension.identifier_));
    return true;
  }

  bool Visit(Identifier &ident) override {
    if (subquery_externals_only_) return true;
    const bool is_ordinary_flow = in_pattern_comprehension_depth == 0;
    if (is_ordinary_flow) {
      symbols_.insert(symbol_table_.at(ident));
    } else if (ident.user_declared_) {
      symbols_.insert(symbol_table_.at(ident));
    }
    return true;
  }

  bool PreVisit(SubqueryExpression &subquery) override {
    // Take the set @c SymbolGenerator computed; the body is not walked.
    for (const auto &symbol : subquery.external_symbols_) {
      // Skip one an enclosing comprehension binds.
      if (!comprehension_bound_.contains(symbol)) {
        symbols_.insert(symbol);
      }
    }
    return false;
  }

  bool PreVisit(PatternComprehension &pc) override {
    ++in_pattern_comprehension_depth;
    pc.pattern_->Accept(*this);

    // A subquery in the filter or the result may read an outer name.
    auto const outer_bound = comprehension_bound_;
    auto const restore_bound = utils::OnScopeExit{[this, &outer_bound] { comprehension_bound_ = outer_bound; }};
    if (pc.variable_) {
      comprehension_bound_.insert(symbol_table_.at(*pc.variable_));
    }
    for (auto *atom : pc.pattern_->atoms_) {
      comprehension_bound_.insert(symbol_table_.at(*atom->identifier_));
    }

    // Only subqueries contribute, so the comprehension's own variables stay out. Suppress rather than erase on
    // exit: `comprehension_bound_` also holds an outer anchor, which the pattern walk above already collected.
    auto const outer_only = subquery_externals_only_;
    auto const restore_only = utils::OnScopeExit{[this, outer_only] { subquery_externals_only_ = outer_only; }};
    subquery_externals_only_ = true;
    if (pc.filter_) {
      pc.filter_->expression_->Accept(*this);
    }
    if (pc.resultExpr_) {
      pc.resultExpr_->Accept(*this);
    }
    return false;
  }

  bool PostVisit(PatternComprehension & /*pc*/) override {
    --in_pattern_comprehension_depth;
    return true;
  }

  bool Visit(PrimitiveLiteral &) override { return true; }

  bool Visit(ParameterLookup &) override { return true; }

  bool Visit(EnumValueAccess &) override { return true; }

  std::unordered_set<Symbol> symbols_;
  const SymbolTable &symbol_table_;

 private:
  // A depth, not a flag: comprehensions nest in property maps and variable-length bounds.
  int in_pattern_comprehension_depth{0};
  // Variables bound by the enclosing comprehensions. Nested comprehensions add to this and restore on exit.
  std::unordered_set<Symbol> comprehension_bound_;
  // When set, subqueries contribute but identifiers do not.
  bool subquery_externals_only_{false};
};

// NOLINTNEXTLINE(cppcoreguidelines-macro-usage)
#define PREPROCESS_DEFINE_ID_TYPE(name)                                                                       \
  class name final {                                                                                          \
   private:                                                                                                   \
    explicit name(uint64_t id) : id_(id) {}                                                                   \
                                                                                                              \
   public:                                                                                                    \
    /* Default constructor to allow serialization or preallocation. */                                        \
    name() = default;                                                                                         \
                                                                                                              \
    static name FromUint(uint64_t id) { return name(id); }                                                    \
    static name FromInt(int64_t id) { return name(std::bit_cast<uint64_t>(id)); }                             \
    uint64_t AsUint() const { return id_; }                                                                   \
    int64_t AsInt() const { return std::bit_cast<int64_t>(id_); }                                             \
                                                                                                              \
   private:                                                                                                   \
    uint64_t id_;                                                                                             \
  };                                                                                                          \
  static_assert(std::is_trivially_copyable_v<name>, "query::plan::" #name " must be trivially copyable!");    \
  inline bool operator==(const name &first, const name &second) { return first.AsUint() == second.AsUint(); } \
  inline bool operator!=(const name &first, const name &second) { return first.AsUint() != second.AsUint(); } \
  inline bool operator<(const name &first, const name &second) { return first.AsUint() < second.AsUint(); }   \
  inline bool operator>(const name &first, const name &second) { return first.AsUint() > second.AsUint(); }   \
  inline bool operator<=(const name &first, const name &second) { return first.AsUint() <= second.AsUint(); } \
  inline bool operator>=(const name &first, const name &second) { return first.AsUint() >= second.AsUint(); }

PREPROCESS_DEFINE_ID_TYPE(ExpansionGroupId);

#undef STORAGE_DEFINE_ID_TYPE

/// Normalized representation of a pattern that needs to be matched.
struct Expansion {
  /// The first node in the expansion, it can be a single node.
  NodeAtom *node1 = nullptr;
  /// Optional edge which connects the 2 nodes.
  EdgeAtom *edge = nullptr;
  /// Direction of the edge, it may be flipped compared to original
  /// @c EdgeAtom during plan generation.
  EdgeAtom::Direction direction = EdgeAtom::Direction::BOTH;
  /// True if the direction and nodes were flipped.
  bool is_flipped = false;
  /// Set of symbols found inside the range expressions of a variable path edge.
  std::unordered_set<Symbol> symbols_in_range{};
  /// Optional node at the other end of an edge. If the expansion
  /// contains an edge, then this node is required.
  NodeAtom *node2 = nullptr;
  // ExpansionGroupId represents a distinct part of the matching which is not tied to any other symbols.
  ExpansionGroupId expansion_group_id = ExpansionGroupId();
  bool expand_from_edge{false};
};

/// @brief Determine if the given expression is splitted on AND or OR operators.
enum class SplitExpressionMode { AND, OR };

struct PatternComprehensionMatching;
struct SubqueryMatching;
using PatternComprehensionMatchings = std::vector<PatternComprehensionMatching>;

/// Which body form was written: a bare pattern, or a full subquery. Independent of the fold.
enum class SubqueryKind : uint8_t { kPattern, kSubquery };

/// Collects pattern comprehensions and EXISTS patterns from any AST node.
/// Uses HierarchicalTreeVisitor for automatic traversal of all expressions in all clause types.
class SubqueryMatchingCollector : public HierarchicalTreeVisitor {
 public:
  explicit SubqueryMatchingCollector(SymbolTable &symbol_table, AstStorage &storage);
  SubqueryMatchingCollector(const SubqueryMatchingCollector &) = delete;
  SubqueryMatchingCollector &operator=(const SubqueryMatchingCollector &) = delete;
  SubqueryMatchingCollector(SubqueryMatchingCollector &&) = delete;
  SubqueryMatchingCollector &operator=(SubqueryMatchingCollector &&) = delete;
  ~SubqueryMatchingCollector() override;

  using HierarchicalTreeVisitor::PostVisit;
  using HierarchicalTreeVisitor::PreVisit;
  using HierarchicalTreeVisitor::Visit;

  // Core: collect PatternComprehension when found
  // Uses PreVisit to handle manually and prevent automatic traversal into pattern/filter
  bool PreVisit(PatternComprehension &op) override;

  // SubqueryExpression pattern filters
  // Uses PreVisit to handle manually and prevent automatic traversal into pattern/subquery
  bool PreVisit(SubqueryExpression &op) override;

  // Leaf nodes - stop traversal (no children to visit)
  bool Visit(Identifier &) override { return true; }

  bool Visit(PrimitiveLiteral &) override { return true; }

  bool Visit(ParameterLookup &) override { return true; }

  bool Visit(EnumValueAccess &) override { return true; }

  std::vector<SubqueryMatching> getSubqueryMatchings();
  PatternComprehensionMatchings getPatternComprehensionMatchings();

 private:
  SymbolTable &symbol_table_;
  AstStorage &storage_;
  std::vector<SubqueryMatching> subquery_matchings_;
  PatternComprehensionMatchings pattern_comprehension_matchings_;
};

/// Stores the symbols and expression used to filter a property.
class PropertyFilter {
 public:
  using Bound = utils::Bound<Expression *>;

  /// Depending on type, this PropertyFilter may be a value equality, regex
  /// matched value or a range with lower and (or) upper bounds, IN list filter.
  enum class Type : uint8_t {
    EQUAL = 0,
    REGEX_MATCH = 1,
    RANGE = 2,
    IN = 3,
    IS_NOT_NULL = 4,
    STARTS_WITH = 5,
    CONTAINS = 6,
    ENDS_WITH = 7
  };

  /// True when an edge index scan admits rows the filter rejects, so the original expression must
  /// be retained as a post-filter. An edge scan bounds a prefix match above as well as below, and
  /// those two bounds span exactly the strings carrying the prefix, so STARTS_WITH has nothing
  /// left to check. The rest have no bound narrower than the whole string type.
  static constexpr bool RequiresPostFilterOnEdgeScan(Type t) {
    return t == Type::REGEX_MATCH || t == Type::CONTAINS || t == Type::ENDS_WITH;
  }

  /// True when a node index scan admits rows the filter rejects, so the original expression must be
  /// retained as a post-filter. A node scan bounds a prefix match above as well as below, and those
  /// two bounds span exactly the strings carrying the prefix, so STARTS_WITH has nothing left to
  /// check. The rest have no bound narrower than the whole string type.
  static constexpr bool RequiresPostFilterOnNodeScan(Type t) {
    return t == Type::REGEX_MATCH || t == Type::CONTAINS || t == Type::ENDS_WITH;
  }

  /// The predicates that read a search term to narrow a scan over the property's string values,
  /// as the seek key or as the predicate that skips whole groups of equal values.
  /// IsCorrelatedStringPredicate says which of them the planner declines to key a seek on.
  static constexpr bool IsStringPredicate(Type t) {
    return t == Type::STARTS_WITH || t == Type::CONTAINS || t == Type::ENDS_WITH || t == Type::REGEX_MATCH;
  }

  /// Construct with Expression being the equality or regex match check.
  PropertyFilter(const SymbolTable &, const Symbol &, PropertyIx, Expression *, Type);
  /// Construct the range based filter.
  PropertyFilter(const SymbolTable &, const Symbol &, PropertyIx, const std::optional<Bound> &,
                 const std::optional<Bound> &);
  /// Construct with Expression being the equality or regex match check used for multiple properties.
  PropertyFilter(const SymbolTable &, const Symbol &, PropertyIxPath, Expression *, Type);
  /// Construct the range based filter used for multiple properties.
  PropertyFilter(const SymbolTable &, const Symbol &, PropertyIxPath, const std::optional<Bound> &,
                 const std::optional<Bound> &);
  /// Construct a filter without an expression that produces a value.
  /// Used for the "PROP IS NOT NULL" filter, and can be used for any
  /// property filter that doesn't need to use an expression to produce
  /// values that should be filtered further.
  PropertyFilter(Symbol, PropertyIx, Type);
  PropertyFilter(Symbol, PropertyIxPath, Type);

  /// Symbol whose property is looked up.
  Symbol symbol_;
  PropertyIxPath property_ids_;
  Type type_;
  /// True if the same symbol is used in expressions for value or bounds.
  bool is_symbol_in_value_ = false;
  /// Expression which when evaluated produces the value a property must
  /// equal or regex match depending on type_.
  Expression *value_ = nullptr;
  /// Expressions which produce lower and upper bounds for a property.
  std::optional<Bound> lower_bound_{};
  std::optional<Bound> upper_bound_{};
};

/// Stores the symbols and expression used to filter a point.distance/withinbbox.
struct PointFilter {
  enum class Function : uint8_t { DISTANCE, WITHINBBOX };

  PointFilter(Symbol symbol, PropertyIx property, Expression *cmp_value, PointDistanceCondition boundary_condition,
              Expression *boundary_value)
      : symbol_(std::move(symbol)),
        property_(std::move(property)),
        function_(Function::DISTANCE),
        distance_{
            .cmp_value_ = cmp_value, .boundary_value_ = boundary_value, .boundary_condition_ = boundary_condition} {}

  PointFilter(Symbol symbol, PropertyIx property, Expression *bottom_left, Expression *top_right,
              WithinBBoxCondition condition)
      : symbol_(std::move(symbol)),
        property_(std::move(property)),
        function_(Function::WITHINBBOX),
        withinbbox_{.bottom_left_ = bottom_left, .top_right_ = top_right, .condition_ = condition} {}

  PointFilter(Symbol symbol, PropertyIx property, Expression *bottom_left, Expression *top_right,
              Expression *boundary_value)
      : symbol_(std::move(symbol)),
        property_(std::move(property)),
        function_(Function::WITHINBBOX),
        withinbbox_{
            .bottom_left_ = bottom_left, .top_right_ = top_right, .boundary_value_ = boundary_value, .condition_ = {}} {
  }

  /// Symbol whose property is looked up.
  Symbol symbol_;
  PropertyIx property_;
  Function function_;

  union {
    struct {
      Expression *cmp_value_ = nullptr;
      Expression *boundary_value_ = nullptr;
      PointDistanceCondition boundary_condition_;
    } distance_;

    struct {
      Expression *bottom_left_ = nullptr;
      Expression *top_right_ = nullptr;
      Expression *boundary_value_ = nullptr;
      std::optional<WithinBBoxCondition> condition_;
    } withinbbox_;
  };
};

/// Filtering by ID, for example `MATCH (n) WHERE id(n) = 42 ...`
class IdFilter {
 public:
  /// EQUAL is `id(n) = <expr>`; IN is `id(n) IN <list expr>`. The IN form is
  /// lowered to an Unwind + per-element id scan during the index rewrite.
  enum class Type : uint8_t { EQUAL, IN };

  /// Construct with Expression being the required value for ID.
  IdFilter(const SymbolTable &, const Symbol &, Expression *, bool expects_string_id = false, Type type = Type::EQUAL);

  /// Symbol whose id is looked up.
  Symbol symbol_;
  /// Expression which when evaluted produces the value an ID must satisfy.
  /// For Type::IN this is the list whose elements the id must be one of.
  Expression *value_;
  /// True if the same symbol is used in expressions for value.
  bool is_symbol_in_value_{false};
  /// True if the filter comes from elementId(), which compares against a string id.
  bool expects_string_id_{false};
  Type type_{Type::EQUAL};
};

/// Stores additional information for a filter expression.
struct FilterInfo {
  /// A FilterInfo can be a generic filter expression or a specific filtering
  /// applied for labels or a property. Non generic types contain extra
  /// information which can be used to produce indexed scans of graph
  /// elements.
  /// @c Node tests only that a symbol holds a node. Kept apart from @c Label because no index can answer it,
  /// and because it must not collect the labels another test states about the same symbol.
  enum class Type { Generic, Label, Property, Id, Pattern, Point, EdgeType, Node };

  // FilterInfo is tricky because SubqueryMatching is not yet defined:
  //   * if no declared constructor -> FilterInfo is std::__is_complete_or_unbounded
  //   * if any user-declared constructor -> non-aggregate type -> no designated initializers are possible
  //   * IMPORTANT: Matchings will always be initialized to an empty container.
  explicit FilterInfo(Type type = Type::Generic, Expression *expression = nullptr,
                      std::unordered_set<Symbol> used_symbols = {}, std::optional<PropertyFilter> property_filter = {},
                      std::optional<IdFilter> id_filter = {});
  // All other constructors are also defined in the cpp file because this struct is incomplete here.
  FilterInfo(const FilterInfo &);
  FilterInfo &operator=(const FilterInfo &);
  FilterInfo(FilterInfo &&) noexcept;
  FilterInfo &operator=(FilterInfo &&) noexcept;
  ~FilterInfo();

  Type type{Type::Generic};
  /// The original filter expression which must be satisfied.
  Expression *expression{nullptr};
  /// Set of used symbols by the filter @c expression.
  std::unordered_set<Symbol> used_symbols{};
  /// Labels for Type::Label filtering.
  std::vector<LabelIx> labels{};
  /// Labels for Type::Label OR filtering.
  std::vector<std::vector<LabelIx>> or_labels{};
  /// Property information for Type::Property filtering.
  std::optional<PropertyFilter> property_filter{};
  /// Edgetypes for Type::EdgeType filtering.
  std::vector<EdgeTypeIx> edgetypes{};
  /// Information for Type::Id filtering.
  std::optional<IdFilter> id_filter{};
  /// The EXISTS this filter evaluates, in either spelling.
  /// NOTE: The vector is not defined here because SubqueryMatching is forward declared above.
  std::vector<SubqueryMatching> subquery_matchings;
  PatternComprehensionMatchings pattern_comprehension_matchings;
  /// Information for Type::Point filtering.
  std::optional<PointFilter> point_filter{};
};

/// Whether this filter searches for a term read from somewhere other than the entity being scanned.
/// Such a term describes a single row of the branch that produces it, while the scan it would key
/// makes a pass per row of that branch, so the planner leaves it as a filter over a scan: keying a
/// seek on it either absorbs that branch into the scan which then reads what it produces, or is
/// refused outright inside an OPTIONAL branch.
inline bool IsCorrelatedStringPredicate(Symbol const &scanned_symbol, FilterInfo const &filter) {
  if (!filter.property_filter || !PropertyFilter::IsStringPredicate(filter.property_filter->type_)) return false;
  return std::ranges::any_of(filter.used_symbols, [&scanned_symbol](Symbol const &s) { return s != scanned_symbol; });
}

/// Stores information on filters used inside the @c Matching of a @c QueryPart.
///
/// Info is stored as a list of FilterInfo objects corresponding to all filter
/// expressions that should be generated.
class Filters final {
 public:
  using iterator = std::vector<FilterInfo>::iterator;
  using const_iterator = std::vector<FilterInfo>::const_iterator;

  auto begin() -> iterator { return all_filters_.begin(); }

  auto begin() const -> const_iterator { return all_filters_.begin(); }

  auto end() -> iterator { return all_filters_.end(); }

  auto end() const -> const_iterator { return all_filters_.end(); }

  auto empty() const -> bool { return all_filters_.empty(); }

  auto erase(iterator pos) -> iterator;
  auto erase(const_iterator pos) -> iterator;
  auto erase(iterator first, iterator last) -> iterator;
  auto erase(const_iterator first, const_iterator last) -> iterator;

  void SetFilters(std::vector<FilterInfo> &&all_filters) { all_filters_ = std::move(all_filters); }

  auto FilteredLabels(const Symbol &symbol) const -> std::unordered_set<LabelIx>;
  auto FilteredOrLabels(const Symbol &symbol) const -> std::vector<std::vector<LabelIx>>;
  auto FilteredProperties(const Symbol &symbol) const -> std::set<PropertyIxPath>;

  /// Remove a filter; may invalidate iterators.
  /// Removal is done by comparing only the expression, so that multiple
  /// FilterInfo objects using the same original expression are removed.
  void EraseFilter(const FilterInfo &);

  /// Remove a label filter for symbol; may invalidate iterators.
  /// If removed_filters is not nullptr, fills the vector with original
  /// `Expression *` which are now completely removed.
  void EraseLabelFilter(const Symbol &symbol, const LabelIx &label,
                        std::vector<Expression *> *removed_filters = nullptr);

  /// Remove a label filter for OR expression for symbol; may invalidate iterators.
  /// If removed_filters is not nullptr, fills the vector with original
  /// `Expression *` which are now completely removed.
  void EraseOrLabelFilter(const Symbol &symbol, const std::vector<LabelIx> &labels,
                          std::vector<Expression *> *removed_filters = nullptr);

  /// Returns a vector of FilterInfo for properties.
  auto PropertyFilters(const Symbol &symbol) const -> std::vector<FilterInfo>;

  auto PointFilters(const Symbol &symbol) const -> std::vector<FilterInfo>;

  /// Return a vector of FilterInfo for ID equality filtering.
  auto IdFilters(const Symbol &symbol) const -> std::vector<FilterInfo>;

  /// Collects filtering information from a pattern.
  ///
  /// Goes through all the atoms in a pattern and generates filter expressions
  /// for found labels, properties and edge types. The generated expressions are
  /// stored.
  void CollectPatternFilters(Pattern &, SymbolTable &, AstStorage &);

  /// Collects filtering information from a where expression.
  ///
  /// Takes the where expression and stores it, then analyzes the expression for
  /// additional information. The additional information is used to populate
  /// label filters and property filters, so that indexed scanning can use it.
  void CollectWhereFilter(Where &, const SymbolTable &, AstStorage &);

  /// Collects one expression into a collection of its own.
  ///
  /// Every label test of one expression applies to the same rows, so tests of one symbol are collected as one,
  /// and that one is what the plan evaluates.
  static auto FromExpression(Expression *, const SymbolTable &, AstStorage &) -> Filters;

  /// Adds what one plan operator's expression requires, to a collection that may already hold the filters of
  /// other operators.
  ///
  /// A label test is kept as a filter of its own. The test already collected can belong to an operator over
  /// other rows, such as a pattern filter under a negation, and merging the two would change what each of them
  /// demands of the rows it passes on.
  void AddOperatorFilters(Expression *, const SymbolTable &, AstStorage &);

 private:
  /// Whether a label test may be merged into a label test already collected. Sound only for two tests over the
  /// same rows, which is why no caller chooses it: each entry point above knows which of the two it is.
  enum class LabelTestMerging : uint8_t { kAllowed, kForbidden };

  void CollectFilterExpression(Expression *, const SymbolTable &, AstStorage &, LabelTestMerging);
  void AnalyzeAndStoreFilter(Expression *, const SymbolTable &, AstStorage &, LabelTestMerging);

  std::vector<FilterInfo> all_filters_;
};

/// Normalized representation of a single or multiple Match clauses.
///
/// For example, `MATCH (a :Label) -[e1]- (b) -[e2]- (c) MATCH (n) -[e3]- (m)
/// WHERE c.prop < 42` will produce the following.
/// Expansions will store `(a) -[e1]-(b)`, `(b) -[e2]- (c)` and
/// `(n) -[e3]- (m)`.
/// Edge symbols for Cyphermorphism will only contain the set `{e1, e2}` for the
/// first `MATCH` and the set `{e3}` for the second.
/// Filters will contain 2 pairs. One for testing `:Label` on symbol `a` and the
/// other obtained from `WHERE` on symbol `c`.
struct Matching {
  /// All expansions that need to be performed across @c Match clauses.
  std::vector<Expansion> expansions;
  /// Symbols for edges established in match, used to ensure Cyphermorphism.
  ///
  /// There are multiple sets, because each Match clause determines a single
  /// set.
  std::vector<std::unordered_set<Symbol>> edge_symbols;
  /// Information on used filter expressions while matching.
  Filters filters;
  /// Maps atom symbols to expansions which bind them.
  std::unordered_map<Symbol, std::set<size_t>> atom_symbol_to_expansions{};
  /// Tracker of the total number of expansion groups for correct assigning of expansion group IDs
  size_t number_of_expansion_groups{0};
  /// Maps every node symbol to its expansion group ID
  std::unordered_map<Symbol, ExpansionGroupId> node_symbol_to_expansion_group_id{};
  /// Maps named path symbols to a vector of Symbols that define its pattern.
  std::unordered_map<Symbol, std::vector<Symbol>> named_paths{};
  /// All node and edge symbols across all expansions (from all matches).
  std::unordered_set<Symbol> expansion_symbols{};
};

// TODO clumsy to need to declare it before, usually only the struct definition would be in header
struct QueryParts;

/// One EXISTS, normalized. The pattern form fills in @c Matching's expansions and filters; the subquery form leaves
/// those empty and carries a preprocessed body instead.
struct SubqueryMatching : Matching {
  /// Which spelling this was written as.
  SubqueryKind type{SubqueryKind::kPattern};
  /// What the branch's rows are reduced to - the other axis, independent of @c type.
  SubqueryExpression::Fold fold{SubqueryExpression::Fold::kBool};
  /// The frame slot the fold writes, and the expression reads.
  std::optional<Symbol> symbol;
  /// For @c SubqueryKind::kSubquery, the body's own query parts.
  std::shared_ptr<QueryParts> subquery;
};

inline auto Filters::erase(Filters::iterator pos) -> iterator { return all_filters_.erase(pos); }

inline auto Filters::erase(Filters::const_iterator pos) -> iterator { return all_filters_.erase(pos); }

inline auto Filters::erase(Filters::iterator first, Filters::iterator last) -> iterator {
  return all_filters_.erase(first, last);
}

inline auto Filters::erase(Filters::const_iterator first, Filters::const_iterator last) -> iterator {
  return all_filters_.erase(first, last);
}

// Returns label filters. Labels can refer to node and its labels or to an edge with respective edge type
inline auto Filters::FilteredLabels(const Symbol &symbol) const -> std::unordered_set<LabelIx> {
  std::unordered_set<LabelIx> labels;
  for (const auto &filter : all_filters_) {
    if (filter.type == FilterInfo::Type::Label && filter.used_symbols.contains(symbol)) {
      MG_ASSERT(filter.used_symbols.size() == 1U, "Expected a single used symbol for label filter");
      labels.insert(filter.labels.begin(), filter.labels.end());
    }
  }
  return labels;
}

inline auto Filters::FilteredOrLabels(const Symbol &symbol) const -> std::vector<std::vector<LabelIx>> {
  std::vector<std::vector<LabelIx>> or_labels;
  for (const auto &filter : all_filters_) {
    if (filter.type == FilterInfo::Type::Label && filter.used_symbols.contains(symbol)) {
      or_labels.insert(or_labels.end(), filter.or_labels.begin(), filter.or_labels.end());
    }
  }
  return or_labels;
}

inline auto Filters::FilteredProperties(const Symbol &symbol) const -> std::set<PropertyIxPath> {
  std::set<PropertyIxPath> properties;
  for (const auto &filter : all_filters_) {
    if (filter.type == FilterInfo::Type::Property && filter.property_filter->symbol_ == symbol) {
      properties.insert(filter.property_filter->property_ids_);
    }
  }
  return properties;
}

inline auto Filters::PropertyFilters(const Symbol &symbol) const -> std::vector<FilterInfo> {
  std::vector<FilterInfo> filters;
  for (const auto &filter : all_filters_) {
    if (filter.type == FilterInfo::Type::Property && filter.property_filter->symbol_ == symbol) {
      filters.push_back(filter);
    }
  }
  return filters;
}

inline auto Filters::PointFilters(const Symbol &symbol) const -> std::vector<FilterInfo> {
  std::vector<FilterInfo> filters;
  for (const auto &filter : all_filters_) {
    if (filter.type == FilterInfo::Type::Point && filter.point_filter->symbol_ == symbol) {
      filters.push_back(filter);
    }
  }
  return filters;
}

inline auto Filters::IdFilters(const Symbol &symbol) const -> std::vector<FilterInfo> {
  std::vector<FilterInfo> filters;
  for (const auto &filter : all_filters_) {
    if (filter.type == FilterInfo::Type::Id && filter.id_filter->symbol_ == symbol) {
      filters.push_back(filter);
    }
  }
  return filters;
}

struct PatternComprehensionMatching : Matching {
  /// Pattern comprehension result named expression
  NamedExpression *result_expr = nullptr;
  Symbol result_symbol;
  /// The clause whose own expressions evaluate this comprehension; a drain at any earlier clause would put the
  /// RollUpApply below the operators that clause plans.
  Clause *origin_clause = nullptr;
  /// Nested pattern comprehensions found in the result expression
  PatternComprehensionMatchings nested_pattern_comprehensions;
  /// External symbols that this pattern comprehension depends on.
  /// These must be bound before the comprehension can be planned.
  /// (Symbols with user_declared=true from expansion_symbols and filters)
  std::unordered_set<Symbol> external_symbols;
};

/// @brief Represents a read (+ write) part of a query. Each clause goes to one list, in written order: `MATCH` to
/// `matching`, `OPTIONAL MATCH` to `optional_matching`, and any other clause to `remaining_clauses`.
///
/// `CollectSingleQueryParts` reads the clauses in order. On a `MATCH` or `OPTIONAL MATCH` it starts a new part if
/// the current part has `remaining_clauses`; on a plain `MATCH` it also starts one if the current part has
/// `optional_matching`. So within a part every `MATCH` is written before every `OPTIONAL MATCH`.
///
/// For a query `MATCH (n) MERGE (n) -[e]- (m) SET n.x = 42 MERGE (l)` the
/// generated SingleQueryPart will have `matching` generated for the `MATCH`.
/// `remaining_clauses` will contain `Merge`, `SetProperty` and `Merge` clauses
/// in that exact order. The pattern inside the first `MERGE` will be used to
/// generate the first `merge_matching` element, and the second `MERGE` pattern
/// will produce the second `merge_matching` element. This way, if someone
/// traverses `remaining_clauses`, the order of appearance of `Merge` clauses is
/// in the same order as their respective `merge_matching` elements.
/// An exception to the above rule is Foreach. Its update clauses will not be contained in
/// the `remaining_clauses`, but rather inside the foreach itself. The order guarantee is not
/// violated because the update clauses of the foreach are immediately processed in
/// the `RuleBasedPlanner` as if as they were pushed into the `remaining_clauses`.
struct SingleQueryPart {
  /// @brief All `MATCH` clauses merged into one @c Matching; the planner may expand its patterns in any order.
  Matching matching;
  /// @brief Each `OPTIONAL MATCH` converted to @c Matching, planned after `matching`, in written order.
  std::vector<Matching> optional_matching{};
  /// @brief @c Matching for each `MERGE` clause.
  ///
  /// Storing the normalized pattern of a @c Merge does not preclude storing the
  /// @c Merge clause itself inside `remaining_clauses`. The reason is that we
  /// need to have access to other parts of the clause, such as `SET` clauses
  /// which need to be run.
  ///
  /// Since @c Merge is contained in `remaining_clauses`, this vector contains
  /// matching in the same order as @c Merge appears.
  //
  /// Foreach @c does not violate this gurantee. However, update clauses are not stored
  /// in the `remaining_clauses` but rather in the `Foreach` itself and are guranteed
  /// to be processed in the same order by the semantics of the `RuleBasedPlanner`.
  std::vector<Matching> merge_matching{};

  /// @brief @c Expression to @c PatternComprehensionMatchings for each pattern comprehension.
  ///
  /// Storing the normalized pattern of a @c PatternComprehension does not preclude storing the
  /// @c PatternComprehension clause itself inside `remaining_clauses`. The reason is that we
  /// need to have access to other parts of the clause, such as pattern, filter clauses.
  PatternComprehensionMatchings pattern_comprehension_matchings;

  /// @brief @c SubqueryMatching for each EXISTS found in a non-@c Match clause.
  ///
  /// A MATCH's WHERE keeps its EXISTS on the owning @c FilterInfo instead; these need a forced fold on the chain.
  std::vector<SubqueryMatching> subquery_matchings;

  /// @brief All the remaining clauses (without @c Match), planned after `optional_matching`, in written order.
  std::vector<Clause *> remaining_clauses{};
  /// The subqueries vector are all the subqueries in this query part ordered in a list by
  /// the order of calling.
  std::vector<std::shared_ptr<QueryParts>> subqueries{};
};

struct ConditionalQueryParts;

/// Holds query parts of a single query together with the optional information
/// about the combinator used between this single query and the previous one.
struct QueryPart {
  /// Empty for a conditional leg.
  std::vector<SingleQueryPart> single_query_parts = {};
  /// Optional AST query combinator node
  Tree *query_combinator = nullptr;
  /// Set when the leg is a `WHEN ... THEN ...` body.
  std::shared_ptr<ConditionalQueryParts> conditional = nullptr;
};

/// Holds query parts of all single queries together with the information
/// whether or not the resulting set should contain distinct elements.
struct QueryParts {
  std::vector<QueryPart> query_parts = {};
  /// Distinct flag, determined by the query combinator
  bool distinct = false;
  /// Commit frequency for periodic commit
  Expression *commit_frequency = nullptr;
  bool is_subquery = false;
  /// Whether any part writes, nested CALL bodies included.
  bool writes = false;
};

/// A conditional leg: its branches in order, each with the predicate that selects it.
struct ConditionalQueryParts {
  struct Branch {
    Expression *predicate = nullptr;  ///< nullptr for ELSE
    Filters predicate_filters;        ///< hold the predicate's subqueries
    QueryParts body;
  };

  std::vector<Branch> branches;
  std::vector<Symbol> output_symbols;
};

/// @brief Convert the AST to multiple @c QueryParts.
///
/// This function will normalize patterns inside @c Match and @c Merge clauses
/// and do some other preprocessing in order to generate multiple @c QueryPart
/// structures. @c AstStorage and @c SymbolTable may be used to create new
/// AST nodes.
QueryParts CollectQueryParts(SymbolTable &, AstStorage &, CypherQuery *, bool is_subquery);

/// The symbols of a query that cannot hold a node, an edge or a path, so that no write changes what is read from them.
/// A symbol of unknown origin is not one: a YIELD, a matched entity or a column of a UNION body.
class GraphFreeSymbols {
 public:
  explicit GraphFreeSymbols(const SymbolTable &symbol_table) : symbol_table_(&symbol_table) {}

  /// Adds the file row, UNWIND variable or projected alias that @p clause binds, if it is graph-free.
  void AddBoundBy(const Clause &clause);

  /// For a CALL body that reads the graph: the graph decides whether an OPTIONAL CALL nulls even a constant column.
  void RemoveColumnsOf(const QueryParts &body);

  bool IsGraphFree(Expression &expression) const;

  bool IsGraphFree(Clause &clause) const;

 private:
  const SymbolTable *symbol_table_;
  std::unordered_set<Symbol> symbols_;
};

/// Whether a later write can change what @p with projects: it computes an item, and an item or its WHERE reads the
/// graph. A plain aggregate is exempt, as `Aggregate` reads all its rows before the first write.
bool ProjectionNeedsBarrier(const With &with, const GraphFreeSymbols &graph_free);

/// What the clauses of a CALL body do, nested bodies included. A later write can change the columns when both hold.
struct CallBodyTraits {
  /// An aggregate counts, unlike in a WITH, because the body aggregates again for each outer row.
  bool computes = false;
  bool reads_graph = false;
};

/// Call it once the body is planned, which adds the body's symbols to @p graph_free.
CallBodyTraits InspectCallBody(const QueryParts &body, const GraphFreeSymbols &graph_free);

/**
 * @brief Split expression on AND operators; useful for splitting single filters
 *
 * @param expression
 * @return std::vector<Expression *>
 */
std::vector<Expression *> SplitExpression(Expression *expression, SplitExpressionMode mode = SplitExpressionMode::AND);

/**
 * @brief Substitute an expression with a new one.
 * @note Whole expression gets split at every AND and its branches are compared and subsituted
 *
 * @param expr whole expression
 * @param old expression to replace
 * @param in expression to embed
 * @return Expression *
 */
Expression *SubstituteExpression(Expression *expr, Expression *old, Expression *in);

/// `expression` with every labels test among its AND operands replaced by the AND of the pieces SplitLabelsTest
/// makes of it, reading `NOT NOT x` as `x` as filter collection does. A Filter built from the result holds the
/// tests filter collection yields, so an index scan can remove the one it consumes. The expression itself is not
/// changed. Splitting an already-split expression returns it unchanged, so a caller that keeps the result pays
/// for the split once however often it asks.
Expression *SplitLabelsTests(Expression *expression, AstStorage &storage);

}  // namespace memgraph::query::plan
