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

#include <cmath>

#include "query/parameters.hpp"
#include "query/plan/cost_constants.hpp"
#include "query/plan/operator.hpp"
#include "query/plan/rewrite/index_lookup.hpp"
#include "utils/math.hpp"

namespace memgraph::query::plan {

// The `IN` -> `Unwind` lowering wraps the original list in toSet(coalesce(list, [])).
// Extracts and returns the inner `ListLiteral` if the expression matches that
// form, else returns `nullptr`.
inline auto ExtractListFromInUnwind(Expression *expr) -> ListLiteral * {
  auto *func = utils::Downcast<Function>(expr);
  if (!func || func->function_name_ != "TOSET" || func->arguments_.size() != 1) return nullptr;
  auto *coalesce = utils::Downcast<Coalesce>(func->arguments_[0]);
  if (!coalesce || coalesce->expressions_.empty()) return nullptr;
  return utils::Downcast<ListLiteral>(coalesce->expressions_[0]);
}

/**
 * The symbol statistics specify essential DB statistics which
 * help the query planner (namely here the cost estimator), to decide
 * how to do expands and other types of Cypher manipulations.
 */
struct SymbolStatistics {
  uint64_t count;
  double degree;
};

/**
 * Scope of the statistics for every scanned symbol in the operator tree.
 *
 * Keyed by frame position rather than by name: a symbol table hands out one position per symbol, and a name
 * can repeat when a later query part rebinds it.
 */
struct Scope {
  std::unordered_map<Symbol::Position_t, SymbolStatistics> symbol_stats;
  /// How many vertices the scan that bound each symbol could have produced before its bounds narrowed it.
  /// Dividing an edge type's population by this gives an average degree without statistics having been
  /// gathered, and it is readable from the index the scan already uses.
  std::unordered_map<Symbol::Position_t, double> symbol_population;
};

struct CostEstimation {
  // expense of running the query
  double cost;

  // expected number of rows
  double cardinality;
};

struct PlanCost {
  double cost;
  bool use_index_hints;
};

/**
 * Query plan execution time cost estimator, for comparing and choosing optimal
 * execution plans.
 *
 * In Cypher the write part of the query always executes in the same
 * cardinality. It is not allowed to execute a write operation before all the
 * expansion for that query part (WITH splits a query into parts) have executed.
 * For that reason cost estimation comes down to cardinality estimation for the
 * read parts of the query, and their expansion. We want to compare different
 * plans and try to figure out which has the optimal organization of scans,
 * expansions and filters.
 *
 * Note that expansions and filtering can also happen during Merge, which is a
 * write operation. We let that get evaluated like all other cardinality
 * influencing ops. Also, Merge cardinality modification should be contained (it
 * can never reduce it's input cardinality), but since Merge always happens
 * after the read part, and can't be reoredered, we can ignore that.
 *
 * Limiting and accumulating (Aggregate, Accumulate) operations are
 * cardinality modifiers that always execute at the end of the query part. Their
 * cardinality influence is irrelevant because they execute the same
 * for all plans for a single query part, and query part reordering is not
 * allowed.
 *
 * OrderBy is an exception: index-scan rewriting can eliminate an OrderBy when
 * the scan already provides the required order, so plans with and without
 * OrderBy must have different costs. We model it as O(n log n) work.
 *
 * This kind of cost estimation can only be used for comparing logical plans.
 * It's aim is to estimate cost(A) to be less then cost(B) in every case where
 * actual query execution for plan A is less then that of plan B. It can NOT be
 * used to estimate how MUCH execution between A and B will differ.
 */

template <class TDbAccessor>
class CostEstimator : public HierarchicalLogicalOperatorVisitor {
 public:
  using HierarchicalLogicalOperatorVisitor::PostVisit;
  using HierarchicalLogicalOperatorVisitor::PreVisit;

  CostEstimator(TDbAccessor *db_accessor, const SymbolTable &table, const Parameters &parameters,
                const IndexHints &index_hints)
      : db_accessor_(db_accessor), table_(table), parameters(parameters), scopes_{Scope()}, index_hints_(index_hints) {}

  CostEstimator(TDbAccessor *db_accessor, const SymbolTable &table, const Parameters &parameters, Scope scope,
                const IndexHints &index_hints)
      : db_accessor_(db_accessor), table_(table), parameters(parameters), scopes_{scope}, index_hints_(index_hints) {}

  bool PostVisit(ScanAll &) override {
    cardinality_ *= db_accessor_->VerticesCount();
    // ScanAll performs some work for every element that is produced
    IncrementCost(CostParam::kScanAll);
    return true;
  }

  bool PostVisit(ScanAllByLabel &scan_all_by_label) override {
    auto index_stats = db_accessor_->GetIndexStats(scan_all_by_label.label_);
    if (index_stats) {
      SaveStatsFor(scan_all_by_label.output_symbol_, index_stats.value());
    }
    auto const label_population = db_accessor_->VerticesCount(scan_all_by_label.label_);
    SavePopulationFor(scan_all_by_label.output_symbol_, static_cast<double>(label_population));
    cardinality_ *= label_population;
    if (index_hints_.HasLabelIndex(db_accessor_, scan_all_by_label.label_)) {
      use_index_hints_ = true;
    }
    IncrementCost(CostParam::kScanAllByLabel);
    return true;
  }

  bool PostVisit(ScanAllByLabelProperties &logical_op) override {
    auto index_stats = db_accessor_->GetIndexStats(logical_op.label_, logical_op.properties_);
    if (index_stats) {
      SaveStatsFor(logical_op.output_symbol_, index_stats.value());
    }
    SavePopulationFor(logical_op.output_symbol_,
                      static_cast<double>(db_accessor_->VerticesCount(logical_op.label_, logical_op.properties_)));
    auto const scan =
        EstimateLabelPropertiesScan(logical_op.label_, logical_op.properties_, logical_op.expression_ranges_);
    if (index_hints_.HasLabelPropertiesIndex(db_accessor_, logical_op.label_, logical_op.properties_)) {
      use_index_hints_ = true;
    }
    IncrementCost(ScanWorkCost(scan, logical_op.properties_.size()));
    cardinality_ *= scan.rows;
    return true;
  }

  bool PostVisit(ScanAllByPointDistance &logical_op) override {
    // FYI, no stats for point types
    cardinality_ *= EstimatePointQueryCardinality(logical_op.label_, logical_op.property_);
    if (index_hints_.HasPointIndex(db_accessor_, logical_op.label_, logical_op.property_)) {
      use_index_hints_ = true;
    }
    IncrementCost(CostParam::kScanAllByPointDistance);
    return true;
  }

  bool PostVisit(ScanAllByPointWithinbbox &logical_op) override {
    // FYI, no stats for point types
    cardinality_ *= EstimatePointQueryCardinality(logical_op.label_, logical_op.property_);
    if (index_hints_.HasPointIndex(db_accessor_, logical_op.label_, logical_op.property_)) {
      use_index_hints_ = true;
    }
    IncrementCost(CostParam::kScanAllByPointWithinbbox);
    return true;
  }

  bool PostVisit(ScanAllByEdgeType &op) override {
    auto edge_type = op.GetEdgeType();
    cardinality_ *= db_accessor_->EdgesCount(edge_type);
    IncrementCost(CostParam::kScanAllByEdgeType);
    return true;
  }

  bool PostVisit(ScanAllByEdgeTypeProperty &op) override {
    cardinality_ *= EstimateEdgeTypePropertyCardinality(op.GetEdgeType(), op.property_, op.expression_range_);
    IncrementCost(CostParam::kScanAllByEdgeTypeProperty);
    return true;
  }

  bool PostVisit(ScanAllByEdgeProperty &op) override {
    cardinality_ *= EstimateEdgePropertyCardinality(op.property_, op.expression_range_);
    IncrementCost(CostParam::kScanAllByEdgeProperty);
    return true;
  }

  bool PostVisit(ScanAllByVertexProperty &op) override {
    cardinality_ *= EstimateVertexPropertyCardinality(op.property_, op.expression_range_);
    IncrementCost(CostParam::kScanAllByVertexProperty);
    return true;
  }

  bool PostVisit(OrderBy & /*op*/) override {
    // OrderBy doesn't change cardinality; cardinality_ here is the sort input size
    IncrementOrderByCost();
    return true;
  }

  bool PreVisit(AggregateParallel &op) override {
    // Start of parallel execution
    // Set parallel execution mode for cost calculation
    num_threads_ = op.num_threads_;
    // NOTE No cost for Aggregate (regardless of parallel vs single threaded)
    return true;
  }

  bool PreVisit(OrderByParallel &op) override {
    // Start of parallel execution
    // Set parallel execution mode for cost calculation
    num_threads_ = op.num_threads_;
    return true;
  }

  bool PostVisit(OrderByParallel & /*op*/) override {
    IncrementOrderByCost();
    return true;
  }

  bool PostVisit(ScanChunk &op) override {
    TakeRelayedFindingsInto(op.output_symbol_);
    return true;
  }

  bool PostVisit(ScanChunkByEdge &op) override {
    TakeRelayedFindingsInto(op.output_symbol_);
    return true;
  }

  bool PostVisit(ScanParallel & /* op */) override {
    cardinality_ *= db_accessor_->VerticesCount();
    IncrementCost(CostParam::kScanAll);
    num_threads_ = 1;  // End of parallel section
    return true;
  }

  bool PostVisit(ScanParallelByLabel &op) override {
    auto index_stats = db_accessor_->GetIndexStats(op.label_);
    last_index_stats_ = index_stats ? std::make_optional(std::move(index_stats.value())) : std::nullopt;
    auto const label_population = db_accessor_->VerticesCount(op.label_);
    last_population_ = static_cast<double>(label_population);
    cardinality_ *= label_population;
    if (index_hints_.HasLabelIndex(db_accessor_, op.label_)) {
      use_index_hints_ = true;
    }
    IncrementCost(CostParam::kScanAllByLabel);
    num_threads_ = 1;  // End of parallel section
    return true;
  }

  bool PostVisit(ScanParallelByLabelProperties &op) override {
    auto index_stats = db_accessor_->GetIndexStats(op.label_, op.properties_);
    last_index_stats_ = index_stats ? std::make_optional(std::move(index_stats.value())) : std::nullopt;
    last_population_ = static_cast<double>(db_accessor_->VerticesCount(op.label_, op.properties_));
    auto const scan = EstimateLabelPropertiesScan(op.label_, op.properties_, op.expression_ranges_);
    if (index_hints_.HasLabelPropertiesIndex(db_accessor_, op.label_, op.properties_)) {
      use_index_hints_ = true;
    }
    IncrementCost(ScanWorkCost(scan, op.properties_.size()));
    cardinality_ *= scan.rows;
    num_threads_ = 1;  // End of parallel section
    return true;
  }

  bool PostVisit(ScanParallelByEdgeType &op) override {
    cardinality_ *= db_accessor_->EdgesCount(op.edge_type_);
    IncrementCost(CostParam::kScanAllByEdgeType);
    num_threads_ = 1;  // End of parallel section
    return true;
  }

  bool PostVisit(ScanParallelByEdgeTypeProperty &op) override {
    cardinality_ *= EstimateEdgeTypePropertyCardinality(op.edge_type_, op.property_, op.expression_range_);
    IncrementCost(CostParam::kScanAllByEdgeTypeProperty);
    num_threads_ = 1;  // End of parallel section
    return true;
  }

  bool PostVisit(ScanParallelByEdgeProperty &op) override {
    cardinality_ *= EstimateEdgePropertyCardinality(op.property_, op.expression_range_);
    IncrementCost(CostParam::kScanAllByEdgeProperty);
    num_threads_ = 1;  // End of parallel section
    return true;
  }

  bool PostVisit(ScanParallelByVertexProperty &op) override {
    cardinality_ *= EstimateVertexPropertyCardinality(op.property_, op.expression_range_);
    IncrementCost(CostParam::kScanAllByVertexProperty);
    num_threads_ = 1;  // End of parallel section
    return true;
  }

  bool PostVisit(ScanParallelByEdge & /* op */) override {
    // ScanParallelByEdge is not yet implemented (throws NotYetImplemented)
    // For cost estimation, we'll use a placeholder cost
    IncrementCost(CostParam::kScanAllByEdgeType);
    num_threads_ = 1;  // End of parallel section
    return true;
  }

  bool PostVisit(Expand &expand) override {
    auto card_param = CardParam::kExpand;
    auto stats = GetStatsFor(expand.input_symbol_);

    if (stats) {
      card_param = stats->degree;
    } else if (auto const degree = AverageDegreeFor(expand.input_symbol_, expand.common_.edge_types)) {
      card_param = *degree;
    }

    cardinality_ *= card_param;
    IncrementCost(CostParam::kExpand);

    return true;
  }

  /// Edges of the given types divided by vertices carrying the label the symbol was scanned under. Without
  /// statistics the alternative is one fixed guess for every expansion, which is wrong by the ratio of the two
  /// sides whenever a pattern joins a large label to a small one. Absent when the label or the type is unknown,
  /// since a count over every edge type would answer a different question.
  std::optional<double> AverageDegreeFor(Symbol const &symbol, std::vector<storage::EdgeTypeId> const &edge_types) {
    if (scopes_.empty()) return std::nullopt;
    auto const population = scopes_.back().symbol_population.find(symbol.position());
    if (population == scopes_.back().symbol_population.end() || population->second <= 0) return std::nullopt;
    // Counting one edge type needs an edge-type index. Without one, every edge in the graph is the only
    // number available, which overstates the degree when several types share the graph.
    auto const edges = (edge_types.size() == 1 && db_accessor_->EdgeTypeIndexReady(edge_types.front()))
                           ? db_accessor_->EdgesCount(edge_types.front())
                           : db_accessor_->EdgesCount();
    if (edges <= 0) return std::nullopt;
    return std::max(1.0, static_cast<double>(edges) / population->second);
  }

// For the given op first increments the cardinality and then cost.
#define POST_VISIT_CARD_FIRST(NAME)     \
  bool PostVisit(NAME &) override {     \
    cardinality_ *= CardParam::k##NAME; \
    IncrementCost(CostParam::k##NAME);  \
    return true;                        \
  }

  POST_VISIT_CARD_FIRST(ExpandVariable);

#undef POST_VISIT_CARD_FIRST

// For the given op first increments the cost and then cardinality.
#define POST_VISIT_COST_FIRST(LOGICAL_OP, PARAM_NAME) \
  bool PostVisit(LOGICAL_OP &) override {             \
    IncrementCost(CostParam::PARAM_NAME);             \
    cardinality_ *= CardParam::PARAM_NAME;            \
    return true;                                      \
  }

  POST_VISIT_COST_FIRST(EdgeUniquenessFilter, kEdgeUniquenessFilter);

#undef POST_VISIT_COST_FIRST

  bool PostVisit(Unwind &unwind) override {
    // Unwind cost depends more on the number of lists that get unwound
    // much less on the number of outputs
    // for that reason first increment cost, then modify cardinality
    IncrementCost(CostParam::kUnwind);

    // try to determine how many values will be yielded by Unwind
    // if the Unwind expression is a list literal, we can deduce cardinality
    // exactly, otherwise we approximate
    double unwind_value;
    if (auto *literal = utils::Downcast<query::ListLiteral>(unwind.input_expression_)) {
      unwind_value = literal->elements_.size();
    } else if (auto *list = ExtractListFromInUnwind(unwind.input_expression_)) {
      unwind_value = list->elements_.size();
    } else {
      unwind_value = MiscParam::kUnwindNoLiteral;
    }

    cardinality_ *= unwind_value;
    return true;
  }

  bool PostVisit(Foreach &foreach) override {
    // Foreach cost depends both on the number elements in the list that get unwound
    // as well as the total clauses that get called for each unwounded element.
    // First estimate cardinality and then increment the cost.

    double foreach_elements{0};
    if (auto *literal = utils::Downcast<query::ListLiteral>(foreach.expression_)) {
      foreach_elements = literal->elements_.size();
    } else {
      foreach_elements = MiscParam::kForeachNoLiteral;
    }

    cardinality_ *= foreach_elements;
    IncrementCost(CostParam::kForeach);
    return true;
  }

  bool PreVisit(Union &op) override {
    CostEstimation left_estimation = EstimateCostOnBranch(&op.left_op_);
    CostEstimation right_estimation = EstimateCostOnBranch(&op.right_op_);

    // the number of hits in the previous operator should be the joined number of results of both parts of the union
    cost_ = left_estimation.cost + right_estimation.cost;
    cardinality_ = left_estimation.cardinality + right_estimation.cardinality;

    return false;
  }

  bool PostVisit(PrefetchProperties &op) override {
    // One pass per record per row, and the work in each grows with the set it reads.
    auto properties = std::size_t{0};
    for (auto const &of_one_record : op.per_record_) properties += of_one_record.properties().size();
    IncrementCost(CostParam::kPrefetchProperties * static_cast<double>(properties));
    return true;
  }

  bool PostVisit(Produce &op) override {
    auto scope = Scope();

    // A named expression gets a frame position of its own, so the value leaving the boundary is not the symbol
    // the scan bound. Only one that projects an identifier unchanged still describes that scan, and it is found
    // through the identifier rather than through the name, which a later part is free to reuse. Anything
    // computed has no scan behind it and carries nothing.
    auto const &outer = scopes_.back();
    for (auto *named_expression : op.named_expressions_) {
      auto *identifier = utils::Downcast<Identifier>(named_expression->expression_);
      if (!identifier) continue;
      auto const source = table_.at(*identifier).position();
      auto const carried = table_.at(*named_expression).position();
      if (auto const stats = outer.symbol_stats.find(source); stats != outer.symbol_stats.end()) {
        scope.symbol_stats[carried] = stats->second;
      }
      if (auto const population = outer.symbol_population.find(source); population != outer.symbol_population.end()) {
        scope.symbol_population[carried] = population->second;
      }
    }

    scopes_.push_back(std::move(scope));
    return true;
  }

  bool PreVisit(Filter &op) override {
    op.input_->Accept(*this);
    auto total_branch_cost = 0.0;
    for (auto const &pattern_filter : op.pattern_filters_) {
      auto &last_scope = scopes_.back();
      CostEstimation pattern_estimation = EstimateCostOnBranch(&pattern_filter, last_scope);
      total_branch_cost += pattern_estimation.cost;
    }
    IncrementCost(std::max(total_branch_cost, CostParam::kFilter));
    cardinality_ *= CardParam::kFilter;
    return false;
  }

  bool PreVisit(Apply &op) override {
    // Get the cost of the main branch
    op.input_->Accept(*this);

    // Estimate cost on the subquery branch independently, use a copy
    auto &last_scope = scopes_.back();
    CostEstimation subquery_estimation = EstimateCostOnBranch(&op.subquery_, last_scope);
    double subquery_cost = !utils::ApproxEqualDecimal(subquery_estimation.cost, 0.0) ? subquery_estimation.cost : 1;
    IncrementCost(subquery_cost);

    double subquery_cardinality =
        !utils::ApproxEqualDecimal(subquery_estimation.cardinality, 0.0) ? subquery_estimation.cardinality : 1;
    cardinality_ *= subquery_cardinality;

    return false;
  }

  bool PreVisit(Conditional &op) override {
    op.input_->Accept(*this);
    // Taking a branch evaluates every predicate up to its own, then runs its body. The costliest such case bounds the
    // cost, and the widest body bounds the rows.
    double predicate_cost = 0.0;
    double worst_cost = 0.0;
    double total_cost = 0.0;
    double worst_cardinality = 0.0;
    for (auto const &branch : op.branches_) {
      if (branch.predicate) {
        double fold_cost = 0.0;
        for (auto const &fold : branch.pattern_filters) {
          fold_cost += EstimateCostOnBranch(&fold, scopes_.back()).cost;
        }
        predicate_cost += std::max(fold_cost, CostParam::kFilter);
      }
      auto const body = EstimateCostOnBranch(&branch.plan, scopes_.back());
      auto const branch_cost = predicate_cost + body.cost;
      worst_cost = std::max(worst_cost, branch_cost);
      total_cost += branch_cost;
      worst_cardinality = std::max(worst_cardinality, body.cardinality);
    }
    IncrementCost(worst_cost + CostParam::kConditionalTieBreak * total_cost);
    cardinality_ *= !utils::ApproxEqualDecimal(worst_cardinality, 0.0) ? worst_cardinality : 1;
    return false;
  }

  bool PreVisit(Cartesian &op) override {
    // Get the cost of the main branch
    op.left_op_->Accept(*this);

    // add cost from the right branch and multiply cardinalities
    CostEstimation right_cost_estimation = EstimateCostOnBranch(&op.right_op_);
    cost_ += right_cost_estimation.cost;
    double right_cardinality =
        !utils::ApproxEqualDecimal(right_cost_estimation.cardinality, 0.0) ? right_cost_estimation.cardinality : 1;
    cardinality_ *= right_cardinality;

    return false;
  }

  bool PreVisit(IndexedJoin &op) override {
    // Get the cost of the main branch
    op.main_branch_->Accept(*this);

    // add cost from the right branch and multiply cardinalities
    CostEstimation right_cost_estimation = EstimateCostOnBranch(&op.sub_branch_);
    IncrementCost(right_cost_estimation.cost);

    double right_cardinality =
        !utils::ApproxEqualDecimal(right_cost_estimation.cardinality, 0.0) ? right_cost_estimation.cardinality : 1;
    cardinality_ *= right_cardinality;

    return false;
  }

  bool PreVisit(HashJoin &op) override {
    // Get the cost of the main branch
    op.left_op_->Accept(*this);

    // add cost from the right branch and multiply cardinalities
    CostEstimation right_cost_estimation = EstimateCostOnBranch(&op.right_op_);
    IncrementCost(right_cost_estimation.cost);

    double right_cardinality =
        !utils::ApproxEqualDecimal(right_cost_estimation.cardinality, 0.0) ? right_cost_estimation.cardinality : 1;
    cardinality_ *= right_cardinality;

    return false;
  }

  bool PostVisit(EmptyResult & /*op*/) override {
    scopes_.emplace_back();
    return true;
  }

  bool Visit(Once &) override { return true; }

  auto cost() const { return cost_; }

  auto cardinality() const { return cardinality_; }

  auto use_index_hints() const { return use_index_hints_; }

 private:
  // cost estimation that gets accumulated as the visitor
  // tours the logical plan
  double cost_{0};

  // cardinality estimation (how many times an operator gets executed)
  // cardinality is a double to k it easier to work with
  double cardinality_{1};

  size_t num_threads_{1};
  std::optional<std::variant<storage::LabelIndexStats, storage::LabelPropertyIndexStats>> last_index_stats_{};
  /// A parallel scan knows the population but not the symbol it will bind; ScanChunk above it owns both.
  std::optional<double> last_population_{};

  // accessor used for cardinality estimates in ScanAll and ScanAllByLabel
  TDbAccessor *db_accessor_;
  const SymbolTable &table_;
  const Parameters &parameters;
  std::vector<Scope> scopes_;
  IndexHints index_hints_;
  bool use_index_hints_{false};

  /// Charges @p param per input row. An operator doing more than one unit of work per row it yields passes the
  /// work in here, having already multiplied it out: a scan that rejects entries inside its range is charged for
  /// the steps and passes on the rows.
  void IncrementCost(double param) {
    const auto delta = std::max(CostParam::kMinimumCost, param * cardinality_);
    cost_ += delta / num_threads_;
  }

  void IncrementOrderByCost() {
    IncrementCost(CostParam::kOrderBy * std::log2(std::max(CostParam::kOrderByMinCardinality, cardinality_)));
  }

  CostEstimation EstimateCostOnBranch(std::shared_ptr<LogicalOperator> *branch) {
    CostEstimator<TDbAccessor> cost_estimator(db_accessor_, table_, parameters, index_hints_);
    (*branch)->Accept(cost_estimator);
    return CostEstimation{.cost = cost_estimator.cost(), .cardinality = cost_estimator.cardinality()};
  }

  CostEstimation EstimateCostOnBranch(std::shared_ptr<LogicalOperator> const *branch, Scope scope) {
    CostEstimator<TDbAccessor> cost_estimator(db_accessor_, table_, parameters, scope, index_hints_);
    (*branch)->Accept(cost_estimator);
    return CostEstimation{.cost = cost_estimator.cost(), .cardinality = cost_estimator.cardinality()};
  }

  // converts an optional ScanAll range bound into a property value
  // if the bound is present and is a constant expression convertible to
  // a property value. otherwise returns nullopt
  template <typename BoundType>
  std::optional<utils::Bound<storage::PropertyValue>> BoundToPropertyValue(std::optional<BoundType> bound) {
    if (bound) {
      auto intermediate_property_value = ConstPropertyValue(bound->value());
      if (intermediate_property_value)
        return utils::Bound<storage::PropertyValue>(
            storage::ToPropertyValue(*intermediate_property_value,
                                     db_accessor_->GetStorageAccessor()->GetNameIdMapper()),
            bound->type());
    }
    return std::nullopt;
  }

  // If the expression is a constant property value, it is returned. Otherwise,
  // return nullopt.
  std::optional<storage::ExternalPropertyValue> ConstPropertyValue(const Expression *expression) {
    if (auto *literal = utils::Downcast<const PrimitiveLiteral>(expression)) {
      return literal->value_;
    } else if (auto *param_lookup = utils::Downcast<const ParameterLookup>(expression)) {
      return parameters.AtTokenPosition(param_lookup->token_position_);
    }
    return std::nullopt;
  }

  bool HasStatsFor(const Symbol &symbol) const { return scopes_.back().symbol_stats.contains(symbol.position()); }

  // Helper function to estimate cardinality for edge property range queries.
  // Used by both single-threaded and parallel scan operators.
  double EstimateEdgePropertyRangeCardinality(storage::EdgeTypeId edge_type, storage::PropertyId property,
                                              std::optional<utils::Bound<Expression *>> lower_bound,
                                              std::optional<utils::Bound<Expression *>> upper_bound) {
    auto lower = BoundToPropertyValue(lower_bound);
    auto upper = BoundToPropertyValue(upper_bound);

    int64_t factor = 1;
    if (upper || lower) {
      factor = db_accessor_->EdgesCount(edge_type, property, lower, upper);
    } else {
      factor = db_accessor_->EdgesCount(edge_type, property);
    }

    if ((upper_bound && !upper) || (lower_bound && !lower)) {
      factor *= CardParam::kFilter;
    }

    return factor;
  }

  // Helper function to estimate cardinality for edge property range queries (without edge type).
  // Used by both single-threaded and parallel scan operators.
  double EstimateEdgePropertyRangeCardinality(storage::PropertyId property,
                                              std::optional<utils::Bound<Expression *>> lower_bound,
                                              std::optional<utils::Bound<Expression *>> upper_bound) {
    auto lower = BoundToPropertyValue(lower_bound);
    auto upper = BoundToPropertyValue(upper_bound);

    int64_t factor = 1;
    if (upper || lower) {
      factor = db_accessor_->EdgesCount(property, lower, upper);
    } else {
      factor = db_accessor_->EdgesCount(property);
    }

    if ((upper_bound && !upper) || (lower_bound && !lower)) {
      factor *= CardParam::kFilter;
    }

    return factor;
  }

  double EstimateVertexPropertyRangeCardinality(storage::PropertyId property,
                                                std::optional<utils::Bound<Expression *>> lower_bound,
                                                std::optional<utils::Bound<Expression *>> upper_bound) {
    auto lower = BoundToPropertyValue(lower_bound);
    auto upper = BoundToPropertyValue(upper_bound);

    double factor = 1.0;
    if (upper || lower) {
      factor = db_accessor_->VerticesCount(property, lower, upper);
    } else {
      factor = db_accessor_->VerticesCount(property);
    }

    if ((upper_bound && !upper) || (lower_bound && !lower)) {
      factor *= CardParam::kFilter;
    }

    return factor;
  }

  double EstimateVertexPropertyCardinality(storage::PropertyId property, ExpressionRange const &range) {
    using Type = ExpressionRange::Type;
    switch (range.type_) {
      case Type::IS_NOT_NULL:
        return db_accessor_->VerticesCount(property);
      case Type::EQUAL: {
        if (auto val = ConstPropertyValue(range.lower_->value())) {
          return db_accessor_->VerticesCount(
              property, storage::ToPropertyValue(*val, db_accessor_->GetStorageAccessor()->GetNameIdMapper()));
        }
        return db_accessor_->VerticesCount(property) * CardParam::kFilter;
      }
      case Type::IN: {
        if (auto *list = range.membership_list_) {
          auto *mapper = db_accessor_->GetStorageAccessor()->GetNameIdMapper();
          double sum = 0.0;
          for (auto *elem : list->elements_) {
            auto resolved = ExpressionRange::Equal(elem).ResolveAtPlantime(parameters, mapper);
            if (!resolved) return db_accessor_->VerticesCount(property) * CardParam::kFilter;
            // An element holding a Null matches nothing, and an empty range says so by carrying no
            // bounds at all. It contributes nothing to the sum, and reading a bound it never set
            // would read one that was never there.
            if (resolved->type_ == storage::PropertyRangeType::INVALID) continue;
            sum += db_accessor_->VerticesCount(property, resolved->lower_->value());
          }
          auto n = static_cast<double>(list->elements_.size());
          return n > 0 ? sum / n : sum;
        }
        if (auto val = ConstPropertyValue(range.lower_->value())) {
          return db_accessor_->VerticesCount(
              property, storage::ToPropertyValue(*val, db_accessor_->GetStorageAccessor()->GetNameIdMapper()));
        }
        return db_accessor_->VerticesCount(property) * CardParam::kFilter;
      }
      case Type::STARTS_WITH: {
        // The prefix upper bound only materialises once the range is resolved, so estimating from
        // the raw bounds would count every value >= the prefix instead of just the prefix span.
        auto *mapper = db_accessor_->GetStorageAccessor()->GetNameIdMapper();
        if (auto resolved = range.ResolveAtPlantime(parameters, mapper)) {
          // An empty range carries no bounds, which counted as unbounded would estimate the whole
          // property rather than the nothing it matches.
          if (resolved->type_ == storage::PropertyRangeType::INVALID) return 0.0;
          return db_accessor_->VerticesCount(property, resolved->lower_, resolved->upper_);
        }
        return EstimateVertexPropertyRangeCardinality(property, range.lower_, range.upper_);
      }
      case Type::REGEX_MATCH:
      case Type::CONTAINS:
      case Type::ENDS_WITH: {
        // The raw lower bound holds the search term, which is not a bound on what matches, so it
        // cannot be counted as one. What the scan reads is the band the property's string values
        // occupy, which the resolved range describes and which is the same for every term -- as it
        // has to be, since the plan outlives the term that was current when it was costed.
        auto *mapper = db_accessor_->GetStorageAccessor()->GetNameIdMapper();
        auto const resolved = range.ResolveAtPlantime(parameters, mapper);
        if (!resolved) return db_accessor_->VerticesCount(property);
        return db_accessor_->VerticesCount(property, resolved->lower_, resolved->upper_);
      }
      case Type::RANGE:
        return EstimateVertexPropertyRangeCardinality(property, range.lower_, range.upper_);
    }
    std::unreachable();
  }

  double EstimateEdgeTypePropertyCardinality(storage::EdgeTypeId edge_type, storage::PropertyId property,
                                             ExpressionRange const &range) {
    using Type = ExpressionRange::Type;
    switch (range.type_) {
      case Type::IS_NOT_NULL:
        return db_accessor_->EdgesCount(edge_type, property);
      case Type::EQUAL: {
        if (auto val = ConstPropertyValue(range.lower_->value())) {
          return db_accessor_->EdgesCount(
              edge_type,
              property,
              storage::ToPropertyValue(*val, db_accessor_->GetStorageAccessor()->GetNameIdMapper()));
        }
        return db_accessor_->EdgesCount(edge_type, property) * CardParam::kFilter;
      }
      case Type::IN:
        if (auto val = ConstPropertyValue(range.lower_->value())) {
          return db_accessor_->EdgesCount(
              edge_type,
              property,
              storage::ToPropertyValue(*val, db_accessor_->GetStorageAccessor()->GetNameIdMapper()));
        }
        return db_accessor_->EdgesCount(edge_type, property) * CardParam::kFilter;
      case Type::STARTS_WITH: {
        // The prefix upper bound only materialises once the range is resolved, so estimating from
        // the raw bounds would count every value >= the prefix instead of just the prefix span.
        auto *mapper = db_accessor_->GetStorageAccessor()->GetNameIdMapper();
        if (auto resolved = range.ResolveAtPlantime(parameters, mapper)) {
          // An empty range carries no bounds, which counted as unbounded would estimate the whole
          // property rather than the nothing it matches.
          if (resolved->type_ == storage::PropertyRangeType::INVALID) return 0.0;
          return db_accessor_->EdgesCount(edge_type, property, resolved->lower_, resolved->upper_);
        }
        return EstimateEdgePropertyRangeCardinality(edge_type, property, range.lower_, range.upper_);
      }
      case Type::REGEX_MATCH:
      case Type::CONTAINS:
      case Type::ENDS_WITH: {
        // The raw lower bound holds the search term, which is not a bound on what matches, so it
        // cannot be counted as one. What the scan reads is the band the property's string values
        // occupy, which the resolved range describes and which is the same for every term -- as it
        // has to be, since the plan outlives the term that was current when it was costed.
        auto *mapper = db_accessor_->GetStorageAccessor()->GetNameIdMapper();
        auto const resolved = range.ResolveAtPlantime(parameters, mapper);
        return db_accessor_->EdgesCount(edge_type, property, resolved->lower_, resolved->upper_);
      }
      case Type::RANGE:
        return EstimateEdgePropertyRangeCardinality(edge_type, property, range.lower_, range.upper_);
    }
    std::unreachable();
  }

  double EstimateEdgePropertyCardinality(storage::PropertyId property, ExpressionRange const &range) {
    using Type = ExpressionRange::Type;
    switch (range.type_) {
      case Type::IS_NOT_NULL:
        return db_accessor_->EdgesCount(property);
      case Type::EQUAL: {
        if (auto val = ConstPropertyValue(range.lower_->value())) {
          return db_accessor_->EdgesCount(
              property, storage::ToPropertyValue(*val, db_accessor_->GetStorageAccessor()->GetNameIdMapper()));
        }
        return db_accessor_->EdgesCount(property) * CardParam::kFilter;
      }
      case Type::IN:
        if (auto val = ConstPropertyValue(range.lower_->value())) {
          return db_accessor_->EdgesCount(
              property, storage::ToPropertyValue(*val, db_accessor_->GetStorageAccessor()->GetNameIdMapper()));
        }
        return db_accessor_->EdgesCount(property) * CardParam::kFilter;
      case Type::STARTS_WITH: {
        // The prefix upper bound only materialises once the range is resolved, so estimating from
        // the raw bounds would count every value >= the prefix instead of just the prefix span.
        auto *mapper = db_accessor_->GetStorageAccessor()->GetNameIdMapper();
        if (auto resolved = range.ResolveAtPlantime(parameters, mapper)) {
          // An empty range carries no bounds, which counted as unbounded would estimate the whole
          // property rather than the nothing it matches.
          if (resolved->type_ == storage::PropertyRangeType::INVALID) return 0.0;
          return db_accessor_->EdgesCount(property, resolved->lower_, resolved->upper_);
        }
        return EstimateEdgePropertyRangeCardinality(property, range.lower_, range.upper_);
      }
      case Type::REGEX_MATCH:
      case Type::CONTAINS:
      case Type::ENDS_WITH: {
        // The raw lower bound holds the search term, which is not a bound on what matches, so it
        // cannot be counted as one. What the scan reads is the band the property's string values
        // occupy, which the resolved range describes and which is the same for every term -- as it
        // has to be, since the plan outlives the term that was current when it was costed.
        auto *mapper = db_accessor_->GetStorageAccessor()->GetNameIdMapper();
        auto const resolved = range.ResolveAtPlantime(parameters, mapper);
        return db_accessor_->EdgesCount(property, resolved->lower_, resolved->upper_);
      }
      case Type::RANGE:
        return EstimateEdgePropertyRangeCardinality(property, range.lower_, range.upper_);
    }
    std::unreachable();
  }

  auto EstimateInListCardinality(storage::LabelId label, std::vector<storage::PropertyPath> const &properties,
                                 ListLiteral const &list, size_t slot,
                                 std::vector<std::optional<storage::PropertyValueRange>> const &resolved_ranges)
      -> std::optional<double> {
    auto pvrs = resolved_ranges | ranges::views::transform([](auto const &opt) { return *opt; }) | ranges::to_vector;
    return EstimateInListSum(db_accessor_, label, properties, list, slot, pvrs, parameters);
  }

  /// Rows a scan yields, and entries it walks to yield them. They part company when the bounds reject entries
  /// inside the range; only a fully resolved range can tell them apart, so the rest report rows for both.
  struct ScanWork {
    double rows;
    double entries;
  };

  /// Walking an entry and turning it into a row are separate charges, and the second grows with how many
  /// properties the index holds, since a wider entry is more to read and to re-check.
  static double ScanWorkCost(ScanWork const &scan, std::size_t index_arity) {
    auto const per_row = CostParam::kScanAllByLabelPropertiesRow +
                         CostParam::kScanAllByLabelPropertiesRowPerSlot * static_cast<double>(index_arity);
    return CostParam::kScanAllByLabelPropertiesEntry * scan.entries + per_row * scan.rows;
  }

  ScanWork EstimateLabelPropertiesScan(storage::LabelId label, std::vector<storage::PropertyPath> const &properties,
                                       std::vector<ExpressionRange> const &expression_ranges) {
    auto *mapper = db_accessor_->GetStorageAccessor()->GetNameIdMapper();
    auto maybe_ranges =
        expression_ranges |
        ranges::views::transform([&](ExpressionRange const &er) { return er.ResolveAtPlantime(parameters, mapper); }) |
        ranges::to_vector;
    if (ranges::none_of(maybe_ranges, [](auto const &pvr) { return pvr == std::nullopt; })) {
      auto pvrs = maybe_ranges | ranges::views::transform([](auto const &opt) { return *opt; }) | ranges::to_vector;
      auto const scan = db_accessor_->EstimateIndexScan(label, properties, pvrs);
      if (!scan.satisfiable) return {.rows = 0.0, .entries = 0.0};
      auto const rows = AtLeastOneRow(static_cast<double>(scan.rows));
      return {.rows = rows, .entries = std::max(static_cast<double>(scan.entries), rows)};
    }
    // No floor here. An IN list is costed per input row, the Unwind above it having already multiplied the
    // cardinality by the list length, so this is a factor rather than a row count and one is not its minimum.
    auto const rows = EstimateLabelPropertiesCardinality(label, properties, expression_ranges);
    return {.rows = rows, .entries = rows};
  }

  /// A count describes the index when the plan is made, and the scan runs later, so a range that can hold a row
  /// is never costed at none. Reading one as empty would zero a product of cardinalities and cost every plan
  /// alike, leaving nothing to choose on. Applied once, to a count of rows, rather than per term of a sum that
  /// goes on to be divided. A range no value can satisfy is a different claim and does not reach this.
  static double AtLeastOneRow(double rows) { return std::max(rows, 1.0); }

  double EstimateLabelPropertiesCardinality(storage::LabelId label,
                                            std::vector<storage::PropertyPath> const &properties,
                                            std::vector<ExpressionRange> const &expression_ranges) {
    auto *mapper = db_accessor_->GetStorageAccessor()->GetNameIdMapper();

    auto maybe_ranges =
        expression_ranges |
        ranges::views::transform([&](ExpressionRange const &er) { return er.ResolveAtPlantime(parameters, mapper); }) |
        ranges::to_vector;

    // Only reached when a range did not resolve: the caller takes every-range-resolved itself.

    // Collect unresolved IN slots
    std::vector<size_t> in_slots;
    for (size_t i = 0; i < expression_ranges.size(); ++i) {
      if (!maybe_ranges[i] && expression_ranges[i].membership_list_) in_slots.push_back(i);
    }

    if (in_slots.empty()) {
      return db_accessor_->VerticesCount(label, properties) * CardParam::kFilter;
    }

    // Temporarily set all IN slots to IsNotNull so each can be estimated independently
    for (auto slot : in_slots) {
      maybe_ranges[slot] = storage::PropertyValueRange::IsNotNull();
    }

    // If non-IN slots are still unresolved, fall back
    if (ranges::any_of(maybe_ranges, [](auto const &pvr) { return pvr == std::nullopt; })) {
      return db_accessor_->VerticesCount(label, properties) * CardParam::kFilter;
    }

    // The Unwind above each IN slot already multiplies cardinality by the list
    // length, so the scan factor must be per-input-row (i.e. divided by the
    // product of list lengths) to avoid double-counting.
    double unwind_factor = 1.0;
    for (auto slot : in_slots) {
      unwind_factor *= static_cast<double>(expression_ranges[slot].membership_list_->elements_.size());
    }
    if (unwind_factor == 0) return 0.0;

    if (in_slots.size() == 1) {
      auto sum = EstimateInListCardinality(
          label, properties, *expression_ranges[in_slots[0]].membership_list_, in_slots[0], maybe_ranges);
      auto total = sum.value_or(db_accessor_->VerticesCount(label, properties) * CardParam::kFilter);
      // Floored over the whole list, then spread across the rows the Unwind feeds in.
      return AtLeastOneRow(total) / unwind_factor;
    }

    // Multiple IN slots: independence assumption. S_0 * S_1 * ... / T^(k-1)
    auto const total =
        db_accessor_->VerticesCount(label, properties, maybe_ranges | ranges::views::transform([](auto const &opt) {
                                                         return *opt;
                                                       }) | ranges::to_vector);
    if (total == 0) return 0.0;

    double result = 1.0;
    for (auto slot : in_slots) {
      auto marginal =
          EstimateInListCardinality(label, properties, *expression_ranges[slot].membership_list_, slot, maybe_ranges);
      if (!marginal) return db_accessor_->VerticesCount(label, properties) * CardParam::kFilter;
      result *= *marginal;
    }
    result /= std::pow(static_cast<double>(total), static_cast<double>(in_slots.size() - 1));
    result = std::min(result, static_cast<double>(total));
    return AtLeastOneRow(result) / unwind_factor;
  }

  // Helper function to estimate cardinality for point-based queries.
  // Used by both single-threaded and parallel scan operators.
  double EstimatePointQueryCardinality(storage::LabelId label, storage::PropertyId property) {
    const auto factor = db_accessor_->VerticesPointCount(label, property);
    return factor.value_or(1);
  }

  std::optional<SymbolStatistics> GetStatsFor(const Symbol &symbol) {
    if (!HasStatsFor(symbol)) {
      return std::nullopt;
    }

    auto &scope = scopes_.back();
    return scope.symbol_stats[symbol.position()];
  }

  template <typename T>
  void SaveStatsFor(const Symbol &symbol, T index_stats) {
    scopes_.back().symbol_stats[symbol.position()] = SymbolStatistics{
        .count = index_stats.count,
        .degree = index_stats.avg_degree,
    };
  }

  void SavePopulationFor(const Symbol &symbol, double population) {
    scopes_.back().symbol_population[symbol.position()] = population;
  }

  /// What a parallel scan left for the chunk above it, attached to the symbol that chunk owns. A parallel scan
  /// has no output symbol, so what it finds waits here. Taken rather than read: a plan may hold several parallel
  /// sections, and a later chunk has its own scan behind it. Leaving the value would give it an earlier scan's.
  void TakeRelayedFindingsInto(const Symbol &symbol) {
    if (last_index_stats_) {
      std::visit([&](auto index_stats) { SaveStatsFor(symbol, std::move(index_stats)); },
                 std::move(*last_index_stats_));
      last_index_stats_.reset();
    }
    if (last_population_) {
      SavePopulationFor(symbol, *last_population_);
      last_population_.reset();
    }
  }
};

/** Returns the estimated cost of the given plan. */
template <class TDbAccessor>
PlanCost EstimatePlanCost(TDbAccessor *db, const SymbolTable &table, const Parameters &parameters,
                          LogicalOperator &plan, const IndexHints &index_hints) {
  CostEstimator<TDbAccessor> estimator(db, table, parameters, index_hints);
  plan.Accept(estimator);
  return PlanCost{.cost = estimator.cost(), .use_index_hints = estimator.use_index_hints()};
}

}  // namespace memgraph::query::plan
