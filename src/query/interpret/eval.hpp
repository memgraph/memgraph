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

#include <algorithm>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "query/auth_checker.hpp"
#include "query/common.hpp"
#include "query/context.hpp"
#include "query/db_accessor.hpp"
#include "query/exceptions.hpp"
#include "query/frontend/ast/query/label_term.hpp"
#include "query/frontend/semantic/symbol_table.hpp"
#include "query/interpret/awesome_memgraph_functions.hpp"
#include "query/interpret/frame.hpp"
#include "query/interpret/property_as_value.hpp"
#include "query/relations/comparability.hpp"
#include "query/relations/equality.hpp"
#include "query/typed_value.hpp"
#include "spdlog/spdlog.h"
#include "storage/v2/name_id_mapper.hpp"
#include "storage/v2/point.hpp"
#include "storage/v2/storage_mode.hpp"
#include "utils/frame_change_id.hpp"
#include "utils/logging.hpp"
#include "utils/variant_helpers.hpp"

namespace memgraph::query {

class AstStorage;

inline constexpr std::string_view kNotALabelName = "A dynamic label must be a STRING or a LIST of STRINGs, got";
inline constexpr std::string_view kNullLabelName = "A dynamic label must be a STRING or a LIST of STRINGs, got null.";
inline constexpr std::string_view kEmptyLabelName = "A dynamic label must not be empty.";

/// Each dynamic label leaf whose names are a literal, a parameter or a list literal of those, all valid STRINGs.
/// A name no label had at resolution is kept as a name: a later clause may create it.
struct ConstantDynamicLabels {
  struct Name {
    std::string name;
    std::optional<storage::LabelId> label;
  };

  struct Leaf {
    const Expression *expression;
    std::vector<Name> names;
  };

  std::vector<Leaf> leaves;  // sorted by expression
  // A missed name stays missing while the mapper starts no insert after the resolution read it.
  const storage::NameIdMapper *mapper{nullptr};
  uint64_t finished_inserts{0};

  bool MissStillHolds() const { return mapper->NoInsertStartedSince(finished_inserts); }

  const std::vector<Name> *Find(const Expression *expression) const {
    auto it = std::ranges::lower_bound(leaves, expression, std::less{}, &Leaf::expression);
    return it != leaves.end() && it->expression == expression ? &it->names : nullptr;
  }
};

/// The names a leaf holds on every row, or nullopt for one that reads the row or that the per-row check refuses.
std::optional<std::vector<std::string>> ConstantLabelNames(const Expression &expression, const Parameters &parameters);

/// Resolves the plan's constant dynamic label leaves once per execution; null when it has none. Interns nothing.
std::shared_ptr<const ConstantDynamicLabels> ResolveConstantDynamicLabels(const AstStorage &ast_storage,
                                                                          const Parameters &parameters,
                                                                          DbAccessor *dba);

/// Calls `fn` with each name a dynamic label value holds, or with nullopt for a null value. Any value that
/// cannot name a label raises at once. Reads and writes share it.
template <typename Fn>
void ForEachDynamicLabelName(const TypedValue &value, const Fn &fn) {
  if (value.IsNull()) {
    fn(std::optional<std::string_view>{});
  } else if (value.IsString()) {
    fn(std::optional<std::string_view>{value.ValueString()});
  } else if (value.IsList()) {
    for (const auto &item : value.ValueList()) {
      if (!item.IsString()) {
        throw QueryRuntimeException("{} a LIST holding {}.", kNotALabelName, item.type());
      }
      fn(std::optional<std::string_view>{item.ValueString()});
    }
  } else {
    throw QueryRuntimeException("{} {}.", kNotALabelName, value.type());
  }
}

/// Test a label term against one vertex the caller fetched once: `has_label` answers for a label, `has_any_label`
/// for the `%` wildcard and `has_dynamic` for a label named by an expression.
template <typename HasLabel, typename HasAnyLabel, typename HasDynamic>
bool EvalLabelTerm(const LabelTerm &term, const HasLabel &has_label, const HasAnyLabel &has_any_label,
                   const HasDynamic &has_dynamic) {
  auto holds = [&](const LabelTerm &operand) { return EvalLabelTerm(operand, has_label, has_any_label, has_dynamic); };
  return std::visit(
      utils::Overloaded{
          [&](const LabelTerm::Label &leaf) -> bool { return has_label(leaf.label); },
          [&](const LabelTerm::Dynamic &leaf) -> bool { return has_dynamic(leaf); },
          [&](const LabelTerm::Wildcard &) -> bool { return has_any_label(); },
          [&](const LabelTerm::Not &negation) -> bool { return !holds(*negation.operand); },
          // An `And` with no operands comes from a `$param` bound to an empty list, and holds.
          [&](const LabelTerm::And &conjunction) -> bool { return std::ranges::all_of(conjunction.operands, holds); },
          [&](const LabelTerm::Or &disjunction) -> bool { return std::ranges::any_of(disjunction.operands, holds); },
      },
      term.node);
}

/// Throws the query error for a vertex whose labels could not be read. Kept out of line: the per-row label
/// test only calls it on failure.
[[noreturn, gnu::cold, gnu::noinline]] inline void ThrowLabelReadError(storage::Error error) {
  switch (error) {
    case storage::Error::DELETED_OBJECT:
      throw QueryRuntimeException("Trying to access labels on a deleted node.");
    case storage::Error::NONEXISTENT_OBJECT:
      throw QueryRuntimeException("Trying to access labels from a node that doesn't exist.");
    case storage::Error::SERIALIZATION_ERROR:
    case storage::Error::VERTEX_HAS_EDGES:
    case storage::Error::PROPERTIES_DISABLED:
      throw QueryRuntimeException("Unexpected error when accessing labels.");
  }
  LOG_FATAL("Unexpected storage::Error");
}

/// Throws the query error for a record whose property could not be read. Kept out of line for the
/// same reason as the labels above: a read calls it only on failure.
[[noreturn, gnu::cold, gnu::noinline]] inline void ThrowPropertyReadError(storage::Error error) {
  switch (error) {
    case storage::Error::DELETED_OBJECT:
      throw QueryRuntimeException("Trying to get a property from a deleted object.");
    case storage::Error::NONEXISTENT_OBJECT:
      throw QueryRuntimeException("Trying to get a property from an object that doesn't exist.");
    case storage::Error::SERIALIZATION_ERROR:
    case storage::Error::VERTEX_HAS_EDGES:
    case storage::Error::PROPERTIES_DISABLED:
      throw QueryRuntimeException("Unexpected error when getting a property.");
  }
  LOG_FATAL("Unexpected storage::Error");
}

class VirtualNode;
class VirtualEdge;

class FineGrainedAuthChecker;

struct SelectedFunction {
  std::variant<const func_impl *, user_func> impl;

  TypedValue operator()(const TypedValue *args, int64_t n, const FunctionContext &fctx) const {
    return std::visit(utils::Overloaded{[&](const func_impl *f) { return (*f)(args, n, fctx); },
                                        [&](const user_func &u) { return u.first(args, n, fctx); }},
                      impl);
  }
};

inline SelectedFunction SelectFunctionImpl(const Function &function, const EvaluationContext &ctx) {
  if (!function.is_user_defined_) {
    return {&function.function_};
  }
  const auto &resolved = ctx.resolved_user_functions;
  if (resolved && function.user_function_id_ >= 0) {
    const auto slot = static_cast<size_t>(function.user_function_id_);
    if (slot >= resolved->functions.size()) [[unlikely]] {
      // The plan's AstStorage is not the one these Function nodes were indexed into, so some
      // clone path failed to carry user_functions_ across. Fail the query, not the process.
      throw QueryRuntimeException("Function '{}' resolved to slot {}, outside a table of {} resolved functions.",
                                  function.function_name_,
                                  function.user_function_id_,
                                  resolved->functions.size());
    }
    return {&resolved->functions[slot].first};
  }
  return {ResolveUserFunction(function.function_name_)};
}

class ReferenceExpressionEvaluator : public ExpressionVisitor<TypedValue const *> {
 public:
  ReferenceExpressionEvaluator(Frame *frame, const EvaluationContext *ctx) : frame_(frame), ctx_(ctx) {}

  using ExpressionVisitor::Visit;

  utils::MemoryResource *GetMemoryResource() const { return ctx_->memory; }

#define UNSUCCESSFUL_VISIT(expr_name) \
  TypedValue const *Visit(expr_name &expr) override { return nullptr; }

  TypedValue const *Visit(Identifier &ident) override { return &frame_->elems().at(ident.symbol_pos_); }

  UNSUCCESSFUL_VISIT(NamedExpression);
  UNSUCCESSFUL_VISIT(OrOperator);
  UNSUCCESSFUL_VISIT(XorOperator);
  UNSUCCESSFUL_VISIT(AdditionOperator);
  UNSUCCESSFUL_VISIT(SubtractionOperator);
  UNSUCCESSFUL_VISIT(MultiplicationOperator);
  UNSUCCESSFUL_VISIT(DivisionOperator);
  UNSUCCESSFUL_VISIT(ModOperator);
  UNSUCCESSFUL_VISIT(ExponentiationOperator);
  UNSUCCESSFUL_VISIT(NotEqualOperator);
  UNSUCCESSFUL_VISIT(EqualOperator);
  UNSUCCESSFUL_VISIT(LessOperator);
  UNSUCCESSFUL_VISIT(GreaterOperator);
  UNSUCCESSFUL_VISIT(LessEqualOperator);
  UNSUCCESSFUL_VISIT(GreaterEqualOperator);
  UNSUCCESSFUL_VISIT(RangeOperator);

  UNSUCCESSFUL_VISIT(NotOperator);
  UNSUCCESSFUL_VISIT(UnaryPlusOperator);
  UNSUCCESSFUL_VISIT(UnaryMinusOperator);

  UNSUCCESSFUL_VISIT(AndOperator);
  UNSUCCESSFUL_VISIT(IfOperator);
  UNSUCCESSFUL_VISIT(InListOperator);

  UNSUCCESSFUL_VISIT(SubscriptOperator);

  UNSUCCESSFUL_VISIT(ListSlicingOperator);
  UNSUCCESSFUL_VISIT(IsNullOperator);
  UNSUCCESSFUL_VISIT(PropertyLookup);
  UNSUCCESSFUL_VISIT(AllPropertiesLookup);
  UNSUCCESSFUL_VISIT(LabelsTest);
  UNSUCCESSFUL_VISIT(EdgeTypesTest);

  UNSUCCESSFUL_VISIT(PrimitiveLiteral);
  UNSUCCESSFUL_VISIT(ListLiteral);
  UNSUCCESSFUL_VISIT(MapLiteral);
  UNSUCCESSFUL_VISIT(MapProjectionLiteral);
  UNSUCCESSFUL_VISIT(Aggregation);
  UNSUCCESSFUL_VISIT(Coalesce);
  UNSUCCESSFUL_VISIT(Function);
  UNSUCCESSFUL_VISIT(Reduce);
  UNSUCCESSFUL_VISIT(Extract);
  UNSUCCESSFUL_VISIT(All);
  UNSUCCESSFUL_VISIT(Single);
  UNSUCCESSFUL_VISIT(Any);
  UNSUCCESSFUL_VISIT(None);
  UNSUCCESSFUL_VISIT(ListComprehension);
  UNSUCCESSFUL_VISIT(ParameterLookup);
  UNSUCCESSFUL_VISIT(RegexMatch);
  UNSUCCESSFUL_VISIT(SubqueryExpression);
  UNSUCCESSFUL_VISIT(PatternComprehension);
  UNSUCCESSFUL_VISIT(EnumValueAccess);

#undef UNSUCCESSFUL_VISIT

 private:
  Frame *frame_;
  const EvaluationContext *ctx_;
};

#define UNARY_OPERATOR_VISITOR(OP_NODE, CPP_OP, CYPHER_OP)                              \
  TypedValue Visit(OP_NODE &op) override {                                              \
    auto val = op.expression_->Accept(*this);                                           \
    try {                                                                               \
      return CPP_OP val;                                                                \
    } catch (const TypedValueException &) {                                             \
      throw QueryRuntimeException("Invalid type {} for '{}'.", val.type(), #CYPHER_OP); \
    }                                                                                   \
  }

class PrimitiveLiteralExpressionEvaluator : public ExpressionVisitor<TypedValue> {
 public:
  explicit PrimitiveLiteralExpressionEvaluator(EvaluationContext const &ctx, DbAccessor *dba = nullptr)
      : ctx_(&ctx), dba_(dba) {}

  using ExpressionVisitor::Visit;

  TypedValue Visit(PrimitiveLiteral &literal) override {
    // TODO: no need to evaluate constants, we can write it to frame in one
    // of the previous phases.
    return TypedValue(literal.value_, ctx_->memory);
  }

  TypedValue Visit(ParameterLookup &param_lookup) override {
    return TypedValue(ctx_->parameters.AtTokenPosition(param_lookup.token_position_), ctx_->memory);
  }

  TypedValue Visit(ListLiteral &list_literal) override {
    TypedValue::TVector result(ctx_->memory);
    result.reserve(list_literal.elements_.size());
    for (Expression *expr : list_literal.elements_) {
      result.emplace_back(expr ? expr->Accept(*this) : TypedValue(ctx_->memory));
    }
    return {std::move(result), ctx_->memory};
  }

  TypedValue Visit(MapLiteral &map_literal) override {
    TypedValue::TMap result(ctx_->memory);
    for (const auto &pair : map_literal.elements_) {
      result.emplace(TypedValue::TString(pair.first.name, ctx_->memory), pair.second->Accept(*this));
    }
    return {std::move(result), ctx_->memory};
  }

  TypedValue Visit(Function &function) override {
    if (!dba_) {
      throw QueryRuntimeException("Function evaluation requires a database accessor.");
    }
    FunctionContext function_ctx{.db_accessor = dba_,
                                 .memory = ctx_->memory,
                                 .timestamp = ctx_->timestamp,
                                 .counters = &ctx_->counters,
                                 .view = storage::View::OLD};
    TypedValue res(ctx_->memory);
    const SelectedFunction impl = SelectFunctionImpl(function, *ctx_);
    if (function.arguments_.size() <= 8) {
      utils::uninitialised_storage<std::array<TypedValue, 8>> arguments;
      auto constructed_count = 0;
      auto destroy_arguments = utils::OnScopeExit{[&] {
        for (size_t i = 0; i != constructed_count; ++i) {
          std::destroy_at(&(*arguments.as())[i]);
        }
      }};
      for (size_t i = 0; i != function.arguments_.size(); ++i) {
        std::construct_at(&(*arguments.as())[i], function.arguments_[i]->Accept(*this));
        ++constructed_count;
      }
      res = impl(arguments.as()->data(), static_cast<int64_t>(function.arguments_.size()), function_ctx);
    } else {
      TypedValue::TVector arguments(ctx_->memory);
      arguments.reserve(function.arguments_.size());
      for (const auto &argument : function.arguments_) {
        arguments.emplace_back(argument->Accept(*this));
      }
      res = impl(arguments.data(), static_cast<int64_t>(arguments.size()), function_ctx);
    }
    return res;
  }

#define INVALID_VISIT(expr_name)                                                                              \
  TypedValue Visit(expr_name & /*expr*/) override {                                                           \
    throw QueryRuntimeException("Expression of type {} is not supported here; use a literal or a parameter.", \
                                #expr_name);                                                                  \
  }

  INVALID_VISIT(NamedExpression)
  INVALID_VISIT(OrOperator)
  INVALID_VISIT(XorOperator)
  INVALID_VISIT(AndOperator)
  INVALID_VISIT(NotOperator)
  INVALID_VISIT(AdditionOperator)
  INVALID_VISIT(SubtractionOperator)
  INVALID_VISIT(MultiplicationOperator)
  INVALID_VISIT(DivisionOperator)
  INVALID_VISIT(ModOperator)
  INVALID_VISIT(ExponentiationOperator)
  INVALID_VISIT(NotEqualOperator)
  INVALID_VISIT(EqualOperator)
  INVALID_VISIT(LessOperator)
  INVALID_VISIT(GreaterOperator)
  INVALID_VISIT(LessEqualOperator)
  INVALID_VISIT(GreaterEqualOperator)
  INVALID_VISIT(RangeOperator)
  INVALID_VISIT(InListOperator)
  INVALID_VISIT(SubscriptOperator)
  INVALID_VISIT(ListSlicingOperator)
  INVALID_VISIT(IfOperator)
  UNARY_OPERATOR_VISITOR(UnaryPlusOperator, +, +);
  UNARY_OPERATOR_VISITOR(UnaryMinusOperator, -, -);
  INVALID_VISIT(IsNullOperator)
  INVALID_VISIT(MapProjectionLiteral)
  INVALID_VISIT(PropertyLookup)
  INVALID_VISIT(AllPropertiesLookup)
  INVALID_VISIT(LabelsTest)
  INVALID_VISIT(EdgeTypesTest)
  INVALID_VISIT(Aggregation)
  INVALID_VISIT(Reduce)
  INVALID_VISIT(Coalesce)
  INVALID_VISIT(Extract)
  INVALID_VISIT(All)
  INVALID_VISIT(Single)
  INVALID_VISIT(Any)
  INVALID_VISIT(None)
  INVALID_VISIT(ListComprehension)
  INVALID_VISIT(Identifier)
  INVALID_VISIT(RegexMatch)
  INVALID_VISIT(SubqueryExpression)
  INVALID_VISIT(PatternComprehension)
  INVALID_VISIT(EnumValueAccess)

#undef INVALID_VISIT
 private:
  EvaluationContext const *ctx_;
  DbAccessor *dba_;
};

class ExpressionEvaluator : public ExpressionVisitor<TypedValue> {
 public:
  ExpressionEvaluator(Frame *frame, ExecutionContext const &context, storage::View view,
                      FrameChangeCollector *frame_change_collector = nullptr, int64_t const *hops_counter = nullptr)
      : frame_(frame),
        symbol_table_(&context.symbol_table),
        ctx_(&context.evaluation_context),
        dba_(context.db_accessor),
        view_(view),
        frame_change_collector_(frame_change_collector),
        hops_counter_(hops_counter),
        user_or_role_(context.user_or_role.get()),
        triggering_user_(context.triggering_user.get())
#ifdef MG_ENTERPRISE
        ,
        auth_checker_(context.auth_checker),
        // Whether any property is restricted is fixed for the query, so every property read can be
        // waved through on one flag instead of asking the checker again.
        property_restrictions_(auth_checker_ != nullptr && auth_checker_->HasPropertyRestrictions())
#endif
  {
  }

  using ExpressionVisitor<TypedValue>::Visit;

  utils::MemoryResource *GetMemoryResource() const { return ctx_->memory; }

  /// A query that opened no storage transaction evaluates with no accessor. No vertex, edge or path can
  /// exist in one, since those come from a scan, an expand, or a procedure holding a graph, so the sites
  /// below are unreachable rather than merely unused. They check instead of relying on that.
  void RequireAccessor(std::string_view what) const {
    if (dba_ == nullptr) [[unlikely]] {
      throw QueryRuntimeException("{} requires a database accessor.", what);
    }
  }

  storage::NameIdMapper *GetNameIdMapper() const {
    RequireAccessor("Resolving a name");
    return dba_->GetStorageAccessor()->GetNameIdMapper();
  }

  int64_t GetHopsCounter() { return hops_counter_ != nullptr ? *hops_counter_ : 0; }

  TypedValue Visit(NamedExpression &named_expression) override {
    const auto &symbol = symbol_table_->at(named_expression);
    auto value = named_expression.expression_->Accept(*this);
    frame_writer_.WriteAt(symbol, value);
    return value;  // NRVO
  }

  TypedValue Visit(Identifier &ident) override {
    return TypedValue(frame_->elems().at(ident.symbol_pos_), ctx_->memory);
  }

#define BINARY_OPERATOR_VISITOR(OP_NODE, CPP_OP, CYPHER_OP)                                                    \
  TypedValue Visit(OP_NODE &op) override {                                                                     \
    auto val1 = op.expression1_->Accept(*this);                                                                \
    auto val2 = op.expression2_->Accept(*this);                                                                \
    try {                                                                                                      \
      return val1 CPP_OP val2;                                                                                 \
    } catch (const TypedValueException &) {                                                                    \
      throw QueryRuntimeException("Invalid types: {} and {} for '{}'.", val1.type(), val2.type(), #CYPHER_OP); \
    }                                                                                                          \
  }

  BINARY_OPERATOR_VISITOR(XorOperator, ^, XOR);
  BINARY_OPERATOR_VISITOR(AdditionOperator, +, +);
  BINARY_OPERATOR_VISITOR(SubtractionOperator, -, -);
  BINARY_OPERATOR_VISITOR(MultiplicationOperator, *, *);
  BINARY_OPERATOR_VISITOR(DivisionOperator, /, /);
  BINARY_OPERATOR_VISITOR(ModOperator, %, %);

  BINARY_OPERATOR_VISITOR(NotEqualOperator, !=, <>);
  BINARY_OPERATOR_VISITOR(EqualOperator, ==, =);
  BINARY_OPERATOR_VISITOR(LessOperator, <, <);
  BINARY_OPERATOR_VISITOR(GreaterOperator, >, >);
  BINARY_OPERATOR_VISITOR(LessEqualOperator, <=, <=);
  BINARY_OPERATOR_VISITOR(GreaterEqualOperator, >=, >=);

  UNARY_OPERATOR_VISITOR(NotOperator, !, NOT);
  UNARY_OPERATOR_VISITOR(UnaryPlusOperator, +, +);
  UNARY_OPERATOR_VISITOR(UnaryMinusOperator, -, -);

#undef BINARY_OPERATOR_VISITOR
#undef UNARY_OPERATOR_VISITOR

  TypedValue Visit(RangeOperator &op) override {
    return op.expression1_->Accept(*this) && op.expression2_->Accept(*this);
  }

  TypedValue Visit(AndOperator &op) override {
    auto value1 = op.expression1_->Accept(*this);
    if (value1.IsBool() && !value1.ValueBool()) {
      // If first expression is false, don't evaluate the second one.
      return value1;
    }
    auto value2 = op.expression2_->Accept(*this);
    try {
      return value1 && value2;
    } catch (const TypedValueException &) {
      throw QueryRuntimeException("Invalid types: {} and {} for AND.", value1.type(), value2.type());
    }
  }

  TypedValue Visit(OrOperator &op) override {
    auto value1 = op.expression1_->Accept(*this);
    if (value1.IsBool() && value1.ValueBool()) {
      // If first expression is true, don't evaluate the second one.
      return value1;
    }
    auto value2 = op.expression2_->Accept(*this);
    try {
      return value1 || value2;
    } catch (const TypedValueException &) {
      throw QueryRuntimeException("Invalid types: {} and {} for OR.", value1.type(), value2.type());
    }
  }

  TypedValue Visit(ExponentiationOperator &op) override {
    auto value1 = op.expression1_->Accept(*this);
    auto value2 = op.expression2_->Accept(*this);
    try {
      return pow(value1, value2);
    } catch (const TypedValueException &) {
      throw QueryRuntimeException("Invalid types: {} and {} for ^.", value1.type(), value2.type());
    }
  }

  TypedValue Visit(IfOperator &if_operator) override {
    auto condition = if_operator.condition_->Accept(*this);
    if (condition.IsNull()) {
      return if_operator.else_expression_->Accept(*this);
    }
    if (condition.type() != TypedValue::Type::Bool) {
      // At the moment IfOperator is used only in CASE construct.
      throw QueryRuntimeException("CASE expected boolean expression, got {}.", condition.type());
    }
    if (condition.ValueBool()) {
      return if_operator.then_expression_->Accept(*this);
    }
    return if_operator.else_expression_->Accept(*this);
  }

  TypedValue Visit(InListOperator &in_list) override {
    auto literal = in_list.expression1_->Accept(*this);

    auto get_list_literal = [this, &in_list]() -> TypedValue {
      ReferenceExpressionEvaluator reference_expression_evaluator{frame_, ctx_};
      auto *list_ptr = in_list.expression2_->Accept(reference_expression_evaluator);
      if (nullptr == list_ptr) {
        return in_list.expression2_->Accept(*this);
      }
      return *list_ptr;
    };

    auto do_list_literal_checks = [this, &literal](const TypedValue &list) -> std::optional<TypedValue> {
      if (list.IsNull()) {
        return TypedValue(ctx_->memory);
      }
      // Exceptions have higher priority than returning nulls when list expression
      // is not null.
      if (!list.IsList()) {
        throw QueryRuntimeException("IN expected a list, got {}.", list.type());
      }
      const auto &list_value = list.ValueList();

      // If literal is NULL there is no need to try to compare it with every
      // element in the list since result of every comparison will be NULL. There
      // is one special case that we must test explicitly: if list is empty then
      // result is false since no comparison will be performed.
      if (list_value.empty()) return TypedValue(false, ctx_->memory);
      if (literal.IsNull()) return TypedValue(ctx_->memory);
      return {};
    };

    if (frame_change_collector_) {
      const auto cached_id = memgraph::utils::GetFrameChangeId(in_list);
      if (frame_change_collector_->IsInlistKeyTracked(cached_id)) {
        auto cached_value_ref = frame_change_collector_->TryGetInlistCachedValue(cached_id);
        if (!cached_value_ref) {
          // Check only first time if everything is okay, later when we use
          // cache there is no need to check again as we did check first time
          const auto list = get_list_literal();
          if (auto preoperational_checks = do_list_literal_checks(list)) {
            return std::move(*preoperational_checks);
          }
          auto &cached_value = frame_change_collector_->GetInlistCachedValue(cached_id);
          // Don't move here because we don't want to remove the element from the frame
          cached_value.SetValue(list);
          cached_value_ref = std::cref(cached_value);
        }
        const auto &cached_value = cached_value_ref->get();

        // A lookup in the set answers by equivalence, so it stands in for the loop below only
        // where the set says equivalence and equality agree over its elements. The sought value
        // is the caller's half of that: equality answers Null against anything holding one, and
        // a miss here could only report false. A NaN needs no such check, because equality
        // answers a pair holding one false, which is what a miss reports.
        if (cached_value.AnswersEquality() && !relations::equality::HoldsANull(literal)) {
          if (cached_value.Contains(literal)) {
            return TypedValue(true, ctx_->memory);
          }
          // A list holding a Null answers Null rather than false for anything not in it. That is
          // a property of the list, settled once when it was cached, rather than a second probe
          // on every row that misses, which on a filter is every row it keeps out.
          if (cached_value.HasNull()) {
            return TypedValue(ctx_->memory);
          }
          return TypedValue(false, ctx_->memory);
        }
        // The set cannot answer for this pair, so the general comparison below does.
      }
    }
    // When caching is not an option, we need to evaluate list literal every time
    // and do the checks
    const auto list = get_list_literal();
    auto preoperational_checks = do_list_literal_checks(list);
    if (preoperational_checks) {
      return std::move(*preoperational_checks);
    }

    const auto &list_value = list.ValueList();
    auto has_null = false;
    for (const auto &element : list_value) {
      auto result = literal == element;
      if (result.IsNull()) {
        has_null = true;
      } else if (result.ValueBool()) {
        return TypedValue(true, ctx_->memory);
      }
    }
    if (has_null) {
      return TypedValue(ctx_->memory);
    }
    return TypedValue(false, ctx_->memory);
  }

  TypedValue Visit(SubscriptOperator &list_indexing) override {
    ReferenceExpressionEvaluator referenceExpressionEvaluator(frame_, ctx_);

    TypedValue const *lhs_ptr = list_indexing.expression1_->Accept(referenceExpressionEvaluator);
    TypedValue lhs;
    const auto referenced = nullptr != lhs_ptr;
    if (!referenced) {
      lhs = list_indexing.expression1_->Accept(*this);
      lhs_ptr = &lhs;
    }
    auto index = list_indexing.expression2_->Accept(*this);
    if (!lhs_ptr->IsList() && !lhs_ptr->IsMap() && !lhs_ptr->IsVertex() && !lhs_ptr->IsEdge() && !lhs_ptr->IsNull())
      throw QueryRuntimeException(
          "Expected a list, a map, a node or an edge to index with '[]', got "
          "{}.",
          lhs_ptr->type());
    if (lhs_ptr->IsNull() || index.IsNull()) return TypedValue(ctx_->memory);
    if (lhs_ptr->IsList()) {
      if (!index.IsInt()) throw QueryRuntimeException("Expected an integer as a list index, got {}.", index.type());
      auto index_int = index.ValueInt();
      auto &list = lhs_ptr->ValueList();
      if (index_int < 0) {
        index_int += static_cast<int64_t>(list.size());
      }
      if (index_int >= static_cast<int64_t>(list.size()) || index_int < 0) return TypedValue(ctx_->memory);
      return referenced ? TypedValue(list[index_int], ctx_->memory)
                        : TypedValue(std::move(list[index_int]), ctx_->memory);
    }

    if (lhs_ptr->IsMap()) {
      if (!index.IsString()) throw QueryRuntimeException("Expected a string as a map index, got {}.", index.type());
      // NOTE: Take non-const reference to map, so that we can move out the
      // looked-up element as the result.
      auto &map = lhs_ptr->ValueMap();
      auto found = map.find(index.ValueString());
      if (found == map.end()) return TypedValue(ctx_->memory);
      return referenced ? TypedValue(found->second, ctx_->memory) : TypedValue(std::move(found->second), ctx_->memory);
    }

    if (lhs_ptr->IsVertex()) {
      if (!index.IsString()) throw QueryRuntimeException("Expected a string as a property name, got {}.", index.type());
      const auto &vertex = lhs_ptr->ValueVertex();
      if (ctx_->compact_property_values) return LazyPropertyValue(vertex, index.ValueString());
      return {GetProperty(vertex, index.ValueString()), GetNameIdMapper(), ctx_->memory};
    }

    if (lhs_ptr->IsEdge()) {
      if (!index.IsString()) throw QueryRuntimeException("Expected a string as a property name, got {}.", index.type());
      const auto &edge = lhs_ptr->ValueEdge();
      if (ctx_->compact_property_values) return LazyPropertyValue(edge, index.ValueString());
      return {GetProperty(edge, index.ValueString()), GetNameIdMapper(), ctx_->memory};
    };

    // lhs is Null
    return TypedValue(ctx_->memory);
  }

  TypedValue Visit(ListSlicingOperator &op) override {
    // If some type is null we can't return null, because throwing exception
    // on illegal type has higher priority.
    auto is_null = false;
    auto get_bound = [&](Expression *bound_expr, int64_t default_value) {
      if (bound_expr) {
        auto bound = bound_expr->Accept(*this);
        if (bound.type() == TypedValue::Type::Null) {
          is_null = true;
        } else if (bound.type() != TypedValue::Type::Int) {
          throw QueryRuntimeException("Expected an integer for a bound in list slicing, got {}.", bound.type());
        }
        return bound;
      }
      return TypedValue(default_value, ctx_->memory);
    };
    auto _upper_bound = get_bound(op.upper_bound_, std::numeric_limits<int64_t>::max());
    auto _lower_bound = get_bound(op.lower_bound_, 0);

    auto _list = op.list_->Accept(*this);
    if (_list.type() == TypedValue::Type::Null) {
      is_null = true;
    } else if (!_list.IsList()) {
      throw QueryRuntimeException("Expected a list to slice, got {}.", _list.type());
    }

    if (is_null) {
      return TypedValue(ctx_->memory);
    }
    const auto &list = _list.ValueList();
    auto normalise_bound = [&](int64_t bound) {
      if (bound < 0) {
        bound = static_cast<int64_t>(list.size()) + bound;
      }
      return std::max(static_cast<int64_t>(0), std::min(bound, static_cast<int64_t>(list.size())));
    };
    auto lower_bound = normalise_bound(_lower_bound.ValueInt());
    auto upper_bound = normalise_bound(_upper_bound.ValueInt());
    if (upper_bound <= lower_bound) {
      return TypedValue(TypedValue::TVector(ctx_->memory), ctx_->memory);
    }
    return TypedValue(TypedValue::TVector(list.begin() + lower_bound, list.begin() + upper_bound, ctx_->memory));
  }

  TypedValue Visit(IsNullOperator &is_null) override {
    auto value = is_null.expression_->Accept(*this);
    return TypedValue(value.IsNull(), ctx_->memory);
  }

  TypedValue Visit(PropertyLookup &property_lookup) override;

  TypedValue Visit(AllPropertiesLookup &all_properties_lookup) override;

  TypedValue Visit(LabelsTest &labels_test) override {
    auto expression_result = labels_test.expression_->Accept(*this);
    switch (expression_result.type()) {
      case TypedValue::Type::Null:
        return TypedValue(ctx_->memory);
      case TypedValue::Type::Vertex: {
        const auto &vertex = expression_result.ValueVertex();
        if (const auto *term = labels_test.Term()) {
          // The closures are built here only: the plain labels below call the helpers directly, so their rows
          // do not store captures to the stack for EvalLabelTerm to read.
          return TypedValue(EvalLabelTerm(
                                *term,
                                [&](const LabelIx &label) { return HasLabel(vertex, label); },
                                [&] { return HasAnyLabel(vertex); },
                                [&](const LabelTerm::Dynamic &leaf) { return HasDynamicLabels(vertex, leaf); }),
                            ctx_->memory);
        }
        const auto &cnf = *labels_test.Cnf();
        for (const auto &label : cnf.labels) {
          if (!HasLabel(vertex, label)) {
            return TypedValue(false, ctx_->memory);
          }
        }
        for (const auto &or_labels_pattern : cnf.or_labels) {
          if (!std::ranges::any_of(or_labels_pattern, [&](const LabelIx &label) { return HasLabel(vertex, label); })) {
            return TypedValue(false, ctx_->memory);
          }
        }
        return TypedValue(true, ctx_->memory);
      }
      default:
        // Labels are not what the reader got wrong when the test names none.
        if (labels_test.IsNodeTest()) {
          if (const auto *identifier = utils::Downcast<Identifier>(labels_test.expression_)) {
            throw QueryRuntimeException(
                "Expected a node for '{}', but got {}.", identifier->name_, expression_result.type());
          }
          throw QueryRuntimeException("Expected a node, but got {}.", expression_result.type());
        }
        throw QueryRuntimeException("Only nodes have labels.");
    }
  }

  TypedValue Visit(EdgeTypesTest &edgetype_test) override {
    if (edgetype_test.valid_edgetypes_.empty()) {
      return TypedValue(true, ctx_->memory);
    }
    DMG_ASSERT(edgetype_test.expression_, "expression_ should not be null");
    switch (auto expression_result = edgetype_test.expression_->Accept(*this); expression_result.type()) {
      case TypedValue::Type::Null:
        return TypedValue(ctx_->memory);
      case TypedValue::Type::Edge: {
        const auto edge_type = expression_result.ValueEdge().EdgeType();
        const auto is_valid = std::ranges::any_of(
            edgetype_test.valid_edgetypes_,
            [=](const storage::EdgeTypeId et_id) { return edge_type == et_id; },
            [&](EdgeTypeIx const &et) { return GetEdgeType(et); });
        return TypedValue(is_valid, ctx_->memory);
      }
      default:
        throw QueryRuntimeException("Only edges have an edgetype.");
    }
  }

  TypedValue Visit(PrimitiveLiteral &literal) override {
    // TODO: no need to evaluate constants, we can write it to frame in one
    // of the previous phases.
    return TypedValue(literal.value_, ctx_->memory);
  }

  TypedValue Visit(ListLiteral &literal) override {
    TypedValue::TVector result(ctx_->memory);
    result.reserve(literal.elements_.size());
    for (const auto &expression : literal.elements_) result.emplace_back(expression->Accept(*this));
    return TypedValue(std::move(result), ctx_->memory);
  }

  TypedValue Visit(MapLiteral &literal) override {
    TypedValue::TMap result(ctx_->memory);
    for (const auto &pair : literal.elements_) {
      result.emplace(TypedValue::TString(pair.first.name, ctx_->memory), pair.second->Accept(*this));
    }

    return TypedValue(std::move(result), ctx_->memory);
  }

  TypedValue Visit(MapProjectionLiteral &literal) override {
    constexpr std::string_view kAllPropertiesSelector{"*"};

    TypedValue::TMap result(ctx_->memory);
    TypedValue::TMap all_properties_lookup(ctx_->memory);

    auto map_variable = literal.map_variable_->Accept(*this);
    if (map_variable.IsNull()) {
      return TypedValue(ctx_->memory);
    }

    for (const auto &[property_key, property_value] : literal.elements_) {
      if (property_key.name == kAllPropertiesSelector.data()) {
        auto maybe_all_properties_lookup = property_value->Accept(*this);

        if (maybe_all_properties_lookup.type() != TypedValue::Type::Map) {
          LOG_FATAL("Expected a map from AllPropertiesLookup, got {}.", maybe_all_properties_lookup.type());
        }

        all_properties_lookup = std::move(maybe_all_properties_lookup.ValueMap());
        continue;
      }

      result.emplace(TypedValue::TString(property_key.name, ctx_->memory), property_value->Accept(*this));
    }

    if (!all_properties_lookup.empty()) result.merge(all_properties_lookup);

    return TypedValue(std::move(result), ctx_->memory);
  }

  TypedValue Visit(Aggregation &aggregation) override {
    return TypedValue(frame_->at(symbol_table_->at(aggregation)), ctx_->memory);
  }

  TypedValue Visit(Coalesce &coalesce) override {
    auto &exprs = coalesce.expressions_;

    if (exprs.size() == 0) {
      throw QueryRuntimeException("'coalesce' requires at least one argument.");
    }

    for (auto &expr : exprs) {
      TypedValue val(expr->Accept(*this), ctx_->memory);
      if (!val.IsNull()) {
        return val;
      }
    }

    return TypedValue(ctx_->memory);
  }

  TypedValue Visit(Function &function) override {
    // Implementations receive the accessor and are free to use it, so none may run without one.
    if (dba_ == nullptr) [[unlikely]] {
      throw QueryRuntimeException("Function '{}' cannot be evaluated without a database accessor.",
                                  function.function_name_);
    }
    FunctionContext function_ctx{.db_accessor = dba_,
                                 .memory = ctx_->memory,
                                 .timestamp = ctx_->timestamp,
                                 .counters = &ctx_->counters,
                                 .view = view_,
                                 .hops_counter = GetHopsCounter(),
                                 .user_or_role = user_or_role_,
                                 .triggering_user = triggering_user_,
#ifdef MG_ENTERPRISE
                                 .auth_checker = auth_checker_,
#else
                                 .auth_checker = nullptr,
#endif
                                 .compact_property_values = ctx_->compact_property_values};
    bool is_transactional = storage::IsTransactional(dba_->GetStorageMode());
    TypedValue res(ctx_->memory);
    const SelectedFunction impl = SelectFunctionImpl(function, *ctx_);
    // Stack allocate evaluated arguments when there's a small number of them.
    if (function.arguments_.size() <= 8) {
      utils::uninitialised_storage<std::array<TypedValue, 8>> arguments;
      auto constructed_count = 0;
      auto destroy_arguments = utils::OnScopeExit{[&] {
        for (size_t i = 0; i != constructed_count; ++i) {
          std::destroy_at(&(*arguments.as())[i]);
        }
      }};
      for (size_t i = 0; i != function.arguments_.size(); ++i) {
        std::construct_at(&(*arguments.as())[i], function.arguments_[i]->Accept(*this));
        ++constructed_count;
      }

      res = impl(arguments.as()->data(), function.arguments_.size(), function_ctx);
    } else {
      TypedValue::TVector arguments(ctx_->memory);
      arguments.reserve(function.arguments_.size());
      for (const auto &argument : function.arguments_) {
        arguments.emplace_back(argument->Accept(*this));
      }
      res = impl(arguments.data(), arguments.size(), function_ctx);
    }
    MG_ASSERT(res.get_allocator().resource() == ctx_->memory);
    if (!is_transactional && res.ContainsDeleted()) [[unlikely]] {
      return TypedValue(ctx_->memory);
    }
    return res;
  }

  TypedValue Visit(Reduce &reduce) override {
    auto list_value = reduce.list_->Accept(*this);
    if (list_value.IsNull()) {
      return TypedValue(ctx_->memory);
    }
    if (!list_value.IsList()) {
      throw QueryRuntimeException("REDUCE expected a list, got {}.", list_value.type());
    }
    auto &list = list_value.ValueList();
    const auto &element_symbol = symbol_table_->at(*reduce.identifier_);
    const auto &accumulator_symbol = symbol_table_->at(*reduce.accumulator_);
    auto accumulator = reduce.initializer_->Accept(*this);
    for (auto &element : list) {
      // `accumulator` is reassigned below without being read again, so the frame can take it.
      frame_writer_.WriteAt(accumulator_symbol, std::move(accumulator));
      frame_writer_.WriteAt(element_symbol, std::move(element));
      accumulator = reduce.expression_->Accept(*this);
    }
    return accumulator;
  }

  TypedValue Visit(Extract &extract) override {
    auto list_value = extract.list_->Accept(*this);
    if (list_value.IsNull()) {
      return TypedValue(ctx_->memory);
    }
    if (!list_value.IsList()) {
      throw QueryRuntimeException("EXTRACT expected a list, got {}.", list_value.type());
    }
    auto &list = list_value.ValueList();
    const auto &element_symbol = symbol_table_->at(*extract.identifier_);
    TypedValue::TVector result(ctx_->memory);
    result.reserve(list.size());
    for (auto &element : list) {
      if (element.IsNull()) {
        result.emplace_back();
      } else {
        frame_writer_.WriteAt(element_symbol, std::move(element));
        result.emplace_back(extract.expression_->Accept(*this));
      }
    }
    return TypedValue(std::move(result), ctx_->memory);
  }

  TypedValue Visit(ListComprehension &list_comprehension) override {
    auto list_value = list_comprehension.list_->Accept(*this);
    if (list_value.IsNull()) {
      return TypedValue(ctx_->memory);
    }

    if (!list_value.IsList()) {
      throw QueryRuntimeException("List comprehension expected a list, got {}.", list_value.type());
    }

    const auto &list = list_value.ValueList();
    const auto &element_symbol = symbol_table_->at(*list_comprehension.identifier_);
    const bool needs_predicate = !!list_comprehension.where_;
    const bool has_transformation = !!list_comprehension.expression_;
    TypedValue::TVector result(ctx_->memory);
    result.reserve(list.size());

    for (const auto &element : list) {
      frame_writer_.WriteAt(element_symbol, element);
      if (!needs_predicate) {
        if (has_transformation) {
          result.emplace_back(list_comprehension.expression_->Accept(*this));
        } else {
          result.emplace_back(element);
        }
        continue;
      }

      auto predicate_result = list_comprehension.where_->expression_->Accept(*this);
      // This predicate filters rather than being folded into one answer the way
      // a quantifier's is, so an element whose predicate is NULL is left out and
      // the rest of the list still stands. NULL is the only value besides a
      // boolean a predicate may hold.
      if (predicate_result.IsNull()) {
        continue;
      }
      if (!predicate_result.IsBool()) {
        throw QueryRuntimeException("Predicate of a list comprehension must evaluate to boolean, got {}.",
                                    predicate_result.type());
      }
      if (predicate_result.ValueBool()) {
        if (has_transformation) {
          result.emplace_back(list_comprehension.expression_->Accept(*this));
        } else {
          result.emplace_back(element);
        }
      }
    }

    return TypedValue(std::move(result), ctx_->memory);
  }

  TypedValue Visit(SubqueryExpression &subquery) override {
    TypedValue const &frame_fold_value = frame_->at(symbol_table_->at(subquery));
    // Exactly one arm applies per node: a forced fold wrote the answer, a deferred one wrote the closure that computes
    // it. Past all four means neither operator ran and the slot was never written.
    if (frame_fold_value.IsBool()) {
      return TypedValue(frame_fold_value.ValueBool(), ctx_->memory);
    }
    if (frame_fold_value.IsInt()) {
      return TypedValue(frame_fold_value.ValueInt(), ctx_->memory);
    }
    if (frame_fold_value.IsList()) {
      return TypedValue(frame_fold_value.ValueList(), ctx_->memory);
    }
    if (!frame_fold_value.IsFunction()) [[unlikely]] {
      throw QueryRuntimeException(
          "Unexpected behavior: nothing evaluated this {}, so its frame slot holds {}. Please report the problem on "
          "GitHub issues",
          subquery.FoldName(),
          frame_fold_value.type());
    }
    TypedValue result(ctx_->memory);
    frame_fold_value.ValueFunction()(&result);
    return result;
  }

  TypedValue Visit(All &all) override {
    auto list_value = all.list_expression_->Accept(*this);
    if (list_value.IsNull()) {
      return TypedValue(ctx_->memory);
    }
    if (!list_value.IsList()) {
      throw QueryRuntimeException("ALL expected a list, got {}.", list_value.type());
    }
    auto &list = list_value.ValueList();
    const auto &symbol = symbol_table_->at(*all.identifier_);
    bool has_null_elements = false;
    bool has_value = false;
    bool const non_empty_list = !list.empty();
    for (auto &element : list) {
      frame_writer_.WriteAt(symbol, std::move(element));
      auto result = all.where_->expression_->Accept(*this);
      if (!result.IsNull() && result.type() != TypedValue::Type::Bool) {
        throw QueryRuntimeException("Predicate of ALL must evaluate to boolean, got {}.", result.type());
      }
      if (!result.IsNull()) {
        if (!result.ValueBool()) {
          return TypedValue(false, ctx_->memory);
        }
        has_value = true;
      } else {
        has_null_elements = true;
      }
    }
    if (non_empty_list && !has_value) {
      return TypedValue(ctx_->memory);
    } else if (has_null_elements) {
      return TypedValue(ctx_->memory);
    } else {
      return TypedValue(true, ctx_->memory);
    }
  }

  TypedValue Visit(Single &single) override {
    auto list_value = single.list_expression_->Accept(*this);
    if (list_value.IsNull()) {
      return TypedValue(ctx_->memory);
    }
    if (!list_value.IsList()) {
      throw QueryRuntimeException("SINGLE expected a list, got {}.", list_value.type());
    }
    auto &list = list_value.ValueList();
    const auto &symbol = symbol_table_->at(*single.identifier_);
    bool has_value = false;
    bool predicate_satisfied = false;
    bool has_null_elements = false;
    bool const non_empty_list = !list.empty();
    for (auto &element : list) {
      frame_writer_.WriteAt(symbol, std::move(element));
      auto result = single.where_->expression_->Accept(*this);
      if (!result.IsNull() && result.type() != TypedValue::Type::Bool) {
        throw QueryRuntimeException("Predicate of SINGLE must evaluate to boolean, got {}.", result.type());
      }
      if (result.type() == TypedValue::Type::Bool) {
        has_value = true;
      }
      if (result.IsNull()) {
        has_null_elements = true;
        continue;
      }
      if (!result.ValueBool()) {
        continue;
      }
      // Return false if more than one element satisfies the predicate.
      if (predicate_satisfied) {
        return TypedValue(false, ctx_->memory);
      } else {
        predicate_satisfied = true;
      }
    }
    if (non_empty_list && !has_value) {
      return TypedValue(ctx_->memory);
    } else if (has_null_elements) {
      // Two matches already returned false above, so at most one definite match
      // reached here and a null element could have been a second one.
      return TypedValue(ctx_->memory);
    } else {
      return TypedValue(predicate_satisfied, ctx_->memory);
    }
  }

  TypedValue Visit(Any &any) override {
    auto list_value = any.list_expression_->Accept(*this);
    if (list_value.IsNull()) {
      return TypedValue(ctx_->memory);
    }
    if (!list_value.IsList()) {
      throw QueryRuntimeException("ANY expected a list, got {}.", list_value.type());
    }
    auto &list = list_value.ValueList();
    const auto &symbol = symbol_table_->at(*any.identifier_);
    bool has_null_elements = false;
    bool has_value = false;
    bool const non_empty_list = !list.empty();
    for (auto &element : list) {
      frame_writer_.WriteAt(symbol, std::move(element));
      auto result = any.where_->expression_->Accept(*this);
      if (!result.IsNull() && result.type() != TypedValue::Type::Bool) {
        throw QueryRuntimeException("Predicate of ANY must evaluate to boolean, got {}.", result.type());
      }
      if (!result.IsNull()) {
        if (result.ValueBool()) {
          return TypedValue(true, ctx_->memory);
        }
        has_value = true;
      } else {
        has_null_elements = true;
      }
    }
    // Return Null if all elements are Null
    if (non_empty_list && !has_value) {
      return TypedValue(ctx_->memory);
    } else if (has_null_elements) {
      return TypedValue(ctx_->memory);
    } else {
      return TypedValue(false, ctx_->memory);
    }
  }

  TypedValue Visit(None &none) override {
    auto list_value = none.list_expression_->Accept(*this);
    if (list_value.IsNull()) {
      return TypedValue(ctx_->memory);
    }
    if (!list_value.IsList()) {
      throw QueryRuntimeException("NONE expected a list, got {}.", list_value.type());
    }
    auto &list = list_value.ValueList();
    const auto &symbol = symbol_table_->at(*none.identifier_);
    bool has_null_elements = false;
    bool has_value = false;
    const bool non_empty_element = !list.empty();
    for (auto &element : list) {
      frame_writer_.WriteAt(symbol, std::move(element));
      auto result = none.where_->expression_->Accept(*this);
      if (!result.IsNull() && result.type() != TypedValue::Type::Bool) {
        throw QueryRuntimeException("Predicate of NONE must evaluate to boolean, got {}.", result.type());
      }
      if (!result.IsNull()) {
        if (result.ValueBool()) {
          return TypedValue(false, ctx_->memory);
        }
        has_value = true;
      } else {
        has_null_elements = true;
      }
    }
    // Return Null if all elements are Null
    if (non_empty_element && !has_value) {
      return TypedValue(ctx_->memory);
    } else if (has_null_elements) {
      return TypedValue(ctx_->memory);
    } else {
      return TypedValue(true, ctx_->memory);
    }
  }

  TypedValue Visit(ParameterLookup &param_lookup) override {
    return TypedValue(ctx_->parameters.AtTokenPosition(param_lookup.token_position_), ctx_->memory);
  }

  TypedValue Visit(RegexMatch &regex_match) override;

  TypedValue Visit(PatternComprehension &pattern_comprehension) override {
    const TypedValue &frame_pattern_comprehension_value = frame_->at(symbol_table_->at(pattern_comprehension));
    if (!frame_pattern_comprehension_value.IsList()) [[unlikely]] {
      throw QueryRuntimeException(
          "Unexpected behavior: Pattern Comprehension expected a list, got {}. Please report the problem on GitHub "
          "issues",
          frame_pattern_comprehension_value.type());
    }
    return frame_pattern_comprehension_value;
  }

  TypedValue Visit(EnumValueAccess &enum_value_access) override {
    // Enums are storage state, so there is nothing to resolve against without an accessor.
    if (dba_ == nullptr) [[unlikely]] {
      throw QueryRuntimeException("Enum '{}' cannot be resolved without a database accessor.",
                                  enum_value_access.enum_name_);
    }
    auto maybe_enum = dba_->GetEnumValue(enum_value_access.enum_name_, enum_value_access.enum_value_);
    if (!maybe_enum) [[unlikely]] {
      throw QueryRuntimeException(
          "Enum value '{}' in enum '{}' not found.", enum_value_access.enum_value_, enum_value_access.enum_name_);
    }
    return TypedValue(*maybe_enum, ctx_->memory);
  }

#ifdef MG_ENTERPRISE
  bool IsPropertyAllowed(VertexAccessor const &accessor, storage::PropertyId prop) const {
    if (!property_restrictions_) [[likely]]
      return true;
    return PropertyReadAllowed(auth_checker_, accessor, view_, prop);
  }

  bool IsPropertyAllowed(EdgeAccessor const &accessor, storage::PropertyId prop) const {
    if (!property_restrictions_) [[likely]]
      return true;
    return PropertyReadAllowed(auth_checker_, accessor, prop);
  }
#else
  template <typename T>
    requires std::same_as<T, VertexAccessor> || std::same_as<T, EdgeAccessor>
  bool IsPropertyAllowed(T const &, storage::PropertyId) const {
    return true;
  }
#endif

  /// How a value read at this evaluator's view is to be handed back.
  PropertyValueContext ValueContext() {
    return PropertyValueContext{.view = view_, .names = GetNameIdMapper(), .memory = ctx_->memory};
  }

  /// The answer this evaluator's reads were given is only known while running, so it picks which
  /// rule to use rather than handing the answer along as a value.
  template <class TRecordAccessor, class TPropertyValue>
  TypedValue MakePropertyValue(const TRecordAccessor &record_accessor, storage::PropertyId prop_id,
                               TPropertyValue &&raw) {
    if (ctx_->compact_property_values) {
      return PropertyAsValue<storage::EmbeddingRead::Reference>(
          std::forward<TPropertyValue>(raw), record_accessor, prop_id, ValueContext());
    }
    return PropertyAsValue<storage::EmbeddingRead::Value>(
        std::forward<TPropertyValue>(raw), record_accessor, prop_id, ValueContext());
  }

  template <class TRecordAccessor>
  TypedValue LazyPropertyValue(const TRecordAccessor &record_accessor, const PropertyIx &prop) {
    auto raw = GetProperty<true>(record_accessor, prop);
    return MakePropertyValue(record_accessor, ctx_->properties[prop.ix], std::move(raw));
  }

  template <class TRecordAccessor>
  TypedValue LazyPropertyValue(const TRecordAccessor &record_accessor, const std::string_view name) {
    auto raw = GetProperty<true>(record_accessor, name);
    return MakePropertyValue(record_accessor, dba_->NameToProperty(name), std::move(raw));
  }

  template <bool kCompact, class TRecordAccessor>
  static auto ReadProperty(const TRecordAccessor &record_accessor, storage::View view, storage::PropertyId prop) {
    if constexpr (kCompact) {
      return record_accessor.GetPropertyCompact(view, prop);
    } else {
      return record_accessor.GetProperty(view, prop);
    }
  }

  template <bool kCompact = false, class TRecordAccessor>
  storage::PropertyValue GetProperty(const TRecordAccessor &record_accessor, const PropertyIx &prop) {
    RequireAccessor("Reading a property");
    if (!IsPropertyAllowed(record_accessor, ctx_->properties[prop.ix])) return storage::PropertyValue{};
    auto maybe_prop = ReadProperty<kCompact>(record_accessor, view_, ctx_->properties[prop.ix]);
    if (maybe_prop == std::unexpected{storage::Error::NONEXISTENT_OBJECT}) {
      // This is a very nasty and temporary hack in order to make MERGE work.
      // The old storage had the following logic when returning an `OLD` view:
      // `return old ? old : new`. That means that if the `OLD` view didn't
      // exist, it returned the NEW view. With this hack we simulate that
      // behavior.
      // TODO (mferencevic, teon.banek): Remove once MERGE is reimplemented.
      maybe_prop = ReadProperty<kCompact>(record_accessor, storage::View::NEW, ctx_->properties[prop.ix]);
    }
    if (!maybe_prop) ThrowPropertyReadError(maybe_prop.error());
    return *std::move(maybe_prop);
  }

  template <bool kCompact = false, class TRecordAccessor>
  storage::PropertyValue GetProperty(const TRecordAccessor &record_accessor, const std::string_view name) {
    RequireAccessor("Reading a property");
    auto prop_id = dba_->NameToProperty(name);
    if (!IsPropertyAllowed(record_accessor, prop_id)) return storage::PropertyValue{};
    auto maybe_prop = ReadProperty<kCompact>(record_accessor, view_, prop_id);
    if (maybe_prop == std::unexpected{storage::Error::NONEXISTENT_OBJECT}) {
      // This is a very nasty and temporary hack in order to make MERGE work.
      // The old storage had the following logic when returning an `OLD` view:
      // `return old ? old : new`. That means that if the `OLD` view didn't
      // exist, it returned the NEW view. With this hack we simulate that
      // behavior.
      // TODO (mferencevic, teon.banek): Remove once MERGE is reimplemented.
      maybe_prop = ReadProperty<kCompact>(record_accessor, view_, prop_id);
    }
    if (!maybe_prop) ThrowPropertyReadError(maybe_prop.error());
    return *maybe_prop;
  }

 private:
  template <class TRecordAccessor>
  std::map<storage::PropertyId, storage::PropertyValue> GetAllProperties(const TRecordAccessor &record_accessor) {
    // Reading an embedding as a reference leaves its coordinates in the index, and the caller wraps
    // each value it takes from here, so what this answers with never holds them itself.
    const auto read = [&](storage::View view) {
      return ctx_->compact_property_values ? record_accessor.PropertiesCompact(view) : record_accessor.Properties(view);
    };
    auto maybe_props = read(view_);
    if (maybe_props == std::unexpected{storage::Error::NONEXISTENT_OBJECT}) {
      // This is a very nasty and temporary hack in order to make MERGE work.
      // The old storage had the following logic when returning an `OLD` view:
      // `return old ? old : new`. That means that if the `OLD` view didn't
      // exist, it returned the NEW view. With this hack we simulate that
      // behavior.
      // TODO (mferencevic, teon.banek): Remove once MERGE is reimplemented.
      maybe_props = read(storage::View::NEW);
    }
    if (!maybe_props) {
      switch (maybe_props.error()) {
        case storage::Error::DELETED_OBJECT:
          throw QueryRuntimeException("Trying to get properties from a deleted object.");
        case storage::Error::NONEXISTENT_OBJECT:
          throw query::QueryRuntimeException("Trying to get properties from an object that doesn't exist.");
        case storage::Error::SERIALIZATION_ERROR:
        case storage::Error::VERTEX_HAS_EDGES:
        case storage::Error::PROPERTIES_DISABLED:
          throw QueryRuntimeException("Unexpected error when getting properties.");
      }
    }
#ifdef MG_ENTERPRISE
    auto &props = *maybe_props;
    for (auto &[prop_id, value] : props) {
      if (!IsPropertyAllowed(record_accessor, prop_id)) {
        value = storage::PropertyValue{};
      }
    }
#endif
    return *std::move(maybe_props);
  }

  storage::LabelId GetLabel(const LabelIx &label) const { return ctx_->labels[label.ix]; }

  // This is a very nasty and temporary hack in order to make MERGE work. The old storage had the following logic
  // when returning an `OLD` view: `return old ? old : new`. That means that if the `OLD` view didn't exist, it
  // returned the NEW view. With this hack we simulate that behavior.
  // TODO: Remove once MERGE is reimplemented.
  bool HasLabel(const VertexAccessor &vertex, storage::LabelId label) const {
    auto result = vertex.HasLabel(view_, label);
    if (result == std::unexpected{storage::Error::NONEXISTENT_OBJECT}) {
      result = vertex.HasLabel(storage::View::NEW, label);
    }
    if (!result) ThrowLabelReadError(result.error());
    return *result;
  }

  bool HasLabel(const VertexAccessor &vertex, const LabelIx &label) const { return HasLabel(vertex, GetLabel(label)); }

  /// Whether the vertex carries every label (`$()`, `$all`) or one label (`$any`) the leaf names on this row.
  /// Every name is checked before the answer; a name no label has is one no vertex carries, and is not interned.
  bool HasDynamicLabels(const VertexAccessor &vertex, const LabelTerm::Dynamic &leaf) {
    const bool all = leaf.RequiresEveryLabel();
    if (const auto *names =
            ctx_->constant_dynamic_labels ? ctx_->constant_dynamic_labels->Find(leaf.expression) : nullptr) {
      // Checked once per execution; a miss is looked up again once some clause may have created the name.
      for (const auto &[name, label] : *names) {
        const auto id =
            label || ctx_->constant_dynamic_labels->MissStillHolds() ? label : dba_->NameToLabelIfExists(name);
        if ((id && HasLabel(vertex, *id)) != all) return !all;
      }
      return all;
    }
    std::optional<bool> decided;  // set by the first name that settles the answer
    ForEachDynamicLabelName(leaf.expression->Accept(*this), [&](std::optional<std::string_view> name) {
      if (!name || name->empty()) throw QueryRuntimeException(name ? kEmptyLabelName : kNullLabelName);
      if (decided) return;
      const auto label = dba_->NameToLabelIfExists(*name);
      if ((label && HasLabel(vertex, *label)) != all) decided = !all;
    });
    return decided.value_or(all);
  }

  /// Whether the vertex carries any label, which is what `%` asks. The same MERGE hack applies.
  bool HasAnyLabel(const VertexAccessor &vertex) const {
    auto result = vertex.HasAnyLabel(view_);
    if (result == std::unexpected{storage::Error::NONEXISTENT_OBJECT}) result = vertex.HasAnyLabel(storage::View::NEW);
    if (!result) ThrowLabelReadError(result.error());
    return *result;
  }

  storage::EdgeTypeId GetEdgeType(const EdgeTypeIx &edgetype) const { return ctx_->edgetypes[edgetype.ix]; }

  Frame *frame_;
  const SymbolTable *symbol_table_;
  const EvaluationContext *ctx_;
  DbAccessor *dba_;
  // which switching approach should be used when evaluating
  storage::View view_;
  FrameChangeCollector *frame_change_collector_;
  FrameWriter frame_writer_{*frame_, frame_change_collector_, ctx_->memory};

  // use the getter function GetHopsCounter() to handle possible error for segfault
  const int64_t *hops_counter_;
  const QueryUserOrRole *user_or_role_;
  const QueryUserOrRole *triggering_user_;
#ifdef MG_ENTERPRISE
  FineGrainedAuthChecker const *auth_checker_{nullptr};
  bool property_restrictions_{false};
#endif
};  // namespace memgraph::query

/// A helper function for evaluating an expression that's an int.
///
/// @param what - Name of what's getting evaluated. Used for user feedback (via
///               exception) when the evaluated value is not an int.
/// @throw QueryRuntimeException if expression doesn't evaluate to an int.
int64_t EvaluateInt(ExpressionVisitor<TypedValue> &eval, Expression *expr, std::string_view what);

/// A helper function for evaluating an expression that's an uint.
///
/// @param what - Name of what's getting evaluated. Used for user feedback (via
///               exception) when the evaluated value is not an uint.
/// @throw QueryRuntimeException if expression doesn't evaluate to an uint.
std::optional<int64_t> EvaluateUint(ExpressionVisitor<TypedValue> &eval, Expression *expr, std::string_view what);

std::optional<int64_t> EvaluateHopsLimit(ExpressionVisitor<TypedValue> &eval, Expression *expr);
std::optional<int64_t> EvaluateCommitFrequency(ExpressionVisitor<TypedValue> &eval, Expression *expr);
std::optional<int64_t> EvaluateDeleteBufferSize(ExpressionVisitor<TypedValue> &eval, Expression *expr);

std::optional<size_t> EvaluateMemoryLimit(ExpressionVisitor<TypedValue> &eval, Expression *memory_limit,
                                          size_t memory_scale);
}  // namespace memgraph::query
