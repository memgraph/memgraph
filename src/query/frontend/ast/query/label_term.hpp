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
#include <cstdint>
#include <memory>
#include <optional>
#include <string_view>
#include <variant>
#include <vector>

#include "query/frontend/ast/ast_storage.hpp"
#include "utils/variant_helpers.hpp"

namespace memgraph::query {

class Expression;

using QueryLabelType = std::variant<LabelIx, Expression *>;

/// A node label expression: `&`, `|`, `!`, `%` and parentheses over label leaves, or a plain conjunction
/// such as `:A:B`. Not a `Tree`; `LabelsTest::Make` holds it in a `LabelsTest`.
///
/// Copying duplicates the term for the same `AstStorage`: a `Label` keeps the index it was interned at, and
/// a `Dynamic` keeps pointing at the storage that owns its expression. Use `Clone` to duplicate into another
/// storage, which re-interns the one and rebuilds the other.
struct LabelTerm {
  struct Label {
    LabelIx label;
  };

  /// A label named at runtime: `$(expr)`, `$any(expr)`, or a property lookup `variable.prop`, which only
  /// writes read. The expression yields a name or a list of names.
  struct Dynamic {
    enum class Quantifier : uint8_t { kAll, kAny };

    static Dynamic All(Expression *expression) { return {expression, Quantifier::kAll, false}; }

    static Dynamic Any(Expression *expression) { return {expression, Quantifier::kAny, false}; }

    static Dynamic PropertyLookup(Expression *expression) { return {expression, Quantifier::kAll, true}; }

    /// Whether the node must carry every name the expression yields. Only `$any(x)` is satisfied by one of
    /// them, so a leaf that names labels to write answers true, the property-lookup spelling included.
    constexpr bool RequiresEveryName() const { return quantifier == Quantifier::kAll; }

    /// Why a read position cannot take this leaf. Symbol generation raises it for a query; evaluation raises
    /// it for a term built after symbol generation, which no query produces.
    constexpr std::string_view ReadRefusal() const {
      return property_lookup
                 ? "A label named by a property lookup ('m.k') can only be written by CREATE, SET and REMOVE. "
                   "For a label whose name contains a dot, put the name in backticks."
                 : "A dynamic label in MATCH, MERGE or an expression is not supported yet; it can be written by "
                   "CREATE, SET and REMOVE.";
    }

    Expression *expression{nullptr};
    Quantifier quantifier{Quantifier::kAll};
    bool property_lookup{false};
  };

  /// `%`: the node carries any label.
  struct Wildcard {};

  struct And {
    std::vector<LabelTerm> operands;
  };

  struct Or {
    std::vector<LabelTerm> operands;
  };

  /// Holds its one operand on the heap and copies it when copied, as `LabelTerm` is copied by value. C++26
  /// `std::indirect<LabelTerm>` is this member; use it once the project builds as C++26.
  struct Not {
    explicit Not(LabelTerm operand) : operand(std::make_unique<LabelTerm>(std::move(operand))) {}

    Not(const Not &other) : operand(std::make_unique<LabelTerm>(*other.operand)) {}

    Not &operator=(const Not &other) {
      if (this != &other) operand = std::make_unique<LabelTerm>(*other.operand);
      return *this;
    }

    Not(Not &&) noexcept = default;
    Not &operator=(Not &&) noexcept = default;
    ~Not() = default;

    std::unique_ptr<LabelTerm> operand;
  };

  template <typename T>
  const T *As() const {
    return std::get_if<T>(&node);
  }

  template <typename T>
  T *As() {
    return std::get_if<T>(&node);
  }

  LabelTerm Clone(AstStorage *storage) const;

  /// The leaves of a plain conjunction -- one leaf, or an `And` of leaves -- or nullopt for any other shape.
  /// A `$any` leaf is no leaf of a conjunction: it names one label of several.
  std::optional<std::vector<QueryLabelType>> Conjunction() const;

  /// Calls `fn` on every `Dynamic` leaf, in written order.
  template <typename Fn>
  void ForEachDynamic(const Fn &fn) const;

  /// Whether `pred` holds for some `Dynamic` leaf; stops at the first one.
  template <typename Pred>
  bool AnyDynamic(const Pred &pred) const;

  std::variant<Label, Dynamic, Wildcard, And, Or, Not> node;
};

/// What a node must carry for a test of plain labels: each of `labels`, and one of each group in `or_labels`.
struct LabelCnf {
  std::vector<LabelIx> labels;
  std::vector<std::vector<LabelIx>> or_labels;

  bool operator==(LabelCnf const &) const = default;
};

template <typename Pred>
bool LabelTerm::AnyDynamic(const Pred &pred) const {
  auto any_operand = [&](const std::vector<LabelTerm> &operands) {
    return std::ranges::any_of(operands, [&](const LabelTerm &operand) { return operand.AnyDynamic(pred); });
  };
  return std::visit(utils::Overloaded{
                        [&](const Dynamic &leaf) -> bool { return pred(leaf); },
                        [&](const And &conjunction) { return any_operand(conjunction.operands); },
                        [&](const Or &disjunction) { return any_operand(disjunction.operands); },
                        [&](const Not &negation) { return negation.operand->AnyDynamic(pred); },
                        [](const Label &) { return false; },
                        [](const Wildcard &) { return false; },
                    },
                    node);
}

template <typename Fn>
void LabelTerm::ForEachDynamic(const Fn &fn) const {
  auto each_operand = [&](const std::vector<LabelTerm> &operands) {
    for (const auto &operand : operands) operand.ForEachDynamic(fn);
  };
  std::visit(utils::Overloaded{
                 [&](const Dynamic &leaf) { fn(leaf); },
                 [&](const And &conjunction) { each_operand(conjunction.operands); },
                 [&](const Or &disjunction) { each_operand(disjunction.operands); },
                 [&](const Not &negation) { negation.operand->ForEachDynamic(fn); },
                 [](const Label &) {},
                 [](const Wildcard &) {},
             },
             node);
}

}  // namespace memgraph::query
