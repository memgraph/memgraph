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
#include <string>
#include <utility>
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

  /// A label named at runtime: `$(expr)`, `$all(expr)`, `$any(expr)`, or a property lookup `variable.prop`,
  /// which only writes read. The expression yields a name or a list of names.
  struct Dynamic {
    /// How the query named the labels. `$(x)` and `$all(x)` are one spelling: each requires every label `x`
    /// names, so nothing downstream tells them apart. Ask the predicates below rather than comparing this.
    enum class Spelling : uint8_t { kAll, kAny, kPropertyLookup };

    /// A leaf is only ever held as a term, so each of these hands back the term already holding it.
    static LabelTerm All(Expression *expression);
    static LabelTerm Any(Expression *expression);
    static LabelTerm PropertyLookup(Expression *expression);

    /// Whether the node must carry every label the expression names. Only `$any(x)` is satisfied by one of
    /// them. Every other spelling needs all of them, the property lookup included.
    constexpr bool RequiresEveryLabel() const { return spelling != Spelling::kAny; }

    /// Whether the query spelled this `m.k` rather than `$(...)`. Only a write accepts that spelling.
    constexpr bool IsPropertyLookup() const { return spelling == Spelling::kPropertyLookup; }

    /// The `variable.prop.sub` a property-lookup leaf was written as, rebuilt from its lookup chain. Empty
    /// when the expression is not a lookup chain over a variable, which no property-lookup leaf holds.
    std::string LookupText() const;

    Expression *expression{nullptr};
    Spelling spelling{Spelling::kAll};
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

  /// The same walk, handing out leaves to change rather than to read. Named apart from `ForEachDynamic`
  /// so that reaching a leaf a caller can write to says so where the call is, rather than following from
  /// what the receiver happened to be.
  template <typename Fn>
  void ForEachDynamicToRewrite(const Fn &fn);

  /// Whether `pred` holds for some `Dynamic` leaf; stops at the first one. The only walk over dynamic
  /// leaves, so a new alternative of `node` is handled here and nowhere else.
  template <typename Pred>
  bool AnyDynamic(const Pred &pred) const;

  /// Whether some label is named by an expression, so the term is evaluated per row.
  bool HasDynamic() const {
    return AnyDynamic([](const Dynamic &) { return true; });
  }

  std::variant<Label, Dynamic, Wildcard, And, Or, Not> node;
};

inline LabelTerm LabelTerm::Dynamic::All(Expression *expression) {
  return LabelTerm{Dynamic{.expression = expression, .spelling = Spelling::kAll}};
}

inline LabelTerm LabelTerm::Dynamic::Any(Expression *expression) {
  return LabelTerm{Dynamic{.expression = expression, .spelling = Spelling::kAny}};
}

inline LabelTerm LabelTerm::Dynamic::PropertyLookup(Expression *expression) {
  return LabelTerm{Dynamic{.expression = expression, .spelling = Spelling::kPropertyLookup}};
}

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
  // A predicate that never holds reaches every leaf in the same order, so the walk is written once.
  AnyDynamic([&](const Dynamic &leaf) {
    fn(leaf);
    return false;
  });
}

template <typename Fn>
void LabelTerm::ForEachDynamicToRewrite(const Fn &fn) {
  // One walk serves both, and this is the only place that undoes its constness. `this` is not const, so
  // every leaf it reaches belongs to a term the caller may already write to.
  ForEachDynamic([&](const Dynamic &leaf) { fn(const_cast<Dynamic &>(leaf)); });
}

}  // namespace memgraph::query
