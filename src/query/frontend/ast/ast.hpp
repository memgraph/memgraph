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

#include <cstdint>
#include <memory>
#include <optional>
#include <range/v3/view/transform.hpp>
#include <string_view>
#include <unordered_map>
#include <variant>
#include <vector>

#include "query/exceptions.hpp"
#include "query/frontend/ast/ast_storage.hpp"
#include "query/frontend/ast/ast_visitor.hpp"
#include "query/frontend/ast/ordering.hpp"
#include "query/frontend/ast/query/binary_operator.hpp"
#include "query/frontend/ast/query/expression.hpp"
#include "query/frontend/ast/query/graph_access.hpp"
#include "query/frontend/ast/query/identifier.hpp"
#include "query/frontend/ast/query/label_term.hpp"
#include "query/frontend/ast/query/named_expression.hpp"
#include "query/frontend/ast/query/pattern.hpp"
#include "query/frontend/ast/query/query.hpp"
#include "query/frontend/ast/query/where.hpp"
#include "query/frontend/semantic/symbol.hpp"
#include "query/interpret/awesome_memgraph_functions.hpp"
#include "query/trigger_privilege_context.hpp"
#include "query/typed_value.hpp"
#include "storage/v2/constraints/type_constraints.hpp"
#include "storage/v2/description_store.hpp"
#include "storage/v2/indices/index_order.hpp"
#include "storage/v2/indices/vector_match_mode.hpp"
#include "storage/v2/property_value.hpp"
#include "utils/exceptions.hpp"
#include "utils/string.hpp"
#include "utils/typeinfo.hpp"
#include "utils/variant_helpers.hpp"

namespace memgraph::query {

inline constexpr std::string_view kBoltServer = "bolt_server";
inline constexpr std::string_view kReplicationServer = "replication_server";
inline constexpr std::string_view kCoordinatorServer = "coordinator_server";
inline constexpr std::string_view kManagementServer = "management_server";

inline constexpr std::string_view kLabel = "label";
inline constexpr std::string_view kProperty = "property";
inline constexpr std::string_view kMetric = "metric";
inline constexpr std::string_view kDimension = "dimension";
inline constexpr std::string_view kCapacity = "capacity";
inline constexpr std::string_view kResizeCoefficient = "resize_coefficient";
inline constexpr std::uint16_t kDefaultResizeCoefficient = 2;
inline constexpr std::string_view kDefaultMetric = "l2sq";
inline constexpr std::string_view kScalarKind = "scalar_kind";

class UnaryOperator : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  UnaryOperator() = default;

  memgraph::query::Expression *expression_{nullptr};

  UnaryOperator *Clone(AstStorage *storage) const override = 0;

 protected:
  explicit UnaryOperator(Expression *expression) : expression_(expression) {}

 private:
  friend class AstStorage;
};

class OrOperator : public memgraph::query::BinaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression1_->Accept(visitor) && expression2_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  OrOperator *Clone(AstStorage *storage) const override {
    OrOperator *object = storage->Create<OrOperator>();
    object->expression1_ = expression1_ ? expression1_->Clone(storage) : nullptr;
    object->expression2_ = expression2_ ? expression2_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using BinaryOperator::BinaryOperator;

 private:
  friend class AstStorage;
};

class XorOperator : public memgraph::query::BinaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression1_->Accept(visitor) && expression2_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  XorOperator *Clone(AstStorage *storage) const override {
    XorOperator *object = storage->Create<XorOperator>();
    object->expression1_ = expression1_ ? expression1_->Clone(storage) : nullptr;
    object->expression2_ = expression2_ ? expression2_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using BinaryOperator::BinaryOperator;

 private:
  friend class AstStorage;
};

class AndOperator : public memgraph::query::BinaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression1_->Accept(visitor) && expression2_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  AndOperator *Clone(AstStorage *storage) const override {
    AndOperator *object = storage->Create<AndOperator>();
    object->expression1_ = expression1_ ? expression1_->Clone(storage) : nullptr;
    object->expression2_ = expression2_ ? expression2_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using BinaryOperator::BinaryOperator;

 private:
  friend class AstStorage;
};

class AdditionOperator : public memgraph::query::BinaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression1_->Accept(visitor) && expression2_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  AdditionOperator *Clone(AstStorage *storage) const override {
    AdditionOperator *object = storage->Create<AdditionOperator>();
    object->expression1_ = expression1_ ? expression1_->Clone(storage) : nullptr;
    object->expression2_ = expression2_ ? expression2_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using BinaryOperator::BinaryOperator;

 private:
  friend class AstStorage;
};

class SubtractionOperator : public memgraph::query::BinaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression1_->Accept(visitor) && expression2_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  SubtractionOperator *Clone(AstStorage *storage) const override {
    SubtractionOperator *object = storage->Create<SubtractionOperator>();
    object->expression1_ = expression1_ ? expression1_->Clone(storage) : nullptr;
    object->expression2_ = expression2_ ? expression2_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using BinaryOperator::BinaryOperator;

 private:
  friend class AstStorage;
};

class MultiplicationOperator : public memgraph::query::BinaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression1_->Accept(visitor) && expression2_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  MultiplicationOperator *Clone(AstStorage *storage) const override {
    MultiplicationOperator *object = storage->Create<MultiplicationOperator>();
    object->expression1_ = expression1_ ? expression1_->Clone(storage) : nullptr;
    object->expression2_ = expression2_ ? expression2_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using BinaryOperator::BinaryOperator;

 private:
  friend class AstStorage;
};

class DivisionOperator : public memgraph::query::BinaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression1_->Accept(visitor) && expression2_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  DivisionOperator *Clone(AstStorage *storage) const override {
    DivisionOperator *object = storage->Create<DivisionOperator>();
    object->expression1_ = expression1_ ? expression1_->Clone(storage) : nullptr;
    object->expression2_ = expression2_ ? expression2_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using BinaryOperator::BinaryOperator;

 private:
  friend class AstStorage;
};

class ModOperator : public memgraph::query::BinaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression1_->Accept(visitor) && expression2_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  ModOperator *Clone(AstStorage *storage) const override {
    ModOperator *object = storage->Create<ModOperator>();
    object->expression1_ = expression1_ ? expression1_->Clone(storage) : nullptr;
    object->expression2_ = expression2_ ? expression2_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using BinaryOperator::BinaryOperator;

 private:
  friend class AstStorage;
};

class ExponentiationOperator : public memgraph::query::BinaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression1_->Accept(visitor) && expression2_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  ExponentiationOperator *Clone(AstStorage *storage) const override {
    ExponentiationOperator *object = storage->Create<ExponentiationOperator>();
    object->expression1_ = expression1_ ? expression1_->Clone(storage) : nullptr;
    object->expression2_ = expression2_ ? expression2_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using BinaryOperator::BinaryOperator;

 private:
  friend class AstStorage;
};

class NotEqualOperator : public memgraph::query::BinaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression1_->Accept(visitor) && expression2_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  NotEqualOperator *Clone(AstStorage *storage) const override {
    NotEqualOperator *object = storage->Create<NotEqualOperator>();
    object->expression1_ = expression1_ ? expression1_->Clone(storage) : nullptr;
    object->expression2_ = expression2_ ? expression2_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using BinaryOperator::BinaryOperator;

 private:
  friend class AstStorage;
};

class EqualOperator : public memgraph::query::BinaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression1_->Accept(visitor) && expression2_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  EqualOperator *Clone(AstStorage *storage) const override {
    EqualOperator *object = storage->Create<EqualOperator>();
    object->expression1_ = expression1_ ? expression1_->Clone(storage) : nullptr;
    object->expression2_ = expression2_ ? expression2_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using BinaryOperator::BinaryOperator;

 private:
  friend class AstStorage;
};

class LessOperator : public memgraph::query::BinaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression1_->Accept(visitor) && expression2_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  LessOperator *Clone(AstStorage *storage) const override {
    LessOperator *object = storage->Create<LessOperator>();
    object->expression1_ = expression1_ ? expression1_->Clone(storage) : nullptr;
    object->expression2_ = expression2_ ? expression2_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using BinaryOperator::BinaryOperator;

 private:
  friend class AstStorage;
};

class GreaterOperator : public memgraph::query::BinaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression1_->Accept(visitor) && expression2_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  GreaterOperator *Clone(AstStorage *storage) const override {
    GreaterOperator *object = storage->Create<GreaterOperator>();
    object->expression1_ = expression1_ ? expression1_->Clone(storage) : nullptr;
    object->expression2_ = expression2_ ? expression2_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using BinaryOperator::BinaryOperator;

 private:
  friend class AstStorage;
};

class LessEqualOperator : public memgraph::query::BinaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression1_->Accept(visitor) && expression2_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  LessEqualOperator *Clone(AstStorage *storage) const override {
    LessEqualOperator *object = storage->Create<LessEqualOperator>();
    object->expression1_ = expression1_ ? expression1_->Clone(storage) : nullptr;
    object->expression2_ = expression2_ ? expression2_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using BinaryOperator::BinaryOperator;

 private:
  friend class AstStorage;
};

class GreaterEqualOperator : public memgraph::query::BinaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression1_->Accept(visitor) && expression2_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  GreaterEqualOperator *Clone(AstStorage *storage) const override {
    GreaterEqualOperator *object = storage->Create<GreaterEqualOperator>();
    object->expression1_ = expression1_ ? expression1_->Clone(storage) : nullptr;
    object->expression2_ = expression2_ ? expression2_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using BinaryOperator::BinaryOperator;

 private:
  friend class AstStorage;
};

class RangeOperator : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  Expression *expression1_{};
  Expression *expression2_{};

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression1_->Accept(visitor) && expression2_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  RangeOperator *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<RangeOperator>();
    object->expression1_ = expression1_ ? expression1_->Clone(storage) : nullptr;
    object->expression2_ = expression2_ ? expression2_->Clone(storage) : nullptr;
    return object;
  }

 private:
  friend class AstStorage;
};

class InListOperator : public memgraph::query::BinaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression1_->Accept(visitor) && expression2_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  InListOperator *Clone(AstStorage *storage) const override {
    InListOperator *object = storage->Create<InListOperator>();
    object->expression1_ = expression1_ ? expression1_->Clone(storage) : nullptr;
    object->expression2_ = expression2_ ? expression2_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using BinaryOperator::BinaryOperator;

 private:
  friend class AstStorage;
};

class SubscriptOperator : public memgraph::query::BinaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression1_->Accept(visitor) && expression2_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  SubscriptOperator *Clone(AstStorage *storage) const override {
    SubscriptOperator *object = storage->Create<SubscriptOperator>();
    object->expression1_ = expression1_ ? expression1_->Clone(storage) : nullptr;
    object->expression2_ = expression2_ ? expression2_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using BinaryOperator::BinaryOperator;

 private:
  friend class AstStorage;
};

class NotOperator : public memgraph::query::UnaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  NotOperator *Clone(AstStorage *storage) const override {
    NotOperator *object = storage->Create<NotOperator>();
    object->expression_ = expression_ ? expression_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using UnaryOperator::UnaryOperator;

 private:
  friend class AstStorage;
};

class UnaryPlusOperator : public memgraph::query::UnaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  UnaryPlusOperator *Clone(AstStorage *storage) const override {
    UnaryPlusOperator *object = storage->Create<UnaryPlusOperator>();
    object->expression_ = expression_ ? expression_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using UnaryOperator::UnaryOperator;

 private:
  friend class AstStorage;
};

class UnaryMinusOperator : public memgraph::query::UnaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  UnaryMinusOperator *Clone(AstStorage *storage) const override {
    UnaryMinusOperator *object = storage->Create<UnaryMinusOperator>();
    object->expression_ = expression_ ? expression_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using UnaryOperator::UnaryOperator;

 private:
  friend class AstStorage;
};

class IsNullOperator : public memgraph::query::UnaryOperator {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  IsNullOperator *Clone(AstStorage *storage) const override {
    IsNullOperator *object = storage->Create<IsNullOperator>();
    object->expression_ = expression_ ? expression_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using UnaryOperator::UnaryOperator;

 private:
  friend class AstStorage;
};

class ListSlicingOperator : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  ListSlicingOperator() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      bool cont = list_->Accept(visitor);
      if (cont && lower_bound_) {
        cont = lower_bound_->Accept(visitor);
      }
      if (cont && upper_bound_) {
        upper_bound_->Accept(visitor);
      }
    }
    return visitor.PostVisit(*this);
  }

  memgraph::query::Expression *list_{nullptr};
  memgraph::query::Expression *lower_bound_{nullptr};
  memgraph::query::Expression *upper_bound_{nullptr};

  ListSlicingOperator *Clone(AstStorage *storage) const override {
    ListSlicingOperator *object = storage->Create<ListSlicingOperator>();
    object->list_ = list_ ? list_->Clone(storage) : nullptr;
    object->lower_bound_ = lower_bound_ ? lower_bound_->Clone(storage) : nullptr;
    object->upper_bound_ = upper_bound_ ? upper_bound_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  ListSlicingOperator(Expression *list, Expression *lower_bound, Expression *upper_bound)
      : list_(list), lower_bound_(lower_bound), upper_bound_(upper_bound) {}

 private:
  friend class AstStorage;
};

class IfOperator : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  IfOperator() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      condition_->Accept(visitor) && then_expression_->Accept(visitor) && else_expression_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  /// None of the expressions should be nullptr. If there is no else_expression, you should make it null
  /// PrimitiveLiteral.
  memgraph::query::Expression *condition_;
  memgraph::query::Expression *then_expression_;
  memgraph::query::Expression *else_expression_;

  IfOperator *Clone(AstStorage *storage) const override {
    IfOperator *object = storage->Create<IfOperator>();
    object->condition_ = condition_ ? condition_->Clone(storage) : nullptr;
    object->then_expression_ = then_expression_ ? then_expression_->Clone(storage) : nullptr;
    object->else_expression_ = else_expression_ ? else_expression_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  IfOperator(Expression *condition, Expression *then_expression, Expression *else_expression)
      : condition_(condition), then_expression_(then_expression), else_expression_(else_expression) {}

 private:
  friend class AstStorage;
};

class BaseLiteral : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  BaseLiteral() = default;

  BaseLiteral *Clone(AstStorage *storage) const override = 0;

 private:
  friend class AstStorage;
};

class PrimitiveLiteral : public memgraph::query::BaseLiteral {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  PrimitiveLiteral() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);
  DEFVISITABLE(HierarchicalTreeVisitor);

  storage::ExternalPropertyValue value_;
  /// This field contains token position of literal used to create PrimitiveLiteral object. If PrimitiveLiteral object
  /// is not created from query, leave its value at -1.
  int32_t token_position_{-1};

  PrimitiveLiteral *Clone(AstStorage *storage) const override {
    PrimitiveLiteral *object = storage->Create<PrimitiveLiteral>();
    object->value_ = value_;
    object->token_position_ = token_position_;
    return object;
  }

 protected:
  template <typename T>
  explicit PrimitiveLiteral(T value) : value_(value) {}

  template <typename T>
  PrimitiveLiteral(T value, int token_position) : value_(value), token_position_(token_position) {}

 private:
  friend class AstStorage;
};

class ListLiteral : public memgraph::query::BaseLiteral {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  ListLiteral() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      for (auto expr_ptr : elements_)
        if (!expr_ptr->Accept(visitor)) break;
    }
    return visitor.PostVisit(*this);
  }

  std::vector<memgraph::query::Expression *> elements_;

  ListLiteral *Clone(AstStorage *storage) const override {
    ListLiteral *object = storage->Create<ListLiteral>();
    object->elements_.resize(elements_.size());
    for (auto i0 = 0; i0 < elements_.size(); ++i0) {
      object->elements_[i0] = elements_[i0] ? elements_[i0]->Clone(storage) : nullptr;
    }
    return object;
  }

 protected:
  explicit ListLiteral(const std::vector<Expression *> &elements) : elements_(elements) {}

 private:
  friend class AstStorage;
};

class MapLiteral : public memgraph::query::BaseLiteral {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  MapLiteral() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      for (auto pair : elements_) {
        if (!pair.second->Accept(visitor)) break;
      }
    }
    return visitor.PostVisit(*this);
  }

  std::unordered_map<memgraph::query::PropertyIx, memgraph::query::Expression *> elements_;

  MapLiteral *Clone(AstStorage *storage) const override {
    MapLiteral *object = storage->Create<MapLiteral>();
    for (const auto &entry : elements_) {
      PropertyIx key = storage->GetPropertyIx(entry.first.name);
      object->elements_[key] = entry.second->Clone(storage);
    }
    return object;
  }

 protected:
  explicit MapLiteral(const std::unordered_map<PropertyIx, Expression *> &elements) : elements_(elements) {}

 private:
  friend class AstStorage;
};

struct MapProjectionData {
  Expression *map_variable;
  std::unordered_map<PropertyIx, Expression *> elements;
};

class MapProjectionLiteral : public memgraph::query::BaseLiteral {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  MapProjectionLiteral() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      map_variable_->Accept(visitor);

      for (auto pair : elements_) {
        if (!pair.second) continue;

        if (!pair.second->Accept(visitor)) break;
      }
    }
    return visitor.PostVisit(*this);
  }

  Expression *map_variable_;
  std::unordered_map<PropertyIx, Expression *> elements_;

  MapProjectionLiteral *Clone(AstStorage *storage) const override {
    MapProjectionLiteral *object = storage->Create<MapProjectionLiteral>();
    object->map_variable_ = map_variable_->Clone(storage);

    for (const auto &entry : elements_) {
      auto key = storage->GetPropertyIx(entry.first.name);

      if (!entry.second) {
        object->elements_[key] = nullptr;
        continue;
      }

      object->elements_[key] = entry.second->Clone(storage);
    }
    return object;
  }

 protected:
  explicit MapProjectionLiteral(Expression *map_variable, std::unordered_map<PropertyIx, Expression *> &&elements)
      : map_variable_(map_variable), elements_(std::move(elements)) {}

 private:
  friend class AstStorage;
};

class PropertyLookup : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class LookupMode { REPLACE, APPEND };

  PropertyLookup() = default;

  PropertyLookup(Expression *expression, std::vector<PropertyIx> property_path)
      : expression_(expression), property_path_(std::move(property_path)) {
    MG_ASSERT(property_path_.size() > 0, "Property path is empty!");
  }

  PropertyLookup(Expression *expression, PropertyIx property)
      : expression_(expression), property_(property), property_path_{property} {}

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  memgraph::query::Expression *expression_{nullptr};
  PropertyIx property_;
  std::vector<PropertyIx> property_path_;
  memgraph::query::PropertyLookup::LookupMode lookup_mode_{LookupMode::REPLACE};
  bool use_nested_property_update_{false};

  PropertyLookup *Clone(AstStorage *storage) const override {
    PropertyLookup *object = storage->Create<PropertyLookup>();
    object->expression_ = expression_ ? expression_->Clone(storage) : nullptr;
    object->property_ = storage->GetPropertyIx(property_.name);
    object->property_path_.resize(property_path_.size());
    for (size_t i = 0; i < property_path_.size(); ++i) {
      object->property_path_[i] = storage->GetPropertyIx(property_path_[i].name);
    }
    object->lookup_mode_ = lookup_mode_;
    object->use_nested_property_update_ = use_nested_property_update_;
    return object;
  }

 protected:
  // Constructors moved above

 private:
  friend class AstStorage;
};

class AllPropertiesLookup : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  AllPropertiesLookup() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  memgraph::query::Expression *expression_{nullptr};

  AllPropertiesLookup *Clone(AstStorage *storage) const override {
    AllPropertiesLookup *object = storage->Create<AllPropertiesLookup>();
    object->expression_ = expression_ ? expression_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  explicit AllPropertiesLookup(Expression *expression) : expression_(expression) {}

 private:
  friend class AstStorage;
};

class LabelsTest : public Expression {
 public:
  static const utils::TypeInfo kType;

  /// The test `subject:term` stands for. A conjunction of labels fills `LabelCnf::labels`, a disjunction of
  /// labels one `LabelCnf::or_labels` group (or `labels`, when it names one label), and anything else is kept
  /// whole as a `LabelTerm`. Which of the two a test holds is decided here and nowhere else.
  static LabelsTest *Make(AstStorage &storage, Expression *subject, LabelTerm term);

  /// The tests a whole-term test over an identifier stands for once `!!` is dropped and `&` flattened, so that
  /// index selection sees its labels: one test per conjunct that is a label or a disjunction of labels, in the
  /// order written, then one test with all other conjuncts. Empty when that leaves the test as it is.
  static std::vector<LabelsTest *> Split(AstStorage &storage, const LabelsTest &test);

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  LabelsTest() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  /// Calls `fn` with the subject, then with each dynamic label's expression, in written order.
  template <typename Fn>
  void ForEachOperand(const Fn &fn) const {
    fn(expression_);
    if (const auto *term = Term()) term->ForEachDynamic([&](const LabelTerm::Dynamic &leaf) { fn(leaf.expression); });
  }

  /// The same operands, as the slots that hold them, for a caller that puts a different expression in one.
  /// A walk that only reads wants `ForEachOperand`, and asking for this says at the call which one it is.
  template <typename Fn>
  void ForEachOperandToRewrite(const Fn &fn) {
    fn(expression_);
    if (auto *term = Term()) term->ForEachDynamicToRewrite([&](LabelTerm::Dynamic &leaf) { fn(leaf.expression); });
  }

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) ForEachOperand([&](Expression *operand) { operand->Accept(visitor); });
    return visitor.PostVisit(*this);
  }

  /// Whether this asks only that the value is a node. Such a test yields null for a null, true for a vertex,
  /// and raises for any other type.
  bool IsNodeTest() const {
    const auto *cnf = Cnf();
    return cnf && cnf->labels.empty() && cnf->or_labels.empty();
  }

  /// The plain labels and label disjunctions this tests, or nullptr for a term held whole.
  LabelCnf *Cnf() { return std::get_if<LabelCnf>(&test_); }

  const LabelCnf *Cnf() const { return std::get_if<LabelCnf>(&test_); }

  /// The label expression this tests whole, or nullptr for plain labels.
  const LabelTerm *Term() const { return std::get_if<LabelTerm>(&test_); }

  LabelTerm *Term() { return std::get_if<LabelTerm>(&test_); }

  Expression *expression_{nullptr};
  /// Plain labels, which index selection reads and filter collection merges into, or a label expression they
  /// cannot express, held whole so the subject is evaluated once. See `LabelsTest::Make`.
  std::variant<LabelCnf, LabelTerm> test_;

  LabelsTest *Clone(AstStorage *storage) const override {
    LabelsTest *object = storage->Create<LabelsTest>();
    object->expression_ = expression_ ? expression_->Clone(storage) : nullptr;
    if (const auto *term = Term()) {
      object->test_ = term->Clone(storage);
      return object;
    }
    auto relabel = [&](const std::vector<LabelIx> &labels) {
      std::vector<LabelIx> relabelled;
      relabelled.reserve(labels.size());
      for (const auto &label : labels) relabelled.push_back(storage->GetLabelIx(label.name));
      return relabelled;
    };
    auto &cnf = std::get<LabelCnf>(object->test_);
    cnf.labels = relabel(Cnf()->labels);
    for (const auto &group : Cnf()->or_labels) cnf.or_labels.push_back(relabel(group));
    return object;
  }

 protected:
  LabelsTest(Expression *expression, std::vector<LabelIx> labels, bool or_group = false) : expression_(expression) {
    auto &cnf = std::get<LabelCnf>(test_);
    if (!or_group) {
      cnf.labels = std::move(labels);
    } else {
      cnf.or_labels.push_back(std::move(labels));
    }
  }

  LabelsTest(Expression *expression, LabelTerm term) : expression_(expression), test_(std::move(term)) {}

 private:
  friend class AstStorage;
};

class EdgeTypesTest : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  EdgeTypesTest() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      expression_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  Expression *expression_{nullptr};  // expression used to get the Edge
  std::vector<EdgeTypeIx> valid_edgetypes_;

  EdgeTypesTest *Clone(AstStorage *storage) const override {
    EdgeTypesTest *object = storage->Create<EdgeTypesTest>();
    object->expression_ = expression_ ? expression_->Clone(storage) : nullptr;
    object->valid_edgetypes_ = valid_edgetypes_;
    return object;
  }

 protected:
  EdgeTypesTest(Expression *expression, std::vector<EdgeTypeIx> valid_edgetypes)
      : expression_(expression), valid_edgetypes_(std::move(valid_edgetypes)) {}

 private:
  friend class AstStorage;
};

class Function : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  Function() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      for (auto *argument : arguments_) {
        if (!argument->Accept(visitor)) break;
      }
    }
    return visitor.PostVisit(*this);
  }

  std::vector<memgraph::query::Expression *> arguments_;
  std::string function_name_;
  std::function<TypedValue(const TypedValue *, int64_t, const FunctionContext &)> function_;
  bool is_user_defined_{false};
  int64_t user_function_id_{-1};

  Function *Clone(AstStorage *storage) const override {
    Function *object = storage->Create<Function>();
    object->arguments_.resize(arguments_.size());
    for (auto i1 = 0; i1 < arguments_.size(); ++i1) {
      object->arguments_[i1] = arguments_[i1] ? arguments_[i1]->Clone(storage) : nullptr;
    }
    object->function_name_ = function_name_;
    object->function_ = function_;
    object->is_user_defined_ = is_user_defined_;
    object->user_function_id_ = user_function_id_;
    return object;
  }

  bool IsBuiltin() const { return !is_user_defined_; }

  bool IsUserDefined() const { return is_user_defined_; }

 protected:
  Function(const std::string &function_name, const std::vector<Expression *> &arguments)
      : arguments_(arguments), function_name_(function_name) {
    auto func_result = NameToFunction(function_name_);

    std::visit(utils::Overloaded{
                   [this](func_impl &function) { function_ = std::move(function); },
                   [this](user_func & /*function*/) { is_user_defined_ = true; },
                   [&](std::monostate) { throw SemanticException("Function '{}' doesn't exist.", function_name); }},
               func_result);
  }

 private:
  friend class AstStorage;
};

class Reduce : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  Reduce() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      accumulator_->Accept(visitor) && initializer_->Accept(visitor) && identifier_->Accept(visitor) &&
          list_->Accept(visitor) && expression_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  /// Identifier for the accumulating variable
  memgraph::query::Identifier *accumulator_{nullptr};
  /// Expression which produces the initial accumulator value.
  memgraph::query::Expression *initializer_{nullptr};
  /// Identifier for the list element.
  memgraph::query::Identifier *identifier_{nullptr};
  /// Expression which produces a list to be reduced.
  memgraph::query::Expression *list_{nullptr};
  /// Expression which does the reduction, i.e. produces the new accumulator value.
  memgraph::query::Expression *expression_{nullptr};

  Reduce *Clone(AstStorage *storage) const override {
    Reduce *object = storage->Create<Reduce>();
    object->accumulator_ = accumulator_ ? accumulator_->Clone(storage) : nullptr;
    object->initializer_ = initializer_ ? initializer_->Clone(storage) : nullptr;
    object->identifier_ = identifier_ ? identifier_->Clone(storage) : nullptr;
    object->list_ = list_ ? list_->Clone(storage) : nullptr;
    object->expression_ = expression_ ? expression_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  Reduce(Identifier *accumulator, Expression *initializer, Identifier *identifier, Expression *list,
         Expression *expression)
      : accumulator_(accumulator),
        initializer_(initializer),
        identifier_(identifier),
        list_(list),
        expression_(expression) {}

 private:
  friend class AstStorage;
};

class Coalesce : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  Coalesce() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      for (auto *expr : expressions_) {
        if (!expr->Accept(visitor)) break;
      }
    }
    return visitor.PostVisit(*this);
  }

  /// A list of expressions to evaluate. None of the expressions should be nullptr.
  std::vector<memgraph::query::Expression *> expressions_;

  Coalesce *Clone(AstStorage *storage) const override {
    Coalesce *object = storage->Create<Coalesce>();
    object->expressions_.resize(expressions_.size());
    for (auto i2 = 0; i2 < expressions_.size(); ++i2) {
      object->expressions_[i2] = expressions_[i2] ? expressions_[i2]->Clone(storage) : nullptr;
    }
    return object;
  }

 private:
  explicit Coalesce(const std::vector<Expression *> &expressions) : expressions_(expressions) {}

  friend class AstStorage;
};

class Extract : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  Extract() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      identifier_->Accept(visitor) && list_->Accept(visitor) && expression_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  /// Identifier for the list element.
  memgraph::query::Identifier *identifier_{nullptr};
  /// Expression which produces a list which will be extracted.
  memgraph::query::Expression *list_{nullptr};
  /// Expression which produces the new value for list element.
  memgraph::query::Expression *expression_{nullptr};

  Extract *Clone(AstStorage *storage) const override {
    Extract *object = storage->Create<Extract>();
    object->identifier_ = identifier_ ? identifier_->Clone(storage) : nullptr;
    object->list_ = list_ ? list_->Clone(storage) : nullptr;
    object->expression_ = expression_ ? expression_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  Extract(Identifier *identifier, Expression *list, Expression *expression)
      : identifier_(identifier), list_(list), expression_(expression) {}

 private:
  friend class AstStorage;
};

class All : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  All() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      identifier_->Accept(visitor) && list_expression_->Accept(visitor) && where_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  memgraph::query::Identifier *identifier_{nullptr};
  memgraph::query::Expression *list_expression_{nullptr};
  memgraph::query::Where *where_{nullptr};

  All *Clone(AstStorage *storage) const override {
    All *object = storage->Create<All>();
    object->identifier_ = identifier_ ? identifier_->Clone(storage) : nullptr;
    object->list_expression_ = list_expression_ ? list_expression_->Clone(storage) : nullptr;
    object->where_ = where_ ? where_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  All(Identifier *identifier, Expression *list_expression, Where *where)
      : identifier_(identifier), list_expression_(list_expression), where_(where) {}

 private:
  friend class AstStorage;
};

class Single : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  Single() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      identifier_->Accept(visitor) && list_expression_->Accept(visitor) && where_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  memgraph::query::Identifier *identifier_{nullptr};
  memgraph::query::Expression *list_expression_{nullptr};
  memgraph::query::Where *where_{nullptr};

  Single *Clone(AstStorage *storage) const override {
    Single *object = storage->Create<Single>();
    object->identifier_ = identifier_ ? identifier_->Clone(storage) : nullptr;
    object->list_expression_ = list_expression_ ? list_expression_->Clone(storage) : nullptr;
    object->where_ = where_ ? where_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  Single(Identifier *identifier, Expression *list_expression, Where *where)
      : identifier_(identifier), list_expression_(list_expression), where_(where) {}

 private:
  friend class AstStorage;
};

class Any : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  Any() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      identifier_->Accept(visitor) && list_expression_->Accept(visitor) && where_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  memgraph::query::Identifier *identifier_{nullptr};
  memgraph::query::Expression *list_expression_{nullptr};
  memgraph::query::Where *where_{nullptr};

  Any *Clone(AstStorage *storage) const override {
    Any *object = storage->Create<Any>();
    object->identifier_ = identifier_ ? identifier_->Clone(storage) : nullptr;
    object->list_expression_ = list_expression_ ? list_expression_->Clone(storage) : nullptr;
    object->where_ = where_ ? where_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  Any(Identifier *identifier, Expression *list_expression, Where *where)
      : identifier_(identifier), list_expression_(list_expression), where_(where) {}

 private:
  friend class AstStorage;
};

class None : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  None() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      identifier_->Accept(visitor) && list_expression_->Accept(visitor) && where_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  memgraph::query::Identifier *identifier_{nullptr};
  memgraph::query::Expression *list_expression_{nullptr};
  memgraph::query::Where *where_{nullptr};

  None *Clone(AstStorage *storage) const override {
    None *object = storage->Create<None>();
    object->identifier_ = identifier_ ? identifier_->Clone(storage) : nullptr;
    object->list_expression_ = list_expression_ ? list_expression_->Clone(storage) : nullptr;
    object->where_ = where_ ? where_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  None(Identifier *identifier, Expression *list_expression, Where *where)
      : identifier_(identifier), list_expression_(list_expression), where_(where) {}

 private:
  friend class AstStorage;
};

class ListComprehension : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  ListComprehension() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      identifier_->Accept(visitor);
      list_->Accept(visitor);
      if (where_) {
        where_->Accept(visitor);
      }
      if (expression_) {
        expression_->Accept(visitor);
      }
    }
    return visitor.PostVisit(*this);
  }

  /// Identifier for the list element.
  memgraph::query::Identifier *identifier_{nullptr};
  /// Expression which produces a list which will be extracted.
  memgraph::query::Expression *list_{nullptr};
  /// Expression which is the predicate for the list.
  memgraph::query::Where *where_{nullptr};
  /// Expression which produces the new value for list element.
  memgraph::query::Expression *expression_{nullptr};

  ListComprehension *Clone(AstStorage *storage) const override {
    ListComprehension *object = storage->Create<ListComprehension>();
    object->identifier_ = identifier_ ? identifier_->Clone(storage) : nullptr;
    object->list_ = list_ ? list_->Clone(storage) : nullptr;
    object->where_ = where_ ? where_->Clone(storage) : nullptr;
    object->expression_ = expression_ ? expression_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  ListComprehension(Identifier *identifier, Expression *list, Where *where, Expression *expression)
      : identifier_(identifier), list_(list), where_(where), expression_(expression) {}

 private:
  friend class AstStorage;
};

class ParameterLookup : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  ParameterLookup() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);
  DEFVISITABLE(HierarchicalTreeVisitor);

  /// This field contains token position of *literal* used to create ParameterLookup object. If ParameterLookup object
  /// is not created from a literal leave this value at -1.
  int32_t token_position_{-1};

  ParameterLookup *Clone(AstStorage *storage) const override {
    ParameterLookup *object = storage->Create<ParameterLookup>();
    object->token_position_ = token_position_;
    return object;
  }

 protected:
  explicit ParameterLookup(int token_position) : token_position_(token_position) {}

 private:
  friend class AstStorage;
};

class RegexMatch : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  RegexMatch() = default;

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      string_expr_->Accept(visitor) && regex_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  memgraph::query::Expression *string_expr_;
  memgraph::query::Expression *regex_;

  RegexMatch *Clone(AstStorage *storage) const override {
    RegexMatch *object = storage->Create<RegexMatch>();
    object->string_expr_ = string_expr_ ? string_expr_->Clone(storage) : nullptr;
    object->regex_ = regex_ ? regex_->Clone(storage) : nullptr;
    return object;
  }

 private:
  friend class AstStorage;

  RegexMatch(Expression *string_expr, Expression *regex) : string_expr_(string_expr), regex_(regex) {}
};

class NodeAtom : public memgraph::query::PatternAtom {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      // SymbolGenerator visits label expressions itself, after the node's symbol; other walkers need no order.
      if (label_term_) {
        label_term_->ForEachDynamic([&](const LabelTerm::Dynamic &leaf) { leaf.expression->Accept(visitor); });
      }
      if (auto *properties = std::get_if<std::unordered_map<PropertyIx, Expression *>>(&properties_)) {
        bool cont = identifier_->Accept(visitor);
        for (auto &property : *properties) {
          if (cont) {
            cont = property.second->Accept(visitor);
          }
        }
      } else {
        std::get<ParameterLookup *>(properties_)->Accept(visitor);
      }
    }
    return visitor.PostVisit(*this);
  }

  /// Whether this atom states anything about the node beyond naming it.
  bool HasLabelsOrProperties() const {
    if (label_term_) return true;
    if (const auto *properties = std::get_if<std::unordered_map<PropertyIx, Expression *>>(&properties_)) {
      return !properties->empty();
    }
    return std::get<ParameterLookup *>(properties_) != nullptr;
  }

  /// The labels a plain conjunction names, none included, or nullopt when the label expression is no
  /// conjunction. A write takes only a conjunction.
  std::optional<std::vector<QueryLabelType>> LabelConjunction() const {
    if (!label_term_) return std::vector<QueryLabelType>{};
    return label_term_->Conjunction();
  }

  std::variant<std::unordered_map<memgraph::query::PropertyIx, memgraph::query::Expression *>,
               memgraph::query::ParameterLookup *>
      properties_;
  /// Unset when the pattern names no label; a `$param` bound to an empty list names none either.
  std::optional<LabelTerm> label_term_;

  NodeAtom *Clone(AstStorage *storage) const override {
    NodeAtom *object = storage->Create<NodeAtom>();
    object->identifier_ = identifier_ ? identifier_->Clone(storage) : nullptr;
    if (const auto *properties = std::get_if<std::unordered_map<PropertyIx, Expression *>>(&properties_)) {
      auto &new_obj_properties = std::get<std::unordered_map<PropertyIx, Expression *>>(object->properties_);
      for (const auto &[property, value_expression] : *properties) {
        PropertyIx key = storage->GetPropertyIx(property.name);
        new_obj_properties[key] = value_expression->Clone(storage);
      }
    } else {
      object->properties_ = std::get<ParameterLookup *>(properties_)->Clone(storage);
    }
    if (label_term_) object->label_term_ = label_term_->Clone(storage);
    return object;
  }

 protected:
  using PatternAtom::PatternAtom;

 private:
  friend class AstStorage;
};

using QueryEdgeType = std::variant<EdgeTypeIx, Expression *>;

class EdgeAtom : public memgraph::query::PatternAtom {
 public:
  static const utils::TypeInfo kType;

  /// Appended to every KSHORTEST refusal a v3.13 filter-only spelling can produce.
  static constexpr std::string_view kKShortestWeightFirstHint =
      "KSHORTEST takes the weight lambda first. To filter without a weight, write (e, n | 1) (e, n | <filter>).";

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class Type : uint8_t {
    SINGLE,
    DEPTH_FIRST,
    BREADTH_FIRST,
    WEIGHTED_SHORTEST_PATH,
    ALL_SHORTEST_PATHS,
    KSHORTEST,
    PRUNING_BFS,
  };

  enum class Direction : uint8_t { IN, OUT, BOTH };

  /// Lambda for use in filtering or weight calculation during variable expand.
  struct Lambda {
    static const utils::TypeInfo kType;

    const utils::TypeInfo &GetTypeInfo() const { return kType; }

    /// Argument identifier for the edge currently being traversed.
    memgraph::query::Identifier *inner_edge{nullptr};
    /// Argument identifier for the destination node of the edge.
    memgraph::query::Identifier *inner_node{nullptr};
    /// Argument identifier for the currently-accumulated path.
    memgraph::query::Identifier *accumulated_path{nullptr};
    /// Argument identifier for the weight of the currently-accumulated path.
    memgraph::query::Identifier *accumulated_weight{nullptr};
    /// Evaluates the result of the lambda.
    memgraph::query::Expression *expression{nullptr};

    Lambda Clone(AstStorage *storage) const {
      Lambda object;
      object.inner_edge = inner_edge ? inner_edge->Clone(storage) : nullptr;
      object.inner_node = inner_node ? inner_node->Clone(storage) : nullptr;
      object.accumulated_path = accumulated_path ? accumulated_path->Clone(storage) : nullptr;
      object.accumulated_weight = accumulated_weight ? accumulated_weight->Clone(storage) : nullptr;
      object.expression = expression ? expression->Clone(storage) : nullptr;
      return object;
    }
  };

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      bool cont = identifier_->Accept(visitor);
      if (auto *properties = std::get_if<std::unordered_map<query::PropertyIx, query::Expression *>>(&properties_)) {
        for (auto &property : *properties) {
          if (cont) {
            cont = property.second->Accept(visitor);
          }
        }
      } else {
        std::get<ParameterLookup *>(properties_)->Accept(visitor);
      }
      if (cont && lower_bound_) {
        cont = lower_bound_->Accept(visitor);
      }
      if (cont && upper_bound_) {
        cont = upper_bound_->Accept(visitor);
      }
      if (cont && total_weight_) {
        total_weight_->Accept(visitor);
      }
      if (cont && limit_) {
        cont = limit_->Accept(visitor);
      }
    }
    return visitor.PostVisit(*this);
  }

  bool IsVariable() const {
    switch (type_) {
      case Type::DEPTH_FIRST:
      case Type::BREADTH_FIRST:
      case Type::WEIGHTED_SHORTEST_PATH:
      case Type::ALL_SHORTEST_PATHS:
      case Type::KSHORTEST:
      case Type::PRUNING_BFS:
        return true;
      case Type::SINGLE:
        return false;
    }
  }

  memgraph::query::EdgeAtom::Type type_{Type::SINGLE};
  memgraph::query::EdgeAtom::Direction direction_{Direction::BOTH};
  std::vector<QueryEdgeType> edge_types_;
  std::variant<std::unordered_map<memgraph::query::PropertyIx, memgraph::query::Expression *>,
               memgraph::query::ParameterLookup *>
      properties_;
  /// Evaluates to lower bound in variable length expands.
  memgraph::query::Expression *lower_bound_{nullptr};
  /// Evaluated to upper bound in variable length expands.
  memgraph::query::Expression *upper_bound_{nullptr};
  /// Filter lambda for variable length expands. Can have an empty expression, but identifiers must be valid, because an
  /// optimization pass may inline other expressions into this lambda.
  memgraph::query::EdgeAtom::Lambda filter_lambda_;
  /// Mandatory for WSHORTEST and ALLSHORTEST, optional for KSHORTEST, unset otherwise. Where set, its
  /// expression and identifiers must be valid.
  memgraph::query::EdgeAtom::Lambda weight_lambda_;
  /// Variable where a weighted expansion's total path weight will be stored. Set whenever
  /// `weight_lambda_` is, named by the query or anonymous.
  memgraph::query::Identifier *total_weight_{nullptr};
  /// Limit for the number of paths returned in kshortest path expansion.
  memgraph::query::Expression *limit_{nullptr};

  EdgeAtom *Clone(AstStorage *storage) const override {
    EdgeAtom *object = storage->Create<EdgeAtom>();
    object->identifier_ = identifier_ ? identifier_->Clone(storage) : nullptr;
    object->type_ = type_;
    object->direction_ = direction_;
    object->edge_types_.resize(edge_types_.size());
    for (auto i = 0; i < object->edge_types_.size(); ++i) {
      auto const clone_edge_type = utils::Overloaded{
          [&](EdgeTypeIx const &edge_type) { object->edge_types_[i] = storage->GetEdgeTypeIx(edge_type.name); },
          [&](Expression const *edge_type) { object->edge_types_[i] = edge_type->Clone(storage); },
      };
      std::visit(clone_edge_type, edge_types_[i]);
    }
    if (const auto *properties = std::get_if<std::unordered_map<PropertyIx, Expression *>>(&properties_)) {
      auto &new_obj_properties = std::get<std::unordered_map<PropertyIx, Expression *>>(object->properties_);
      for (const auto &[property, value_expression] : *properties) {
        PropertyIx key = storage->GetPropertyIx(property.name);
        new_obj_properties[key] = value_expression->Clone(storage);
      }
    } else {
      object->properties_ = std::get<ParameterLookup *>(properties_)->Clone(storage);
    }
    object->lower_bound_ = lower_bound_ ? lower_bound_->Clone(storage) : nullptr;
    object->upper_bound_ = upper_bound_ ? upper_bound_->Clone(storage) : nullptr;
    object->filter_lambda_ = filter_lambda_.Clone(storage);
    object->weight_lambda_ = weight_lambda_.Clone(storage);
    object->total_weight_ = total_weight_ ? total_weight_->Clone(storage) : nullptr;
    object->limit_ = limit_ ? limit_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  using PatternAtom::PatternAtom;

  EdgeAtom(Identifier *identifier, Type type, Direction direction)
      : PatternAtom(identifier), type_(type), direction_(direction) {}

  // Creates an edge atom for a SINGLE expansion with the given .
  EdgeAtom(Identifier *identifier, Type type, Direction direction, const std::vector<QueryEdgeType> &edge_types)
      : PatternAtom(identifier), type_(type), direction_(direction), edge_types_(edge_types) {}

 private:
  friend class AstStorage;
};

class Clause : public memgraph::query::Tree, public utils::Visitable<HierarchicalTreeVisitor> {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  using utils::Visitable<HierarchicalTreeVisitor>::Accept;

  Clause() = default;

  Clause *Clone(AstStorage *storage) const override = 0;

 private:
  friend class AstStorage;
};

class SingleQuery : public memgraph::query::Tree, public utils::Visitable<HierarchicalTreeVisitor> {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  using utils::Visitable<HierarchicalTreeVisitor>::Accept;

  SingleQuery() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      for (auto &clause : clauses_) {
        if (!clause->Accept(visitor)) break;
      }
    }
    return visitor.PostVisit(*this);
  }

  std::vector<memgraph::query::Clause *> clauses_;
  bool has_update{};  // used during antlr -> ast conversion for semantic analysis (unused after that)

  SingleQuery *Clone(AstStorage *storage) const override {
    SingleQuery *object = storage->Create<SingleQuery>();
    object->clauses_.resize(clauses_.size());
    for (auto i4 = 0; i4 < clauses_.size(); ++i4) {
      object->clauses_[i4] = clauses_[i4] ? clauses_[i4]->Clone(storage) : nullptr;
    }
    object->has_update = has_update;
    return object;
  }

 private:
  friend class AstStorage;
};

class CypherUnion : public memgraph::query::Tree, public utils::Visitable<HierarchicalTreeVisitor> {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  using utils::Visitable<HierarchicalTreeVisitor>::Accept;

  CypherUnion() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      single_query_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  memgraph::query::SingleQuery *single_query_{nullptr};
  bool distinct_{false};
  /// Holds symbols that are created during symbol generation phase. These symbols are used when UNION/UNION ALL
  /// combines single query results.
  std::vector<Symbol> union_symbols_;

  CypherUnion *Clone(AstStorage *storage) const override {
    CypherUnion *object = storage->Create<CypherUnion>();
    object->single_query_ = single_query_ ? single_query_->Clone(storage) : nullptr;
    object->distinct_ = distinct_;
    object->union_symbols_ = union_symbols_;
    return object;
  }

 protected:
  explicit CypherUnion(bool distinct) : distinct_(distinct) {}

  CypherUnion(bool distinct, SingleQuery *single_query, std::vector<Symbol> union_symbols)
      : single_query_(single_query), distinct_(distinct), union_symbols_(union_symbols) {}

 private:
  friend class AstStorage;
};

struct PropertyIxPath {
  PropertyIxPath(std::vector<memgraph::query::PropertyIx> path) : path{std::move(path)} {}

  PropertyIxPath(std::initializer_list<memgraph::query::PropertyIx> path) : path{std::move(path)} {}

  std::vector<memgraph::query::PropertyIx> path;

  auto AsPathString() const -> std::string {
    return utils::Join(path | ranges::views::transform(&PropertyIx::name), ".");
  }

  auto Clone(AstStorage *storage) const -> PropertyIxPath;
  friend bool operator==(PropertyIxPath const &, PropertyIxPath const &) = default;
  friend bool operator<(PropertyIxPath const &, PropertyIxPath const &) = default;
  friend auto operator<=>(PropertyIxPath const &, PropertyIxPath const &) = default;
};

struct IndexHint {
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const { return kType; }

  enum class IndexType { LABEL, LABEL_PROPERTIES, POINT, VERTEX_PROPERTY };

  memgraph::query::IndexHint::IndexType index_type_;
  memgraph::query::LabelIx label_ix_;
  // This is not the exact properies of the index, it is the prefix (which might be exact)
  std::vector<PropertyIxPath> property_ixs_;

  IndexHint Clone(AstStorage *storage) const;
};

struct PreQueryDirectives {
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const { return kType; }

  /// Index hints
  std::vector<memgraph::query::IndexHint> index_hints_;
  /// Hops limit
  memgraph::query::Expression *hops_limit_{nullptr};
  /// Commit frequency
  memgraph::query::Expression *commit_frequency_{nullptr};
  /// Parallel execution
  bool parallel_execution_{false};
  memgraph::query::Expression *num_threads_{nullptr};
  /// USING BRANCH: an Expression, like the branch name of the branch statements, because the AST is cached.
  memgraph::query::Expression *branch_target_{nullptr};

  PreQueryDirectives Clone(AstStorage *storage) const {
    PreQueryDirectives object;
    object.index_hints_.resize(index_hints_.size());
    for (auto i = 0; i < index_hints_.size(); ++i) {
      object.index_hints_[i] = index_hints_[i].Clone(storage);
    }
    object.hops_limit_ = hops_limit_ ? hops_limit_->Clone(storage) : nullptr;
    object.commit_frequency_ = commit_frequency_ ? commit_frequency_->Clone(storage) : nullptr;
    object.parallel_execution_ = parallel_execution_;
    object.num_threads_ = num_threads_ ? num_threads_->Clone(storage) : nullptr;
    object.branch_target_ = branch_target_ ? branch_target_->Clone(storage) : nullptr;
    return object;
  }
};

class CypherQuery : public memgraph::query::Query, public utils::Visitable<HierarchicalTreeVisitor> {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  CypherQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = PlannerShaped{.commits = true},
            .branch = pre_query_directives_.parallel_execution_ ? BranchPolicy::kParallelRefusedOnBranch
                                                                : BranchPolicy::kAllowed};
  }

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      single_query_->Accept(visitor);
      for (auto *cypher_union : cypher_unions_) {
        cypher_union->Accept(visitor);
      }
    }

    return visitor.PostVisit(*this);
  }

  /// First and potentially only query.
  memgraph::query::SingleQuery *single_query_{nullptr};
  /// Contains remaining queries that should form and union with `single_query_`.
  std::vector<memgraph::query::CypherUnion *> cypher_unions_;
  /// Memory limit
  memgraph::query::Expression *memory_limit_{nullptr};
  size_t memory_scale_{1024U};
  /// Using statement
  memgraph::query::PreQueryDirectives pre_query_directives_;

  CypherQuery *Clone(AstStorage *storage) const override {
    CypherQuery *object = storage->Create<CypherQuery>();
    object->single_query_ = single_query_ ? single_query_->Clone(storage) : nullptr;
    object->cypher_unions_.resize(cypher_unions_.size());
    for (auto i5 = 0; i5 < cypher_unions_.size(); ++i5) {
      object->cypher_unions_[i5] = cypher_unions_[i5] ? cypher_unions_[i5]->Clone(storage) : nullptr;
    }
    object->memory_limit_ = memory_limit_ ? memory_limit_->Clone(storage) : nullptr;
    object->memory_scale_ = memory_scale_;
    object->pre_query_directives_ = pre_query_directives_.Clone(storage);
    return object;
  }

 private:
  friend class AstStorage;
};

class ExplainQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  ExplainQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = FixedAccess{.access = HeldAccess::kRead},
            .branch = cypher_query_ != nullptr ? cypher_query_->Traits().branch : BranchPolicy::kAllowed};
  }

  /// The CypherQuery to explain.
  memgraph::query::CypherQuery *cypher_query_{nullptr};

  ExplainQuery *Clone(AstStorage *storage) const override {
    ExplainQuery *object = storage->Create<ExplainQuery>();
    object->cypher_query_ = cypher_query_ ? cypher_query_->Clone(storage) : nullptr;
    return object;
  }

 private:
  friend class AstStorage;
};

class ProfileQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  ProfileQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = PlannerShaped{.commits = false},
            .branch = cypher_query_ != nullptr ? cypher_query_->Traits().branch : BranchPolicy::kAllowed};
  }

  /// The CypherQuery to profile.
  memgraph::query::CypherQuery *cypher_query_{nullptr};

  ProfileQuery *Clone(AstStorage *storage) const override {
    ProfileQuery *object = storage->Create<ProfileQuery>();
    object->cypher_query_ = cypher_query_ ? cypher_query_->Clone(storage) : nullptr;
    return object;
  }

 private:
  friend class AstStorage;
};

class IndexQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class Action { CREATE, DROP };

  IndexQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = IndexDdl{.creating = action_ == Action::CREATE}, .branch = BranchPolicy::kRefusedOnBranch};
  }

  memgraph::query::IndexQuery::Action action_{Action::CREATE};
  memgraph::query::LabelIx label_;
  std::vector<query::PropertyIxPath> properties_;
  std::optional<std::string> name_;
  // Raw key/value pairs from `WITH CONFIG { ... }`. Resolved to an IndexOrder at execution time
  // (can't be resolved here: string literals are stripped into parameters, and the AST is cached
  // across calls — evaluating at parse time would bake the first call's parameters into the cache).
  // For CREATE: absent/empty => IndexOrder::ASC.
  // For DROP:   absent/empty => drop both ASC and DESC for (label, properties).
  std::unordered_map<Expression *, Expression *> config_;
  bool is_global_ = false;

  IndexQuery *Clone(AstStorage *storage) const override {
    IndexQuery *object = storage->Create<IndexQuery>();
    object->action_ = action_;
    object->label_ = storage->GetLabelIx(label_.name);
    object->properties_.reserve(properties_.size());
    for (auto const &prop_path : properties_) {
      object->properties_.emplace_back(prop_path.Clone(storage));
    }
    object->name_ = name_;
    for (auto const &[key_expr, value_expr] : config_) {
      object->config_.emplace(key_expr->Clone(storage), value_expr->Clone(storage));
    }
    object->is_global_ = is_global_;
    return object;
  }

 protected:
  IndexQuery(Action action, LabelIx label, std::vector<PropertyIxPath> properties)
      : action_(action), label_(std::move(label)), properties_(std::move(properties)) {}

 private:
  friend class AstStorage;
};

class EdgeIndexQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class Action { CREATE, DROP };

  EdgeIndexQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = IndexDdl{.creating = action_ == Action::CREATE}, .branch = BranchPolicy::kRefusedOnBranch};
  }

  memgraph::query::EdgeIndexQuery::Action action_{Action::CREATE};
  memgraph::query::EdgeTypeIx edge_type_;
  std::vector<memgraph::query::PropertyIx> properties_;
  bool global_{false};
  std::optional<std::string> name_;

  EdgeIndexQuery *Clone(AstStorage *storage) const override {
    EdgeIndexQuery *object = storage->Create<EdgeIndexQuery>();
    object->action_ = action_;
    object->edge_type_ = storage->GetEdgeTypeIx(edge_type_.name);
    object->properties_.resize(properties_.size());
    for (auto i = 0; i < object->properties_.size(); ++i) {
      object->properties_[i] = storage->GetPropertyIx(properties_[i].name);
    }
    object->global_ = global_;
    object->name_ = name_;
    return object;
  }

 protected:
  EdgeIndexQuery(Action action, EdgeTypeIx edge_type, std::vector<memgraph::query::PropertyIx> properties)
      : action_(action), edge_type_(edge_type), properties_(std::move(properties)) {}

 private:
  friend class AstStorage;
};

class PointIndexQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class Action { CREATE, DROP };

  PointIndexQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = FixedAccess{.access = HeldAccess::kUnique}, .branch = BranchPolicy::kRefusedOnBranch};
  }

  memgraph::query::PointIndexQuery::Action action_;
  memgraph::query::LabelIx label_;
  memgraph::query::PropertyIx property_;

  PointIndexQuery *Clone(AstStorage *storage) const override {
    PointIndexQuery *object = storage->Create<PointIndexQuery>();
    object->action_ = action_;
    object->label_ = storage->GetLabelIx(label_.name);
    object->property_ = storage->GetPropertyIx(property_.name);
    return object;
  }

 protected:
  PointIndexQuery(Action action, LabelIx label, PropertyIx property)
      : action_(action), label_(std::move(label)), property_(std::move(property)) {}

 private:
  friend class AstStorage;
};

class TextIndexQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class Action { CREATE, DROP };

  TextIndexQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = FixedAccess{.access = HeldAccess::kUnique}, .branch = BranchPolicy::kRefusedOnBranch};
  }

  memgraph::query::TextIndexQuery::Action action_;
  memgraph::query::LabelIx label_;
  std::vector<memgraph::query::PropertyIx> properties_;
  std::string index_name_;

  TextIndexQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<TextIndexQuery>();
    object->action_ = action_;
    object->label_ = label_;
    object->index_name_ = index_name_;
    object->properties_ = properties_;
    return object;
  }

 protected:
  TextIndexQuery(Action action, LabelIx label, std::string index_name)
      : action_(action), label_(std::move(label)), index_name_(index_name) {}

 private:
  friend class AstStorage;
};

class CreateTextEdgeIndexQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  CreateTextEdgeIndexQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = FixedAccess{.access = HeldAccess::kUnique}, .branch = BranchPolicy::kRefusedOnBranch};
  }

  memgraph::query::EdgeTypeIx edge_type_;
  std::vector<memgraph::query::PropertyIx> properties_;
  std::string index_name_;

  CreateTextEdgeIndexQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<CreateTextEdgeIndexQuery>();
    object->edge_type_ = edge_type_;
    object->index_name_ = index_name_;
    object->properties_ = properties_;
    return object;
  }

 protected:
  CreateTextEdgeIndexQuery(EdgeTypeIx edge_type, std::vector<PropertyIx> properties, std::string index_name)
      : edge_type_(std::move(edge_type)), properties_(std::move(properties)), index_name_(std::move(index_name)) {}

 private:
  friend class AstStorage;
};

using ConfigMap = std::unordered_map<Expression *, Expression *>;

class VectorIndexQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class Action { CREATE, DROP };

  VectorIndexQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = FixedAccess{.access = HeldAccess::kUnique}, .branch = BranchPolicy::kRefusedOnBranch};
  }

  memgraph::query::VectorIndexQuery::Action action_;
  std::string index_name_;
  storage::VectorMatchMode label_mode_{storage::VectorMatchMode::SINGLE};
  std::vector<memgraph::query::LabelIx> labels_;
  memgraph::query::PropertyIx property_;
  std::variant<ConfigMap, Expression *> config_;

  VectorIndexQuery *Clone(AstStorage *storage) const override {
    VectorIndexQuery *object = storage->Create<VectorIndexQuery>();
    object->action_ = action_;
    object->index_name_ = index_name_;
    object->label_mode_ = label_mode_;
    for (const auto &label : labels_) {
      object->labels_.push_back(storage->GetLabelIx(label.name));
    }
    object->property_ = storage->GetPropertyIx(property_.name);
    object->config_ =
        std::visit(utils::Overloaded{[storage](const ConfigMap &map) -> std::variant<ConfigMap, Expression *> {
                                       ConfigMap cloned;
                                       for (const auto &[key, value] : map) {
                                         cloned[key->Clone(storage)] = value->Clone(storage);
                                       }
                                       return cloned;
                                     },
                                     [storage](Expression *expr) -> std::variant<ConfigMap, Expression *> {
                                       return expr ? expr->Clone(storage) : nullptr;
                                     }},
                   config_);
    return object;
  }

 protected:
  VectorIndexQuery(Action action, std::string index_name, storage::VectorMatchMode label_mode,
                   std::vector<LabelIx> labels, PropertyIx property, std::variant<ConfigMap, Expression *> config)
      : action_(action),
        index_name_(std::move(index_name)),
        label_mode_(label_mode),
        labels_(std::move(labels)),
        property_(std::move(property)),
        config_(std::move(config)) {}

 private:
  friend class AstStorage;
};

class CreateVectorEdgeIndexQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  CreateVectorEdgeIndexQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = FixedAccess{.access = HeldAccess::kUnique}, .branch = BranchPolicy::kRefusedOnBranch};
  }

  std::string index_name_;
  storage::VectorMatchMode edge_type_mode_{storage::VectorMatchMode::SINGLE};
  std::vector<memgraph::query::EdgeTypeIx> edge_types_;
  memgraph::query::PropertyIx property_;
  std::variant<ConfigMap, Expression *> config_;

  CreateVectorEdgeIndexQuery *Clone(AstStorage *storage) const override {
    CreateVectorEdgeIndexQuery *object = storage->Create<CreateVectorEdgeIndexQuery>();
    object->index_name_ = index_name_;
    object->edge_type_mode_ = edge_type_mode_;
    for (const auto &et : edge_types_) {
      object->edge_types_.push_back(storage->GetEdgeTypeIx(et.name));
    }
    object->property_ = storage->GetPropertyIx(property_.name);
    object->config_ =
        std::visit(utils::Overloaded{[storage](const ConfigMap &map) -> std::variant<ConfigMap, Expression *> {
                                       ConfigMap cloned;
                                       for (const auto &[key, value] : map) {
                                         cloned[key->Clone(storage)] = value->Clone(storage);
                                       }
                                       return cloned;
                                     },
                                     [storage](Expression *expr) -> std::variant<ConfigMap, Expression *> {
                                       return expr ? expr->Clone(storage) : nullptr;
                                     }},
                   config_);
    return object;
  }

 protected:
  CreateVectorEdgeIndexQuery(std::string index_name, storage::VectorMatchMode edge_type_mode,
                             std::vector<EdgeTypeIx> edge_types, PropertyIx property,
                             std::variant<ConfigMap, Expression *> config)
      : index_name_(std::move(index_name)),
        edge_type_mode_(edge_type_mode),
        edge_types_(std::move(edge_types)),
        property_(std::move(property)),
        config_(std::move(config)) {}

 private:
  friend class AstStorage;
};

class Create : public memgraph::query::Clause {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  Create() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      for (auto &pattern : patterns_) {
        if (!pattern->Accept(visitor)) break;
      }
    }
    return visitor.PostVisit(*this);
  }

  std::vector<memgraph::query::Pattern *> patterns_;

  Create *Clone(AstStorage *storage) const override {
    Create *object = storage->Create<Create>();
    object->patterns_.resize(patterns_.size());
    for (auto i6 = 0; i6 < patterns_.size(); ++i6) {
      object->patterns_[i6] = patterns_[i6] ? patterns_[i6]->Clone(storage) : nullptr;
    }
    return object;
  }

 protected:
  explicit Create(std::vector<Pattern *> patterns) : patterns_(patterns) {}

 private:
  friend class AstStorage;
};

class CallProcedure : public memgraph::query::Clause {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  CallProcedure() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      bool cont = true;
      for (auto &arg : arguments_) {
        if (!arg->Accept(visitor)) {
          cont = false;
          break;
        }
      }
      if (cont) {
        for (auto &ident : result_identifiers_) {
          if (!ident->Accept(visitor)) {
            cont = false;
            break;
          }
        }
      }
      if (cont && where_) {
        where_->Accept(visitor);
      }
    }
    return visitor.PostVisit(*this);
  }

  std::string procedure_name_;
  std::vector<memgraph::query::Expression *> arguments_;
  std::vector<std::string> result_fields_;
  std::vector<memgraph::query::Identifier *> result_identifiers_;
  memgraph::query::Expression *memory_limit_{nullptr};
  size_t memory_scale_{1024U};
  bool void_procedure_{false};
  /// Copied from the procedure's own declaration so that later phases need not take the registry lock
  /// again.
  memgraph::query::GraphAccess graph_access_{memgraph::query::GraphAccess::Read};
  memgraph::query::Where *where_{nullptr};

  CallProcedure *Clone(AstStorage *storage) const override {
    CallProcedure *object = storage->Create<CallProcedure>();
    object->procedure_name_ = procedure_name_;
    object->arguments_.resize(arguments_.size());
    for (auto i7 = 0; i7 < arguments_.size(); ++i7) {
      object->arguments_[i7] = arguments_[i7] ? arguments_[i7]->Clone(storage) : nullptr;
    }
    object->result_fields_ = result_fields_;
    object->result_identifiers_.resize(result_identifiers_.size());
    for (auto i8 = 0; i8 < result_identifiers_.size(); ++i8) {
      object->result_identifiers_[i8] = result_identifiers_[i8] ? result_identifiers_[i8]->Clone(storage) : nullptr;
    }
    object->memory_limit_ = memory_limit_ ? memory_limit_->Clone(storage) : nullptr;
    object->memory_scale_ = memory_scale_;
    object->void_procedure_ = void_procedure_;
    object->graph_access_ = graph_access_;
    object->where_ = where_ ? where_->Clone(storage) : nullptr;
    return object;
  }

 private:
  friend class AstStorage;
};

class Match : public memgraph::query::Clause {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  Match() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      bool cont = true;
      for (auto &pattern : patterns_) {
        if (!pattern->Accept(visitor)) {
          cont = false;
          break;
        }
      }
      if (cont && where_) {
        where_->Accept(visitor);
      }
    }
    return visitor.PostVisit(*this);
  }

  std::vector<memgraph::query::Pattern *> patterns_;
  memgraph::query::Where *where_{nullptr};
  bool optional_{false};

  Match *Clone(AstStorage *storage) const override {
    Match *object = storage->Create<Match>();
    object->patterns_.resize(patterns_.size());
    for (auto i9 = 0; i9 < patterns_.size(); ++i9) {
      object->patterns_[i9] = patterns_[i9] ? patterns_[i9]->Clone(storage) : nullptr;
    }
    object->where_ = where_ ? where_->Clone(storage) : nullptr;
    object->optional_ = optional_;
    return object;
  }

 protected:
  explicit Match(bool optional) : optional_(optional) {}

  Match(bool optional, Where *where, std::vector<Pattern *> patterns)
      : patterns_(patterns), where_(where), optional_(optional) {}

 private:
  friend class AstStorage;
};

struct SortItem {
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const { return kType; }

  memgraph::query::Ordering ordering;
  memgraph::query::Expression *expression;

  SortItem Clone(AstStorage *storage) const {
    SortItem object;
    object.ordering = ordering;
    object.expression = expression ? expression->Clone(storage) : nullptr;
    return object;
  }
};

/// Contents common to @c Return and @c With clauses.
struct ReturnBody {
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const { return kType; }

  /// True if distinct results should be produced.
  bool distinct{false};
  /// True if asterisk was found in the return body.
  bool all_identifiers{false};
  /// Expressions which are used to produce results.
  std::vector<memgraph::query::NamedExpression *> named_expressions;
  /// Expressions used for ordering the results.
  std::vector<memgraph::query::SortItem> order_by;
  /// Optional expression on how many results to skip.
  memgraph::query::Expression *skip{nullptr};
  /// Optional expression on how many results to produce.
  memgraph::query::Expression *limit{nullptr};

  ReturnBody Clone(AstStorage *storage) const {
    ReturnBody object;
    object.distinct = distinct;
    object.all_identifiers = all_identifiers;
    object.named_expressions.resize(named_expressions.size());
    for (auto i10 = 0; i10 < named_expressions.size(); ++i10) {
      object.named_expressions[i10] = named_expressions[i10] ? named_expressions[i10]->Clone(storage) : nullptr;
    }
    object.order_by.resize(order_by.size());
    for (auto i11 = 0; i11 < order_by.size(); ++i11) {
      object.order_by[i11] = order_by[i11].Clone(storage);
    }
    object.skip = skip ? skip->Clone(storage) : nullptr;
    object.limit = limit ? limit->Clone(storage) : nullptr;
    return object;
  }
};

class Return : public memgraph::query::Clause {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  Return() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      bool cont = true;
      for (auto &expr : body_.named_expressions) {
        if (!expr->Accept(visitor)) {
          cont = false;
          break;
        }
      }
      if (cont) {
        for (auto &order_by : body_.order_by) {
          if (!order_by.expression->Accept(visitor)) {
            cont = false;
            break;
          }
        }
      }
      if (cont && body_.skip) cont = body_.skip->Accept(visitor);
      if (cont && body_.limit) cont = body_.limit->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  memgraph::query::ReturnBody body_;

  Return *Clone(AstStorage *storage) const override {
    Return *object = storage->Create<Return>();
    object->body_ = body_.Clone(storage);
    return object;
  }

 protected:
  explicit Return(ReturnBody &body) : body_(body) {}

 private:
  friend class AstStorage;
};

class With : public memgraph::query::Clause {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  With() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      bool cont = true;
      for (auto &expr : body_.named_expressions) {
        if (!expr->Accept(visitor)) {
          cont = false;
          break;
        }
      }
      if (cont) {
        for (auto &order_by : body_.order_by) {
          if (!order_by.expression->Accept(visitor)) {
            cont = false;
            break;
          }
        }
      }
      if (cont && where_) cont = where_->Accept(visitor);
      if (cont && body_.skip) cont = body_.skip->Accept(visitor);
      if (cont && body_.limit) cont = body_.limit->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  memgraph::query::ReturnBody body_;
  memgraph::query::Where *where_{nullptr};

  With *Clone(AstStorage *storage) const override {
    With *object = storage->Create<With>();
    object->body_ = body_.Clone(storage);
    object->where_ = where_ ? where_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  With(ReturnBody &body, Where *where) : body_(body), where_(where) {}

 private:
  friend class AstStorage;
};

class Delete : public memgraph::query::Clause {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  Delete() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      for (auto &expr : expressions_) {
        if (!expr->Accept(visitor)) break;
      }
    }
    return visitor.PostVisit(*this);
  }

  std::vector<memgraph::query::Expression *> expressions_;
  bool detach_{false};

  Delete *Clone(AstStorage *storage) const override {
    Delete *object = storage->Create<Delete>();
    object->expressions_.resize(expressions_.size());
    for (auto i12 = 0; i12 < expressions_.size(); ++i12) {
      object->expressions_[i12] = expressions_[i12] ? expressions_[i12]->Clone(storage) : nullptr;
    }
    object->detach_ = detach_;
    return object;
  }

 protected:
  Delete(bool detach, std::vector<Expression *> expressions) : expressions_(expressions), detach_(detach) {}

 private:
  friend class AstStorage;
};

/// The property a SET or REMOVE item writes: `n.key` or `n[key]`.
using PropertyTarget = std::variant<PropertyLookup *, SubscriptOperator *>;

inline PropertyTarget ClonePropertyTarget(const PropertyTarget &target, AstStorage *storage) {
  return std::visit([storage](auto *lookup) -> PropertyTarget { return lookup ? lookup->Clone(storage) : lookup; },
                    target);
}

/// What a dynamic property key of the wrong type reports. A literal key is caught when the query is parsed and
/// any other key per row, and the two must agree: a reader cannot tell which check a key reached.
std::string DynamicPropertyKeyTypeError(TypedValue::Type type);

class SetProperty : public memgraph::query::Clause {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  SetProperty() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      std::visit([&visitor](auto *lookup) { return lookup->Accept(visitor); }, target_) && expression_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  PropertyTarget target_;
  memgraph::query::Expression *expression_{nullptr};

  SetProperty *Clone(AstStorage *storage) const override {
    SetProperty *object = storage->Create<SetProperty>();
    object->target_ = ClonePropertyTarget(target_, storage);
    object->expression_ = expression_ ? expression_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  SetProperty(PropertyLookup *property_lookup, Expression *expression)
      : target_(property_lookup), expression_(expression) {}

 private:
  friend class AstStorage;
};

class SetProperties : public memgraph::query::Clause {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  SetProperties() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      identifier_->Accept(visitor) && expression_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  memgraph::query::Identifier *identifier_{nullptr};
  memgraph::query::Expression *expression_{nullptr};
  bool update_{false};

  SetProperties *Clone(AstStorage *storage) const override {
    SetProperties *object = storage->Create<SetProperties>();
    object->identifier_ = identifier_ ? identifier_->Clone(storage) : nullptr;
    object->expression_ = expression_ ? expression_->Clone(storage) : nullptr;
    object->update_ = update_;
    return object;
  }

 protected:
  SetProperties(Identifier *identifier, Expression *expression, bool update = false)
      : identifier_(identifier), expression_(expression), update_(update) {}

 private:
  friend class AstStorage;
};

class SetLabels : public memgraph::query::Clause {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  SetLabels() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      identifier_->Accept(visitor);
      for (auto &label : labels_) {
        if (auto *expression = std::get_if<Expression *>(&label)) (*expression)->Accept(visitor);
      }
    }
    return visitor.PostVisit(*this);
  }

  memgraph::query::Identifier *identifier_{nullptr};
  std::vector<QueryLabelType> labels_;

  SetLabels *Clone(AstStorage *storage) const override {
    SetLabels *object = storage->Create<SetLabels>();
    object->identifier_ = identifier_ ? identifier_->Clone(storage) : nullptr;
    object->labels_.resize(labels_.size());
    for (auto i = 0; i < object->labels_.size(); ++i) {
      if (const auto *label = std::get_if<LabelIx>(&labels_[i])) {
        object->labels_[i] = storage->GetLabelIx(label->name);
      } else {
        object->labels_[i] = std::get<Expression *>(labels_[i])->Clone(storage);
      }
    }
    return object;
  }

 protected:
  SetLabels(Identifier *identifier, std::vector<QueryLabelType> labels)
      : identifier_(identifier), labels_(std::move(labels)) {}

 private:
  friend class AstStorage;
};

class RemoveProperty : public memgraph::query::Clause {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  RemoveProperty() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      std::visit([&visitor](auto *lookup) { return lookup->Accept(visitor); }, target_);
    }
    return visitor.PostVisit(*this);
  }

  PropertyTarget target_;

  RemoveProperty *Clone(AstStorage *storage) const override {
    RemoveProperty *object = storage->Create<RemoveProperty>();
    object->target_ = ClonePropertyTarget(target_, storage);
    return object;
  }

 protected:
  explicit RemoveProperty(PropertyLookup *property_lookup) : target_(property_lookup) {}

 private:
  friend class AstStorage;
};

class RemoveLabels : public memgraph::query::Clause {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  RemoveLabels() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      identifier_->Accept(visitor);
      for (auto &label : labels_) {
        if (auto *expression = std::get_if<Expression *>(&label)) (*expression)->Accept(visitor);
      }
    }
    return visitor.PostVisit(*this);
  }

  memgraph::query::Identifier *identifier_{nullptr};
  std::vector<QueryLabelType> labels_;

  RemoveLabels *Clone(AstStorage *storage) const override {
    RemoveLabels *object = storage->Create<RemoveLabels>();
    object->identifier_ = identifier_ ? identifier_->Clone(storage) : nullptr;
    object->labels_.resize(labels_.size());
    for (auto i = 0; i < object->labels_.size(); ++i) {
      if (const auto *label = std::get_if<LabelIx>(&labels_[i])) {
        object->labels_[i] = storage->GetLabelIx(label->name);
      } else {
        object->labels_[i] = std::get<Expression *>(labels_[i])->Clone(storage);
      }
    }
    return object;
  }

 protected:
  RemoveLabels(Identifier *identifier, std::vector<QueryLabelType> labels)
      : identifier_(identifier), labels_(std::move(labels)) {}

 private:
  friend class AstStorage;
};

class Merge : public memgraph::query::Clause {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  Merge() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      bool cont = pattern_->Accept(visitor);
      if (cont) {
        for (auto &set : on_match_) {
          if (!set->Accept(visitor)) {
            cont = false;
            break;
          }
        }
      }
      if (cont) {
        for (auto &set : on_create_) {
          if (!set->Accept(visitor)) {
            cont = false;
            break;
          }
        }
      }
    }
    return visitor.PostVisit(*this);
  }

  memgraph::query::Pattern *pattern_{nullptr};
  std::vector<memgraph::query::Clause *> on_match_;
  std::vector<memgraph::query::Clause *> on_create_;

  Merge *Clone(AstStorage *storage) const override {
    Merge *object = storage->Create<Merge>();
    object->pattern_ = pattern_ ? pattern_->Clone(storage) : nullptr;
    object->on_match_.resize(on_match_.size());
    for (auto i13 = 0; i13 < on_match_.size(); ++i13) {
      object->on_match_[i13] = on_match_[i13] ? on_match_[i13]->Clone(storage) : nullptr;
    }
    object->on_create_.resize(on_create_.size());
    for (auto i14 = 0; i14 < on_create_.size(); ++i14) {
      object->on_create_[i14] = on_create_[i14] ? on_create_[i14]->Clone(storage) : nullptr;
    }
    return object;
  }

 protected:
  Merge(Pattern *pattern, std::vector<Clause *> on_match, std::vector<Clause *> on_create)
      : pattern_(pattern), on_match_(on_match), on_create_(on_create) {}

 private:
  friend class AstStorage;
};

class Unwind : public memgraph::query::Clause {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  Unwind() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      named_expression_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  memgraph::query::NamedExpression *named_expression_{nullptr};

  Unwind *Clone(AstStorage *storage) const override {
    Unwind *object = storage->Create<Unwind>();
    object->named_expression_ = named_expression_ ? named_expression_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  explicit Unwind(NamedExpression *named_expression) : named_expression_(named_expression) {
    DMG_ASSERT(named_expression, "Unwind cannot take nullptr for named_expression");
  }

 private:
  friend class AstStorage;
};

class DatabaseInfoQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class InfoType { INDEX, CONSTRAINT, EDGE_TYPES, NODE_LABELS, METRICS, VECTOR_INDEX };

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}}; }

  memgraph::query::DatabaseInfoQuery::InfoType info_type_;

  DatabaseInfoQuery *Clone(AstStorage *storage) const override {
    DatabaseInfoQuery *object = storage->Create<DatabaseInfoQuery>();
    object->info_type_ = info_type_;
    return object;
  }
};

class SystemInfoQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class InfoType { STORAGE, BUILD, ACTIVE_USERS, LICENSE, FIPS };

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .operates_on_graph_data = false}; }

  memgraph::query::SystemInfoQuery::InfoType info_type_;
  std::optional<std::string> database_;
  bool is_current_database_{false};

  SystemInfoQuery *Clone(AstStorage *storage) const override {
    SystemInfoQuery *object = storage->Create<SystemInfoQuery>();
    object->info_type_ = info_type_;
    object->database_ = database_;
    object->is_current_database_ = is_current_database_;
    return object;
  }
};

struct Constraint {
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const { return kType; }

  enum class Type { EXISTS, UNIQUE, NODE_KEY, TYPE };

  memgraph::query::Constraint::Type type;
  std::optional<storage::TypeConstraintKind> type_constraint;
  memgraph::query::LabelIx label;
  std::vector<memgraph::query::PropertyIx> properties;

  Constraint Clone(AstStorage *storage) const {
    Constraint object;
    object.type = type;
    object.type_constraint = type_constraint;
    object.label = storage->GetLabelIx(label.name);
    object.properties.resize(properties.size());
    for (auto i = 0; i < object.properties.size(); ++i) {
      object.properties[i] = storage->GetPropertyIx(properties[i].name);
    }
    return object;
  }
};

class ConstraintQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class ActionType { CREATE, DROP };

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = ConstraintDdl{}, .branch = BranchPolicy::kRefusedOnBranch}; }

  memgraph::query::ConstraintQuery::ActionType action_type_;
  memgraph::query::Constraint constraint_;
  std::optional<std::string> name_;

  ConstraintQuery *Clone(AstStorage *storage) const override {
    ConstraintQuery *object = storage->Create<ConstraintQuery>();
    object->action_type_ = action_type_;
    object->constraint_ = constraint_.Clone(storage);
    object->name_ = name_;
    return object;
  }
};

class DumpQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = FixedAccess{.access = HeldAccess::kRead}}; }

  DumpQuery *Clone(AstStorage *storage) const override {
    DumpQuery *object = storage->Create<DumpQuery>();
    return object;
  }
};

class ReplicationQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class Action { SET_REPLICATION_ROLE, REGISTER_REPLICA, DROP_REPLICA };

  enum class ReplicationRole { MAIN, REPLICA };

  enum class SyncMode { SYNC, ASYNC, STRICT_SYNC };

  ReplicationQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .operates_on_graph_data = false}; }

  Action action_;
  ReplicationRole role_;
  std::string instance_name_;
  Expression *socket_address_{nullptr};
  Expression *coordinator_socket_address_{nullptr};
  Expression *port_{nullptr};
  SyncMode sync_mode_;

  ReplicationQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<ReplicationQuery>();
    object->action_ = action_;
    object->role_ = role_;
    object->instance_name_ = instance_name_;
    object->socket_address_ = socket_address_ ? socket_address_->Clone(storage) : nullptr;
    object->port_ = port_ ? port_->Clone(storage) : nullptr;
    object->sync_mode_ = sync_mode_;
    object->coordinator_socket_address_ =
        coordinator_socket_address_ ? coordinator_socket_address_->Clone(storage) : nullptr;

    return object;
  }

 private:
  friend class AstStorage;
};

class ReplicationInfoQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class Action { SHOW_REPLICATION_ROLE, SHOW_REPLICAS };

  ReplicationInfoQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .operates_on_graph_data = false}; }

  memgraph::query::ReplicationInfoQuery::Action action_;

  ReplicationInfoQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<ReplicationInfoQuery>();
    object->action_ = action_;
    return object;
  }

 private:
  friend class AstStorage;
};

class CoordinatorQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class Action : uint8_t {
    REGISTER_INSTANCE,
    UNREGISTER_INSTANCE,
    SET_INSTANCE_TO_MAIN,
    SHOW_INSTANCE,
    SHOW_INSTANCES,
    ADD_COORDINATOR_INSTANCE,
    REMOVE_COORDINATOR_INSTANCE,
    DEMOTE_INSTANCE,
    FORCE_RESET_CLUSTER_STATE,
    YIELD_LEADERSHIP,
    SET_COORDINATOR_SETTING,
    SHOW_COORDINATOR_SETTINGS,
    SHOW_REPLICATION_LAG,
    UPDATE_CONFIG,
    SHOW_ROUTING_TABLE
  };

  enum class SyncMode : uint8_t { SYNC, ASYNC, STRICT_SYNC };

  CoordinatorQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .operates_on_graph_data = false}; }

  Action action_;
  std::string instance_name_{};
  ConfigMap configs_;
  Expression *coordinator_id_{nullptr};
  SyncMode sync_mode_;
  Expression *setting_name_{nullptr};
  Expression *setting_value_{nullptr};

  CoordinatorQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<CoordinatorQuery>();

    object->action_ = action_;
    object->instance_name_ = instance_name_;
    object->coordinator_id_ = coordinator_id_ ? coordinator_id_->Clone(storage) : nullptr;
    object->sync_mode_ = sync_mode_;
    for (const auto &[key, value] : configs_) {
      object->configs_[key->Clone(storage)] = value->Clone(storage);
    }
    object->setting_name_ = setting_name_ ? setting_name_->Clone(storage) : nullptr;
    object->setting_value_ = setting_value_ ? setting_value_->Clone(storage) : nullptr;

    return object;
  }

 private:
  friend class AstStorage;
};

class DropAllIndexesQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DropAllIndexesQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = FixedAccess{.access = HeldAccess::kUnique}, .branch = BranchPolicy::kRefusedOnBranch};
  }

  DropAllIndexesQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<DropAllIndexesQuery>();
    return object;
  }

 private:
  friend class AstStorage;
};

class DropAllConstraintsQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DropAllConstraintsQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = FixedAccess{.access = HeldAccess::kUnique}, .branch = BranchPolicy::kRefusedOnBranch};
  }

  DropAllConstraintsQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<DropAllConstraintsQuery>();
    return object;
  }

 private:
  friend class AstStorage;
};

class DropGraphQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DropGraphQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = FixedAccess{.access = HeldAccess::kUnique}, .branch = BranchPolicy::kReplacesBranchData};
  }

  DropGraphQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<DropGraphQuery>();
    return object;
  }

 private:
  friend class AstStorage;
};

class EdgeImportModeQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class Status { ACTIVE, INACTIVE };

  EdgeImportModeQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .branch = BranchPolicy::kRefusedOnBranch}; }

  memgraph::query::EdgeImportModeQuery::Status status_;

  EdgeImportModeQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<EdgeImportModeQuery>();
    object->status_ = status_;
    return object;
  }

 private:
  friend class AstStorage;
};

class LockPathQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class Action { LOCK_PATH, UNLOCK_PATH, STATUS };

  LockPathQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = NoAccess{}, .operates_on_graph_data = false, .branch = BranchPolicy::kRunsOnMain};
  }

  memgraph::query::LockPathQuery::Action action_;

  LockPathQuery *Clone(AstStorage *storage) const override {
    LockPathQuery *object = storage->Create<LockPathQuery>();
    object->action_ = action_;
    return object;
  }

 private:
  friend class AstStorage;
};

class LoadCsv : public memgraph::query::Clause {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  LoadCsv() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      row_var_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  memgraph::query::Expression *file_;
  bool with_header_;
  bool ignore_bad_;
  memgraph::query::Expression *delimiter_{nullptr};
  memgraph::query::Expression *quote_{nullptr};
  memgraph::query::Expression *nullif_{nullptr};
  memgraph::query::Identifier *row_var_{nullptr};
  ConfigMap configs_;

  LoadCsv *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<LoadCsv>();
    object->file_ = file_ ? file_->Clone(storage) : nullptr;
    object->with_header_ = with_header_;
    object->ignore_bad_ = ignore_bad_;
    object->delimiter_ = delimiter_ ? delimiter_->Clone(storage) : nullptr;
    object->quote_ = quote_ ? quote_->Clone(storage) : nullptr;
    object->nullif_ = nullif_;
    object->row_var_ = row_var_ ? row_var_->Clone(storage) : nullptr;
    for (auto const &[key, value] : configs_) {
      object->configs_[key->Clone(storage)] = value->Clone(storage);
    }
    return object;
  }

 protected:
  explicit LoadCsv(Expression *file, bool with_header, bool ignore_bad, Expression *delimiter, Expression *quote,
                   Expression *nullif, Identifier *row_var)
      : file_(file),
        with_header_(with_header),
        ignore_bad_(ignore_bad),
        delimiter_(delimiter),
        quote_(quote),
        nullif_(nullif),
        row_var_(row_var) {
    DMG_ASSERT(row_var, "LoadCsv cannot take nullptr for identifier");
  }

 private:
  friend class AstStorage;
};

class LoadParquet : public Clause {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  LoadParquet() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      row_var_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  Expression *file_;
  ConfigMap configs_;
  Identifier *row_var_{nullptr};

  LoadParquet *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<LoadParquet>();
    object->file_ = file_ ? file_->Clone(storage) : nullptr;
    for (const auto &[key, value] : configs_) {
      object->configs_[key->Clone(storage)] = value->Clone(storage);
    }
    object->row_var_ = row_var_ ? row_var_->Clone(storage) : nullptr;
    return object;
  }

 protected:
  explicit LoadParquet(Expression *file, Identifier *row_var) : file_(file), row_var_(row_var) {
    DMG_ASSERT(row_var, "LoadParquet cannot take nullptr for identifier");
  }

 private:
  friend class AstStorage;
};

class LoadJsonl : public Clause {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  LoadJsonl() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      row_var_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  Expression *file_;
  Identifier *row_var_{nullptr};
  ConfigMap configs_;

  LoadJsonl *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<LoadJsonl>();
    object->file_ = file_ ? file_->Clone(storage) : nullptr;
    object->row_var_ = row_var_ ? row_var_->Clone(storage) : nullptr;
    for (auto const &[key, value] : configs_) {
      object->configs_[key->Clone(storage)] = value->Clone(storage);
    }
    return object;
  }

 protected:
  explicit LoadJsonl(Expression *file, Identifier *row_var) : file_(file), row_var_(row_var) {
    DMG_ASSERT(row_var, "LoadJsonl cannot take nullptr for identifier");
  }

 private:
  friend class AstStorage;
};

class FreeMemoryQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = NoAccess{}, .operates_on_graph_data = false, .branch = BranchPolicy::kRunsOnMain};
  }

  FreeMemoryQuery *Clone(AstStorage *storage) const override {
    FreeMemoryQuery *object = storage->Create<FreeMemoryQuery>();
    return object;
  }
};

class TriggerQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class Action : uint8_t { CREATE_TRIGGER, DROP_TRIGGER, SHOW_TRIGGERS };

  enum class EventType : uint8_t {
    ANY,
    VERTEX_CREATE,
    EDGE_CREATE,
    CREATE,
    VERTEX_DELETE,
    EDGE_DELETE,
    DELETE,
    VERTEX_UPDATE,
    EDGE_UPDATE,
    UPDATE
  };

  TriggerQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    // Creating a trigger plans the trigger statement and serializes user params through the
    // accessor, but never writes the graph. Showing and dropping work on the trigger store alone.
    auto const branch = action_ == Action::SHOW_TRIGGERS ? BranchPolicy::kAllowed : BranchPolicy::kRefusedOnBranch;
    if (action_ != Action::CREATE_TRIGGER) return {.access = NoAccess{}, .branch = branch};
    return {.access = FixedAccess{.access = HeldAccess::kRead}, .branch = branch};
  }

  TriggerQuery::Action action_{Action::CREATE_TRIGGER};
  TriggerQuery::EventType event_type_;
  std::string trigger_name_;
  bool before_commit_;
  std::string statement_;
  TriggerPrivilegeContext privilege_context_;

  TriggerQuery *Clone(AstStorage *storage) const override {
    TriggerQuery *object = storage->Create<TriggerQuery>();
    object->action_ = action_;
    object->event_type_ = event_type_;
    object->trigger_name_ = trigger_name_;
    object->before_commit_ = before_commit_;
    object->statement_ = statement_;
    object->privilege_context_ = privilege_context_;
    return object;
  }

 private:
  friend class AstStorage;
};

class IsolationLevelQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class IsolationLevel { SNAPSHOT_ISOLATION, READ_COMMITTED, READ_UNCOMMITTED };

  enum class IsolationLevelScope { NEXT, SESSION, GLOBAL };

  IsolationLevelQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = NoAccess{},
            .branch = isolation_level_scope_ == IsolationLevelScope::GLOBAL ? BranchPolicy::kRunsOnMain
                                                                            : BranchPolicy::kAllowed};
  }

  memgraph::query::IsolationLevelQuery::IsolationLevel isolation_level_;
  memgraph::query::IsolationLevelQuery::IsolationLevelScope isolation_level_scope_;

  IsolationLevelQuery *Clone(AstStorage *storage) const override {
    IsolationLevelQuery *object = storage->Create<IsolationLevelQuery>();
    object->isolation_level_ = isolation_level_;
    object->isolation_level_scope_ = isolation_level_scope_;
    return object;
  }

 private:
  friend class AstStorage;
};

class StorageModeQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class StorageMode { IN_MEMORY_TRANSACTIONAL, IN_MEMORY_ANALYTICAL, ON_DISK_TRANSACTIONAL };

  StorageModeQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  // Not "touches nothing": the database level handles this query and takes the access it needs for
  // itself.
  QueryTraits Traits() const override { return {.access = NoAccess{}, .branch = BranchPolicy::kRefusedOnBranch}; }

  memgraph::query::StorageModeQuery::StorageMode storage_mode_;

  StorageModeQuery *Clone(AstStorage *storage) const override {
    StorageModeQuery *object = storage->Create<StorageModeQuery>();
    object->storage_mode_ = storage_mode_;
    return object;
  }

 private:
  friend class AstStorage;
};

class CreateSnapshotQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(QueryVisitor<void>);

  // Also reached on the periodic path, so it arranges its own access internally.
  QueryTraits Traits() const override { return {.access = NoAccess{}, .branch = BranchPolicy::kRunsOnMain}; }

  CreateSnapshotQuery *Clone(AstStorage *storage) const override {
    CreateSnapshotQuery *object = storage->Create<CreateSnapshotQuery>();
    return object;
  }
};

class RecoverSnapshotQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = FixedAccess{.access = HeldAccess::kUnique}, .branch = BranchPolicy::kReplacesBranchData};
  }

  RecoverSnapshotQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<RecoverSnapshotQuery>();
    object->snapshot_ = snapshot_ ? snapshot_->Clone(storage) : nullptr;
    for (auto const &[key, value] : configs_) {
      object->configs_[key->Clone(storage)] = value->Clone(storage);
    }
    object->force_ = force_;
    return object;
  }

  Expression *snapshot_;
  ConfigMap configs_;
  bool force_;
};

class ShowSnapshotsQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .branch = BranchPolicy::kRunsOnMain}; }

  ShowSnapshotsQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<ShowSnapshotsQuery>();
    return object;
  }
};

class ShowNextSnapshotQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .branch = BranchPolicy::kRunsOnMain}; }

  ShowNextSnapshotQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<ShowNextSnapshotQuery>();
    return object;
  }
};

class StreamQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class Action {
    CREATE_STREAM,
    DROP_STREAM,
    START_STREAM,
    STOP_STREAM,
    START_ALL_STREAMS,
    STOP_ALL_STREAMS,
    SHOW_STREAMS,
    CHECK_STREAM
  };

  enum class Type { KAFKA, PULSAR };

  StreamQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = NoAccess{},
            .branch = action_ == Action::SHOW_STREAMS ? BranchPolicy::kAllowed : BranchPolicy::kRefusedOnBranch};
  }

  memgraph::query::StreamQuery::Action action_{Action::CREATE_STREAM};
  memgraph::query::StreamQuery::Type type_;
  std::string stream_name_;
  memgraph::query::Expression *batch_limit_{nullptr};
  memgraph::query::Expression *timeout_{nullptr};
  std::string transform_name_;
  memgraph::query::Expression *batch_interval_{nullptr};
  memgraph::query::Expression *batch_size_{nullptr};
  std::variant<memgraph::query::Expression *, std::vector<std::string>> topic_names_{nullptr};
  std::string consumer_group_;
  memgraph::query::Expression *bootstrap_servers_{nullptr};
  memgraph::query::Expression *service_url_{nullptr};
  ConfigMap configs_;
  ConfigMap credentials_;

  StreamQuery *Clone(AstStorage *storage) const override {
    StreamQuery *object = storage->Create<StreamQuery>();
    object->action_ = action_;
    object->type_ = type_;
    object->stream_name_ = stream_name_;
    object->batch_limit_ = batch_limit_ ? batch_limit_->Clone(storage) : nullptr;
    object->timeout_ = timeout_ ? timeout_->Clone(storage) : nullptr;
    object->transform_name_ = transform_name_;
    object->batch_interval_ = batch_interval_ ? batch_interval_->Clone(storage) : nullptr;
    object->batch_size_ = batch_size_ ? batch_size_->Clone(storage) : nullptr;
    if (auto *topic_expression = std::get_if<Expression *>(&topic_names_)) {
      if (*topic_expression == nullptr) {
        object->topic_names_ = nullptr;
      } else {
        object->topic_names_ = (*topic_expression)->Clone(storage);
      }
    } else {
      object->topic_names_ = std::get<std::vector<std::string>>(topic_names_);
    }
    object->consumer_group_ = consumer_group_;
    object->bootstrap_servers_ = bootstrap_servers_ ? bootstrap_servers_->Clone(storage) : nullptr;
    object->service_url_ = service_url_ ? service_url_->Clone(storage) : nullptr;
    for (const auto &[key, value] : configs_) {
      object->configs_[key->Clone(storage)] = value->Clone(storage);
    }
    for (const auto &[key, value] : credentials_) {
      object->credentials_[key->Clone(storage)] = value->Clone(storage);
    }
    return object;
  }

 private:
  friend class AstStorage;
};

class SettingQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class Action { SHOW_SETTING, SHOW_ALL_SETTINGS, SET_SETTING };

  SettingQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .operates_on_graph_data = false}; }

  memgraph::query::SettingQuery::Action action_;
  memgraph::query::Expression *setting_name_{nullptr};
  memgraph::query::Expression *setting_value_{nullptr};

  SettingQuery *Clone(AstStorage *storage) const override {
    SettingQuery *object = storage->Create<SettingQuery>();
    object->action_ = action_;
    object->setting_name_ = setting_name_ ? setting_name_->Clone(storage) : nullptr;
    object->setting_value_ = setting_value_ ? setting_value_->Clone(storage) : nullptr;
    return object;
  }

 private:
  friend class AstStorage;
};

class ParameterQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class Action : uint8_t { SET_PARAMETER, UNSET_PARAMETER, SHOW_PARAMETERS, DELETE_ALL_PARAMETERS };

  ParameterQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .operates_on_graph_data = false}; }

  memgraph::query::ParameterQuery::Action action_;
  bool is_global_scope_{true};
  std::string parameter_name_;
  /// SET parameter value: either a single expression (literal or parameter) or a config-style map (like WITH CONFIG).
  std::variant<Expression *, std::unordered_map<Expression *, Expression *>> parameter_value_{
      static_cast<Expression *>(nullptr)};

  ParameterQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<ParameterQuery>();
    object->action_ = action_;
    object->is_global_scope_ = is_global_scope_;
    object->parameter_name_ = parameter_name_;
    object->parameter_value_ = std::visit(
        [storage](auto &&arg) -> std::variant<Expression *, std::unordered_map<Expression *, Expression *>> {
          using T = std::decay_t<decltype(arg)>;
          if constexpr (std::is_same_v<T, Expression *>) {
            return arg ? arg->Clone(storage) : nullptr;
          } else {
            std::unordered_map<Expression *, Expression *> cloned;
            for (const auto &[k, v] : arg) {
              cloned[k->Clone(storage)] = v->Clone(storage);
            }
            return cloned;
          }
        },
        parameter_value_);
    return object;
  }

 private:
  friend class AstStorage;
};

class VersionQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .operates_on_graph_data = false}; }

  VersionQuery *Clone(AstStorage *storage) const override {
    VersionQuery *object = storage->Create<VersionQuery>();
    return object;
  }
};

class Foreach : public memgraph::query::Clause {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  Foreach() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      named_expression_->Accept(visitor);
      for (auto &clause : clauses_) {
        clause->Accept(visitor);
      }
    }
    return visitor.PostVisit(*this);
  }

  memgraph::query::NamedExpression *named_expression_{nullptr};
  std::vector<memgraph::query::Clause *> clauses_;

  Foreach *Clone(AstStorage *storage) const override {
    Foreach *object = storage->Create<Foreach>();
    object->named_expression_ = named_expression_ ? named_expression_->Clone(storage) : nullptr;
    object->clauses_.resize(clauses_.size());
    for (auto i15 = 0; i15 < clauses_.size(); ++i15) {
      object->clauses_[i15] = clauses_[i15] ? clauses_[i15]->Clone(storage) : nullptr;
    }
    return object;
  }

 protected:
  Foreach(NamedExpression *expression, std::vector<Clause *> clauses)
      : named_expression_(expression), clauses_(clauses) {}

 private:
  friend class AstStorage;
};

class ShowConfigQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .operates_on_graph_data = false}; }

  ShowConfigQuery *Clone(AstStorage *storage) const override {
    ShowConfigQuery *object = storage->Create<ShowConfigQuery>();
    return object;
  }
};

class ShowQueryCallableMappingsQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .operates_on_graph_data = false}; }

  ShowQueryCallableMappingsQuery *Clone(AstStorage *storage) const override {
    ShowQueryCallableMappingsQuery *object = storage->Create<ShowQueryCallableMappingsQuery>();
    return object;
  }
};

class TransactionQueueQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class Action { SHOW_TRANSACTIONS, TERMINATE_TRANSACTIONS };

  // Mirrors the grammar's transactionStatus rule (RUNNING | COMMITTING | ABORTING).
  // Kept as a parser-layer enum so ast.hpp stays free of runtime context headers.
  enum class StatusFilter : uint8_t { RUNNING, COMMITTING, ABORTING };

  TransactionQueueQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .operates_on_graph_data = false}; }

  memgraph::query::TransactionQueueQuery::Action action_;
  std::vector<Expression *> transaction_id_list_;
  std::vector<StatusFilter> status_filter_;  // empty = show all statuses

  TransactionQueueQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<TransactionQueueQuery>();
    object->action_ = action_;
    object->transaction_id_list_ = transaction_id_list_;
    object->status_filter_ = status_filter_;
    return object;
  }
};

class SessionQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class Action { SHOW, TERMINATE };

  SessionQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .operates_on_graph_data = false}; }

  memgraph::query::SessionQuery::Action action_;
  std::vector<Expression *> session_id_list_;  // populated for TERMINATE; empty for SHOW

  SessionQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<SessionQuery>();
    object->action_ = action_;
    object->session_id_list_ = session_id_list_;
    return object;
  }
};

class AnalyzeGraphQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = FixedAccess{.access = HeldAccess::kRead}, .branch = BranchPolicy::kRefusedOnBranch};
  }

  enum class Action { ANALYZE, DELETE };

  memgraph::query::AnalyzeGraphQuery::Action action_;
  std::vector<std::string> labels_;

  AnalyzeGraphQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<AnalyzeGraphQuery>();
    object->action_ = action_;
    object->labels_ = labels_;
    return object;
  }
};

class CallSubquery : public memgraph::query::Clause {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  CallSubquery() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      cypher_query_->Accept(visitor);
    }
    return visitor.PostVisit(*this);
  }

  memgraph::query::CypherQuery *cypher_query_;
  // Scope clause items from `CALL (v1, v2, ...) { ... }` (or the aliased form
  // `CALL (v AS w, ...) { ... }`)
  std::vector<memgraph::query::NamedExpression *> scoped_variables_;
  // If any of the variables provided in the `CALL ()`, or `CALL (*)`, this
  // boolean is true. Otherwise, when using `CALL () { ... }` or `CALL { ... }`,
  // this boolean will be false
  bool has_variable_scope_{false};
  // True if `CALL (*) { ... }` was used — import every variable currently in
  // the outer scope. When set, scoped_variables_ is left empty
  bool all_variables_scoped_{false};
  // `OPTIONAL CALL`: an input row whose body yields nothing is still emitted once, its symbols null.
  bool optional_{false};

  CallSubquery *Clone(AstStorage *storage) const override {
    CallSubquery *object = storage->Create<CallSubquery>();
    object->cypher_query_ = cypher_query_ ? cypher_query_->Clone(storage) : nullptr;
    object->scoped_variables_.reserve(scoped_variables_.size());
    for (auto *ne : scoped_variables_) {
      object->scoped_variables_.push_back(ne ? ne->Clone(storage) : nullptr);
    }
    object->has_variable_scope_ = has_variable_scope_;
    object->all_variables_scoped_ = all_variables_scoped_;
    object->optional_ = optional_;
    return object;
  }

 private:
  friend class AstStorage;
};

/// `WHEN p THEN body [WHEN ...]* [ELSE body]`.
/// Always the sole clause of its `SingleQuery`: the grammar guarantees it and `CollectQueryParts` relies on it.
class ConditionalBranches : public memgraph::query::Clause {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  ConditionalBranches() = default;

  bool Accept(HierarchicalTreeVisitor &visitor) override {
    if (visitor.PreVisit(*this)) {
      for (auto &[predicate, body] : branches_) {
        if (predicate) predicate->Accept(visitor);
        body->Accept(visitor);
      }
    }
    return visitor.PostVisit(*this);
  }

  struct Branch {
    /// A `Where`, so every WHERE rule applies to WHEN; give WHEN its own node if the rules ever differ. Null for ELSE.
    memgraph::query::Where *predicate;
    memgraph::query::CypherQuery *body;
  };

  std::vector<Branch> branches_;
  /// Set by the symbol generator: one symbol per RETURN column, empty when no branch has a RETURN.
  /// A column named after an import is the import's own symbol.
  std::vector<Symbol> output_symbols_;

  ConditionalBranches *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<ConditionalBranches>();
    for (const auto &[predicate, body] : branches_) {
      object->branches_.push_back(
          {.predicate = predicate ? predicate->Clone(storage) : nullptr, .body = body->Clone(storage)});
    }
    object->output_symbols_ = output_symbols_;
    return object;
  }

 private:
  friend class AstStorage;
};

class MultiDatabaseQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .operates_on_graph_data = false}; }

  enum class Action : uint8_t { CREATE, DROP, RENAME, SUSPEND, RESUME };

  memgraph::query::MultiDatabaseQuery::Action action_;
  std::string db_name_;
  bool force_{false};
  std::optional<std::string> new_db_name_;

  MultiDatabaseQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<MultiDatabaseQuery>();
    object->action_ = action_;
    object->db_name_ = db_name_;
    object->force_ = force_;
    object->new_db_name_ = new_db_name_;
    return object;
  }
};

class VersioningQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(QueryVisitor<void>);

  // The statements work on the version registry and open no session accessor (CREATE BRANCH takes its own READ hold of
  // main). Only CREATE forks the graph, so a broken database still lists and drops its branches but cannot be forked.
  QueryTraits Traits() const override {
    return {.access = NoAccess{},
            .operates_on_graph_data = action_ == Action::CREATE_BRANCH,
            .usable_on_gone_branch = action_ == Action::USE_BRANCH};
  }

  enum class Action : uint8_t { SHOW_BRANCH, SHOW_BRANCHES, CREATE_BRANCH, DROP_BRANCH, USE_BRANCH };

  memgraph::query::VersioningQuery::Action action_{Action::SHOW_BRANCH};
  // An Expression (PrimitiveLiteral or ParameterLookup), never a resolved string: the AST is cached across executions
  // with different stripped-literal values. Null for SHOW BRANCH(ES) without a name.
  memgraph::query::Expression *name_{nullptr};
  /// A plain identifier, never stripped into a parameter, so it is resolved at parse time.
  std::optional<std::string> for_database_;

  VersioningQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<VersioningQuery>();
    object->action_ = action_;
    object->name_ = name_ ? name_->Clone(storage) : nullptr;
    object->for_database_ = for_database_;
    return object;
  }
};

class UseDatabaseQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = NoAccess{}, .operates_on_graph_data = false, .usable_on_gone_branch = true};
  }

  std::string db_name_;

  UseDatabaseQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<UseDatabaseQuery>();
    object->db_name_ = db_name_;
    return object;
  }
};

class ShowDatabaseQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .operates_on_graph_data = false}; }

  ShowDatabaseQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<ShowDatabaseQuery>();
    return object;
  }
};

class ShowDatabasesQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .operates_on_graph_data = false}; }

  ShowDatabasesQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<ShowDatabasesQuery>();
    return object;
  }
};

class CreateEnumQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  CreateEnumQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = FixedAccess{.access = HeldAccess::kUnique}, .branch = BranchPolicy::kChangesEnumStore};
  }

  std::string enum_name_;
  std::vector<std::string> enum_values_;

  CreateEnumQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<CreateEnumQuery>();
    object->enum_name_ = enum_name_;
    object->enum_values_ = enum_values_;
    return object;
  }

 private:
  friend class AstStorage;
};

class ShowEnumsQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  ShowEnumsQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = FixedAccess{.access = HeldAccess::kRead}}; }

  ShowEnumsQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<ShowEnumsQuery>();
    return object;
  }

 private:
  friend class AstStorage;
};

class EnumValueAccess : public Expression {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  EnumValueAccess() = default;

  EnumValueAccess(std::string enum_name, std::string enum_value)
      : enum_name_(std::move(enum_name)), enum_value_(std::move(enum_value)) {}

  DEFVISITABLE(ExpressionVisitor<TypedValue>);
  DEFVISITABLE(ExpressionVisitor<TypedValue *>);
  DEFVISITABLE(ExpressionVisitor<TypedValue const *>);
  DEFVISITABLE(ExpressionVisitor<void>);
  DEFVISITABLE(HierarchicalTreeVisitor);

  std::string enum_name_;
  std::string enum_value_;
  int32_t symbol_pos_{-1};

  EnumValueAccess *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<EnumValueAccess>();
    object->enum_name_ = enum_name_;
    object->enum_value_ = enum_value_;
    return object;
  }

 private:
  friend class AstStorage;
};

class AlterEnumAddValueQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  AlterEnumAddValueQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = FixedAccess{.access = HeldAccess::kUnique}, .branch = BranchPolicy::kChangesEnumStore};
  }

  std::string enum_name_;
  std::string enum_value_;

  AlterEnumAddValueQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<AlterEnumAddValueQuery>();
    object->enum_name_ = enum_name_;
    object->enum_value_ = enum_value_;
    return object;
  }

 private:
  friend class AstStorage;
};

class AlterEnumUpdateValueQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  AlterEnumUpdateValueQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = FixedAccess{.access = HeldAccess::kUnique}, .branch = BranchPolicy::kChangesEnumStore};
  }

  std::string enum_name_;
  std::string old_enum_value_;
  std::string new_enum_value_;

  AlterEnumUpdateValueQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<AlterEnumUpdateValueQuery>();
    object->enum_name_ = enum_name_;
    object->old_enum_value_ = old_enum_value_;
    object->new_enum_value_ = new_enum_value_;
    return object;
  }

 private:
  friend class AstStorage;
};

class AlterEnumRemoveValueQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  AlterEnumRemoveValueQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  // Not implemented: preparing it throws before the access matters, so this is no answer yet.
  QueryTraits Traits() const override { return {.access = NoAccess{}}; }

  std::string enum_name_;
  std::string removed_value_;

  AlterEnumRemoveValueQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<AlterEnumRemoveValueQuery>();
    object->enum_name_ = enum_name_;
    object->removed_value_ = removed_value_;
    return object;
  }

 private:
  friend class AstStorage;
};

class DropEnumQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DropEnumQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  // Not implemented: preparing it throws before the access matters, so this is no answer yet.
  QueryTraits Traits() const override { return {.access = NoAccess{}}; }

  std::string enum_name_;

  DropEnumQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<DropEnumQuery>();
    object->enum_name_ = enum_name_;
    return object;
  }

 private:
  friend class AstStorage;
};

class ShowSchemaInfoQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  ShowSchemaInfoQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    return {.access = FixedAccess{.access = HeldAccess::kRead}, .branch = BranchPolicy::kSchemaInfoRefusedOnBranch};
  }

  ShowSchemaInfoQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<ShowSchemaInfoQuery>();
    return object;
  }

 private:
  friend class AstStorage;
};

class ReloadSSLQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  ReloadSSLQuery() = default;

  enum class Type : uint8_t { BOLT_SERVER, INTRA_CLUSTER } type_;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .operates_on_graph_data = false}; }

  ReloadSSLQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<ReloadSSLQuery>();
    object->type_ = type_;
    return object;
  }

 private:
  friend class AstStorage;
};

class ShowMemoryInfoQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .operates_on_graph_data = false}; }

  ShowMemoryInfoQuery *Clone(AstStorage *storage) const override { return storage->Create<ShowMemoryInfoQuery>(); }

 private:
  friend class AstStorage;
};

class TtlQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  TtlQuery() = default;

  enum class Type { UNKNOWN = 0, START, CONFIGURE, DISABLE, STOP } type_;
  Expression *period_{};
  Expression *specific_time_{};

  DEFVISITABLE(QueryVisitor<void>);

  // The unique hold is for the TTL metadata. The indices this configures are populated
  // asynchronously under whatever access their own population requires.
  QueryTraits Traits() const override {
    return {.access = FixedAccess{.access = HeldAccess::kUnique}, .branch = BranchPolicy::kRefusedOnBranch};
  }

  TtlQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<TtlQuery>();
    object->type_ = type_;
    object->period_ = period_ ? period_->Clone(storage) : nullptr;
    object->specific_time_ = specific_time_ ? specific_time_->Clone(storage) : nullptr;
    return object;
  }

 private:
  friend class AstStorage;
};

class SessionTraceQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  SessionTraceQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .operates_on_graph_data = false}; }

  bool enabled_{false};

  SessionTraceQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<SessionTraceQuery>();
    object->enabled_ = enabled_;
    return object;
  }

 private:
  friend class AstStorage;
};

class SessionSettingQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class Action : uint8_t { SET_SETTING, RESET_SETTING };

  SessionSettingQuery() = default;

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override { return {.access = NoAccess{}, .operates_on_graph_data = false}; }

  memgraph::query::SessionSettingQuery::Action action_;
  Expression *setting_name_{nullptr};
  Expression *setting_value_{nullptr};

  SessionSettingQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<SessionSettingQuery>();
    object->action_ = action_;
    object->setting_name_ = setting_name_ ? setting_name_->Clone(storage) : nullptr;
    object->setting_value_ = setting_value_ ? setting_value_->Clone(storage) : nullptr;
    return object;
  }

 private:
  friend class AstStorage;
};

class DescriptionQuery : public memgraph::query::Query {
 public:
  static const utils::TypeInfo kType;

  const utils::TypeInfo &GetTypeInfo() const override { return kType; }

  enum class Action : uint8_t { SET, DELETE, SHOW_ALL };

  DEFVISITABLE(QueryVisitor<void>);

  QueryTraits Traits() const override {
    auto const mutating = action_ == Action::SET || action_ == Action::DELETE;
    return {.access = FixedAccess{.access = mutating ? HeldAccess::kUnique : HeldAccess::kRead},
            .branch = mutating ? BranchPolicy::kRefusedOnBranch : BranchPolicy::kAllowed};
  }

  Action action_{Action::SET};
  storage::DescriptionTargetKind target_kind_;
  std::vector<LabelIx> labels_;
  EdgeTypeIx edge_type_;
  std::vector<PropertyIx> properties_;
  std::vector<LabelIx> from_labels_;
  std::vector<LabelIx> to_labels_;
  std::string database_name_;
  std::string description_;
  Expression *value_{nullptr};

  DescriptionQuery *Clone(AstStorage *storage) const override {
    auto *object = storage->Create<DescriptionQuery>();
    object->action_ = action_;
    object->target_kind_ = target_kind_;
    object->labels_ = labels_;
    object->edge_type_ = edge_type_;
    object->properties_ = properties_;
    object->from_labels_ = from_labels_;
    object->to_labels_ = to_labels_;
    object->database_name_ = database_name_;
    object->description_ = description_;
    object->value_ = value_ ? value_->Clone(storage) : nullptr;
    return object;
  }

 private:
  friend class AstStorage;
};

}  // namespace memgraph::query

template <>
class fmt::formatter<memgraph::query::PropertyIxPath> {
 public:
  constexpr auto parse(format_parse_context &ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const memgraph::query::PropertyIxPath &wrapper, FormatContext &ctx) const {
    auto out = ctx.out();

    if (!wrapper.path.empty()) {
      auto it = wrapper.path.begin();
      auto const e = wrapper.path.end();
      out = fmt::format_to(out, "{}", it->name);
      ++it;
      while (it != e) {
        out = fmt::format_to(out, ".{}", it->name);
        ++it;
      }
    }
    return out;
  }
};
