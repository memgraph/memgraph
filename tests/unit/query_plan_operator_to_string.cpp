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

#include <gtest/gtest.h>

#include <sstream>

#include "dbms/constants.hpp"
#include "query/frontend/semantic/symbol_table.hpp"
#include "query/plan/operator.hpp"
#include "query/plan/preprocess.hpp"
#include "query/plan/pretty_print.hpp"

#include "query_common.hpp"
#include "storage/v2/inmemory/storage.hpp"

using namespace memgraph::query;
using namespace memgraph::query::plan;
namespace ms = memgraph::storage;

class OperatorToStringTest : public ::testing::Test {
 protected:
  OperatorToStringTest()
      : config(memgraph::storage::Config{.salient = {.name = memgraph::dbms::kDefaultDB}}),
        db(new memgraph::storage::InMemoryStorage(config)),
        dba_storage(db->Access(memgraph::storage::WRITE)),
        dba(dba_storage.get()) {}

  ~OperatorToStringTest() override {}

  AstStorage storage;
  SymbolTable symbol_table;

  memgraph::storage::Config config;
  std::unique_ptr<memgraph::storage::Storage> db;
  std::unique_ptr<memgraph::storage::Storage::Accessor> dba_storage;
  memgraph::query::DbAccessor dba;

  Symbol GetSymbol(std::string name) { return symbol_table.CreateSymbol(name, true); }
};

TEST_F(OperatorToStringTest, Once) {
  std::shared_ptr<LogicalOperator> last_op;
  last_op = std::make_shared<Once>();

  std::string expected_string{"Once"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, CreateNode) {
  std::shared_ptr<LogicalOperator> last_op;
  last_op = std::make_shared<CreateNode>(nullptr,
                                         NodeCreationInfo{GetSymbol("node"),
                                                          {dba.NameToLabel("Label1"), dba.NameToLabel("Label2")},
                                                          {{dba.NameToProperty("prop1"), LITERAL(5)},
                                                           {dba.NameToProperty("prop2"), LITERAL("some cool stuff")}}});

  std::string expected_string{"CreateNode"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, CreateExpand) {
  Symbol node1_sym = GetSymbol("node1");
  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, GetSymbol("node1"));
  last_op = std::make_shared<CreateExpand>(
      NodeCreationInfo{
          GetSymbol("node2"),
          {dba.NameToLabel("Label1"), dba.NameToLabel("Label2")},
          {{dba.NameToProperty("prop1"), LITERAL(5)}, {dba.NameToProperty("prop2"), LITERAL("some cool stuff")}}},
      EdgeCreationInfo{GetSymbol("edge"),
                       {{dba.NameToProperty("weight"), LITERAL(5.32)}},
                       dba.NameToEdgeType("edge_type"),
                       EdgeAtom::Direction::OUT},
      last_op,
      node1_sym,
      false);

  std::string expected_string{"CreateExpand (node1)-[edge:edge_type]->(node2)"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, ScanAll) {
  std::shared_ptr<LogicalOperator> last_op;
  last_op = std::make_shared<ScanAll>(nullptr, GetSymbol("node"));

  std::string expected_string{"ScanAll (node)"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, ScanAllByLabel) {
  std::shared_ptr<LogicalOperator> last_op;
  last_op = std::make_shared<ScanAllByLabel>(nullptr, GetSymbol("node"), dba.NameToLabel("Label"));

  std::string expected_string{"ScanAllByLabel (node :Label)"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, ScanAllByLabelProperties_OverARange) {
  std::shared_ptr<LogicalOperator> last_op;
  last_op = std::make_shared<ScanAllByLabelProperties>(
      nullptr,
      GetSymbol("node"),
      dba.NameToLabel("Label"),
      std::vector{ms::PropertyPath{dba.NameToProperty("prop")}},
      std::vector{ExpressionRange::Range(memgraph::utils::MakeBoundInclusive<Expression *>(LITERAL(1)),
                                         memgraph::utils::MakeBoundExclusive<Expression *>(LITERAL(20)))});

  std::string expected_string{"ScanAllByLabelProperties (node :Label {prop})"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, ScanAllByLabelProperties_Value) {
  std::shared_ptr<LogicalOperator> last_op;
  last_op =
      std::make_shared<ScanAllByLabelProperties>(nullptr,
                                                 GetSymbol("node"),
                                                 dba.NameToLabel("Label"),
                                                 std::vector{ms::PropertyPath{dba.NameToProperty("prop")}},
                                                 std::vector{ExpressionRange::Equal(ADD(LITERAL(21), LITERAL(21)))});

  std::string expected_string{"ScanAllByLabelProperties (node :Label {prop})"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, ScanAllByLabelProperty) {
  std::shared_ptr<LogicalOperator> last_op;
  last_op = std::make_shared<ScanAllByLabelProperties>(nullptr,
                                                       GetSymbol("node"),
                                                       dba.NameToLabel("Label"),
                                                       std::vector{ms::PropertyPath{dba.NameToProperty("prop")}},
                                                       std::vector{ExpressionRange::IsNotNull()});

  std::string expected_string{"ScanAllByLabelProperties (node :Label {prop})"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, ScanAllByLabelCompositeProperties_OverARange) {
  std::shared_ptr<LogicalOperator> last_op;
  last_op = std::make_shared<ScanAllByLabelProperties>(
      nullptr,
      GetSymbol("node"),
      dba.NameToLabel("Label"),
      std::vector{ms::PropertyPath{dba.NameToProperty("first")},
                  ms::PropertyPath{dba.NameToProperty("second")},
                  ms::PropertyPath{dba.NameToProperty("third")}},
      std::vector{ExpressionRange::Range(memgraph::utils::MakeBoundInclusive<Expression *>(LITERAL(1)),
                                         memgraph::utils::MakeBoundExclusive<Expression *>(LITERAL(20)))});

  std::string expected_string{"ScanAllByLabelProperties (node :Label {first, second, third})"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, ScanAllByLabelCompositeProperties_Value) {
  std::shared_ptr<LogicalOperator> last_op;
  last_op =
      std::make_shared<ScanAllByLabelProperties>(nullptr,
                                                 GetSymbol("node"),
                                                 dba.NameToLabel("Label"),
                                                 std::vector{ms::PropertyPath{dba.NameToProperty("first")},
                                                             ms::PropertyPath{dba.NameToProperty("second")},
                                                             ms::PropertyPath{dba.NameToProperty("third")}},
                                                 std::vector{ExpressionRange::Equal(ADD(LITERAL(21), LITERAL(21)))});

  std::string expected_string{"ScanAllByLabelProperties (node :Label {first, second, third})"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, ScanAllByLabelCompositeProperty) {
  std::shared_ptr<LogicalOperator> last_op;
  last_op = std::make_shared<ScanAllByLabelProperties>(nullptr,
                                                       GetSymbol("node"),
                                                       dba.NameToLabel("Label"),
                                                       std::vector{ms::PropertyPath{dba.NameToProperty("first")},
                                                                   ms::PropertyPath{dba.NameToProperty("second")},
                                                                   ms::PropertyPath{dba.NameToProperty("third")}},
                                                       std::vector{ExpressionRange::IsNotNull()});

  std::string expected_string{"ScanAllByLabelProperties (node :Label {first, second, third})"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, ScanAllByLabelNestedProperties_OverARange) {
  std::shared_ptr<LogicalOperator> last_op;
  last_op = std::make_shared<ScanAllByLabelProperties>(
      nullptr,
      GetSymbol("node"),
      dba.NameToLabel("Label"),
      std::vector{
          ms::PropertyPath{dba.NameToProperty("first"), dba.NameToProperty("second"), dba.NameToProperty("third")}},
      std::vector{ExpressionRange::Range(memgraph::utils::MakeBoundInclusive<Expression *>(LITERAL(1)),
                                         memgraph::utils::MakeBoundExclusive<Expression *>(LITERAL(20)))});

  std::string expected_string{"ScanAllByLabelProperties (node :Label {first.second.third})"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, ScanAllByLabelNestedProperties_Value) {
  std::shared_ptr<LogicalOperator> last_op;
  last_op = std::make_shared<ScanAllByLabelProperties>(
      nullptr,
      GetSymbol("node"),
      dba.NameToLabel("Label"),
      std::vector{
          ms::PropertyPath{dba.NameToProperty("first"), dba.NameToProperty("second"), dba.NameToProperty("third")}},
      std::vector{ExpressionRange::Equal(ADD(LITERAL(21), LITERAL(21)))});

  std::string expected_string{"ScanAllByLabelProperties (node :Label {first.second.third})"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, ScanAllByLabelNestedProperty) {
  std::shared_ptr<LogicalOperator> last_op;
  last_op = std::make_shared<ScanAllByLabelProperties>(
      nullptr,
      GetSymbol("node"),
      dba.NameToLabel("Label"),
      std::vector{
          ms::PropertyPath{dba.NameToProperty("first"), dba.NameToProperty("second"), dba.NameToProperty("third")}},
      std::vector{ExpressionRange::IsNotNull()});

  std::string expected_string{"ScanAllByLabelProperties (node :Label {first.second.third})"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, ScanAllById) {
  std::shared_ptr<LogicalOperator> last_op;
  last_op = std::make_shared<ScanAllById>(nullptr, GetSymbol("node"), ADD(LITERAL(21), LITERAL(21)));

  std::string expected_string{"ScanAllById (node)"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, Expand) {
  auto node1_sym = GetSymbol("node1");
  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, node1_sym);
  last_op = std::make_shared<Expand>(
      last_op,
      node1_sym,
      GetSymbol("node2"),
      GetSymbol("edge"),
      EdgeAtom::Direction::BOTH,
      std::vector<memgraph::storage::EdgeTypeId>{dba.NameToEdgeType("EdgeType1"), dba.NameToEdgeType("EdgeType2")},
      false,
      memgraph::storage::View::OLD);

  std::string expected_string{"Expand (node1)-[edge:EdgeType1|:EdgeType2]-(node2)"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, ExpandVariable) {
  auto node1_sym = GetSymbol("node1");
  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, node1_sym);
  last_op = std::make_shared<ExpandVariable>(
      last_op,
      node1_sym,
      GetSymbol("node2"),
      GetSymbol("edge"),
      EdgeAtom::Type::BREADTH_FIRST,
      EdgeAtom::Direction::OUT,
      std::vector<memgraph::storage::EdgeTypeId>{dba.NameToEdgeType("EdgeType1"), dba.NameToEdgeType("EdgeType2")},
      false,
      LITERAL(2),
      LITERAL(5),
      false,
      ExpansionLambda{GetSymbol("inner_node"),
                      GetSymbol("inner_edge"),
                      PROPERTY_LOOKUP(dba, "inner_node", dba.NameToProperty("unblocked"))},
      std::nullopt,
      std::nullopt,
      nullptr);

  std::string expected_string{"BFSExpand (node1)-[edge:EdgeType1|:EdgeType2]->(node2)"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, KShortestExpand) {
  auto node1_sym = GetSymbol("node1");
  auto node2_sym = GetSymbol("node2");
  auto edge_sym = GetSymbol("edge");

  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, node1_sym);
  last_op = std::make_shared<ExpandVariable>(
      last_op,
      node1_sym,
      node2_sym,
      edge_sym,
      EdgeAtom::Type::KSHORTEST,
      EdgeAtom::Direction::OUT,
      std::vector<memgraph::storage::EdgeTypeId>{dba.NameToEdgeType("EdgeType1"), dba.NameToEdgeType("EdgeType2")},
      false,
      nullptr,
      nullptr,
      false,
      ExpansionLambda{GetSymbol("inner_node"),
                      GetSymbol("inner_edge"),
                      PROPERTY_LOOKUP(dba, "inner_node", dba.NameToProperty("unblocked"))},
      std::nullopt,
      std::nullopt,
      nullptr);

  std::string expected_string{"KShortest (node1)-[edge:EdgeType1|:EdgeType2]->(node2)"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, ConstructNamedPath) {
  auto node1_sym = GetSymbol("node1");
  auto edge1_sym = GetSymbol("edge1");
  auto node2_sym = GetSymbol("node2");
  auto edge2_sym = GetSymbol("edge2");
  auto node3_sym = GetSymbol("node3");

  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, node1_sym);
  last_op = std::make_shared<Expand>(last_op,
                                     node1_sym,
                                     node2_sym,
                                     edge1_sym,
                                     EdgeAtom::Direction::OUT,
                                     std::vector<memgraph::storage::EdgeTypeId>{},
                                     false,
                                     memgraph::storage::View::OLD);
  last_op = std::make_shared<Expand>(last_op,
                                     node2_sym,
                                     node3_sym,
                                     edge2_sym,
                                     EdgeAtom::Direction::OUT,
                                     std::vector<memgraph::storage::EdgeTypeId>{},
                                     false,
                                     memgraph::storage::View::OLD);
  last_op = std::make_shared<ConstructNamedPath>(
      last_op, GetSymbol("path"), std::vector<Symbol>{node1_sym, edge1_sym, node2_sym, edge2_sym, node3_sym});

  std::string expected_string{"ConstructNamedPath"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, Filter) {
  auto node = GetSymbol("person");
  auto node_ident = IDENT("person");
  auto property = dba.NameToProperty("name");
  auto property_ix = storage.GetPropertyIx("name");
  auto generic_filter_info = FilterInfo{FilterInfo::Type::Generic, nullptr, {node}};

  auto id_filter = IdFilter(symbol_table, node, LITERAL(42));
  auto id_filter_info = FilterInfo{FilterInfo::Type::Id, nullptr, {}, {}, id_filter};

  std::vector<LabelIx> labels{storage.GetLabelIx("Customer"), storage.GetLabelIx("Visitor")};
  auto labels_test = LABELS_TEST(node_ident, labels);
  auto label_filter_info = FilterInfo{FilterInfo::Type::Label, labels_test};

  auto labels_test_2 = LABELS_TEST(PROPERTY_LOOKUP(dba, "person", property), labels);
  auto label_filter_2_info = FilterInfo{FilterInfo::Type::Label, labels_test_2};

  auto property_filter = PropertyFilter(node, property_ix, PropertyFilter::Type::EQUAL);
  auto property_filter_info = FilterInfo{FilterInfo::Type::Property, nullptr, {}, property_filter};

  auto pattern_filter_info = FilterInfo{FilterInfo::Type::Pattern};

  Filters filters;
  filters.SetFilters({generic_filter_info,
                      id_filter_info,
                      label_filter_info,
                      label_filter_2_info,
                      property_filter_info,
                      pattern_filter_info});

  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, node);
  last_op = std::make_shared<Filter>(last_op,
                                     std::vector<std::shared_ptr<LogicalOperator>>{},
                                     EQ(PROPERTY_LOOKUP(dba, "person", property), LITERAL(5)),
                                     filters);

  std::string expected_string{
      "Filter (:Customer:Visitor), (person :Customer:Visitor), Generic {person}, Pattern, id(person), {person.name}"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

// A node test and a label test on the same symbol stay two filters, and print as two.
TEST_F(OperatorToStringTest, FilterNodeTestStaysApartFromLabels) {
  auto node = GetSymbol("person");
  auto *node_test = LABELS_TEST(IDENT("person")->MapTo(node), std::vector<LabelIx>{});
  auto *label_test = LABELS_TEST(IDENT("person")->MapTo(node), std::vector<LabelIx>{storage.GetLabelIx("Customer")});

  Filters filters;
  filters.AddOperatorFilters(node_test, symbol_table, storage);
  filters.AddOperatorFilters(label_test, symbol_table, storage);

  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, node);
  last_op = std::make_shared<Filter>(last_op, std::vector<std::shared_ptr<LogicalOperator>>{}, node_test, filters);

  std::string expected_string{"Filter (person :Customer), (person)"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, FilterORExpressionsOnLabels1) {
  auto node = GetSymbol("person");
  auto node_ident = IDENT("person");

  std::vector<LabelIx> labels{storage.GetLabelIx("Customer"), storage.GetLabelIx("Visitor")};
  auto labels_test = LABELS_TEST(node_ident, labels, true);
  auto label_filter_info = FilterInfo{FilterInfo::Type::Label, labels_test};

  Filters filters;
  filters.SetFilters({label_filter_info});

  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, node);
  last_op = std::make_shared<Filter>(
      last_op, std::vector<std::shared_ptr<LogicalOperator>>{}, LABELS_TEST(node_ident, labels), filters);

  std::string expected_string{"Filter (person :Customer|Visitor)"};
  auto op_string = last_op->ToString(&dba);
  EXPECT_EQ(op_string, expected_string);
}

TEST_F(OperatorToStringTest, FilterORExpressionsOnLabels2) {
  auto node = GetSymbol("person");
  auto node_ident = IDENT("person");

  std::vector<LabelIx> labels1{storage.GetLabelIx("Label1"), storage.GetLabelIx("Label2")};
  auto labels_test = LABELS_TEST(node_ident, labels1, false);
  auto label_filter_info = FilterInfo{FilterInfo::Type::Label, labels_test};

  std::vector<LabelIx> labels2{storage.GetLabelIx("Label3"), storage.GetLabelIx("Label4")};
  labels_test->Cnf()->or_labels.push_back(labels2);
  label_filter_info.or_labels.push_back(labels2);

  Filters filters;
  filters.SetFilters({label_filter_info});

  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, node);
  last_op = std::make_shared<Filter>(last_op, std::vector<std::shared_ptr<LogicalOperator>>{}, labels_test, filters);

  std::string expected_string{"Filter (person :Label1:Label2:(Label3|Label4))"};
  auto op_string = last_op->ToString(&dba);
  EXPECT_EQ(op_string, expected_string);
}

TEST_F(OperatorToStringTest, FilterORExpressionsOnLabels3) {
  auto node = GetSymbol("person");
  auto node_ident = IDENT("person");

  std::vector<LabelIx> labels1{storage.GetLabelIx("Label1"), storage.GetLabelIx("Label2")};
  auto labels_test = LABELS_TEST(node_ident, labels1, true);
  auto label_filter_info = FilterInfo{FilterInfo::Type::Label, labels_test};

  std::vector<LabelIx> labels2{storage.GetLabelIx("Label3"), storage.GetLabelIx("Label4")};
  labels_test->Cnf()->or_labels.push_back(labels2);
  label_filter_info.or_labels.push_back(labels2);

  Filters filters;
  filters.SetFilters({label_filter_info});

  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, node);
  last_op = std::make_shared<Filter>(last_op, std::vector<std::shared_ptr<LogicalOperator>>{}, labels_test, filters);

  std::string expected_string{"Filter (person :(Label1|Label2):(Label3|Label4))"};
  auto op_string = last_op->ToString(&dba);
  EXPECT_EQ(op_string, expected_string);
}

TEST_F(OperatorToStringTest, FilterWildcardLabel) {
  auto node = GetSymbol("person");
  auto node_ident = IDENT("person");

  auto *labels_test = LabelsTest::Make(storage, node_ident, LABEL_TERM_WILDCARD());
  auto label_filter_info = FilterInfo{FilterInfo::Type::Generic, labels_test, {node}};

  Filters filters;
  filters.SetFilters({label_filter_info});

  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, node);
  last_op = std::make_shared<Filter>(last_op, std::vector<std::shared_ptr<LogicalOperator>>{}, labels_test, filters);

  EXPECT_EQ(last_op->ToString(&dba), "Filter (person :%)");
}

// A term held whole is one filter, and reads as one.
TEST_F(OperatorToStringTest, FilterLabelTerm) {
  auto node = GetSymbol("person");
  auto filter_of = [&](LabelTerm term) {
    auto *labels_test = LabelsTest::Make(storage, IDENT("person"), std::move(term));
    Filters filters;
    filters.SetFilters({FilterInfo{FilterInfo::Type::Generic, labels_test, {node}}});
    std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, node);
    return std::make_shared<Filter>(last_op, std::vector<std::shared_ptr<LogicalOperator>>{}, labels_test, filters)
        ->ToString(&dba);
  };

  // !Label2&!Label1
  EXPECT_EQ(
      filter_of(LABEL_TERM_AND(LABEL_TERM_NOT(LABEL_TERM_LEAF("Label2")), LABEL_TERM_NOT(LABEL_TERM_LEAF("Label1")))),
      "Filter (NOT (person :Label2) AND NOT (person :Label1))");
  // Label1|(Label2&!Label3)
  EXPECT_EQ(
      filter_of(LABEL_TERM_OR(LABEL_TERM_LEAF("Label1"),
                              LABEL_TERM_AND(LABEL_TERM_LEAF("Label2"), LABEL_TERM_NOT(LABEL_TERM_LEAF("Label3"))))),
      "Filter ((person :Label1) OR ((person :Label2) AND NOT (person :Label3)))");
  // !(Label1|Label2|Label1)
  EXPECT_EQ(filter_of(LABEL_TERM_NOT(
                LABEL_TERM_OR(LABEL_TERM_LEAF("Label1"), LABEL_TERM_LEAF("Label2"), LABEL_TERM_LEAF("Label1")))),
            "Filter NOT (person :Label1|Label2)");
}

// Inspecting a plan is read-only, so a filter whose labels it cannot read prints without a name rather
// than ending the process.
TEST_F(OperatorToStringTest, FilterLabelTypeNamesWhatItCan) {
  auto node = GetSymbol("person");
  auto name_of = [&](Expression *expression) {
    return Filter::SingleFilterName(FilterInfo{FilterInfo::Type::Label, expression, {node}});
  };

  // A whole-held term carries no plain labels for a `Label` filter to read, so its operators are the name.
  EXPECT_EQ(name_of(LabelsTest::Make(storage, IDENT("person"), LABEL_TERM_NOT(LABEL_TERM_LEAF("Label1")))),
            "NOT (person :Label1)");
  // Neither plain labels nor a subject to name them over.
  EXPECT_EQ(name_of(LabelsTest::Make(storage, LITERAL(1), LABEL_TERM_WILDCARD())), "()");
  EXPECT_EQ(name_of(LITERAL(true)), "()");
}

TEST_F(OperatorToStringTest, Produce) {
  std::shared_ptr<LogicalOperator> last_op = std::make_shared<Produce>(
      nullptr, std::vector<NamedExpression *>{NEXPR("pet", LITERAL(5)), NEXPR("string", LITERAL("string"))});

  std::string expected_string{"Produce {pet, string}"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, Delete) {
  auto node_sym = GetSymbol("node1");
  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, node_sym);
  last_op = std::make_shared<Expand>(last_op,
                                     node_sym,
                                     GetSymbol("node2"),
                                     GetSymbol("edge"),
                                     EdgeAtom::Direction::BOTH,
                                     std::vector<memgraph::storage::EdgeTypeId>{},
                                     false,
                                     memgraph::storage::View::OLD);
  last_op = std::make_shared<plan::Delete>(last_op, std::vector<Expression *>{IDENT("node2")}, true);

  std::string expected_string{"Delete"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, SetProperty) {
  memgraph::storage::PropertyId prop = dba.NameToProperty("prop");

  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, GetSymbol("node"));
  last_op = std::make_shared<plan::SetProperty>(
      last_op, prop, PROPERTY_LOOKUP(dba, "node", prop), ADD(PROPERTY_LOOKUP(dba, "node", prop), LITERAL(1)));

  std::string expected_string{"SetProperty"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, SetProperties) {
  auto node_sym = GetSymbol("node");
  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, node_sym);
  last_op = std::make_shared<plan::SetProperties>(
      last_op,
      node_sym,
      MAP({{storage.GetPropertyIx("prop1"), LITERAL(1)}, {storage.GetPropertyIx("prop2"), LITERAL("propko")}}),
      plan::SetProperties::Op::REPLACE);

  std::string expected_string{"SetProperties"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, SetLabels) {
  auto node_sym = GetSymbol("node");
  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, node_sym);
  std::vector<StorageLabelType> labels;
  labels.emplace_back(dba.NameToLabel("label1"));
  labels.emplace_back(dba.NameToLabel("label2"));
  last_op = std::make_shared<plan::SetLabels>(last_op, node_sym, labels);

  std::string expected_string{"SetLabels"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, RemoveProperty) {
  auto node_sym = GetSymbol("node");
  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, node_sym);
  last_op = std::make_shared<plan::RemoveProperty>(
      last_op, dba.NameToProperty("prop"), PROPERTY_LOOKUP(dba, "node", dba.NameToProperty("prop")));

  std::string expected_string{"RemoveProperty"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, RemoveLabels) {
  auto node_sym = GetSymbol("node");
  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, node_sym);
  std::vector<StorageLabelType> labels;
  labels.emplace_back(dba.NameToLabel("label1"));
  labels.emplace_back(dba.NameToLabel("label2"));
  last_op = std::make_shared<plan::RemoveLabels>(last_op, node_sym, labels);

  std::string expected_string{"RemoveLabels"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, EdgeUniquenessFilter) {
  auto node1_sym = GetSymbol("node1");
  auto node2_sym = GetSymbol("node2");
  auto node3_sym = GetSymbol("node3");
  auto node4_sym = GetSymbol("node4");

  auto edge1_sym = GetSymbol("edge1");
  auto edge2_sym = GetSymbol("edge2");

  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, node1_sym);
  last_op = std::make_shared<Expand>(last_op,
                                     node1_sym,
                                     node2_sym,
                                     edge1_sym,
                                     EdgeAtom::Direction::IN,
                                     std::vector<memgraph::storage::EdgeTypeId>{},
                                     false,
                                     memgraph::storage::View::OLD);
  last_op = std::make_shared<ScanAll>(last_op, node3_sym);
  last_op = std::make_shared<Expand>(last_op,
                                     node3_sym,
                                     node4_sym,
                                     edge2_sym,
                                     EdgeAtom::Direction::OUT,
                                     std::vector<memgraph::storage::EdgeTypeId>{},
                                     false,
                                     memgraph::storage::View::OLD);
  last_op = std::make_shared<EdgeUniquenessFilter>(last_op, edge2_sym, std::vector<Symbol>{edge1_sym});

  std::string expected_string{"EdgeUniquenessFilter {edge1 : edge2}"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, Accumulate) {
  memgraph::storage::PropertyId prop = dba.NameToProperty("prop");
  auto node_sym = GetSymbol("node");
  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, node_sym);
  last_op = std::make_shared<plan::SetProperty>(
      last_op, prop, PROPERTY_LOOKUP(dba, "node", prop), ADD(PROPERTY_LOOKUP(dba, "node", prop), LITERAL(1)));
  last_op = std::make_shared<plan::Accumulate>(last_op, std::vector<Symbol>{node_sym}, true);

  std::string expected_string{"Accumulate"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, Aggregate) {
  memgraph::storage::PropertyId value = dba.NameToProperty("value");
  memgraph::storage::PropertyId color = dba.NameToProperty("color");
  memgraph::storage::PropertyId type = dba.NameToProperty("type");
  auto node_sym = GetSymbol("node");
  std::shared_ptr<LogicalOperator> last_op;
  last_op = std::make_shared<plan::Aggregate>(
      nullptr,
      std::vector<Aggregate::Element>{
          {PROPERTY_LOOKUP(dba, "node", value), nullptr, Aggregation::Op::SUM, GetSymbol("sum")},
          {PROPERTY_LOOKUP(dba, "node", value),
           PROPERTY_LOOKUP(dba, "node", color),
           Aggregation::Op::COLLECT_MAP,
           GetSymbol("map")},
          {nullptr, nullptr, Aggregation::Op::COUNT, GetSymbol("count")}},
      std::vector<Expression *>{PROPERTY_LOOKUP(dba, "node", type)},
      std::vector<Symbol>{node_sym});

  std::string expected_string{"Aggregate {sum, map, count} {node}"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, Skip) {
  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, GetSymbol("node"));
  last_op = std::make_shared<Skip>(last_op, LITERAL(42));

  std::string expected_string{"Skip"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, Limit) {
  std::shared_ptr<LogicalOperator> last_op = std::make_shared<ScanAll>(nullptr, GetSymbol("node"));
  last_op = std::make_shared<Limit>(last_op, LITERAL(42));

  std::string expected_string{"Limit"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, OrderBy) {
  Symbol person_sym = GetSymbol("person");
  Symbol pet_sym = GetSymbol("pet");
  memgraph::storage::PropertyId name = dba.NameToProperty("name");
  memgraph::storage::PropertyId age = dba.NameToProperty("age");
  std::shared_ptr<LogicalOperator> last_op;
  last_op = std::make_shared<OrderBy>(nullptr,
                                      std::vector<SortItem>{{Ordering::ASC, PROPERTY_LOOKUP(dba, "person", name)},
                                                            {Ordering::DESC, PROPERTY_LOOKUP(dba, "pet", age)}},
                                      std::vector<Symbol>{person_sym, pet_sym});

  std::string expected_string{"OrderBy {person, pet}"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, Merge) {
  Symbol node_sym = GetSymbol("node");
  memgraph::storage::LabelId label = dba.NameToLabel("label");

  std::shared_ptr<LogicalOperator> match = std::make_shared<ScanAllByLabel>(nullptr, node_sym, label);

  std::shared_ptr<LogicalOperator> create =
      std::make_shared<CreateNode>(nullptr, NodeCreationInfo{node_sym, {label}, {}});

  std::shared_ptr<LogicalOperator> last_op = std::make_shared<plan::Merge>(nullptr, match, create);

  std::string expected_string{"Merge"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, Optional) {
  Symbol node1_sym = GetSymbol("node1");
  Symbol node2_sym = GetSymbol("node2");
  Symbol edge_sym = GetSymbol("edge");

  std::shared_ptr<LogicalOperator> input = std::make_shared<ScanAll>(nullptr, node1_sym);

  std::shared_ptr<LogicalOperator> expand = std::make_shared<Expand>(nullptr,
                                                                     node1_sym,
                                                                     node2_sym,
                                                                     edge_sym,
                                                                     EdgeAtom::Direction::OUT,
                                                                     std::vector<memgraph::storage::EdgeTypeId>{},
                                                                     false,
                                                                     memgraph::storage::View::OLD);

  std::shared_ptr<LogicalOperator> last_op =
      std::make_shared<Optional>(input, expand, std::vector<Symbol>{node2_sym, edge_sym});

  std::string expected_string{"Optional"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, Unwind) {
  std::shared_ptr<LogicalOperator> last_op =
      std::make_shared<plan::Unwind>(nullptr, LIST(LITERAL(1), LITERAL(2), LITERAL(3)), GetSymbol("x"));

  std::string expected_string{"Unwind"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, Distinct) {
  Symbol x = GetSymbol("x");
  std::shared_ptr<LogicalOperator> last_op =
      std::make_shared<plan::Unwind>(nullptr, LIST(LITERAL(2), LITERAL(3), LITERAL(2)), x);
  last_op = std::make_shared<Distinct>(last_op, std::vector<Symbol>{x});

  std::string expected_string{"Distinct"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, Union) {
  Symbol x = GetSymbol("x");
  std::shared_ptr<LogicalOperator> lhs =
      std::make_shared<plan::Unwind>(nullptr, LIST(LITERAL(2), LITERAL(3), LITERAL(2)), x);

  Symbol node = GetSymbol("x");
  std::shared_ptr<LogicalOperator> rhs = std::make_shared<ScanAll>(nullptr, node);

  std::shared_ptr<LogicalOperator> last_op = std::make_shared<Union>(
      lhs, rhs, std::vector<Symbol>{GetSymbol("x")}, std::vector<Symbol>{x}, std::vector<Symbol>{node});

  std::string expected_string{"Union {x : x}"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, CallProcedure) {
  memgraph::query::plan::CallProcedure call_op;
  call_op.input_ = std::make_shared<Once>();
  call_op.procedure_name_ = "mg.procedures";
  call_op.arguments_ = {};
  call_op.result_fields_ = {"is_editable", "is_write", "name", "path", "signature"};
  call_op.result_symbols_ = {
      GetSymbol("is_editable"), GetSymbol("is_write"), GetSymbol("name"), GetSymbol("path"), GetSymbol("signature")};

  std::string expected_string{"CallProcedure<mg.procedures> {is_editable, is_write, name, path, signature}"};
  EXPECT_EQ(call_op.ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, LoadCsv) {
  memgraph::query::plan::LoadCsv last_op;
  last_op.input_ = std::make_shared<Once>();
  last_op.row_var_ = GetSymbol("transaction");

  std::string expected_string{"LoadCsv {transaction}"};
  EXPECT_EQ(last_op.ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, LoadParquet) {
  memgraph::query::plan::LoadParquet last_op;
  last_op.input_ = std::make_shared<Once>();
  last_op.row_var_ = GetSymbol("transaction");

  std::string const expected_string{"LoadParquet {transaction}"};
  EXPECT_EQ(last_op.ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, Foreach) {
  Symbol x = GetSymbol("x");
  std::shared_ptr<LogicalOperator> create =
      std::make_shared<CreateNode>(nullptr, NodeCreationInfo{GetSymbol("node"), {dba.NameToLabel("Label1")}, {}});
  std::shared_ptr<LogicalOperator> foreach =
      std::make_shared<plan::Foreach>(nullptr, std::move(create), LIST(LITERAL(1)), x);

  std::string expected_string{"Foreach"};
  EXPECT_EQ(foreach->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, EmptyResult) {
  std::shared_ptr<LogicalOperator> last_op = std::make_shared<EmptyResult>(nullptr);

  std::string expected_string{"EmptyResult"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, EvaluatePatternFilter) {
  std::shared_ptr<LogicalOperator> last_op =
      std::make_shared<EvaluatePatternFilter>(nullptr, GetSymbol("node"), RollUpApply::Fold::kBool);

  std::string expected_string{"EvaluatePatternFilter"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

TEST_F(OperatorToStringTest, RollUpApply) {
  // The fold picks the label, and EXPLAIN shows it - so a fold collapsed on the way to the operator is visible here
  // and nowhere else in this suite.
  Symbol result = GetSymbol("result");

  RollUpApply bool_fold(nullptr, nullptr, result, RollUpApply::Fold::kBool);
  EXPECT_EQ(bool_fold.ToString(&dba), "RollUpApply (exists)");

  RollUpApply count_fold(nullptr, nullptr, result, RollUpApply::Fold::kCount);
  EXPECT_EQ(count_fold.ToString(&dba), "RollUpApply (count)");

  RollUpApply list_fold(nullptr, nullptr, std::vector<Symbol>{GetSymbol("item")}, result);
  EXPECT_EQ(list_fold.ToString(&dba), "RollUpApply (list)");
}

TEST_F(OperatorToStringTest, Apply) {
  // What the branch does with an input row it returns nothing for is otherwise invisible in EXPLAIN.
  using memgraph::query::plan::OnEmptyBranch;

  memgraph::query::plan::Apply drop_row(nullptr, nullptr, OnEmptyBranch::kDropRow);
  EXPECT_EQ(drop_row.ToString(&dba), "Apply (drop row)");

  memgraph::query::plan::Apply pass_row(nullptr, nullptr, OnEmptyBranch::kPassRow);
  EXPECT_EQ(pass_row.ToString(&dba), "Apply (pass row)");

  memgraph::query::plan::Apply pass_row_with_nulls(nullptr, nullptr, OnEmptyBranch::kPassRowWithNulls);
  EXPECT_EQ(pass_row_with_nulls.ToString(&dba), "Apply (pass row with nulls)");
}

TEST_F(OperatorToStringTest, PeriodicSubquery) {
  // `IN TRANSACTIONS` plans this sibling of Apply; it spells the mode through the same helper, so one value proves
  // the wiring - the three spellings themselves are swept in the Apply case above.
  memgraph::query::plan::PeriodicSubquery pass_row_with_nulls(
      nullptr, nullptr, nullptr, memgraph::query::plan::OnEmptyBranch::kPassRowWithNulls);
  EXPECT_EQ(pass_row_with_nulls.ToString(&dba), "PeriodicSubquery (pass row with nulls)");
}

TEST_F(OperatorToStringTest, HashJoin) {
  Symbol lhs_sym = GetSymbol("node1");
  Symbol rhs_sym = GetSymbol("node2");

  std::shared_ptr<LogicalOperator> lhs_match = std::make_shared<ScanAll>(nullptr, lhs_sym);
  std::shared_ptr<LogicalOperator> rhs_match = std::make_shared<ScanAll>(nullptr, rhs_sym);
  std::shared_ptr<LogicalOperator> last_op = std::make_shared<HashJoin>(
      lhs_match, std::vector<Symbol>{lhs_sym}, rhs_match, std::vector<Symbol>{rhs_sym}, nullptr);

  std::string expected_string{"HashJoin {node1 : node2}"};
  EXPECT_EQ(last_op->ToString(&dba), expected_string);
}

/// `UNWIND [1] AS i CALL (i) { WHEN i = 1 AND EXISTS {...} THEN RETURN 10 AS x ELSE RETURN 20 AS x }`, or with
/// `pattern_filters` as the predicate's folds.
std::shared_ptr<Conditional> MakePrintedConditional(
    AstStorage &storage, SymbolTable &symbol_table,
    std::vector<std::shared_ptr<LogicalOperator>> pattern_filters = {}) {
  auto i = symbol_table.CreateSymbol("i", true);
  auto x = symbol_table.CreateSymbol("x", true);
  auto exists = symbol_table.CreateSymbol("exists", true);
  auto unwind = std::make_shared<plan::Unwind>(
      nullptr, storage.Create<ListLiteral>(std::vector<Expression *>{storage.Create<PrimitiveLiteral>(1)}), i);
  auto *predicate = storage.Create<EqualOperator>(storage.Create<Identifier>("i"), storage.Create<PrimitiveLiteral>(1));
  if (pattern_filters.empty()) {
    pattern_filters.push_back(std::make_shared<EvaluatePatternFilter>(nullptr, exists, Fold::kBool));
  }
  auto then = std::make_shared<Produce>(
      nullptr,
      std::vector<NamedExpression *>{storage.Create<NamedExpression>("x", storage.Create<PrimitiveLiteral>(10))});
  auto otherwise = std::make_shared<Produce>(
      nullptr,
      std::vector<NamedExpression *>{storage.Create<NamedExpression>("x", storage.Create<PrimitiveLiteral>(20))});
  return std::make_shared<Conditional>(
      unwind,
      std::vector<Conditional::Branch>{{.predicate = predicate, .pattern_filters = pattern_filters, .plan = then},
                                       {.plan = otherwise}},
      std::vector<Symbol>{x});
}

TEST_F(OperatorToStringTest, ConditionalPlan) {
  auto conditional = MakePrintedConditional(storage, symbol_table);
  std::stringstream out;
  PrettyPrint(dba, conditional.get(), &out);
  EXPECT_EQ(out.str(),
            " * Conditional {x}\n"
            " |\\ WHEN 0 EXISTS\n"
            " | * EvaluatePatternFilter\n"
            " | * Once\n"
            " |\\ WHEN 0\n"
            " | * Produce {x}\n"
            " | * Once\n"
            " |\\ ELSE\n"
            " | * Produce {x}\n"
            " | * Once\n"
            " * Unwind\n"
            " * Once\n");
}

TEST_F(OperatorToStringTest, ConditionalPlanNamesFolds) {
  // WHEN COUNT {...} > 0 AND size(COLLECT {...}) > 0 AND size([(n)--() | 1]) > 0
  auto fold_symbol = GetSymbol("fold");
  auto conditional = MakePrintedConditional(
      storage,
      symbol_table,
      {std::make_shared<EvaluatePatternFilter>(nullptr, fold_symbol, Fold::kCount),
       std::make_shared<EvaluatePatternFilter>(nullptr, fold_symbol, fold_symbol),
       std::make_shared<RollUpApply>(
           std::make_shared<Once>(), std::make_shared<Once>(), std::vector<Symbol>{fold_symbol}, fold_symbol)});
  std::stringstream out;
  PrettyPrint(dba, conditional.get(), &out);
  EXPECT_EQ(out.str(),
            " * Conditional {x}\n"
            " |\\ WHEN 0 COUNT\n"
            " | * EvaluatePatternFilter\n"
            " | * Once\n"
            " |\\ WHEN 0 COLLECT\n"
            " | * EvaluatePatternFilter\n"
            " | * Once\n"
            " |\\ WHEN 0 pattern comprehension\n"
            " | * RollUpApply (list)\n"
            " | |\\ \n"
            " | | * Once\n"
            " | * Once\n"
            " |\\ WHEN 0\n"
            " | * Produce {x}\n"
            " | * Once\n"
            " |\\ ELSE\n"
            " | * Produce {x}\n"
            " | * Once\n"
            " * Unwind\n"
            " * Once\n");
}
