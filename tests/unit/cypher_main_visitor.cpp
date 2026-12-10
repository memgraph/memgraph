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

#include <pthread.h>
#include <algorithm>
#include <climits>
#include <functional>
#include <initializer_list>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

//////////////////////////////////////////////////////
// "json.hpp" uses libc's EOF macro while
// "antlr4-runtime.h" contains a static variable of the
// same name, EOF.
#include <nlohmann/json.hpp>
// Same is true for <boost/geometry.hpp> that is included by ast.hpp
#include "query/frontend/ast/ast.hpp"
//////////////////////////////////////////////////////
#pragma push_macro("EOF")  // hide EOF for antlr headers
#include "antlr4-runtime/antlr4-runtime.h"
#include "query/frontend/opencypher/generated/MemgraphCypherBaseVisitor.h"
#pragma pop_macro("EOF")  // bring back EOF
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "query/exceptions.hpp"
#include "query/frontend/ast/cypher_main_visitor.hpp"
#include "query/frontend/ast/query/user_profile.hpp"
#include "query/frontend/opencypher/parser.hpp"
#include "query/frontend/semantic/rw_checker.hpp"
#include "query/frontend/stripped.hpp"
#include "query/parameters.hpp"
#include "query/procedure/cypher_types.hpp"
#include "query/procedure/mg_procedure_impl.hpp"
#include "query/procedure/module.hpp"
#include "query/typed_value.hpp"

#include "storage/v2/constraints/type_constraints_kind.hpp"
#include "utils/logging.hpp"
#include "utils/stack_headroom.hpp"
#include "utils/string.hpp"
#include "utils/variant_helpers.hpp"

using namespace memgraph::query;
using namespace memgraph::query::frontend;
using memgraph::query::TypedValue;
using testing::ElementsAre;
using testing::HasSubstr;
using testing::NotNull;
using testing::Pair;
using testing::UnorderedElementsAre;

namespace r = ranges;
namespace rv = ranges::views;

// Base class for all test types
class Base {
 public:
  ParsingContext context_;
  Parameters parameters_;

  virtual ~Base() = default;

  virtual Query *ParseQuery(const std::string &query_string) = 0;

  virtual PropertyIx Prop(const std::string &prop_name) = 0;

  virtual LabelIx Label(const std::string &label_name) = 0;

  virtual EdgeTypeIx EdgeType(const std::string &edge_type_name) = 0;

  // At end of test clear any persisted state
  virtual void Reset() = 0;

  TypedValue LiteralValue(Expression *expression) {
    if (context_.is_query_cached) {
      auto *param_lookup = dynamic_cast<ParameterLookup *>(expression);
      return TypedValue(parameters_.AtTokenPosition(param_lookup->token_position_));
    } else {
      auto *literal = dynamic_cast<PrimitiveLiteral *>(expression);
      return TypedValue(literal->value_);
    }
  }

  TypedValue GetLiteral(Expression *expression, const bool use_parameter_lookup,
                        const std::optional<int> &token_position = std::nullopt) const {
    if (use_parameter_lookup) {
      auto *param_lookup = dynamic_cast<ParameterLookup *>(expression);
      if (param_lookup == nullptr) {
        ADD_FAILURE();
        return {};
      }
      if (token_position) {
        EXPECT_EQ(param_lookup->token_position_, *token_position);
      }
      return TypedValue(parameters_.AtTokenPosition(param_lookup->token_position_));
    }

    auto *literal = dynamic_cast<PrimitiveLiteral *>(expression);
    if (literal == nullptr) {
      ADD_FAILURE();
      return {};
    }
    if (token_position) {
      EXPECT_EQ(literal->token_position_, *token_position);
    }
    return TypedValue(literal->value_);
  }

  template <class TValue>
  void CheckLiteral(Expression *expression, const TValue &expected,
                    const std::optional<int> &token_position = std::nullopt) const {
    TypedValue expected_tv(expected);
    const auto use_parameter_lookup = !expected_tv.IsNull() && context_.is_query_cached;
    TypedValue value = GetLiteral(expression, use_parameter_lookup, token_position);
    EXPECT_TRUE(TypedValue::BoolEqual{}(value, expected_tv));
  }
};

// This generator uses ast constructed by parsing the query.
class AstGenerator : public Base {
 public:
  Query *ParseQuery(const std::string &query_string) override {
    ::frontend::opencypher::Parser parser(query_string);
    Parameters parameters;
    CypherMainVisitor visitor(context_, &ast_storage_, &parameters);
    visitor.visit(parser.tree());
    return visitor.query();
  }

  PropertyIx Prop(const std::string &prop_name) override { return ast_storage_.GetPropertyIx(prop_name); }

  LabelIx Label(const std::string &name) override { return ast_storage_.GetLabelIx(name); }

  EdgeTypeIx EdgeType(const std::string &name) override { return ast_storage_.GetEdgeTypeIx(name); }

  void Reset() override { ast_storage_ = AstStorage{}; }

  AstStorage ast_storage_;
};

// This clones ast, but uses original one. This done just to ensure that cloning
// doesn't change original.
class OriginalAfterCloningAstGenerator : public AstGenerator {
 public:
  Query *ParseQuery(const std::string &query_string) override {
    auto *original_query = AstGenerator::ParseQuery(query_string);
    AstStorage storage;
    original_query->Clone(&storage);
    return original_query;
  }
};

// This generator clones parsed ast and uses that one.
// Original ast is cleared after cloning to ensure that cloned ast doesn't reuse
// any data from original ast.
class ClonedAstGenerator : public Base {
 public:
  Query *ParseQuery(const std::string &query_string) override {
    ::frontend::opencypher::Parser parser(query_string);
    Parameters parameters;
    AstStorage tmp_storage;
    {
      // Add a label, property and edge type into temporary storage so
      // indices have to change in cloned AST.
      tmp_storage.GetLabelIx("jkfdklajfkdalsj");
      tmp_storage.GetPropertyIx("fdjakfjdklfjdaslk");
      tmp_storage.GetEdgeTypeIx("fdjkalfjdlkajfdkla");
    }
    CypherMainVisitor visitor(context_, &tmp_storage, &parameters);
    visitor.visit(parser.tree());
    return visitor.query()->Clone(&ast_storage_);
  }

  PropertyIx Prop(const std::string &prop_name) override { return ast_storage_.GetPropertyIx(prop_name); }

  LabelIx Label(const std::string &name) override { return ast_storage_.GetLabelIx(name); }

  EdgeTypeIx EdgeType(const std::string &name) override { return ast_storage_.GetEdgeTypeIx(name); }

  void Reset() override { ast_storage_ = AstStorage{}; }

  AstStorage ast_storage_;
};

// This generator strips ast, clones it and then plugs stripped out literals in
// the same way it is done in ast cacheing in interpreter.
class CachedAstGenerator : public Base {
 public:
  Query *ParseQuery(const std::string &query_string) override {
    context_.is_query_cached = true;
    StrippedQuery stripped(query_string);
    parameters_ = stripped.literals();
    ::frontend::opencypher::Parser parser(stripped.stripped_query().str());
    Parameters parameters;
    AstStorage tmp_storage;
    CypherMainVisitor visitor(context_, &tmp_storage, &parameters);
    visitor.visit(parser.tree());
    return visitor.query()->Clone(&ast_storage_);
  }

  PropertyIx Prop(const std::string &prop_name) override { return ast_storage_.GetPropertyIx(prop_name); }

  LabelIx Label(const std::string &name) override { return ast_storage_.GetLabelIx(name); }

  EdgeTypeIx EdgeType(const std::string &name) override { return ast_storage_.GetEdgeTypeIx(name); }

  void Reset() override { ast_storage_ = AstStorage{}; }

  AstStorage ast_storage_;
};

constexpr bool kRead = false;
constexpr bool kWrite = !kRead;

void CheckRWType(const CypherQuery *cypher_query, bool is_write) {
  memgraph::query::RWChecker rw_checker;
  const_cast<CypherQuery *>(cypher_query)->Accept(rw_checker);
  EXPECT_EQ(is_write, rw_checker.IsWrite());
}

void CheckRWType(const ProfileQuery *query, bool is_write) { CheckRWType(query->cypher_query_, is_write); }

template <typename T, typename = std::enable_if_t<!std::is_same_v<T, CypherQuery> && !std::is_same_v<T, ProfileQuery>>>
void CheckRWType(T *query, bool is_write) {
  if (const auto *cypher_query = memgraph::utils::Downcast<CypherQuery>(query))
    CheckRWType(cypher_query, is_write);
  else if (const auto *profile_query = memgraph::utils::Downcast<ProfileQuery>(query))
    CheckRWType(profile_query, is_write);
  // NO OTHER TYPE IS CHECKED
}

class MockModule : public procedure::Module {
 public:
  MockModule() = default;
  ~MockModule() override = default;
  MockModule(const MockModule &) = delete;
  MockModule(MockModule &&) = delete;
  MockModule &operator=(const MockModule &) = delete;
  MockModule &operator=(MockModule &&) = delete;

  bool Close() override { return true; };

  const std::map<std::string, mgp_proc, std::less<>> *Procedures() const override { return &procedures; }

  const std::map<std::string, mgp_trans, std::less<>> *Transformations() const override { return &transformations; }

  const std::map<std::string, mgp_func, std::less<>> *Functions() const override { return &functions; }

  std::optional<std::filesystem::path> Path() const override { return std::nullopt; };

  std::map<std::string, mgp_proc, std::less<>> procedures{};
  std::map<std::string, mgp_trans, std::less<>> transformations{};
  std::map<std::string, mgp_func, std::less<>> functions{};
};

void DummyProcCallback(mgp_list * /*args*/, mgp_graph * /*graph*/, mgp_result * /*result*/, mgp_memory * /*memory*/) {};
void DummyFuncCallback(mgp_list * /*args*/, mgp_func_context * /*func_ctx*/, mgp_func_result * /*result*/,
                       mgp_memory * /*memory*/) {};

std::string ProcNameFor(const GraphAccess access) {
  switch (access) {
    case GraphAccess::None:
      return "graph_free";
    case GraphAccess::Read:
      return "read";
    case GraphAccess::Write:
      return "write";
  }
}

class CypherMainVisitorTest : public ::testing::TestWithParam<std::shared_ptr<Base>> {
 public:
  void SetUp() override {
    {
      auto mock_module_owner = std::make_unique<MockModule>();
      mock_module = mock_module_owner.get();
      procedure::gModuleRegistry.RegisterModule("mock_module", std::move(mock_module_owner));
    }
    {
      auto mock_module_with_dots_in_name_owner = std::make_unique<MockModule>();
      mock_module_with_dots_in_name = mock_module_with_dots_in_name_owner.get();
      procedure::gModuleRegistry.RegisterModule("mock_module.with.dots.in.name",
                                                std::move(mock_module_with_dots_in_name_owner));
    }
  }

  void TearDown() override {
    GetParam()->Reset();
    // To release any_type
    procedure::gModuleRegistry.UnloadAllModules();
  }

  static void AddProc(MockModule &module, const char *name, const std::vector<std::string_view> &args,
                      const std::vector<std::string_view> &results, const GraphAccess access) {
    memgraph::utils::MemoryResource *memory = memgraph::utils::NewDeleteResource();
    mgp_proc proc(name, DummyProcCallback, memory, {.graph_access = access});
    for (const auto arg : args) {
      proc.args.emplace_back(memgraph::utils::pmr::string{arg, memory}, &any_type);
    }
    for (const auto result : results) {
      proc.results.emplace(memgraph::utils::pmr::string{result, memory}, std::make_pair(&any_type, false));
    }
    module.procedures.emplace(name, std::move(proc));
  }

  static void AddFunc(MockModule &module, const char *name, const std::vector<std::string_view> &args) {
    memgraph::utils::MemoryResource *memory = memgraph::utils::NewDeleteResource();
    mgp_func func(name, DummyFuncCallback, memory);
    for (const auto arg : args) {
      func.args.emplace_back(memgraph::utils::pmr::string{arg, memory}, &any_type);
    }
    module.functions.emplace(name, std::move(func));
  }

  std::string CreateProcByType(const GraphAccess access, const std::vector<std::string_view> &args) {
    const auto proc_name = std::string{"proc_"} + ProcNameFor(access);
    SCOPED_TRACE(proc_name);
    AddProc(*mock_module, proc_name.c_str(), {}, args, access);
    return std::string{"mock_module."} + proc_name;
  }

  static const procedure::AnyType any_type;
  MockModule *mock_module{nullptr};
  MockModule *mock_module_with_dots_in_name{nullptr};
};

const procedure::AnyType CypherMainVisitorTest::any_type{};

/// DEVNOTE: I DO NOT LIKE THIS
///          We are using global values that maybe have persistent state
///          hence the need for calling Reset() in TearDown()
std::shared_ptr<Base> gAstGeneratorTypes[] = {
    std::make_shared<AstGenerator>(),
    std::make_shared<OriginalAfterCloningAstGenerator>(),
    std::make_shared<ClonedAstGenerator>(),
    std::make_shared<CachedAstGenerator>(),
};

INSTANTIATE_TEST_SUITE_P(AstGeneratorTypes, CypherMainVisitorTest, ::testing::ValuesIn(gAstGeneratorTypes));

// NOTE: The above used to use *Typed Tests* functionality of gtest library.
// Unfortunately, the compilation time of this test increased to full 2 minutes!
// Although using Typed Tests is the recommended way to achieve what we want, we
// are (ab)using *Value-Parameterized Tests* functionality instead. This cuts
// down the compilation time to about 20 seconds. The original code is here for
// future reference in case someone gets the idea to change to *appropriate*
// Typed Tests mechanism and ruin the compilation times.
//
// typedef ::testing::Types<AstGenerator, OriginalAfterCloningAstGenerator,
//                          ClonedAstGenerator, CachedAstGenerator>
//     AstGeneratorTypes;
//
// TYPED_TEST_SUITE(CypherMainVisitorTest, AstGeneratorTypes);

TEST_P(CypherMainVisitorTest, SyntaxException) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("CREATE ()-[*1....2]-()"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, SyntaxExceptionOnTrailingText) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("RETURN 2 + 2 mirko"), SyntaxException);
}

namespace {
// Runs `work` on a thread with the given stack size and returns what it threw,
// so that a guard reading the stack it has can be given two different stacks.
std::string ThrownOnStackOf(size_t stack_bytes, std::function<void()> work) {
  struct Job {
    std::function<void()> *work;
    std::string thrown;
  } job{&work, ""};

  pthread_attr_t attr;
  pthread_attr_init(&attr);
  pthread_attr_setstacksize(&attr, stack_bytes);

  pthread_t tid{};
  auto *entry = +[](void *arg) -> void * {
    auto *j = static_cast<Job *>(arg);
    try {
      (*j->work)();
    } catch (const std::exception &e) {
      j->thrown = e.what();
    }
    return nullptr;
  };
  if (pthread_create(&tid, &attr, entry, &job) != 0) {
    // Joining a thread that was never started is undefined, so say so and give back something no
    // assertion below will mistake for a result.
    pthread_attr_destroy(&attr);
    ADD_FAILURE() << "could not start a thread with a stack of " << stack_bytes << " bytes";
    return "<no thread>";
  }
  pthread_join(tid, nullptr);
  pthread_attr_destroy(&attr);
  return job.thrown;
}

/// Comfortably more than any build needs for the nesting these tests parse, so that which side of
/// the bound a query falls on does not move with the frame sizes a build happens to produce.
constexpr size_t kAmpleStack = 64UL * 1024UL * 1024UL;
constexpr size_t kTightStack = 512UL * 1024UL;

/// What a thread serving a client is given, so that a depth chosen against a running server means
/// the same thing here. Where a bound falls moves with the stack, so a test naming a depth has to
/// name the stack it was measured on.
constexpr size_t kTypicalStack = 8UL * 1024UL * 1024UL;

std::string NestedParens(size_t depth) {
  return "RETURN " + std::string(depth, '(') + "1" + std::string(depth, ')') + " AS v";
}

std::string NestedCallSubquery(size_t depth) {
  std::string inner = "RETURN 1 AS x";
  for (size_t i = 0; i < depth; ++i) inner = "CALL { " + inner + " } RETURN x";
  return inner;
}

std::string NestedCase(size_t depth) {
  std::string inner = "1";
  for (size_t i = 0; i < depth; ++i) inner = "CASE WHEN true THEN " + inner + " END";
  return "RETURN " + inner + " AS v";
}

void ParseAndBuild(const std::string &query) {
  ::frontend::opencypher::Parser parser(query);
  AstStorage storage;
  Parameters parameters;
  ParsingContext context;
  CypherMainVisitor visitor(context, &storage, &parameters);
  visitor.visit(parser.tree());
}
}  // namespace

TEST(CypherMainVisitorStack, HeadroomNeverExceedsTheStackTheThreadHas) {
  // A reading larger than the thread's whole stack would satisfy any reserve and leave the descent
  // unbounded, so the headroom reported has to be something the thread could actually use.
  size_t reported = 0;
  ThrownOnStackOf(kTightStack, [&] { reported = memgraph::utils::StackHeadroom(); });

  EXPECT_GT(reported, 0U);
  EXPECT_LE(reported, kTightStack);
}

TEST(CypherMainVisitorStack, DepthAllowedFollowsTheStackAvailable) {
  // The nesting a thread can take depends on the stack that thread has, so the same query is
  // refused on a small stack and parsed on the usual one. A limit counting the query instead has
  // to answer both the same way, and is therefore wrong on one of them.
  auto const query = NestedParens(1000);

  EXPECT_THAT(ThrownOnStackOf(kTightStack, [&] { ParseAndBuild(query); }), ::testing::HasSubstr("nested too deeply"));
  EXPECT_EQ(ThrownOnStackOf(kAmpleStack, [&] { ParseAndBuild(query); }), "");
}

TEST(CypherMainVisitorStack, NestingOfClausesIsBoundedToo) {
  // A nested subquery is a clause rather than an expression, so it recurses through the clause
  // visitors without passing the expression chain. The parser takes this nesting, which leaves the
  // walk that builds the AST to refuse it.
  auto const query = NestedCallSubquery(100000);

  EXPECT_THAT(ThrownOnStackOf(kAmpleStack, [&] { ParseAndBuild(query); }), ::testing::HasSubstr("nested too deeply"));
}

TEST(CypherMainVisitorStack, NestingThatCostsNoBracketsIsBoundedToo) {
  // A level of CASE occupies few parse tree levels and large frames, the opposite way round from a
  // parenthesis, so a bound that holds for one shape has to be read off the stack to hold for this
  // one as well.
  auto const query = NestedCase(400);

  EXPECT_THAT(ThrownOnStackOf(kTightStack, [&] { ParseAndBuild(query); }), ::testing::HasSubstr("nested too deeply"));
  EXPECT_EQ(ThrownOnStackOf(kAmpleStack, [&] { ParseAndBuild(query); }), "");
}

TEST(CypherMainVisitorStack, AnUnaliasedReturnItemIsNamedWithoutRecursion) {
  // An unaliased item is named after the text it was written as. Asking the parse tree for that
  // text used to walk it one frame per level, below every check, so a query the walk above accepted
  // exhausted the stack while naming the column. The names are what prove the text is still read
  // the same way, and the nesting is what reaches the old crash.
  EXPECT_EQ(ThrownOnStackOf(kAmpleStack,
                            [&] {
                              auto const query = "RETURN " + std::string(1500, '(') + "1" + std::string(1500, ')');
                              ParseAndBuild(query);
                            }),
            "");

  ::frontend::opencypher::Parser parser("RETURN (( 1 + 2 )), -3 AS x, 4");
  AstStorage storage;
  Parameters parameters;
  ParsingContext context;
  CypherMainVisitor visitor(context, &storage, &parameters);
  visitor.visit(parser.tree());
  auto *query = memgraph::utils::Downcast<CypherQuery>(visitor.query());
  ASSERT_TRUE(query);
  auto *ret = memgraph::utils::Downcast<Return>(query->single_query_->clauses_.back());
  ASSERT_TRUE(ret);
  ASSERT_EQ(ret->body_.named_expressions.size(), 3U);
  EXPECT_EQ(ret->body_.named_expressions[0]->name_, "((1+2))");
  EXPECT_EQ(ret->body_.named_expressions[1]->name_, "x");
  EXPECT_EQ(ret->body_.named_expressions[2]->name_, "4");
}

TEST(CypherMainVisitorStack, LabelNegationIsBounded) {
  // A label expression reaches its own walk through a node pattern, so neither the expression chain
  // nor the clause walk passes through it. Each negation is one level there and few in the parse
  // tree, so the parser hands it on long after a count of brackets would have stopped.
  auto const query = "MATCH (n:" + std::string(80000, '!') + "A) RETURN n";

  EXPECT_THAT(ThrownOnStackOf(kTypicalStack, [&] { ParseAndBuild(query); }), ::testing::HasSubstr("nested too deeply"));
}

TEST(CypherMainVisitorStack, PredictingAnAlternativeHasRoomToWalkTheRulesBelowIt) {
  // Deciding which alternative a rule takes can walk every rule context already on the stack, which
  // happens inside the parser runtime where no check of ours sits. The reserve a parse keeps is a
  // share of its stack so that this walk fits in what is left; a fixed reserve left a band that
  // parsed far enough to predict and then ran out while predicting.
  //
  // The variable-length pattern is what makes the first parsing pass give up and the second, which
  // is the one that predicts with the full context, run at all.
  auto const query = "MATCH (x)-[*{p: 1}]->(m) RETURN " + std::string(5000, '(') + "CASE WHEN x:A THEN 1 ELSE 0 END" +
                     std::string(5000, ')') + " AS v";

  EXPECT_THAT(ThrownOnStackOf(kTypicalStack, [&] { ParseAndBuild(query); }), ::testing::HasSubstr("nested too deeply"));
}

TEST(CypherMainVisitorStack, TheWalkThatBuildsRefusesWhatTheParserAccepted) {
  // Two stops answer for nesting, and which one answers depends on the depth: the parser refuses
  // what it cannot parse, and the walk that builds the AST refuses what parsed but cannot be
  // walked. Without a depth in the second band the walk's stop is never the one that fires, and
  // removing it would leave every test here still passing.
  auto const shallow_enough_to_parse = "RETURN " + std::string(2500, '(') + "1" + std::string(2500, ')') + " AS v";

  EXPECT_THAT(ThrownOnStackOf(kTypicalStack, [&] { ParseAndBuild(shallow_enough_to_parse); }),
              ::testing::HasSubstr("nested too deeply to build"));
}

TEST_P(CypherMainVisitorTest, NestingTooDeep) {
  auto &ast_generator = *GetParam();
  auto nested_parens = [](size_t depth) {
    return "RETURN " + std::string(depth, '(') + "1" + std::string(depth, ')') + " AS v";
  };

  // Modest nesting parses; nesting past what the stack can hold is refused rather than walked. The
  // depths are far from the bound on either side, since where the bound falls moves with the build.
  ASSERT_NO_THROW(ast_generator.ParseQuery(nested_parens(50)));
  ASSERT_THROW(ast_generator.ParseQuery(nested_parens(20000)), NestingTooDeepException);
}

TEST_P(CypherMainVisitorTest, NestingTooDeepForTheParserItself) {
  auto &ast_generator = *GetParam();
  // Nesting this deep exhausts the stack in the parser, before any tree exists to walk, so it is
  // the parser's own check that has to refuse it.
  auto const depth = 10000;
  auto const query = "RETURN " + std::string(depth, '(') + "1" + std::string(depth, ')') + " AS v";
  ASSERT_THROW(ast_generator.ParseQuery(query), NestingTooDeepException);
}

TEST_P(CypherMainVisitorTest, BracketsInsideAStringAreNotNesting) {
  auto &ast_generator = *GetParam();
  // A literal's contents are not nesting, however much of a bracket they hold.
  auto const query = "RETURN '" + std::string(2000, '(') + "' AS v";
  ASSERT_NO_THROW(ast_generator.ParseQuery(query));
}

TEST_P(CypherMainVisitorTest, LongOperatorChainIsNotNesting) {
  auto &ast_generator = *GetParam();
  // A long operator chain parses: it is breadth rather than depth, so no limit applies to it.
  std::string chain = "RETURN 1";
  for (size_t i = 0; i < 4000; ++i) chain += " OR 1";
  ASSERT_NO_THROW(ast_generator.ParseQuery(chain));
}

TEST_P(CypherMainVisitorTest, PropertyLookup) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN n.x"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *property_lookup = dynamic_cast<PropertyLookup *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(property_lookup->expression_);
  auto identifier = dynamic_cast<Identifier *>(property_lookup->expression_);
  ASSERT_TRUE(identifier);
  ASSERT_EQ(identifier->name_, "n");
  ASSERT_EQ(property_lookup->property_, ast_generator.Prop("x"));
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, LabelsTest) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN n:x:y"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *labels_test = dynamic_cast<LabelsTest *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(labels_test->expression_);
  auto identifier = dynamic_cast<Identifier *>(labels_test->expression_);
  ASSERT_TRUE(identifier);
  ASSERT_EQ(identifier->name_, "n");
  ASSERT_THAT(labels_test->Cnf()->labels, ElementsAre(ast_generator.Label("x"), ast_generator.Label("y")));
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, EscapedLabel) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN n:`l-$\"'ab``e````l`"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *labels_test = dynamic_cast<LabelsTest *>(return_clause->body_.named_expressions[0]->expression_);
  auto identifier = dynamic_cast<Identifier *>(labels_test->expression_);
  ASSERT_EQ(identifier->name_, "n");
  ASSERT_THAT(labels_test->Cnf()->labels, ElementsAre(ast_generator.Label("l-$\"'ab`e``l")));
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, KeywordLabel) {
  for (const auto &label : {"DeLete", "UsER"}) {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(fmt::format("RETURN n:{}", label)));
    ASSERT_TRUE(query);
    ASSERT_TRUE(query->single_query_);
    auto *single_query = query->single_query_;
    ASSERT_EQ(single_query->clauses_.size(), 1U);
    auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
    auto *labels_test = dynamic_cast<LabelsTest *>(return_clause->body_.named_expressions[0]->expression_);
    auto identifier = dynamic_cast<Identifier *>(labels_test->expression_);
    ASSERT_EQ(identifier->name_, "n");
    ASSERT_THAT(labels_test->Cnf()->labels, ElementsAre(ast_generator.Label(label)));
    CheckRWType(query, kRead);
  }
}

TEST_P(CypherMainVisitorTest, HexLetterLabel) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN n:a"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *labels_test = dynamic_cast<LabelsTest *>(return_clause->body_.named_expressions[0]->expression_);
  auto identifier = dynamic_cast<Identifier *>(labels_test->expression_);
  EXPECT_EQ(identifier->name_, "n");
  ASSERT_THAT(labels_test->Cnf()->labels, ElementsAre(ast_generator.Label("a")));
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, ReturnNoDistinctNoBagSemantics) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN x"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ASSERT_FALSE(return_clause->body_.all_identifiers);
  ASSERT_EQ(return_clause->body_.order_by.size(), 0U);
  ASSERT_EQ(return_clause->body_.named_expressions.size(), 1U);
  ASSERT_FALSE(return_clause->body_.limit);
  ASSERT_FALSE(return_clause->body_.skip);
  ASSERT_FALSE(return_clause->body_.distinct);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, ReturnDistinct) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN DISTINCT x"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ASSERT_TRUE(return_clause->body_.distinct);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, ReturnLimit) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN x LIMIT 5"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ASSERT_TRUE(return_clause->body_.limit);
  ast_generator.CheckLiteral(return_clause->body_.limit, 5);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, ReturnSkip) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN x SKIP 5"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ASSERT_TRUE(return_clause->body_.skip);
  ast_generator.CheckLiteral(return_clause->body_.skip, 5);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, ReturnOrderBy) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN x, y, z ORDER BY z ASC, x, y DESC"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ASSERT_EQ(return_clause->body_.order_by.size(), 3U);
  std::vector<std::pair<Ordering, std::string>> ordering;
  for (const auto &sort_item : return_clause->body_.order_by) {
    auto *identifier = dynamic_cast<Identifier *>(sort_item.expression);
    ordering.emplace_back(sort_item.ordering, identifier->name_);
  }
  ASSERT_THAT(ordering,
              UnorderedElementsAre(Pair(Ordering::ASC, "z"), Pair(Ordering::ASC, "x"), Pair(Ordering::DESC, "y")));
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, ReturnOrderByAggregatedItem) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(
      ast_generator.ParseQuery("MATCH (n) RETURN n.type, count( n.value ) ORDER BY COUNT(n.value), n.type"));
  ASSERT_TRUE(query);
  auto *return_clause = dynamic_cast<Return *>(query->single_query_->clauses_[1]);
  auto const &items = return_clause->body_.named_expressions;
  auto const &order_by = return_clause->body_.order_by;
  ASSERT_EQ(order_by.size(), 2U);
  auto *count = dynamic_cast<Identifier *>(order_by[0].expression);
  ASSERT_TRUE(count);
  EXPECT_EQ(count->name_, items[1]->name_);
  auto *type = dynamic_cast<Identifier *>(order_by[1].expression);
  ASSERT_TRUE(type);
  EXPECT_EQ(type->name_, items[0]->name_);
}

TEST_P(CypherMainVisitorTest, ReturnOrderByExpressionOfAggregatedItem) {
  auto &ast_generator = *GetParam();
  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH (n) RETURN count(n) AS c ORDER BY -count(n)"));
  ASSERT_TRUE(query);
  auto *return_clause = dynamic_cast<Return *>(query->single_query_->clauses_[1]);
  auto *minus = dynamic_cast<UnaryMinusOperator *>(return_clause->body_.order_by[0].expression);
  ASSERT_TRUE(minus);
  auto *count = dynamic_cast<Identifier *>(minus->expression_);
  ASSERT_TRUE(count);
  EXPECT_EQ(count->name_, "c");
}

// Rewriting inside it would detach a subtree that nothing goes on to read.
TEST_P(CypherMainVisitorTest, ReturnOrderByUnprojectedAggregationKeepsItsArgument) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(
      ast_generator.ParseQuery("MATCH (n) RETURN n.value AS v, count(n.value) AS c ORDER BY sum(n.value)"));
  ASSERT_TRUE(query);
  auto *return_clause = dynamic_cast<Return *>(query->single_query_->clauses_[1]);
  auto *sum = dynamic_cast<Aggregation *>(return_clause->body_.order_by[0].expression);
  ASSERT_TRUE(sum);
  EXPECT_TRUE(dynamic_cast<PropertyLookup *>(sum->expression1_));
}

TEST_P(CypherMainVisitorTest, WithWhereAggregatedItem) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(
      ast_generator.ParseQuery("MATCH (n) WITH n.type AS t, count(n) AS c WHERE count(n) > t RETURN t"));
  ASSERT_TRUE(query);
  auto *with = dynamic_cast<With *>(query->single_query_->clauses_[1]);
  ASSERT_TRUE(with->where_);
  auto *greater = dynamic_cast<GreaterOperator *>(with->where_->expression_);
  ASSERT_TRUE(greater);
  auto *count = dynamic_cast<Identifier *>(greater->expression1_);
  ASSERT_TRUE(count);
  EXPECT_EQ(count->name_, "c");
}

TEST_P(CypherMainVisitorTest, ReturnOrderByProjectedItemNeedsAggregation) {
  auto &ast_generator = *GetParam();
  for (auto const *text : {"MATCH (n) RETURN n.x AS x ORDER BY n.x",
                           "MATCH (n) RETURN n.x AS x, EXISTS { MATCH (m) RETURN count(m) } AS e ORDER BY n.x"}) {
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(text));
    ASSERT_TRUE(query);
    auto *return_clause = dynamic_cast<Return *>(query->single_query_->clauses_[1]);
    EXPECT_TRUE(dynamic_cast<PropertyLookup *>(return_clause->body_.order_by[0].expression)) << text;
  }
}

TEST_P(CypherMainVisitorTest, ReturnOrderByDifferentAggregatedItem) {
  auto &ast_generator = *GetParam();
  for (auto const *text : {"MATCH (n) RETURN count(DISTINCT n.x) AS c ORDER BY count(n.x)",
                           "MATCH (n) RETURN toUpper(n.x) AS u, count(*) AS c ORDER BY toLower(n.x)",
                           "MATCH (n) RETURN n:A AS a, count(*) AS c ORDER BY n:B",
                           // Two kinds that differ hold no common state, so neither is read through the other. An
                           // addition and a subtraction are both state-free and take the same children, which
                           // nothing but the kinds themselves tells apart.
                           "MATCH (n) RETURN n:A AS a, count(*) AS c ORDER BY n.A",
                           "MATCH (n) RETURN n.x AS v, count(*) AS c ORDER BY [n.x]",
                           "MATCH (n) RETURN n.x + n.y AS v, count(*) AS c ORDER BY n.x - n.y",
                           "MATCH (n) RETURN n:!A AS a, count(*) AS c ORDER BY n:!B",
                           "MATCH (n) RETURN n:!A AS a, count(*) AS c ORDER BY n:A"}) {
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(text));
    ASSERT_TRUE(query);
    auto *return_clause = dynamic_cast<Return *>(query->single_query_->clauses_[1]);
    EXPECT_FALSE(dynamic_cast<Identifier *>(return_clause->body_.order_by[0].expression)) << text;
  }
}

// A form that binds a variable holds the bound variable, the list it ranges over, and a body that reads the variable.
// Comparing only some of those would call two different tests the same, so matching such a form at all requires
// comparing the body under the binding, and until it does the form matches nothing.
TEST_P(CypherMainVisitorTest, ReturnOrderByAggregatedItemBindingAVariable) {
  auto &ast_generator = *GetParam();
  auto const order_by = [&](auto const *text) {
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(text));
    return dynamic_cast<Return *>(query->single_query_->clauses_[1])->body_.order_by[0].expression;
  };
  for (auto const *text :
       {"MATCH (n) RETURN all(x IN n.list WHERE x > n.a) AS v, count(*) AS c ORDER BY all(x IN n.list WHERE x > n.b)",
        "MATCH (n) RETURN any(x IN n.list WHERE x > n.a) AS v, count(*) AS c ORDER BY any(x IN n.list WHERE x > n.b)",
        "MATCH (n) RETURN [x IN n.list WHERE x > n.a] AS v, count(*) AS c ORDER BY [x IN n.list WHERE x > n.b]",
        "MATCH (n) RETURN none(x IN n.list WHERE x > n.a) AS v, count(*) AS c ORDER BY none(x IN n.list WHERE x > "
        "n.b)",
        "MATCH (n) RETURN single(x IN n.list WHERE x > n.a) AS v, count(*) AS c ORDER BY single(x IN n.list WHERE x "
        "> n.b)",
        "MATCH (n) RETURN reduce(a = n.z, x IN n.list | a + n.p) AS v, count(*) AS c ORDER BY reduce(a = n.z, x IN "
        "n.list | a + n.q)"}) {
    EXPECT_FALSE(dynamic_cast<Identifier *>(order_by(text))) << text;
  }

  // The list a binding form ranges over is read outside the binding, so a projected item repeating it may not be
  // substituted in: the name the item carries is the one the form goes on to bind.
  auto *reduce = dynamic_cast<Reduce *>(
      order_by("MATCH (n) RETURN n.list AS x, count(*) AS c ORDER BY reduce(a = 0, x IN n.list | a + x)"));
  ASSERT_TRUE(reduce);
  EXPECT_TRUE(dynamic_cast<PropertyLookup *>(reduce->list_));
}

TEST_P(CypherMainVisitorTest, ReturnOrderByAggregatedLabelsTest) {
  auto &ast_generator = *GetParam();
  for (auto const *text : {"MATCH (n) RETURN n:A:B AS a, count(*) AS c ORDER BY n:A:B",
                           "MATCH (n) RETURN n:A|B AS a, count(*) AS c ORDER BY n:A|B",
                           // A test the plain-label form cannot express is kept whole, and is matched whole.
                           "MATCH (n) RETURN n:!A AS a, count(*) AS c ORDER BY n:!A",
                           "MATCH (n) RETURN n:(A|B)&!C AS a, count(*) AS c ORDER BY n:(A|B)&!C",
                           "MATCH (n) RETURN n:% AS a, count(*) AS c ORDER BY n:%"}) {
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(text));
    ASSERT_TRUE(query);
    auto *return_clause = dynamic_cast<Return *>(query->single_query_->clauses_[1]);
    auto *item = dynamic_cast<Identifier *>(return_clause->body_.order_by[0].expression);
    ASSERT_TRUE(item) << text;
    EXPECT_EQ(item->name_, "a");
  }
}

TEST_P(CypherMainVisitorTest, ReturnOrderByAggregatedItemWithParameter) {
  auto &ast_generator = *GetParam();
  auto const order_by = [&](auto const *text) {
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(text));
    return dynamic_cast<Return *>(query->single_query_->clauses_[1])->body_.order_by[0].expression;
  };
  for (auto const *text : {"MATCH (n) RETURN n.x + $p AS v, count(*) AS c ORDER BY n.x + $p",
                           "MATCH (n) RETURN n.x + $`p` AS v, count(*) AS c ORDER BY n.x + $p"}) {
    auto *same = dynamic_cast<Identifier *>(order_by(text));
    ASSERT_TRUE(same) << text;
    EXPECT_EQ(same->name_, "v");
  }
  for (auto const *text : {"MATCH (n) RETURN n.x + $p AS v, count(*) AS c ORDER BY n.x + $q",
                           "MATCH (n) RETURN n.x + $p AS v, count(*) AS c ORDER BY n.x + 1"}) {
    EXPECT_FALSE(dynamic_cast<Identifier *>(order_by(text))) << text;
  }
}

// A map holds its keys itself and its values as children, in no particular order, so matching it has to pair the two
// sides up by key rather than by position.
TEST_P(CypherMainVisitorTest, ReturnOrderByAggregatedItemWithMap) {
  auto &ast_generator = *GetParam();
  auto const order_by = [&](auto const *text) {
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(text));
    return dynamic_cast<Return *>(query->single_query_->clauses_[1])->body_.order_by[0].expression;
  };
  for (auto const *text : {"MATCH (n) RETURN {t: n.type} AS k, count(*) AS c ORDER BY {t: n.type}",
                           "MATCH (n) RETURN {a: n.x, b: n.y} AS k, count(*) AS c ORDER BY {b: n.y, a: n.x}",
                           "MATCH (n) RETURN n {.type} AS k, count(*) AS c ORDER BY n {.type}",
                           "MATCH (n) RETURN n {.*} AS k, count(*) AS c ORDER BY n {.*}"}) {
    auto *same = dynamic_cast<Identifier *>(order_by(text));
    ASSERT_TRUE(same) << text;
    EXPECT_EQ(same->name_, "k") << text;
  }
  for (auto const *text : {"MATCH (n) RETURN {t: n.type} AS k, count(*) AS c ORDER BY {u: n.type}",
                           "MATCH (n) RETURN {t: n.type} AS k, count(*) AS c ORDER BY {t: n.other}",
                           "MATCH (n) RETURN {a: n.x} AS k, count(*) AS c ORDER BY {a: n.x, b: n.y}",
                           "MATCH (n) RETURN n {.type} AS k, count(*) AS c ORDER BY n {.other}",
                           "MATCH (m), (n) RETURN n {.type} AS k, count(*) AS c ORDER BY m {.type}"}) {
    EXPECT_FALSE(dynamic_cast<Identifier *>(order_by(text))) << text;
  }
}

// An enum value names no child, so the two names it holds are the whole of what distinguishes it.
TEST_P(CypherMainVisitorTest, ReturnOrderByAggregatedItemWithEnumValue) {
  auto &ast_generator = *GetParam();
  auto const order_by = [&](auto const *text) {
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(text));
    return dynamic_cast<Return *>(query->single_query_->clauses_[1])->body_.order_by[0].expression;
  };
  auto *same = dynamic_cast<Identifier *>(
      order_by("MATCH (n) RETURN n.s = Status::OPEN AS v, count(*) AS c ORDER BY n.s = Status::OPEN"));
  ASSERT_TRUE(same);
  EXPECT_EQ(same->name_, "v");

  for (auto const *text : {"MATCH (n) RETURN n.s = Status::OPEN AS v, count(*) AS c ORDER BY n.s = Status::SHUT",
                           "MATCH (n) RETURN n.s = Status::OPEN AS v, count(*) AS c ORDER BY n.s = Other::OPEN"}) {
    EXPECT_FALSE(dynamic_cast<Identifier *>(order_by(text))) << text;
  }
}

// A kind whose only state is its children matches whenever its children do. The matcher has to name each such kind,
// because a kind it does not name cannot match at all.
TEST_P(CypherMainVisitorTest, ReturnOrderByAggregatedItemWhoseStateIsItsChildren) {
  auto &ast_generator = *GetParam();
  for (auto const *text :
       {"MATCH (n) RETURN n.x + n.y AS v, count(*) AS c ORDER BY n.x + n.y",
        "MATCH (n) RETURN -n.x AS v, count(*) AS c ORDER BY -n.x",
        "MATCH (n) RETURN [n.x, n.y] AS v, count(*) AS c ORDER BY [n.x, n.y]",
        "MATCH (n) RETURN coalesce(n.x, n.y) AS v, count(*) AS c ORDER BY coalesce(n.x, n.y)",
        "MATCH (n) RETURN n.l[n.a..n.b] AS v, count(*) AS c ORDER BY n.l[n.a..n.b]",
        "MATCH (n) RETURN CASE WHEN n.x THEN n.y ELSE n.z END AS v, count(*) AS c ORDER BY CASE WHEN n.x THEN n.y "
        "ELSE n.z END",
        "MATCH (n) RETURN n.x AND n.y AS v, count(*) AS c ORDER BY n.x AND n.y",
        "MATCH (n) RETURN n.x OR n.y AS v, count(*) AS c ORDER BY n.x OR n.y",
        "MATCH (n) RETURN n.x < n.y AS v, count(*) AS c ORDER BY n.x < n.y",
        "MATCH (n) RETURN n.x = n.y AS v, count(*) AS c ORDER BY n.x = n.y",
        "MATCH (n) RETURN n.x IN n.l AS v, count(*) AS c ORDER BY n.x IN n.l",
        "MATCH (n) RETURN n.l[n.i] AS v, count(*) AS c ORDER BY n.l[n.i]",
        "MATCH (n) RETURN n.x IS NULL AS v, count(*) AS c ORDER BY n.x IS NULL",
        "MATCH (n) RETURN NOT n.x AS v, count(*) AS c ORDER BY NOT n.x",
        "MATCH (n) RETURN n.name =~ n.pat AS v, count(*) AS c ORDER BY n.name =~ n.pat"}) {
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(text));
    ASSERT_TRUE(query) << text;
    auto *return_clause = dynamic_cast<Return *>(query->single_query_->clauses_[1]);
    auto *same = dynamic_cast<Identifier *>(return_clause->body_.order_by[0].expression);
    ASSERT_TRUE(same) << text;
    EXPECT_EQ(same->name_, "v") << text;
  }
}

TEST_P(CypherMainVisitorTest, ReturnOrderByImpureAggregatedItem) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(
      ast_generator.ParseQuery("MATCH (n) RETURN count(n) AS c, rand() AS r ORDER BY rand()"));
  ASSERT_TRUE(query);
  auto *return_clause = dynamic_cast<Return *>(query->single_query_->clauses_[1]);
  EXPECT_TRUE(dynamic_cast<Function *>(return_clause->body_.order_by[0].expression));
}

TEST_P(CypherMainVisitorTest, ReturnOrderByShadowedAggregatedItem) {
  auto &ast_generator = *GetParam();
  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH (n) RETURN n.x AS n, count(*) AS c ORDER BY n.x"));
  ASSERT_TRUE(query);
  auto *return_clause = dynamic_cast<Return *>(query->single_query_->clauses_[1]);
  EXPECT_TRUE(dynamic_cast<PropertyLookup *>(return_clause->body_.order_by[0].expression));
}

TEST_P(CypherMainVisitorTest, ReturnNamedIdentifier) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN var AS var5"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ASSERT_FALSE(return_clause->body_.all_identifiers);
  auto *named_expr = return_clause->body_.named_expressions[0];
  ASSERT_EQ(named_expr->name_, "var5");
  auto *identifier = dynamic_cast<Identifier *>(named_expr->expression_);
  ASSERT_EQ(identifier->name_, "var");
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, ReturnAsterisk) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN *"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ASSERT_TRUE(return_clause->body_.all_identifiers);
  ASSERT_EQ(return_clause->body_.named_expressions.size(), 0U);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, IntegerLiteral) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 42"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ast_generator.CheckLiteral(return_clause->body_.named_expressions[0]->expression_, 42, 1);
  CheckRWType(query, kRead);
}

// Every form of index that names a set of properties refuses a repeat, and none of them refuses
// two distinct ones.
TEST_P(CypherMainVisitorTest, IndexPropertiesCannotRepeat) {
  auto &ast_generator = *GetParam();

  ASSERT_THROW(ast_generator.ParseQuery("CREATE INDEX ON :Label(prop, prop)"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("CREATE TEXT INDEX name ON :Label(prop, prop)"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("CREATE TEXT EDGE INDEX name ON :Type(prop, prop)"), SemanticException);

  ASSERT_NO_THROW(ast_generator.ParseQuery("CREATE INDEX ON :Label(prop, other)"));
  ASSERT_NO_THROW(ast_generator.ParseQuery("CREATE TEXT INDEX name ON :Label(prop, other)"));
  ASSERT_NO_THROW(ast_generator.ParseQuery("CREATE TEXT EDGE INDEX name ON :Type(prop, other)"));
}

// A path into a property is named twice only when every step matches, so two paths through one
// outer property are distinct and allowed. A path that is a prefix of another is not: the shorter
// one already indexes everything under it.
TEST_P(CypherMainVisitorTest, NestedIndexPropertiesCannotRepeatOrNest) {
  auto &ast_generator = *GetParam();

  ASSERT_NO_THROW(ast_generator.ParseQuery("CREATE INDEX ON :Label(prop.inner, prop.other)"));
  ASSERT_NO_THROW(ast_generator.ParseQuery("CREATE INDEX ON :Label(one.inner, two.inner)"));
  ASSERT_NO_THROW(ast_generator.ParseQuery("CREATE INDEX ON :Label(prop, other.inner)"));
  ASSERT_NO_THROW(ast_generator.ParseQuery("CREATE INDEX ON :Label(prop.a.b, prop.a.c)"));

  ASSERT_THROW(ast_generator.ParseQuery("CREATE INDEX ON :Label(prop.inner, prop.inner)"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("CREATE INDEX ON :Label(prop, prop.inner)"), SemanticException);
}

TEST_P(CypherMainVisitorTest, IntegerLiteralTooLarge) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("RETURN 10000000000000000000000000"), SemanticException);
}

TEST_P(CypherMainVisitorTest, BooleanLiteralTrue) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN TrUe"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ast_generator.CheckLiteral(return_clause->body_.named_expressions[0]->expression_, true, 1);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, BooleanLiteralFalse) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN faLSE"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ast_generator.CheckLiteral(return_clause->body_.named_expressions[0]->expression_, false, 1);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, NullLiteral) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN nULl"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ast_generator.CheckLiteral(return_clause->body_.named_expressions[0]->expression_, TypedValue(), 1);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, ParenthesizedExpression) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN (2)"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ast_generator.CheckLiteral(return_clause->body_.named_expressions[0]->expression_, 2);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, OrOperator) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN true Or false oR n"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *or_operator2 = dynamic_cast<OrOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(or_operator2);
  auto *or_operator1 = dynamic_cast<OrOperator *>(or_operator2->expression1_);
  ASSERT_TRUE(or_operator1);
  ast_generator.CheckLiteral(or_operator1->expression1_, true);
  ast_generator.CheckLiteral(or_operator1->expression2_, false);
  auto *operand3 = dynamic_cast<Identifier *>(or_operator2->expression2_);
  ASSERT_TRUE(operand3);
  ASSERT_EQ(operand3->name_, "n");
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, XorOperator) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN true xOr false"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *xor_operator = dynamic_cast<XorOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ast_generator.CheckLiteral(xor_operator->expression1_, true);
  ast_generator.CheckLiteral(xor_operator->expression2_, false);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, AndOperator) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN true and false"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *and_operator = dynamic_cast<AndOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ast_generator.CheckLiteral(and_operator->expression1_, true);
  ast_generator.CheckLiteral(and_operator->expression2_, false);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, AdditionSubtractionOperators) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 1 - 2 + 3"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *addition_operator = dynamic_cast<AdditionOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(addition_operator);
  auto *subtraction_operator = dynamic_cast<SubtractionOperator *>(addition_operator->expression1_);
  ASSERT_TRUE(subtraction_operator);
  ast_generator.CheckLiteral(subtraction_operator->expression1_, 1);
  ast_generator.CheckLiteral(subtraction_operator->expression2_, 2);
  ast_generator.CheckLiteral(addition_operator->expression2_, 3);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, MulitplicationOperator) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 2 * 3"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *mult_operator = dynamic_cast<MultiplicationOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ast_generator.CheckLiteral(mult_operator->expression1_, 2);
  ast_generator.CheckLiteral(mult_operator->expression2_, 3);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, DivisionOperator) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 2 / 3"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *div_operator = dynamic_cast<DivisionOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ast_generator.CheckLiteral(div_operator->expression1_, 2);
  ast_generator.CheckLiteral(div_operator->expression2_, 3);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, ModOperator) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 2 % 3"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *mod_operator = dynamic_cast<ModOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ast_generator.CheckLiteral(mod_operator->expression1_, 2);
  ast_generator.CheckLiteral(mod_operator->expression2_, 3);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, ExponentiationOperator) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 2 ^ 3"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *exp_operator = dynamic_cast<ExponentiationOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ast_generator.CheckLiteral(exp_operator->expression1_, 2);
  ast_generator.CheckLiteral(exp_operator->expression2_, 3);
  CheckRWType(query, kRead);
}

#define CHECK_COMPARISON(TYPE, VALUE1, VALUE2)                             \
  do {                                                                     \
    auto *and_operator = dynamic_cast<AndOperator *>(_operator);           \
    ASSERT_TRUE(and_operator);                                             \
    _operator = and_operator->expression1_;                                \
    auto *cmp_operator = dynamic_cast<TYPE *>(and_operator->expression2_); \
    ASSERT_TRUE(cmp_operator);                                             \
    ast_generator.CheckLiteral(cmp_operator->expression1_, VALUE1);        \
    ast_generator.CheckLiteral(cmp_operator->expression2_, VALUE2);        \
  } while (0)

TEST_P(CypherMainVisitorTest, ComparisonOperators) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 2 = 3 != 4 <> 5 < 6 > 7 <= 8 >= 9"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  Expression *_operator = return_clause->body_.named_expressions[0]->expression_;
  CHECK_COMPARISON(GreaterEqualOperator, 8, 9);
  CHECK_COMPARISON(LessEqualOperator, 7, 8);
  CHECK_COMPARISON(GreaterOperator, 6, 7);
  CHECK_COMPARISON(LessOperator, 5, 6);
  CHECK_COMPARISON(NotEqualOperator, 4, 5);
  CHECK_COMPARISON(NotEqualOperator, 3, 4);
  auto *cmp_operator = dynamic_cast<EqualOperator *>(_operator);
  ASSERT_TRUE(cmp_operator);
  ast_generator.CheckLiteral(cmp_operator->expression1_, 2);
  ast_generator.CheckLiteral(cmp_operator->expression2_, 3);
  CheckRWType(query, kRead);
}

#undef CHECK_COMPARISON

TEST_P(CypherMainVisitorTest, ListIndexing) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN [1,2,3] [ 2 ]"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *list_index_op = dynamic_cast<SubscriptOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(list_index_op);
  auto *list = dynamic_cast<ListLiteral *>(list_index_op->expression1_);
  EXPECT_TRUE(list);
  ast_generator.CheckLiteral(list_index_op->expression2_, 2);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, ListSlicingOperatorNoBounds) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("RETURN [1,2,3] [ .. ]"), SemanticException);
}

TEST_P(CypherMainVisitorTest, ListSlicingOperator) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN [1,2,3] [ .. 2 ]"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *list_slicing_op = dynamic_cast<ListSlicingOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(list_slicing_op);
  auto *list = dynamic_cast<ListLiteral *>(list_slicing_op->list_);
  EXPECT_TRUE(list);
  EXPECT_FALSE(list_slicing_op->lower_bound_);
  ast_generator.CheckLiteral(list_slicing_op->upper_bound_, 2);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, MemberOfListElement) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN [{x: 42}][0].x"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *property_lookup_op = dynamic_cast<PropertyLookup *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(property_lookup_op);
  EXPECT_EQ(property_lookup_op->property_, ast_generator.Prop("x"));
  auto *list_index_op = dynamic_cast<SubscriptOperator *>(property_lookup_op->expression_);
  ASSERT_TRUE(list_index_op);
  auto *list = dynamic_cast<ListLiteral *>(list_index_op->expression1_);
  ASSERT_TRUE(list);
  ast_generator.CheckLiteral(list_index_op->expression2_, 0);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, InListOperator) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 5 IN [1,2]"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *in_list_operator = dynamic_cast<InListOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(in_list_operator);
  ast_generator.CheckLiteral(in_list_operator->expression1_, 5);
  auto *list = dynamic_cast<ListLiteral *>(in_list_operator->expression2_);
  ASSERT_TRUE(list);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, InWithListIndexing) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 1 IN [[1,2]][0]"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *in_list_operator = dynamic_cast<InListOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(in_list_operator);
  ast_generator.CheckLiteral(in_list_operator->expression1_, 1);
  auto *list_indexing = dynamic_cast<SubscriptOperator *>(in_list_operator->expression2_);
  ASSERT_TRUE(list_indexing);
  auto *list = dynamic_cast<ListLiteral *>(list_indexing->expression1_);
  EXPECT_TRUE(list);
  ast_generator.CheckLiteral(list_indexing->expression2_, 0);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, CaseGenericForm) {
  auto &ast_generator = *GetParam();
  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN CASE WHEN n < 10 THEN 1 WHEN n > 10 THEN 2 END"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *if_operator = dynamic_cast<IfOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(if_operator);
  auto *condition = dynamic_cast<LessOperator *>(if_operator->condition_);
  ASSERT_TRUE(condition);
  ast_generator.CheckLiteral(if_operator->then_expression_, 1);

  auto *if_operator2 = dynamic_cast<IfOperator *>(if_operator->else_expression_);
  ASSERT_TRUE(if_operator2);
  auto *condition2 = dynamic_cast<GreaterOperator *>(if_operator2->condition_);
  ASSERT_TRUE(condition2);
  ast_generator.CheckLiteral(if_operator2->then_expression_, 2);
  ast_generator.CheckLiteral(if_operator2->else_expression_, TypedValue());
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, CaseGenericFormElse) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN CASE WHEN n < 10 THEN 1 ELSE 2 END"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *if_operator = dynamic_cast<IfOperator *>(return_clause->body_.named_expressions[0]->expression_);
  auto *condition = dynamic_cast<LessOperator *>(if_operator->condition_);
  ASSERT_TRUE(condition);
  ast_generator.CheckLiteral(if_operator->then_expression_, 1);
  ast_generator.CheckLiteral(if_operator->else_expression_, 2);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, CaseSimpleForm) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN CASE 5 WHEN 10 THEN 1 END"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *if_operator = dynamic_cast<IfOperator *>(return_clause->body_.named_expressions[0]->expression_);
  auto *condition = dynamic_cast<EqualOperator *>(if_operator->condition_);
  ASSERT_TRUE(condition);
  ast_generator.CheckLiteral(condition->expression1_, 5);
  ast_generator.CheckLiteral(condition->expression2_, 10);
  ast_generator.CheckLiteral(if_operator->then_expression_, 1);
  ast_generator.CheckLiteral(if_operator->else_expression_, TypedValue());
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, IsNull) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 2 iS NulL"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *is_type_operator = dynamic_cast<IsNullOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ast_generator.CheckLiteral(is_type_operator->expression_, 2);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, IsNotNull) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 2 iS nOT NulL"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *not_operator = dynamic_cast<NotOperator *>(return_clause->body_.named_expressions[0]->expression_);
  auto *is_type_operator = dynamic_cast<IsNullOperator *>(not_operator->expression_);
  ast_generator.CheckLiteral(is_type_operator->expression_, 2);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, IsNullBindsLooserThanArithmetic) {
  // `IS NULL` applies to the whole arithmetic expression, not just its
  // right-most operand. `(null + 1) * 1 IS NULL` parses as
  // `((null + 1) * 1) IS NULL`, i.e. IsNullOperator wrapping the
  // MultiplicationOperator, not MultiplicationOperator wrapping IsNullOperator.
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN (null + 1) * 1 IS NULL"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *is_null = dynamic_cast<IsNullOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(is_null);
  auto *mult = dynamic_cast<MultiplicationOperator *>(is_null->expression_);
  ASSERT_TRUE(mult);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, IsNullBindsLooserThanAddition) {
  // `1 + 2 IS NULL` must parse as `(1 + 2) IS NULL`.
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 1 + 2 IS NULL"));
  ASSERT_TRUE(query);
  auto *return_clause = dynamic_cast<Return *>(query->single_query_->clauses_[0]);
  auto *is_null = dynamic_cast<IsNullOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(is_null);
  auto *add = dynamic_cast<AdditionOperator *>(is_null->expression_);
  ASSERT_TRUE(add);
  ast_generator.CheckLiteral(add->expression1_, 1);
  ast_generator.CheckLiteral(add->expression2_, 2);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, ComparisonBindsLooserThanIsNull) {
  // Comparison is looser than IS NULL: `1 = 2 IS NULL` parses as
  // `1 = (2 IS NULL)`, so EqualOperator wraps IsNullOperator on its right side.
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 1 = 2 IS NULL"));
  ASSERT_TRUE(query);
  auto *return_clause = dynamic_cast<Return *>(query->single_query_->clauses_[0]);
  auto *eq = dynamic_cast<EqualOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(eq);
  ast_generator.CheckLiteral(eq->expression1_, 1);
  auto *is_null = dynamic_cast<IsNullOperator *>(eq->expression2_);
  ASSERT_TRUE(is_null);
  ast_generator.CheckLiteral(is_null->expression_, 2);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, StringPredicateOperandsBindArithmetic) {
  // Both sides of STARTS WITH bind the full arithmetic expression:
  // `'a' + 'b' STARTS WITH 'a' + 'c'` -> startsWith(('a'+'b'), ('a'+'c')).
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 'a' + 'b' STARTS WITH 'a' + 'c'"));
  ASSERT_TRUE(query);
  auto *return_clause = dynamic_cast<Return *>(query->single_query_->clauses_[0]);
  auto *function = dynamic_cast<Function *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(function);
  ASSERT_EQ(function->arguments_.size(), 2U);
  ASSERT_TRUE(dynamic_cast<AdditionOperator *>(function->arguments_[0]));
  ASSERT_TRUE(dynamic_cast<AdditionOperator *>(function->arguments_[1]));
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, InRightOperandBindsArithmetic) {
  // The right operand of IN binds the full arithmetic expression:
  // `1 IN [2] + [1]` -> 1 IN ([2] + [1]).
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 1 IN [2] + [1]"));
  ASSERT_TRUE(query);
  auto *return_clause = dynamic_cast<Return *>(query->single_query_->clauses_[0]);
  auto *in_list = dynamic_cast<InListOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(in_list);
  ast_generator.CheckLiteral(in_list->expression1_, 1);
  ASSERT_TRUE(dynamic_cast<AdditionOperator *>(in_list->expression2_));
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, NotOperator) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN not true"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *not_operator = dynamic_cast<NotOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ast_generator.CheckLiteral(not_operator->expression_, true);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, UnaryMinusPlusOperators) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN -+5"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *unary_minus_operator =
      dynamic_cast<UnaryMinusOperator *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(unary_minus_operator);
  auto *unary_plus_operator = dynamic_cast<UnaryPlusOperator *>(unary_minus_operator->expression_);
  ASSERT_TRUE(unary_plus_operator);
  ast_generator.CheckLiteral(unary_plus_operator->expression_, 5);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, Aggregation) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(
      ast_generator.ParseQuery("RETURN COUNT(a), MIN(b), MAX(c), SUM(d), AVG(e), COLLECT(f), COUNT(*)"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ASSERT_EQ(return_clause->body_.named_expressions.size(), 7U);
  Aggregation::Op ops[] = {Aggregation::Op::COUNT,
                           Aggregation::Op::MIN,
                           Aggregation::Op::MAX,
                           Aggregation::Op::SUM,
                           Aggregation::Op::AVG,
                           Aggregation::Op::COLLECT_LIST};
  std::string ids[] = {"a", "b", "c", "d", "e", "f"};
  for (int i = 0; i < 6; ++i) {
    auto *aggregation = dynamic_cast<Aggregation *>(return_clause->body_.named_expressions[i]->expression_);
    ASSERT_TRUE(aggregation);
    ASSERT_EQ(aggregation->op_, ops[i]);
    auto *identifier = dynamic_cast<Identifier *>(aggregation->expression1_);
    ASSERT_TRUE(identifier);
    ASSERT_EQ(identifier->name_, ids[i]);
  }
  auto *aggregation = dynamic_cast<Aggregation *>(return_clause->body_.named_expressions[6]->expression_);
  ASSERT_TRUE(aggregation);
  ASSERT_EQ(aggregation->op_, Aggregation::Op::COUNT);
  ASSERT_FALSE(aggregation->expression1_);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, UndefinedFunction) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("RETURN "
                                        "IHopeWeWillNeverHaveAwesomeMemgraphProcedureWithS"
                                        "uchALongAndAwesomeNameSinceThisTestWouldFail(1)"),
               SemanticException);
}

TEST_P(CypherMainVisitorTest, MissingFunction) {
  AddFunc(*mock_module, "get", {});
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("RETURN missing_function.get()"), SemanticException);
}

TEST_P(CypherMainVisitorTest, Function) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN abs(n, 2)"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ASSERT_EQ(return_clause->body_.named_expressions.size(), 1);
  auto *function = dynamic_cast<Function *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(function);
  ASSERT_TRUE(function->function_);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, MagicFunction) {
  AddFunc(*mock_module, "get", {});
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN mock_module.get()"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ASSERT_EQ(return_clause->body_.named_expressions.size(), 1);
  auto *function = dynamic_cast<Function *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(function);
  ASSERT_TRUE(function->IsUserDefined());
  ASSERT_FALSE(function->function_);
  ASSERT_GE(function->user_function_id_, 0);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, MagicFunctionCacheable) {
  AddFunc(*mock_module, "get", {});
  ParsingContext context;
  AstStorage storage;
  Parameters parameters;
  CypherMainVisitor visitor(context, &storage, &parameters);
  ::frontend::opencypher::Parser parser("RETURN mock_module.get()");
  visitor.visit(parser.tree());
  EXPECT_TRUE(visitor.GetQueryInfo().is_cacheable);
  ASSERT_EQ(storage.user_functions_.size(), 1U);
  EXPECT_EQ(storage.user_functions_[0], "mock_module.get");
}

TEST_P(CypherMainVisitorTest, CallProcedureCacheable) {
  AddProc(*mock_module, "proc", {}, {"res"}, GraphAccess::Read);
  ParsingContext context;
  AstStorage storage;
  Parameters parameters;
  CypherMainVisitor visitor(context, &storage, &parameters);
  ::frontend::opencypher::Parser parser("CALL mock_module.proc() YIELD res RETURN res");
  visitor.visit(parser.tree());
  EXPECT_TRUE(visitor.GetQueryInfo().is_cacheable);
  ASSERT_EQ(storage.call_procedures_.size(), 1U);
  EXPECT_EQ(storage.call_procedures_[0], "mock_module.proc");
  EXPECT_TRUE(storage.DependsOnModules());
}

// Two occurrences of one module function are one dependency and one resolved callable, so both
// call sites share a slot in the table resolved for an execution.
TEST_P(CypherMainVisitorTest, RepeatedMagicFunctionSharesOneSlot) {
  AddFunc(*mock_module, "get", {});
  ParsingContext context;
  AstStorage storage;
  Parameters parameters;
  CypherMainVisitor visitor(context, &storage, &parameters);
  ::frontend::opencypher::Parser parser("RETURN mock_module.get() AS a, mock_module.get() AS b");
  visitor.visit(parser.tree());

  ASSERT_EQ(storage.user_functions_.size(), 1U);
  EXPECT_EQ(storage.user_functions_[0], "mock_module.get");

  auto *query = dynamic_cast<CypherQuery *>(visitor.query());
  ASSERT_TRUE(query);
  auto *return_clause = dynamic_cast<Return *>(query->single_query_->clauses_[0]);
  ASSERT_EQ(return_clause->body_.named_expressions.size(), 2);
  auto *first = dynamic_cast<Function *>(return_clause->body_.named_expressions[0]->expression_);
  auto *second = dynamic_cast<Function *>(return_clause->body_.named_expressions[1]->expression_);
  ASSERT_TRUE(first);
  ASSERT_TRUE(second);
  EXPECT_EQ(first->user_function_id_, second->user_function_id_);
}

// Distinct module functions get distinct slots, so one resolution cannot stand in for the other.
TEST_P(CypherMainVisitorTest, DistinctMagicFunctionsGetDistinctSlots) {
  AddFunc(*mock_module, "get", {});
  AddFunc(*mock_module, "put", {});
  ParsingContext context;
  AstStorage storage;
  Parameters parameters;
  CypherMainVisitor visitor(context, &storage, &parameters);
  ::frontend::opencypher::Parser parser("RETURN mock_module.get() AS a, mock_module.put() AS b");
  visitor.visit(parser.tree());

  EXPECT_EQ(storage.user_functions_.size(), 2U);
}

// The same procedure called twice is recorded once; the list names dependencies, not call sites.
TEST_P(CypherMainVisitorTest, RepeatedCallProcedureRecordedOnce) {
  AddProc(*mock_module, "proc", {}, {"res"}, GraphAccess::Read);
  ParsingContext context;
  AstStorage storage;
  Parameters parameters;
  CypherMainVisitor visitor(context, &storage, &parameters);
  ::frontend::opencypher::Parser parser(
      "CALL mock_module.proc() YIELD res AS a CALL mock_module.proc() YIELD res AS b RETURN a, b");
  visitor.visit(parser.tree());

  ASSERT_EQ(storage.call_procedures_.size(), 1U);
  EXPECT_EQ(storage.call_procedures_[0], "mock_module.proc");
}

TEST_P(CypherMainVisitorTest, ModuleFreeQueryDependsOnNoModules) {
  ParsingContext context;
  AstStorage storage;
  Parameters parameters;
  CypherMainVisitor visitor(context, &storage, &parameters);
  ::frontend::opencypher::Parser parser("MATCH (n) RETURN n");
  visitor.visit(parser.tree());
  EXPECT_TRUE(storage.user_functions_.empty());
  EXPECT_TRUE(storage.call_procedures_.empty());
  EXPECT_FALSE(storage.DependsOnModules());
}

TEST_P(CypherMainVisitorTest, MagicFunctionDependsOnModules) {
  AddFunc(*mock_module, "get", {});
  ParsingContext context;
  AstStorage storage;
  Parameters parameters;
  CypherMainVisitor visitor(context, &storage, &parameters);
  ::frontend::opencypher::Parser parser("RETURN mock_module.get()");
  visitor.visit(parser.tree());
  EXPECT_TRUE(storage.call_procedures_.empty());
  EXPECT_TRUE(storage.DependsOnModules());
}

TEST_P(CypherMainVisitorTest, StringLiteralDoubleQuotes) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN \"mi'rko\""));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ast_generator.CheckLiteral(return_clause->body_.named_expressions[0]->expression_, "mi'rko", 1);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, StringLiteralSingleQuotes) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 'mi\"rko'"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ast_generator.CheckLiteral(return_clause->body_.named_expressions[0]->expression_, "mi\"rko", 1);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, StringLiteralEscapedChars) {
  auto &ast_generator = *GetParam();
  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN '\\\\\\'\\\"\\b\\B\\f\\F\\n\\N\\r\\R\\t\\T'"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ast_generator.CheckLiteral(return_clause->body_.named_expressions[0]->expression_, "\\'\"\b\b\f\f\n\n\r\r\t\t", 1);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, StringLiteralEscapedUtf16) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN '\\u221daaa\\u221daaa'"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ast_generator.CheckLiteral(return_clause->body_.named_expressions[0]->expression_,
                             "\xE2\x88\x9D"
                             "aaa"
                             "\xE2\x88\x9D"
                             "aaa",
                             1);  // u8"\u221daaa\u221daaa"
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, StringLiteralEscapedUtf16Error) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("RETURN '\\U221daaa'"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, StringLiteralEscapedUtf32) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN '\\U0001F600aaaa\\U0001F600aaaaaaaa'"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ast_generator.CheckLiteral(return_clause->body_.named_expressions[0]->expression_,
                             "\xF0\x9F\x98\x80"
                             "aaaa"
                             "\xF0\x9F\x98\x80"
                             "aaaaaaaa",
                             1);  // u8"\U0001F600aaaa\U0001F600aaaaaaaa"
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, NumericLiteralForms) {
  // Literals are lexed twice, once by the grammar and once by the query
  // stripper, and this suite runs every case through both. Each form below is
  // therefore an assertion that the two agree as well as that the value is
  // right.
  auto &ast_generator = *GetParam();

  auto literal_of = [&ast_generator](const std::string &query_string) {
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query_string));
    EXPECT_TRUE(query) << query_string;
    auto *return_clause = dynamic_cast<Return *>(query->single_query_->clauses_[0]);
    return return_clause->body_.named_expressions[0]->expression_;
  };

  // Integers, in each base the grammar accepts.
  ast_generator.CheckLiteral(literal_of("RETURN 0"), 0, 1);
  ast_generator.CheckLiteral(literal_of("RETURN 42"), 42, 1);
  ast_generator.CheckLiteral(literal_of("RETURN 9223372036854775807"), 9223372036854775807L, 1);
  ast_generator.CheckLiteral(literal_of("RETURN 010"), 8, 1);
  ast_generator.CheckLiteral(literal_of("RETURN 0177"), 127, 1);
  ast_generator.CheckLiteral(literal_of("RETURN 0x1f"), 31, 1);
  ast_generator.CheckLiteral(literal_of("RETURN 0xFF"), 255, 1);

  // Reals need a fractional part or an exponent, and every arrangement of
  // those has to keep working.
  ast_generator.CheckLiteral(literal_of("RETURN 3.5"), 3.5, 1);
  ast_generator.CheckLiteral(literal_of("RETURN 0.5"), 0.5, 1);
  ast_generator.CheckLiteral(literal_of("RETURN .5"), 0.5, 1);
  ast_generator.CheckLiteral(literal_of("RETURN 1e5"), 1e5, 1);
  ast_generator.CheckLiteral(literal_of("RETURN 1E5"), 1e5, 1);
  ast_generator.CheckLiteral(literal_of("RETURN 1e-5"), 1e-5, 1);
  ast_generator.CheckLiteral(literal_of("RETURN 1E-5"), 1e-5, 1);
  ast_generator.CheckLiteral(literal_of("RETURN 1.5e3"), 1.5e3, 1);
  ast_generator.CheckLiteral(literal_of("RETURN 1.5e-3"), 1.5e-3, 1);
  ast_generator.CheckLiteral(literal_of("RETURN 0.1e-2"), 0.1e-2, 1);
  ast_generator.CheckLiteral(literal_of("RETURN .1e-2"), 0.1e-2, 1);
}

TEST_P(CypherMainVisitorTest, LeadingZeroWithNonOctalDigitIsRejected) {
  // A leading zero introduces an octal literal, and 8 and 9 are not octal
  // digits, so these name no number the grammar accepts.
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("RETURN 09"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("RETURN 018"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("RETURN 0098"), SyntaxException);

  // A value too large for an integer is rejected as one rather than kept as an
  // approximation, with or without the leading zero.
  EXPECT_THROW(ast_generator.ParseQuery("RETURN 9223372036854775808"), SemanticException);

  // Octal itself is unchanged.
  auto *octal = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 010"));
  ASSERT_TRUE(octal);
  auto *ret = dynamic_cast<Return *>(octal->single_query_->clauses_[0]);
  ast_generator.CheckLiteral(ret->body_.named_expressions[0]->expression_, 8, 1);
}

TEST_P(CypherMainVisitorTest, NumbersAdjacentToDots) {
  // A dot after digits belongs to the range operator or to member access, not
  // to a real literal, so the matcher must not swallow it.
  auto &ast_generator = *GetParam();

  auto *slice = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN [1, 2, 3][1..2]"));
  ASSERT_TRUE(slice);
  auto *range = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[*1..2]-() RETURN 1"));
  ASSERT_TRUE(range);
  auto *lower_only = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[*2..]-() RETURN 1"));
  ASSERT_TRUE(lower_only);
  auto *upper_only = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[*..3]-() RETURN 1"));
  ASSERT_TRUE(upper_only);
  auto *exact = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[*2]-() RETURN 1"));
  ASSERT_TRUE(exact);

  // A real as a bound, and a map value, both sit next to punctuation too.
  auto *decimal_bound = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN [1, 2, 3][0..1]"));
  ASSERT_TRUE(decimal_bound);
  auto *in_map = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN {a: 1.5, b: 2, c: .5}"));
  ASSERT_TRUE(in_map);
}

TEST_P(CypherMainVisitorTest, DoubleLiteral) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 3.5"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ast_generator.CheckLiteral(return_clause->body_.named_expressions[0]->expression_, 3.5, 1);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, DoubleLiteralExponent) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 5e-1"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ast_generator.CheckLiteral(return_clause->body_.named_expressions[0]->expression_, 0.5, 1);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, ListLiteral) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN [3, [], 'johhny']"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *list_literal = dynamic_cast<ListLiteral *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(list_literal);
  ASSERT_EQ(3, list_literal->elements_.size());
  ast_generator.CheckLiteral(list_literal->elements_[0], 3);
  auto *elem_1 = dynamic_cast<ListLiteral *>(list_literal->elements_[1]);
  ASSERT_TRUE(elem_1);
  EXPECT_EQ(0, elem_1->elements_.size());
  ast_generator.CheckLiteral(list_literal->elements_[2], "johhny");
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, MapLiteral) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN {a: 1, b: 'bla', c: [1, {a: 42}]}"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  auto *map_literal = dynamic_cast<MapLiteral *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(map_literal);
  ASSERT_EQ(3, map_literal->elements_.size());
  ast_generator.CheckLiteral(map_literal->elements_[ast_generator.Prop("a")], 1);
  ast_generator.CheckLiteral(map_literal->elements_[ast_generator.Prop("b")], "bla");
  auto *elem_2 = dynamic_cast<ListLiteral *>(map_literal->elements_[ast_generator.Prop("c")]);
  ASSERT_TRUE(elem_2);
  EXPECT_EQ(2, elem_2->elements_.size());
  auto *elem_2_1 = dynamic_cast<MapLiteral *>(elem_2->elements_[1]);
  ASSERT_TRUE(elem_2_1);
  EXPECT_EQ(1, elem_2_1->elements_.size());
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, MapProjectionLiteral) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(
      "WITH {name: \"Morgan\"} as actor, 85 as age RETURN actor {.name, .*, age, lastName: \"Freeman\"}"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[1]);
  auto *map_projection_literal =
      dynamic_cast<MapProjectionLiteral *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(map_projection_literal);
  ASSERT_EQ(4, map_projection_literal->elements_.size());

  ASSERT_EQ(std::string(map_projection_literal->elements_[ast_generator.Prop("name")]->GetTypeInfo().name),
            std::string("PropertyLookup"));
  ASSERT_EQ(std::string(map_projection_literal->elements_[ast_generator.Prop("*")]->GetTypeInfo().name),
            std::string("AllPropertiesLookup"));
  ASSERT_EQ(std::string(map_projection_literal->elements_[ast_generator.Prop("age")]->GetTypeInfo().name),
            std::string("Identifier"));
  ASSERT_EQ(std::string(map_projection_literal->elements_[ast_generator.Prop("lastName")]->GetTypeInfo().name),
            std::string(typeid(ast_generator).name()).ends_with("CachedAstGenerator")
                ? std::string("ParameterLookup")
                : std::string("PrimitiveLiteral"));
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, MapProjectionRepeatedKeySameTypeValue) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("WITH {} as x RETURN x {a: 0, a: 1}"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[1]);
  auto *map_projection_literal =
      dynamic_cast<MapProjectionLiteral *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(map_projection_literal);
  // When multiple map properties have the same name, only one gets in
  ASSERT_EQ(1, map_projection_literal->elements_.size());
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, MapProjectionRepeatedKeyDifferentTypeValue) {
  auto &ast_generator = *GetParam();
  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("WITH {a: 0} as x, 1 as a RETURN x {a: 2, .a, a}"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[1]);
  auto *map_projection_literal =
      dynamic_cast<MapProjectionLiteral *>(return_clause->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(map_projection_literal);
  // When multiple map properties have the same name, only one gets in
  ASSERT_EQ(1, map_projection_literal->elements_.size());
  // The last-given map property is the one that gets in
  ASSERT_EQ(std::string(map_projection_literal->elements_[ast_generator.Prop("a")]->GetTypeInfo().name),
            std::string("Identifier"));
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, NodePattern) {
  auto &ast_generator = *GetParam();
  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH (:label1:label2:label3 {a : 5, b : 10}) RETURN 1"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 2U);
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  ASSERT_TRUE(match);
  EXPECT_FALSE(match->optional_);
  EXPECT_FALSE(match->where_);
  ASSERT_EQ(match->patterns_.size(), 1U);
  ASSERT_TRUE(match->patterns_[0]);
  ASSERT_EQ(match->patterns_[0]->atoms_.size(), 1U);
  auto node = dynamic_cast<NodeAtom *>(match->patterns_[0]->atoms_[0]);
  ASSERT_TRUE(node);
  ASSERT_TRUE(node->identifier_);
  EXPECT_EQ(node->identifier_->name_, CypherMainVisitor::kAnonPrefix + std::to_string(1));
  EXPECT_FALSE(node->identifier_->user_declared_);
  ASSERT_TRUE(node->LabelConjunction());
  EXPECT_THAT(*node->LabelConjunction(),
              UnorderedElementsAre(
                  ast_generator.Label("label1"), ast_generator.Label("label2"), ast_generator.Label("label3")));
  std::unordered_map<PropertyIx, int64_t> properties;
  for (auto x : std::get<0>(node->properties_)) {
    TypedValue value = ast_generator.LiteralValue(x.second);
    ASSERT_TRUE(value.type() == TypedValue::Type::Int);
    properties[x.first] = value.ValueInt();
  }
  EXPECT_THAT(properties, UnorderedElementsAre(Pair(ast_generator.Prop("a"), 5), Pair(ast_generator.Prop("b"), 10)));
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, PropertyMapSameKeyAppearsTwice) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("MATCH ({a : 1, a : 2})"), SemanticException);
}

TEST_P(CypherMainVisitorTest, NodePatternIdentifier) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH (var) RETURN 1"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  ASSERT_TRUE(match);
  EXPECT_FALSE(match->optional_);
  EXPECT_FALSE(match->where_);
  auto node = dynamic_cast<NodeAtom *>(match->patterns_[0]->atoms_[0]);
  ASSERT_TRUE(node);
  ASSERT_TRUE(node->identifier_);
  EXPECT_EQ(node->identifier_->name_, "var");
  EXPECT_TRUE(node->identifier_->user_declared_);
  EXPECT_FALSE(node->label_term_);
  EXPECT_THAT(std::get<0>(node->properties_), UnorderedElementsAre());
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, RelationshipPatternNoDetails) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()--() RETURN 1"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  ASSERT_TRUE(match);
  EXPECT_FALSE(match->optional_);
  EXPECT_FALSE(match->where_);
  ASSERT_EQ(match->patterns_.size(), 1U);
  ASSERT_TRUE(match->patterns_[0]);
  ASSERT_EQ(match->patterns_[0]->atoms_.size(), 3U);
  auto *node1 = dynamic_cast<NodeAtom *>(match->patterns_[0]->atoms_[0]);
  ASSERT_TRUE(node1);
  auto *edge = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
  ASSERT_TRUE(edge);
  auto *node2 = dynamic_cast<NodeAtom *>(match->patterns_[0]->atoms_[2]);
  ASSERT_TRUE(node2);
  ASSERT_TRUE(node1->identifier_);
  ASSERT_TRUE(edge->identifier_);
  ASSERT_TRUE(node2->identifier_);
  EXPECT_THAT(
      std::vector<std::string>({node1->identifier_->name_, edge->identifier_->name_, node2->identifier_->name_}),
      UnorderedElementsAre(CypherMainVisitor::kAnonPrefix + std::to_string(1),
                           CypherMainVisitor::kAnonPrefix + std::to_string(2),
                           CypherMainVisitor::kAnonPrefix + std::to_string(3)));
  EXPECT_FALSE(node1->identifier_->user_declared_);
  EXPECT_FALSE(edge->identifier_->user_declared_);
  EXPECT_FALSE(node2->identifier_->user_declared_);
  EXPECT_EQ(edge->direction_, EdgeAtom::Direction::BOTH);
  CheckRWType(query, kRead);
}

// PatternPart in braces.
TEST_P(CypherMainVisitorTest, PatternPartBraces) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ((()--())) RETURN 1"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  ASSERT_TRUE(match);
  EXPECT_FALSE(match->where_);
  ASSERT_EQ(match->patterns_.size(), 1U);
  ASSERT_TRUE(match->patterns_[0]);
  ASSERT_EQ(match->patterns_[0]->atoms_.size(), 3U);
  auto *node1 = dynamic_cast<NodeAtom *>(match->patterns_[0]->atoms_[0]);
  ASSERT_TRUE(node1);
  auto *edge = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
  ASSERT_TRUE(edge);
  auto *node2 = dynamic_cast<NodeAtom *>(match->patterns_[0]->atoms_[2]);
  ASSERT_TRUE(node2);
  ASSERT_TRUE(node1->identifier_);
  ASSERT_TRUE(edge->identifier_);
  ASSERT_TRUE(node2->identifier_);
  EXPECT_THAT(
      std::vector<std::string>({node1->identifier_->name_, edge->identifier_->name_, node2->identifier_->name_}),
      UnorderedElementsAre(CypherMainVisitor::kAnonPrefix + std::to_string(1),
                           CypherMainVisitor::kAnonPrefix + std::to_string(2),
                           CypherMainVisitor::kAnonPrefix + std::to_string(3)));
  EXPECT_FALSE(node1->identifier_->user_declared_);
  EXPECT_FALSE(edge->identifier_->user_declared_);
  EXPECT_FALSE(node2->identifier_->user_declared_);
  EXPECT_EQ(edge->direction_, EdgeAtom::Direction::BOTH);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, RelationshipPatternDetails) {
  auto &ast_generator = *GetParam();
  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()<-[:type1|type2 {a : 5, b : 10}]-() RETURN 1"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  ASSERT_TRUE(match);
  EXPECT_FALSE(match->optional_);
  EXPECT_FALSE(match->where_);
  auto *edge = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
  ASSERT_TRUE(edge);
  EXPECT_EQ(edge->direction_, EdgeAtom::Direction::IN);
  EXPECT_THAT(edge->edge_types_,
              UnorderedElementsAre(ast_generator.EdgeType("type1"), ast_generator.EdgeType("type2")));
  std::unordered_map<PropertyIx, int64_t> properties;
  for (auto x : std::get<0>(edge->properties_)) {
    TypedValue value = ast_generator.LiteralValue(x.second);
    ASSERT_TRUE(value.type() == TypedValue::Type::Int);
    properties[x.first] = value.ValueInt();
  }
  EXPECT_THAT(properties, UnorderedElementsAre(Pair(ast_generator.Prop("a"), 5), Pair(ast_generator.Prop("b"), 10)));
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, RelationshipPatternVariable) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[var]->() RETURN 1"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  ASSERT_TRUE(match);
  EXPECT_FALSE(match->optional_);
  EXPECT_FALSE(match->where_);
  auto *edge = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
  ASSERT_TRUE(edge);
  EXPECT_EQ(edge->direction_, EdgeAtom::Direction::OUT);
  ASSERT_TRUE(edge->identifier_);
  EXPECT_THAT(edge->identifier_->name_, "var");
  EXPECT_TRUE(edge->identifier_->user_declared_);
  CheckRWType(query, kRead);
}

// Assert that match has a single pattern with a single edge atom and store it
// in edge parameter.
void AssertMatchSingleEdgeAtom(Match *match, EdgeAtom *&edge) {
  ASSERT_TRUE(match);
  ASSERT_EQ(match->patterns_.size(), 1U);
  ASSERT_EQ(match->patterns_[0]->atoms_.size(), 3U);
  edge = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
  ASSERT_TRUE(edge);
}

TEST_P(CypherMainVisitorTest, RelationshipPatternUnbounded) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[r*]->() RETURN r"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  EdgeAtom *edge = nullptr;
  AssertMatchSingleEdgeAtom(match, edge);
  EXPECT_EQ(edge->direction_, EdgeAtom::Direction::OUT);
  EXPECT_EQ(edge->type_, EdgeAtom::Type::DEPTH_FIRST);
  EXPECT_EQ(edge->lower_bound_, nullptr);
  EXPECT_EQ(edge->upper_bound_, nullptr);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, RelationshipPatternLowerBounded) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[r*42..]->() RETURN r"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  EdgeAtom *edge = nullptr;
  AssertMatchSingleEdgeAtom(match, edge);
  EXPECT_EQ(edge->direction_, EdgeAtom::Direction::OUT);
  EXPECT_EQ(edge->type_, EdgeAtom::Type::DEPTH_FIRST);
  ast_generator.CheckLiteral(edge->lower_bound_, 42);
  EXPECT_EQ(edge->upper_bound_, nullptr);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, RelationshipPatternUpperBounded) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[r*..42]->() RETURN r"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  EdgeAtom *edge = nullptr;
  AssertMatchSingleEdgeAtom(match, edge);
  EXPECT_EQ(edge->direction_, EdgeAtom::Direction::OUT);
  EXPECT_EQ(edge->type_, EdgeAtom::Type::DEPTH_FIRST);
  EXPECT_EQ(edge->lower_bound_, nullptr);
  ast_generator.CheckLiteral(edge->upper_bound_, 42);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, RelationshipPatternLowerUpperBounded) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[r*24..42]->() RETURN r"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  EdgeAtom *edge = nullptr;
  AssertMatchSingleEdgeAtom(match, edge);
  EXPECT_EQ(edge->direction_, EdgeAtom::Direction::OUT);
  EXPECT_EQ(edge->type_, EdgeAtom::Type::DEPTH_FIRST);
  ast_generator.CheckLiteral(edge->lower_bound_, 24);
  ast_generator.CheckLiteral(edge->upper_bound_, 42);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, RelationshipPatternFixedRange) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[r*42]->() RETURN r"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  EdgeAtom *edge = nullptr;
  AssertMatchSingleEdgeAtom(match, edge);
  EXPECT_EQ(edge->direction_, EdgeAtom::Direction::OUT);
  EXPECT_EQ(edge->type_, EdgeAtom::Type::DEPTH_FIRST);
  ast_generator.CheckLiteral(edge->lower_bound_, 42);
  ast_generator.CheckLiteral(edge->upper_bound_, 42);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, RelationshipPatternFloatingUpperBound) {
  // [r*1...2] should be parsed as [r*1..0.2]
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[r*1...2]->() RETURN r"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  EdgeAtom *edge = nullptr;
  AssertMatchSingleEdgeAtom(match, edge);
  EXPECT_EQ(edge->direction_, EdgeAtom::Direction::OUT);
  EXPECT_EQ(edge->type_, EdgeAtom::Type::DEPTH_FIRST);
  ast_generator.CheckLiteral(edge->lower_bound_, 1);
  ast_generator.CheckLiteral(edge->upper_bound_, 0.2);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, RelationshipPatternUnboundedWithProperty) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[r* {prop: 42}]->() RETURN r"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  EdgeAtom *edge = nullptr;
  AssertMatchSingleEdgeAtom(match, edge);
  EXPECT_EQ(edge->direction_, EdgeAtom::Direction::OUT);
  EXPECT_EQ(edge->type_, EdgeAtom::Type::DEPTH_FIRST);
  EXPECT_EQ(edge->lower_bound_, nullptr);
  EXPECT_EQ(edge->upper_bound_, nullptr);
  ast_generator.CheckLiteral(std::get<0>(edge->properties_)[ast_generator.Prop("prop")], 42);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, RelationshipPatternDotsUnboundedWithEdgeTypeProperty) {
  auto &ast_generator = *GetParam();
  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[r:edge_type*..{prop: 42}]->() RETURN r"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  EdgeAtom *edge = nullptr;
  AssertMatchSingleEdgeAtom(match, edge);
  EXPECT_EQ(edge->direction_, EdgeAtom::Direction::OUT);
  EXPECT_EQ(edge->type_, EdgeAtom::Type::DEPTH_FIRST);
  EXPECT_EQ(edge->lower_bound_, nullptr);
  EXPECT_EQ(edge->upper_bound_, nullptr);
  ast_generator.CheckLiteral(std::get<0>(edge->properties_)[ast_generator.Prop("prop")], 42);
  ASSERT_EQ(edge->edge_types_.size(), 1U);
  auto edge_type = ast_generator.EdgeType("edge_type");
  EXPECT_EQ(*std::get_if<EdgeTypeIx>(&edge->edge_types_[0]), edge_type);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, RelationshipPatternUpperBoundedWithProperty) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[r*..2{prop: 42}]->() RETURN r"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  EdgeAtom *edge = nullptr;
  AssertMatchSingleEdgeAtom(match, edge);
  EXPECT_EQ(edge->direction_, EdgeAtom::Direction::OUT);
  EXPECT_EQ(edge->type_, EdgeAtom::Type::DEPTH_FIRST);
  EXPECT_EQ(edge->lower_bound_, nullptr);
  ast_generator.CheckLiteral(edge->upper_bound_, 2);
  ast_generator.CheckLiteral(std::get<0>(edge->properties_)[ast_generator.Prop("prop")], 42);
  CheckRWType(query, kRead);
}

// TODO maybe uncomment
// // PatternPart with variable.
// TEST_P(CypherMainVisitorTest, PatternPartVariable) {
//   ParserTables parser("CREATE var=()--()");
//   ASSERT_EQ(parser.identifiers_map_.size(), 1U);
//   ASSERT_EQ(parser.pattern_parts_.size(), 1U);
//   ASSERT_EQ(parser.relationships_.size(), 1U);
//   ASSERT_EQ(parser.nodes_.size(), 2U);
//   ASSERT_EQ(parser.pattern_parts_.begin()->second.nodes.size(), 2U);
//   ASSERT_EQ(parser.pattern_parts_.begin()->second.relationships.size(), 1U);
//   ASSERT_NE(parser.identifiers_map_.find("var"),
//   parser.identifiers_map_.end());
//   auto output_identifier = parser.identifiers_map_["var"];
//   ASSERT_NE(parser.pattern_parts_.find(output_identifier),
//             parser.pattern_parts_.end());
// }

TEST_P(CypherMainVisitorTest, ReturnUnanemdIdentifier) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN var"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ASSERT_TRUE(return_clause);
  ASSERT_EQ(return_clause->body_.named_expressions.size(), 1U);
  auto *named_expr = return_clause->body_.named_expressions[0];
  ASSERT_TRUE(named_expr);
  ASSERT_EQ(named_expr->name_, "var");
  auto *identifier = dynamic_cast<Identifier *>(named_expr->expression_);
  ASSERT_TRUE(identifier);
  ASSERT_EQ(identifier->name_, "var");
  ASSERT_TRUE(identifier->user_declared_);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, Create) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("CREATE (n)"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *create = dynamic_cast<Create *>(single_query->clauses_[0]);
  ASSERT_TRUE(create);
  ASSERT_EQ(create->patterns_.size(), 1U);
  ASSERT_TRUE(create->patterns_[0]);
  ASSERT_EQ(create->patterns_[0]->atoms_.size(), 1U);
  auto node = dynamic_cast<NodeAtom *>(create->patterns_[0]->atoms_[0]);
  ASSERT_TRUE(node);
  ASSERT_TRUE(node->identifier_);
  ASSERT_EQ(node->identifier_->name_, "n");
  CheckRWType(query, kWrite);
}

TEST_P(CypherMainVisitorTest, WriteInCallSubqueryUnionPartMakesQueryWrite) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(
      ast_generator.ParseQuery("CALL () { RETURN 1 AS x UNION ALL MERGE (:W) RETURN 2 AS x } RETURN x"));
  ASSERT_TRUE(query);
  CheckRWType(query, kWrite);
}

TEST_P(CypherMainVisitorTest, RWCheckerVisitsEachSubqueryBodyOnce) {
  struct CountingRWChecker : memgraph::query::RWChecker {
    using RWChecker::PreVisit;

    bool PreVisit(SingleQuery &single_query) override {
      ++visits;
      return RWChecker::PreVisit(single_query);
    }

    int visits{0};
  };

  auto &ast_generator = *GetParam();
  // A query and the number of single queries it holds.
  for (const auto &[text, single_queries] : std::initializer_list<std::pair<const char *, int>>{
           {"CALL () { CALL () { RETURN 1 AS x } RETURN x } RETURN x", 3},
           {"UNWIND [1] AS i CALL (i) { WHEN i = 1 THEN { WHEN true THEN RETURN 1 AS x } ELSE RETURN 2 AS x } RETURN x",
            5}}) {
    SCOPED_TRACE(text);
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(text));
    ASSERT_TRUE(query);
    CountingRWChecker rw_checker;
    query->Accept(rw_checker);
    EXPECT_EQ(rw_checker.visits, single_queries);
  }
}

TEST_P(CypherMainVisitorTest, Delete) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("DELETE n, m"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *del = dynamic_cast<Delete *>(single_query->clauses_[0]);
  ASSERT_TRUE(del);
  ASSERT_FALSE(del->detach_);
  ASSERT_EQ(del->expressions_.size(), 2U);
  auto *identifier1 = dynamic_cast<Identifier *>(del->expressions_[0]);
  ASSERT_TRUE(identifier1);
  ASSERT_EQ(identifier1->name_, "n");
  auto *identifier2 = dynamic_cast<Identifier *>(del->expressions_[1]);
  ASSERT_TRUE(identifier2);
  ASSERT_EQ(identifier2->name_, "m");
  CheckRWType(query, kWrite);
}

TEST_P(CypherMainVisitorTest, DeleteDetach) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("DETACH DELETE n"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *del = dynamic_cast<Delete *>(single_query->clauses_[0]);
  ASSERT_TRUE(del);
  ASSERT_TRUE(del->detach_);
  ASSERT_EQ(del->expressions_.size(), 1U);
  auto *identifier1 = dynamic_cast<Identifier *>(del->expressions_[0]);
  ASSERT_TRUE(identifier1);
  ASSERT_EQ(identifier1->name_, "n");
  CheckRWType(query, kWrite);
}

TEST_P(CypherMainVisitorTest, OptionalMatchWhere) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("OPTIONAL MATCH (n) WHERE m RETURN 1"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 2U);
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  ASSERT_TRUE(match);
  EXPECT_TRUE(match->optional_);
  ASSERT_TRUE(match->where_);
  auto *identifier = dynamic_cast<Identifier *>(match->where_->expression_);
  ASSERT_TRUE(identifier);
  ASSERT_EQ(identifier->name_, "m");
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, Set) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("SET a.x = b, c = d, e += f, g : h : i "));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 4U);

  {
    auto *set_property = dynamic_cast<SetProperty *>(single_query->clauses_[0]);
    ASSERT_TRUE(set_property);
    ASSERT_TRUE(std::get<PropertyLookup *>(set_property->target_));
    auto *identifier1 = dynamic_cast<Identifier *>(std::get<PropertyLookup *>(set_property->target_)->expression_);
    ASSERT_TRUE(identifier1);
    ASSERT_EQ(identifier1->name_, "a");
    ASSERT_EQ(std::get<PropertyLookup *>(set_property->target_)->property_, ast_generator.Prop("x"));
    auto *identifier2 = dynamic_cast<Identifier *>(set_property->expression_);
    ASSERT_EQ(identifier2->name_, "b");
  }

  {
    auto *set_properties_assignment = dynamic_cast<SetProperties *>(single_query->clauses_[1]);
    ASSERT_TRUE(set_properties_assignment);
    ASSERT_FALSE(set_properties_assignment->update_);
    ASSERT_TRUE(set_properties_assignment->identifier_);
    ASSERT_EQ(set_properties_assignment->identifier_->name_, "c");
    auto *identifier = dynamic_cast<Identifier *>(set_properties_assignment->expression_);
    ASSERT_EQ(identifier->name_, "d");
  }

  {
    auto *set_properties_update = dynamic_cast<SetProperties *>(single_query->clauses_[2]);
    ASSERT_TRUE(set_properties_update);
    ASSERT_TRUE(set_properties_update->update_);
    ASSERT_TRUE(set_properties_update->identifier_);
    ASSERT_EQ(set_properties_update->identifier_->name_, "e");
    auto *identifier = dynamic_cast<Identifier *>(set_properties_update->expression_);
    ASSERT_EQ(identifier->name_, "f");
  }

  {
    auto *set_labels = dynamic_cast<SetLabels *>(single_query->clauses_[3]);
    ASSERT_TRUE(set_labels);
    ASSERT_TRUE(set_labels->identifier_);
    ASSERT_EQ(set_labels->identifier_->name_, "g");
    ASSERT_THAT(set_labels->labels_, UnorderedElementsAre(ast_generator.Label("h"), ast_generator.Label("i")));
  }
  CheckRWType(query, kWrite);
}

TEST_P(CypherMainVisitorTest, Remove) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("REMOVE a.x, g : h : i"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 2U);
  {
    auto *remove_property = dynamic_cast<RemoveProperty *>(single_query->clauses_[0]);
    ASSERT_TRUE(remove_property);
    ASSERT_TRUE(std::get<PropertyLookup *>(remove_property->target_));
    auto *identifier1 = dynamic_cast<Identifier *>(std::get<PropertyLookup *>(remove_property->target_)->expression_);
    ASSERT_TRUE(identifier1);
    ASSERT_EQ(identifier1->name_, "a");
    ASSERT_EQ(std::get<PropertyLookup *>(remove_property->target_)->property_, ast_generator.Prop("x"));
  }
  {
    auto *remove_labels = dynamic_cast<RemoveLabels *>(single_query->clauses_[1]);
    ASSERT_TRUE(remove_labels);
    ASSERT_TRUE(remove_labels->identifier_);
    ASSERT_EQ(remove_labels->identifier_->name_, "g");
    ASSERT_THAT(remove_labels->labels_, UnorderedElementsAre(ast_generator.Label("h"), ast_generator.Label("i")));
  }
  CheckRWType(query, kWrite);
}

// `SET <expr>[key] = value` and `REMOVE <expr>[key]` keep the subscript whole; the planner splits it.
TEST_P(CypherMainVisitorTest, SetAndRemoveDynamicPropertyKey) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("SET n[k] = v REMOVE n[k]"));
  ASSERT_TRUE(query);
  auto &clauses = query->single_query_->clauses_;
  ASSERT_EQ(clauses.size(), 2U);
  auto expect_n_of_k = [](SubscriptOperator *lookup) {
    ASSERT_TRUE(lookup);
    auto *subject = dynamic_cast<Identifier *>(lookup->expression1_);
    ASSERT_TRUE(subject);
    EXPECT_EQ(subject->name_, "n");
    auto *key = dynamic_cast<Identifier *>(lookup->expression2_);
    ASSERT_TRUE(key);
    EXPECT_EQ(key->name_, "k");
  };
  auto *set_dynamic = dynamic_cast<SetProperty *>(clauses[0]);
  ASSERT_TRUE(set_dynamic);
  ASSERT_TRUE(std::holds_alternative<SubscriptOperator *>(set_dynamic->target_));
  expect_n_of_k(std::get<SubscriptOperator *>(set_dynamic->target_));
  auto *value = dynamic_cast<Identifier *>(set_dynamic->expression_);
  ASSERT_TRUE(value);
  EXPECT_EQ(value->name_, "v");
  auto *remove_dynamic = dynamic_cast<RemoveProperty *>(clauses[1]);
  ASSERT_TRUE(remove_dynamic);
  ASSERT_TRUE(std::holds_alternative<SubscriptOperator *>(remove_dynamic->target_));
  expect_n_of_k(std::get<SubscriptOperator *>(remove_dynamic->target_));
  CheckRWType(query, kWrite);
}

namespace {
SubscriptOperator *DynamicTargetOf(Clause *clause) {
  const PropertyTarget *target = nullptr;
  if (auto *set = dynamic_cast<SetProperty *>(clause)) target = &set->target_;
  if (auto *remove = dynamic_cast<RemoveProperty *>(clause)) target = &remove->target_;
  auto *const *lookup = target ? std::get_if<SubscriptOperator *>(target) : nullptr;
  return lookup ? *lookup : nullptr;
}

template <typename T>
bool IsA(Expression *expression) {
  return dynamic_cast<T *>(expression) != nullptr;
}
}  // namespace

// The subject is any expression whose last access is a subscript.
TEST_P(CypherMainVisitorTest, DynamicPropertyKeySubjects) {
  auto &ast_generator = *GetParam();
  const std::vector<std::pair<const char *, bool (*)(Expression *)>> cases{
      {"SET (n)[k] = 1", &IsA<Identifier>},
      {"SET (n[k]) = 1", &IsA<Identifier>},
      {"SET ns[0][k] = 1", &IsA<SubscriptOperator>},
      {"SET mp.m[k] = 1", &IsA<PropertyLookup>},
      {"SET head([n])[k] = 1", &IsA<Function>},
      {"REMOVE ns[0][k]", &IsA<SubscriptOperator>},
      {"REMOVE mp.m[k]", &IsA<PropertyLookup>}};
  for (const auto &[text, subject_kind_ok] : cases) {
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(text));
    ASSERT_TRUE(query) << text;
    auto *lookup = DynamicTargetOf(query->single_query_->clauses_[0]);
    ASSERT_TRUE(lookup) << text;
    auto *key = dynamic_cast<Identifier *>(lookup->expression2_);
    ASSERT_TRUE(key) << text;
    EXPECT_EQ(key->name_, "k") << text;
    EXPECT_TRUE(subject_kind_ok(lookup->expression1_)) << text;
  }
}

TEST_P(CypherMainVisitorTest, DynamicPropertyKeyRefusals) {
  auto &ast_generator = *GetParam();
  const std::string refusal =
      "SET and REMOVE items are 'n.key', '(expression).key', 'expression[key]' or 'variable:Label'.";
  for (const auto *text : {"SET n[0..1] = 1",
                           "SET (n) = 1",
                           "SET head(n) = 1",
                           "REMOVE n",
                           "REMOVE n[0..1]",
                           "SET (n.a) = 1",
                           "SET ls[0].a = 3"}) {
    try {
      ast_generator.ParseQuery(text);
      ADD_FAILURE() << text << " parsed";
    } catch (const SyntaxException &e) {
      EXPECT_EQ(e.what(), refusal) << text;
    }
  }
  // Guard: the grammar has no `<expr>[key] +=`; master raises the same syntax error.
  EXPECT_THROW(ast_generator.ParseQuery("SET n[k] += {x: 1}"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, DynamicPropertyKeyNonStringLiteral) {
  auto &ast_generator = *GetParam();
  for (const auto &[text, type] : std::vector<std::pair<std::string, std::string>>{{"SET n[42] = 1", "int"},
                                                                                   {"SET n.l[0] = 1", "int"},
                                                                                   {"SET n[-1] = 1", "int"},
                                                                                   {"SET n[1.5] = 1", "double"},
                                                                                   {"SET n[true] = 1", "bool"},
                                                                                   {"SET n[null] = 1", "null"},
                                                                                   {"REMOVE n[['a']]", "list"},
                                                                                   {"REMOVE n[{a: 1}]", "map"},
                                                                                   {"SET n[m {.a}] = 1", "map"}}) {
    try {
      ast_generator.ParseQuery(text);
      ADD_FAILURE() << text << " parsed";
    } catch (const SemanticException &e) {
      EXPECT_EQ(e.what(), fmt::format("A dynamic property key must be a STRING, got {}.", type)) << text;
    }
  }
  for (const auto *text : {"SET n['a'] = 1", "SET n[k] = 1", "SET n[$p] = 1", "SET n[-k] = 1", "SET ns[0]['q'] = 1"}) {
    EXPECT_NO_THROW(ast_generator.ParseQuery(text)) << text;
  }
}

TEST_P(CypherMainVisitorTest, With) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("WITH n AS m RETURN 1"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 2U);
  auto *with = dynamic_cast<With *>(single_query->clauses_[0]);
  ASSERT_TRUE(with);
  ASSERT_FALSE(with->body_.distinct);
  ASSERT_FALSE(with->body_.limit);
  ASSERT_FALSE(with->body_.skip);
  ASSERT_EQ(with->body_.order_by.size(), 0U);
  ASSERT_FALSE(with->where_);
  ASSERT_EQ(with->body_.named_expressions.size(), 1U);
  auto *named_expr = with->body_.named_expressions[0];
  ASSERT_EQ(named_expr->name_, "m");
  auto *identifier = dynamic_cast<Identifier *>(named_expr->expression_);
  ASSERT_EQ(identifier->name_, "n");
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, WithNonAliasedExpression) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("WITH n.x RETURN 1"), SemanticException);
}

TEST_P(CypherMainVisitorTest, WithNonAliasedVariable) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("WITH n RETURN 1"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 2U);
  auto *with = dynamic_cast<With *>(single_query->clauses_[0]);
  ASSERT_TRUE(with);
  ASSERT_EQ(with->body_.named_expressions.size(), 1U);
  auto *named_expr = with->body_.named_expressions[0];
  ASSERT_EQ(named_expr->name_, "n");
  auto *identifier = dynamic_cast<Identifier *>(named_expr->expression_);
  ASSERT_EQ(identifier->name_, "n");
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, WithDistinct) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("WITH DISTINCT n AS m RETURN 1"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 2U);
  auto *with = dynamic_cast<With *>(single_query->clauses_[0]);
  ASSERT_TRUE(with->body_.distinct);
  ASSERT_FALSE(with->where_);
  ASSERT_EQ(with->body_.named_expressions.size(), 1U);
  auto *named_expr = with->body_.named_expressions[0];
  ASSERT_EQ(named_expr->name_, "m");
  auto *identifier = dynamic_cast<Identifier *>(named_expr->expression_);
  ASSERT_EQ(identifier->name_, "n");
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, WithBag) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("WITH n as m ORDER BY m SKIP 1 LIMIT 2 RETURN 1"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 2U);
  auto *with = dynamic_cast<With *>(single_query->clauses_[0]);
  ASSERT_FALSE(with->body_.distinct);
  ASSERT_FALSE(with->where_);
  ASSERT_EQ(with->body_.named_expressions.size(), 1U);
  // No need to check contents of body. That is checked in RETURN clause tests.
  ASSERT_EQ(with->body_.order_by.size(), 1U);
  ASSERT_TRUE(with->body_.limit);
  ASSERT_TRUE(with->body_.skip);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, WithWhere) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("WITH n AS m WHERE k RETURN 1"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 2U);
  auto *with = dynamic_cast<With *>(single_query->clauses_[0]);
  ASSERT_TRUE(with);
  ASSERT_TRUE(with->where_);
  auto *identifier = dynamic_cast<Identifier *>(with->where_->expression_);
  ASSERT_TRUE(identifier);
  ASSERT_EQ(identifier->name_, "k");
  ASSERT_EQ(with->body_.named_expressions.size(), 1U);
  auto *named_expr = with->body_.named_expressions[0];
  ASSERT_EQ(named_expr->name_, "m");
  auto *identifier2 = dynamic_cast<Identifier *>(named_expr->expression_);
  ASSERT_EQ(identifier2->name_, "n");
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, WithAnonymousVariableCapture) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("WITH 5 as anon1 MATCH () return *"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 3U);
  auto *match = dynamic_cast<Match *>(single_query->clauses_[1]);
  ASSERT_TRUE(match);
  ASSERT_EQ(match->patterns_.size(), 1U);
  auto *pattern = match->patterns_[0];
  ASSERT_TRUE(pattern);
  ASSERT_EQ(pattern->atoms_.size(), 1U);
  auto *atom = dynamic_cast<NodeAtom *>(pattern->atoms_[0]);
  ASSERT_TRUE(atom);
  ASSERT_NE("anon1", atom->identifier_->name_);
  CheckRWType(query, kRead);
}

std::vector<std::string> ClauseNames(const SingleQuery &single_query) {
  std::vector<std::string> names;
  for (const auto *clause : single_query.clauses_) names.emplace_back(clause->GetTypeInfo().name);
  return names;
}

TEST_P(CypherMainVisitorTest, StandaloneOrderSkipLimitIsWithStar) {
  auto &ast_generator = *GetParam();
  // The standalone spelling and the `WITH *` spelling build the same clauses.
  for (const auto *text : {"MATCH (n) WITH n WHERE n.k > 1 ORDER BY n.k DESC SKIP 1 LIMIT 2 RETURN n",
                           "MATCH (n) WITH n WHERE n.k > 1 WITH * ORDER BY n.k DESC SKIP 1 LIMIT 2 RETURN n"}) {
    SCOPED_TRACE(text);
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(text));
    ASSERT_TRUE(query);
    const auto &clauses = query->single_query_->clauses_;
    ASSERT_EQ(ClauseNames(*query->single_query_), (std::vector<std::string>{"Match", "With", "With", "Return"}));
    EXPECT_TRUE(dynamic_cast<With *>(clauses[1])->where_);
    const auto *with = dynamic_cast<With *>(clauses[2]);
    EXPECT_EQ(with->where_, nullptr);
    EXPECT_TRUE(with->body_.all_identifiers);
    EXPECT_FALSE(with->body_.distinct);
    EXPECT_TRUE(with->body_.named_expressions.empty());
    ASSERT_EQ(with->body_.order_by.size(), 1U);
    EXPECT_EQ(with->body_.order_by[0].ordering, Ordering::DESC);
    EXPECT_TRUE(dynamic_cast<PropertyLookup *>(with->body_.order_by[0].expression));
    ASSERT_TRUE(with->body_.skip);
    ast_generator.CheckLiteral(with->body_.skip, 1);
    ASSERT_TRUE(with->body_.limit);
    ast_generator.CheckLiteral(with->body_.limit, 2);
    CheckRWType(query, kRead);
  }
}

TEST_P(CypherMainVisitorTest, StandaloneRunsSplitOutOfOrder) {
  auto &ast_generator = *GetParam();
  // A keyword out of the ORDER BY, SKIP, LIMIT order starts a new clause.
  auto *query = dynamic_cast<CypherQuery *>(
      ast_generator.ParseQuery("UNWIND [1] AS a LIMIT 2 ORDER BY a SKIP 1 ORDER BY a RETURN a"));
  ASSERT_TRUE(query);
  const auto &clauses = query->single_query_->clauses_;
  ASSERT_EQ(ClauseNames(*query->single_query_), (std::vector<std::string>{"Unwind", "With", "With", "With", "Return"}));
  const auto &limit_only = dynamic_cast<With *>(clauses[1])->body_;
  EXPECT_TRUE(limit_only.order_by.empty());
  EXPECT_EQ(limit_only.skip, nullptr);
  ASSERT_TRUE(limit_only.limit);
  ast_generator.CheckLiteral(limit_only.limit, 2);
  const auto &order_skip = dynamic_cast<With *>(clauses[2])->body_;
  EXPECT_EQ(order_skip.order_by.size(), 1U);
  ASSERT_TRUE(order_skip.skip);
  ast_generator.CheckLiteral(order_skip.skip, 1);
  EXPECT_EQ(order_skip.limit, nullptr);
  const auto &order_only = dynamic_cast<With *>(clauses[3])->body_;
  EXPECT_EQ(order_only.order_by.size(), 1U);
  EXPECT_EQ(order_only.skip, nullptr);
  EXPECT_EQ(order_only.limit, nullptr);
}

TEST_P(CypherMainVisitorTest, ProjectionKeepsItsOrderSkipLimit) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(
      ast_generator.ParseQuery("UNWIND [1] AS a WITH a ORDER BY a SKIP 1 LIMIT 1 RETURN a ORDER BY a LIMIT 1"));
  ASSERT_TRUE(query);
  ASSERT_EQ(ClauseNames(*query->single_query_), (std::vector<std::string>{"Unwind", "With", "Return"}));
  const auto &with = dynamic_cast<With *>(query->single_query_->clauses_[1])->body_;
  EXPECT_FALSE(with.all_identifiers);
  EXPECT_EQ(with.order_by.size(), 1U);
  EXPECT_TRUE(with.skip);
  EXPECT_TRUE(with.limit);
  const auto &ret = dynamic_cast<Return *>(query->single_query_->clauses_[2])->body_;
  EXPECT_EQ(ret.order_by.size(), 1U);
  EXPECT_EQ(ret.skip, nullptr);
  EXPECT_TRUE(ret.limit);
}

TEST_P(CypherMainVisitorTest, StandaloneClauseTakesNoWhere) {
  auto &ast_generator = *GetParam();
  try {
    ast_generator.ParseQuery("UNWIND [1] AS a WITH a WHERE a > 0 ORDER BY a WHERE a < 3 RETURN a");
    FAIL() << "expected a SyntaxException";
  } catch (const SyntaxException &e) {
    EXPECT_THAT(std::string{e.what()}, HasSubstr("'WHERE'"));
  }
}

TEST_P(CypherMainVisitorTest, MatchAfterOptionalMatch) {
  auto &ast_generator = *GetParam();
  CypherQuery *query = nullptr;
  ASSERT_NO_THROW(
      query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("OPTIONAL MATCH (n) MATCH (n)-[r]->(m) RETURN m")));
  ASSERT_TRUE(query);
  const auto &clauses = query->single_query_->clauses_;
  ASSERT_EQ(clauses.size(), 3U);
  auto *optional_match = dynamic_cast<Match *>(clauses[0]);
  auto *match = dynamic_cast<Match *>(clauses[1]);
  ASSERT_TRUE(optional_match);
  ASSERT_TRUE(match);
  EXPECT_TRUE(optional_match->optional_);
  EXPECT_FALSE(match->optional_);
  EXPECT_NO_THROW(ast_generator.ParseQuery(
      "OPTIONAL MATCH (n) MATCH (m) RETURN m UNION ALL OPTIONAL MATCH (n) MATCH (m) RETURN m"));

  // Any clause between the pair is accepted, not only WITH.
  for (const auto *between : {"UNWIND [1] AS x",
                              "CALL () { RETURN 1 AS one }",
                              "CALL mg.procedures() YIELD name",
                              R"(LOAD CSV FROM "file.csv" WITH HEADER AS row)"}) {
    EXPECT_NO_THROW(ast_generator.ParseQuery(fmt::format("OPTIONAL MATCH (n) {} MATCH (m) RETURN n, m", between)))
        << between;
  }
}

TEST_P(CypherMainVisitorTest, ClausesOrdering) {
  // Obviously some of the ridiculous combinations don't fail here, but they
  // will fail in semantic analysis or they make perfect sense as a part of
  // bigger query.
  auto &ast_generator = *GetParam();
  ast_generator.ParseQuery("RETURN 1");
  ASSERT_THROW(ast_generator.ParseQuery("RETURN 1 RETURN 1"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("RETURN 1 MATCH (n) RETURN n"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("RETURN 1 DELETE n"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("RETURN 1 MERGE (n)"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("RETURN 1 WITH n AS m RETURN 1"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("RETURN 1 AS n UNWIND n AS x RETURN x"), SemanticException);

  EXPECT_THAT([&] { ast_generator.ParseQuery("OPTIONAL MATCH (n) CREATE (m) MATCH (k) RETURN k"); },
              testing::ThrowsMessage<SemanticException>(HasSubstr("after an update")));

  CheckRWType(ast_generator.ParseQuery("OPTIONAL MATCH (n) WITH n MATCH (m) RETURN n, m"), kRead);
  CheckRWType(ast_generator.ParseQuery("OPTIONAL MATCH (n) OPTIONAL MATCH (m) RETURN n, m"), kRead);
  CheckRWType(ast_generator.ParseQuery("MATCH (n) OPTIONAL MATCH (m) RETURN n, m"), kRead);

  CheckRWType(ast_generator.ParseQuery("CREATE (n)"), kWrite);
  ASSERT_THROW(ast_generator.ParseQuery("SET n:x MATCH (n) RETURN n"), SemanticException);
  CheckRWType(ast_generator.ParseQuery("REMOVE n.x SET n.x = 1"), kWrite);
  CheckRWType(ast_generator.ParseQuery("REMOVE n:L RETURN n"), kWrite);
  CheckRWType(ast_generator.ParseQuery("SET n.x = 1 WITH n AS m RETURN m"), kWrite);

  ASSERT_THROW(ast_generator.ParseQuery("MATCH (n)"), SemanticException);
  CheckRWType(ast_generator.ParseQuery("MATCH (n) MATCH (n) RETURN n"), kRead);
  CheckRWType(ast_generator.ParseQuery("MATCH (n) SET n = m"), kWrite);
  CheckRWType(ast_generator.ParseQuery("MATCH (n) RETURN n"), kRead);
  CheckRWType(ast_generator.ParseQuery("MATCH (n) WITH n AS m RETURN m"), kRead);

  ASSERT_THROW(ast_generator.ParseQuery("WITH 1 AS n"), SemanticException);
  CheckRWType(ast_generator.ParseQuery("WITH 1 AS n WITH n AS m RETURN m"), kRead);
  CheckRWType(ast_generator.ParseQuery("WITH 1 AS n RETURN n"), kRead);
  CheckRWType(ast_generator.ParseQuery("WITH 1 AS n SET n += m"), kWrite);
  CheckRWType(ast_generator.ParseQuery("WITH 1 AS n MATCH (n) RETURN n"), kRead);

  ASSERT_THROW(ast_generator.ParseQuery("UNWIND [1,2,3] AS x"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("CREATE (n) UNWIND [1,2,3] AS x RETURN x"), SemanticException);
  CheckRWType(ast_generator.ParseQuery("UNWIND [1,2,3] AS x CREATE (n) RETURN x"), kWrite);
  CheckRWType(ast_generator.ParseQuery("CREATE (n) WITH n UNWIND [1,2,3] AS x RETURN x"), kWrite);
}

TEST_P(CypherMainVisitorTest, Merge) {
  auto &ast_generator = *GetParam();
  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MERGE (a) -[:r]- (b) ON MATCH SET a.x = b.x "
                                                           "ON CREATE SET b :label ON MATCH SET b = a"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *merge = dynamic_cast<Merge *>(single_query->clauses_[0]);
  ASSERT_TRUE(merge);
  EXPECT_TRUE(dynamic_cast<Pattern *>(merge->pattern_));
  ASSERT_EQ(merge->on_match_.size(), 2U);
  EXPECT_TRUE(dynamic_cast<SetProperty *>(merge->on_match_[0]));
  EXPECT_TRUE(dynamic_cast<SetProperties *>(merge->on_match_[1]));
  ASSERT_EQ(merge->on_create_.size(), 1U);
  EXPECT_TRUE(dynamic_cast<SetLabels *>(merge->on_create_[0]));
  CheckRWType(query, kWrite);
}

TEST_P(CypherMainVisitorTest, Unwind) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("UNWIND [1,2,3] AS elem RETURN elem"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 2U);
  auto *unwind = dynamic_cast<Unwind *>(single_query->clauses_[0]);
  ASSERT_TRUE(unwind);
  auto *ret = dynamic_cast<Return *>(single_query->clauses_[1]);
  EXPECT_TRUE(ret);
  ASSERT_TRUE(unwind->named_expression_);
  EXPECT_EQ(unwind->named_expression_->name_, "elem");
  auto *expr = unwind->named_expression_->expression_;
  ASSERT_TRUE(expr);
  ASSERT_TRUE(dynamic_cast<ListLiteral *>(expr));
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, UnwindWithoutAsError) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("UNWIND [1,2,3] RETURN 42"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, CreateIndex) {
  auto &ast_generator = *GetParam();
  auto *index_query = dynamic_cast<IndexQuery *>(ast_generator.ParseQuery("Create InDeX oN :mirko(slavko)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, IndexQuery::Action::CREATE);
  EXPECT_EQ(index_query->label_, ast_generator.Label("mirko"));
  PropertyIxPath expected_properties{ast_generator.Prop("slavko")};
  EXPECT_EQ(index_query->properties_[0], expected_properties);
}

TEST_P(CypherMainVisitorTest, CreateIndexWithMultipleProperties) {
  auto &ast_generator = *GetParam();
  auto *index_query =
      dynamic_cast<IndexQuery *>(ast_generator.ParseQuery("CREATE INDEX ON :Person(name, birthDate, email)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, IndexQuery::Action::CREATE);
  EXPECT_EQ(index_query->label_, ast_generator.Label("Person"));
  PropertyIxPath expected_properties{
      ast_generator.Prop("name"), ast_generator.Prop("birthDate"), ast_generator.Prop("email")};
  EXPECT_EQ(index_query->properties_ | rv::transform([](auto &&vec) { return vec.path[0]; }) | r::to_vector,
            expected_properties);
}

TEST_P(CypherMainVisitorTest, CreateIndexWithMultipleNestedProperties) {
  auto &ast_generator = *GetParam();
  auto *index_query = dynamic_cast<IndexQuery *>(
      ast_generator.ParseQuery("CREATE INDEX ON :Person(name.first, name.second, address.country.code)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, IndexQuery::Action::CREATE);
  EXPECT_EQ(index_query->label_, ast_generator.Label("Person"));
  auto expected_properties{std::vector{
      PropertyIxPath{ast_generator.Prop("name"), ast_generator.Prop("first")},
      PropertyIxPath{ast_generator.Prop("name"), ast_generator.Prop("second")},
      PropertyIxPath{ast_generator.Prop("address"), ast_generator.Prop("country"), ast_generator.Prop("code")}}};

  EXPECT_EQ(index_query->properties_, expected_properties);
}

TEST_P(CypherMainVisitorTest, DropIndex) {
  auto &ast_generator = *GetParam();
  auto *index_query = dynamic_cast<IndexQuery *>(ast_generator.ParseQuery("dRoP InDeX oN :mirko(slavko)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, IndexQuery::Action::DROP);
  EXPECT_EQ(index_query->label_, ast_generator.Label("mirko"));
  PropertyIxPath expected_properties{ast_generator.Prop("slavko")};
  EXPECT_EQ(index_query->properties_[0], expected_properties);
}

TEST_P(CypherMainVisitorTest, DropIndexWithMultipleNestedProperties) {
  auto &ast_generator = *GetParam();
  auto *index_query = dynamic_cast<IndexQuery *>(
      ast_generator.ParseQuery("DROP INDEX ON :Person(name.first, name.second, address.country.code)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, IndexQuery::Action::DROP);
  EXPECT_EQ(index_query->label_, ast_generator.Label("Person"));
  auto expected_properties = std::vector{
      PropertyIxPath{ast_generator.Prop("name"), ast_generator.Prop("first")},
      PropertyIxPath{ast_generator.Prop("name"), ast_generator.Prop("second")},
      PropertyIxPath{ast_generator.Prop("address"), ast_generator.Prop("country"), ast_generator.Prop("code")}};

  EXPECT_EQ(index_query->properties_, expected_properties);
}

TEST_P(CypherMainVisitorTest, CannotCreateCompositeIndexWithRepeatedProperty) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("CREATE INDEX ON :Person(name, birthDate, name, email)"), SemanticException);
}

TEST_P(CypherMainVisitorTest, CannotCreateCompositeNestedIndexWithRepeatedProperty) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("CREATE INDEX ON :Person(name.first, tax_ref, name.second, name.second)"),
               SemanticException);
}

TEST_P(CypherMainVisitorTest, CannotCreateCompositeNestedIndexWithRepeatedRootProperty) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("CREATE INDEX ON :Person(name.first, nane.second, address.postcode, address)"),
               SemanticException);
}

TEST_P(CypherMainVisitorTest, DropIndexWithoutProperties) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("dRoP InDeX oN :mirko()"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, DropIndexWithMultipleProperties) {
  auto &ast_generator = *GetParam();
  auto *index_query =
      dynamic_cast<IndexQuery *>(ast_generator.ParseQuery("DROP INDEX ON :Person(name, birthDate, email)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, IndexQuery::Action::DROP);
  EXPECT_EQ(index_query->label_, ast_generator.Label("Person"));
  PropertyIxPath expected_properties{
      ast_generator.Prop("name"), ast_generator.Prop("birthDate"), ast_generator.Prop("email")};
  EXPECT_EQ(index_query->properties_ | rv::transform([](auto &&vec) { return vec.path[0]; }) | r::to_vector,
            expected_properties);
}

TEST_P(CypherMainVisitorTest, CreateNodeIndexAlternativeSyntax) {
  auto &ast_generator = *GetParam();
  auto *index_query = dynamic_cast<IndexQuery *>(
      ast_generator.ParseQuery("CREATE INDEX node_range_index FOR (n:Person) ON (n.surname)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, IndexQuery::Action::CREATE);
  EXPECT_EQ(index_query->label_, ast_generator.Label("Person"));
  ASSERT_EQ(index_query->properties_.size(), 1U);
  EXPECT_EQ(index_query->properties_[0], (PropertyIxPath{ast_generator.Prop("surname")}));
}

TEST_P(CypherMainVisitorTest, CreateNodeIndexAlternativeSyntaxNoName) {
  auto &ast_generator = *GetParam();
  auto *index_query =
      dynamic_cast<IndexQuery *>(ast_generator.ParseQuery("CREATE INDEX FOR (n:Person) ON (n.surname)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, IndexQuery::Action::CREATE);
  EXPECT_EQ(index_query->label_, ast_generator.Label("Person"));
  ASSERT_EQ(index_query->properties_.size(), 1U);
  EXPECT_EQ(index_query->properties_[0], (PropertyIxPath{ast_generator.Prop("surname")}));
}

TEST_P(CypherMainVisitorTest, CreateNodeIndexAlternativeSyntaxComposite) {
  auto &ast_generator = *GetParam();
  auto *index_query = dynamic_cast<IndexQuery *>(
      ast_generator.ParseQuery("CREATE INDEX composite_idx FOR (n:Person) ON (n.age, n.country)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, IndexQuery::Action::CREATE);
  EXPECT_EQ(index_query->label_, ast_generator.Label("Person"));
  auto expected = std::vector{PropertyIxPath{ast_generator.Prop("age")}, PropertyIxPath{ast_generator.Prop("country")}};
  EXPECT_EQ(index_query->properties_, expected);
}

TEST_P(CypherMainVisitorTest, CreateNodeIndexAlternativeSyntaxCompositeNestedProperties) {
  auto &ast_generator = *GetParam();
  auto *index_query = dynamic_cast<IndexQuery *>(
      ast_generator.ParseQuery("CREATE INDEX nested_idx FOR (n:Person) ON (n.name.first, n.address.city)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, IndexQuery::Action::CREATE);
  EXPECT_EQ(index_query->label_, ast_generator.Label("Person"));
  auto expected = std::vector{PropertyIxPath{ast_generator.Prop("name"), ast_generator.Prop("first")},
                              PropertyIxPath{ast_generator.Prop("address"), ast_generator.Prop("city")}};
  EXPECT_EQ(index_query->properties_, expected);
}

TEST_P(CypherMainVisitorTest, CreateEdgeIndexAlternativeSyntax) {
  auto &ast_generator = *GetParam();
  auto *index_query = dynamic_cast<EdgeIndexQuery *>(
      ast_generator.ParseQuery("CREATE INDEX rel_range_index FOR ()-[r:KNOWS]-() ON (r.since)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, EdgeIndexQuery::Action::CREATE);
  EXPECT_EQ(index_query->edge_type_, ast_generator.EdgeType("KNOWS"));
  ASSERT_EQ(index_query->properties_.size(), 1U);
  EXPECT_EQ(index_query->properties_[0], ast_generator.Prop("since"));
}

TEST_P(CypherMainVisitorTest, CreateEdgeIndexAlternativeSyntaxNoName) {
  auto &ast_generator = *GetParam();
  auto *index_query =
      dynamic_cast<EdgeIndexQuery *>(ast_generator.ParseQuery("CREATE INDEX FOR ()-[r:KNOWS]-() ON (r.since)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, EdgeIndexQuery::Action::CREATE);
  EXPECT_EQ(index_query->edge_type_, ast_generator.EdgeType("KNOWS"));
  ASSERT_EQ(index_query->properties_.size(), 1U);
  EXPECT_EQ(index_query->properties_[0], ast_generator.Prop("since"));
}

TEST_P(CypherMainVisitorTest, CreateEdgeIndexAlternativeSyntaxComposite) {
  auto &ast_generator = *GetParam();
  auto *index_query = dynamic_cast<EdgeIndexQuery *>(
      ast_generator.ParseQuery("CREATE INDEX composite_rel_idx FOR ()-[r:PURCHASED]-() ON (r.date, r.amount)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, EdgeIndexQuery::Action::CREATE);
  EXPECT_EQ(index_query->edge_type_, ast_generator.EdgeType("PURCHASED"));
  ASSERT_EQ(index_query->properties_.size(), 2U);
  EXPECT_EQ(index_query->properties_[0], ast_generator.Prop("date"));
  EXPECT_EQ(index_query->properties_[1], ast_generator.Prop("amount"));
}

TEST_P(CypherMainVisitorTest, CreateEdgeIndexAlternativeSyntaxVariableMismatch) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("CREATE INDEX FOR ()-[r:KNOWS]-() ON (x.since)"), SemanticException);
}

TEST_P(CypherMainVisitorTest, CreateEdgeIndexNestedPropertyNotSupported) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("CREATE EDGE INDEX ON :KNOWS(prop1.prop2)"), SemanticException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE INDEX FOR ()-[r:KNOWS]-() ON (r.address.city)"), SemanticException);
}

TEST_P(CypherMainVisitorTest, CreateEdgeIndexComposite) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("CREATE EDGE INDEX ON :KNOWS(since, weight)"), SemanticException);
  EXPECT_NO_THROW(ast_generator.ParseQuery("CREATE INDEX FOR ()-[r:KNOWS]-() ON (r.since, r.weight)"));
}

TEST_P(CypherMainVisitorTest, CreateIndexAlternativeSyntaxVariableMismatch) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("CREATE INDEX FOR (n:Person) ON (x.surname)"), SemanticException);
}

TEST_P(CypherMainVisitorTest, CreateIndexAlternativeSyntaxNumericNameNotAllowed) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("CREATE INDEX 1 FOR (n:Person) ON (n.surname)"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE INDEX 1 FOR ()-[r:KNOWS]-() ON (r.since)"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, CreateNodeRangeIndexAlternativeSyntax) {
  auto &ast_generator = *GetParam();
  // Explicit RANGE keyword is an alias for the plain FOR-style node index.
  auto *index_query = dynamic_cast<IndexQuery *>(
      ast_generator.ParseQuery("CREATE RANGE INDEX node_range_index FOR (n:Person) ON (n.surname)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, IndexQuery::Action::CREATE);
  ASSERT_TRUE(index_query->name_);
  EXPECT_EQ(*index_query->name_, "node_range_index");
  EXPECT_EQ(index_query->label_, ast_generator.Label("Person"));
  ASSERT_EQ(index_query->properties_.size(), 1U);
  EXPECT_EQ(index_query->properties_[0], (PropertyIxPath{ast_generator.Prop("surname")}));
}

TEST_P(CypherMainVisitorTest, CreateNodeRangeIndexAlternativeSyntaxNoName) {
  auto &ast_generator = *GetParam();
  auto *index_query =
      dynamic_cast<IndexQuery *>(ast_generator.ParseQuery("CREATE RANGE INDEX FOR (n:Person) ON (n.surname)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, IndexQuery::Action::CREATE);
  EXPECT_EQ(index_query->label_, ast_generator.Label("Person"));
  ASSERT_EQ(index_query->properties_.size(), 1U);
  EXPECT_EQ(index_query->properties_[0], (PropertyIxPath{ast_generator.Prop("surname")}));
}

TEST_P(CypherMainVisitorTest, CreateNodeRangeIndexAlternativeSyntaxComposite) {
  auto &ast_generator = *GetParam();
  auto *index_query = dynamic_cast<IndexQuery *>(
      ast_generator.ParseQuery("CREATE RANGE INDEX composite_idx FOR (n:Person) ON (n.age, n.country)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, IndexQuery::Action::CREATE);
  EXPECT_EQ(index_query->label_, ast_generator.Label("Person"));
  auto expected = std::vector{PropertyIxPath{ast_generator.Prop("age")}, PropertyIxPath{ast_generator.Prop("country")}};
  EXPECT_EQ(index_query->properties_, expected);
}

TEST_P(CypherMainVisitorTest, CreateEdgeRangeIndexAlternativeSyntax) {
  auto &ast_generator = *GetParam();
  auto *index_query = dynamic_cast<EdgeIndexQuery *>(
      ast_generator.ParseQuery("CREATE RANGE INDEX rel_range_index FOR ()-[r:KNOWS]-() ON (r.since)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, EdgeIndexQuery::Action::CREATE);
  EXPECT_EQ(index_query->edge_type_, ast_generator.EdgeType("KNOWS"));
  ASSERT_EQ(index_query->properties_.size(), 1U);
  EXPECT_EQ(index_query->properties_[0], ast_generator.Prop("since"));
}

TEST_P(CypherMainVisitorTest, CreateEdgeRangeIndexAlternativeSyntaxNoName) {
  auto &ast_generator = *GetParam();
  auto *index_query =
      dynamic_cast<EdgeIndexQuery *>(ast_generator.ParseQuery("CREATE RANGE INDEX FOR ()-[r:KNOWS]-() ON (r.since)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, EdgeIndexQuery::Action::CREATE);
  EXPECT_EQ(index_query->edge_type_, ast_generator.EdgeType("KNOWS"));
  ASSERT_EQ(index_query->properties_.size(), 1U);
  EXPECT_EQ(index_query->properties_[0], ast_generator.Prop("since"));
}

TEST_P(CypherMainVisitorTest, RangeKeywordStillUsableAsIdentifier) {
  auto &ast_generator = *GetParam();
  // Making RANGE a token must not break the range() function nor an index named `range`.
  EXPECT_NO_THROW(ast_generator.ParseQuery("RETURN range(1, 10) AS r"));
  EXPECT_NO_THROW(ast_generator.ParseQuery("CREATE INDEX range FOR (n:Person) ON (n.surname)"));
}

TEST_P(CypherMainVisitorTest, CreateNodeRangeIndexAlternativeSyntaxIfNotExists) {
  auto &ast_generator = *GetParam();
  // The RANGE keyword must compose with the optional IF NOT EXISTS clause.
  auto *index_query = dynamic_cast<IndexQuery *>(
      ast_generator.ParseQuery("CREATE RANGE INDEX idx IF NOT EXISTS FOR (n:Person) ON (n.surname)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, IndexQuery::Action::CREATE);
  ASSERT_TRUE(index_query->name_);
  EXPECT_EQ(*index_query->name_, "idx");
  EXPECT_EQ(index_query->label_, ast_generator.Label("Person"));
  ASSERT_EQ(index_query->properties_.size(), 1U);
  EXPECT_EQ(index_query->properties_[0], (PropertyIxPath{ast_generator.Prop("surname")}));
}

TEST_P(CypherMainVisitorTest, CreateRangeIndexNamedRange) {
  auto &ast_generator = *GetParam();
  // The RANGE keyword and an index literally named `range` must disambiguate:
  // the first `range` is the keyword, the second is the index name.
  auto *index_query =
      dynamic_cast<IndexQuery *>(ast_generator.ParseQuery("CREATE RANGE INDEX range FOR (n:Person) ON (n.surname)"));
  ASSERT_TRUE(index_query);
  EXPECT_EQ(index_query->action_, IndexQuery::Action::CREATE);
  ASSERT_TRUE(index_query->name_);
  EXPECT_EQ(*index_query->name_, "range");
  EXPECT_EQ(index_query->label_, ast_generator.Label("Person"));
  ASSERT_EQ(index_query->properties_.size(), 1U);
  EXPECT_EQ(index_query->properties_[0], (PropertyIxPath{ast_generator.Prop("surname")}));
}

TEST_P(CypherMainVisitorTest, RangeKeywordNotAllowedInOnStyleIndex) {
  auto &ast_generator = *GetParam();
  // RANGE is only an alias for the FOR-style syntax; the old ON syntax must still reject it.
  EXPECT_THROW(ast_generator.ParseQuery("CREATE RANGE INDEX ON :Person(surname)"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, CreateConstraintAlternativeNumericNameNotAllowed) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT 1 FOR (n:Book) REQUIRE n.isbn IS UNIQUE"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT 1 FOR (n:Author) REQUIRE n.name IS NOT NULL"),
               SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT 1 FOR (n:Movie) REQUIRE n.title IS :: STRING"),
               SyntaxException);
}

TEST_P(CypherMainVisitorTest, ReturnAll) {
  {
    auto &ast_generator = *GetParam();
    EXPECT_THROW(ast_generator.ParseQuery("RETURN all(x in [1,2,3])"), SyntaxException);
  }
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN all(x IN [1,2,3] WHERE x = 2)"));
    ASSERT_TRUE(query);
    ASSERT_TRUE(query->single_query_);
    auto *single_query = query->single_query_;
    ASSERT_EQ(single_query->clauses_.size(), 1U);
    auto *ret = dynamic_cast<Return *>(single_query->clauses_[0]);
    ASSERT_TRUE(ret);
    ASSERT_EQ(ret->body_.named_expressions.size(), 1U);
    auto *all = dynamic_cast<All *>(ret->body_.named_expressions[0]->expression_);
    ASSERT_TRUE(all);
    EXPECT_EQ(all->identifier_->name_, "x");
    auto *list_literal = dynamic_cast<ListLiteral *>(all->list_expression_);
    EXPECT_TRUE(list_literal);
    auto *eq = dynamic_cast<EqualOperator *>(all->where_->expression_);
    EXPECT_TRUE(eq);
    CheckRWType(query, kRead);
  }
}

TEST_P(CypherMainVisitorTest, ReturnSingle) {
  {
    auto &ast_generator = *GetParam();
    EXPECT_THROW(ast_generator.ParseQuery("RETURN single(x in [1,2,3])"), SyntaxException);
  }
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN single(x IN [1,2,3] WHERE x = 2)"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *ret = dynamic_cast<Return *>(single_query->clauses_[0]);
  ASSERT_TRUE(ret);
  ASSERT_EQ(ret->body_.named_expressions.size(), 1U);
  auto *single = dynamic_cast<Single *>(ret->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(single);
  EXPECT_EQ(single->identifier_->name_, "x");
  auto *list_literal = dynamic_cast<ListLiteral *>(single->list_expression_);
  EXPECT_TRUE(list_literal);
  auto *eq = dynamic_cast<EqualOperator *>(single->where_->expression_);
  EXPECT_TRUE(eq);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, ReturnReduce) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN reduce(sum = 0, x IN [1,2,3] | sum + x)"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *ret = dynamic_cast<Return *>(single_query->clauses_[0]);
  ASSERT_TRUE(ret);
  ASSERT_EQ(ret->body_.named_expressions.size(), 1U);
  auto *reduce = dynamic_cast<Reduce *>(ret->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(reduce);
  EXPECT_EQ(reduce->accumulator_->name_, "sum");
  ast_generator.CheckLiteral(reduce->initializer_, 0);
  EXPECT_EQ(reduce->identifier_->name_, "x");
  auto *list_literal = dynamic_cast<ListLiteral *>(reduce->list_);
  EXPECT_TRUE(list_literal);
  auto *add = dynamic_cast<AdditionOperator *>(reduce->expression_);
  EXPECT_TRUE(add);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, ReturnExtract) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN extract(x IN [1,2,3] | sum + x)"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *ret = dynamic_cast<Return *>(single_query->clauses_[0]);
  ASSERT_TRUE(ret);
  ASSERT_EQ(ret->body_.named_expressions.size(), 1U);
  auto *extract = dynamic_cast<Extract *>(ret->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(extract);
  EXPECT_EQ(extract->identifier_->name_, "x");
  auto *list_literal = dynamic_cast<ListLiteral *>(extract->list_);
  EXPECT_TRUE(list_literal);
  auto *add = dynamic_cast<AdditionOperator *>(extract->expression_);
  EXPECT_TRUE(add);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, MatchBfsReturn) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(
      ast_generator.ParseQuery("MATCH (n) -[r:type1|type2 *bfs..10 (e, n|e.prop = 42)]-> (m) RETURN r"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 2U);
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  ASSERT_TRUE(match);
  ASSERT_EQ(match->patterns_.size(), 1U);
  ASSERT_EQ(match->patterns_[0]->atoms_.size(), 3U);
  auto *bfs = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
  ASSERT_TRUE(bfs);
  EXPECT_TRUE(bfs->IsVariable());
  EXPECT_EQ(bfs->direction_, EdgeAtom::Direction::OUT);
  EXPECT_THAT(bfs->edge_types_, UnorderedElementsAre(ast_generator.EdgeType("type1"), ast_generator.EdgeType("type2")));
  EXPECT_EQ(bfs->identifier_->name_, "r");
  EXPECT_EQ(bfs->filter_lambda_.inner_edge->name_, "e");
  EXPECT_TRUE(bfs->filter_lambda_.inner_edge->user_declared_);
  EXPECT_EQ(bfs->filter_lambda_.inner_node->name_, "n");
  EXPECT_TRUE(bfs->filter_lambda_.inner_node->user_declared_);
  ast_generator.CheckLiteral(bfs->upper_bound_, 10);
  auto *eq = dynamic_cast<EqualOperator *>(bfs->filter_lambda_.expression);
  ASSERT_TRUE(eq);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, MatchBfsFilterByPathReturn) {
  auto &ast_generator = *GetParam();
  {
    auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("MATCH pth=(r:type1 {id: 1})<-[*BFS ..10 (e, n, p | startNode(relationships(e)[-1]) = "
                                 "c:type2)]->(:type3 {id: 3}) RETURN pth;"));
    ASSERT_TRUE(query);
    ASSERT_TRUE(query->single_query_);
    auto *match = dynamic_cast<Match *>(query->single_query_->clauses_[0]);
    ASSERT_TRUE(match);
    ASSERT_EQ(match->patterns_.size(), 1U);
    ASSERT_EQ(match->patterns_[0]->atoms_.size(), 3U);
    auto *bfs = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
    ASSERT_TRUE(bfs);
    EXPECT_TRUE(bfs->IsVariable());
    EXPECT_EQ(bfs->filter_lambda_.inner_edge->name_, "e");
    EXPECT_TRUE(bfs->filter_lambda_.inner_edge->user_declared_);
    EXPECT_EQ(bfs->filter_lambda_.inner_node->name_, "n");
    EXPECT_TRUE(bfs->filter_lambda_.inner_node->user_declared_);
    EXPECT_EQ(bfs->filter_lambda_.accumulated_path->name_, "p");
    EXPECT_TRUE(bfs->filter_lambda_.accumulated_path->user_declared_);
    EXPECT_EQ(bfs->filter_lambda_.accumulated_weight, nullptr);
    CheckRWType(query, kRead);
  }
}

TEST_P(CypherMainVisitorTest, SemanticExceptionOnBfsFilterByWeight) {
  auto &ast_generator = *GetParam();
  {
    ASSERT_THROW(ast_generator.ParseQuery(
                     "MATCH pth=(:type1 {id: 1})<-[*BFS ..10 (e, n, p, w | startNode(relationships(e)[-1] AND w > 0) = "
                     "c:type2)]->(:type3 {id: 3}) RETURN pth;"),
                 SemanticException);
  }
}

TEST_P(CypherMainVisitorTest, MatchVariableLambdaSymbols) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH () -[*]- () RETURN *"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 2U);
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  ASSERT_TRUE(match);
  ASSERT_EQ(match->patterns_.size(), 1U);
  ASSERT_EQ(match->patterns_[0]->atoms_.size(), 3U);
  auto *var_expand = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
  ASSERT_TRUE(var_expand);
  ASSERT_TRUE(var_expand->IsVariable());
  EXPECT_FALSE(var_expand->filter_lambda_.inner_edge->user_declared_);
  EXPECT_FALSE(var_expand->filter_lambda_.inner_node->user_declared_);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, MatchWShortestReturn) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(
      ast_generator.ParseQuery("MATCH ()-[r:type1|type2 *wShortest 10 (we, wn | 42) total_weight "
                               "(e, n | true)]->() RETURN r"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 2U);
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  ASSERT_TRUE(match);
  ASSERT_EQ(match->patterns_.size(), 1U);
  ASSERT_EQ(match->patterns_[0]->atoms_.size(), 3U);
  auto *shortest = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
  ASSERT_TRUE(shortest);
  EXPECT_TRUE(shortest->IsVariable());
  EXPECT_EQ(shortest->type_, EdgeAtom::Type::WEIGHTED_SHORTEST_PATH);
  EXPECT_EQ(shortest->direction_, EdgeAtom::Direction::OUT);
  EXPECT_THAT(shortest->edge_types_,
              UnorderedElementsAre(ast_generator.EdgeType("type1"), ast_generator.EdgeType("type2")));
  ast_generator.CheckLiteral(shortest->upper_bound_, 10);
  EXPECT_FALSE(shortest->lower_bound_);
  EXPECT_EQ(shortest->identifier_->name_, "r");
  EXPECT_EQ(shortest->filter_lambda_.inner_edge->name_, "e");
  EXPECT_TRUE(shortest->filter_lambda_.inner_edge->user_declared_);
  EXPECT_EQ(shortest->filter_lambda_.inner_node->name_, "n");
  EXPECT_TRUE(shortest->filter_lambda_.inner_node->user_declared_);
  ast_generator.CheckLiteral(shortest->filter_lambda_.expression, true);
  EXPECT_EQ(shortest->weight_lambda_.inner_edge->name_, "we");
  EXPECT_TRUE(shortest->weight_lambda_.inner_edge->user_declared_);
  EXPECT_EQ(shortest->weight_lambda_.inner_node->name_, "wn");
  EXPECT_TRUE(shortest->weight_lambda_.inner_node->user_declared_);
  ast_generator.CheckLiteral(shortest->weight_lambda_.expression, 42);
  ASSERT_TRUE(shortest->total_weight_);
  EXPECT_EQ(shortest->total_weight_->name_, "total_weight");
  EXPECT_TRUE(shortest->total_weight_->user_declared_);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, MatchWShortestFilterByPathReturn) {
  auto &ast_generator = *GetParam();
  {
    const auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("MATCH pth=()-[r:type1 *wShortest 10 (we, wn | 42) total_weight "
                                 "(e, n, p | startNode(relationships(e)[-1]) = c:type3)]->(:type2) RETURN pth"));
    ASSERT_TRUE(query);
    ASSERT_TRUE(query->single_query_);
    const auto *match = dynamic_cast<Match *>(query->single_query_->clauses_[0]);
    ASSERT_TRUE(match);
    ASSERT_EQ(match->patterns_.size(), 1U);
    ASSERT_EQ(match->patterns_[0]->atoms_.size(), 3U);
    auto *shortestPath = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
    ASSERT_TRUE(shortestPath);
    EXPECT_TRUE(shortestPath->IsVariable());
    EXPECT_EQ(shortestPath->filter_lambda_.inner_edge->name_, "e");
    EXPECT_TRUE(shortestPath->filter_lambda_.inner_edge->user_declared_);
    EXPECT_EQ(shortestPath->filter_lambda_.inner_node->name_, "n");
    EXPECT_TRUE(shortestPath->filter_lambda_.inner_node->user_declared_);
    EXPECT_EQ(shortestPath->filter_lambda_.accumulated_path->name_, "p");
    EXPECT_TRUE(shortestPath->filter_lambda_.accumulated_path->user_declared_);
    EXPECT_EQ(shortestPath->filter_lambda_.accumulated_weight, nullptr);
    CheckRWType(query, kRead);
  }
}

TEST_P(CypherMainVisitorTest, MatchWShortestFilterByPathWeightReturn) {
  auto &ast_generator = *GetParam();
  {
    const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(
        "MATCH pth=()-[r:type1 *wShortest 10 (we, wn | 42) total_weight "
        "(e, n, p, w | startNode(relationships(e)[-1]) = c:type3 AND w < 50)]->(:type2) RETURN pth"));
    ASSERT_TRUE(query);
    ASSERT_TRUE(query->single_query_);
    const auto *match = dynamic_cast<Match *>(query->single_query_->clauses_[0]);
    ASSERT_TRUE(match);
    ASSERT_EQ(match->patterns_.size(), 1U);
    ASSERT_EQ(match->patterns_[0]->atoms_.size(), 3U);
    auto *shortestPath = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
    ASSERT_TRUE(shortestPath);
    EXPECT_TRUE(shortestPath->IsVariable());
    EXPECT_EQ(shortestPath->filter_lambda_.inner_edge->name_, "e");
    EXPECT_TRUE(shortestPath->filter_lambda_.inner_edge->user_declared_);
    EXPECT_EQ(shortestPath->filter_lambda_.inner_node->name_, "n");
    EXPECT_TRUE(shortestPath->filter_lambda_.inner_node->user_declared_);
    EXPECT_EQ(shortestPath->filter_lambda_.accumulated_path->name_, "p");
    EXPECT_TRUE(shortestPath->filter_lambda_.accumulated_path->user_declared_);
    EXPECT_EQ(shortestPath->filter_lambda_.accumulated_weight->name_, "w");
    EXPECT_TRUE(shortestPath->filter_lambda_.accumulated_weight->user_declared_);
    CheckRWType(query, kRead);
  }
}

TEST_P(CypherMainVisitorTest, MatchWShortestNoFilterReturn) {
  auto &ast_generator = *GetParam();
  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[r:type1|type2 *wShortest 10 (we, wn | 42)]->() "
                                                           "RETURN r"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 2U);
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  ASSERT_TRUE(match);
  ASSERT_EQ(match->patterns_.size(), 1U);
  ASSERT_EQ(match->patterns_[0]->atoms_.size(), 3U);
  auto *shortest = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
  ASSERT_TRUE(shortest);
  EXPECT_TRUE(shortest->IsVariable());
  EXPECT_EQ(shortest->type_, EdgeAtom::Type::WEIGHTED_SHORTEST_PATH);
  EXPECT_EQ(shortest->direction_, EdgeAtom::Direction::OUT);
  EXPECT_THAT(shortest->edge_types_,
              UnorderedElementsAre(ast_generator.EdgeType("type1"), ast_generator.EdgeType("type2")));
  ast_generator.CheckLiteral(shortest->upper_bound_, 10);
  EXPECT_FALSE(shortest->lower_bound_);
  EXPECT_EQ(shortest->identifier_->name_, "r");
  EXPECT_FALSE(shortest->filter_lambda_.expression);
  EXPECT_FALSE(shortest->filter_lambda_.inner_edge->user_declared_);
  EXPECT_FALSE(shortest->filter_lambda_.inner_node->user_declared_);
  EXPECT_EQ(shortest->weight_lambda_.inner_edge->name_, "we");
  EXPECT_TRUE(shortest->weight_lambda_.inner_edge->user_declared_);
  EXPECT_EQ(shortest->weight_lambda_.inner_node->name_, "wn");
  EXPECT_TRUE(shortest->weight_lambda_.inner_node->user_declared_);
  ast_generator.CheckLiteral(shortest->weight_lambda_.expression, 42);
  ASSERT_TRUE(shortest->total_weight_);
  EXPECT_FALSE(shortest->total_weight_->user_declared_);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, SemanticExceptionOnWShortestLowerBound) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("MATCH ()-[r *wShortest 10.. (e, n | 42)]-() RETURN r"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("MATCH ()-[r *wShortest 10..20 (e, n | 42)]-() RETURN r"), SemanticException);
}

TEST_P(CypherMainVisitorTest, SemanticExceptionOnWShortestWithoutLambda) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("MATCH ()-[r *wShortest]-() RETURN r"), SemanticException);
}

TEST_P(CypherMainVisitorTest, MatchKShortestReturn) {
  auto &ast_generator = *GetParam();
  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[r:type1|type2 *kShortest]->() RETURN r"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 2U);
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  ASSERT_TRUE(match);
  ASSERT_EQ(match->patterns_.size(), 1U);
  ASSERT_EQ(match->patterns_[0]->atoms_.size(), 3U);
  auto *shortest = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
  ASSERT_TRUE(shortest);
  EXPECT_TRUE(shortest->IsVariable());
  EXPECT_EQ(shortest->type_, EdgeAtom::Type::KSHORTEST);
  EXPECT_EQ(shortest->direction_, EdgeAtom::Direction::OUT);
  EXPECT_THAT(shortest->edge_types_,
              UnorderedElementsAre(ast_generator.EdgeType("type1"), ast_generator.EdgeType("type2")));
  EXPECT_FALSE(shortest->upper_bound_);
  EXPECT_FALSE(shortest->lower_bound_);
  EXPECT_EQ(shortest->identifier_->name_, "r");
  EXPECT_FALSE(shortest->filter_lambda_.expression);
  EXPECT_FALSE(shortest->filter_lambda_.inner_edge->user_declared_);
  EXPECT_FALSE(shortest->filter_lambda_.inner_node->user_declared_);
  CheckRWType(query, kRead);
}

// A lone lambda is the weight, as for the weighted and all-shortest expansions; no total is needed.
TEST_P(CypherMainVisitorTest, MatchKShortestLoneLambdaIsWeight) {
  auto &ast_generator = *GetParam();
  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[r:type1 *kShortest (e, n | e.w)]->() RETURN r"));
  ASSERT_TRUE(query);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 2U);
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  ASSERT_TRUE(match);
  auto *shortest = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
  ASSERT_TRUE(shortest);
  EXPECT_EQ(shortest->type_, EdgeAtom::Type::KSHORTEST);
  EXPECT_FALSE(shortest->filter_lambda_.expression);
  ASSERT_TRUE(shortest->weight_lambda_.expression);
  EXPECT_EQ(shortest->weight_lambda_.inner_edge->name_, "e");
  EXPECT_TRUE(shortest->weight_lambda_.inner_edge->user_declared_);
  EXPECT_EQ(shortest->weight_lambda_.inner_node->name_, "n");
  EXPECT_TRUE(shortest->weight_lambda_.inner_node->user_declared_);
  ASSERT_TRUE(shortest->total_weight_);
  EXPECT_FALSE(shortest->total_weight_->user_declared_);
  CheckRWType(query, kRead);
}

// A named total weight variable after the weight lambda.
TEST_P(CypherMainVisitorTest, MatchKShortestWithWeightLambdaReturn) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(
      ast_generator.ParseQuery("MATCH ()-[r:type1 *kShortest (e, n | e.w) total]->() RETURN r"));
  ASSERT_TRUE(query);
  auto *match = dynamic_cast<Match *>(query->single_query_->clauses_[0]);
  ASSERT_TRUE(match);
  auto *shortest = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
  ASSERT_TRUE(shortest);
  EXPECT_EQ(shortest->type_, EdgeAtom::Type::KSHORTEST);
  EXPECT_EQ(shortest->weight_lambda_.inner_edge->name_, "e");
  EXPECT_EQ(shortest->weight_lambda_.inner_node->name_, "n");
  EXPECT_TRUE(shortest->weight_lambda_.expression);
  ASSERT_TRUE(shortest->total_weight_);
  EXPECT_EQ(shortest->total_weight_->name_, "total");
  EXPECT_TRUE(shortest->total_weight_->user_declared_);
  // The filter lambda is left empty but still carries the inner identifiers an inlined filter needs.
  EXPECT_FALSE(shortest->filter_lambda_.expression);
  EXPECT_FALSE(shortest->filter_lambda_.inner_edge->user_declared_);
  EXPECT_FALSE(shortest->filter_lambda_.inner_node->user_declared_);
  CheckRWType(query, kRead);
}

// Weight then filter, in the order the weighted and all-shortest expansions already take them, and
// alongside the bounds and the path limit.
TEST_P(CypherMainVisitorTest, MatchKShortestWithWeightAndFilterLambdasReturn) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(
      ast_generator.ParseQuery("MATCH ()-[r:type1 *kShortest 1..3 |2 (e, n | e.w) total (f, m | m.ok)]->() RETURN r"));
  ASSERT_TRUE(query);
  auto *match = dynamic_cast<Match *>(query->single_query_->clauses_[0]);
  ASSERT_TRUE(match);
  auto *shortest = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
  ASSERT_TRUE(shortest);
  EXPECT_EQ(shortest->type_, EdgeAtom::Type::KSHORTEST);
  EXPECT_TRUE(shortest->lower_bound_);
  EXPECT_TRUE(shortest->upper_bound_);
  EXPECT_TRUE(shortest->limit_);
  EXPECT_EQ(shortest->weight_lambda_.inner_edge->name_, "e");
  EXPECT_TRUE(shortest->weight_lambda_.expression);
  EXPECT_EQ(shortest->total_weight_->name_, "total");
  EXPECT_EQ(shortest->filter_lambda_.inner_edge->name_, "f");
  EXPECT_EQ(shortest->filter_lambda_.inner_node->name_, "m");
  EXPECT_TRUE(shortest->filter_lambda_.expression);
  CheckRWType(query, kRead);
}

// The variable between the two lambdas is optional; without it the total is still computed, just
// under a name the query cannot reach.
TEST_P(CypherMainVisitorTest, MatchKShortestWithAnonymousTotalWeightReturn) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(
      ast_generator.ParseQuery("MATCH ()-[r:type1 *kShortest (e, n | 1) (e, n | e.prop = 42)]->() RETURN r"));
  ASSERT_TRUE(query);
  auto *match = dynamic_cast<Match *>(query->single_query_->clauses_[0]);
  ASSERT_TRUE(match);
  auto *shortest = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
  ASSERT_TRUE(shortest);
  EXPECT_EQ(shortest->type_, EdgeAtom::Type::KSHORTEST);
  EXPECT_TRUE(shortest->weight_lambda_.expression);
  EXPECT_TRUE(shortest->filter_lambda_.expression);
  ASSERT_TRUE(shortest->total_weight_);
  EXPECT_FALSE(shortest->total_weight_->user_declared_);
}

constexpr std::string_view kKShortestWeightFirstHint =
    "KSHORTEST takes the weight lambda first. To filter without a weight, write (e, n | 1) (e, n | <filter>).";

// A v3.13 path filter `(e, n, p | ...)` is now a weight lambda, which cannot take the path.
TEST_P(CypherMainVisitorTest, SemanticExceptionOnKShortestWeightLambdaWithAccumulatedPath) {
  auto &ast_generator = *GetParam();
  for (const auto *lambda :
       {"(e, n, p | e.w) total", "(e, n, p | size(p) > 0)", "(e, n, p | e.w) total (f, m | m.ok)"}) {
    SCOPED_TRACE(lambda);
    try {
      ast_generator.ParseQuery(fmt::format("MATCH ()-[r:type1 *kShortest {}]->() RETURN r", lambda));
      ADD_FAILURE() << "Expected the accumulated path to be rejected in a weight lambda";
    } catch (const SemanticException &e) {
      EXPECT_EQ(std::string(e.what()),
                fmt::format("The lambda for calculating weights cannot take the accumulated path or the "
                            "accumulated weight. {}",
                            kKShortestWeightFirstHint));
    }
  }
}

// A lone lambda shaped like a v3.13 filter is refused before any edge is read. A literal reaches the
// visitor as a parameter when the query is cached, so only the uncached parse can see `true`; the
// runtime check catches it there.
TEST_P(CypherMainVisitorTest, SemanticExceptionOnKShortestBooleanShapedLoneLambda) {
  auto &ast_generator = *GetParam();
  const bool cached = std::string(typeid(ast_generator).name()).ends_with("CachedAstGenerator");
  std::vector<std::string> lambdas{"(e, n | n.id <> 'C')",
                                   "(e, n | e.w > 0 AND n.ok)",
                                   "(e, n | NOT e.hidden)",
                                   "(e, n | n.name STARTS WITH 'a')",
                                   "(e, n | n.id IN ['A'])",
                                   "(e, n | e.a OR n.b)",
                                   "(e, n | e.a XOR n.b)",
                                   "(e, n | e.w = 1)",
                                   "(e, n | e.w < 1)",
                                   "(e, n | e.w > 1)",
                                   "(e, n | e.w <= 1)",
                                   "(e, n | e.w >= 1)",
                                   "(e, n | e.w IS NULL)",
                                   "(e, n | n.name =~ 'a.*')",
                                   "(e, n | n.name ENDS WITH 'a')",
                                   "(e, n | n.name CONTAINS 'a')"};
  if (!cached) lambdas.emplace_back("(e, n | true)");
  for (const auto &lambda : lambdas) {
    SCOPED_TRACE(lambda);
    try {
      ast_generator.ParseQuery(fmt::format("MATCH ()-[r:type1 *kShortest {}]->() RETURN r", lambda));
      ADD_FAILURE() << "Expected the boolean-shaped weight lambda to be refused";
    } catch (const SemanticException &e) {
      EXPECT_EQ(std::string(e.what()), kKShortestWeightFirstHint);
    }
  }
}

// Weights that are not boolean-shaped parse, and both KSHORTEST checks are for KSHORTEST only: the
// weighted and all shortest path expansions keep accepting an accumulated path the body does not read.
TEST_P(CypherMainVisitorTest, KShortestNumericWeightLambdaParses) {
  auto &ast_generator = *GetParam();
  for (const auto *query : {"MATCH ()-[r *kShortest (e, n | e.w)]->() RETURN r",
                            "MATCH ()-[r *kShortest (e, n | n.cost + e.w)]->() RETURN r",
                            "MATCH ()-[r *kShortest (e, n | e.w) (e, n | n.ok)]->() RETURN r",
                            "MATCH ()-[r *wShortest (e, n | e.w > 0) total]->() RETURN r",
                            "MATCH ()-[r:type1 *wShortest (e, n, p | e.w) total]->() RETURN r",
                            "MATCH ()-[r:type1 *allShortest (e, n, p | e.w) total]->() RETURN r"}) {
    SCOPED_TRACE(query);
    EXPECT_NO_THROW(ast_generator.ParseQuery(query));
  }
}

TEST_P(CypherMainVisitorTest, SemanticExceptionOnKShortestFilterLambdaWithAccumulatedPath) {
  auto &ast_generator = *GetParam();
  try {
    ast_generator.ParseQuery("MATCH ()-[r:type1 *kShortest (e, n | e.w) total (f, m, p | size(p) > 0)]->() RETURN r");
    FAIL() << "Expected the accumulated path to be rejected for KSHORTEST";
  } catch (const SemanticException &e) {
    EXPECT_EQ(std::string(e.what()), "KSHORTEST expansion does not support the accumulated path in a filter lambda.");
  }
}

// Only the three weighted expansions take a total weight variable.
TEST_P(CypherMainVisitorTest, SemanticExceptionOnTotalWeightWithBfs) {
  auto &ast_generator = *GetParam();
  try {
    ast_generator.ParseQuery("MATCH ()-[r:type1 *bfs (e, n | true) total]->() RETURN r");
    FAIL() << "Expected the total weight to be rejected for BFS";
  } catch (const SemanticException &e) {
    EXPECT_EQ(std::string(e.what()),
              "Variable for total weight is allowed only with weighted, all shortest and K shortest path expansion.");
  }
}

TEST_P(CypherMainVisitorTest, SemanticExceptionOnDepthFirstWithTwoLambdas) {
  auto &ast_generator = *GetParam();
  try {
    ast_generator.ParseQuery("MATCH ()-[r:type1 * (e, n | 1) (e, n | true)]->() RETURN r");
    FAIL() << "Expected two lambdas to be refused for a depth-first expansion";
  } catch (const SemanticException &e) {
    EXPECT_EQ(std::string(e.what()), "Only one filter lambda can be supplied.");
  }
}

TEST_P(CypherMainVisitorTest, SemanticExceptionOnKShortestWithRangeBounds) {
  auto &ast_generator = *GetParam();

  {
    const auto *query =
        dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[r *kShortest..10]->() RETURN r"));
    ASSERT_TRUE(query);
    ASSERT_TRUE(query->single_query_);
    auto *single_query = query->single_query_;
    ASSERT_EQ(single_query->clauses_.size(), 2U);
    auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
    ASSERT_TRUE(match);
    ASSERT_EQ(match->patterns_.size(), 1U);
    ASSERT_EQ(match->patterns_[0]->atoms_.size(), 3U);
    auto *shortest = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
    ASSERT_TRUE(shortest);
    EXPECT_TRUE(shortest->IsVariable());
    EXPECT_EQ(shortest->type_, EdgeAtom::Type::KSHORTEST);
    EXPECT_EQ(shortest->direction_, EdgeAtom::Direction::OUT);
    EXPECT_TRUE(shortest->upper_bound_);
    EXPECT_FALSE(shortest->lower_bound_);
    EXPECT_FALSE(shortest->limit_);
    EXPECT_EQ(shortest->identifier_->name_, "r");
    EXPECT_FALSE(shortest->filter_lambda_.expression);
    EXPECT_FALSE(shortest->filter_lambda_.inner_edge->user_declared_);
    EXPECT_FALSE(shortest->filter_lambda_.inner_node->user_declared_);
    CheckRWType(query, kRead);
  }

  {
    const auto *query =
        dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[r *kShortest 5..10]->() RETURN r"));
    ASSERT_TRUE(query);
    ASSERT_TRUE(query->single_query_);
    auto *single_query = query->single_query_;
    ASSERT_EQ(single_query->clauses_.size(), 2U);
    auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
    ASSERT_TRUE(match);
    ASSERT_EQ(match->patterns_.size(), 1U);
    ASSERT_EQ(match->patterns_[0]->atoms_.size(), 3U);
    auto *shortest = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
    ASSERT_TRUE(shortest);
    EXPECT_TRUE(shortest->IsVariable());
    EXPECT_EQ(shortest->type_, EdgeAtom::Type::KSHORTEST);
    EXPECT_EQ(shortest->direction_, EdgeAtom::Direction::OUT);
    EXPECT_TRUE(shortest->upper_bound_);
    EXPECT_TRUE(shortest->lower_bound_);
    EXPECT_FALSE(shortest->limit_);
    EXPECT_EQ(shortest->identifier_->name_, "r");
    EXPECT_FALSE(shortest->filter_lambda_.expression);
    EXPECT_FALSE(shortest->filter_lambda_.inner_edge->user_declared_);
    EXPECT_FALSE(shortest->filter_lambda_.inner_node->user_declared_);
    CheckRWType(query, kRead);
  }

  {
    const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[r *kShortest..]->() RETURN r"));
    ASSERT_TRUE(query);
    ASSERT_TRUE(query->single_query_);
    auto *single_query = query->single_query_;
    ASSERT_EQ(single_query->clauses_.size(), 2U);
    auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
    ASSERT_TRUE(match);
    ASSERT_EQ(match->patterns_.size(), 1U);
    ASSERT_EQ(match->patterns_[0]->atoms_.size(), 3U);
    auto *shortest = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
    ASSERT_TRUE(shortest);
    EXPECT_TRUE(shortest->IsVariable());
    EXPECT_EQ(shortest->type_, EdgeAtom::Type::KSHORTEST);
    EXPECT_EQ(shortest->direction_, EdgeAtom::Direction::OUT);
    EXPECT_FALSE(shortest->upper_bound_);
    EXPECT_FALSE(shortest->lower_bound_);
    EXPECT_EQ(shortest->identifier_->name_, "r");
    EXPECT_FALSE(shortest->filter_lambda_.expression);
    EXPECT_FALSE(shortest->filter_lambda_.inner_edge->user_declared_);
    EXPECT_FALSE(shortest->filter_lambda_.inner_node->user_declared_);
    EXPECT_FALSE(shortest->limit_);
    CheckRWType(query, kRead);
  }
}

TEST_P(CypherMainVisitorTest, MatchKShortestWithLimitReturn) {
  auto &ast_generator = *GetParam();
  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[r:type1|type2 *kShortest|5]->() RETURN r"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 2U);
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  ASSERT_TRUE(match);
  ASSERT_EQ(match->patterns_.size(), 1U);
  ASSERT_EQ(match->patterns_[0]->atoms_.size(), 3U);
  auto *shortest = dynamic_cast<EdgeAtom *>(match->patterns_[0]->atoms_[1]);
  ASSERT_TRUE(shortest);
  EXPECT_TRUE(shortest->IsVariable());
  EXPECT_EQ(shortest->type_, EdgeAtom::Type::KSHORTEST);
  EXPECT_EQ(shortest->direction_, EdgeAtom::Direction::OUT);
  EXPECT_THAT(shortest->edge_types_,
              UnorderedElementsAre(ast_generator.EdgeType("type1"), ast_generator.EdgeType("type2")));
  EXPECT_FALSE(shortest->upper_bound_);
  EXPECT_FALSE(shortest->lower_bound_);
  EXPECT_TRUE(shortest->limit_);
  EXPECT_EQ(shortest->identifier_->name_, "r");
  EXPECT_FALSE(shortest->filter_lambda_.expression);
  EXPECT_FALSE(shortest->filter_lambda_.inner_edge->user_declared_);
  EXPECT_FALSE(shortest->filter_lambda_.inner_node->user_declared_);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, SemanticExceptionOnLimitWithNonKShortest) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("MATCH ()-[r:type1 *bfs|5]->() RETURN r"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("MATCH ()-[r:type1 *wshortest|5]->() RETURN r"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("MATCH ()-[r:type1 *allshortest|5]->() RETURN r"), SemanticException);
}

TEST_P(CypherMainVisitorTest, SemanticExceptionOnUnionTypeMix) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("RETURN 5 as X UNION ALL RETURN 6 AS X UNION RETURN 7 AS X"),
               SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("RETURN 5 as X UNION RETURN 6 AS X UNION ALL RETURN 7 AS X"),
               SemanticException);
}

TEST_P(CypherMainVisitorTest, Union) {
  auto &ast_generator = *GetParam();
  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN 5 AS X, 6 AS Y UNION RETURN 6 AS X, 5 AS Y"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);

  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ASSERT_FALSE(return_clause->body_.all_identifiers);
  ASSERT_EQ(return_clause->body_.order_by.size(), 0U);
  ASSERT_EQ(return_clause->body_.named_expressions.size(), 2U);
  ASSERT_FALSE(return_clause->body_.limit);
  ASSERT_FALSE(return_clause->body_.skip);
  ASSERT_FALSE(return_clause->body_.distinct);

  ASSERT_EQ(query->cypher_unions_.size(), 1);
  auto *cypher_union = query->cypher_unions_.at(0);
  ASSERT_TRUE(cypher_union);
  ASSERT_TRUE(cypher_union->distinct_);
  ASSERT_TRUE(single_query = cypher_union->single_query_);
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ASSERT_FALSE(return_clause->body_.all_identifiers);
  ASSERT_EQ(return_clause->body_.order_by.size(), 0U);
  ASSERT_EQ(return_clause->body_.named_expressions.size(), 2U);
  ASSERT_FALSE(return_clause->body_.limit);
  ASSERT_FALSE(return_clause->body_.skip);
  ASSERT_FALSE(return_clause->body_.distinct);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, UnionAll) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(
      ast_generator.ParseQuery("RETURN 5 AS X UNION ALL RETURN 6 AS X UNION ALL RETURN 7 AS X"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);

  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ASSERT_FALSE(return_clause->body_.all_identifiers);
  ASSERT_EQ(return_clause->body_.order_by.size(), 0U);
  ASSERT_EQ(return_clause->body_.named_expressions.size(), 1U);
  ASSERT_FALSE(return_clause->body_.limit);
  ASSERT_FALSE(return_clause->body_.skip);
  ASSERT_FALSE(return_clause->body_.distinct);

  ASSERT_EQ(query->cypher_unions_.size(), 2);

  auto *cypher_union = query->cypher_unions_.at(0);
  ASSERT_TRUE(cypher_union);
  ASSERT_FALSE(cypher_union->distinct_);
  ASSERT_TRUE(single_query = cypher_union->single_query_);
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ASSERT_FALSE(return_clause->body_.all_identifiers);
  ASSERT_EQ(return_clause->body_.order_by.size(), 0U);
  ASSERT_EQ(return_clause->body_.named_expressions.size(), 1U);
  ASSERT_FALSE(return_clause->body_.limit);
  ASSERT_FALSE(return_clause->body_.skip);
  ASSERT_FALSE(return_clause->body_.distinct);

  cypher_union = query->cypher_unions_.at(1);
  ASSERT_TRUE(cypher_union);
  ASSERT_FALSE(cypher_union->distinct_);
  ASSERT_TRUE(single_query = cypher_union->single_query_);
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
  ASSERT_FALSE(return_clause->body_.all_identifiers);
  ASSERT_EQ(return_clause->body_.order_by.size(), 0U);
  ASSERT_EQ(return_clause->body_.named_expressions.size(), 1U);
  ASSERT_FALSE(return_clause->body_.limit);
  ASSERT_FALSE(return_clause->body_.skip);
  ASSERT_FALSE(return_clause->body_.distinct);
  CheckRWType(query, kRead);
}

void check_auth_query(
    Base *ast_generator, std::string input, AuthQuery::Action action, std::string user, std::vector<std::string> roles,
    std::string user_or_role, std::optional<TypedValue> password, std::vector<AuthQuery::Privilege> privileges,
    std::vector<std::unordered_map<AuthQuery::FineGrainedPrivilege, std::vector<std::string>>> label_privileges,
    std::vector<std::unordered_map<AuthQuery::FineGrainedPrivilege, std::vector<std::string>>> edge_type_privileges,
    std::vector<AuthQuery::LabelMatchingMode> label_matching_modes = {}) {
  auto *auth_query = dynamic_cast<AuthQuery *>(ast_generator->ParseQuery(input));
  ASSERT_TRUE(auth_query);
  EXPECT_EQ(auth_query->action_, action);
  EXPECT_EQ(auth_query->user_, user);
  EXPECT_EQ(auth_query->roles_, roles);
  EXPECT_EQ(auth_query->user_or_role_, user_or_role);
  ASSERT_EQ(static_cast<bool>(auth_query->password_), static_cast<bool>(password));
  if (password) {
    ast_generator->CheckLiteral(auth_query->password_, *password);
  }
  EXPECT_EQ(auth_query->privileges_, privileges);
  EXPECT_EQ(auth_query->label_privileges_, label_privileges);
  EXPECT_EQ(auth_query->edge_type_privileges_, edge_type_privileges);
  EXPECT_EQ(auth_query->label_matching_modes_, label_matching_modes);
}

// TODO(colinbarry) - Passing mainly deduced {} to the massive parameter
// list for check_auth_query is very ugly. Instead, I've added a fluent API
// to make this easier. Rather than introducing too much noise into this PR,
// I'll migrate the testing after this PR is merged.
struct AuthQueryChecker {
  AuthQueryChecker(Base *ast_generator, std::string input, AuthQuery::Action action)
      : ast_generator_(ast_generator), input_(std::move(input)), action_(action) {}

  AuthQueryChecker &WithUser(std::string user) {
    user_ = std::move(user);
    return *this;
  }

  AuthQueryChecker &WithRoles(std::vector<std::string> roles) {
    roles_ = std::move(roles);
    return *this;
  }

  AuthQueryChecker &WithUserOrRole(std::string user_or_role) {
    user_or_role_ = std::move(user_or_role);
    return *this;
  }

  AuthQueryChecker &WithPassword(TypedValue password) {
    password_ = std::move(password);
    return *this;
  }

  AuthQueryChecker &WithPrivileges(std::vector<AuthQuery::Privilege> privileges) {
    privileges_ = std::move(privileges);
    return *this;
  }

  AuthQueryChecker &WithLabelPrivileges(
      std::vector<std::unordered_map<AuthQuery::FineGrainedPrivilege, std::vector<std::string>>> label_privileges) {
    label_privileges_ = std::move(label_privileges);
    return *this;
  }

  AuthQueryChecker &WithEdgeTypePrivileges(
      std::vector<std::unordered_map<AuthQuery::FineGrainedPrivilege, std::vector<std::string>>> edge_type_privileges) {
    edge_type_privileges_ = std::move(edge_type_privileges);
    return *this;
  }

  AuthQueryChecker &WithLabelMatchingModes(std::vector<AuthQuery::LabelMatchingMode> modes) {
    label_matching_modes_ = std::move(modes);
    return *this;
  }

  AuthQueryChecker &WithDatabases(std::unordered_set<std::string> databases) {
    role_databases_ = std::move(databases);
    return *this;
  }

  AuthQueryChecker &WithPropertyPermissions(std::vector<std::string> property_permissions) {
    property_permissions_ = std::move(property_permissions);
    return *this;
  }

  AuthQueryChecker &WithPropertyEntityNames(std::vector<std::string> names) {
    property_entity_names_ = std::move(names);
    return *this;
  }

  AuthQueryChecker &WithPropertyEntityKind(AuthQuery::PropertyEntityKind v) {
    property_entity_kind_ = v;
    return *this;
  }

  AuthQueryChecker &WithPropertyMatchingMode(AuthQuery::LabelMatchingMode m) {
    property_matching_mode_ = m;
    return *this;
  }

  AuthQueryChecker &WithPropertyPermissionTypes(AuthQuery::PropertyPermissionType types) {
    property_permission_types_ = types;
    return *this;
  }

  void Check() const {
    auto *q = dynamic_cast<AuthQuery *>(ast_generator_->ParseQuery(input_));
    ASSERT_TRUE(q);
    EXPECT_EQ(q->action_, action_);
    EXPECT_EQ(q->user_, user_);
    EXPECT_EQ(q->roles_, roles_);
    EXPECT_EQ(q->user_or_role_, user_or_role_);
    ASSERT_EQ(static_cast<bool>(q->password_), static_cast<bool>(password_));
    if (password_) {
      ast_generator_->CheckLiteral(q->password_, *password_);
    }
    EXPECT_EQ(q->privileges_, privileges_);
    EXPECT_EQ(q->label_privileges_, label_privileges_);
    EXPECT_EQ(q->edge_type_privileges_, edge_type_privileges_);
    EXPECT_EQ(q->label_matching_modes_, label_matching_modes_);
    if (role_databases_) {
      EXPECT_EQ(q->role_databases_, *role_databases_);
    }
    EXPECT_EQ(q->property_permissions_, property_permissions_);
    EXPECT_EQ(q->property_entity_names_, property_entity_names_);
    EXPECT_EQ(q->property_entity_kind_, property_entity_kind_);
    EXPECT_EQ(q->property_matching_mode_, property_matching_mode_);
    EXPECT_EQ(q->property_permission_types_, property_permission_types_);
  }

 private:
  Base *ast_generator_;
  std::string input_;
  AuthQuery::Action action_;
  std::string user_;
  std::vector<std::string> roles_;
  std::string user_or_role_;
  std::optional<TypedValue> password_;
  std::vector<AuthQuery::Privilege> privileges_;
  std::vector<std::unordered_map<AuthQuery::FineGrainedPrivilege, std::vector<std::string>>> label_privileges_;
  std::vector<std::unordered_map<AuthQuery::FineGrainedPrivilege, std::vector<std::string>>> edge_type_privileges_;
  std::vector<AuthQuery::LabelMatchingMode> label_matching_modes_;
  std::optional<std::unordered_set<std::string>> role_databases_;
  std::vector<std::string> property_permissions_;
  std::vector<std::string> property_entity_names_;
  AuthQuery::PropertyEntityKind property_entity_kind_{AuthQuery::PropertyEntityKind::NODE};
  AuthQuery::LabelMatchingMode property_matching_mode_{AuthQuery::LabelMatchingMode::ANY};
  AuthQuery::PropertyPermissionType property_permission_types_{AuthQuery::PropertyPermissionType::NONE};
};

TEST_P(CypherMainVisitorTest, UserOrRoleName) {
  auto &ast_generator = *GetParam();
  check_auth_query(
      &ast_generator, "CREATE ROLE `user`", AuthQuery::Action::CREATE_ROLE, "", {"user"}, "", {}, {}, {}, {});
  check_auth_query(
      &ast_generator, "CREATE ROLE us___er", AuthQuery::Action::CREATE_ROLE, "", {"us___er"}, "", {}, {}, {}, {});
  check_auth_query(
      &ast_generator, "CREATE ROLE `us+er`", AuthQuery::Action::CREATE_ROLE, "", {"us+er"}, "", {}, {}, {}, {});
  check_auth_query(
      &ast_generator, "CREATE ROLE `us|er`", AuthQuery::Action::CREATE_ROLE, "", {"us|er"}, "", {}, {}, {}, {});
  check_auth_query(
      &ast_generator, "CREATE ROLE `us er`", AuthQuery::Action::CREATE_ROLE, "", {"us er"}, "", {}, {}, {}, {});
}

TEST_P(CypherMainVisitorTest, CreateRole) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("CREATE ROLE"), SyntaxException);
  check_auth_query(
      &ast_generator, "CREATE ROLE rola", AuthQuery::Action::CREATE_ROLE, "", {"rola"}, "", {}, {}, {}, {});
  ASSERT_THROW(ast_generator.ParseQuery("CREATE ROLE lagano rolamo"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, DropRole) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("DROP ROLE"), SyntaxException);
  check_auth_query(&ast_generator, "DROP ROLE rola", AuthQuery::Action::DROP_ROLE, "", {"rola"}, "", {}, {}, {}, {});
  ASSERT_THROW(ast_generator.ParseQuery("DROP ROLE lagano rolamo"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, ShowRoles) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("SHOW ROLES ROLES"), SyntaxException);
  check_auth_query(&ast_generator, "SHOW ROLES", AuthQuery::Action::SHOW_ROLES, "", {}, "", {}, {}, {}, {});
}

TEST_P(CypherMainVisitorTest, CreateUser) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("CREATE USER"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("CREATE USER 123"), SyntaxException);
  check_auth_query(&ast_generator, "CREATE USER user", AuthQuery::Action::CREATE_USER, "user", {}, "", {}, {}, {}, {});
  check_auth_query(&ast_generator,
                   "CREATE USER user IDENTIFIED BY 'password'",
                   AuthQuery::Action::CREATE_USER,
                   "user",
                   {},
                   "",
                   TypedValue("password"),
                   {},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "CREATE USER user IDENTIFIED BY ''",
                   AuthQuery::Action::CREATE_USER,
                   "user",
                   {},
                   "",
                   TypedValue(""),
                   {},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "CREATE USER user IDENTIFIED BY null",
                   AuthQuery::Action::CREATE_USER,
                   "user",
                   {},
                   "",
                   TypedValue(),
                   {},
                   {},
                   {});
  ASSERT_THROW(ast_generator.ParseQuery("CRATE USER user IDENTIFIED BY password"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("CREATE USER user IDENTIFIED BY 5"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("CREATE USER user IDENTIFIED BY "), SyntaxException);
}

TEST_P(CypherMainVisitorTest, SetPassword) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("SET PASSWORD FOR"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("SET PASSWORD FOR user "), SyntaxException);
  check_auth_query(&ast_generator,
                   "SET PASSWORD FOR user TO null",
                   AuthQuery::Action::SET_PASSWORD,
                   "user",
                   {},
                   "",
                   TypedValue(),
                   {},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "SET PASSWORD FOR user TO 'password'",
                   AuthQuery::Action::SET_PASSWORD,
                   "user",
                   {},
                   "",
                   TypedValue("password"),
                   {},
                   {},
                   {});
  ASSERT_THROW(ast_generator.ParseQuery("SET PASSWORD FOR user To 5"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, DropUser) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("DROP USER"), SyntaxException);
  check_auth_query(&ast_generator, "DROP USER user", AuthQuery::Action::DROP_USER, "user", {}, "", {}, {}, {}, {});
  ASSERT_THROW(ast_generator.ParseQuery("DROP USER lagano rolamo"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, ShowCurrentUser) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("SHOW CURRENT USERNAME"), SyntaxException);
  check_auth_query(
      &ast_generator, "SHOW CURRENT USER", AuthQuery::Action::SHOW_CURRENT_USER, "", {}, "", {}, {}, {}, {});
}

TEST_P(CypherMainVisitorTest, ShowCurrentRole) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("SHOW CURRENT ROLENAME"), SyntaxException);
  check_auth_query(
      &ast_generator, "SHOW CURRENT ROLE", AuthQuery::Action::SHOW_CURRENT_ROLE, "", {}, "", {}, {}, {}, {});
  check_auth_query(
      &ast_generator, "SHOW CURRENT ROLES", AuthQuery::Action::SHOW_CURRENT_ROLE, "", {}, "", {}, {}, {}, {});
}

TEST_P(CypherMainVisitorTest, ShowUsers) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("SHOW USERS ROLES"), SyntaxException);
  check_auth_query(&ast_generator, "SHOW USERS", AuthQuery::Action::SHOW_USERS, "", {}, "", {}, {}, {}, {});
}

TEST_P(CypherMainVisitorTest, SetRole) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("SET ROLE"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("SET ROLE user"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("SET ROLE FOR user"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("SET ROLE FOR user TO"), SyntaxException);

  // Single role tests (backward compatibility)
  check_auth_query(
      &ast_generator, "SET ROLE FOR user TO role", AuthQuery::Action::SET_ROLE, "user", {"role"}, "", {}, {}, {}, {});
  check_auth_query(&ast_generator,
                   "SET ROLE FOR USER user TO role",
                   AuthQuery::Action::SET_ROLE,
                   "user",
                   {"role"},
                   "",
                   {},
                   {},
                   {},
                   {});
  check_auth_query(
      &ast_generator, "SET ROLE FOR user TO null", AuthQuery::Action::SET_ROLE, "user", {"null"}, "", {}, {}, {}, {});

  // Multiple roles tests
  check_auth_query(&ast_generator,
                   "SET ROLE FOR user TO role1, role2",
                   AuthQuery::Action::SET_ROLE,
                   "user",
                   {"role1", "role2"},
                   "",
                   {},
                   {},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "SET ROLE FOR user TO admin, moderator, reader",
                   AuthQuery::Action::SET_ROLE,
                   "user",
                   {"admin", "moderator", "reader"},
                   "",
                   {},
                   {},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "SET ROLE FOR user TO role1, role2, role3, role4",
                   AuthQuery::Action::SET_ROLE,
                   "user",
                   {"role1", "role2", "role3", "role4"},
                   "",
                   {},
                   {},
                   {},
                   {});

  // Edge cases with special characters in role names
  check_auth_query(&ast_generator,
                   "SET ROLE FOR user TO `role-with-dash`, `role_with_underscore`",
                   AuthQuery::Action::SET_ROLE,
                   "user",
                   {"role-with-dash", "role_with_underscore"},
                   "",
                   {},
                   {},
                   {},
                   {});

  // Test with quoted role names
  check_auth_query(&ast_generator,
                   "SET ROLE FOR user TO `admin role`, `moderator role`",
                   AuthQuery::Action::SET_ROLE,
                   "user",
                   {"admin role", "moderator role"},
                   "",
                   {},
                   {},
                   {},
                   {});
}

TEST_P(CypherMainVisitorTest, ClearRole) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("CLEAR ROLE"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("CLEAR ROLE user"), SyntaxException);

  AuthQueryChecker(&ast_generator, "CLEAR ROLE FOR user", AuthQuery::Action::CLEAR_ROLE).WithUser("user").Check();
  AuthQueryChecker(&ast_generator, "CLEAR ROLES FOR user", AuthQuery::Action::CLEAR_ROLE).WithUser("user").Check();
  AuthQueryChecker(&ast_generator, "CLEAR ROLE FOR USER user", AuthQuery::Action::CLEAR_ROLE).WithUser("user").Check();

  AuthQueryChecker(&ast_generator, "CLEAR ROLE FOR user ON db1", AuthQuery::Action::CLEAR_ROLE)
      .WithUser("user")
      .WithDatabases({"db1"})
      .Check();
  AuthQueryChecker(&ast_generator, "CLEAR ROLE FOR user ON db1, db2", AuthQuery::Action::CLEAR_ROLE)
      .WithUser("user")
      .WithDatabases({"db1", "db2"})
      .Check();
}

TEST_P(CypherMainVisitorTest, GrantRole) {
  auto &ast_generator = *GetParam();

  ASSERT_THROW(ast_generator.ParseQuery("GRANT ROLE"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT ROLE TO user"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT ROLE admin"), SyntaxException);

  AuthQueryChecker(&ast_generator, "GRANT ROLE admin TO USER user", AuthQuery::Action::GRANT_ROLE)
      .WithUser("user")
      .WithRoles({"admin"})
      .Check();
  AuthQueryChecker(&ast_generator, "GRANT ROLE admin TO user", AuthQuery::Action::GRANT_ROLE)
      .WithUser("user")
      .WithRoles({"admin"})
      .Check();
  AuthQueryChecker(&ast_generator, "GRANT ROLES admin TO user", AuthQuery::Action::GRANT_ROLE)
      .WithUser("user")
      .WithRoles({"admin"})
      .Check();
  AuthQueryChecker(&ast_generator, "GRANT ROLE admin, reader TO user", AuthQuery::Action::GRANT_ROLE)
      .WithUser("user")
      .WithRoles({"admin", "reader"})
      .Check();
  AuthQueryChecker(&ast_generator, "GRANT ROLE admin TO user ON db1", AuthQuery::Action::GRANT_ROLE)
      .WithUser("user")
      .WithRoles({"admin"})
      .WithDatabases({"db1"})
      .Check();
  AuthQueryChecker(&ast_generator, "GRANT ROLE admin, reader TO user ON db1, db2", AuthQuery::Action::GRANT_ROLE)
      .WithUser("user")
      .WithRoles({"admin", "reader"})
      .WithDatabases({"db1", "db2"})
      .Check();
}

TEST_P(CypherMainVisitorTest, RevokeRole) {
  auto &ast_generator = *GetParam();

  ASSERT_THROW(ast_generator.ParseQuery("REVOKE ROLE"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("REVOKE ROLE FROM user"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("REVOKE ROLE admin"), SyntaxException);

  AuthQueryChecker(&ast_generator, "REVOKE ROLE admin FROM USER user", AuthQuery::Action::REVOKE_ROLE)
      .WithUser("user")
      .WithRoles({"admin"})
      .Check();
  AuthQueryChecker(&ast_generator, "REVOKE ROLE admin FROM user", AuthQuery::Action::REVOKE_ROLE)
      .WithUser("user")
      .WithRoles({"admin"})
      .Check();
  AuthQueryChecker(&ast_generator, "REVOKE ROLES admin FROM user", AuthQuery::Action::REVOKE_ROLE)
      .WithUser("user")
      .WithRoles({"admin"})
      .Check();
  AuthQueryChecker(&ast_generator, "REVOKE ROLE admin, reader FROM user", AuthQuery::Action::REVOKE_ROLE)
      .WithUser("user")
      .WithRoles({"admin", "reader"})
      .Check();
  AuthQueryChecker(&ast_generator, "REVOKE ROLE admin FROM user ON db1", AuthQuery::Action::REVOKE_ROLE)
      .WithUser("user")
      .WithRoles({"admin"})
      .WithDatabases({"db1"})
      .Check();
  AuthQueryChecker(&ast_generator, "REVOKE ROLE admin, reader FROM user ON db1, db2", AuthQuery::Action::REVOKE_ROLE)
      .WithUser("user")
      .WithRoles({"admin", "reader"})
      .WithDatabases({"db1", "db2"})
      .Check();
}

TEST_P(CypherMainVisitorTest, GrantPrivilege) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("GRANT"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT TO user"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT BLABLA TO user"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT MATCH, TO user"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT MATCH, BLABLA TO user"), SyntaxException);
  check_auth_query(&ast_generator,
                   "GRANT MATCH TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::MATCH},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT MATCH, AUTH TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::MATCH, AuthQuery::Privilege::AUTH},
                   {},
                   {});
  // Verify that all privileges are correctly visited.
  check_auth_query(&ast_generator,
                   "GRANT CREATE TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::CREATE},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT DELETE TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::DELETE},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT MERGE TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::MERGE},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT SET TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::SET},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT REMOVE TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::REMOVE},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT INDEX TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::INDEX},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT STATS TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::STATS},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT AUTH TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::AUTH},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT CONSTRAINT TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::CONSTRAINT},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT DUMP TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::DUMP},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT REPLICATION TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::REPLICATION},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT DURABILITY TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::DURABILITY},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT READ_FILE TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::READ_FILE},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT FREE_MEMORY TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::FREE_MEMORY},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT TRIGGER TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::TRIGGER},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT CONFIG TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::CONFIG},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT STREAM TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::STREAM},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT WEBSOCKET TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::WEBSOCKET},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT MODULE_READ TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::MODULE_READ},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT MODULE_WRITE TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::MODULE_WRITE},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT PARALLEL_EXECUTION TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::PARALLEL_EXECUTION},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT SERVER_SIDE_PARAMETERS TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::SERVER_SIDE_PARAMETERS},
                   {},
                   {});

  std::vector<std::unordered_map<AuthQuery::FineGrainedPrivilege, std::vector<std::string>>> label_privileges{};
  std::vector<std::unordered_map<AuthQuery::FineGrainedPrivilege, std::vector<std::string>>> edge_type_privileges{};

  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::READ}, {{"*"}}}});
  check_auth_query(&ast_generator,
                   "GRANT READ ON NODES CONTAINING LABELS * TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::UPDATE}, {{"*"}}}});
  check_auth_query(&ast_generator,
                   "GRANT UPDATE ON NODES CONTAINING LABELS * TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::CREATE}, {{"*"}}}});
  check_auth_query(&ast_generator,
                   "GRANT CREATE ON NODES CONTAINING LABELS * TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::DELETE}, {{"*"}}}});
  check_auth_query(&ast_generator,
                   "GRANT DELETE ON NODES CONTAINING LABELS * TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::READ}, {{"Label1"}, {"Label2"}}}});
  check_auth_query(&ast_generator,
                   "GRANT READ ON NODES CONTAINING LABELS :Label1, :Label2 TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::UPDATE}, {{"Label1"}, {"Label2"}}}});
  check_auth_query(&ast_generator,
                   "GRANT UPDATE ON NODES CONTAINING LABELS :Label1, :Label2 TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::CREATE}, {{"Label1"}, {"Label2"}}}});
  check_auth_query(&ast_generator,
                   "GRANT CREATE ON NODES CONTAINING LABELS :Label1, :Label2 TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::DELETE}, {{"Label1"}, {"Label2"}}}});
  check_auth_query(&ast_generator,
                   "GRANT DELETE ON NODES CONTAINING LABELS :Label1, :Label2 TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::READ}, {{"Label1"}, {"Label2"}}}});
  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::UPDATE}, {{"Label3"}}}});
  check_auth_query(
      &ast_generator,
      "GRANT READ ON NODES CONTAINING LABELS :Label1, :Label2, UPDATE ON NODES CONTAINING LABELS :Label3 TO user",
      AuthQuery::Action::GRANT_PRIVILEGE,
      "",
      {},
      "user",
      {},
      {},
      label_privileges,
      {},
      {AuthQuery::LabelMatchingMode::ANY, AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::READ}, {{"Label1"}, {"Label2"}}}});
  edge_type_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::READ}, {{"Edge1"}}}});
  check_auth_query(&ast_generator,
                   "GRANT READ ON NODES CONTAINING LABELS :Label1, :Label2, READ ON EDGES OF TYPE :Edge1 TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   edge_type_privileges,
                   {AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();
  edge_type_privileges.clear();

  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::CREATE}, {{"Label1"}, {"Label2"}}}});
  edge_type_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::READ}, {{"Edge1"}}}});
  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::UPDATE}, {{"Label3"}, {"Label4"}}}});
  edge_type_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::DELETE}, {{"Edge2"}}}});
  check_auth_query(&ast_generator,
                   R"(GRANT CREATE ON NODES CONTAINING LABELS :Label1, :Label2 MATCHING EXACTLY,
                          READ ON EDGES OF TYPE :Edge1,
                          UPDATE ON NODES CONTAINING LABELS :Label3, :Label4  MATCHING ANY,
                          DELETE ON EDGES OF TYPE :Edge2 TO user)",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   edge_type_privileges,
                   {AuthQuery::LabelMatchingMode::EXACTLY, AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();
  edge_type_privileges.clear();

  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::READ}, {{"Label1"}, {"Label2"}}}});
  check_auth_query(&ast_generator,
                   "GRANT READ ON NODES CONTAINING LABELS :Label1, :Label2 MATCHING ANY TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::READ}, {{"Label1"}, {"Label2"}}}});
  check_auth_query(&ast_generator,
                   "GRANT READ ON NODES CONTAINING LABELS :Label1, :Label2 MATCHING EXACTLY TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::EXACTLY});
  label_privileges.clear();

  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::READ}, {{"Label1"}}}});
  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::UPDATE}, {{"Label2"}, {"Label3"}}}});
  check_auth_query(&ast_generator,
                   "GRANT READ ON NODES CONTAINING LABELS :Label1 MATCHING ANY, UPDATE ON NODES CONTAINING LABELS "
                   ":Label2, :Label3 MATCHING EXACTLY TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY, AuthQuery::LabelMatchingMode::EXACTLY});
  label_privileges.clear();

  ASSERT_THROW(ast_generator.ParseQuery("GRANT READ ON NODES CONTAINING LABELS * MATCHING ANY TO user"),
               SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT READ ON NODES CONTAINING LABELS * MATCHING EXACTLY TO user"),
               SemanticException);

  ASSERT_THROW(ast_generator.ParseQuery("GRANT READ ON EDGES OF TYPE :Edge1 MATCHING ANY TO user"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT READ ON EDGES OF TYPE :Edge1 MATCHING EXACTLY TO user"),
               SyntaxException);

  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::READ}, {{"Label1"}}}});
  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::CREATE}, {{"Label1"}}}});
  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::UPDATE}, {{"Label1"}}}});
  check_auth_query(
      &ast_generator,
      "GRANT READ, CREATE, UPDATE ON NODES CONTAINING LABELS :Label1 TO user",
      AuthQuery::Action::GRANT_PRIVILEGE,
      "",
      {},
      "user",
      {},
      {},
      label_privileges,
      {},
      {AuthQuery::LabelMatchingMode::ANY, AuthQuery::LabelMatchingMode::ANY, AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::READ}, {{"Label1"}, {"Label2"}}}});
  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::DELETE}, {{"Label1"}, {"Label2"}}}});
  check_auth_query(&ast_generator,
                   "GRANT READ, DELETE ON NODES CONTAINING LABELS :Label1, :Label2 MATCHING EXACTLY TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::EXACTLY, AuthQuery::LabelMatchingMode::EXACTLY});
  label_privileges.clear();

  edge_type_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::READ}, {{"Edge1"}}}});
  edge_type_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::CREATE}, {{"Edge1"}}}});
  check_auth_query(&ast_generator,
                   "GRANT READ, CREATE ON EDGES OF TYPE :Edge1 TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   {},
                   edge_type_privileges,
                   {});
  edge_type_privileges.clear();

  ASSERT_THROW(ast_generator.ParseQuery("GRANT READ, READ ON NODES CONTAINING LABELS :Label1 TO user"),
               SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT CREATE, UPDATE, CREATE ON NODES CONTAINING LABELS :Label1 TO user"),
               SemanticException);

  ASSERT_THROW(ast_generator.ParseQuery("GRANT *, READ ON NODES CONTAINING LABELS :Label1 TO user"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT READ, * ON NODES CONTAINING LABELS :Label1 TO user"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT CREATE, UPDATE, * ON NODES CONTAINING LABELS :Label1 TO user"),
               SemanticException);

  // UPDATE cannot be combined with its component permissions
  ASSERT_THROW(ast_generator.ParseQuery("GRANT UPDATE, SET LABEL ON NODES CONTAINING LABELS :Label1 TO user"),
               SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT SET LABEL, UPDATE ON NODES CONTAINING LABELS :Label1 TO user"),
               SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT UPDATE, REMOVE LABEL ON NODES CONTAINING LABELS :Label1 TO user"),
               SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT UPDATE, SET PROPERTY ON NODES CONTAINING LABELS :Label1 TO user"),
               SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT UPDATE, DELETE EDGE ON NODES CONTAINING LABELS :Label1 TO user"),
               SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT UPDATE, CREATE EDGE ON NODES CONTAINING LABELS :Label1 TO user"),
               SemanticException);

  // SET LABEL, REMOVE LABEL, DELETE EDGE, CREATE EDGE not applicable to edges
  ASSERT_THROW(ast_generator.ParseQuery("GRANT SET LABEL ON EDGES OF TYPE :KNOWS TO user"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT REMOVE LABEL ON EDGES OF TYPE :KNOWS TO user"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT DELETE EDGE ON EDGES OF TYPE :KNOWS TO user"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT CREATE EDGE ON EDGES OF TYPE :KNOWS TO user"), SemanticException);

  label_privileges.clear();
  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::SET_LABEL}, {{"*"}}}});
  check_auth_query(&ast_generator,
                   "GRANT SET LABEL ON NODES CONTAINING LABELS * TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY});

  label_privileges.clear();
  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::REMOVE_LABEL}, {{"Label1"}}}});
  check_auth_query(&ast_generator,
                   "GRANT REMOVE LABEL ON NODES CONTAINING LABELS :Label1 TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY});

  label_privileges.clear();
  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::SET_PROPERTY}, {{"*"}}}});
  check_auth_query(&ast_generator,
                   "GRANT SET PROPERTY ON NODES CONTAINING LABELS * TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY});

  edge_type_privileges.clear();
  edge_type_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::SET_PROPERTY}, {{"KNOWS"}}}});
  check_auth_query(&ast_generator,
                   "GRANT SET PROPERTY ON EDGES OF TYPE :KNOWS TO user",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   {},
                   edge_type_privileges,
                   {});

  label_privileges.clear();
  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::READ}, {{"Person"}}}});
  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::SET_LABEL}, {{"Person"}}}});
  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::SET_PROPERTY}, {{"Person"}}}});
  check_auth_query(
      &ast_generator,
      "GRANT READ, SET LABEL, SET PROPERTY ON NODES CONTAINING LABELS :Person TO user",
      AuthQuery::Action::GRANT_PRIVILEGE,
      "",
      {},
      "user",
      {},
      {},
      label_privileges,
      {},
      {AuthQuery::LabelMatchingMode::ANY, AuthQuery::LabelMatchingMode::ANY, AuthQuery::LabelMatchingMode::ANY});
}

TEST_P(CypherMainVisitorTest, DenyPrivilege) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("DENY"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("DENY TO user"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("DENY BLABLA TO user"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("DENY MATCH, TO user"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("DENY MATCH, BLABLA TO user"), SyntaxException);
  check_auth_query(&ast_generator,
                   "DENY MATCH TO user",
                   AuthQuery::Action::DENY_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::MATCH},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "DENY MATCH, AUTH TO user",
                   AuthQuery::Action::DENY_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::MATCH, AuthQuery::Privilege::AUTH},
                   {},
                   {});
  // Verify that all privileges are correctly visited.
  check_auth_query(&ast_generator,
                   "DENY CREATE TO user",
                   AuthQuery::Action::DENY_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::CREATE},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "DENY DELETE TO user",
                   AuthQuery::Action::DENY_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::DELETE},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "DENY MERGE TO user",
                   AuthQuery::Action::DENY_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::MERGE},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "DENY SET TO user",
                   AuthQuery::Action::DENY_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::SET},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "DENY REMOVE TO user",
                   AuthQuery::Action::DENY_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::REMOVE},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "DENY INDEX TO user",
                   AuthQuery::Action::DENY_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::INDEX},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "DENY STATS TO user",
                   AuthQuery::Action::DENY_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::STATS},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "DENY AUTH TO user",
                   AuthQuery::Action::DENY_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::AUTH},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "DENY CONSTRAINT TO user",
                   AuthQuery::Action::DENY_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::CONSTRAINT},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "DENY DUMP TO user",
                   AuthQuery::Action::DENY_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::DUMP},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "DENY WEBSOCKET TO user",
                   AuthQuery::Action::DENY_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::WEBSOCKET},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "DENY MODULE_READ TO user",
                   AuthQuery::Action::DENY_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::MODULE_READ},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "DENY MODULE_WRITE TO user",
                   AuthQuery::Action::DENY_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::MODULE_WRITE},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "DENY PARALLEL_EXECUTION TO user",
                   AuthQuery::Action::DENY_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::PARALLEL_EXECUTION},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "DENY SERVER_SIDE_PARAMETERS TO user",
                   AuthQuery::Action::DENY_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::SERVER_SIDE_PARAMETERS},
                   {},
                   {});
}

TEST_P(CypherMainVisitorTest, DenyDatabase) {
  auto &ast_generator = *GetParam();
  for (auto const [query, deprecated] :
       {std::pair{"DENY DATABASE db1 TO alice", false}, std::pair{"DENY DATABASE db1 FROM alice", true}}) {
    auto *auth_query = dynamic_cast<AuthQuery *>(ast_generator.ParseQuery(query));
    ASSERT_TRUE(auth_query) << query;
    EXPECT_EQ(auth_query->action_, AuthQuery::Action::DENY_DATABASE_FROM_USER);
    EXPECT_EQ(auth_query->database_, "db1");
    EXPECT_EQ(auth_query->user_or_role_, "alice");
    EXPECT_EQ(auth_query->uses_deprecated_deny_database_from_, deprecated) << query;
  }
}

TEST_P(CypherMainVisitorTest, RevokePrivilege) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("REVOKE"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("REVOKE FROM user"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("REVOKE BLABLA FROM user"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("REVOKE MATCH, FROM user"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("REVOKE MATCH, BLABLA FROM user"), SyntaxException);
  check_auth_query(&ast_generator,
                   "REVOKE MATCH FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::MATCH},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "REVOKE MATCH, AUTH FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::MATCH, AuthQuery::Privilege::AUTH},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "REVOKE ALL PRIVILEGES FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   kPrivilegesAll,
                   {},
                   {});
  // Verify that all privileges are correctly visited.
  check_auth_query(&ast_generator,
                   "REVOKE CREATE FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::CREATE},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "REVOKE DELETE FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::DELETE},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "REVOKE MERGE FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::MERGE},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "REVOKE SET FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::SET},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "REVOKE REMOVE FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::REMOVE},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "REVOKE INDEX FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::INDEX},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "REVOKE STATS FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::STATS},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "REVOKE AUTH FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::AUTH},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "REVOKE CONSTRAINT FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::CONSTRAINT},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "REVOKE DUMP FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::DUMP},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "REVOKE WEBSOCKET FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::WEBSOCKET},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "REVOKE MODULE_READ FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::MODULE_READ},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "REVOKE MODULE_WRITE FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::MODULE_WRITE},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "REVOKE PARALLEL_EXECUTION FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::PARALLEL_EXECUTION},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "REVOKE SERVER_SIDE_PARAMETERS FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {AuthQuery::Privilege::SERVER_SIDE_PARAMETERS},
                   {},
                   {});

  std::vector<std::unordered_map<AuthQuery::FineGrainedPrivilege, std::vector<std::string>>> label_privileges{};
  std::vector<std::unordered_map<AuthQuery::FineGrainedPrivilege, std::vector<std::string>>> edge_type_privileges{};

  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::CREATE, {"*"}}});
  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::DELETE, {"*"}}});
  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::UPDATE, {"*"}}});
  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::READ, {"*"}}});
  check_auth_query(&ast_generator,
                   "REVOKE * ON NODES CONTAINING LABELS * FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY,
                    AuthQuery::LabelMatchingMode::ANY,
                    AuthQuery::LabelMatchingMode::ANY,
                    AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::CREATE, {"Label1", "Label2"}}});
  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::DELETE, {"Label1", "Label2"}}});
  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::UPDATE, {"Label1", "Label2"}}});
  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::READ, {"Label1", "Label2"}}});
  check_auth_query(&ast_generator,
                   "REVOKE * ON NODES CONTAINING LABELS :Label1, :Label2 FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY,
                    AuthQuery::LabelMatchingMode::ANY,
                    AuthQuery::LabelMatchingMode::ANY,
                    AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  edge_type_privileges.push_back({{AuthQuery::FineGrainedPrivilege::CREATE, {"Edge1"}}});
  edge_type_privileges.push_back({{AuthQuery::FineGrainedPrivilege::DELETE, {"Edge1"}}});
  edge_type_privileges.push_back({{AuthQuery::FineGrainedPrivilege::UPDATE, {"Edge1"}}});
  edge_type_privileges.push_back({{AuthQuery::FineGrainedPrivilege::READ, {"Edge1"}}});
  check_auth_query(&ast_generator,
                   "REVOKE * ON EDGES OF TYPE :Edge1 FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   {},
                   edge_type_privileges);
  edge_type_privileges.clear();

  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::CREATE, {"Label1", "Label2"}}});
  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::DELETE, {"Label1", "Label2"}}});
  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::UPDATE, {"Label1", "Label2"}}});
  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::READ, {"Label1", "Label2"}}});
  edge_type_privileges.push_back({{AuthQuery::FineGrainedPrivilege::CREATE, {"Edge1"}}});
  edge_type_privileges.push_back({{AuthQuery::FineGrainedPrivilege::DELETE, {"Edge1"}}});
  edge_type_privileges.push_back({{AuthQuery::FineGrainedPrivilege::UPDATE, {"Edge1"}}});
  edge_type_privileges.push_back({{AuthQuery::FineGrainedPrivilege::READ, {"Edge1"}}});
  check_auth_query(&ast_generator,
                   "REVOKE * ON NODES CONTAINING LABELS :Label1, :Label2, * ON EDGES OF TYPE :Edge1 FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   edge_type_privileges,
                   {AuthQuery::LabelMatchingMode::ANY,
                    AuthQuery::LabelMatchingMode::ANY,
                    AuthQuery::LabelMatchingMode::ANY,
                    AuthQuery::LabelMatchingMode::ANY});
  edge_type_privileges.clear();
  label_privileges.clear();

  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::CREATE, {"Label1", "Label2"}}});
  check_auth_query(&ast_generator,
                   "REVOKE CREATE ON NODES CONTAINING LABELS :Label1, :Label2 FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::READ, {"Label1", "Label2"}}});
  check_auth_query(&ast_generator,
                   "REVOKE READ ON NODES CONTAINING LABELS :Label1, :Label2 FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::UPDATE, {"Label1", "Label2"}}});
  check_auth_query(&ast_generator,
                   "REVOKE UPDATE ON NODES CONTAINING LABELS :Label1, :Label2 FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::DELETE, {"Label1", "Label2"}}});
  check_auth_query(&ast_generator,
                   "REVOKE DELETE ON NODES CONTAINING LABELS :Label1, :Label2 FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  edge_type_privileges.push_back({{AuthQuery::FineGrainedPrivilege::CREATE, {"Edge1"}}});
  check_auth_query(&ast_generator,
                   "REVOKE CREATE ON EDGES OF TYPE :Edge1 FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   {},
                   edge_type_privileges);
  edge_type_privileges.clear();

  edge_type_privileges.push_back({{AuthQuery::FineGrainedPrivilege::READ, {"Edge1"}}});
  check_auth_query(&ast_generator,
                   "REVOKE READ ON EDGES OF TYPE :Edge1 FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   {},
                   edge_type_privileges);
  edge_type_privileges.clear();

  edge_type_privileges.push_back({{AuthQuery::FineGrainedPrivilege::UPDATE, {"Edge1"}}});
  check_auth_query(&ast_generator,
                   "REVOKE UPDATE ON EDGES OF TYPE :Edge1 FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   {},
                   edge_type_privileges);
  edge_type_privileges.clear();

  edge_type_privileges.push_back({{AuthQuery::FineGrainedPrivilege::DELETE, {"Edge1"}}});
  check_auth_query(&ast_generator,
                   "REVOKE DELETE ON EDGES OF TYPE :Edge1 FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   {},
                   edge_type_privileges);
  edge_type_privileges.clear();

  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::CREATE, {"Label1", "Label2"}}});
  check_auth_query(&ast_generator,
                   "REVOKE CREATE ON NODES CONTAINING LABELS :Label1, :Label2 MATCHING ANY FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::CREATE, {"Label1", "Label2"}}});
  check_auth_query(&ast_generator,
                   "REVOKE CREATE ON NODES CONTAINING LABELS :Label1, :Label2 MATCHING EXACTLY FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   label_privileges,
                   {},
                   {AuthQuery::LabelMatchingMode::EXACTLY});
  label_privileges.clear();

  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::CREATE, {"Label1", "Label2"}}});
  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::READ, {"Label3", "Label4"}}});
  label_privileges.push_back({{AuthQuery::FineGrainedPrivilege::UPDATE, {"Label5", "Label6"}}});
  check_auth_query(
      &ast_generator,
      R"(REVOKE CREATE ON NODES CONTAINING LABELS :Label1, :Label2 MATCHING ANY,
                                             READ ON NODES CONTAINING LABELS :Label3, :Label4 MATCHING EXACTLY,
                                             UPDATE ON NODES CONTAINING LABELS :Label5, :Label6 MATCHING ANY FROM user)",
      AuthQuery::Action::REVOKE_PRIVILEGE,
      "",
      {},
      "user",
      {},
      {},
      label_privileges,
      {},
      {AuthQuery::LabelMatchingMode::ANY, AuthQuery::LabelMatchingMode::EXACTLY, AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  ASSERT_THROW(ast_generator.ParseQuery("REVOKE CREATE ON EDGES OF TYPE :Edge1 MATCHING ANY FROM user"),
               SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("REVOKE CREATE ON EDGES OF TYPE :Edge1 MATCHING EXACTLY FROM user"),
               SyntaxException);

  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::READ}, {{"Label1"}}}});
  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::CREATE}, {{"Label1"}}}});
  label_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::UPDATE}, {{"Label1"}}}});
  check_auth_query(
      &ast_generator,
      "REVOKE READ, CREATE, UPDATE ON NODES CONTAINING LABELS :Label1 FROM user",
      AuthQuery::Action::REVOKE_PRIVILEGE,
      "",
      {},
      "user",
      {},
      {},
      label_privileges,
      {},
      {AuthQuery::LabelMatchingMode::ANY, AuthQuery::LabelMatchingMode::ANY, AuthQuery::LabelMatchingMode::ANY});
  label_privileges.clear();

  edge_type_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::READ}, {{"Edge1"}}}});
  edge_type_privileges.push_back({{{AuthQuery::FineGrainedPrivilege::DELETE}, {{"Edge1"}}}});
  check_auth_query(&ast_generator,
                   "REVOKE READ, DELETE ON EDGES OF TYPE :Edge1 FROM user",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "user",
                   {},
                   {},
                   {},
                   edge_type_privileges,
                   {});
  edge_type_privileges.clear();

  ASSERT_THROW(ast_generator.ParseQuery("REVOKE READ, READ ON NODES CONTAINING LABELS :Label1 FROM user"),
               SemanticException);

  ASSERT_THROW(ast_generator.ParseQuery("REVOKE *, READ ON NODES CONTAINING LABELS :Label1 FROM user"),
               SemanticException);
}

TEST_P(CypherMainVisitorTest, GrantRevokeCoordinatorPrivilege) {
  auto &ast_generator = *GetParam();

  // The coordinator COORDINATOR_READ/COORDINATOR_WRITE privileges parse as system privileges on GRANT/REVOKE.
  check_auth_query(&ast_generator,
                   "GRANT COORDINATOR_READ TO admin",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "admin",
                   {},
                   {AuthQuery::Privilege::COORDINATOR_READ},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "GRANT COORDINATOR_WRITE TO admin",
                   AuthQuery::Action::GRANT_PRIVILEGE,
                   "",
                   {},
                   "admin",
                   {},
                   {AuthQuery::Privilege::COORDINATOR_WRITE},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "REVOKE COORDINATOR_READ FROM admin",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "admin",
                   {},
                   {AuthQuery::Privilege::COORDINATOR_READ},
                   {},
                   {});
  check_auth_query(&ast_generator,
                   "REVOKE COORDINATOR_WRITE FROM admin",
                   AuthQuery::Action::REVOKE_PRIVILEGE,
                   "",
                   {},
                   "admin",
                   {},
                   {AuthQuery::Privilege::COORDINATOR_WRITE},
                   {},
                   {});

  // GRANT/REVOKE ALL PRIVILEGES set the all_privileges_ flag (mapped to both coordinator privileges downstream).
  {
    auto *query = dynamic_cast<AuthQuery *>(ast_generator.ParseQuery("GRANT ALL PRIVILEGES TO admin"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_, AuthQuery::Action::GRANT_PRIVILEGE);
    EXPECT_TRUE(query->all_privileges_);
  }
  {
    auto *query = dynamic_cast<AuthQuery *>(ast_generator.ParseQuery("REVOKE ALL PRIVILEGES FROM admin"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_, AuthQuery::Action::REVOKE_PRIVILEGE);
    EXPECT_TRUE(query->all_privileges_);
  }
}

TEST_P(CypherMainVisitorTest, RemovedCoordinatorPrivilege) {
  auto &ast_generator = *GetParam();
  for (const auto *query : {"GRANT COORDINATOR TO admin",
                            "DENY COORDINATOR TO admin",
                            "REVOKE COORDINATOR FROM admin",
                            "GRANT MATCH, COORDINATOR TO admin"}) {
    try {
      ast_generator.ParseQuery(query);
      FAIL() << "Expected SemanticException for: " << query;
    } catch (const SemanticException &e) {
      EXPECT_THAT(e.what(), HasSubstr("COORDINATOR privilege was removed")) << query;
    }
  }
}

TEST_P(CypherMainVisitorTest, GrantPropertyReadPrivilege) {
  auto &ast_generator = *GetParam();
  auto const kRead = AuthQuery::PropertyPermissionType::READ;

  // GRANT READ with single property on nodes
  AuthQueryChecker(&ast_generator,
                   "GRANT READ {ssn} ON NODES CONTAINING LABELS :Employee TO user",
                   AuthQuery::Action::GRANT_PROPERTY_PERMISSION)
      .WithUserOrRole("user")
      .WithPropertyPermissions({"ssn"})
      .WithPropertyEntityNames({"Employee"})
      .WithPropertyEntityKind(AuthQuery::PropertyEntityKind::NODE)
      .WithPropertyPermissionTypes(kRead)
      .Check();

  // GRANT READ with multiple properties on nodes
  AuthQueryChecker(&ast_generator,
                   "GRANT READ {ssn, salary, dob} ON NODES CONTAINING LABELS :Employee TO user",
                   AuthQuery::Action::GRANT_PROPERTY_PERMISSION)
      .WithUserOrRole("user")
      .WithPropertyPermissions({"ssn", "salary", "dob"})
      .WithPropertyEntityNames({"Employee"})
      .WithPropertyEntityKind(AuthQuery::PropertyEntityKind::NODE)
      .WithPropertyPermissionTypes(kRead)
      .Check();

  // GRANT READ with wildcard properties on nodes
  AuthQueryChecker(&ast_generator,
                   "GRANT READ {*} ON NODES CONTAINING LABELS * TO user",
                   AuthQuery::Action::GRANT_PROPERTY_PERMISSION)
      .WithUserOrRole("user")
      .WithPropertyPermissions({"*"})
      .WithPropertyEntityNames({"*"})
      .WithPropertyEntityKind(AuthQuery::PropertyEntityKind::NODE)
      .WithPropertyPermissionTypes(kRead)
      .Check();

  // GRANT READ with properties on edges
  AuthQueryChecker(&ast_generator,
                   "GRANT READ {amount, currency} ON EDGES OF TYPE :PAID TO user",
                   AuthQuery::Action::GRANT_PROPERTY_PERMISSION)
      .WithUserOrRole("user")
      .WithPropertyPermissions({"amount", "currency"})
      .WithPropertyEntityNames({"PAID"})
      .WithPropertyEntityKind(AuthQuery::PropertyEntityKind::EDGE)
      .WithPropertyPermissionTypes(kRead)
      .Check();
}

TEST_P(CypherMainVisitorTest, GrantPropertyMultiLabelMatchingModes) {
  auto &ast_generator = *GetParam();
  auto const kRead = AuthQuery::PropertyPermissionType::READ;

  // Multi-label MATCHING ANY (default)
  AuthQueryChecker(&ast_generator,
                   "GRANT READ {ssn} ON NODES CONTAINING LABELS :A, :B MATCHING ANY TO user",
                   AuthQuery::Action::GRANT_PROPERTY_PERMISSION)
      .WithUserOrRole("user")
      .WithPropertyPermissions({"ssn"})
      .WithPropertyEntityNames({"A", "B"})
      .WithPropertyEntityKind(AuthQuery::PropertyEntityKind::NODE)
      .WithPropertyMatchingMode(AuthQuery::LabelMatchingMode::ANY)
      .WithPropertyPermissionTypes(kRead)
      .Check();

  // Multi-label MATCHING EXACTLY
  AuthQueryChecker(&ast_generator,
                   "GRANT READ {ssn} ON NODES CONTAINING LABELS :A, :B MATCHING EXACTLY TO user",
                   AuthQuery::Action::GRANT_PROPERTY_PERMISSION)
      .WithUserOrRole("user")
      .WithPropertyPermissions({"ssn"})
      .WithPropertyEntityNames({"A", "B"})
      .WithPropertyEntityKind(AuthQuery::PropertyEntityKind::NODE)
      .WithPropertyMatchingMode(AuthQuery::LabelMatchingMode::EXACTLY)
      .WithPropertyPermissionTypes(kRead)
      .Check();

  // Wildcard with MATCHING clause is rejected
  ASSERT_THROW(ast_generator.ParseQuery("GRANT READ {ssn} ON NODES CONTAINING LABELS * MATCHING ANY TO user"),
               SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("GRANT READ {ssn} ON NODES CONTAINING LABELS * MATCHING EXACTLY TO user"),
               SemanticException);
}

TEST_P(CypherMainVisitorTest, DenyStrength) {
  auto &ast_generator = *GetParam();
  auto const strength = [&](std::string const &query) {
    return dynamic_cast<AuthQuery *>(ast_generator.ParseQuery(query))->deny_strength_;
  };
  auto constexpr kStrong = AuthQuery::DenyStrength::STRONG;
  auto constexpr kWeak = AuthQuery::DenyStrength::WEAK;

  EXPECT_EQ(strength("DENY MATCH TO user"), kStrong);
  EXPECT_EQ(strength("STRONG DENY MATCH TO user"), kStrong);
  EXPECT_EQ(strength("WEAK DENY MATCH TO user"), kWeak);
  EXPECT_EQ(strength("WEAK DENY READ ON NODES CONTAINING LABELS :Person TO user"), kWeak);
  EXPECT_EQ(strength("WEAK DENY READ ON EDGES OF TYPE :KNOWS TO user"), kWeak);
  EXPECT_EQ(strength("WEAK DENY READ {salary} ON NODES CONTAINING LABELS :Employee TO user"), kWeak);
  EXPECT_EQ(strength("STRONG DENY READ {salary} ON NODES CONTAINING LABELS :Employee TO user"), kStrong);
  EXPECT_EQ(strength("DENY READ {salary} ON NODES CONTAINING LABELS :Employee TO user"), kStrong);

  EXPECT_THROW(ast_generator.ParseQuery("WEAK GRANT MATCH TO user"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("WEAK REVOKE MATCH FROM user"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("WEAK DENY DATABASE db FROM user"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("WEAK DENY IMPERSONATE_USER other TO user"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, DenyPropertyReadPrivilege) {
  auto &ast_generator = *GetParam();
  auto const kRead = AuthQuery::PropertyPermissionType::READ;

  AuthQueryChecker(&ast_generator,
                   "DENY READ {ssn} ON NODES CONTAINING LABELS :Employee TO user",
                   AuthQuery::Action::DENY_PROPERTY_PERMISSION)
      .WithUserOrRole("user")
      .WithPropertyPermissions({"ssn"})
      .WithPropertyEntityNames({"Employee"})
      .WithPropertyEntityKind(AuthQuery::PropertyEntityKind::NODE)
      .WithPropertyPermissionTypes(kRead)
      .Check();

  AuthQueryChecker(
      &ast_generator, "DENY READ {amount} ON EDGES OF TYPE :PAID TO user", AuthQuery::Action::DENY_PROPERTY_PERMISSION)
      .WithUserOrRole("user")
      .WithPropertyPermissions({"amount"})
      .WithPropertyEntityNames({"PAID"})
      .WithPropertyEntityKind(AuthQuery::PropertyEntityKind::EDGE)
      .WithPropertyPermissionTypes(kRead)
      .Check();
}

TEST_P(CypherMainVisitorTest, RevokePropertyReadPrivilege) {
  auto &ast_generator = *GetParam();
  auto const kRead = AuthQuery::PropertyPermissionType::READ;

  AuthQueryChecker(&ast_generator,
                   "REVOKE READ {ssn} ON NODES CONTAINING LABELS :Employee FROM user",
                   AuthQuery::Action::REVOKE_PROPERTY_PERMISSION)
      .WithUserOrRole("user")
      .WithPropertyPermissions({"ssn"})
      .WithPropertyEntityNames({"Employee"})
      .WithPropertyEntityKind(AuthQuery::PropertyEntityKind::NODE)
      .WithPropertyPermissionTypes(kRead)
      .Check();

  AuthQueryChecker(&ast_generator,
                   "REVOKE READ {amount} ON EDGES OF TYPE :PAID FROM user",
                   AuthQuery::Action::REVOKE_PROPERTY_PERMISSION)
      .WithUserOrRole("user")
      .WithPropertyPermissions({"amount"})
      .WithPropertyEntityNames({"PAID"})
      .WithPropertyEntityKind(AuthQuery::PropertyEntityKind::EDGE)
      .WithPropertyPermissionTypes(kRead)
      .Check();
}

TEST_P(CypherMainVisitorTest, PropertyReadPrivilegeSyntaxErrors) {
  auto &ast_generator = *GetParam();

  // Empty braces
  ASSERT_THROW(ast_generator.ParseQuery("GRANT READ {} ON NODES CONTAINING LABELS :Employee TO user"), SyntaxException);

  // Trailing comma in property list
  ASSERT_THROW(ast_generator.ParseQuery("GRANT READ {ssn,} ON NODES CONTAINING LABELS :Employee TO user"),
               SyntaxException);

  // Missing closing brace
  ASSERT_THROW(ast_generator.ParseQuery("GRANT READ {ssn ON NODES CONTAINING LABELS :Employee TO user"),
               SyntaxException);

  // Missing opening brace
  ASSERT_THROW(ast_generator.ParseQuery("GRANT READ ssn} ON NODES CONTAINING LABELS :Employee TO user"),
               SyntaxException);
}

TEST_P(CypherMainVisitorTest, GrantSetPropertyPermission) {
  auto &ast_generator = *GetParam();

  AuthQueryChecker(&ast_generator,
                   "GRANT SET PROPERTY {department, title} ON NODES CONTAINING LABELS :Employee TO user",
                   AuthQuery::Action::GRANT_PROPERTY_PERMISSION)
      .WithUserOrRole("user")
      .WithPropertyPermissions({"department", "title"})
      .WithPropertyEntityNames({"Employee"})
      .WithPropertyEntityKind(AuthQuery::PropertyEntityKind::NODE)
      .WithPropertyPermissionTypes(AuthQuery::PropertyPermissionType::WRITE)
      .Check();

  AuthQueryChecker(&ast_generator,
                   "GRANT SET PROPERTY {*} ON EDGES OF TYPE :PAID TO user",
                   AuthQuery::Action::GRANT_PROPERTY_PERMISSION)
      .WithUserOrRole("user")
      .WithPropertyPermissions({"*"})
      .WithPropertyEntityNames({"PAID"})
      .WithPropertyEntityKind(AuthQuery::PropertyEntityKind::EDGE)
      .WithPropertyPermissionTypes(AuthQuery::PropertyPermissionType::WRITE)
      .Check();
}

TEST_P(CypherMainVisitorTest, DenySetPropertyPermission) {
  auto &ast_generator = *GetParam();

  AuthQueryChecker(&ast_generator,
                   "DENY SET PROPERTY {salary, ssn} ON NODES CONTAINING LABELS :Employee TO user",
                   AuthQuery::Action::DENY_PROPERTY_PERMISSION)
      .WithUserOrRole("user")
      .WithPropertyPermissions({"salary", "ssn"})
      .WithPropertyEntityNames({"Employee"})
      .WithPropertyEntityKind(AuthQuery::PropertyEntityKind::NODE)
      .WithPropertyPermissionTypes(AuthQuery::PropertyPermissionType::WRITE)
      .Check();
}

TEST_P(CypherMainVisitorTest, RevokeSetPropertyPermission) {
  auto &ast_generator = *GetParam();

  AuthQueryChecker(&ast_generator,
                   "REVOKE SET PROPERTY {salary} ON NODES CONTAINING LABELS :Employee FROM user",
                   AuthQuery::Action::REVOKE_PROPERTY_PERMISSION)
      .WithUserOrRole("user")
      .WithPropertyPermissions({"salary"})
      .WithPropertyEntityNames({"Employee"})
      .WithPropertyEntityKind(AuthQuery::PropertyEntityKind::NODE)
      .WithPropertyPermissionTypes(AuthQuery::PropertyPermissionType::WRITE)
      .Check();
}

TEST_P(CypherMainVisitorTest, GrantCombinedReadSetPropertyPermission) {
  auto &ast_generator = *GetParam();

  auto const both = AuthQuery::PropertyPermissionType::READ | AuthQuery::PropertyPermissionType::WRITE;

  AuthQueryChecker(&ast_generator,
                   "GRANT READ, SET PROPERTY {ssn} ON NODES CONTAINING LABELS :Employee TO user",
                   AuthQuery::Action::GRANT_PROPERTY_PERMISSION)
      .WithUserOrRole("user")
      .WithPropertyPermissions({"ssn"})
      .WithPropertyEntityNames({"Employee"})
      .WithPropertyEntityKind(AuthQuery::PropertyEntityKind::NODE)
      .WithPropertyPermissionTypes(both)
      .Check();

  AuthQueryChecker(&ast_generator,
                   "DENY SET PROPERTY, READ {amount} ON EDGES OF TYPE :PAID TO user",
                   AuthQuery::Action::DENY_PROPERTY_PERMISSION)
      .WithUserOrRole("user")
      .WithPropertyPermissions({"amount"})
      .WithPropertyEntityNames({"PAID"})
      .WithPropertyEntityKind(AuthQuery::PropertyEntityKind::EDGE)
      .WithPropertyPermissionTypes(both)
      .Check();
}

TEST_P(CypherMainVisitorTest, ShowPrivileges) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("SHOW PRIVILEGES FOR"), SyntaxException);
  check_auth_query(
      &ast_generator, "SHOW PRIVILEGES FOR user", AuthQuery::Action::SHOW_PRIVILEGES, "", {}, "user", {}, {}, {}, {});
  ASSERT_THROW(ast_generator.ParseQuery("SHOW PRIVILEGES FOR user1, user2"), SyntaxException);
}

#ifdef MG_ENTERPRISE
TEST_P(CypherMainVisitorTest, ShowPrivilegesOnMain) {
  auto &ast_generator = *GetParam();
  auto *auth = dynamic_cast<AuthQuery *>(ast_generator.ParseQuery("SHOW PRIVILEGES FOR user ON MAIN"));
  ASSERT_TRUE(auth);
  EXPECT_EQ(auth->action_, AuthQuery::Action::SHOW_PRIVILEGES);
  EXPECT_EQ(auth->user_or_role_, "user");
  EXPECT_EQ(auth->database_specification_, AuthQuery::DatabaseSpecification::MAIN);
}

TEST_P(CypherMainVisitorTest, ShowPrivilegesOnCurrent) {
  auto &ast_generator = *GetParam();
  auto *auth = dynamic_cast<AuthQuery *>(ast_generator.ParseQuery("SHOW PRIVILEGES FOR user ON CURRENT"));
  ASSERT_TRUE(auth);
  EXPECT_EQ(auth->action_, AuthQuery::Action::SHOW_PRIVILEGES);
  EXPECT_EQ(auth->user_or_role_, "user");
  EXPECT_EQ(auth->database_specification_, AuthQuery::DatabaseSpecification::CURRENT);
}

TEST_P(CypherMainVisitorTest, ShowPrivilegesOnDatabase) {
  auto &ast_generator = *GetParam();
  auto *auth = dynamic_cast<AuthQuery *>(ast_generator.ParseQuery("SHOW PRIVILEGES FOR user ON DATABASE testdb"));
  ASSERT_TRUE(auth);
  EXPECT_EQ(auth->action_, AuthQuery::Action::SHOW_PRIVILEGES);
  EXPECT_EQ(auth->user_or_role_, "user");
  EXPECT_EQ(auth->database_specification_, AuthQuery::DatabaseSpecification::DATABASE);
  EXPECT_EQ(auth->database_, "testdb");
}

TEST_P(CypherMainVisitorTest, ShowPrivilegesOnDatabaseWithSpecialChars) {
  auto &ast_generator = *GetParam();
  auto *auth = dynamic_cast<AuthQuery *>(ast_generator.ParseQuery("SHOW PRIVILEGES FOR user ON DATABASE `test-db`"));
  ASSERT_TRUE(auth);
  EXPECT_EQ(auth->action_, AuthQuery::Action::SHOW_PRIVILEGES);
  EXPECT_EQ(auth->user_or_role_, "user");
  EXPECT_EQ(auth->database_specification_, AuthQuery::DatabaseSpecification::DATABASE);
  EXPECT_EQ(auth->database_, "test-db");
}

TEST_P(CypherMainVisitorTest, ShowPrivilegesOnDatabaseMain) {
  auto &ast_generator = *GetParam();
  auto *auth = dynamic_cast<AuthQuery *>(ast_generator.ParseQuery("SHOW PRIVILEGES FOR user ON DATABASE MAIN"));
  ASSERT_TRUE(auth);
  EXPECT_EQ(auth->action_, AuthQuery::Action::SHOW_PRIVILEGES);
  EXPECT_EQ(auth->user_or_role_, "user");
  EXPECT_EQ(auth->database_specification_, AuthQuery::DatabaseSpecification::DATABASE);
  EXPECT_EQ(auth->database_, "MAIN");
}

TEST_P(CypherMainVisitorTest, ShowPrivilegesOnDatabaseCurrent) {
  auto &ast_generator = *GetParam();
  auto *auth = dynamic_cast<AuthQuery *>(ast_generator.ParseQuery("SHOW PRIVILEGES FOR user ON DATABASE CURRENT"));
  ASSERT_TRUE(auth);
  EXPECT_EQ(auth->action_, AuthQuery::Action::SHOW_PRIVILEGES);
  EXPECT_EQ(auth->user_or_role_, "user");
  EXPECT_EQ(auth->database_specification_, AuthQuery::DatabaseSpecification::DATABASE);
  EXPECT_EQ(auth->database_, "CURRENT");
}
#endif

TEST_P(CypherMainVisitorTest, ShowRoleForUser) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("SHOW ROLE FOR "), SyntaxException);
  check_auth_query(
      &ast_generator, "SHOW ROLE FOR user", AuthQuery::Action::SHOW_ROLE_FOR_USER, "user", {}, "", {}, {}, {}, {});
  check_auth_query(
      &ast_generator, "SHOW ROLE FOR USER user", AuthQuery::Action::SHOW_ROLE_FOR_USER, "user", {}, "", {}, {}, {}, {});
  ASSERT_THROW(ast_generator.ParseQuery("SHOW ROLE FOR user1, user2"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, ShowUsersForRole) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("SHOW USERS FOR "), SyntaxException);
  check_auth_query(
      &ast_generator, "SHOW USERS FOR role", AuthQuery::Action::SHOW_USERS_FOR_ROLE, "", {"role"}, "", {}, {}, {}, {});
  check_auth_query(&ast_generator,
                   "SHOW USERS FOR ROLE role",
                   AuthQuery::Action::SHOW_USERS_FOR_ROLE,
                   "",
                   {"role"},
                   "",
                   {},
                   {},
                   {},
                   {});
  ASSERT_THROW(ast_generator.ParseQuery("SHOW USERS FOR role1, role2"), SyntaxException);
}

void check_replication_query(Base *ast_generator, const ReplicationQuery *query, const std::string name,
                             const std::optional<TypedValue> socket_address, const ReplicationQuery::SyncMode sync_mode,
                             const std::optional<TypedValue> port = {}) {
  EXPECT_EQ(query->instance_name_, name);
  EXPECT_EQ(query->sync_mode_, sync_mode);
  ASSERT_EQ(static_cast<bool>(query->socket_address_), static_cast<bool>(socket_address));
  if (socket_address) {
    ast_generator->CheckLiteral(query->socket_address_, *socket_address);
  }
  ASSERT_EQ(static_cast<bool>(query->port_), static_cast<bool>(port));
  if (port) {
    ast_generator->CheckLiteral(query->port_, *port);
  }
}

TEST_P(CypherMainVisitorTest, TestShowReplicationMode) {
  auto &ast_generator = *GetParam();
  const std::string raw_query = "SHOW REPLICATION ROLE";
  auto *parsed_query = dynamic_cast<ReplicationInfoQuery *>(ast_generator.ParseQuery(raw_query));
  EXPECT_EQ(parsed_query->action_, ReplicationInfoQuery::Action::SHOW_REPLICATION_ROLE);
}

TEST_P(CypherMainVisitorTest, TestShowReplicasQuery) {
  auto &ast_generator = *GetParam();
  const std::string raw_query = "SHOW REPLICAS";
  auto *parsed_query = dynamic_cast<ReplicationInfoQuery *>(ast_generator.ParseQuery(raw_query));
  EXPECT_EQ(parsed_query->action_, ReplicationInfoQuery::Action::SHOW_REPLICAS);
}

TEST_P(CypherMainVisitorTest, TestSetReplicationMode) {
  auto &ast_generator = *GetParam();

  {
    const std::string query = "SET REPLICATION ROLE";
    ASSERT_THROW(ast_generator.ParseQuery(query), SyntaxException);
  }

  {
    const std::string query = "SET REPLICATION ROLE TO BUTTERY";
    ASSERT_THROW(ast_generator.ParseQuery(query), SyntaxException);
  }

  {
    const std::string query = "SET REPLICATION ROLE TO MAIN";
    auto *parsed_query = dynamic_cast<ReplicationQuery *>(ast_generator.ParseQuery(query));
    EXPECT_EQ(parsed_query->action_, ReplicationQuery::Action::SET_REPLICATION_ROLE);
    EXPECT_EQ(parsed_query->role_, ReplicationQuery::ReplicationRole::MAIN);
  }

  {
    const std::string query = "SET REPLICATION ROLE TO REPLICA";
    ASSERT_THROW(ast_generator.ParseQuery(query), SemanticException);
  }

  {
    const std::string query = "SET REPLICATION ROLE TO REPLICA WITH PORT 10000";
    auto *parsed_query = dynamic_cast<ReplicationQuery *>(ast_generator.ParseQuery(query));
    EXPECT_EQ(parsed_query->action_, ReplicationQuery::Action::SET_REPLICATION_ROLE);
    EXPECT_EQ(parsed_query->role_, ReplicationQuery::ReplicationRole::REPLICA);
    ast_generator.CheckLiteral(parsed_query->port_, TypedValue(10'000));
  }
}

TEST_P(CypherMainVisitorTest, TestRegisterReplicationQuery) {
  auto &ast_generator = *GetParam();

  {
    const std::string faulty_query = "REGISTER REPLICA TO";
    ASSERT_THROW(ast_generator.ParseQuery(faulty_query), SyntaxException);
  }

  {
    const std::string faulty_query_with_timeout = R"(REGISTER REPLICA replica1 SYNC WITH TIMEOUT 1.0 TO "127.0.0.1")";
    ASSERT_THROW(ast_generator.ParseQuery(faulty_query_with_timeout), SyntaxException);
  }

  {
    const std::string correct_query = R"(REGISTER REPLICA replica1 SYNC TO "127.0.0.1")";
    auto *correct_query_parsed = dynamic_cast<ReplicationQuery *>(ast_generator.ParseQuery(correct_query));
    check_replication_query(
        &ast_generator, correct_query_parsed, "replica1", TypedValue("127.0.0.1"), ReplicationQuery::SyncMode::SYNC);
  }

  {
    std::string full_query = R"(REGISTER REPLICA replica2 SYNC TO "1.1.1.1:10000")";
    auto *full_query_parsed = dynamic_cast<ReplicationQuery *>(ast_generator.ParseQuery(full_query));
    ASSERT_TRUE(full_query_parsed);
    check_replication_query(
        &ast_generator, full_query_parsed, "replica2", TypedValue("1.1.1.1:10000"), ReplicationQuery::SyncMode::SYNC);
  }

  {
    std::string full_query = R"(REGISTER REPLICA replica2 STRICT_SYNC TO "1.1.1.1:10000")";
    auto *full_query_parsed = dynamic_cast<ReplicationQuery *>(ast_generator.ParseQuery(full_query));
    ASSERT_TRUE(full_query_parsed);
    check_replication_query(&ast_generator,
                            full_query_parsed,
                            "replica2",
                            TypedValue("1.1.1.1:10000"),
                            ReplicationQuery::SyncMode::STRICT_SYNC);
  }
}

#ifdef MG_ENTERPRISE

TEST_P(CypherMainVisitorTest, TestRegisterSyncInstance) {
  auto &ast_generator = *GetParam();

  std::string const sync_instance = R"(REGISTER INSTANCE instance_1 WITH CONFIG {"bolt_server": "127.0.0.1:7688",
    "replication_server": "127.0.0.1:10001", "management_server": "127.0.0.1:10011"
    })";

  auto *parsed_query = dynamic_cast<CoordinatorQuery *>(ast_generator.ParseQuery(sync_instance));

  EXPECT_EQ(parsed_query->action_, CoordinatorQuery::Action::REGISTER_INSTANCE);
  EXPECT_EQ(parsed_query->sync_mode_, CoordinatorQuery::SyncMode::SYNC);

  auto const evaluate_config_map = [&ast_generator](std::unordered_map<Expression *, Expression *> const &config_map)
      -> std::unordered_map<std::string, std::string> {
    auto const expr_to_str = [&ast_generator](Expression *expression) {
      return std::string{ast_generator.GetLiteral(expression, ast_generator.context_.is_query_cached).ValueString()};
    };

    return ranges::views::transform(config_map,
                                    [&expr_to_str](auto const &expr_pair) {
                                      return std::pair{expr_to_str(expr_pair.first), expr_to_str(expr_pair.second)};
                                    }) |
           ranges::to<std::unordered_map<std::string, std::string>>;
  };

  auto const config_map = evaluate_config_map(parsed_query->configs_);
  ASSERT_EQ(config_map.size(), 3);
  EXPECT_EQ(config_map.at("bolt_server"), "127.0.0.1:7688");
  EXPECT_EQ(config_map.at("management_server"), "127.0.0.1:10011");
  EXPECT_EQ(config_map.at("replication_server"), "127.0.0.1:10001");
}

TEST_P(CypherMainVisitorTest, TestRegisterAsyncInstance) {
  auto &ast_generator = *GetParam();

  std::string const async_instance =
      R"(REGISTER INSTANCE instance_1 AS ASYNC WITH CONFIG {"bolt_server": "127.0.0.1:7688",
    "replication_server": "127.0.0.1:10001",
    "management_server": "127.0.0.1:10011"})";

  auto *parsed_query = dynamic_cast<CoordinatorQuery *>(ast_generator.ParseQuery(async_instance));

  EXPECT_EQ(parsed_query->action_, CoordinatorQuery::Action::REGISTER_INSTANCE);
  EXPECT_EQ(parsed_query->sync_mode_, CoordinatorQuery::SyncMode::ASYNC);

  auto const evaluate_config_map = [&ast_generator](std::unordered_map<Expression *, Expression *> const &config_map)
      -> std::map<std::string, std::string, std::less<>> {
    auto const expr_to_str = [&ast_generator](Expression *expression) {
      return std::string{ast_generator.GetLiteral(expression, ast_generator.context_.is_query_cached).ValueString()};
    };

    return ranges::views::transform(config_map,
                                    [&expr_to_str](auto const &expr_pair) {
                                      return std::pair{expr_to_str(expr_pair.first), expr_to_str(expr_pair.second)};
                                    }) |
           ranges::to<std::map<std::string, std::string, std::less<>>>;
  };

  auto const config_map = evaluate_config_map(parsed_query->configs_);
  ASSERT_EQ(config_map.size(), 3);
  EXPECT_EQ(config_map.find(memgraph::query::kBoltServer)->second, "127.0.0.1:7688");
  EXPECT_EQ(config_map.find(memgraph::query::kManagementServer)->second, "127.0.0.1:10011");
  EXPECT_EQ(config_map.find(memgraph::query::kReplicationServer)->second, "127.0.0.1:10001");
}

TEST_P(CypherMainVisitorTest, TestRegisterStrictSyncInstance) {
  auto &ast_generator = *GetParam();

  std::string const async_instance =
      R"(REGISTER INSTANCE instance_1 AS STRICT_SYNC WITH CONFIG {"bolt_server": "127.0.0.1:7688",
    "replication_server": "127.0.0.1:10001",
    "management_server": "127.0.0.1:10011"})";

  auto *parsed_query = dynamic_cast<CoordinatorQuery *>(ast_generator.ParseQuery(async_instance));

  EXPECT_EQ(parsed_query->action_, CoordinatorQuery::Action::REGISTER_INSTANCE);
  EXPECT_EQ(parsed_query->sync_mode_, CoordinatorQuery::SyncMode::STRICT_SYNC);

  auto const evaluate_config_map = [&ast_generator](std::unordered_map<Expression *, Expression *> const &config_map)
      -> std::map<std::string, std::string, std::less<>> {
    auto const expr_to_str = [&ast_generator](Expression *expression) {
      return std::string{ast_generator.GetLiteral(expression, ast_generator.context_.is_query_cached).ValueString()};
    };

    return ranges::views::transform(config_map,
                                    [&expr_to_str](auto const &expr_pair) {
                                      return std::pair{expr_to_str(expr_pair.first), expr_to_str(expr_pair.second)};
                                    }) |
           ranges::to<std::map<std::string, std::string, std::less<>>>;
  };

  auto const config_map = evaluate_config_map(parsed_query->configs_);
  ASSERT_EQ(config_map.size(), 3);
  EXPECT_EQ(config_map.find(memgraph::query::kBoltServer)->second, "127.0.0.1:7688");
  EXPECT_EQ(config_map.find(memgraph::query::kManagementServer)->second, "127.0.0.1:10011");
  EXPECT_EQ(config_map.find(memgraph::query::kReplicationServer)->second, "127.0.0.1:10001");
}

TEST_P(CypherMainVisitorTest, TestRemoveCoordinatorInstance) {
  auto &ast_generator = *GetParam();

  std::string const correct_query = R"(REMOVE COORDINATOR 1)";
  auto *parsed_query = dynamic_cast<CoordinatorQuery *>(ast_generator.ParseQuery(correct_query));

  EXPECT_EQ(parsed_query->action_, CoordinatorQuery::Action::REMOVE_COORDINATOR_INSTANCE);
  ast_generator.CheckLiteral(parsed_query->coordinator_id_, TypedValue(1));
}

TEST_P(CypherMainVisitorTest, TestAddCoordinatorInstance) {
  auto &ast_generator = *GetParam();

  std::string const correct_query =
      R"(ADD COORDINATOR 1 WITH CONFIG {"bolt_server": "127.0.0.1:7688", "coordinator_server": "127.0.0.1:10111"})";
  auto *parsed_query = dynamic_cast<CoordinatorQuery *>(ast_generator.ParseQuery(correct_query));

  EXPECT_EQ(parsed_query->action_, CoordinatorQuery::Action::ADD_COORDINATOR_INSTANCE);
  ast_generator.CheckLiteral(parsed_query->coordinator_id_, TypedValue(1));

  auto const evaluate_config_map = [&ast_generator](std::unordered_map<Expression *, Expression *> const &config_map)
      -> std::map<std::string, std::string, std::less<>> {
    auto const expr_to_str = [&ast_generator](Expression *expression) {
      return std::string{ast_generator.GetLiteral(expression, ast_generator.context_.is_query_cached).ValueString()};
    };

    return ranges::views::transform(config_map,
                                    [&expr_to_str](auto const &expr_pair) {
                                      return std::pair{expr_to_str(expr_pair.first), expr_to_str(expr_pair.second)};
                                    }) |
           ranges::to<std::map<std::string, std::string, std::less<>>>;
  };

  auto const config_map = evaluate_config_map(parsed_query->configs_);
  ASSERT_EQ(config_map.size(), 2);
  EXPECT_EQ(config_map.find(kBoltServer)->second, "127.0.0.1:7688");
  EXPECT_EQ(config_map.find(kCoordinatorServer)->second, "127.0.0.1:10111");
}

TEST_P(CypherMainVisitorTest, TestUpdateConfigCoordinator) {
  auto &ast_generator = *GetParam();

  std::string const correct_query = R"(UPDATE CONFIG FOR COORDINATOR 1 {"bolt_server": "localhost:7691"})";
  auto *parsed_query = dynamic_cast<CoordinatorQuery *>(ast_generator.ParseQuery(correct_query));

  EXPECT_EQ(parsed_query->action_, CoordinatorQuery::Action::UPDATE_CONFIG);
  ast_generator.CheckLiteral(parsed_query->coordinator_id_, TypedValue(1));

  auto const evaluate_config_map = [&ast_generator](std::unordered_map<Expression *, Expression *> const &config_map)
      -> std::map<std::string, std::string, std::less<>> {
    auto const expr_to_str = [&ast_generator](Expression *expression) {
      return std::string{ast_generator.GetLiteral(expression, ast_generator.context_.is_query_cached).ValueString()};
    };

    return ranges::views::transform(config_map,
                                    [&expr_to_str](auto const &expr_pair) {
                                      return std::pair{expr_to_str(expr_pair.first), expr_to_str(expr_pair.second)};
                                    }) |
           ranges::to<std::map<std::string, std::string, std::less<>>>;
  };

  auto const config_map = evaluate_config_map(parsed_query->configs_);
  ASSERT_EQ(config_map.size(), 1);
  EXPECT_EQ(config_map.find(kBoltServer)->second, "localhost:7691");
}

TEST_P(CypherMainVisitorTest, TestUpdateConfigReplInstance) {
  auto &ast_generator = *GetParam();

  std::string const correct_query = R"(UPDATE CONFIG FOR INSTANCE instance_1 {"bolt_server": "localhost:7687"})";
  auto *parsed_query = dynamic_cast<CoordinatorQuery *>(ast_generator.ParseQuery(correct_query));

  EXPECT_EQ(parsed_query->action_, CoordinatorQuery::Action::UPDATE_CONFIG);
  EXPECT_EQ(parsed_query->instance_name_, "instance_1");

  auto const evaluate_config_map = [&ast_generator](std::unordered_map<Expression *, Expression *> const &config_map)
      -> std::map<std::string, std::string, std::less<>> {
    auto const expr_to_str = [&ast_generator](Expression *expression) {
      return std::string{ast_generator.GetLiteral(expression, ast_generator.context_.is_query_cached).ValueString()};
    };

    return ranges::views::transform(config_map,
                                    [&expr_to_str](auto const &expr_pair) {
                                      return std::pair{expr_to_str(expr_pair.first), expr_to_str(expr_pair.second)};
                                    }) |
           ranges::to<std::map<std::string, std::string, std::less<>>>;
  };

  auto const config_map = evaluate_config_map(parsed_query->configs_);
  ASSERT_EQ(config_map.size(), 1);
  EXPECT_EQ(config_map.find(kBoltServer)->second, "localhost:7687");
}

TEST_P(CypherMainVisitorTest, TestShowInstance) {
  auto &ast_generator = *GetParam();
  std::string const query = "SHOW INSTANCE";
  auto *parsed_query = dynamic_cast<CoordinatorQuery *>(ast_generator.ParseQuery(query));
  EXPECT_EQ(parsed_query->action_, CoordinatorQuery::Action::SHOW_INSTANCE);
}

TEST_P(CypherMainVisitorTest, TestShowRoutingTable) {
  auto &ast_generator = *GetParam();
  auto *parsed_query = dynamic_cast<CoordinatorQuery *>(ast_generator.ParseQuery("SHOW ROUTING TABLE"));
  ASSERT_TRUE(parsed_query);
  EXPECT_EQ(parsed_query->action_, CoordinatorQuery::Action::SHOW_ROUTING_TABLE);
}

TEST_P(CypherMainVisitorTest, TestShowRoutingTableInvalid) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("SHOW ROUTING"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("SHOW TABLE"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("SHOW ROUTING TABLES"), SyntaxException);
}

#endif

TEST_P(CypherMainVisitorTest, RoutingTableKeywordsStillUsableAsIdentifiers) {
  auto &ast_generator = *GetParam();
  // Making ROUTING and TABLE tokens must not stop them from being used as symbolic names.
  EXPECT_NO_THROW(ast_generator.ParseQuery("MATCH (routing:table) RETURN routing.table AS table"));
  EXPECT_NO_THROW(ast_generator.ParseQuery("CREATE INDEX ON :routing(table)"));
}

TEST_P(CypherMainVisitorTest, TestDeleteReplica) {
  auto &ast_generator = *GetParam();

  std::string missing_name_query = "DROP REPLICA";
  ASSERT_THROW(ast_generator.ParseQuery(missing_name_query), SyntaxException);

  std::string correct_query = "DROP REPLICA replica1";
  auto *correct_query_parsed = dynamic_cast<ReplicationQuery *>(ast_generator.ParseQuery(correct_query));
  ASSERT_TRUE(correct_query_parsed);
  EXPECT_EQ(correct_query_parsed->instance_name_, "replica1");
}

TEST_P(CypherMainVisitorTest, TestExplainRegularQuery) {
  auto &ast_generator = *GetParam();
  EXPECT_TRUE(dynamic_cast<ExplainQuery *>(ast_generator.ParseQuery("EXPLAIN RETURN n")));
}

TEST_P(CypherMainVisitorTest, TestExplainExplainQuery) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("EXPLAIN EXPLAIN RETURN n"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, TestExplainAuthQuery) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("EXPLAIN SHOW ROLES"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, TestProfileRegularQuery) {
  {
    auto &ast_generator = *GetParam();
    auto *query = ast_generator.ParseQuery("PROFILE RETURN n");
    EXPECT_TRUE(dynamic_cast<ProfileQuery *>(query));
    CheckRWType(query, kRead);
  }
}

TEST_P(CypherMainVisitorTest, TestProfileComplicatedQuery) {
  {
    auto &ast_generator = *GetParam();
    auto *query = ast_generator.ParseQuery(
        "profile optional match (n) where n.hello = 5 "
        "return n union optional match (n) where n.there = 10 "
        "return n");
    EXPECT_TRUE(dynamic_cast<ProfileQuery *>(query));
    CheckRWType(query, kRead);
  }
}

TEST_P(CypherMainVisitorTest, TestProfileProfileQuery) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("PROFILE PROFILE RETURN n"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, TestProfileAuthQuery) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("PROFILE SHOW ROLES"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, TestShowStorageInfo) {
  auto &ast_generator = *GetParam();
  {
    auto *query = dynamic_cast<SystemInfoQuery *>(ast_generator.ParseQuery("SHOW STORAGE INFO"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->info_type_, SystemInfoQuery::InfoType::STORAGE);
    EXPECT_FALSE(query->database_.has_value());
    EXPECT_FALSE(query->is_current_database_);
  }
  {
    auto *query = dynamic_cast<SystemInfoQuery *>(ast_generator.ParseQuery("SHOW STORAGE INFO ON DATABASE memgraph"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->info_type_, SystemInfoQuery::InfoType::STORAGE);
    ASSERT_TRUE(query->database_.has_value());
    EXPECT_EQ(*query->database_, "memgraph");
    EXPECT_FALSE(query->is_current_database_);
  }
  {
    auto *query = dynamic_cast<SystemInfoQuery *>(ast_generator.ParseQuery("SHOW STORAGE INFO ON CURRENT DATABASE"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->info_type_, SystemInfoQuery::InfoType::STORAGE);
    EXPECT_FALSE(query->database_.has_value());
    EXPECT_TRUE(query->is_current_database_);
  }
}

TEST_P(CypherMainVisitorTest, TestShowFipsInfo) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<SystemInfoQuery *>(ast_generator.ParseQuery("SHOW FIPS INFO"));
  ASSERT_TRUE(query);
  EXPECT_EQ(query->info_type_, SystemInfoQuery::InfoType::FIPS);
}

TEST_P(CypherMainVisitorTest, FipsKeywordStillUsableAsIdentifier) {
  auto &ast_generator = *GetParam();
  EXPECT_NO_THROW(ast_generator.ParseQuery("MATCH (n:fips) RETURN n.fips AS fips"));
  EXPECT_NO_THROW(ast_generator.ParseQuery("CREATE (n:Fips {fips: 1})"));
}

TEST_P(CypherMainVisitorTest, TestShowIndexInfo) {
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<DatabaseInfoQuery *>(ast_generator.ParseQuery("SHOW INDEX INFO"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->info_type_, DatabaseInfoQuery::InfoType::INDEX);
  }

  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<DatabaseInfoQuery *>(ast_generator.ParseQuery("SHOW INDEXES"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->info_type_, DatabaseInfoQuery::InfoType::INDEX);
  }
}

TEST_P(CypherMainVisitorTest, TestShowConstraintInfo) {
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<DatabaseInfoQuery *>(ast_generator.ParseQuery("SHOW CONSTRAINT INFO"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->info_type_, DatabaseInfoQuery::InfoType::CONSTRAINT);
  }

  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<DatabaseInfoQuery *>(ast_generator.ParseQuery("SHOW CONSTRAINTS"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->info_type_, DatabaseInfoQuery::InfoType::CONSTRAINT);
  }
}

TEST_P(CypherMainVisitorTest, CreateConstraintSyntaxError) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT ON (:label) ASSERT EXISTS"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT () ASSERT EXISTS"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT ON () ASSERT EXISTS(prop1)"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT ON () ASSERT EXISTS (prop1, prop2)"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT ON (n:label) ASSERT "
                                        "EXISTS (n.prop1, missing.prop2)"),
               SemanticException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT ON (n:label) ASSERT "
                                        "EXISTS (m.prop1, m.prop2)"),
               SemanticException);

  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT ON (:label) ASSERT IS UNIQUE"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT () ASSERT IS UNIQUE"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT ON () ASSERT prop1 IS UNIQUE"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT ON () ASSERT prop1, prop2 IS UNIQUE"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT ON (n:label) ASSERT "
                                        "n.prop1, missing.prop2 IS UNIQUE"),
               SemanticException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT ON (n:label) ASSERT "
                                        "m.prop1, m.prop2 IS UNIQUE"),
               SemanticException);

  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT ON (:label) ASSERT IS NODE KEY"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT () ASSERT IS NODE KEY"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT ON () ASSERT (prop1) IS NODE KEY"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT ON () ASSERT (prop1, prop2) IS NODE KEY"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT ON (n:label) ASSERT "
                                        "(n.prop1, missing.prop2) IS NODE KEY"),
               SemanticException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT ON (n:label) ASSERT "
                                        "(m.prop1, m.prop2) IS NODE KEY"),
               SemanticException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT ON (n:label) ASSERT "
                                        "n.prop1, n.prop2 IS NODE KEY"),
               SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT ON (n:label) ASSERT "
                                        "exists(n.prop1, n.prop2) IS NODE KEY"),
               SyntaxException);
}

TEST_P(CypherMainVisitorTest, CreateConstraint) {
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<ConstraintQuery *>(
        ast_generator.ParseQuery("CREATE CONSTRAINT ON (n:label) ASSERT EXISTS(n.prop1)"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::CREATE);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::EXISTS);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("label"));
    EXPECT_THAT(query->constraint_.properties, UnorderedElementsAre(ast_generator.Prop("prop1")));
  }
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<ConstraintQuery *>(
        ast_generator.ParseQuery("CREATE CONSTRAINT ON (n:label) ASSERT EXISTS (n.prop1, n.prop2)"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::CREATE);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::EXISTS);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("label"));
    EXPECT_THAT(query->constraint_.properties,
                UnorderedElementsAre(ast_generator.Prop("prop1"), ast_generator.Prop("prop2")));
  }
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<ConstraintQuery *>(
        ast_generator.ParseQuery("CREATE CONSTRAINT ON (n:label) ASSERT n.prop1 IS UNIQUE"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::CREATE);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::UNIQUE);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("label"));
    EXPECT_THAT(query->constraint_.properties, UnorderedElementsAre(ast_generator.Prop("prop1")));
  }
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<ConstraintQuery *>(
        ast_generator.ParseQuery("CREATE CONSTRAINT ON (n:label) ASSERT n.prop1, n.prop2 IS UNIQUE"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::CREATE);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::UNIQUE);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("label"));
    EXPECT_THAT(query->constraint_.properties,
                UnorderedElementsAre(ast_generator.Prop("prop1"), ast_generator.Prop("prop2")));
  }
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<ConstraintQuery *>(
        ast_generator.ParseQuery("CREATE CONSTRAINT ON (n:label) ASSERT (n.prop1) IS NODE KEY"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::CREATE);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::NODE_KEY);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("label"));
    EXPECT_THAT(query->constraint_.properties, UnorderedElementsAre(ast_generator.Prop("prop1")));
  }
  {
    auto &ast_generator = *GetParam();
    auto *query =
        dynamic_cast<ConstraintQuery *>(ast_generator.ParseQuery("CREATE CONSTRAINT ON (n:label) ASSERT "
                                                                 "(n.prop1, n.prop2) IS NODE KEY"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::CREATE);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::NODE_KEY);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("label"));
    EXPECT_THAT(query->constraint_.properties,
                UnorderedElementsAre(ast_generator.Prop("prop1"), ast_generator.Prop("prop2")));
  }
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<ConstraintQuery *>(
        ast_generator.ParseQuery("CREATE CONSTRAINT ON (n:label) ASSERT n.prop IS TYPED STRING;"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::CREATE);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::TYPE);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("label"));
    EXPECT_THAT(query->constraint_.properties, UnorderedElementsAre(ast_generator.Prop("prop")));
    EXPECT_TRUE(query->constraint_.type_constraint.has_value());
    EXPECT_EQ(query->constraint_.type_constraint, memgraph::storage::TypeConstraintKind::STRING);
  }
}

TEST_P(CypherMainVisitorTest, DropConstraint) {
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<ConstraintQuery *>(
        ast_generator.ParseQuery("DROP CONSTRAINT ON (n:label) ASSERT EXISTS(n.prop1)"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::DROP);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::EXISTS);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("label"));
    EXPECT_THAT(query->constraint_.properties, UnorderedElementsAre(ast_generator.Prop("prop1")));
  }
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<ConstraintQuery *>(
        ast_generator.ParseQuery("DROP CONSTRAINT ON (n:label) ASSERT EXISTS(n.prop1, n.prop2)"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::DROP);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::EXISTS);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("label"));
    EXPECT_THAT(query->constraint_.properties,
                UnorderedElementsAre(ast_generator.Prop("prop1"), ast_generator.Prop("prop2")));
  }
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<ConstraintQuery *>(
        ast_generator.ParseQuery("DROP CONSTRAINT ON (n:label) ASSERT n.prop1 IS UNIQUE"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::DROP);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::UNIQUE);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("label"));
    EXPECT_THAT(query->constraint_.properties, UnorderedElementsAre(ast_generator.Prop("prop1")));
  }
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<ConstraintQuery *>(
        ast_generator.ParseQuery("DROP CONSTRAINT ON (n:label) ASSERT n.prop1, n.prop2 IS UNIQUE"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::DROP);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::UNIQUE);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("label"));
    EXPECT_THAT(query->constraint_.properties,
                UnorderedElementsAre(ast_generator.Prop("prop1"), ast_generator.Prop("prop2")));
  }
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<ConstraintQuery *>(
        ast_generator.ParseQuery("DROP CONSTRAINT ON (n:label) ASSERT (n.prop1) IS NODE KEY"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::DROP);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::NODE_KEY);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("label"));
    EXPECT_THAT(query->constraint_.properties, UnorderedElementsAre(ast_generator.Prop("prop1")));
  }
  {
    auto &ast_generator = *GetParam();
    auto *query =
        dynamic_cast<ConstraintQuery *>(ast_generator.ParseQuery("DROP CONSTRAINT ON (n:label) ASSERT "
                                                                 "(n.prop1, n.prop2) IS NODE KEY"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::DROP);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::NODE_KEY);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("label"));
    EXPECT_THAT(query->constraint_.properties,
                UnorderedElementsAre(ast_generator.Prop("prop1"), ast_generator.Prop("prop2")));
  }
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<ConstraintQuery *>(
        ast_generator.ParseQuery("DROP CONSTRAINT ON (n:label) ASSERT n.prop IS TYPED STRING;"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::DROP);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::TYPE);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("label"));
    EXPECT_THAT(query->constraint_.properties, UnorderedElementsAre(ast_generator.Prop("prop")));
    EXPECT_TRUE(query->constraint_.type_constraint.has_value());
    EXPECT_EQ(query->constraint_.type_constraint, memgraph::storage::TypeConstraintKind::STRING);
  }
}

TEST_P(CypherMainVisitorTest, CreateConstraintAlternativeUniqueNode) {
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<ConstraintQuery *>(
        ast_generator.ParseQuery("CREATE CONSTRAINT book_isbn FOR (book:Book) REQUIRE book.isbn IS UNIQUE"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::CREATE);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::UNIQUE);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("Book"));
    EXPECT_THAT(query->constraint_.properties, UnorderedElementsAre(ast_generator.Prop("isbn")));
  }
  {
    // without name
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<ConstraintQuery *>(
        ast_generator.ParseQuery("CREATE CONSTRAINT FOR (book:Book) REQUIRE book.isbn IS UNIQUE"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::CREATE);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::UNIQUE);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("Book"));
    EXPECT_THAT(query->constraint_.properties, UnorderedElementsAre(ast_generator.Prop("isbn")));
  }
  {
    // composite
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<ConstraintQuery *>(ast_generator.ParseQuery(
        "CREATE CONSTRAINT book_title_year FOR (book:Book) REQUIRE (book.title, book.publicationYear) IS UNIQUE"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::CREATE);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::UNIQUE);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("Book"));
    EXPECT_THAT(query->constraint_.properties,
                UnorderedElementsAre(ast_generator.Prop("title"), ast_generator.Prop("publicationYear")));
  }
}

TEST_P(CypherMainVisitorTest, CreateConstraintAlternativeUniqueEdgeNotSupported) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT sequels FOR ()-[s:SEQUEL_OF]-() REQUIRE s.order IS UNIQUE"),
               SemanticException);
}

TEST_P(CypherMainVisitorTest, CreateConstraintAlternativeUniqueWrongVariable) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT FOR (n:Book) REQUIRE m.isbn IS UNIQUE"), SemanticException);
}

TEST_P(CypherMainVisitorTest, CreateConstraintAlternativeExistenceNode) {
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<ConstraintQuery *>(
        ast_generator.ParseQuery("CREATE CONSTRAINT author_name FOR (author:Author) REQUIRE author.name IS NOT NULL"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::CREATE);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::EXISTS);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("Author"));
    EXPECT_THAT(query->constraint_.properties, UnorderedElementsAre(ast_generator.Prop("name")));
  }
  {
    // without name
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<ConstraintQuery *>(
        ast_generator.ParseQuery("CREATE CONSTRAINT FOR (author:Author) REQUIRE author.name IS NOT NULL"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::CREATE);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::EXISTS);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("Author"));
    EXPECT_THAT(query->constraint_.properties, UnorderedElementsAre(ast_generator.Prop("name")));
  }
}

TEST_P(CypherMainVisitorTest, CreateConstraintAlternativeExistenceEdgeNotSupported) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(
      ast_generator.ParseQuery("CREATE CONSTRAINT wrote_year FOR ()-[wrote:WROTE]-() REQUIRE wrote.year IS NOT NULL"),
      SemanticException);
}

TEST_P(CypherMainVisitorTest, CreateConstraintAlternativeExistenceWrongVariable) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT FOR (n:Author) REQUIRE m.name IS NOT NULL"),
               SemanticException);
}

TEST_P(CypherMainVisitorTest, CreateConstraintAlternativeTypeNode) {
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<ConstraintQuery *>(
        ast_generator.ParseQuery("CREATE CONSTRAINT movie_title FOR (movie:Movie) REQUIRE movie.title IS :: STRING"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::CREATE);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::TYPE);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("Movie"));
    EXPECT_THAT(query->constraint_.properties, UnorderedElementsAre(ast_generator.Prop("title")));
    EXPECT_TRUE(query->constraint_.type_constraint.has_value());
    EXPECT_EQ(query->constraint_.type_constraint, memgraph::storage::TypeConstraintKind::STRING);
  }
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<ConstraintQuery *>(
        ast_generator.ParseQuery("CREATE CONSTRAINT FOR (movie:Movie) REQUIRE movie.year IS :: INTEGER"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->action_type_, ConstraintQuery::ActionType::CREATE);
    EXPECT_EQ(query->constraint_.type, Constraint::Type::TYPE);
    EXPECT_EQ(query->constraint_.label, ast_generator.Label("Movie"));
    EXPECT_THAT(query->constraint_.properties, UnorderedElementsAre(ast_generator.Prop("year")));
    EXPECT_TRUE(query->constraint_.type_constraint.has_value());
    EXPECT_EQ(query->constraint_.type_constraint, memgraph::storage::TypeConstraintKind::INTEGER);
  }
}

TEST_P(CypherMainVisitorTest, CreateConstraintAlternativeTypeEdgeNotSupported) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(
      ast_generator.ParseQuery("CREATE CONSTRAINT part_of FOR ()-[part:PART_OF]-() REQUIRE part.order IS :: INTEGER"),
      SemanticException);
}

TEST_P(CypherMainVisitorTest, CreateConstraintAlternativeTypeWrongVariable) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("CREATE CONSTRAINT FOR (n:Movie) REQUIRE m.title IS :: STRING"),
               SemanticException);
}

TEST_P(CypherMainVisitorTest, RegexMatch) {
  {
    auto &ast_generator = *GetParam();
    auto *query =
        dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH (n) WHERE n.name =~ \".*bla.*\" RETURN n.name"));
    ASSERT_TRUE(query);
    ASSERT_TRUE(query->single_query_);
    auto *single_query = query->single_query_;
    ASSERT_EQ(single_query->clauses_.size(), 2U);
    auto *match_clause = dynamic_cast<Match *>(single_query->clauses_[0]);
    ASSERT_TRUE(match_clause);
    auto *regex_match = dynamic_cast<RegexMatch *>(match_clause->where_->expression_);
    ASSERT_TRUE(regex_match);
    ASSERT_TRUE(dynamic_cast<PropertyLookup *>(regex_match->string_expr_));
    ast_generator.CheckLiteral(regex_match->regex_, ".*bla.*");
    CheckRWType(query, kRead);
  }
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN \"text\" =~ \".*bla.*\""));
    ASSERT_TRUE(query);
    ASSERT_TRUE(query->single_query_);
    auto *single_query = query->single_query_;
    ASSERT_EQ(single_query->clauses_.size(), 1U);
    auto *return_clause = dynamic_cast<Return *>(single_query->clauses_[0]);
    ASSERT_TRUE(return_clause);
    ASSERT_EQ(return_clause->body_.named_expressions.size(), 1U);
    auto *named_expression = return_clause->body_.named_expressions[0];
    auto *regex_match = dynamic_cast<RegexMatch *>(named_expression->expression_);
    ASSERT_TRUE(regex_match);
    ast_generator.CheckLiteral(regex_match->string_expr_, "text");
    ast_generator.CheckLiteral(regex_match->regex_, ".*bla.*");
    CheckRWType(query, kRead);
  }
}

// NOLINTNEXTLINE(hicpp-special-member-functions)
TEST_P(CypherMainVisitorTest, DumpDatabase) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<DumpQuery *>(ast_generator.ParseQuery("DUMP DATABASE"));
  ASSERT_TRUE(query);
}

TEST_P(CypherMainVisitorTest, CallProcedureWithDotsInName) {
  AddProc(*mock_module_with_dots_in_name, "proc", {}, {"res"}, GraphAccess::Write);
  auto &ast_generator = *GetParam();

  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("CALL mock_module.with.dots.in.name.proc() YIELD res"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *call_proc = dynamic_cast<CallProcedure *>(single_query->clauses_[0]);
  ASSERT_TRUE(call_proc);
  EXPECT_EQ(call_proc->procedure_name_, "mock_module.with.dots.in.name.proc");
  ASSERT_TRUE(call_proc->arguments_.empty());
  std::vector<std::string> identifier_names;
  identifier_names.reserve(call_proc->result_identifiers_.size());
  for (const auto *identifier : call_proc->result_identifiers_) {
    ASSERT_TRUE(identifier->user_declared_);
    identifier_names.push_back(identifier->name_);
  }
  std::vector<std::string> expected_names{"res"};
  ASSERT_EQ(identifier_names, expected_names);
  ASSERT_EQ(identifier_names, call_proc->result_fields_);
  CheckRWType(query, kWrite);
}

TEST_P(CypherMainVisitorTest, CallProcedureWithDashesInName) {
  AddProc(*mock_module, "proc-with-dashes", {}, {"res"}, GraphAccess::Read);
  auto &ast_generator = *GetParam();

  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("CALL `mock_module.proc-with-dashes`() YIELD res"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *call_proc = dynamic_cast<CallProcedure *>(single_query->clauses_[0]);
  ASSERT_TRUE(call_proc);
  EXPECT_EQ(call_proc->procedure_name_, "mock_module.proc-with-dashes");
  ASSERT_TRUE(call_proc->arguments_.empty());
  std::vector<std::string> identifier_names;
  identifier_names.reserve(call_proc->result_identifiers_.size());
  for (const auto *identifier : call_proc->result_identifiers_) {
    ASSERT_TRUE(identifier->user_declared_);
    identifier_names.push_back(identifier->name_);
  }
  std::vector<std::string> expected_names{"res"};
  ASSERT_EQ(identifier_names, expected_names);
  ASSERT_EQ(identifier_names, call_proc->result_fields_);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, CallProcedureWithYieldSomeFields) {
  auto &ast_generator = *GetParam();
  auto check_proc = [this, &ast_generator](const GraphAccess access) {
    const auto proc_name = std::string{"proc_"} + ProcNameFor(access);
    SCOPED_TRACE(proc_name);
    const auto fully_qualified_proc_name = std::string{"mock_module."} + proc_name;
    AddProc(*mock_module, proc_name.c_str(), {}, {"fst", "field-with-dashes", "last_field"}, access);
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(
        fmt::format("CALL {}() YIELD fst, `field-with-dashes`, last_field", fully_qualified_proc_name)));
    ASSERT_TRUE(query);
    ASSERT_TRUE(query->single_query_);
    auto *single_query = query->single_query_;
    ASSERT_EQ(single_query->clauses_.size(), 1U);
    auto *call_proc = dynamic_cast<CallProcedure *>(single_query->clauses_[0]);
    ASSERT_TRUE(call_proc);
    ASSERT_EQ(call_proc->graph_access_, access);
    ASSERT_EQ(call_proc->procedure_name_, fully_qualified_proc_name);
    ASSERT_TRUE(call_proc->arguments_.empty());
    ASSERT_EQ(call_proc->result_fields_.size(), 3U);
    ASSERT_EQ(call_proc->result_identifiers_.size(), call_proc->result_fields_.size());
    std::vector<std::string> identifier_names;
    identifier_names.reserve(call_proc->result_identifiers_.size());
    for (const auto *identifier : call_proc->result_identifiers_) {
      ASSERT_TRUE(identifier->user_declared_);
      identifier_names.push_back(identifier->name_);
    }
    std::vector<std::string> expected_names{"fst", "field-with-dashes", "last_field"};
    ASSERT_EQ(identifier_names, expected_names);
    ASSERT_EQ(identifier_names, call_proc->result_fields_);
    CheckRWType(query, access == GraphAccess::Write ? kWrite : kRead);
  };
  check_proc(GraphAccess::None);
  check_proc(GraphAccess::Read);
  check_proc(GraphAccess::Write);
}

TEST_P(CypherMainVisitorTest, CallProcedureWithYieldAliasedFields) {
  AddProc(*mock_module, "proc", {}, {"fst", "snd", "thrd"}, GraphAccess::Read);
  auto &ast_generator = *GetParam();

  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("CALL mock_module.proc() YIELD fst AS res1, snd AS "
                                                           "`result-with-dashes`, thrd AS last_result"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *call_proc = dynamic_cast<CallProcedure *>(single_query->clauses_[0]);
  ASSERT_TRUE(call_proc);
  ASSERT_EQ(call_proc->procedure_name_, "mock_module.proc");
  ASSERT_TRUE(call_proc->arguments_.empty());
  ASSERT_EQ(call_proc->result_fields_.size(), 3U);
  ASSERT_EQ(call_proc->result_identifiers_.size(), call_proc->result_fields_.size());
  std::vector<std::string> identifier_names;
  identifier_names.reserve(call_proc->result_identifiers_.size());
  for (const auto *identifier : call_proc->result_identifiers_) {
    ASSERT_TRUE(identifier->user_declared_);
    identifier_names.push_back(identifier->name_);
  }
  std::vector<std::string> aliased_names{"res1", "result-with-dashes", "last_result"};
  ASSERT_EQ(identifier_names, aliased_names);
  std::vector<std::string> field_names{"fst", "snd", "thrd"};
  ASSERT_EQ(call_proc->result_fields_, field_names);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, CallProcedureWithYieldWhere) {
  AddProc(*mock_module, "proc", {}, {"res"}, GraphAccess::Read);
  auto &ast_generator = *GetParam();

  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("CALL mock_module.proc() YIELD res WHERE res > 0"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *call_proc = dynamic_cast<CallProcedure *>(single_query->clauses_[0]);
  ASSERT_TRUE(call_proc);
  ASSERT_EQ(call_proc->procedure_name_, "mock_module.proc");
  ASSERT_EQ(call_proc->result_fields_.size(), 1U);
  ASSERT_EQ(call_proc->result_fields_[0], "res");
  ASSERT_TRUE(call_proc->where_);
  ASSERT_TRUE(call_proc->where_->expression_);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, CallProcedureWithArguments) {
  AddProc(*mock_module, "proc", {"arg1", "arg2", "arg3"}, {"res"}, GraphAccess::Read);
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("CALL mock_module.proc(0, 1, 2) YIELD res"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *call_proc = dynamic_cast<CallProcedure *>(single_query->clauses_[0]);
  ASSERT_TRUE(call_proc);
  ASSERT_EQ(call_proc->procedure_name_, "mock_module.proc");
  ASSERT_EQ(call_proc->arguments_.size(), 3U);
  for (int64_t i = 0; i < 3; ++i) {
    ast_generator.CheckLiteral(call_proc->arguments_[i], i);
  }
  std::vector<std::string> identifier_names;
  identifier_names.reserve(call_proc->result_identifiers_.size());
  for (const auto *identifier : call_proc->result_identifiers_) {
    ASSERT_TRUE(identifier->user_declared_);
    identifier_names.push_back(identifier->name_);
  }
  std::vector<std::string> expected_names{"res"};
  ASSERT_EQ(identifier_names, expected_names);
  ASSERT_EQ(identifier_names, call_proc->result_fields_);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, CallProcedureYieldAsterisk) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("CALL mg.procedures() YIELD *"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *call_proc = dynamic_cast<CallProcedure *>(single_query->clauses_[0]);
  ASSERT_TRUE(call_proc);
  ASSERT_EQ(call_proc->procedure_name_, "mg.procedures");
  ASSERT_TRUE(call_proc->arguments_.empty());
  std::vector<std::string> identifier_names;
  identifier_names.reserve(call_proc->result_identifiers_.size());
  for (const auto *identifier : call_proc->result_identifiers_) {
    ASSERT_TRUE(identifier->user_declared_);
    identifier_names.push_back(identifier->name_);
  }
  ASSERT_THAT(identifier_names, UnorderedElementsAre("name", "signature", "is_write", "path", "is_editable"));
  ASSERT_EQ(identifier_names, call_proc->result_fields_);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, CallProcedureYieldAsteriskReturnAsterisk) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("CALL mg.procedures() YIELD * RETURN *"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 2U);
  auto *ret = dynamic_cast<Return *>(single_query->clauses_[1]);
  ASSERT_TRUE(ret);
  ASSERT_TRUE(ret->body_.all_identifiers);
  auto *call_proc = dynamic_cast<CallProcedure *>(single_query->clauses_[0]);
  ASSERT_TRUE(call_proc);
  ASSERT_EQ(call_proc->procedure_name_, "mg.procedures");
  ASSERT_TRUE(call_proc->arguments_.empty());
  std::vector<std::string> identifier_names;
  identifier_names.reserve(call_proc->result_identifiers_.size());
  for (const auto *identifier : call_proc->result_identifiers_) {
    ASSERT_TRUE(identifier->user_declared_);
    identifier_names.push_back(identifier->name_);
  }
  ASSERT_THAT(identifier_names, UnorderedElementsAre("name", "signature", "is_write", "path", "is_editable"));
  ASSERT_EQ(identifier_names, call_proc->result_fields_);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, CallProcedureWithoutYield) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("CALL mg.load_all()"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *call_proc = dynamic_cast<CallProcedure *>(single_query->clauses_[0]);
  ASSERT_TRUE(call_proc);
  ASSERT_EQ(call_proc->procedure_name_, "mg.load_all");
  ASSERT_TRUE(call_proc->arguments_.empty());
  ASSERT_TRUE(call_proc->result_fields_.empty());
  ASSERT_TRUE(call_proc->result_identifiers_.empty());
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, CallProcedureWithMemoryLimitWithoutYield) {
  auto &ast_generator = *GetParam();
  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("CALL mg.load_all() PROCEDURE MEMORY LIMIT 32 KB"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *call_proc = dynamic_cast<CallProcedure *>(single_query->clauses_[0]);
  ASSERT_TRUE(call_proc);
  ASSERT_EQ(call_proc->procedure_name_, "mg.load_all");
  ASSERT_TRUE(call_proc->arguments_.empty());
  ASSERT_TRUE(call_proc->result_fields_.empty());
  ASSERT_TRUE(call_proc->result_identifiers_.empty());
  ast_generator.CheckLiteral(call_proc->memory_limit_, 32);
  ASSERT_EQ(call_proc->memory_scale_, 1024);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, CallProcedureWithMemoryUnlimitedWithoutYield) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("CALL mg.load_all() PROCEDURE MEMORY UNLIMITED"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *call_proc = dynamic_cast<CallProcedure *>(single_query->clauses_[0]);
  ASSERT_TRUE(call_proc);
  ASSERT_EQ(call_proc->procedure_name_, "mg.load_all");
  ASSERT_TRUE(call_proc->arguments_.empty());
  ASSERT_TRUE(call_proc->result_fields_.empty());
  ASSERT_TRUE(call_proc->result_identifiers_.empty());
  ASSERT_FALSE(call_proc->memory_limit_);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, CallProcedureWithMemoryLimit) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(
      ast_generator.ParseQuery("CALL mg.procedures() PROCEDURE MEMORY LIMIT 32 MB YIELD name"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *call_proc = dynamic_cast<CallProcedure *>(single_query->clauses_[0]);
  ASSERT_TRUE(call_proc);
  ASSERT_EQ(call_proc->procedure_name_, "mg.procedures");
  ASSERT_TRUE(call_proc->arguments_.empty());
  std::vector<std::string> identifier_names;
  identifier_names.reserve(call_proc->result_identifiers_.size());
  for (const auto *identifier : call_proc->result_identifiers_) {
    ASSERT_TRUE(identifier->user_declared_);
    identifier_names.push_back(identifier->name_);
  }
  std::vector<std::string> expected_names{"name"};
  ASSERT_EQ(identifier_names, expected_names);
  ASSERT_EQ(identifier_names, call_proc->result_fields_);
  ast_generator.CheckLiteral(call_proc->memory_limit_, 32);
  ASSERT_EQ(call_proc->memory_scale_, 1024 * 1024);
  CheckRWType(query, kRead);
}

TEST_P(CypherMainVisitorTest, CallProcedureWithMemoryUnlimited) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(
      ast_generator.ParseQuery("CALL mg.procedures() PROCEDURE MEMORY UNLIMITED YIELD name"));
  ASSERT_TRUE(query);
  ASSERT_TRUE(query->single_query_);
  auto *single_query = query->single_query_;
  ASSERT_EQ(single_query->clauses_.size(), 1U);
  auto *call_proc = dynamic_cast<CallProcedure *>(single_query->clauses_[0]);
  ASSERT_TRUE(call_proc);
  ASSERT_EQ(call_proc->procedure_name_, "mg.procedures");
  ASSERT_TRUE(call_proc->arguments_.empty());
  std::vector<std::string> identifier_names;
  identifier_names.reserve(call_proc->result_identifiers_.size());
  for (const auto *identifier : call_proc->result_identifiers_) {
    ASSERT_TRUE(identifier->user_declared_);
    identifier_names.push_back(identifier->name_);
  }
  std::vector<std::string> expected_names{"name"};
  ASSERT_EQ(identifier_names, expected_names);
  ASSERT_EQ(identifier_names, call_proc->result_fields_);
  ASSERT_FALSE(call_proc->memory_limit_);
  CheckRWType(query, kRead);
}

namespace {
template <typename TException = SyntaxException>
void TestInvalidQuery(const auto &query, Base &ast_generator) {
  SCOPED_TRACE(query);
  EXPECT_THROW(ast_generator.ParseQuery(query), TException) << query;
}

template <typename TException = SyntaxException>
void TestInvalidQueryWithMessage(const auto &query, Base &ast_generator, const std::string_view message) {
  bool exception_is_thrown = false;
  try {
    ast_generator.ParseQuery(query);
  } catch (const TException &se) {
    EXPECT_EQ(std::string_view{se.what()}, message);
    exception_is_thrown = true;
  } catch (...) {
    FAIL() << "Unexpected exception";
  }
  EXPECT_TRUE(exception_is_thrown);
}

void CheckParsedCallProcedure(const CypherQuery &query, Base &ast_generator,
                              const std::string_view fully_qualified_proc_name,
                              const std::vector<std::string_view> &args, const GraphAccess access,
                              const size_t clauses_size, const size_t call_procedure_index) {
  ASSERT_NE(query.single_query_, nullptr);
  auto *single_query = query.single_query_;
  EXPECT_EQ(single_query->clauses_.size(), clauses_size);
  ASSERT_FALSE(single_query->clauses_.empty());
  ASSERT_LT(call_procedure_index, clauses_size);
  auto *call_proc = dynamic_cast<CallProcedure *>(single_query->clauses_[call_procedure_index]);
  ASSERT_NE(call_proc, nullptr);
  EXPECT_EQ(call_proc->procedure_name_, fully_qualified_proc_name);
  EXPECT_TRUE(call_proc->arguments_.empty());
  EXPECT_EQ(call_proc->result_fields_.size(), 2U);
  EXPECT_EQ(call_proc->result_identifiers_.size(), call_proc->result_fields_.size());
  std::vector<std::string> identifier_names;
  identifier_names.reserve(call_proc->result_identifiers_.size());
  for (const auto *identifier : call_proc->result_identifiers_) {
    EXPECT_TRUE(identifier->user_declared_);
    identifier_names.push_back(identifier->name_);
  }
  std::vector<std::string> args_as_str{};
  std::transform(args.begin(), args.end(), std::back_inserter(args_as_str), [](const std::string_view arg) {
    return std::string{arg};
  });
  EXPECT_EQ(identifier_names, args_as_str);
  EXPECT_EQ(identifier_names, call_proc->result_fields_);
  ASSERT_EQ(call_proc->graph_access_, access);
};
}  // namespace

TEST_P(CypherMainVisitorTest, StandaloneClauseAfterReturn) {
  auto &ast_generator = *GetParam();
  TestInvalidQueryWithMessage<SemanticException>("UNWIND [1] AS a RETURN a LIMIT 1 ORDER BY a",
                                                 ast_generator,
                                                 "RETURN takes ORDER BY, SKIP and LIMIT once each, in that order.");
  TestInvalidQueryWithMessage<SemanticException>(
      "UNWIND [1] AS a RETURN a WITH a RETURN a", ast_generator, "RETURN can't be put before WITH.");
}

TEST_P(CypherMainVisitorTest, StandaloneClauseEndsQuery) {
  auto &ast_generator = *GetParam();
  for (const auto *query : {"UNWIND [1] AS a ORDER BY a",
                            "UNWIND [1] AS a CREATE (:T {v: a}) LIMIT 1",
                            "UNWIND [1] AS a CALL (a) { CREATE (:T) } ORDER BY a",
                            "CALL () { UNWIND [1] AS a CALL (a) { CREATE (:T) } LIMIT 1 } RETURN 1 AS z"}) {
    SCOPED_TRACE(query);
    TestInvalidQueryWithMessage<SemanticException>(
        query, ast_generator, "A query cannot end with ORDER BY, SKIP or LIMIT; add a RETURN clause.");
  }
  TestInvalidQueryWithMessage<SemanticException>(
      "UNWIND [1] AS a WITH a", ast_generator, "Query should either create or update something, or return results!");
  // Only a standalone clause is refused after a writing CALL; a trailing WITH there stays accepted.
  EXPECT_NO_THROW(ast_generator.ParseQuery("UNWIND [1] AS a CALL (a) { CREATE (:T) } WITH a"));
  // EXISTS and COUNT bodies may end with a standalone clause.
  EXPECT_NO_THROW(ast_generator.ParseQuery("RETURN EXISTS { UNWIND [1] AS a LIMIT 1 } AS e"));
  EXPECT_NO_THROW(ast_generator.ParseQuery("RETURN COUNT { UNWIND [1, 2, 3] AS a SKIP 1 } AS c"));
}

TEST_P(CypherMainVisitorTest, StandaloneClauseEndsUpdatePart) {
  auto &ast_generator = *GetParam();
  // As WITH does, a standalone clause after an update lets a read clause follow.
  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("UNWIND [1] AS a CREATE (t:T) LIMIT 1 MATCH (n) RETURN n"));
  ASSERT_TRUE(query);
  EXPECT_EQ(ClauseNames(*query->single_query_),
            (std::vector<std::string>{"Unwind", "Create", "With", "Match", "Return"}));
}

TEST_P(CypherMainVisitorTest, CallProcedureMultipleQueryPartsAfter) {
  auto &ast_generator = *GetParam();
  static constexpr std::string_view fst{"fst"};
  static constexpr std::string_view snd{"snd"};
  const std::vector args{fst, snd};

  const auto read_proc = CreateProcByType(GraphAccess::Read, args);
  const auto write_proc = CreateProcByType(GraphAccess::Write, args);

  const auto check_parsed_call_proc = [&ast_generator, &args](const CypherQuery &query,
                                                              const std::string_view fully_qualified_proc_name,
                                                              const GraphAccess access,
                                                              const size_t clause_size) {
    CheckParsedCallProcedure(query, ast_generator, fully_qualified_proc_name, args, access, clause_size, 0);
  };
  {
    SCOPED_TRACE("Read query part");
    {
      SCOPED_TRACE("With WITH");
      static constexpr std::string_view kQueryWithWith{"CALL {}() YIELD {},{} WITH {},{} UNWIND {} as u RETURN u"};
      static constexpr size_t kQueryParts{4};
      {
        SCOPED_TRACE("Write proc");
        const auto query_str = fmt::format(kQueryWithWith, write_proc, fst, snd, fst, snd, fst);
        TestInvalidQueryWithMessage<SemanticException>(
            query_str,
            ast_generator,
            "WITH can't be put after calling a writeable procedure, only RETURN clause can be put after.");
      }
      {
        SCOPED_TRACE("Write proc, standalone ORDER BY");
        TestInvalidQueryWithMessage<SemanticException>(
            fmt::format("CALL {}() YIELD {},{} ORDER BY {} RETURN {}", write_proc, fst, snd, fst, fst),
            ast_generator,
            "ORDER BY, SKIP and LIMIT can't be put after calling a writeable procedure, only RETURN clause can be put "
            "after.");
      }
      {
        SCOPED_TRACE("Read proc");
        const auto query_str = fmt::format(kQueryWithWith, read_proc, fst, snd, fst, snd, fst);
        const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query_str));
        ASSERT_NE(query, nullptr);
        check_parsed_call_proc(*query, read_proc, GraphAccess::Read, kQueryParts);
      }
      {
        SCOPED_TRACE("Read proc, standalone ORDER BY");
        const auto query_str =
            fmt::format("CALL {}() YIELD {},{} ORDER BY {} RETURN {}", read_proc, fst, snd, fst, fst);
        const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query_str));
        ASSERT_NE(query, nullptr);
        check_parsed_call_proc(*query, read_proc, GraphAccess::Read, 3);
      }
    }
    {
      SCOPED_TRACE("Without WITH");
      static constexpr std::string_view kQueryWithoutWith{"CALL {}() YIELD {},{} UNWIND {} as u RETURN u"};
      static constexpr size_t kQueryParts{3};
      {
        SCOPED_TRACE("Write proc");
        const auto query_str = fmt::format(kQueryWithoutWith, write_proc, fst, snd, fst);
        TestInvalidQueryWithMessage<SemanticException>(
            query_str,
            ast_generator,
            "UNWIND can't be put after calling a writeable procedure, only RETURN clause can be put after.");
      }
      {
        SCOPED_TRACE("Read proc");
        const auto query_str = fmt::format(kQueryWithoutWith, read_proc, fst, snd, fst);
        const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query_str));
        ASSERT_NE(query, nullptr);
        check_parsed_call_proc(*query, read_proc, GraphAccess::Read, kQueryParts);
      }
    }
  }
  {
    SCOPED_TRACE("Write query part");
    {
      SCOPED_TRACE("With WITH");
      static constexpr std::string_view kQueryWithWith{
          "CALL {}() YIELD {},{} WITH {},{} CREATE(n {{prop : {}}}) RETURN n"};
      static constexpr size_t kQueryParts{4};
      {
        SCOPED_TRACE("Write proc");
        const auto query_str = fmt::format(kQueryWithWith, write_proc, fst, snd, fst, snd, fst);
        TestInvalidQueryWithMessage<SemanticException>(
            query_str,
            ast_generator,
            "WITH can't be put after calling a writeable procedure, only RETURN clause can be put after.");
      }
      {
        SCOPED_TRACE("Read proc");
        const auto query_str = fmt::format(kQueryWithWith, read_proc, fst, snd, fst, snd, fst);
        const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query_str));
        ASSERT_NE(query, nullptr);
        check_parsed_call_proc(*query, read_proc, GraphAccess::Read, kQueryParts);
      }
    }
    {
      SCOPED_TRACE("Without WITH");
      static constexpr std::string_view kQueryWithoutWith{"CALL {}() YIELD {},{} CREATE(n {{prop : {}}}) RETURN n"};
      static constexpr size_t kQueryParts{3};
      {
        SCOPED_TRACE("Write proc");
        const auto query_str = fmt::format(kQueryWithoutWith, write_proc, fst, snd, fst);
        TestInvalidQueryWithMessage<SemanticException>(
            query_str,
            ast_generator,
            "Update clause can't be put after calling a writeable procedure, only RETURN clause can be put after.");
      }
      {
        SCOPED_TRACE("Read proc");
        const auto query_str = fmt::format(kQueryWithoutWith, read_proc, fst, snd, fst, snd, fst);
        const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query_str));
        ASSERT_NE(query, nullptr);
        check_parsed_call_proc(*query, read_proc, GraphAccess::Read, kQueryParts);
      }
    }
  }
}

TEST_P(CypherMainVisitorTest, CallProcedureMultipleQueryPartsBefore) {
  auto &ast_generator = *GetParam();
  static constexpr std::string_view fst{"fst"};
  static constexpr std::string_view snd{"snd"};
  const std::vector args{fst, snd};

  const auto read_proc = CreateProcByType(GraphAccess::Read, args);
  const auto write_proc = CreateProcByType(GraphAccess::Write, args);

  const auto check_parsed_call_proc = [&ast_generator, &args](const CypherQuery &query,
                                                              const std::string_view fully_qualified_proc_name,
                                                              const GraphAccess access,
                                                              const size_t clause_size) {
    CheckParsedCallProcedure(
        query, ast_generator, fully_qualified_proc_name, args, access, clause_size, clause_size - 2);
  };
  {
    SCOPED_TRACE("Read query part");
    static constexpr std::string_view kQueryWithReadQueryPart{"MATCH (n) CALL {}() YIELD * RETURN *"};
    static constexpr size_t kQueryParts{3};
    {
      SCOPED_TRACE("Write proc");
      const auto query_str = fmt::format(kQueryWithReadQueryPart, write_proc);
      const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query_str));
      ASSERT_NE(query, nullptr);
      check_parsed_call_proc(*query, write_proc, GraphAccess::Write, kQueryParts);
      CheckRWType(query, kWrite);
    }
    {
      SCOPED_TRACE("Read proc");
      const auto query_str = fmt::format(kQueryWithReadQueryPart, read_proc);
      const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query_str));
      ASSERT_NE(query, nullptr);
      check_parsed_call_proc(*query, read_proc, GraphAccess::Read, kQueryParts);
      CheckRWType(query, kRead);
    }
  }
  {
    SCOPED_TRACE("Write query part");
    static constexpr std::string_view kQueryWithWriteQueryPart{"CREATE (n) WITH n CALL {}() YIELD * RETURN *"};
    static constexpr size_t kQueryParts{4};
    {
      SCOPED_TRACE("Write proc");
      const auto query_str = fmt::format(kQueryWithWriteQueryPart, write_proc, fst, snd, fst);
      TestInvalidQueryWithMessage<SemanticException>(
          query_str, ast_generator, "Write procedures cannot be used in queries that contains any update clauses!");
    }
    {
      SCOPED_TRACE("Read proc");
      const auto query_str = fmt::format(kQueryWithWriteQueryPart, read_proc, fst, snd, fst, snd, fst);
      const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query_str));
      ASSERT_NE(query, nullptr);
      check_parsed_call_proc(*query, read_proc, GraphAccess::Read, kQueryParts);
      CheckRWType(query, kWrite);
    }
  }
}

TEST_P(CypherMainVisitorTest, CallProcedureMultipleProcedures) {
  auto &ast_generator = *GetParam();
  static constexpr std::string_view fst{"fst"};
  static constexpr std::string_view snd{"snd"};
  const std::vector args{fst, snd};

  const auto read_proc = CreateProcByType(GraphAccess::Read, args);
  const auto write_proc = CreateProcByType(GraphAccess::Write, args);

  {
    SCOPED_TRACE("Read then write");
    const auto query_str = fmt::format("CALL {}() YIELD * CALL {}() YIELD * RETURN *", read_proc, write_proc);
    static constexpr size_t kQueryParts{3};
    const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query_str));
    ASSERT_NE(query, nullptr);

    CheckParsedCallProcedure(*query, ast_generator, read_proc, args, GraphAccess::Read, kQueryParts, 0);
    CheckParsedCallProcedure(*query, ast_generator, write_proc, args, GraphAccess::Write, kQueryParts, 1);
    CheckRWType(query, kWrite);
  }
  {
    SCOPED_TRACE("Write then read");
    const auto query_str = fmt::format("CALL {}() YIELD * CALL {}() YIELD * RETURN *", write_proc, read_proc);
    TestInvalidQueryWithMessage<SemanticException>(
        query_str,
        ast_generator,
        "CALL can't be put after calling a writeable procedure, only RETURN clause can be put after.");
  }
  {
    SCOPED_TRACE("Write twice");
    const auto query_str = fmt::format("CALL {}() YIELD * CALL {}() YIELD * RETURN *", write_proc, write_proc);
    TestInvalidQueryWithMessage<SemanticException>(
        query_str,
        ast_generator,
        "CALL can't be put after calling a writeable procedure, only RETURN clause can be put after.");
  }
}

TEST_P(CypherMainVisitorTest, CallProcedureFromSubquery) {
  auto &ast_generator = *GetParam();
  static constexpr std::string_view fst{"fst"};
  static constexpr std::string_view snd{"snd"};
  const std::vector args{fst, snd};

  const auto read_proc = CreateProcByType(GraphAccess::Read, args);
  const auto write_proc = CreateProcByType(GraphAccess::Write, args);

  {
    SCOPED_TRACE("Read query w read proc");
    const auto query_str = fmt::format("MATCH(n) CALL {{ CALL {}() YIELD * RETURN * }} RETURN 1", read_proc);
    const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query_str));
    ASSERT_NE(query, nullptr);
    CheckRWType(query, kRead);
  }
  {
    SCOPED_TRACE("Write query w read proc");
    const auto query_str = fmt::format("MERGE(n) CALL {{ CALL {}() YIELD * RETURN * }} RETURN 1", read_proc);
    const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query_str));
    ASSERT_NE(query, nullptr);
    CheckRWType(query, kWrite);
  }
  {
    SCOPED_TRACE("Read query w write proc");
    const auto query_str = fmt::format("MATCH(n) CALL {{ CALL {}() YIELD * RETURN * }} RETURN 1", write_proc);
    const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query_str));
    ASSERT_NE(query, nullptr);
    CheckRWType(query, kWrite);
  }
  {
    SCOPED_TRACE("Write query w write proc");
    const auto query_str = fmt::format("MERGE(n) CALL {{ CALL {}() YIELD * RETURN * }} RETURN 1", write_proc);
    const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query_str));
    ASSERT_NE(query, nullptr);
    CheckRWType(query, kWrite);
  }
}

TEST_P(CypherMainVisitorTest, IncorrectCallProcedure) {
  auto &ast_generator = *GetParam();
  ASSERT_THROW(ast_generator.ParseQuery("CALL proc-with-dashes()"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("CALL proc() yield field-with-dashes"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("CALL proc() yield field.with.dots"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("CALL proc() yield res AS result-with-dashes"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("CALL proc() yield res AS result.with.dots"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("WITH 42 AS x CALL not_standalone(x)"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("CALL procedure() YIELD"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("RETURN 42, CALL procedure() YIELD"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("RETURN 42, CALL procedure() YIELD res"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("RETURN 42 AS x CALL procedure() YIELD res"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("CALL proc.with.dots() MEMORY YIELD res"), SyntaxException);
  // mg.procedures returns something, so it needs to have a YIELD.
  ASSERT_THROW(ast_generator.ParseQuery("CALL mg.procedures()"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("CALL mg.procedures() PROCEDURE MEMORY UNLIMITED"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("CALL proc"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("CALL proc RETURN 42"), SyntaxException);
  // YIELD WHERE is now supported; unknown procedure triggers SemanticException.
  ASSERT_THROW(ast_generator.ParseQuery("CALL proc() YIELD res WHERE res > 42"), SemanticException);
  ASSERT_THROW(ast_generator.ParseQuery("CALL proc() YIELD res WHERE res > 42 RETURN *"), SemanticException);
}

TEST_P(CypherMainVisitorTest, TestLockPathQuery) {
  auto &ast_generator = *GetParam();

  const auto test_lock_path_query = [&](const std::string_view command, const LockPathQuery::Action action) {
    ASSERT_THROW(ast_generator.ParseQuery(command.data()), SyntaxException);

    {
      const std::string query = fmt::format("{} ME", command);
      ASSERT_THROW(ast_generator.ParseQuery(query), SyntaxException);
    }

    {
      const std::string query = fmt::format("{} DATA", command);
      ASSERT_THROW(ast_generator.ParseQuery(query), SyntaxException);
    }

    {
      const std::string query = fmt::format("{} DATA STUFF", command);
      ASSERT_THROW(ast_generator.ParseQuery(query), SyntaxException);
    }

    {
      const std::string query = fmt::format("{} DATA DIRECTORY", command);
      auto *parsed_query = dynamic_cast<LockPathQuery *>(ast_generator.ParseQuery(query));
      ASSERT_TRUE(parsed_query);
      EXPECT_EQ(parsed_query->action_, action);
    }

    {
      const std::string query = fmt::format("{} DATA DIRECTORY LOCK STATUS", command);
      ASSERT_THROW(ast_generator.ParseQuery(query), SyntaxException);
    }

    {
      const std::string query = fmt::format("{} DATA DIRECTORY STATUS", command);
      ASSERT_THROW(ast_generator.ParseQuery(query), SyntaxException);
    }
  };

  test_lock_path_query("LOCK", LockPathQuery::Action::LOCK_PATH);
  test_lock_path_query("UNLOCK", LockPathQuery::Action::UNLOCK_PATH);

  // Status test
  {
    const std::string query = "DATA DIRECTORY LOCK";
    ASSERT_THROW(ast_generator.ParseQuery(query), SyntaxException);
  }

  {
    const std::string query = "DATA LOCK STATUS";
    ASSERT_THROW(ast_generator.ParseQuery(query), SyntaxException);
  }

  {
    const std::string query = "DIRECTORY LOCK STATUS";
    ASSERT_THROW(ast_generator.ParseQuery(query), SyntaxException);
  }

  {
    const std::string query = "DATA DIRECTORY LOCK STATUS";
    auto *parsed_query = dynamic_cast<LockPathQuery *>(ast_generator.ParseQuery(query));
    ASSERT_TRUE(parsed_query);
    EXPECT_EQ(parsed_query->action_, LockPathQuery::Action::STATUS);
  }
}

TEST_P(CypherMainVisitorTest, TestLoadJsonlClause) {
  auto &ast_generator = *GetParam();
  {
    const std::string query = R"(LOAD JSONL FROM "file.json")";
    ASSERT_THROW(ast_generator.ParseQuery(query), SyntaxException);
  }

  {
    const std::string query = R"(LOAD JSONL FROM "file.json" AS x RETURN x)";
    auto *parsed_query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query));
    ASSERT_TRUE(parsed_query);
    auto *load_jsonl_clause = dynamic_cast<LoadJsonl *>(parsed_query->single_query_->clauses_[0]);
    ASSERT_TRUE(load_jsonl_clause);
  }
  {
    const std::string query =
        R"(LOAD JSONL FROM 'nodes.json' AS row CREATE (n:Person {id: row.id, name: row.name, age: row.age, city: row.city}))";
    auto *parsed_query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query));
    ASSERT_EQ(parsed_query->single_query_->clauses_.size(), 2);
    ASSERT_TRUE(parsed_query);
    auto *load_jsonl_clause = dynamic_cast<LoadJsonl *>(parsed_query->single_query_->clauses_[0]);
    ASSERT_TRUE(load_jsonl_clause);
  }
  {
    const std::string query =
        R"(LOAD JSONL FROM 'nodes.json' AS row MATCH (a:Person {id: row.START_ID}) MATCH (b:Person {id: row.END_ID}) CREATE (a)-[r:KNOWS {type: row.TYPE, since: row.since, strength: row.strength}]->(b))";
    auto *parsed_query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query));
    ASSERT_TRUE(parsed_query);
    ASSERT_EQ(parsed_query->single_query_->clauses_.size(), 4);
    auto *load_jsonl_clause = dynamic_cast<LoadJsonl *>(parsed_query->single_query_->clauses_[0]);
    ASSERT_TRUE(load_jsonl_clause);
    ASSERT_EQ(parsed_query->single_query_->clauses_.size(), 4);
  }
  {
    const std::string query =
        R"(LOAD JSONL FROM "file.jsonl" WITH CONFIG {'aws_region': 'eu-west-1', 'aws_access_key': 'acc_key', 'aws_secret_key': 'secret_key'} AS x RETURN x)";
    auto *parsed_query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query));
    ASSERT_TRUE(parsed_query);
    auto *load_jsonl_clause = dynamic_cast<LoadJsonl *>(parsed_query->single_query_->clauses_[0]);
    ASSERT_TRUE(load_jsonl_clause);

    auto const evaluate_config_map = [&ast_generator](std::unordered_map<Expression *, Expression *> const &config_map)
        -> std::unordered_map<std::string, std::string> {
      auto const expr_to_str = [&ast_generator](Expression *expression) {
        return std::string{ast_generator.GetLiteral(expression, ast_generator.context_.is_query_cached).ValueString()};
      };

      return ranges::views::transform(config_map,
                                      [&expr_to_str](auto const &expr_pair) {
                                        return std::pair{expr_to_str(expr_pair.first), expr_to_str(expr_pair.second)};
                                      }) |
             ranges::to<std::unordered_map<std::string, std::string>>;
    };

    auto const config_map = evaluate_config_map(load_jsonl_clause->configs_);
    ASSERT_EQ(config_map.size(), 3);
    ASSERT_EQ(config_map.at("aws_region"), "eu-west-1");
    ASSERT_EQ(config_map.at("aws_access_key"), "acc_key");
    ASSERT_EQ(config_map.at("aws_secret_key"), "secret_key");
  }
}

TEST_P(CypherMainVisitorTest, TestLoadParquetClause) {
  auto &ast_generator = *GetParam();
  {
    const std::string query = R"(LOAD PARQUET FROM "file.parquet")";
    ASSERT_THROW(ast_generator.ParseQuery(query), SyntaxException);
  }

  {
    const std::string query = R"(LOAD PARQUET FROM "file.parquet" AS x RETURN x)";
    auto *parsed_query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query));
    ASSERT_TRUE(parsed_query);
    auto *load_parquet_clause = dynamic_cast<LoadParquet *>(parsed_query->single_query_->clauses_[0]);
    ASSERT_TRUE(load_parquet_clause);
  }
  {
    const std::string query =
        R"(LOAD PARQUET FROM 'nodes.parquet' AS row CREATE (n:Person {id: row.id, name: row.name, age: row.age, city: row.city}))";
    auto *parsed_query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query));
    ASSERT_EQ(parsed_query->single_query_->clauses_.size(), 2);
    ASSERT_TRUE(parsed_query);
    auto *load_parquet_clause = dynamic_cast<LoadParquet *>(parsed_query->single_query_->clauses_[0]);
    ASSERT_TRUE(load_parquet_clause);
  }
  {
    const std::string query =
        R"(LOAD PARQUET FROM 'nodes.parquet' AS row MATCH (a:Person {id: row.START_ID}) MATCH (b:Person {id: row.END_ID}) CREATE (a)-[r:KNOWS {type: row.TYPE, since: row.since, strength: row.strength}]->(b))";
    auto *parsed_query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query));
    ASSERT_TRUE(parsed_query);
    ASSERT_EQ(parsed_query->single_query_->clauses_.size(), 4);
    auto *load_parquet_clause = dynamic_cast<LoadParquet *>(parsed_query->single_query_->clauses_[0]);
    ASSERT_TRUE(load_parquet_clause);
    ASSERT_EQ(parsed_query->single_query_->clauses_.size(), 4);
  }
  {
    const std::string query =
        R"(LOAD PARQUET FROM 'nodes.parquet' WITH CONFIG {'aws_region': 'eu-west-1', 'aws_access_key': 'acc_key', 'aws_secret_key': 'secret_key'} AS row CREATE (n:Person {id: row.id, name: row.name, age: row.age, city: row.city}))";
    auto *parsed_query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query));
    ASSERT_EQ(parsed_query->single_query_->clauses_.size(), 2);
    ASSERT_TRUE(parsed_query);
    auto *load_parquet_clause = dynamic_cast<LoadParquet *>(parsed_query->single_query_->clauses_[0]);
    ASSERT_TRUE(load_parquet_clause);

    auto const evaluate_config_map = [&ast_generator](std::unordered_map<Expression *, Expression *> const &config_map)
        -> std::unordered_map<std::string, std::string> {
      auto const expr_to_str = [&ast_generator](Expression *expression) {
        return std::string{ast_generator.GetLiteral(expression, ast_generator.context_.is_query_cached).ValueString()};
      };

      return ranges::views::transform(config_map,
                                      [&expr_to_str](auto const &expr_pair) {
                                        return std::pair{expr_to_str(expr_pair.first), expr_to_str(expr_pair.second)};
                                      }) |
             ranges::to<std::unordered_map<std::string, std::string>>;
    };

    auto const config_map = evaluate_config_map(load_parquet_clause->configs_);
    ASSERT_EQ(config_map.size(), 3);
    ASSERT_EQ(config_map.at("aws_region"), "eu-west-1");
    ASSERT_EQ(config_map.at("aws_access_key"), "acc_key");
    ASSERT_EQ(config_map.at("aws_secret_key"), "secret_key");
  }
}

TEST_P(CypherMainVisitorTest, TestLoadCsvClause) {
  auto &ast_generator = *GetParam();

  {
    const std::string query = R"(LOAD CSV FROM "file.csv")";
    ASSERT_THROW(ast_generator.ParseQuery(query), SyntaxException);
  }

  {
    const std::string query = R"(LOAD CSV FROM "file.csv" WITH)";
    ASSERT_THROW(ast_generator.ParseQuery(query), SyntaxException);
  }

  {
    const std::string query = R"(LOAD CSV FROM "file.csv" WITH HEADER)";
    ASSERT_THROW(ast_generator.ParseQuery(query), SyntaxException);
  }

  {
    const std::string query = R"(LOAD CSV FROM "file.csv" WITH HEADER DELIMITER ";")";
    ASSERT_THROW(ast_generator.ParseQuery(query), SyntaxException);
  }

  {
    const std::string query = R"(LOAD CSV FROM "file.csv" WITH HEADER DELIMITER ";" QUOTE "'")";
    ASSERT_THROW(ast_generator.ParseQuery(query), SyntaxException);
  }

  {
    const std::string query = R"(LOAD CSV FROM "file.csv" WITH HEADER DELIMITER ";" QUOTE "'" AS)";
    ASSERT_THROW(ast_generator.ParseQuery(query), SyntaxException);
  }

  {
    const std::string query = R"(LOAD CSV FROM file WITH HEADER IGNORE BAD DELIMITER ";" QUOTE "'" AS x)";
    ASSERT_THROW(ast_generator.ParseQuery(query), SyntaxException);
  }

  {
    const std::string query = R"(LOAD CSV FROM "file.csv" WITH HEADER IGNORE BAD DELIMITER 0 QUOTE "'" AS x)";
    ASSERT_THROW(ast_generator.ParseQuery(query), SemanticException);
  }

  {
    const std::string query = R"(LOAD CSV FROM "file.csv" WITH HEADER IGNORE BAD DELIMITER ";" QUOTE 0 AS x)";
    ASSERT_THROW(ast_generator.ParseQuery(query), SemanticException);
  }

  {
    // can't be a standalone clause
    const std::string query = R"(LOAD CSV FROM "file.csv" WITH HEADER IGNORE BAD DELIMITER ";" QUOTE "'" AS x)";
    ASSERT_THROW(ast_generator.ParseQuery(query), SemanticException);
  }

  {
    const std::string query =
        R"(LOAD CSV FROM "file.csv" WITH HEADER IGNORE BAD DELIMITER ";" QUOTE "'" AS x RETURN x)";
    auto *parsed_query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query));
    ASSERT_TRUE(parsed_query);
    auto *load_csv_clause = dynamic_cast<LoadCsv *>(parsed_query->single_query_->clauses_[0]);
    ASSERT_TRUE(load_csv_clause);
    ASSERT_TRUE(load_csv_clause->with_header_);
    ASSERT_TRUE(load_csv_clause->ignore_bad_);
  }

  {
    const std::string query =
        R"(LOAD CSV FROM "file.csv" WITH CONFIG {'aws_region': 'eu-west-1', 'aws_access_key': 'acc_key', 'aws_secret_key': 'secret_key'} WITH HEADER IGNORE BAD DELIMITER ";" QUOTE "'" AS x RETURN x)";
    auto *parsed_query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query));
    ASSERT_TRUE(parsed_query);
    auto *load_csv_clause = dynamic_cast<LoadCsv *>(parsed_query->single_query_->clauses_[0]);
    ASSERT_TRUE(load_csv_clause);
    ASSERT_TRUE(load_csv_clause->with_header_);
    ASSERT_TRUE(load_csv_clause->ignore_bad_);

    auto const evaluate_config_map = [&ast_generator](std::unordered_map<Expression *, Expression *> const &config_map)
        -> std::unordered_map<std::string, std::string> {
      auto const expr_to_str = [&ast_generator](Expression *expression) {
        return std::string{ast_generator.GetLiteral(expression, ast_generator.context_.is_query_cached).ValueString()};
      };

      return ranges::views::transform(config_map,
                                      [&expr_to_str](auto const &expr_pair) {
                                        return std::pair{expr_to_str(expr_pair.first), expr_to_str(expr_pair.second)};
                                      }) |
             ranges::to<std::unordered_map<std::string, std::string>>;
    };

    auto const config_map = evaluate_config_map(load_csv_clause->configs_);
    ASSERT_EQ(config_map.size(), 3);
    ASSERT_EQ(config_map.at("aws_region"), "eu-west-1");
    ASSERT_EQ(config_map.at("aws_access_key"), "acc_key");
    ASSERT_EQ(config_map.at("aws_secret_key"), "secret_key");
  }
}

TEST_P(CypherMainVisitorTest, MemoryLimit) {
  auto &ast_generator = *GetParam();

  ASSERT_THROW(ast_generator.ParseQuery("RETURN x QUE"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("RETURN x QUERY"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("RETURN x QUERY MEM"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("RETURN x QUERY MEMORY"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("RETURN x QUERY MEMORY LIM"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("RETURN x QUERY MEMORY LIMIT"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("RETURN x QUERY MEMORY LIMIT KB"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("RETURN x QUERY MEMORY LIMIT 12GB"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("QUERY MEMORY LIMIT 12KB RETURN x"), SyntaxException);

  {
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN x"));
    ASSERT_TRUE(query);
    ASSERT_FALSE(query->memory_limit_);
    CheckRWType(query, kRead);
  }

  {
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN x QUERY MEMORY LIMIT 12KB"));
    ASSERT_TRUE(query);
    ASSERT_TRUE(query->memory_limit_);
    ast_generator.CheckLiteral(query->memory_limit_, 12);
    ASSERT_EQ(query->memory_scale_, 1024U);
    CheckRWType(query, kRead);
  }

  {
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN x QUERY MEMORY LIMIT 12MB"));
    ASSERT_TRUE(query);
    ASSERT_TRUE(query->memory_limit_);
    ast_generator.CheckLiteral(query->memory_limit_, 12);
    ASSERT_EQ(query->memory_scale_, 1024U * 1024U);
    CheckRWType(query, kRead);
  }

  {
    auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("CALL mg.procedures() YIELD x RETURN x QUERY MEMORY LIMIT 12MB"));
    ASSERT_TRUE(query);
    ASSERT_TRUE(query->memory_limit_);
    ast_generator.CheckLiteral(query->memory_limit_, 12);
    ASSERT_EQ(query->memory_scale_, 1024U * 1024U);

    ASSERT_TRUE(query->single_query_);
    auto *single_query = query->single_query_;
    ASSERT_EQ(single_query->clauses_.size(), 2U);
    [[maybe_unused]] auto *call_proc = dynamic_cast<CallProcedure *>(single_query->clauses_[0]);
    CheckRWType(query, kRead);
  }

  {
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(
        "CALL mg.procedures() PROCEDURE MEMORY LIMIT 3KB YIELD x RETURN x QUERY MEMORY LIMIT 12MB"));
    ASSERT_TRUE(query);
    ASSERT_TRUE(query->memory_limit_);
    ast_generator.CheckLiteral(query->memory_limit_, 12);
    ASSERT_EQ(query->memory_scale_, 1024U * 1024U);

    ASSERT_TRUE(query->single_query_);
    auto *single_query = query->single_query_;
    ASSERT_EQ(single_query->clauses_.size(), 2U);
    auto *call_proc = dynamic_cast<CallProcedure *>(single_query->clauses_[0]);
    ASSERT_TRUE(call_proc->memory_limit_);
    ast_generator.CheckLiteral(call_proc->memory_limit_, 3);
    ASSERT_EQ(call_proc->memory_scale_, 1024U);
    CheckRWType(query, kRead);
  }

  {
    auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("CALL mg.procedures() PROCEDURE MEMORY LIMIT 3KB YIELD x RETURN x"));
    ASSERT_TRUE(query);
    ASSERT_FALSE(query->memory_limit_);

    ASSERT_TRUE(query->single_query_);
    auto *single_query = query->single_query_;
    ASSERT_EQ(single_query->clauses_.size(), 2U);
    auto *call_proc = dynamic_cast<CallProcedure *>(single_query->clauses_[0]);
    ASSERT_TRUE(call_proc->memory_limit_);
    ast_generator.CheckLiteral(call_proc->memory_limit_, 3);
    ASSERT_EQ(call_proc->memory_scale_, 1024U);
    CheckRWType(query, kRead);
  }

  {
    auto *query =
        dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("CALL mg.load_all() PROCEDURE MEMORY LIMIT 3KB"));
    ASSERT_TRUE(query);
    ASSERT_FALSE(query->memory_limit_);

    ASSERT_TRUE(query->single_query_);
    auto *single_query = query->single_query_;
    ASSERT_EQ(single_query->clauses_.size(), 1U);
    auto *call_proc = dynamic_cast<CallProcedure *>(single_query->clauses_[0]);
    ASSERT_TRUE(call_proc->memory_limit_);
    ast_generator.CheckLiteral(call_proc->memory_limit_, 3);
    ASSERT_EQ(call_proc->memory_scale_, 1024U);
    CheckRWType(query, kRead);
  }

  {
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("CALL mg.load_all() QUERY MEMORY LIMIT 3KB"));
    ASSERT_TRUE(query);
    ASSERT_TRUE(query->memory_limit_);
    ast_generator.CheckLiteral(query->memory_limit_, 3);
    ASSERT_EQ(query->memory_scale_, 1024U);

    ASSERT_TRUE(query->single_query_);
    auto *single_query = query->single_query_;
    ASSERT_EQ(single_query->clauses_.size(), 1U);
    [[maybe_unused]] auto *call_proc = dynamic_cast<CallProcedure *>(single_query->clauses_[0]);
    CheckRWType(query, kRead);
  }
}

TEST_P(CypherMainVisitorTest, DropTrigger) {
  auto &ast_generator = *GetParam();

  TestInvalidQuery("DROP TR", ast_generator);
  TestInvalidQuery("DROP TRIGGER", ast_generator);

  auto *parsed_query = dynamic_cast<TriggerQuery *>(ast_generator.ParseQuery("DROP TRIGGER trigger"));
  EXPECT_EQ(parsed_query->action_, TriggerQuery::Action::DROP_TRIGGER);
  EXPECT_EQ(parsed_query->trigger_name_, "trigger");
}

TEST_P(CypherMainVisitorTest, ShowTriggers) {
  {
    auto &ast_generator = *GetParam();
    TestInvalidQuery("SHOW TR", ast_generator);
  }

  {
    auto &ast_generator = *GetParam();
    TestInvalidQuery("SHOW TRIGGER", ast_generator);
  }

  {
    auto &ast_generator = *GetParam();
    auto *parsed_query = dynamic_cast<TriggerQuery *>(ast_generator.ParseQuery("SHOW TRIGGERS"));
    EXPECT_EQ(parsed_query->action_, TriggerQuery::Action::SHOW_TRIGGERS);
  }

  {
    auto &ast_generator = *GetParam();
    auto *parsed_query = dynamic_cast<TriggerQuery *>(ast_generator.ParseQuery("SHOW TRIGGER INFO"));
    EXPECT_EQ(parsed_query->action_, TriggerQuery::Action::SHOW_TRIGGERS);
  }
}

namespace {
void ValidateCreateQuery(Base &ast_generator, const auto &query, const auto &trigger_name,
                         const memgraph::query::TriggerQuery::EventType event_type, const auto &phase,
                         const auto &statement) {
  auto *parsed_query = dynamic_cast<TriggerQuery *>(ast_generator.ParseQuery(query));
  EXPECT_EQ(parsed_query->action_, TriggerQuery::Action::CREATE_TRIGGER);
  EXPECT_EQ(parsed_query->trigger_name_, trigger_name);
  EXPECT_EQ(parsed_query->event_type_, event_type);
  EXPECT_EQ(parsed_query->before_commit_, phase == "BEFORE");
  EXPECT_EQ(parsed_query->statement_, statement);
}
}  // namespace

TEST_P(CypherMainVisitorTest, CreateTriggers) {
  auto &ast_generator = *GetParam();

  TestInvalidQuery("CREATE TRIGGER", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON ", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON ()", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON -->", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON CREATE", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON () CREATE", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON --> CREATE", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON DELETE", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON () DELETE", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON --> DELETE", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON UPDATE", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON () UPDATE", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON --> UPDATE", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON CREATE BEFORE", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON CREATE BEFORE COMMIT", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON CREATE AFTER", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON CREATE AFTER COMMIT", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON -> CREATE AFTER COMMIT EXECUTE a", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON ) CREATE AFTER COMMIT EXECUTE a", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON ( CREATE AFTER COMMIT EXECUTE a", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON CRETE AFTER COMMIT EXECUTE a", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON DELET AFTER COMMIT EXECUTE a", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON UPDTE AFTER COMMIT EXECUTE a", ast_generator);
  TestInvalidQuery("CREATE TRIGGER trigger ON UPDATE COMMIT EXECUTE a", ast_generator);

  static constexpr std::string_view query_template = "CREATE TRIGGER trigger {} {} COMMIT EXECUTE {}";

  static constexpr std::array events{std::pair{"", memgraph::query::TriggerQuery::EventType::ANY},
                                     std::pair{"ON CREATE", memgraph::query::TriggerQuery::EventType::CREATE},
                                     std::pair{"ON () CREATE", memgraph::query::TriggerQuery::EventType::VERTEX_CREATE},
                                     std::pair{"ON --> CREATE", memgraph::query::TriggerQuery::EventType::EDGE_CREATE},
                                     std::pair{"ON DELETE", memgraph::query::TriggerQuery::EventType::DELETE},
                                     std::pair{"ON () DELETE", memgraph::query::TriggerQuery::EventType::VERTEX_DELETE},
                                     std::pair{"ON --> DELETE", memgraph::query::TriggerQuery::EventType::EDGE_DELETE},
                                     std::pair{"ON UPDATE", memgraph::query::TriggerQuery::EventType::UPDATE},
                                     std::pair{"ON () UPDATE", memgraph::query::TriggerQuery::EventType::VERTEX_UPDATE},
                                     std::pair{"ON --> UPDATE", memgraph::query::TriggerQuery::EventType::EDGE_UPDATE}};

  static constexpr std::array phases{"BEFORE", "AFTER"};

  static constexpr std::array statements{
      "", "SOME SUPER\nSTATEMENT", "Statement with 12312321 3     ", "        Statement with 12312321 3     "

  };

  for (const auto &[event_string, event_type] : events) {
    for (const auto &phase : phases) {
      for (const auto &statement : statements) {
        ValidateCreateQuery(ast_generator,
                            fmt::format(query_template, event_string, phase, statement),
                            "trigger",
                            event_type,
                            phase,
                            memgraph::utils::Trim(statement));
      }
    }
  }
}

namespace {
void ValidateSetIsolationLevelQuery(Base &ast_generator, const auto &query, const auto scope,
                                    const auto isolation_level) {
  auto *parsed_query = dynamic_cast<IsolationLevelQuery *>(ast_generator.ParseQuery(query));
  EXPECT_EQ(parsed_query->isolation_level_scope_, scope);
  EXPECT_EQ(parsed_query->isolation_level_, isolation_level);
}
}  // namespace

TEST_P(CypherMainVisitorTest, SetIsolationLevelQuery) {
  auto &ast_generator = *GetParam();
  TestInvalidQuery("SET ISO", ast_generator);
  TestInvalidQuery("SET TRANSACTION ISOLATION", ast_generator);
  TestInvalidQuery("SET TRANSACTION ISOLATION LEVEL", ast_generator);
  TestInvalidQuery("SET TRANSACTION ISOLATION LEVEL READ COMMITTED", ast_generator);
  TestInvalidQuery("SET NEXT TRANSACTION ISOLATION LEVEL", ast_generator);
  TestInvalidQuery("SET ISOLATION LEVEL READ COMMITTED", ast_generator);
  TestInvalidQuery("SET GLOBAL ISOLATION LEVEL READ COMMITTED", ast_generator);
  TestInvalidQuery("SET GLOBAL TRANSACTION ISOLATION LEVEL READ COMITTED", ast_generator);
  TestInvalidQuery("SET GLOBAL TRANSACTION ISOLATION LEVEL READ_COMITTED", ast_generator);
  TestInvalidQuery("SET SESSION TRANSACTION ISOLATION LEVEL READCOMITTED", ast_generator);

  static constexpr std::array scopes{
      std::pair{"GLOBAL", memgraph::query::IsolationLevelQuery::IsolationLevelScope::GLOBAL},
      std::pair{"SESSION", memgraph::query::IsolationLevelQuery::IsolationLevelScope::SESSION},
      std::pair{"NEXT", memgraph::query::IsolationLevelQuery::IsolationLevelScope::NEXT}};
  static constexpr std::array isolation_levels{
      std::pair{"READ UNCOMMITTED", memgraph::query::IsolationLevelQuery::IsolationLevel::READ_UNCOMMITTED},
      std::pair{"READ COMMITTED", memgraph::query::IsolationLevelQuery::IsolationLevel::READ_COMMITTED},
      std::pair{"SNAPSHOT ISOLATION", memgraph::query::IsolationLevelQuery::IsolationLevel::SNAPSHOT_ISOLATION}};

  static constexpr const auto *query_template = "SET {} TRANSACTION ISOLATION LEVEL {}";

  for (const auto &[scope_string, scope] : scopes) {
    for (const auto &[isolation_level_string, isolation_level] : isolation_levels) {
      ValidateSetIsolationLevelQuery(
          ast_generator, fmt::format(query_template, scope_string, isolation_level_string), scope, isolation_level);
    }
  }
}

TEST_P(CypherMainVisitorTest, CreateSnapshotQuery) {
  auto &ast_generator = *GetParam();
  ASSERT_TRUE(dynamic_cast<CreateSnapshotQuery *>(ast_generator.ParseQuery("CREATE SNAPSHOT")));
}

TEST_P(CypherMainVisitorTest, RecoverSnapshotQuery) {
  auto &ast_generator = *GetParam();
  ASSERT_TRUE(dynamic_cast<RecoverSnapshotQuery *>(ast_generator.ParseQuery(R"(RECOVER SNAPSHOT "a/b/c")")));
  ASSERT_TRUE(dynamic_cast<RecoverSnapshotQuery *>(ast_generator.ParseQuery(R"(RECOVER SNAPSHOT "a/b/c" FORCE)")));
  auto *query = dynamic_cast<RecoverSnapshotQuery *>(ast_generator.ParseQuery(
      R"(RECOVER SNAPSHOT "a/b/c" WITH CONFIG {'aws_region': 'eu-west-1', 'aws_access_key': 'acc_key', 'aws_secret_key': 'secret_key'} FORCE)"));
  ASSERT_TRUE(query);

  auto const evaluate_config_map = [&ast_generator](std::unordered_map<Expression *, Expression *> const &config_map)
      -> std::unordered_map<std::string, std::string> {
    auto const expr_to_str = [&ast_generator](Expression *expression) {
      return std::string{ast_generator.GetLiteral(expression, ast_generator.context_.is_query_cached).ValueString()};
    };

    return ranges::views::transform(config_map,
                                    [&expr_to_str](auto const &expr_pair) {
                                      return std::pair{expr_to_str(expr_pair.first), expr_to_str(expr_pair.second)};
                                    }) |
           ranges::to<std::unordered_map<std::string, std::string>>;
  };

  auto const config_map = evaluate_config_map(query->configs_);
  ASSERT_EQ(config_map.size(), 3);
  ASSERT_EQ(config_map.at("aws_region"), "eu-west-1");
  ASSERT_EQ(config_map.at("aws_access_key"), "acc_key");
  ASSERT_EQ(config_map.at("aws_secret_key"), "secret_key");
}

TEST_P(CypherMainVisitorTest, ShowSnapshotsQuery) {
  auto &ast_generator = *GetParam();
  ASSERT_TRUE(dynamic_cast<ShowSnapshotsQuery *>(ast_generator.ParseQuery("SHOW SNAPSHOTS")));
}

TEST_P(CypherMainVisitorTest, ShowNextSnapshotQuery) {
  auto &ast_generator = *GetParam();
  ASSERT_TRUE(dynamic_cast<ShowNextSnapshotQuery *>(ast_generator.ParseQuery("SHOW NEXT SNAPSHOT")));
}

void CheckOptionalExpression(Base &ast_generator, Expression *expression, const std::optional<TypedValue> &expected) {
  EXPECT_EQ(expression != nullptr, expected.has_value());
  if (expected.has_value()) {
    EXPECT_NO_FATAL_FAILURE(ast_generator.CheckLiteral(expression, *expected));
  }
};

void ValidateMostlyEmptyStreamQuery(Base &ast_generator, const std::string &query_string,
                                    const StreamQuery::Action action, const std::string_view stream_name,
                                    const std::optional<TypedValue> &batch_limit = std::nullopt,
                                    const std::optional<TypedValue> &timeout = std::nullopt) {
  auto *parsed_query = dynamic_cast<StreamQuery *>(ast_generator.ParseQuery(query_string));
  ASSERT_NE(parsed_query, nullptr);
  EXPECT_EQ(parsed_query->action_, action);
  EXPECT_EQ(parsed_query->stream_name_, stream_name);
  auto topic_names = std::get_if<Expression *>(&parsed_query->topic_names_);
  EXPECT_NE(topic_names, nullptr);
  EXPECT_EQ(*topic_names, nullptr);
  EXPECT_TRUE(topic_names);
  EXPECT_FALSE(*topic_names);
  EXPECT_TRUE(parsed_query->transform_name_.empty());
  EXPECT_TRUE(parsed_query->consumer_group_.empty());
  EXPECT_EQ(parsed_query->batch_interval_, nullptr);
  EXPECT_EQ(parsed_query->batch_size_, nullptr);
  EXPECT_EQ(parsed_query->service_url_, nullptr);
  EXPECT_EQ(parsed_query->bootstrap_servers_, nullptr);
  EXPECT_NO_FATAL_FAILURE(CheckOptionalExpression(ast_generator, parsed_query->batch_limit_, batch_limit));
  EXPECT_NO_FATAL_FAILURE(CheckOptionalExpression(ast_generator, parsed_query->timeout_, timeout));
  EXPECT_TRUE(parsed_query->configs_.empty());
  EXPECT_TRUE(parsed_query->credentials_.empty());
}

TEST_P(CypherMainVisitorTest, DropStream) {
  auto &ast_generator = *GetParam();

  TestInvalidQuery("DROP ST", ast_generator);
  TestInvalidQuery("DROP STREAM", ast_generator);
  TestInvalidQuery("DROP STREAMS", ast_generator);

  ValidateMostlyEmptyStreamQuery(
      ast_generator, "DrOP STREAm droppedStream", StreamQuery::Action::DROP_STREAM, "droppedStream");
}

TEST_P(CypherMainVisitorTest, StartStream) {
  auto &ast_generator = *GetParam();

  TestInvalidQuery("START ST", ast_generator);
  TestInvalidQuery("START STREAM", ast_generator);
  TestInvalidQuery("START STREAMS", ast_generator);

  ValidateMostlyEmptyStreamQuery(
      ast_generator, "START STREAM startedStream", StreamQuery::Action::START_STREAM, "startedStream");
}

TEST_P(CypherMainVisitorTest, StartAllStreams) {
  auto &ast_generator = *GetParam();

  TestInvalidQuery("START ALL", ast_generator);
  TestInvalidQuery("START ALL STREAM", ast_generator);
  TestInvalidQuery("START STREAMS ALL", ast_generator);

  ValidateMostlyEmptyStreamQuery(ast_generator, "StARt AlL StrEAMS", StreamQuery::Action::START_ALL_STREAMS, "");
}

TEST_P(CypherMainVisitorTest, ShowStreams) {
  auto &ast_generator = *GetParam();

  TestInvalidQuery("SHOW ALL", ast_generator);
  TestInvalidQuery("SHOW STREAM", ast_generator);
  TestInvalidQuery("SHOW STREAMS ALL", ast_generator);

  ValidateMostlyEmptyStreamQuery(ast_generator, "SHOW STREAMS", StreamQuery::Action::SHOW_STREAMS, "");
}

TEST_P(CypherMainVisitorTest, StopStream) {
  auto &ast_generator = *GetParam();

  TestInvalidQuery("STOP ST", ast_generator);
  TestInvalidQuery("STOP STREAM", ast_generator);
  TestInvalidQuery("STOP STREAMS", ast_generator);
  TestInvalidQuery("STOP STREAM invalid stream name", ast_generator);

  ValidateMostlyEmptyStreamQuery(
      ast_generator, "STOP stREAM stoppedStream", StreamQuery::Action::STOP_STREAM, "stoppedStream");
}

TEST_P(CypherMainVisitorTest, StopAllStreams) {
  auto &ast_generator = *GetParam();

  TestInvalidQuery("STOP ALL", ast_generator);
  TestInvalidQuery("STOP ALL STREAM", ast_generator);
  TestInvalidQuery("STOP STREAMS ALL", ast_generator);

  ValidateMostlyEmptyStreamQuery(ast_generator, "SToP ALL STReaMS", StreamQuery::Action::STOP_ALL_STREAMS, "");
}

void ValidateTopicNames(const auto &topic_names, const std::vector<std::string> &expected_topic_names,
                        Base &ast_generator) {
  std::visit(memgraph::utils::Overloaded{
                 [&](Expression *expression) {
                   ast_generator.CheckLiteral(expression, memgraph::utils::Join(expected_topic_names, ","));
                 },
                 [&](const std::vector<std::string> &topic_names) { EXPECT_EQ(topic_names, expected_topic_names); }},
             topic_names);
}

void ValidateCreateKafkaStreamQuery(Base &ast_generator, const std::string &query_string,
                                    const std::string_view stream_name, const std::vector<std::string> &topic_names,
                                    const std::string_view transform_name, const std::string_view consumer_group,
                                    const std::optional<TypedValue> &batch_interval,
                                    const std::optional<TypedValue> &batch_size,
                                    const std::string_view bootstrap_servers,
                                    const std::unordered_map<std::string, std::string> &configs,
                                    const std::unordered_map<std::string, std::string> &credentials) {
  SCOPED_TRACE(query_string);
  StreamQuery *parsed_query{nullptr};
  ASSERT_NO_THROW(parsed_query = dynamic_cast<StreamQuery *>(ast_generator.ParseQuery(query_string))) << query_string;
  ASSERT_NE(parsed_query, nullptr);
  EXPECT_EQ(parsed_query->stream_name_, stream_name);
  ValidateTopicNames(parsed_query->topic_names_, topic_names, ast_generator);
  EXPECT_EQ(parsed_query->transform_name_, transform_name);
  EXPECT_EQ(parsed_query->consumer_group_, consumer_group);
  EXPECT_NO_FATAL_FAILURE(CheckOptionalExpression(ast_generator, parsed_query->batch_interval_, batch_interval));
  EXPECT_NO_FATAL_FAILURE(CheckOptionalExpression(ast_generator, parsed_query->batch_size_, batch_size));
  EXPECT_EQ(parsed_query->batch_limit_, nullptr);
  if (bootstrap_servers.empty()) {
    EXPECT_EQ(parsed_query->bootstrap_servers_, nullptr);
  } else {
    EXPECT_NE(parsed_query->bootstrap_servers_, nullptr);
  }

  const auto evaluate_config_map = [&ast_generator](const std::unordered_map<Expression *, Expression *> &config_map) {
    std::unordered_map<std::string, std::string> evaluated_config_map;
    const auto expr_to_str = [&ast_generator](Expression *expression) {
      return std::string{ast_generator.GetLiteral(expression, ast_generator.context_.is_query_cached).ValueString()};
    };
    std::transform(config_map.begin(),
                   config_map.end(),
                   std::inserter(evaluated_config_map, evaluated_config_map.end()),
                   [&expr_to_str](const auto expr_pair) {
                     return std::pair{expr_to_str(expr_pair.first), expr_to_str(expr_pair.second)};
                   });
    return evaluated_config_map;
  };

  using testing::UnorderedElementsAreArray;
  EXPECT_THAT(evaluate_config_map(parsed_query->configs_), UnorderedElementsAreArray(configs.begin(), configs.end()));
  EXPECT_THAT(evaluate_config_map(parsed_query->credentials_),
              UnorderedElementsAreArray(credentials.begin(), credentials.end()));
}

TEST_P(CypherMainVisitorTest, CreateKafkaStream) {
  auto &ast_generator = *GetParam();
  TestInvalidQuery("CREATE KAFKA STREAM", ast_generator);
  TestInvalidQuery("CREATE KAFKA STREAM invalid stream name TOPICS topic1 TRANSFORM transform", ast_generator);
  TestInvalidQuery("CREATE KAFKA STREAM stream TOPICS invalid topic name TRANSFORM transform", ast_generator);
  TestInvalidQuery("CREATE KAFKA STREAM stream TOPICS topic1 TRANSFORM invalid transformation name", ast_generator);
  // required configs are missing
  TestInvalidQuery<SemanticException>("CREATE KAFKA STREAM stream TRANSFORM transform", ast_generator);
  TestInvalidQuery("CREATE KAFKA STREAM stream TOPICS TRANSFORM transform", ast_generator);
  // required configs are missing
  TestInvalidQuery<SemanticException>("CREATE KAFKA STREAM stream TOPICS topic1", ast_generator);
  TestInvalidQuery("CREATE KAFKA STREAM stream TOPICS topic1 TRANSFORM", ast_generator);
  TestInvalidQuery("CREATE KAFKA STREAM stream TOPICS topic1 TRANSFORM transform CONSUMER_GROUP", ast_generator);
  TestInvalidQuery("CREATE KAFKA STREAM stream TOPICS topic1 TRANSFORM transform CONSUMER_GROUP invalid consumer group",
                   ast_generator);
  TestInvalidQuery("CREATE KAFKA STREAM stream TOPICS topic1 TRANSFORM transform BATCH_INTERVAL", ast_generator);
  TestInvalidQuery<SemanticException>(
      "CREATE KAFKA STREAM stream TOPICS topic1 TRANSFORM transform BATCH_INTERVAL 'invalid interval'", ast_generator);
  TestInvalidQuery<SemanticException>("CREATE KAFKA STREAM stream TOPICS topic1 TRANSFORM transform TOPICS topic2",
                                      ast_generator);
  TestInvalidQuery("CREATE KAFKA STREAM stream TOPICS topic1 TRANSFORM transform BATCH_SIZE", ast_generator);
  TestInvalidQuery<SemanticException>(
      "CREATE KAFKA STREAM stream TOPICS topic1 TRANSFORM transform BATCH_SIZE 'invalid size'", ast_generator);
  TestInvalidQuery("CREATE KAFKA STREAM stream TOPICS topic1, TRANSFORM transform BATCH_SIZE 2 CONSUMER_GROUP Gru",
                   ast_generator);
  TestInvalidQuery("CREATE KAFKA STREAM stream TOPICS topic1 TRANSFORM transform BOOTSTRAP_SERVERS localhost:9092",
                   ast_generator);
  TestInvalidQuery("CREATE KAFKA STREAM stream TOPICS topic1 TRANSFORM transform BOOTSTRAP_SERVERS", ast_generator);
  // the keys must be string literals
  TestInvalidQuery("CREATE KAFKA STREAM stream TOPICS topic1 TRANSFORM transform CONFIGS { symbolicname : 'string' }",
                   ast_generator);
  TestInvalidQuery(
      "CREATE KAFKA STREAM stream TOPICS topic1 TRANSFORM transform CREDENTIALS { symbolicname : 'string' }",
      ast_generator);
  TestInvalidQuery("CREATE KAFKA STREAM stream TOPICS topic1 TRANSFORM transform CREDENTIALS 2", ast_generator);

  const std::vector<std::string> topic_names{
      "topic1_name.with_dot", "topic1_name.with_multiple.dots", "topic-name.with-multiple.dots-and-dashes"};

  static constexpr std::string_view kStreamName{"SomeSuperStream"};
  static constexpr std::string_view kTransformName{"moreAwesomeTransform"};

  auto check_topic_names = [&](const std::vector<std::string> &topic_names) {
    static constexpr std::string_view kConsumerGroup{"ConsumerGru"};
    static constexpr int kBatchInterval = 324;
    const TypedValue batch_interval_value{kBatchInterval};
    static constexpr int kBatchSize = 1;
    const TypedValue batch_size_value{kBatchSize};

    const auto topic_names_as_str = memgraph::utils::Join(topic_names, ",");

    ValidateCreateKafkaStreamQuery(
        ast_generator,
        fmt::format("CREATE KAFKA STREAM {} TOPICS {} TRANSFORM {}", kStreamName, topic_names_as_str, kTransformName),
        kStreamName,
        topic_names,
        kTransformName,
        "",
        std::nullopt,
        std::nullopt,
        {},
        {},
        {});

    ValidateCreateKafkaStreamQuery(ast_generator,
                                   fmt::format("CREATE KAFKA STREAM {} TOPICS {} TRANSFORM {} CONSUMER_GROUP {} ",
                                               kStreamName,
                                               topic_names_as_str,
                                               kTransformName,
                                               kConsumerGroup),
                                   kStreamName,
                                   topic_names,
                                   kTransformName,
                                   kConsumerGroup,
                                   std::nullopt,
                                   std::nullopt,
                                   {},
                                   {},
                                   {});

    ValidateCreateKafkaStreamQuery(ast_generator,
                                   fmt::format("CREATE KAFKA STREAM {} TRANSFORM {} TOPICS {} BATCH_INTERVAL {}",
                                               kStreamName,
                                               kTransformName,
                                               topic_names_as_str,
                                               kBatchInterval),
                                   kStreamName,
                                   topic_names,
                                   kTransformName,
                                   "",
                                   batch_interval_value,
                                   std::nullopt,
                                   {},
                                   {},
                                   {});

    ValidateCreateKafkaStreamQuery(ast_generator,
                                   fmt::format("CREATE KAFKA STREAM {} BATCH_SIZE {} TOPICS {} TRANSFORM {}",
                                               kStreamName,
                                               kBatchSize,
                                               topic_names_as_str,
                                               kTransformName),
                                   kStreamName,
                                   topic_names,
                                   kTransformName,
                                   "",
                                   std::nullopt,
                                   batch_size_value,
                                   {},
                                   {},
                                   {});

    ValidateCreateKafkaStreamQuery(ast_generator,
                                   fmt::format("CREATE KAFKA STREAM {} TOPICS '{}' BATCH_SIZE {} TRANSFORM {}",
                                               kStreamName,
                                               topic_names_as_str,
                                               kBatchSize,
                                               kTransformName),
                                   kStreamName,
                                   topic_names,
                                   kTransformName,
                                   "",
                                   std::nullopt,
                                   batch_size_value,
                                   {},
                                   {},
                                   {});

    ValidateCreateKafkaStreamQuery(
        ast_generator,
        fmt::format("CREATE KAFKA STREAM {} TOPICS {} TRANSFORM {} CONSUMER_GROUP {} BATCH_INTERVAL {} BATCH_SIZE {}",
                    kStreamName,
                    topic_names_as_str,
                    kTransformName,
                    kConsumerGroup,
                    kBatchInterval,
                    kBatchSize),
        kStreamName,
        topic_names,
        kTransformName,
        kConsumerGroup,
        batch_interval_value,
        batch_size_value,
        {},
        {},
        {});
    using namespace std::string_literals;
    const auto host1 = "localhost:9094"s;
    ValidateCreateKafkaStreamQuery(
        ast_generator,
        fmt::format("CREATE KAFKA STREAM {} TOPICS {} CONSUMER_GROUP {} BATCH_SIZE {} BATCH_INTERVAL {} TRANSFORM {} "
                    "BOOTSTRAP_SERVERS '{}'",
                    kStreamName,
                    topic_names_as_str,
                    kConsumerGroup,
                    kBatchSize,
                    kBatchInterval,
                    kTransformName,
                    host1),
        kStreamName,
        topic_names,
        kTransformName,
        kConsumerGroup,
        batch_interval_value,
        batch_size_value,
        host1,
        {},
        {});

    ValidateCreateKafkaStreamQuery(
        ast_generator,
        fmt::format("CREATE KAFKA STREAM {} CONSUMER_GROUP {} TOPICS {} BATCH_INTERVAL {} TRANSFORM {} BATCH_SIZE {} "
                    "BOOTSTRAP_SERVERS '{}'",
                    kStreamName,
                    kConsumerGroup,
                    topic_names_as_str,
                    kBatchInterval,
                    kTransformName,
                    kBatchSize,
                    host1),
        kStreamName,
        topic_names,
        kTransformName,
        kConsumerGroup,
        batch_interval_value,
        batch_size_value,
        host1,
        {},
        {});

    const auto host2 = "localhost:9094,localhost:1994,168.1.1.256:345"s;
    ValidateCreateKafkaStreamQuery(
        ast_generator,
        fmt::format("CREATE KAFKA STREAM {} TOPICS {} BOOTSTRAP_SERVERS '{}' CONSUMER_GROUP {} TRANSFORM {} "
                    "BATCH_INTERVAL {} BATCH_SIZE {}",
                    kStreamName,
                    topic_names_as_str,
                    host2,
                    kConsumerGroup,
                    kTransformName,
                    kBatchInterval,
                    kBatchSize),
        kStreamName,
        topic_names,
        kTransformName,
        kConsumerGroup,
        batch_interval_value,
        batch_size_value,
        host2,
        {},
        {});
  };

  for (const auto &topic_name : topic_names) {
    EXPECT_NO_FATAL_FAILURE(check_topic_names({topic_name}));
  }

  EXPECT_NO_FATAL_FAILURE(check_topic_names(topic_names));

  auto check_consumer_group = [&](const std::string_view consumer_group) {
    const std::string kTopicName{"topic1"};
    ValidateCreateKafkaStreamQuery(ast_generator,
                                   fmt::format("CREATE KAFKA STREAM {} TOPICS {} TRANSFORM {} CONSUMER_GROUP {}",
                                               kStreamName,
                                               kTopicName,
                                               kTransformName,
                                               consumer_group),
                                   kStreamName,
                                   {kTopicName},
                                   kTransformName,
                                   consumer_group,
                                   std::nullopt,
                                   std::nullopt,
                                   {},
                                   {},
                                   {});
  };

  using namespace std::literals;
  static constexpr std::array consumer_groups{
      "consumergru"sv, "consumer-group-with-dash"sv, "consumer_group.with.dot"sv, "consumer-group.With-Dot-and.dash"sv};

  for (const auto consumer_group : consumer_groups) {
    EXPECT_NO_FATAL_FAILURE(check_consumer_group(consumer_group));
  }

  auto check_config_map = [&](const std::unordered_map<std::string, std::string> &config_map) {
    const std::string kTopicName{"topic1"};

    const auto map_as_str = std::invoke([&config_map] {
      std::stringstream buffer;
      buffer << '{';
      if (!config_map.empty()) {
        auto it = config_map.begin();
        buffer << fmt::format("'{}': '{}'", it->first, it->second);
        for (; it != config_map.end(); ++it) {
          buffer << fmt::format(", '{}': '{}'", it->first, it->second);
        }
      }
      buffer << '}';
      return std::move(buffer).str();
    });

    ValidateCreateKafkaStreamQuery(ast_generator,
                                   fmt::format("CREATE KAFKA STREAM {} TOPICS {} TRANSFORM {} CONFIGS {}",
                                               kStreamName,
                                               kTopicName,
                                               kTransformName,
                                               map_as_str),
                                   kStreamName,
                                   {kTopicName},
                                   kTransformName,
                                   "",
                                   std::nullopt,
                                   std::nullopt,
                                   {},
                                   config_map,
                                   {});

    ValidateCreateKafkaStreamQuery(ast_generator,
                                   fmt::format("CREATE KAFKA STREAM {} TOPICS {} TRANSFORM {} CREDENTIALS {}",
                                               kStreamName,
                                               kTopicName,
                                               kTransformName,
                                               map_as_str),
                                   kStreamName,
                                   {kTopicName},
                                   kTransformName,
                                   "",
                                   std::nullopt,
                                   std::nullopt,
                                   {},
                                   {},
                                   config_map);
  };

  const std::array config_maps = {std::unordered_map<std::string, std::string>{},
                                  std::unordered_map<std::string, std::string>{{"key", "value"}},
                                  std::unordered_map<std::string, std::string>{{"key.with.dot", "value.with.doth"},
                                                                               {"key with space", "value with space"}}};
  for (const auto &map_to_test : config_maps) {
    EXPECT_NO_FATAL_FAILURE(check_config_map(map_to_test));
  }
}

void ValidateCreatePulsarStreamQuery(Base &ast_generator, const std::string &query_string,
                                     const std::string_view stream_name, const std::vector<std::string> &topic_names,
                                     const std::string_view transform_name,
                                     const std::optional<TypedValue> &batch_interval,
                                     const std::optional<TypedValue> &batch_size, const std::string_view service_url) {
  SCOPED_TRACE(query_string);

  StreamQuery *parsed_query{nullptr};
  ASSERT_NO_THROW(parsed_query = dynamic_cast<StreamQuery *>(ast_generator.ParseQuery(query_string))) << query_string;
  ASSERT_NE(parsed_query, nullptr);
  EXPECT_EQ(parsed_query->stream_name_, stream_name);
  ValidateTopicNames(parsed_query->topic_names_, topic_names, ast_generator);
  EXPECT_EQ(parsed_query->transform_name_, transform_name);
  EXPECT_NO_FATAL_FAILURE(CheckOptionalExpression(ast_generator, parsed_query->batch_interval_, batch_interval));
  EXPECT_NO_FATAL_FAILURE(CheckOptionalExpression(ast_generator, parsed_query->batch_size_, batch_size));
  EXPECT_EQ(parsed_query->batch_limit_, nullptr);
  if (service_url.empty()) {
    EXPECT_EQ(parsed_query->service_url_, nullptr);
    return;
  }
  EXPECT_NE(parsed_query->service_url_, nullptr);
}

TEST_P(CypherMainVisitorTest, CreatePulsarStream) {
  auto &ast_generator = *GetParam();

  TestInvalidQuery("CREATE PULSAR STREAM", ast_generator);
  TestInvalidQuery<SemanticException>("CREATE PULSAR STREAM stream", ast_generator);
  TestInvalidQuery("CREATE PULSAR STREAM stream TOPICS", ast_generator);
  TestInvalidQuery<SemanticException>("CREATE PULSAR STREAM stream TOPICS topic_name", ast_generator);
  TestInvalidQuery("CREATE PULSAR STREAM stream TOPICS topic_name TRANSFORM", ast_generator);
  TestInvalidQuery("CREATE PULSAR STREAM stream TOPICS topic_name TRANSFORM transform.name SERVICE_URL", ast_generator);
  TestInvalidQuery<SemanticException>(
      "CREATE PULSAR STREAM stream TOPICS topic_name TRANSFORM transform.name SERVICE_URL 1", ast_generator);
  TestInvalidQuery(
      "CREATE PULSAR STREAM stream TOPICS topic_name TRANSFORM transform.name BOOTSTRAP_SERVERS 'bootstrap'",
      ast_generator);
  TestInvalidQuery<SemanticException>(
      "CREATE PULSAR STREAM stream TOPICS topic_name TRANSFORM transform.name SERVICE_URL 'test' TOPICS topic_name",
      ast_generator);
  TestInvalidQuery<SemanticException>(
      "CREATE PULSAR STREAM stream TRANSFORM transform.name TOPICS topic_name TRANSFORM transform.name SERVICE_URL "
      "'test'",
      ast_generator);
  TestInvalidQuery<SemanticException>(
      "CREATE PULSAR STREAM stream BATCH_INTERVAL 1 TOPICS topic_name TRANSFORM transform.name SERVICE_URL 'test' "
      "BATCH_INTERVAL 1000",
      ast_generator);
  TestInvalidQuery<SemanticException>(
      "CREATE PULSAR STREAM stream BATCH_INTERVAL 'a' TOPICS topic_name TRANSFORM transform.name SERVICE_URL 'test'",
      ast_generator);
  TestInvalidQuery<SemanticException>(
      "CREATE PULSAR STREAM stream BATCH_SIZE 'a' TOPICS topic_name TRANSFORM transform.name SERVICE_URL 'test'",
      ast_generator);

  const std::vector<std::string> topic_names{"topic1", "topic2"};
  const std::string topic_names_str = memgraph::utils::Join(topic_names, ",");
  static constexpr std::string_view kStreamName{"PulsarStream"};
  static constexpr std::string_view kTransformName{"boringTransformation"};
  static constexpr std::string_view kServiceUrl{"localhost"};
  static constexpr int kBatchSize{1000};
  static constexpr int kBatchInterval{231'321};

  {
    SCOPED_TRACE("single topic");
    ValidateCreatePulsarStreamQuery(
        ast_generator,
        fmt::format("CREATE PULSAR STREAM {} TOPICS {} TRANSFORM {}", kStreamName, topic_names[0], kTransformName),
        kStreamName,
        {topic_names[0]},
        kTransformName,
        std::nullopt,
        std::nullopt,
        "");
  }
  {
    SCOPED_TRACE("multiple topics");
    ValidateCreatePulsarStreamQuery(
        ast_generator,
        fmt::format("CREATE PULSAR STREAM {} TRANSFORM {} TOPICS {}", kStreamName, kTransformName, topic_names_str),
        kStreamName,
        topic_names,
        kTransformName,
        std::nullopt,
        std::nullopt,
        "");
  }
  {
    SCOPED_TRACE("topic name in string");
    ValidateCreatePulsarStreamQuery(
        ast_generator,
        fmt::format("CREATE PULSAR STREAM {} TRANSFORM {} TOPICS '{}'", kStreamName, kTransformName, topic_names_str),
        kStreamName,
        topic_names,
        kTransformName,
        std::nullopt,
        std::nullopt,
        "");
  }
  {
    SCOPED_TRACE("service url");
    ValidateCreatePulsarStreamQuery(ast_generator,
                                    fmt::format("CREATE PULSAR STREAM {} SERVICE_URL '{}' TRANSFORM {} TOPICS {}",
                                                kStreamName,
                                                kServiceUrl,
                                                kTransformName,
                                                topic_names_str),
                                    kStreamName,
                                    topic_names,
                                    kTransformName,
                                    std::nullopt,
                                    std::nullopt,
                                    kServiceUrl);
    ValidateCreatePulsarStreamQuery(ast_generator,
                                    fmt::format("CREATE PULSAR STREAM {} TRANSFORM {} SERVICE_URL '{}' TOPICS {}",
                                                kStreamName,
                                                kTransformName,
                                                kServiceUrl,
                                                topic_names_str),
                                    kStreamName,
                                    topic_names,
                                    kTransformName,
                                    std::nullopt,
                                    std::nullopt,
                                    kServiceUrl);
  }
  {
    SCOPED_TRACE("batch size");
    ValidateCreatePulsarStreamQuery(
        ast_generator,
        fmt::format("CREATE PULSAR STREAM {} SERVICE_URL '{}' BATCH_SIZE {} TRANSFORM {} TOPICS {}",
                    kStreamName,
                    kServiceUrl,
                    kBatchSize,
                    kTransformName,
                    topic_names_str),
        kStreamName,
        topic_names,
        kTransformName,
        std::nullopt,
        TypedValue(kBatchSize),
        kServiceUrl);
    ValidateCreatePulsarStreamQuery(
        ast_generator,
        fmt::format("CREATE PULSAR STREAM {} TRANSFORM {} SERVICE_URL '{}' TOPICS {} BATCH_SIZE {}",
                    kStreamName,
                    kTransformName,
                    kServiceUrl,
                    topic_names_str,
                    kBatchSize),
        kStreamName,
        topic_names,
        kTransformName,
        std::nullopt,
        TypedValue(kBatchSize),
        kServiceUrl);
  }
  {
    SCOPED_TRACE("batch interval");
    ValidateCreatePulsarStreamQuery(
        ast_generator,
        fmt::format("CREATE PULSAR STREAM {} BATCH_INTERVAL {} SERVICE_URL '{}' BATCH_SIZE {} TRANSFORM {} TOPICS {}",
                    kStreamName,
                    kBatchInterval,
                    kServiceUrl,
                    kBatchSize,
                    kTransformName,
                    topic_names_str),
        kStreamName,
        topic_names,
        kTransformName,
        TypedValue(kBatchInterval),
        TypedValue(kBatchSize),
        kServiceUrl);
    ValidateCreatePulsarStreamQuery(
        ast_generator,
        fmt::format("CREATE PULSAR STREAM {} TRANSFORM {} SERVICE_URL '{}' BATCH_INTERVAL {} TOPICS {} BATCH_SIZE {}",
                    kStreamName,
                    kTransformName,
                    kServiceUrl,
                    kBatchInterval,
                    topic_names_str,
                    kBatchSize),
        kStreamName,
        topic_names,
        kTransformName,
        TypedValue(kBatchInterval),
        TypedValue(kBatchSize),
        kServiceUrl);
  }
}

TEST_P(CypherMainVisitorTest, CheckStream) {
  auto &ast_generator = *GetParam();

  TestInvalidQuery("CHECK STREAM", ast_generator);
  TestInvalidQuery("CHECK STREAMS", ast_generator);
  TestInvalidQuery("CHECK STREAMS something", ast_generator);
  TestInvalidQuery("CHECK STREAM something,something", ast_generator);
  TestInvalidQuery("CHECK STREAM something BATCH LIMIT 1", ast_generator);
  TestInvalidQuery("CHECK STREAM something BATCH_LIMIT", ast_generator);
  TestInvalidQuery("CHECK STREAM something TIMEOUT", ast_generator);
  TestInvalidQuery("CHECK STREAM something BATCH_LIMIT 1 TIMEOUT", ast_generator);
  TestInvalidQuery<SemanticException>("CHECK STREAM something BATCH_LIMIT 'it should be an integer'", ast_generator);
  TestInvalidQuery<SemanticException>("CHECK STREAM something BATCH_LIMIT 2.5", ast_generator);
  TestInvalidQuery<SemanticException>("CHECK STREAM something TIMEOUT 'it should be an integer'", ast_generator);

  ValidateMostlyEmptyStreamQuery(
      ast_generator, "CHECK STREAM checkedStream", StreamQuery::Action::CHECK_STREAM, "checkedStream");
  ValidateMostlyEmptyStreamQuery(ast_generator,
                                 "CHECK STREAM checkedStream bAtCH_LIMIT 42",
                                 StreamQuery::Action::CHECK_STREAM,
                                 "checkedStream",
                                 TypedValue(42));
  ValidateMostlyEmptyStreamQuery(ast_generator,
                                 "CHECK STREAM checkedStream TimEOuT 666",
                                 StreamQuery::Action::CHECK_STREAM,
                                 "checkedStream",
                                 std::nullopt,
                                 TypedValue(666));
  ValidateMostlyEmptyStreamQuery(ast_generator,
                                 "CHECK STREAM checkedStream BATCH_LIMIT 30 TIMEOUT 444",
                                 StreamQuery::Action::CHECK_STREAM,
                                 "checkedStream",
                                 TypedValue(30),
                                 TypedValue(444));
}

TEST_P(CypherMainVisitorTest, SettingQuery) {
  auto &ast_generator = *GetParam();

  TestInvalidQuery("SHOW DB SETTINGS", ast_generator);
  TestInvalidQuery("SHOW SETTINGS", ast_generator);
  TestInvalidQuery("SHOW DATABASE SETTING", ast_generator);
  TestInvalidQuery("SHOW DB SETTING 'setting'", ast_generator);
  TestInvalidQuery("SHOW SETTING 'setting'", ast_generator);
  TestInvalidQuery<SemanticException>("SHOW DATABASE SETTING 1", ast_generator);
  TestInvalidQuery("SET SETTING 'setting' TO 'value'", ast_generator);
  TestInvalidQuery("SET DB SETTING 'setting' TO 'value'", ast_generator);
  TestInvalidQuery<SemanticException>("SET DATABASE SETTING 1 TO 'value'", ast_generator);
  TestInvalidQuery<SemanticException>("SET DATABASE SETTING 'setting' TO 2", ast_generator);

  const auto validate_setting_query = [&](const auto &query,
                                          const auto action,
                                          const std::optional<TypedValue> &expected_setting_name,
                                          const std::optional<TypedValue> &expected_setting_value) {
    auto *parsed_query = dynamic_cast<SettingQuery *>(ast_generator.ParseQuery(query));
    EXPECT_EQ(parsed_query->action_, action) << query;
    EXPECT_NO_FATAL_FAILURE(CheckOptionalExpression(ast_generator, parsed_query->setting_name_, expected_setting_name));
    EXPECT_NO_FATAL_FAILURE(
        CheckOptionalExpression(ast_generator, parsed_query->setting_value_, expected_setting_value));
  };

  validate_setting_query("SHOW DATABASE SETTINGS", SettingQuery::Action::SHOW_ALL_SETTINGS, std::nullopt, std::nullopt);
  validate_setting_query(
      "SHOW DATABASE SETTING 'setting'", SettingQuery::Action::SHOW_SETTING, TypedValue{"setting"}, std::nullopt);
  validate_setting_query("SET DATABASE SETTING 'setting' TO 'value'",
                         SettingQuery::Action::SET_SETTING,
                         TypedValue{"setting"},
                         TypedValue{"value"});
}

TEST_P(CypherMainVisitorTest, VersionQuery) {
  auto &ast_generator = *GetParam();

  TestInvalidQuery("SHOW VERION", ast_generator);
  TestInvalidQuery("SHOW VER", ast_generator);
  TestInvalidQuery("SHOW VERSIONS", ast_generator);
  ASSERT_NO_THROW(ast_generator.ParseQuery("SHOW VERSION"));
}

TEST_P(CypherMainVisitorTest, ConfigQuery) {
  auto &ast_generator = *GetParam();

  TestInvalidQuery("SHOW CF", ast_generator);
  TestInvalidQuery("SHOW CFG", ast_generator);
  TestInvalidQuery("SHOW CFGS", ast_generator);
  TestInvalidQuery("SHOW CONF", ast_generator);
  TestInvalidQuery("SHOW CONFIGS", ast_generator);
  TestInvalidQuery("SHOW CONFIGURATION", ast_generator);
  TestInvalidQuery("SHOW CONFIGURATIONS", ast_generator);

  Query *query = ast_generator.ParseQuery("SHOW CONFIG");
  auto *ptr = dynamic_cast<ShowConfigQuery *>(query);
  ASSERT_TRUE(ptr != nullptr);

  ASSERT_NO_THROW(ast_generator.ParseQuery("SHOW CONFIG"));
}

TEST_P(CypherMainVisitorTest, ForeachThrow) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("FOREACH(i IN [1, 2] | UNWIND [1,2,3] AS j CREATE (n))"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("FOREACH(i IN [1, 2] CREATE (:Foo {prop : i}))"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("FOREACH(i IN [1, 2] | MATCH (n)"), SyntaxException);
  EXPECT_THROW(ast_generator.ParseQuery("FOREACH(i IN x | MATCH (n)"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, Foreach) {
  auto &ast_generator = *GetParam();
  // CREATE
  {
    auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("FOREACH (age IN [1, 2, 3] | CREATE (m:Age {amount: age}))"));
    ASSERT_TRUE(query);
    ASSERT_TRUE(query->single_query_);
    auto *single_query = query->single_query_;
    ASSERT_EQ(single_query->clauses_.size(), 1U);
    auto *foreach = dynamic_cast<Foreach *>(single_query->clauses_[0]);
    ASSERT_TRUE(foreach);
    ASSERT_TRUE(foreach->named_expression_);
    EXPECT_EQ(foreach->named_expression_->name_, "age");
    auto *expr = foreach->named_expression_->expression_;
    ASSERT_TRUE(expr);
    ASSERT_TRUE(dynamic_cast<ListLiteral *>(expr));
    const auto &clauses = foreach->clauses_;
    ASSERT_TRUE(clauses.size() == 1);
    ASSERT_TRUE(dynamic_cast<Create *>(clauses.front()));
    CheckRWType(query, kWrite);
  }
  // SET
  {
    auto *query =
        dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("FOREACH (i IN nodes(path) | SET i.checkpoint = true)"));
    auto *foreach = dynamic_cast<Foreach *>(query->single_query_->clauses_[0]);
    const auto &clauses = foreach->clauses_;
    ASSERT_TRUE(clauses.size() == 1);
    ASSERT_TRUE(dynamic_cast<SetProperty *>(clauses.front()));
    CheckRWType(query, kWrite);
  }
  // REMOVE
  {
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("FOREACH (i IN nodes(path) | REMOVE i.prop)"));
    auto *foreach = dynamic_cast<Foreach *>(query->single_query_->clauses_[0]);
    const auto &clauses = foreach->clauses_;
    ASSERT_TRUE(clauses.size() == 1);
    ASSERT_TRUE(dynamic_cast<RemoveProperty *>(clauses.front()));
    CheckRWType(query, kWrite);
  }
  // MERGE
  {
    // merge works as create here
    auto *query =
        dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("FOREACH (i IN [1, 2, 3] | MERGE (n {no : i}))"));
    auto *foreach = dynamic_cast<Foreach *>(query->single_query_->clauses_[0]);
    const auto &clauses = foreach->clauses_;
    ASSERT_TRUE(clauses.size() == 1);
    ASSERT_TRUE(dynamic_cast<Merge *>(clauses.front()));
    CheckRWType(query, kWrite);
  }
  // CYPHER DELETE
  {
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("FOREACH (i IN nodes(path) | DETACH DELETE i)"));
    auto *foreach = dynamic_cast<Foreach *>(query->single_query_->clauses_[0]);
    const auto &clauses = foreach->clauses_;
    ASSERT_TRUE(clauses.size() == 1);
    ASSERT_TRUE(dynamic_cast<Delete *>(clauses.front()));
    CheckRWType(query, kWrite);
  }
  // nested FOREACH
  {
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(
        "FOREACH (i IN nodes(path) | FOREACH (age IN i.list | CREATE (m:Age {amount: age})))"));

    auto *foreach = dynamic_cast<Foreach *>(query->single_query_->clauses_[0]);
    const auto &clauses = foreach->clauses_;
    ASSERT_TRUE(clauses.size() == 1);
    ASSERT_TRUE(dynamic_cast<Foreach *>(clauses.front()));
    CheckRWType(query, kWrite);
  }
  // Multiple update clauses
  {
    auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("FOREACH (i IN nodes(path) | SET i.checkpoint = true REMOVE i.prop)"));
    auto *foreach = dynamic_cast<Foreach *>(query->single_query_->clauses_[0]);
    const auto &clauses = foreach->clauses_;
    ASSERT_TRUE(clauses.size() == 2);
    ASSERT_TRUE(dynamic_cast<SetProperty *>(clauses.front()));
    ASSERT_TRUE(dynamic_cast<RemoveProperty *>(*++clauses.begin()));
    CheckRWType(query, kWrite);
  }
}

TEST_P(CypherMainVisitorTest, ExistsThrow) {
  auto &ast_generator = *GetParam();

  TestInvalidQueryWithMessage<SyntaxException>(
      "MATCH (n) WHERE exists(p=(n)-[]->()) RETURN n;", ast_generator, "Identifiers are not supported in exists(...).");

  TestInvalidQueryWithMessage<SyntaxException>("MATCH (n) WHERE exists() RETURN n;",
                                               ast_generator,
                                               "EXISTS supports only a single relation or a subquery as its input.");
  TestInvalidQueryWithMessage<SyntaxException>("MATCH (n) WHERE exists((n)) RETURN n;",
                                               ast_generator,
                                               "EXISTS supports only a single relation or a subquery as its input.");
  TestInvalidQueryWithMessage<SyntaxException>("MATCH (n) WHERE exists((n)-[]) RETURN n;",
                                               ast_generator,
                                               "EXISTS supports only a single relation or a subquery as its input.");
}

TEST_P(CypherMainVisitorTest, SubqueryBarePatternTakesTheShapesAMatchTakes) {
  auto &ast_generator = *GetParam();

  // The brace form desugars to a MATCH, so it accepts everything a MATCH's pattern list accepts. The
  // parenthesised `exists(...)` accepts none of them.
  auto const body_of = [&ast_generator](std::string const &query) -> SingleQuery * {
    auto *cypher = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query));
    EXPECT_THAT(cypher, NotNull());
    auto *match = dynamic_cast<Match *>(cypher->single_query_->clauses_[0]);
    EXPECT_THAT(match, NotNull());
    auto *subquery = dynamic_cast<SubqueryExpression *>(match->where_->expression_);
    EXPECT_THAT(subquery, NotNull());
    EXPECT_EQ(subquery->GetPattern(), nullptr) << "a brace body is a query, never a bare pattern";
    EXPECT_THAT(subquery->GetSubquery(), NotNull());
    return subquery->GetSubquery()->single_query_;
  };

  {  // a named path
    auto *body = body_of("MATCH (n) WHERE EXISTS { p = (n)-[]->() } RETURN n;");
    ASSERT_EQ(body->clauses_.size(), 1);
    auto const *match = dynamic_cast<Match *>(body->clauses_[0]);
    ASSERT_THAT(match, NotNull());
    ASSERT_EQ(match->patterns_.size(), 1);
    ASSERT_THAT(match->patterns_[0]->identifier_, NotNull());
    EXPECT_EQ(match->patterns_[0]->identifier_->name_, "p");
  }

  {  // a trailing WHERE, which the bare Pattern had nowhere to put
    auto *body = body_of("MATCH (n) WHERE EXISTS { (n)-[]->(m) WHERE m.x = 1 } RETURN n;");
    auto const *match = dynamic_cast<Match *>(body->clauses_[0]);
    ASSERT_THAT(match, NotNull());
    EXPECT_THAT(match->where_, NotNull());
  }

  {  // a comma-separated list, not just one pattern
    auto *body = body_of("MATCH (n) WHERE EXISTS { (n)-[]->(a), (n)-[]->(b) } RETURN n;");
    auto const *match = dynamic_cast<Match *>(body->clauses_[0]);
    ASSERT_THAT(match, NotNull());
    EXPECT_EQ(match->patterns_.size(), 2);
  }

  {  // a lone node, with no relationship at all
    auto *body = body_of("MATCH (n) WHERE EXISTS { (n) } RETURN n;");
    auto const *match = dynamic_cast<Match *>(body->clauses_[0]);
    ASSERT_THAT(match, NotNull());
    ASSERT_EQ(match->patterns_.size(), 1);
    EXPECT_EQ(match->patterns_[0]->atoms_.size(), 1);
  }
}

TEST_P(CypherMainVisitorTest, CollectSubqueryNeedsExactlyOneReturnColumn) {
  auto &ast_generator = *GetParam();

  // An ORDER BY / SKIP / LIMIT tail is part of the same RETURN, so it does not add a column.
  EXPECT_NO_THROW(
      ast_generator.ParseQuery("RETURN COLLECT { MATCH (n) RETURN n AS v ORDER BY v SKIP 1 LIMIT 2 } AS r;"));
  EXPECT_NO_THROW(ast_generator.ParseQuery("RETURN COLLECT { MATCH (n) RETURN DISTINCT n.x AS v } AS r;"));

  // `RETURN *` is refused whatever the body binds, one variable included, so the check is a clause test and never
  // has to count symbols.
  const auto *const message = "COLLECT subquery must end with a RETURN of exactly one column.";
  TestInvalidQueryWithMessage<SyntaxException>("RETURN COLLECT { MATCH (n) } AS r;", ast_generator, message);
  TestInvalidQueryWithMessage<SyntaxException>("RETURN COLLECT { MATCH (n) RETURN * } AS r;", ast_generator, message);
  TestInvalidQueryWithMessage<SyntaxException>(
      "RETURN COLLECT { UNWIND [1] AS z RETURN * } AS r;", ast_generator, message);
  TestInvalidQueryWithMessage<SyntaxException>(
      "RETURN COLLECT { MATCH (n) RETURN n AS a, n AS b } AS r;", ast_generator, message);
  TestInvalidQueryWithMessage<SyntaxException>(
      "RETURN COLLECT { MATCH (n) WITH n AS v } AS r;", ast_generator, message);
  // Every UNION branch is checked, not only the first: a branch is its own SingleQuery with its own RETURN.
  TestInvalidQueryWithMessage<SyntaxException>(
      "RETURN COLLECT { MATCH (n) RETURN n AS v UNION MATCH (m) RETURN m AS v, m AS w } AS r;", ast_generator, message);
  // A bare pattern has no column at all, so the list fold can never take one - the other two folds still can. The
  // refusal is keyed off the alternative, not the pattern's content, so every shape a body now admits hits it.
  const auto *const bare = "COLLECT needs a body returning a single column, and a bare pattern returns none.";
  TestInvalidQueryWithMessage<SyntaxException>("RETURN COLLECT { (n)-[]->(m) } AS r;", ast_generator, bare);
  TestInvalidQueryWithMessage<SyntaxException>("RETURN COLLECT { (n) } AS r;", ast_generator, bare);
  TestInvalidQueryWithMessage<SyntaxException>("RETURN COLLECT { p = (n)-[]->(m) } AS r;", ast_generator, bare);
  TestInvalidQueryWithMessage<SyntaxException>(
      "RETURN COLLECT { (n)-[]->(m), (n)-[]->(o) } AS r;", ast_generator, bare);
  // The WHERE is visited only after the fold check, so it cannot pre-empt the message with a parse error.
  TestInvalidQueryWithMessage<SyntaxException>(
      "RETURN COLLECT { (n)-[]->(m) WHERE m.x = 1 } AS r;", ast_generator, bare);
}

TEST_P(CypherMainVisitorTest, CollectSubqueryCarriesTheListFold) {
  auto &ast_generator = *GetParam();

  // One column, so it parses - and it is the same AST node the other two spellings build, distinguished by its fold.
  const auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN COLLECT { MATCH (n) RETURN n } AS r;"));
  ASSERT_TRUE(query);
  const auto *ret = dynamic_cast<Return *>(query->single_query_->clauses_[0]);
  ASSERT_TRUE(ret);
  const auto *subquery = dynamic_cast<SubqueryExpression *>(ret->body_.named_expressions[0]->expression_);
  ASSERT_TRUE(subquery);
  EXPECT_EQ(subquery->fold_, SubqueryExpression::Fold::kList);
  EXPECT_TRUE(subquery->HasSubquery());
}

TEST_P(CypherMainVisitorTest, CollectKeywordStaysUsableAsAName) {
  auto &ast_generator = *GetParam();

  // `collect` is a lexer token, the aggregation, and a perfectly good identifier. It sits in `cypherKeyword`, so all
  // three parse.
  {
    const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH (n) RETURN collect(n) AS c;"));
    ASSERT_TRUE(query);
    const auto *ret = dynamic_cast<Return *>(query->single_query_->clauses_[1]);
    ASSERT_TRUE(ret);
    const auto *aggregation = dynamic_cast<Aggregation *>(ret->body_.named_expressions[0]->expression_);
    ASSERT_TRUE(aggregation);
    EXPECT_EQ(aggregation->op_, Aggregation::Op::COLLECT_LIST);
  }
  EXPECT_NO_THROW(ast_generator.ParseQuery("MATCH (collect) RETURN collect;"));
  EXPECT_NO_THROW(ast_generator.ParseQuery("WITH 1 AS collect RETURN collect AS collect;"));
  EXPECT_NO_THROW(ast_generator.ParseQuery("MATCH (n) RETURN n.collect AS c;"));
  EXPECT_NO_THROW(ast_generator.ParseQuery("MATCH (n:collect) RETURN n;"));
  // A map projection on a variable named `collect` is the spelling the brace alternative competes with.
  EXPECT_NO_THROW(ast_generator.ParseQuery("MATCH (collect) RETURN collect {.name};"));
  EXPECT_NO_THROW(ast_generator.ParseQuery("MATCH (collect) RETURN collect {.*};"));
}

TEST_P(CypherMainVisitorTest, ExistsBodyRefusesPeriodicCommit) {
  auto &ast_generator = *GetParam();

  // The body parses as a full cypherQuery, so it carries the pre-query directives with it.
  TestInvalidQueryWithMessage<SyntaxException>(
      "MATCH (n) WHERE EXISTS { USING PERIODIC COMMIT 1 MATCH (n)-[]->(m) RETURN m } RETURN n;",
      ast_generator,
      "EXISTS subqueries cannot have a periodic commit.");
  // Both folds share the body checks, so the message has to name the construct the user wrote.
  TestInvalidQueryWithMessage<SyntaxException>(
      "MATCH (n) RETURN COUNT { USING PERIODIC COMMIT 1 MATCH (n)-[]->(m) RETURN m } AS c;",
      ast_generator,
      "COUNT subqueries cannot have a periodic commit.");
  TestInvalidQueryWithMessage<SyntaxException>(
      "MATCH (n) RETURN COLLECT { USING PERIODIC COMMIT 1 MATCH (n)-[]->(m) RETURN m } AS c;",
      ast_generator,
      "COLLECT subqueries cannot have a periodic commit.");
  // The outer query may still have one - only the body is refused.
  {
    const auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("USING PERIODIC COMMIT 1 MATCH (n) WHERE EXISTS { MATCH (n)-[]->(m) RETURN m } "
                                 "SET n.x = 1 RETURN n;"));
    ASSERT_TRUE(query);
    EXPECT_NE(query->pre_query_directives_.commit_frequency_, nullptr);
  }
}

TEST_P(CypherMainVisitorTest, SubqueryBodyRefusesUnsupportedClausesByConstruct) {
  auto &ast_generator = *GetParam();

  // The allowlist and the memory-limit check both take the construct by value, so hardcoding either back to EXISTS
  // compiles. These are the only assertions on those two messages under either fold.
  TestInvalidQueryWithMessage<SyntaxException>(
      "MATCH (n) WHERE EXISTS { CREATE (x:Tmp) } RETURN n;",
      ast_generator,
      "Only MATCH, UNWIND, WHERE, WITH, and RETURN clauses are allowed in EXISTS subqueries.");
  TestInvalidQueryWithMessage<SyntaxException>(
      "MATCH (n) RETURN COUNT { CREATE (x:Tmp) } AS c;",
      ast_generator,
      "Only MATCH, UNWIND, WHERE, WITH, and RETURN clauses are allowed in COUNT subqueries.");
  // UNWIND is admitted, but a write after it is not.
  TestInvalidQueryWithMessage<SyntaxException>(
      "MATCH (n) RETURN COUNT { UNWIND [1] AS x CREATE (:Tmp) RETURN x } AS c;",
      ast_generator,
      "Only MATCH, UNWIND, WHERE, WITH, and RETURN clauses are allowed in COUNT subqueries.");
  // Each UNION branch is validated separately, so a write hidden in a later branch is refused by the same message.
  TestInvalidQueryWithMessage<SyntaxException>(
      "MATCH (n) RETURN COUNT { MATCH (n)-[]->(m) RETURN m UNION CREATE (x:T) RETURN x } AS c;",
      ast_generator,
      "Only MATCH, UNWIND, WHERE, WITH, and RETURN clauses are allowed in COUNT subqueries.");

  TestInvalidQueryWithMessage<SyntaxException>(
      "MATCH (n) WHERE EXISTS { MATCH (n)-[]->(m) RETURN m QUERY MEMORY LIMIT 1MB } RETURN n;",
      ast_generator,
      "EXISTS subqueries cannot have a query memory limit.");
  TestInvalidQueryWithMessage<SyntaxException>(
      "MATCH (n) RETURN COUNT { MATCH (n)-[]->(m) RETURN m QUERY MEMORY LIMIT 1MB } AS c;",
      ast_generator,
      "COUNT subqueries cannot have a query memory limit.");
  TestInvalidQueryWithMessage<SyntaxException>(
      "MATCH (n) RETURN COLLECT { MATCH (n)-[]->(m) RETURN m QUERY MEMORY LIMIT 1MB } AS c;",
      ast_generator,
      "COLLECT subqueries cannot have a query memory limit.");
}

TEST_P(CypherMainVisitorTest, CountSubqueryParsesToACountFold) {
  auto &ast_generator = *GetParam();

  // Nothing else reaches visitCountSubquery: every other COUNT case here is a refusal, and the planner tests use a
  // macro. The risk is visitAtom's arm order - COUNT { ... } also satisfies the COUNT() arm, which would be count(*).
  auto count_fold_of = [&](const std::string &query_string) {
    const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query_string));
    EXPECT_TRUE(query);
    const auto *single_query = query->single_query_;
    const auto *ret = dynamic_cast<Return *>(single_query->clauses_.back());
    EXPECT_TRUE(ret);
    return dynamic_cast<SubqueryExpression *>(ret->body_.named_expressions[0]->expression_);
  };

  const auto *upper = count_fold_of("MATCH (n) RETURN COUNT { MATCH (n)-[]->(m) } AS c;");
  ASSERT_NE(upper, nullptr) << "COUNT { ... } did not parse to a SubqueryExpression";
  EXPECT_EQ(upper->fold_, SubqueryExpression::Fold::kCount);

  // Lowercase is the spelling that collides with the aggregation.
  const auto *lower = count_fold_of("MATCH (n) RETURN count { MATCH (n)-[]->(m) } AS c;");
  ASSERT_NE(lower, nullptr) << "count { ... } did not parse to a SubqueryExpression";
  EXPECT_EQ(lower->fold_, SubqueryExpression::Fold::kCount);

  // ... and COUNT(*) must still reach the aggregation.
  {
    const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH (n) RETURN COUNT(*) AS c;"));
    ASSERT_TRUE(query);
    const auto *ret = dynamic_cast<Return *>(query->single_query_->clauses_.back());
    ASSERT_TRUE(ret);
    const auto *aggregation = dynamic_cast<Aggregation *>(ret->body_.named_expressions[0]->expression_);
    ASSERT_NE(aggregation, nullptr) << "COUNT(*) no longer parses as an aggregation";
    EXPECT_EQ(aggregation->op_, Aggregation::Op::COUNT);
  }
}

TEST_P(CypherMainVisitorTest, ExistsBodyRefusesParallelExecution) {
  auto &ast_generator = *GetParam();

  TestInvalidQueryWithMessage<SyntaxException>(
      "MATCH (n) WHERE EXISTS { USING PARALLEL EXECUTION MATCH (n)-[]->(m) RETURN m } RETURN n;",
      ast_generator,
      "EXISTS subqueries cannot use parallel execution.");
  TestInvalidQueryWithMessage<SyntaxException>(
      "MATCH (n) WHERE EXISTS { USING PARALLEL EXECUTION 4 MATCH (n)-[]->(m) RETURN m } RETURN n;",
      ast_generator,
      "EXISTS subqueries cannot use parallel execution.");
  TestInvalidQueryWithMessage<SyntaxException>(
      "MATCH (n) RETURN COUNT { USING PARALLEL EXECUTION MATCH (n)-[]->(m) RETURN m } AS c;",
      ast_generator,
      "COUNT subqueries cannot use parallel execution.");
  TestInvalidQueryWithMessage<SyntaxException>(
      "MATCH (n) RETURN COLLECT { USING PARALLEL EXECUTION MATCH (n)-[]->(m) RETURN m } AS c;",
      ast_generator,
      "COLLECT subqueries cannot use parallel execution.");
  // The outer query may still have one - only the body is refused.
  {
    const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(
        "USING PARALLEL EXECUTION MATCH (n) WHERE EXISTS { MATCH (n)-[]->(m) RETURN m } RETURN n;"));
    ASSERT_TRUE(query);
    EXPECT_TRUE(query->pre_query_directives_.parallel_execution_);
  }
}

TEST_P(CypherMainVisitorTest, ExistsBodyIsNotJudgedByTheEnclosingWith) {
  auto &ast_generator = *GetParam();

  // `in_with_` gates "only variables can be non-aliased" for a WITH's own return items. An EXISTS body's clauses are
  // not those items, so the flag must not still be set while they are visited - the body's `RETURN 1` is legal.
  {
    const auto *query =
        dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH (n) WITH n, EXISTS { RETURN 1 } AS e RETURN e;"));
    ASSERT_TRUE(query);
    const auto *with = dynamic_cast<With *>(query->single_query_->clauses_[1]);
    ASSERT_TRUE(with);
    ASSERT_EQ(with->body_.named_expressions.size(), 2U);
    EXPECT_TRUE(dynamic_cast<SubqueryExpression *>(with->body_.named_expressions[1]->expression_));
  }
  // `visitReturnBody` visits ORDER BY before the return items, both while the flag is set, so the body of an EXISTS
  // sorted on is judged by the same rule and was refused for the same reason.
  {
    const auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("MATCH (n) WITH n ORDER BY EXISTS { RETURN 1 } RETURN n;"));
    ASSERT_TRUE(query);
    const auto *with = dynamic_cast<With *>(query->single_query_->clauses_[1]);
    ASSERT_TRUE(with);
    ASSERT_EQ(with->body_.order_by.size(), 1U);
    EXPECT_TRUE(dynamic_cast<SubqueryExpression *>(with->body_.order_by[0].expression));
  }
  // Clearing the flag for the body does not disarm it for the body's own WITH, which has return items of its own.
  {
    const auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("MATCH (n) WITH n, EXISTS { MATCH (m) WITH m AS m RETURN 1 } AS e RETURN e;"));
    ASSERT_TRUE(query);
  }
  TestInvalidQueryWithMessage<SemanticException>(
      "MATCH (n) WITH n, EXISTS { MATCH (m) WITH m, m.prop RETURN 1 } AS e RETURN e;",
      ast_generator,
      "Only variables can be non-aliased in WITH.");
  // The outer WITH's own items are still checked. The body is aliased, so this can only be the `n.prop`.
  TestInvalidQueryWithMessage<SemanticException>("MATCH (n) WITH n, EXISTS { RETURN 1 AS c } AS e, n.prop RETURN e;",
                                                 ast_generator,
                                                 "Only variables can be non-aliased in WITH.");
}

TEST_P(CypherMainVisitorTest, SubqueryExpression) {
  auto &ast_generator = *GetParam();
  {
    const auto *query =
        dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH (n) WHERE exists((n)-[]->()) RETURN n;"));
    const auto *match = dynamic_cast<Match *>(query->single_query_->clauses_[0]);

    const auto *exists = dynamic_cast<SubqueryExpression *>(match->where_->expression_);

    ASSERT_TRUE(exists);

    const auto pattern = exists->GetPattern();
    ASSERT_TRUE(pattern->atoms_.size() == 3);

    const auto *node1 = dynamic_cast<NodeAtom *>(pattern->atoms_[0]);
    const auto *edge = dynamic_cast<EdgeAtom *>(pattern->atoms_[1]);
    const auto *node2 = dynamic_cast<NodeAtom *>(pattern->atoms_[2]);

    ASSERT_TRUE(node1);
    ASSERT_TRUE(edge);
    ASSERT_TRUE(node2);
    CheckRWType(query, kRead);
  }

  {
    const auto *query =
        dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH (n) WHERE exists((n)-[]->()-[]->()) RETURN n;"));
    const auto *match = dynamic_cast<Match *>(query->single_query_->clauses_[0]);

    const auto *exists = dynamic_cast<SubqueryExpression *>(match->where_->expression_);

    ASSERT_TRUE(exists);

    const auto pattern = exists->GetPattern();
    ASSERT_TRUE(pattern->atoms_.size() == 5);

    const auto *node1 = dynamic_cast<NodeAtom *>(pattern->atoms_[0]);
    const auto *edge = dynamic_cast<EdgeAtom *>(pattern->atoms_[1]);
    const auto *node2 = dynamic_cast<NodeAtom *>(pattern->atoms_[2]);
    const auto *edge2 = dynamic_cast<EdgeAtom *>(pattern->atoms_[3]);
    const auto *node3 = dynamic_cast<NodeAtom *>(pattern->atoms_[4]);

    ASSERT_TRUE(node1);
    ASSERT_TRUE(edge);
    ASSERT_TRUE(node2);
    ASSERT_TRUE(edge2);
    ASSERT_TRUE(node3);
    CheckRWType(query, kRead);
  }
}

TEST_P(CypherMainVisitorTest, CallSubqueryThrow) {
  auto &ast_generator = *GetParam();

  TestInvalidQueryWithMessage<SyntaxException>("MATCH (n) CALL { MATCH (m) RETURN m QUERY MEMORY UNLIMITED } RETURN n",
                                               ast_generator,
                                               "Memory limit cannot be set on subqueries!");

  TestInvalidQuery<SyntaxException>("MATCH (t:Team) CALL (t AS teams) { RETURN 1 AS x } RETURN t", ast_generator);

  TestInvalidQuery<SyntaxException>("MATCH (n) CALL (*, n) { RETURN 1 AS x } RETURN n", ast_generator);

  TestInvalidQuery<SyntaxException>("MATCH (n) CALL (n.prop) { RETURN 1 AS x } RETURN n", ast_generator);

  // The procedure form parses - so that it can be rejected by name rather than as a syntax error.
  TestInvalidQueryWithMessage<SemanticException>(
      "MATCH (n) OPTIONAL CALL mg.procedures() YIELD name RETURN n, name",
      ast_generator,
      "OPTIONAL is supported only on a CALL subquery, not on a procedure call.");
}

TEST_P(CypherMainVisitorTest, CallSubqueryOptional) {
  auto &ast_generator = *GetParam();

  auto const parse_call_subquery = [](auto &generator, const std::string &query) {
    const auto *cypher_query = dynamic_cast<CypherQuery *>(generator.ParseQuery(query));
    return dynamic_cast<CallSubquery *>(cypher_query->single_query_->clauses_[1]);
  };

  {
    const auto *call_subquery =
        parse_call_subquery(ast_generator, "MATCH (n) OPTIONAL CALL { MATCH (m) RETURN m } RETURN n, m");
    ASSERT_TRUE(call_subquery);
    EXPECT_TRUE(call_subquery->optional_);
    EXPECT_FALSE(call_subquery->has_variable_scope_);
  }

  {
    const auto *call_subquery =
        parse_call_subquery(ast_generator, "MATCH (n) OPTIONAL CALL (n) { MATCH (n)-[]->(m) RETURN m } RETURN n, m");
    ASSERT_TRUE(call_subquery);
    EXPECT_TRUE(call_subquery->optional_);
    EXPECT_TRUE(call_subquery->has_variable_scope_);
    EXPECT_EQ(call_subquery->scoped_variables_.size(), 1U);
  }

  {
    const auto *call_subquery =
        parse_call_subquery(ast_generator, "MATCH (n) OPTIONAL CALL (*) { MATCH (m) RETURN m } RETURN n, m");
    ASSERT_TRUE(call_subquery);
    EXPECT_TRUE(call_subquery->optional_);
    EXPECT_TRUE(call_subquery->all_variables_scoped_);
  }

  {
    const auto *call_subquery = parse_call_subquery(
        ast_generator,
        "MATCH (n) OPTIONAL CALL (n) { MATCH (n)-[]->(m) RETURN m } IN TRANSACTIONS OF 10 ROWS RETURN n, m");
    ASSERT_TRUE(call_subquery);
    EXPECT_TRUE(call_subquery->optional_);
    EXPECT_NE(call_subquery->cypher_query_->pre_query_directives_.commit_frequency_, nullptr);
  }

  {
    // `optional` is a valid variable name, and one sitting immediately before CALL must not be read as the keyword.
    const auto *cypher_query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("UNWIND [1] AS optional CALL (optional) { RETURN 1 AS x } RETURN optional, x"));
    const auto *call_subquery = dynamic_cast<CallSubquery *>(cypher_query->single_query_->clauses_[1]);
    ASSERT_TRUE(call_subquery);
    EXPECT_FALSE(call_subquery->optional_);
    EXPECT_TRUE(call_subquery->has_variable_scope_);
  }
}

TEST_P(CypherMainVisitorTest, CallSubqueryConditional) {
  AddProc(*mock_module, "proc", {}, {"res"}, GraphAccess::Read);
  auto &ast_generator = *GetParam();
  // The query and its CALL's sole clause as a ConditionalBranches; a null `branches` when the shape differs.
  auto const parse_branches = [&](const std::string &query) -> std::pair<const CypherQuery *, ConditionalBranches *> {
    const auto *cypher_query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query));
    if (!cypher_query || cypher_query->single_query_->clauses_.size() < 2) return {cypher_query, nullptr};
    const auto *call_subquery = dynamic_cast<CallSubquery *>(cypher_query->single_query_->clauses_[1]);
    if (!call_subquery) return {cypher_query, nullptr};
    const auto &clauses = call_subquery->cypher_query_->single_query_->clauses_;
    if (clauses.size() != 1) return {cypher_query, nullptr};
    return {cypher_query, dynamic_cast<ConditionalBranches *>(clauses[0])};
  };

  {
    auto const [query, branches] = parse_branches(
        "UNWIND [1] AS i CALL (i) { WHEN i = 1 THEN RETURN 1 AS x "
        "WHEN i = 2 THEN { RETURN 2 AS x UNION RETURN 3 AS x } ELSE RETURN 4 AS x } RETURN x");
    ASSERT_TRUE(branches);
    ASSERT_EQ(branches->branches_.size(), 3U);
    EXPECT_TRUE(dynamic_cast<EqualOperator *>(branches->branches_[0].predicate->expression_));
    EXPECT_TRUE(dynamic_cast<EqualOperator *>(branches->branches_[1].predicate->expression_));
    EXPECT_EQ(branches->branches_[2].predicate, nullptr);
    EXPECT_TRUE(branches->branches_[0].body->cypher_unions_.empty());
    EXPECT_EQ(branches->branches_[1].body->cypher_unions_.size(), 1U);
    CheckRWType(query, kRead);
  }

  {
    // A nested WHEN is the sole clause of its branch.
    auto const [query, branches] = parse_branches(
        "UNWIND [1] AS i CALL (i) { WHEN i > 0 THEN { WHEN i = 1 THEN RETURN 1 AS x ELSE RETURN 2 AS x } } RETURN x");
    ASSERT_TRUE(branches);
    ASSERT_EQ(branches->branches_.size(), 1U);
    const auto &inner = branches->branches_[0].body->single_query_->clauses_;
    ASSERT_EQ(inner.size(), 1U);
    const auto *inner_branches = dynamic_cast<ConditionalBranches *>(inner[0]);
    ASSERT_TRUE(inner_branches);
    EXPECT_EQ(inner_branches->branches_.size(), 2U);
  }

  {
    // A query may end in a RETURN-less body because a branch writes; any writing branch makes the query a write.
    auto const [query, branches] =
        parse_branches("UNWIND [1] AS i CALL (i) { WHEN i = 1 THEN SET i.p = 1 WHEN i = 2 THEN CREATE (:T) }");
    ASSERT_TRUE(branches);
    EXPECT_TRUE(dynamic_cast<SetProperty *>(branches->branches_[0].body->single_query_->clauses_[0]));
    CheckRWType(query, kWrite);
  }

  {
    auto const [query, branches] = parse_branches(
        "UNWIND [true] AS when CALL (when) { WHEN when THEN RETURN 1 AS then ELSE RETURN 2 AS then } "
        "RETURN then AS else");
    ASSERT_TRUE(branches);
    EXPECT_TRUE(dynamic_cast<Identifier *>(branches->branches_[0].predicate->expression_));
  }

  TestInvalidQueryWithMessage<SyntaxException>(
      "UNWIND [1] AS i CALL { WHEN true THEN RETURN 1 AS x } RETURN x",
      ast_generator,
      "WHEN ... THEN ... is not allowed in 'CALL { ... }'. Use 'CALL () { ... }' instead.");
  TestInvalidQueryWithMessage<SyntaxException>(
      "UNWIND [1] AS i CALL (i) { WHEN true THEN { RETURN 1 AS x QUERY MEMORY UNLIMITED } } RETURN x",
      ast_generator,
      "Memory limit cannot be set on subqueries!");
  TestInvalidQueryWithMessage<SyntaxException>(
      "UNWIND [1] AS i CALL (i) { WHEN true THEN { USING PERIODIC COMMIT 1 CREATE (:T) } }",
      ast_generator,
      "USING cannot be put in a WHEN branch.");
  // Every branch returns rows, every branch updates the graph, or every branch is a standalone procedure call.
  for (auto const *query :
       {"UNWIND [1] AS i CALL (i) { WHEN true THEN CREATE (:T) ELSE RETURN 1 AS x } RETURN i",
        "UNWIND [1] AS i CALL (i) { WHEN true THEN CALL mock_module.proc() YIELD res ELSE CREATE (:T) } RETURN i",
        "UNWIND [1] AS i CALL (i) { WHEN true THEN CALL mock_module.proc() YIELD res ELSE RETURN 1 AS x } RETURN i",
        "UNWIND [1] AS i CALL (i) { WHEN true THEN CREATE (:T) ELSE { WHEN true THEN RETURN 1 AS x } } RETURN i",
        "UNWIND [1] AS i CALL (i) { WHEN true THEN CREATE (:T) "
        "ELSE { WHEN true THEN CALL mock_module.proc() YIELD res } } RETURN i"}) {
    TestInvalidQueryWithMessage<SemanticException>(
        query,
        ast_generator,
        "All WHEN branches must return rows, update the graph, or be a standalone procedure call.");
  }
  TestInvalidQueryWithMessage<SemanticException>(
      "UNWIND [1] AS i CALL (i) { WHEN true THEN CALL mock_module.proc() YIELD res WHERE res > 0 } RETURN i",
      ast_generator,
      "Cannot use a standalone CALL with WHERE in a WHEN branch.");
  // ELSE needs a WHEN before it, comes once, and comes last.
  for (auto const *query : {"UNWIND [1] AS i CALL (i) { ELSE RETURN 1 AS x } RETURN x",
                            "UNWIND [1] AS i CALL (i) { WHEN true THEN RETURN 1 AS x ELSE RETURN 2 AS x "
                            "ELSE RETURN 3 AS x } RETURN x",
                            "UNWIND [1] AS i CALL (i) { ELSE RETURN 1 AS x WHEN true THEN RETURN 2 AS x } RETURN x"}) {
    TestInvalidQuery<SyntaxException>(query, ast_generator);
  }
  // WHEN is the whole body, and a branch with UNION needs braces.
  TestInvalidQuery<SyntaxException>("UNWIND [1] AS i CALL (i) { WITH i WHEN true THEN RETURN 1 AS x } RETURN x",
                                    ast_generator);
  TestInvalidQuery<SyntaxException>(
      "UNWIND [1] AS i CALL (i) { WHEN true THEN RETURN 1 AS x UNION RETURN 2 AS x ELSE RETURN 3 AS x } RETURN x",
      ast_generator);
}

TEST_P(CypherMainVisitorTest, CallSubquery) {
  auto &ast_generator = *GetParam();

  {
    const auto *query =
        dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH (n) CALL { MATCH (m) RETURN m } RETURN n, m"));
    const auto *call_subquery = dynamic_cast<CallSubquery *>(query->single_query_->clauses_[1]);

    const auto *subquery = dynamic_cast<CypherQuery *>(call_subquery->cypher_query_);
    ASSERT_TRUE(subquery);

    const auto *match = dynamic_cast<Match *>(subquery->single_query_->clauses_[0]);
    ASSERT_TRUE(match);
    CheckRWType(query, kRead);
  }

  {
    const auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("MATCH (n) CALL { MATCH (m) RETURN (m) UNION MATCH (m) RETURN m } RETURN n, m"));
    const auto *call_subquery = dynamic_cast<CallSubquery *>(query->single_query_->clauses_[1]);

    const auto *subquery = dynamic_cast<CypherQuery *>(call_subquery->cypher_query_);
    ASSERT_TRUE(subquery);

    const auto *match = dynamic_cast<Match *>(subquery->single_query_->clauses_[0]);
    ASSERT_TRUE(match);

    const auto unions = subquery->cypher_unions_;
    ASSERT_TRUE(unions.size() == 1);
    CheckRWType(query, kRead);
  }

  {
    const auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("MATCH (n) CALL { MATCH (m) RETURN (m) UNION ALL MATCH (m) RETURN m } RETURN n, m"));
    const auto *call_subquery = dynamic_cast<CallSubquery *>(query->single_query_->clauses_[1]);

    const auto *subquery = dynamic_cast<CypherQuery *>(call_subquery->cypher_query_);
    ASSERT_TRUE(subquery);

    const auto *match = dynamic_cast<Match *>(subquery->single_query_->clauses_[0]);
    ASSERT_TRUE(match);

    const auto unions = subquery->cypher_unions_;
    ASSERT_TRUE(unions.size() == 1);
    CheckRWType(query, kRead);
  }

  {
    const auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("MATCH (n) CALL { MATCH (m) CALL { MATCH (o) RETURN o} RETURN m, o } RETURN n, m, o"));
    const auto *call_subquery = dynamic_cast<CallSubquery *>(query->single_query_->clauses_[1]);

    const auto *subquery = dynamic_cast<CypherQuery *>(call_subquery->cypher_query_);
    ASSERT_TRUE(subquery);

    const auto *match = dynamic_cast<Match *>(subquery->single_query_->clauses_[0]);
    ASSERT_TRUE(match);

    const auto *nested_subquery = dynamic_cast<CallSubquery *>(subquery->single_query_->clauses_[1]);
    ASSERT_TRUE(nested_subquery);

    const auto *nested_cypher = dynamic_cast<CypherQuery *>(nested_subquery->cypher_query_);
    ASSERT_TRUE(nested_cypher);

    const auto *nested_match = dynamic_cast<Match *>(nested_cypher->single_query_->clauses_[0]);
    ASSERT_TRUE(nested_match);
    CheckRWType(query, kRead);
  }

  {
    const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH (n) CALL { CREATE () } RETURN n;"));
    const auto *call_subquery = dynamic_cast<CallSubquery *>(query->single_query_->clauses_[1]);

    const auto *subquery = dynamic_cast<CypherQuery *>(call_subquery->cypher_query_);
    ASSERT_TRUE(subquery);

    CheckRWType(query, kWrite);
  }

  {
    const auto *query =
        dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH (n) CALL { MATCH (m) SET m.p = 1 } RETURN n;"));
    const auto *call_subquery = dynamic_cast<CallSubquery *>(query->single_query_->clauses_[1]);

    const auto *subquery = dynamic_cast<CypherQuery *>(call_subquery->cypher_query_);
    ASSERT_TRUE(subquery);

    CheckRWType(query, kWrite);
  }
}

TEST_P(CypherMainVisitorTest, PatternComprehensionInReturn) {
  auto &ast_generator = *GetParam();
  {
    const auto *query =
        dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH (n) RETURN [(n)-->(b) | b.val] AS res;"));
    const auto *ret = dynamic_cast<Return *>(query->single_query_->clauses_[1]);

    const auto *pc = dynamic_cast<PatternComprehension *>(ret->body_.named_expressions[0]->expression_);
    ASSERT_TRUE(pc);

    // Check for variable_
    EXPECT_EQ(pc->variable_, nullptr);

    // Check for pattern_
    const auto pattern = pc->pattern_;
    ASSERT_TRUE(pattern->atoms_.size() == 3);

    const auto *node1 = dynamic_cast<NodeAtom *>(pattern->atoms_[0]);
    const auto *edge = dynamic_cast<EdgeAtom *>(pattern->atoms_[1]);
    const auto *node2 = dynamic_cast<NodeAtom *>(pattern->atoms_[2]);

    ASSERT_TRUE(node1);
    ASSERT_TRUE(edge);
    ASSERT_TRUE(node2);

    // Check for filter_
    EXPECT_EQ(pc->filter_, nullptr);

    // Check for resultExpr_
    const auto *result_expr = pc->resultExpr_;
    ASSERT_TRUE(result_expr);
    CheckRWType(query, kRead);
  }
  {
    const auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("MATCH (n) RETURN [(n)-->(b) WHERE b.id=1 | b.val] AS res;"));
    const auto *ret = dynamic_cast<Return *>(query->single_query_->clauses_[1]);

    const auto *pc = dynamic_cast<PatternComprehension *>(ret->body_.named_expressions[0]->expression_);
    ASSERT_TRUE(pc);

    // Check for variable_
    EXPECT_EQ(pc->variable_, nullptr);

    // Check for pattern_
    const auto pattern = pc->pattern_;
    ASSERT_TRUE(pattern->atoms_.size() == 3);

    const auto *node1 = dynamic_cast<NodeAtom *>(pattern->atoms_[0]);
    const auto *edge = dynamic_cast<EdgeAtom *>(pattern->atoms_[1]);
    const auto *node2 = dynamic_cast<NodeAtom *>(pattern->atoms_[2]);

    ASSERT_TRUE(node1);
    ASSERT_TRUE(edge);
    ASSERT_TRUE(node2);

    // Check for filter_
    const auto *filter = pc->filter_;
    ASSERT_TRUE(filter);
    ASSERT_TRUE(filter->expression_);

    // Check for resultExpr_
    const auto *result_expr = pc->resultExpr_;
    ASSERT_TRUE(result_expr);
    CheckRWType(query, kRead);
  }
  {
    const auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("MATCH (n) RETURN [p = (n)-->(b) WHERE b.id=1 | b.val] AS res;"));
    const auto *ret = dynamic_cast<Return *>(query->single_query_->clauses_[1]);

    const auto *pc = dynamic_cast<PatternComprehension *>(ret->body_.named_expressions[0]->expression_);
    ASSERT_TRUE(pc);

    // Check for variable_
    ASSERT_TRUE(pc->variable_);

    // Check for pattern_
    const auto pattern = pc->pattern_;
    ASSERT_TRUE(pattern->atoms_.size() == 3);

    const auto *node1 = dynamic_cast<NodeAtom *>(pattern->atoms_[0]);
    const auto *edge = dynamic_cast<EdgeAtom *>(pattern->atoms_[1]);
    const auto *node2 = dynamic_cast<NodeAtom *>(pattern->atoms_[2]);

    ASSERT_TRUE(node1);
    ASSERT_TRUE(edge);
    ASSERT_TRUE(node2);

    // Check for filter_
    const auto *filter = pc->filter_;
    ASSERT_TRUE(filter);
    ASSERT_TRUE(filter->expression_);

    // Check for resultExpr_
    const auto *result_expr = pc->resultExpr_;
    ASSERT_TRUE(result_expr);
    CheckRWType(query, kRead);
  }
}

TEST_P(CypherMainVisitorTest, PatternComprehensionInWith) {
  auto &ast_generator = *GetParam();

  {
    const auto *query =
        dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH (n) WITH [(n)-->(b) | b.val] AS res RETURN res;"));
    const auto *with = dynamic_cast<With *>(query->single_query_->clauses_[1]);

    const auto *pc = dynamic_cast<PatternComprehension *>(with->body_.named_expressions[0]->expression_);
    ASSERT_TRUE(pc);

    // Check for variable_
    EXPECT_EQ(pc->variable_, nullptr);

    // Check for pattern_
    const auto pattern = pc->pattern_;
    ASSERT_TRUE(pattern->atoms_.size() == 3);

    const auto *node1 = dynamic_cast<NodeAtom *>(pattern->atoms_[0]);
    const auto *edge = dynamic_cast<EdgeAtom *>(pattern->atoms_[1]);
    const auto *node2 = dynamic_cast<NodeAtom *>(pattern->atoms_[2]);

    ASSERT_TRUE(node1);
    ASSERT_TRUE(edge);
    ASSERT_TRUE(node2);

    // Check for filter_
    EXPECT_EQ(pc->filter_, nullptr);

    // Check for resultExpr_
    const auto *result_expr = pc->resultExpr_;
    ASSERT_TRUE(result_expr);
    CheckRWType(query, kRead);
  }
  {
    const auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("MATCH (n) WITH [(n)-->(b) WHERE b.id=1 | b.val] AS res RETURN res;"));
    const auto *with = dynamic_cast<With *>(query->single_query_->clauses_[1]);

    const auto *pc = dynamic_cast<PatternComprehension *>(with->body_.named_expressions[0]->expression_);
    ASSERT_TRUE(pc);

    // Check for variable_
    EXPECT_EQ(pc->variable_, nullptr);

    // Check for pattern_
    const auto pattern = pc->pattern_;
    ASSERT_TRUE(pattern->atoms_.size() == 3);

    const auto *node1 = dynamic_cast<NodeAtom *>(pattern->atoms_[0]);
    const auto *edge = dynamic_cast<EdgeAtom *>(pattern->atoms_[1]);
    const auto *node2 = dynamic_cast<NodeAtom *>(pattern->atoms_[2]);

    ASSERT_TRUE(node1);
    ASSERT_TRUE(edge);
    ASSERT_TRUE(node2);

    // Check for filter_
    const auto *filter = pc->filter_;
    ASSERT_TRUE(filter);
    ASSERT_TRUE(filter->expression_);

    // Check for resultExpr_
    const auto *result_expr = pc->resultExpr_;
    ASSERT_TRUE(result_expr);
    CheckRWType(query, kRead);
  }
  {
    const auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("MATCH (n) WITH [p = (n)-->(b) WHERE b.id=1 | b.val] AS res RETURN res;"));
    const auto *with = dynamic_cast<With *>(query->single_query_->clauses_[1]);

    const auto *pc = dynamic_cast<PatternComprehension *>(with->body_.named_expressions[0]->expression_);
    ASSERT_TRUE(pc);

    // Check for variable_
    ASSERT_TRUE(pc->variable_);

    // Check for pattern_
    const auto pattern = pc->pattern_;
    ASSERT_TRUE(pattern->atoms_.size() == 3);

    const auto *node1 = dynamic_cast<NodeAtom *>(pattern->atoms_[0]);
    const auto *edge = dynamic_cast<EdgeAtom *>(pattern->atoms_[1]);
    const auto *node2 = dynamic_cast<NodeAtom *>(pattern->atoms_[2]);

    ASSERT_TRUE(node1);
    ASSERT_TRUE(edge);
    ASSERT_TRUE(node2);

    // Check for filter_
    const auto *filter = pc->filter_;
    ASSERT_TRUE(filter);
    ASSERT_TRUE(filter->expression_);

    // Check for resultExpr_
    const auto *result_expr = pc->resultExpr_;
    ASSERT_TRUE(result_expr);
    CheckRWType(query, kRead);
  }
}

TEST_P(CypherMainVisitorTest, CreateEnumQuery) {
  auto &ast_generator = *GetParam();
  {
    const auto *query =
        dynamic_cast<CreateEnumQuery *>(ast_generator.ParseQuery("CREATE ENUM Status VALUES { GOOD, BAD };"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->enum_name_, "Status");
    ASSERT_EQ(query->enum_values_.size(), 2);
    ASSERT_EQ(query->enum_values_[0], "GOOD");
    ASSERT_EQ(query->enum_values_[1], "BAD");
  }
  {
    const auto *query =
        dynamic_cast<CreateEnumQuery *>(ast_generator.ParseQuery("CREATE ENUM `Status` VALUES { `GOOD` };"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->enum_name_, "Status");
    ASSERT_EQ(query->enum_values_.size(), 1);
    ASSERT_EQ(query->enum_values_[0], "GOOD");
  }

  ASSERT_THROW(ast_generator.ParseQuery("CREATE ENUM Status { GOOD, BAD };"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("CREATE ENUM Status VALUES { GOOD, };"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("CREATE Status VALUES { GOOD, BAD};"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("CREATE ENUM Status VALUES { GOOD, BAD;"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("CREATE ENUM Status VALUES GOOD, BAD };"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("CREATE ENUM Status VALUES GOOD, BAD;"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, ShowEnumsQuery) {
  auto &ast_generator = *GetParam();
  const auto *query = dynamic_cast<ShowEnumsQuery *>(ast_generator.ParseQuery("SHOW ENUMS;"));
  ASSERT_NE(query, nullptr);
}

TEST_P(CypherMainVisitorTest, AlterEnumAddValueQuery) {
  auto &ast_generator = *GetParam();
  {
    const auto *query =
        dynamic_cast<AlterEnumAddValueQuery *>(ast_generator.ParseQuery("ALTER ENUM Status ADD VALUE MEDIUM;"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->enum_name_, "Status");
    ASSERT_EQ(query->enum_value_, "MEDIUM");
  }
  {
    const auto *query =
        dynamic_cast<AlterEnumAddValueQuery *>(ast_generator.ParseQuery("ALTER ENUM `Status` ADD VALUE `MEDIUM`;"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->enum_name_, "Status");
    ASSERT_EQ(query->enum_value_, "MEDIUM");
  }

  ASSERT_THROW(ast_generator.ParseQuery("ALTER ENUM Status ADD VALUE { SOMETHING };"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("ALTER ENUM Status ADD VALUE { SOMETHING, MEDIUM };"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("ALTER ENUM Status VALUES MEDIUM;"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("ALTER Status ADD VALUE MEDIUM;"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("ALTER ENUM Status ADD VALUE SOMETHING, MEDIUM;"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, AlterEnumUpdateValueQuery) {
  auto &ast_generator = *GetParam();
  {
    const auto *query = dynamic_cast<AlterEnumUpdateValueQuery *>(
        ast_generator.ParseQuery("ALTER ENUM Status UPDATE VALUE Good TO Bad;"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->enum_name_, "Status");
    ASSERT_EQ(query->old_enum_value_, "Good");
    ASSERT_EQ(query->new_enum_value_, "Bad");
  }
  {
    const auto *query = dynamic_cast<AlterEnumUpdateValueQuery *>(
        ast_generator.ParseQuery("ALTER ENUM `Status` UPDATE VALUE `Good` TO `Bad`;"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->enum_name_, "Status");
    ASSERT_EQ(query->old_enum_value_, "Good");
    ASSERT_EQ(query->new_enum_value_, "Bad");
  }

  ASSERT_THROW(ast_generator.ParseQuery("ALTER ENUM Status ADD VALUE Good TO Bad;"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("ALTER ENUM Status UPDATE Good TO Bad;"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("ALTER ENUM Status UPDATE VALUE Good TO { Bad };"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("ALTER Status UPDATE VALUE { Good } TO Bad;"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("ALTER ENUM Status UPDATE VALUE Good Bad;"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, AlterEnumRemoveValueQuery) {
  auto &ast_generator = *GetParam();
  {
    const auto *query =
        dynamic_cast<AlterEnumRemoveValueQuery *>(ast_generator.ParseQuery("ALTER ENUM Status REMOVE VALUE Good;"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->enum_name_, "Status");
    ASSERT_EQ(query->removed_value_, "Good");
  }
  {
    const auto *query =
        dynamic_cast<AlterEnumRemoveValueQuery *>(ast_generator.ParseQuery("ALTER ENUM `Status` REMOVE VALUE `Good`;"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->enum_name_, "Status");
    ASSERT_EQ(query->removed_value_, "Good");
  }
}

TEST_P(CypherMainVisitorTest, DropEnumQuery) {
  auto &ast_generator = *GetParam();
  {
    const auto *query = dynamic_cast<DropEnumQuery *>(ast_generator.ParseQuery("DROP ENUM Status;"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->enum_name_, "Status");
  }
  {
    const auto *query = dynamic_cast<DropEnumQuery *>(ast_generator.ParseQuery("DROP ENUM `Status`;"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->enum_name_, "Status");
  }
}

TEST_P(CypherMainVisitorTest, TopLevelPeriodicCommitQuery) {
  auto &ast_generator = *GetParam();
  {
    const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("USING PERIODIC COMMIT 10 CREATE (n);"));
    ASSERT_NE(query, nullptr);
    ASSERT_TRUE(query->pre_query_directives_.commit_frequency_);

    ast_generator.CheckLiteral(query->pre_query_directives_.commit_frequency_, 10);
    CheckRWType(query, kWrite);
  }

  {
    ASSERT_THROW(ast_generator.ParseQuery("USING PERIODIC COMMIT 'a' CREATE (n);"), SyntaxException);
  }

  {
    ASSERT_THROW(ast_generator.ParseQuery("USING PERIODIC COMMIT -1 CREATE (n);"), SyntaxException);
  }

  {
    ASSERT_THROW(ast_generator.ParseQuery("USING PERIODIC COMMIT 3.0 CREATE (n);"), SyntaxException);
  }

  {
    ASSERT_THROW(ast_generator.ParseQuery("USING PERIODIC COMMIT 10, PERIODIC COMMIT 10 CREATE (n);"), SyntaxException);
  }
}

TEST_P(CypherMainVisitorTest, NestedPeriodicCommitQuery) {
  auto &ast_generator = *GetParam();
  {
    const auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("UNWIND range(1, 100) as x CALL { CREATE () } IN TRANSACTIONS OF 10 ROWS;"));

    ASSERT_NE(query, nullptr);
    ASSERT_TRUE(query->single_query_);

    auto *single_query = query->single_query_;

    ASSERT_EQ(single_query->clauses_.size(), 2U);

    auto *call_subquery = dynamic_cast<CallSubquery *>(single_query->clauses_[1]);
    const auto *nested_query = dynamic_cast<CypherQuery *>(call_subquery->cypher_query_);

    ASSERT_TRUE(nested_query);
    ASSERT_TRUE(nested_query->pre_query_directives_.commit_frequency_);

    ast_generator.CheckLiteral(nested_query->pre_query_directives_.commit_frequency_, 10);
    CheckRWType(query, kWrite);
  }

  {
    ASSERT_THROW(ast_generator.ParseQuery("UNWIND range(1, 100) as x CALL { CREATE () } IN TRANSACTIONS OF 'a' ROWS;"),
                 SyntaxException);
  }

  {
    ASSERT_THROW(ast_generator.ParseQuery("UNWIND range(1, 100) as x CALL { CREATE () } IN TRANSACTIONS OF -1 ROWS;"),
                 SyntaxException);
  }

  {
    ASSERT_THROW(ast_generator.ParseQuery("UNWIND range(1, 100) as x CALL { CREATE () } IN TRANSACTIONS OF 3.0 ROWS;"),
                 SyntaxException);
  }
}

TEST_P(CypherMainVisitorTest, ParallelExecutionCacheDisabling) {
  {
    ParsingContext context;
    AstStorage storage;
    Parameters parameters;
    CypherMainVisitor visitor(context, &storage, &parameters);
    ::frontend::opencypher::Parser parser("USING PARALLEL EXECUTION 4 CREATE (n);");
    visitor.visit(parser.tree());
    ASSERT_FALSE(visitor.GetQueryInfo().is_cacheable);
  }

  {
    ParsingContext context;
    AstStorage storage;
    Parameters parameters;
    CypherMainVisitor visitor(context, &storage, &parameters);
    ::frontend::opencypher::Parser parser("USING PARALLEL EXECUTION CREATE (n);");
    visitor.visit(parser.tree());
    ASSERT_TRUE(visitor.GetQueryInfo().is_cacheable);
  }
}

TEST_P(CypherMainVisitorTest, TopLevelParallelExecutionQuery) {
  auto &ast_generator = *GetParam();
  {
    const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("USING PARALLEL EXECUTION CREATE (n);"));
    ASSERT_NE(query, nullptr);
    ASSERT_TRUE(query->pre_query_directives_.parallel_execution_);
    ASSERT_EQ(query->pre_query_directives_.num_threads_, nullptr);
    CheckRWType(query, kWrite);
  }

  {
    const auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("USING PARALLEL EXECUTION 4 CREATE (n);"));
    ASSERT_NE(query, nullptr);
    ASSERT_TRUE(query->pre_query_directives_.parallel_execution_);
    ASSERT_NE(query->pre_query_directives_.num_threads_, nullptr);
    ast_generator.CheckLiteral(query->pre_query_directives_.num_threads_, 4);
    CheckRWType(query, kWrite);
  }

  {
    const auto *query =
        dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("USING PARALLEL EXECUTION 4 MATCH (n) RETURN n;"));
    ASSERT_NE(query, nullptr);
    ASSERT_TRUE(query->pre_query_directives_.parallel_execution_);
    ASSERT_NE(query->pre_query_directives_.num_threads_, nullptr);
    ast_generator.CheckLiteral(query->pre_query_directives_.num_threads_, 4);
    CheckRWType(query, kRead);
  }

  ASSERT_THROW(ast_generator.ParseQuery("USING 4 PARALLEL EXECUTION CREATE (n);"), SyntaxException);
  ASSERT_THROW(ast_generator.ParseQuery("USING PARALLEL 4 EXECUTION CREATE (n);"), SyntaxException);
}

TEST_P(CypherMainVisitorTest, ParallelExecutionWithOtherDirectives) {
  auto &ast_generator = *GetParam();
  {
    const auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("USING PARALLEL EXECUTION, HOPS LIMIT 5 MATCH (n) RETURN n;"));
    ASSERT_NE(query, nullptr);
    ASSERT_TRUE(query->pre_query_directives_.parallel_execution_);
    ASSERT_TRUE(query->pre_query_directives_.hops_limit_);
    ast_generator.CheckLiteral(query->pre_query_directives_.hops_limit_, 5);
    CheckRWType(query, kRead);
  }

  {
    const auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("USING PARALLEL EXECUTION 2, PERIODIC COMMIT 10 CREATE (n);"));
    ASSERT_NE(query, nullptr);
    ASSERT_TRUE(query->pre_query_directives_.parallel_execution_);
    ASSERT_TRUE(query->pre_query_directives_.commit_frequency_);
    ASSERT_NE(query->pre_query_directives_.num_threads_, nullptr);
    ast_generator.CheckLiteral(query->pre_query_directives_.num_threads_, 2);
    ast_generator.CheckLiteral(query->pre_query_directives_.commit_frequency_, 10);
    CheckRWType(query, kWrite);
  }
}

TEST_P(CypherMainVisitorTest, ParallelExecutionValidation) {
  auto &ast_generator = *GetParam();
  {
    ASSERT_THROW(ast_generator.ParseQuery("USING PARALLEL EXECUTION 'a' CREATE (n);"), SyntaxException);
  }

  {
    ASSERT_THROW(ast_generator.ParseQuery("USING PARALLEL EXECUTION -1 CREATE (n);"), SyntaxException);
  }

  {
    ASSERT_THROW(ast_generator.ParseQuery("USING PARALLEL EXECUTION 3.0 CREATE (n);"), SyntaxException);
  }

  {
    ASSERT_THROW(ast_generator.ParseQuery("USING PARALLEL EXECUTION, PARALLEL EXECUTION CREATE (n);"), SyntaxException);
  }
}

TEST_P(CypherMainVisitorTest, ShowSchemaInfoQuery) {
  auto &ast_generator = *GetParam();
  const auto *query = dynamic_cast<ShowSchemaInfoQuery *>(ast_generator.ParseQuery("SHOW SCHEMA INFO;"));
  ASSERT_NE(query, nullptr);
}

TEST_P(CypherMainVisitorTest, ReloadSSLQuery) {
  auto &ast_generator = *GetParam();

  // Valid: RELOAD BOLT_SERVER TLS
  {
    const auto *query = dynamic_cast<ReloadSSLQuery *>(ast_generator.ParseQuery("RELOAD BOLT_SERVER TLS;"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->type_, ReloadSSLQuery::Type::BOLT_SERVER);
  }

  // Case insensitivity
  {
    const auto *query = dynamic_cast<ReloadSSLQuery *>(ast_generator.ParseQuery("reload bolt_server tls;"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->type_, ReloadSSLQuery::Type::BOLT_SERVER);
  }

  // Valid: RELOAD INTRA_CLUSTER TLS
  {
    const auto *query = dynamic_cast<ReloadSSLQuery *>(ast_generator.ParseQuery("RELOAD INTRA_CLUSTER TLS;"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->type_, ReloadSSLQuery::Type::INTRA_CLUSTER);
  }

  // Case insensitivity
  {
    const auto *query = dynamic_cast<ReloadSSLQuery *>(ast_generator.ParseQuery("reload intra_cluster tls;"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->type_, ReloadSSLQuery::Type::INTRA_CLUSTER);
  }

  // Invalid: missing TLS keyword
  {
    ASSERT_THROW(ast_generator.ParseQuery("RELOAD BOLT_SERVER;"), SyntaxException);
  }

  // Invalid: missing BOLT_SERVER
  {
    ASSERT_THROW(ast_generator.ParseQuery("RELOAD TLS;"), SyntaxException);
  }

  // Invalid: wrong order
  {
    ASSERT_THROW(ast_generator.ParseQuery("RELOAD TLS BOLT_SERVER;"), SyntaxException);
  }
}

TEST_P(CypherMainVisitorTest, TtlQuery) {
  auto &ast_generator = *GetParam();
  {
    const auto *query = dynamic_cast<TtlQuery *>(ast_generator.ParseQuery("DISABLE TTL;"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->type_, TtlQuery::Type::DISABLE);
  }
  {
    const auto *query = dynamic_cast<TtlQuery *>(ast_generator.ParseQuery("STOP TTL;"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->type_, TtlQuery::Type::STOP);
  }
  {
    const auto *query = dynamic_cast<TtlQuery *>(ast_generator.ParseQuery("ENABLE TTL;"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->type_, TtlQuery::Type::START);
    ASSERT_EQ(query->period_, nullptr);
    ASSERT_EQ(query->specific_time_, nullptr);
  }
  {
    const auto *query = dynamic_cast<TtlQuery *>(ast_generator.ParseQuery("ENABLE TTL AT \"01:23:45\";"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->type_, TtlQuery::Type::CONFIGURE);
    ASSERT_EQ(query->period_, nullptr);
    ASSERT_NE(query->specific_time_, nullptr);
    auto st = ast_generator.LiteralValue(query->specific_time_);
    ASSERT_TRUE(st.IsString() && st.ValueString() == "01:23:45");
  }
  {
    const auto *query =
        dynamic_cast<TtlQuery *>(ast_generator.ParseQuery("ENABLE TTL AT \"21:09:53\" EVERY \"3h18s\";"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->type_, TtlQuery::Type::CONFIGURE);
    ASSERT_NE(query->period_, nullptr);
    ASSERT_NE(query->specific_time_, nullptr);
    auto p = ast_generator.LiteralValue(query->period_);
    ASSERT_TRUE(p.IsString() && p.ValueString() == "3h18s");
    auto st = ast_generator.LiteralValue(query->specific_time_);
    ASSERT_TRUE(st.IsString() && st.ValueString() == "21:09:53");
  }
  {
    const auto *query = dynamic_cast<TtlQuery *>(ast_generator.ParseQuery("ENABLE TTL EVERY \"5m10s\";"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->type_, TtlQuery::Type::CONFIGURE);
    ASSERT_NE(query->period_, nullptr);
    ASSERT_EQ(query->specific_time_, nullptr);
    auto p = ast_generator.LiteralValue(query->period_);
    ASSERT_TRUE(p.IsString() && p.ValueString() == "5m10s");
  }
  {
    const auto *query = dynamic_cast<TtlQuery *>(ast_generator.ParseQuery("ENABLE TTL EVERY \"56m\" AT \"16:45:00\";"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->type_, TtlQuery::Type::CONFIGURE);
    ASSERT_NE(query->period_, nullptr);
    ASSERT_NE(query->specific_time_, nullptr);
    auto p = ast_generator.LiteralValue(query->period_);
    ASSERT_TRUE(p.IsString() && p.ValueString() == "56m");
    auto st = ast_generator.LiteralValue(query->specific_time_);
    ASSERT_TRUE(st.IsString() && st.ValueString() == "16:45:00");
  }
}

TEST_P(CypherMainVisitorTest, ListComprehension) {
  {
    auto &ast_generator = *GetParam();
    const auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("RETURN [x in ['one', 'two', 'three'] WHERE x = 'one' | toUpper(x)] ;"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->single_query_->clauses_.size(), 1);

    const auto *ret = dynamic_cast<Return *>(query->single_query_->clauses_[0]);
    const auto *lc = dynamic_cast<ListComprehension *>(ret->body_.named_expressions[0]->expression_);
    ASSERT_NE(lc, nullptr);

    ASSERT_NE(lc->identifier_, nullptr);
    ASSERT_NE(lc->list_, nullptr);
    ASSERT_NE(lc->where_, nullptr);
    ASSERT_NE(lc->expression_, nullptr);
  }

  {
    auto &ast_generator = *GetParam();
    const auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("RETURN [x in ['one', 'two', 'three'] WHERE x = 'one'] ;"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->single_query_->clauses_.size(), 1);

    const auto *ret = dynamic_cast<Return *>(query->single_query_->clauses_[0]);
    const auto *lc = dynamic_cast<ListComprehension *>(ret->body_.named_expressions[0]->expression_);
    ASSERT_NE(lc, nullptr);

    ASSERT_NE(lc->identifier_, nullptr);
    ASSERT_NE(lc->list_, nullptr);
    ASSERT_NE(lc->where_, nullptr);
    ASSERT_EQ(lc->expression_, nullptr);
  }

  {
    auto &ast_generator = *GetParam();
    const auto *query =
        dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN [x in ['one', 'two', 'three'] | toUpper(x)] ;"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->single_query_->clauses_.size(), 1);

    const auto *ret = dynamic_cast<Return *>(query->single_query_->clauses_[0]);
    const auto *lc = dynamic_cast<ListComprehension *>(ret->body_.named_expressions[0]->expression_);
    ASSERT_NE(lc, nullptr);

    ASSERT_NE(lc->identifier_, nullptr);
    ASSERT_NE(lc->list_, nullptr);
    ASSERT_EQ(lc->where_, nullptr);
    ASSERT_NE(lc->expression_, nullptr);
  }

  {
    auto &ast_generator = *GetParam();
    const auto *query =
        dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("RETURN [x in ['one', 'two', 'three']] ;"));
    ASSERT_NE(query, nullptr);
    ASSERT_EQ(query->single_query_->clauses_.size(), 1);

    const auto *ret = dynamic_cast<Return *>(query->single_query_->clauses_[0]);

    const auto *lc = dynamic_cast<ListComprehension *>(ret->body_.named_expressions[0]->expression_);
    ASSERT_NE(lc, nullptr);

    ASSERT_NE(lc->identifier_, nullptr);
    ASSERT_NE(lc->list_, nullptr);
    ASSERT_EQ(lc->where_, nullptr);
    ASSERT_EQ(lc->expression_, nullptr);
  }
}

TEST_P(CypherMainVisitorTest, ForceDropDatabase) {
  auto &ast_generator = *GetParam();

  // Test normal DROP DATABASE without FORCE
  {
    auto *query = dynamic_cast<MultiDatabaseQuery *>(ast_generator.ParseQuery("DROP DATABASE testdb"));
    ASSERT_NE(query, nullptr);
    EXPECT_EQ(query->action_, MultiDatabaseQuery::Action::DROP);
    EXPECT_EQ(query->db_name_, "testdb");
    EXPECT_FALSE(query->force_);
  }

  // Test DROP DATABASE with FORCE
  {
    auto *query = dynamic_cast<MultiDatabaseQuery *>(ast_generator.ParseQuery("DROP DATABASE testdb FORCE"));
    ASSERT_NE(query, nullptr);
    EXPECT_EQ(query->action_, MultiDatabaseQuery::Action::DROP);
    EXPECT_EQ(query->db_name_, "testdb");
    EXPECT_TRUE(query->force_);
  }

  // Test DROP DATABASE with FORCE and different database names
  {
    auto *query = dynamic_cast<MultiDatabaseQuery *>(ast_generator.ParseQuery("DROP DATABASE production_db FORCE"));
    ASSERT_NE(query, nullptr);
    EXPECT_EQ(query->action_, MultiDatabaseQuery::Action::DROP);
    EXPECT_EQ(query->db_name_, "production_db");
    EXPECT_TRUE(query->force_);
  }

  // Test DROP DATABASE with FORCE and database name with underscores
  {
    auto *query = dynamic_cast<MultiDatabaseQuery *>(ast_generator.ParseQuery("DROP DATABASE test_database_123 FORCE"));
    ASSERT_NE(query, nullptr);
    EXPECT_EQ(query->action_, MultiDatabaseQuery::Action::DROP);
    EXPECT_EQ(query->db_name_, "test_database_123");
    EXPECT_TRUE(query->force_);
  }
}

TEST_P(CypherMainVisitorTest, ForceDropDatabaseInvalidSyntax) {
  auto &ast_generator = *GetParam();

  // Test invalid syntax - FORCE before database name
  TestInvalidQuery("DROP DATABASE FORCE testdb", ast_generator);

  // Test invalid syntax - extra tokens after FORCE
  TestInvalidQuery("DROP DATABASE testdb FORCE extra", ast_generator);

  // Test invalid syntax - FORCE in wrong position
  TestInvalidQuery("DROP FORCE DATABASE testdb", ast_generator);
}

TEST_P(CypherMainVisitorTest, CreateDatabaseStillWorks) {
  auto &ast_generator = *GetParam();

  // Test that CREATE DATABASE still works correctly
  {
    auto *query = dynamic_cast<MultiDatabaseQuery *>(ast_generator.ParseQuery("CREATE DATABASE testdb"));
    ASSERT_NE(query, nullptr);
    EXPECT_EQ(query->action_, MultiDatabaseQuery::Action::CREATE);
    EXPECT_EQ(query->db_name_, "testdb");
    EXPECT_FALSE(query->force_);  // CREATE should never have force flag set
  }

  // Test CREATE DATABASE with different names
  {
    auto *query = dynamic_cast<MultiDatabaseQuery *>(ast_generator.ParseQuery("CREATE DATABASE production_db"));
    ASSERT_NE(query, nullptr);
    EXPECT_EQ(query->action_, MultiDatabaseQuery::Action::CREATE);
    EXPECT_EQ(query->db_name_, "production_db");
    EXPECT_FALSE(query->force_);
  }
}

TEST_P(CypherMainVisitorTest, SuspendResumeDatabase) {
  auto &ast_generator = *GetParam();

  // SUSPEND DATABASE
  {
    auto *query = dynamic_cast<MultiDatabaseQuery *>(ast_generator.ParseQuery("SUSPEND DATABASE testdb"));
    ASSERT_NE(query, nullptr);
    EXPECT_EQ(query->action_, MultiDatabaseQuery::Action::SUSPEND);
    EXPECT_EQ(query->db_name_, "testdb");
    EXPECT_FALSE(query->force_);
  }

  // RESUME DATABASE
  {
    auto *query = dynamic_cast<MultiDatabaseQuery *>(ast_generator.ParseQuery("RESUME DATABASE testdb"));
    ASSERT_NE(query, nullptr);
    EXPECT_EQ(query->action_, MultiDatabaseQuery::Action::RESUME);
    EXPECT_EQ(query->db_name_, "testdb");
    EXPECT_FALSE(query->force_);
  }
}

TEST_P(CypherMainVisitorTest, SuspendResumeDatabaseInvalidSyntax) {
  auto &ast_generator = *GetParam();

  // SUSPEND does not accept FORCE
  TestInvalidQuery("SUSPEND DATABASE testdb FORCE", ast_generator);

  // RESUME does not accept FORCE
  TestInvalidQuery("RESUME DATABASE testdb FORCE", ast_generator);

  // Missing database name
  TestInvalidQuery("SUSPEND DATABASE", ast_generator);
  TestInvalidQuery("RESUME DATABASE", ast_generator);
}

TEST_P(CypherMainVisitorTest, UseHintWithCompositeIndices) {
  auto &ast_generator = *GetParam();
  auto *query =
      dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("USING INDEX :Person(name, country) MATCH (p:Person) WHERE "
                                                           "p.name = 'Alice Smith' AND p.country = 'UK' RETURN *"));
  ASSERT_THAT(query, NotNull());
  auto const &hints{query->pre_query_directives_.index_hints_};
  ASSERT_EQ(hints.size(), 1);
  EXPECT_EQ(hints[0].index_type_, memgraph::query::IndexHint::IndexType::LABEL_PROPERTIES);
  EXPECT_EQ(hints[0].label_ix_.name, "Person");
  ASSERT_EQ(hints[0].property_ixs_.size(), 2);
  EXPECT_EQ((hints[0].property_ixs_)[0].path[0].name, "name");
  EXPECT_EQ((hints[0].property_ixs_)[1].path[0].name, "country");
}

TEST_P(CypherMainVisitorTest, UseHintWithNestedCompositeIndices) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(
      ast_generator.ParseQuery("USING INDEX :Person(name.first, name.second, country) MATCH (p:Person) WHERE "
                               "p.name.first = 'Alice' AND p.name.second  = 'Smith' AND p.country = 'UK' RETURN *"));
  ASSERT_THAT(query, NotNull());
  auto const &hints{query->pre_query_directives_.index_hints_};
  ASSERT_EQ(hints.size(), 1);
  EXPECT_EQ(hints[0].index_type_, memgraph::query::IndexHint::IndexType::LABEL_PROPERTIES);
  EXPECT_EQ(hints[0].label_ix_.name, "Person");
  ASSERT_EQ(hints[0].property_ixs_.size(), 3);

  ASSERT_EQ(hints[0].property_ixs_[0].path.size(), 2);
  EXPECT_EQ((hints[0].property_ixs_)[0].path[0].name, "name");
  EXPECT_EQ((hints[0].property_ixs_)[0].path[1].name, "first");

  ASSERT_EQ(hints[0].property_ixs_[1].path.size(), 2);
  EXPECT_EQ((hints[0].property_ixs_)[1].path[0].name, "name");
  EXPECT_EQ((hints[0].property_ixs_)[1].path[1].name, "second");

  ASSERT_EQ(hints[0].property_ixs_[2].path.size(), 1);
  EXPECT_EQ((hints[0].property_ixs_)[2].path[0].name, "country");
}

TEST_P(CypherMainVisitorTest, ExistsSubqueries) {
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(
        "MATCH (person:Person) WHERE EXISTS { (person)-[:HAS_DOG]->(:Dog) } RETURN person.name AS name"));
    ASSERT_THAT(query, NotNull());
    ASSERT_EQ(query->single_query_->clauses_.size(), 2);

    const auto *match = dynamic_cast<Match *>(query->single_query_->clauses_[0]);
    const auto *exists = dynamic_cast<SubqueryExpression *>(match->where_->expression_);
    ASSERT_NE(exists, nullptr);

    // The MATCH the body omitted is synthesised, so the brace form carries a query like every other brace form.
    ASSERT_EQ(exists->GetPattern(), nullptr);
    const auto *subquery = exists->GetSubquery();
    ASSERT_NE(subquery, nullptr);

    ASSERT_EQ(subquery->single_query_->clauses_.size(), 1);
    const auto *exists_match = dynamic_cast<Match *>(subquery->single_query_->clauses_[0]);
    ASSERT_NE(exists_match, nullptr);
    ASSERT_EQ(exists_match->where_, nullptr);
    ASSERT_EQ(exists_match->patterns_.size(), 1);

    const auto *exists_pattern = exists_match->patterns_[0];
    ASSERT_TRUE(exists_pattern->atoms_.size() == 3);

    const auto *node1 = dynamic_cast<NodeAtom *>(exists_pattern->atoms_[0]);
    const auto *edge = dynamic_cast<EdgeAtom *>(exists_pattern->atoms_[1]);
    const auto *node2 = dynamic_cast<NodeAtom *>(exists_pattern->atoms_[2]);

    ASSERT_TRUE(node1);
    ASSERT_TRUE(edge);
    ASSERT_TRUE(node2);

    CheckRWType(query, kRead);
  }

  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("MATCH (person:Person) WHERE EXISTS { MATCH (person)-[:HAS_DOG]->(dog:Dog) WHERE "
                                 "person.name = dog.name } RETURN person.name AS name;"));
    ASSERT_THAT(query, NotNull());
    ASSERT_EQ(query->single_query_->clauses_.size(), 2);

    const auto *match = dynamic_cast<Match *>(query->single_query_->clauses_[0]);
    const auto *exists = dynamic_cast<SubqueryExpression *>(match->where_->expression_);
    ASSERT_NE(exists, nullptr);

    const auto *pattern = exists->GetPattern();
    ASSERT_EQ(pattern, nullptr);
    const auto *subquery = exists->GetSubquery();
    ASSERT_NE(subquery, nullptr);

    ASSERT_EQ(subquery->single_query_->clauses_.size(), 1);
    const auto *subquery_match = dynamic_cast<Match *>(subquery->single_query_->clauses_[0]);
    ASSERT_NE(subquery_match, nullptr);
    const auto *subquery_where = dynamic_cast<Where *>(subquery_match->where_);
    ASSERT_NE(subquery_where, nullptr);

    CheckRWType(query, kRead);
  }

  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(
        "WITH 'Peter' as name MATCH (person:Person {name: name}) WHERE EXISTS { WITH 'Ozzy' AS name MATCH "
        "(person)-[:HAS_DOG]->(d:Dog) WHERE d.name = name } RETURN person.name AS name;"));
    ASSERT_THAT(query, NotNull());
    ASSERT_EQ(query->single_query_->clauses_.size(), 3);

    const auto *match = dynamic_cast<Match *>(query->single_query_->clauses_[1]);
    const auto *exists = dynamic_cast<SubqueryExpression *>(match->where_->expression_);
    ASSERT_NE(exists, nullptr);

    const auto *pattern = exists->GetPattern();
    ASSERT_EQ(pattern, nullptr);
    const auto *subquery = exists->GetSubquery();
    ASSERT_NE(subquery, nullptr);

    ASSERT_EQ(subquery->single_query_->clauses_.size(), 2);
    const auto *subquery_match = dynamic_cast<Match *>(subquery->single_query_->clauses_[1]);
    ASSERT_NE(subquery_match, nullptr);
    const auto *subquery_where = dynamic_cast<Where *>(subquery_match->where_);
    ASSERT_NE(subquery_where, nullptr);

    CheckRWType(query, kRead);
  }

  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("MATCH (person:Person) WHERE EXISTS { WITH 'Ozzy' AS dogName MATCH "
                                 "(person)-[:HAS_DOG]->(d:Dog) WHERE d.name = dogName } RETURN person.name AS name;"));
    ASSERT_THAT(query, NotNull());
    ASSERT_EQ(query->single_query_->clauses_.size(), 2);

    const auto *match = dynamic_cast<Match *>(query->single_query_->clauses_[0]);
    const auto *exists = dynamic_cast<SubqueryExpression *>(match->where_->expression_);
    ASSERT_NE(exists, nullptr);

    const auto *pattern = exists->GetPattern();
    ASSERT_EQ(pattern, nullptr);
    const auto *subquery = exists->GetSubquery();
    ASSERT_NE(subquery, nullptr);

    ASSERT_EQ(subquery->single_query_->clauses_.size(), 2);
    const auto *subquery_match = dynamic_cast<Match *>(subquery->single_query_->clauses_[1]);
    ASSERT_NE(subquery_match, nullptr);
    const auto *subquery_where = dynamic_cast<Where *>(subquery_match->where_);
    ASSERT_NE(subquery_where, nullptr);

    CheckRWType(query, kRead);
  }

  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("MATCH (person:Person) WHERE EXISTS { WITH 'Ozzy' AS dogName MATCH "
                                 "(person)-[:HAS_DOG]->(d:Dog) WHERE d.name = dogName } RETURN person.name AS name;"));
    ASSERT_THAT(query, NotNull());
    ASSERT_EQ(query->single_query_->clauses_.size(), 2);

    const auto *match = dynamic_cast<Match *>(query->single_query_->clauses_[0]);
    const auto *exists = dynamic_cast<SubqueryExpression *>(match->where_->expression_);
    ASSERT_NE(exists, nullptr);

    const auto *pattern = exists->GetPattern();
    ASSERT_EQ(pattern, nullptr);
    const auto *subquery = exists->GetSubquery();
    ASSERT_NE(subquery, nullptr);

    ASSERT_EQ(subquery->single_query_->clauses_.size(), 2);
    const auto *subquery_match = dynamic_cast<Match *>(subquery->single_query_->clauses_[1]);
    ASSERT_NE(subquery_match, nullptr);
    const auto *subquery_where = dynamic_cast<Where *>(subquery_match->where_);
    ASSERT_NE(subquery_where, nullptr);

    CheckRWType(query, kRead);
  }

  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("MATCH (person:Person) WHERE EXISTS { MATCH (person)-[:HAS_DOG]->(:Dog) RETURN "
                                 "person.name } RETURN person.name AS name;"));
    ASSERT_THAT(query, NotNull());
    ASSERT_EQ(query->single_query_->clauses_.size(), 2);

    const auto *match = dynamic_cast<Match *>(query->single_query_->clauses_[0]);
    const auto *exists = dynamic_cast<SubqueryExpression *>(match->where_->expression_);
    ASSERT_NE(exists, nullptr);

    const auto *pattern = exists->GetPattern();
    ASSERT_EQ(pattern, nullptr);
    const auto *subquery = exists->GetSubquery();
    ASSERT_NE(subquery, nullptr);

    ASSERT_EQ(subquery->single_query_->clauses_.size(), 2);
    const auto *subquery_match = dynamic_cast<Match *>(subquery->single_query_->clauses_[0]);
    ASSERT_NE(subquery_match, nullptr);
    const auto *subquery_where = dynamic_cast<Where *>(subquery_match->where_);
    ASSERT_EQ(subquery_where, nullptr);

    CheckRWType(query, kRead);
  }

  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(
        "MATCH (person:Person) WHERE EXISTS { MATCH (person)-[:HAS_DOG]->(dog:Dog) WHERE EXISTS { MATCH "
        "(dog)-[:HAS_TOY]->(toy:Toy) WHERE toy.name = 'Banana' } } RETURN person.name AS name;"));
    ASSERT_THAT(query, NotNull());
    ASSERT_EQ(query->single_query_->clauses_.size(), 2);

    const auto *match = dynamic_cast<Match *>(query->single_query_->clauses_[0]);
    const auto *exists = dynamic_cast<SubqueryExpression *>(match->where_->expression_);
    ASSERT_NE(exists, nullptr);

    const auto *pattern = exists->GetPattern();
    ASSERT_EQ(pattern, nullptr);
    const auto *subquery = exists->GetSubquery();
    ASSERT_NE(subquery, nullptr);

    ASSERT_EQ(subquery->single_query_->clauses_.size(), 1);
    const auto *subquery_match = dynamic_cast<Match *>(subquery->single_query_->clauses_[0]);
    ASSERT_NE(subquery_match, nullptr);
    const auto *subquery_where = dynamic_cast<Where *>(subquery_match->where_);
    ASSERT_NE(subquery_where, nullptr);

    const auto *subquery_exists = dynamic_cast<SubqueryExpression *>(subquery_where->expression_);
    ASSERT_NE(subquery_exists, nullptr);

    const auto *nested_pattern = subquery_exists->GetPattern();
    ASSERT_EQ(nested_pattern, nullptr);
    const auto *nested_subquery = subquery_exists->GetSubquery();
    ASSERT_NE(nested_subquery, nullptr);

    ASSERT_EQ(nested_subquery->single_query_->clauses_.size(), 1);
    const auto *nested_subquery_match = dynamic_cast<Match *>(nested_subquery->single_query_->clauses_[0]);
    ASSERT_NE(nested_subquery_match, nullptr);
    const auto *nested_subquery_where = dynamic_cast<Where *>(subquery_match->where_);
    ASSERT_NE(nested_subquery_where, nullptr);

    CheckRWType(query, kRead);
  }

  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<CypherQuery *>(
        ast_generator.ParseQuery("MATCH (person:Person) WHERE EXISTS { MATCH (person)-[:HAS_DOG]->(:Dog) UNION MATCH "
                                 "(person)-[:HAS_CAT]->(:Cat) } RETURN person.name AS name;"));
    ASSERT_THAT(query, NotNull());
    ASSERT_EQ(query->single_query_->clauses_.size(), 2);

    const auto *match = dynamic_cast<Match *>(query->single_query_->clauses_[0]);
    const auto *exists = dynamic_cast<SubqueryExpression *>(match->where_->expression_);
    ASSERT_NE(exists, nullptr);

    const auto *pattern = exists->GetPattern();
    ASSERT_EQ(pattern, nullptr);
    const auto *subquery = exists->GetSubquery();
    ASSERT_NE(subquery, nullptr);

    ASSERT_EQ(subquery->single_query_->clauses_.size(), 1);
    ASSERT_EQ(subquery->cypher_unions_.size(), 1);
    const auto *union_query = dynamic_cast<CypherUnion *>(subquery->cypher_unions_[0]);
    ASSERT_NE(union_query, nullptr);
    const auto *union_single_query = dynamic_cast<SingleQuery *>(union_query->single_query_);
    ASSERT_NE(union_single_query, nullptr);
    ASSERT_EQ(union_single_query->clauses_.size(), 1);
  }
}

TEST_P(CypherMainVisitorTest, TestShowMetricsInfo) {
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<DatabaseInfoQuery *>(ast_generator.ParseQuery("SHOW METRICS INFO"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->info_type_, DatabaseInfoQuery::InfoType::METRICS);
  }

  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<DatabaseInfoQuery *>(ast_generator.ParseQuery("SHOW METRICS"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->info_type_, DatabaseInfoQuery::InfoType::METRICS);
  }
}

TEST_P(CypherMainVisitorTest, TestShowVectorIndexInfo) {
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<DatabaseInfoQuery *>(ast_generator.ParseQuery("SHOW VECTOR INDEX INFO"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->info_type_, DatabaseInfoQuery::InfoType::VECTOR_INDEX);
  }

  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<DatabaseInfoQuery *>(ast_generator.ParseQuery("SHOW VECTOR INDEXES"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->info_type_, DatabaseInfoQuery::InfoType::VECTOR_INDEX);
  }
}

TEST_P(CypherMainVisitorTest, TestShowActiveUsersInfo) {
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<SystemInfoQuery *>(ast_generator.ParseQuery("SHOW ACTIVE USERS INFO"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->info_type_, SystemInfoQuery::InfoType::ACTIVE_USERS);
  }

  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<SystemInfoQuery *>(ast_generator.ParseQuery("SHOW ACTIVE USERS"));
    ASSERT_TRUE(query);
    EXPECT_EQ(query->info_type_, SystemInfoQuery::InfoType::ACTIVE_USERS);
  }
}

TEST_P(CypherMainVisitorTest, TestNestedPropertyUpdate) {
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH (n) SET n.details.age = 21"));
    ASSERT_NE(query, nullptr);

    ASSERT_EQ(query->single_query_->clauses_.size(), 2);
    auto *set_property = dynamic_cast<SetProperty *>(query->single_query_->clauses_[1]);
    ASSERT_NE(set_property, nullptr);

    ASSERT_EQ(std::get<PropertyLookup *>(set_property->target_)->property_path_.size(), 2);
    ASSERT_EQ(std::get<PropertyLookup *>(set_property->target_)->lookup_mode_, PropertyLookup::LookupMode::REPLACE);
  }
  {
    auto &ast_generator = *GetParam();
    auto *query =
        dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH (n) SET n.details.details2 += {age: 21}"));
    ASSERT_NE(query, nullptr);

    ASSERT_EQ(query->single_query_->clauses_.size(), 2);
    auto *set_property = dynamic_cast<SetProperty *>(query->single_query_->clauses_[1]);
    ASSERT_NE(set_property, nullptr);

    ASSERT_EQ(std::get<PropertyLookup *>(set_property->target_)->property_path_.size(), 2);
    ASSERT_EQ(std::get<PropertyLookup *>(set_property->target_)->lookup_mode_, PropertyLookup::LookupMode::APPEND);
  }
  {
    auto &ast_generator = *GetParam();
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH (n) REMOVE n.details.age"));
    ASSERT_NE(query, nullptr);

    ASSERT_EQ(query->single_query_->clauses_.size(), 2);
    auto *remove_property = dynamic_cast<RemoveProperty *>(query->single_query_->clauses_[1]);
    ASSERT_NE(remove_property, nullptr);

    ASSERT_EQ(std::get<PropertyLookup *>(remove_property->target_)->property_path_.size(), 2);
  }
}

TEST_P(CypherMainVisitorTest, UserProfiles) {
  auto &ast_generator = *GetParam();
  {
    auto *query = dynamic_cast<UserProfileQuery *>(ast_generator.ParseQuery("CREATE PROFILE profile"));
    ASSERT_TRUE(query);
    ASSERT_EQ(query->profile_name_, "profile");
    ASSERT_EQ(query->limits_.size(), 0);
    ASSERT_FALSE(query->user_or_role_);
    ASSERT_EQ(query->action_, UserProfileQuery::Action::CREATE);
  }
  {
    auto *query =
        dynamic_cast<UserProfileQuery *>(ast_generator.ParseQuery("CREATE PROFILE profile LIMIT sessions 10"));
    ASSERT_TRUE(query);
    ASSERT_EQ(query->profile_name_, "profile");
    ASSERT_EQ(query->limits_.size(), 1);
    ASSERT_FALSE(query->user_or_role_);
    ASSERT_EQ(query->action_, UserProfileQuery::Action::CREATE);
  }
  {
    bool failed = false;
    try {
      (void)dynamic_cast<UserProfileQuery *>(ast_generator.ParseQuery("CREATE PROFILE profile1 profile2"));
    } catch (...) {
      failed = true;
    }
    ASSERT_TRUE(failed);
  }
  {
    auto *query = dynamic_cast<UserProfileQuery *>(
        ast_generator.ParseQuery("UPDATE PROFILE profile"));  // TODO Should we support this?
    ASSERT_TRUE(query);
    ASSERT_EQ(query->profile_name_, "profile");
    ASSERT_EQ(query->action_, UserProfileQuery::Action::UPDATE);
  }
  {
    auto *query = dynamic_cast<UserProfileQuery *>(
        ast_generator.ParseQuery("UPDATE PROFILE profile LIMIT session 1, transactions_memory 1MB"));
    ASSERT_TRUE(query);
    ASSERT_EQ(query->profile_name_, "profile");
    ASSERT_EQ(query->limits_.size(), 2);
    ASSERT_FALSE(query->user_or_role_);
    ASSERT_EQ(query->action_, UserProfileQuery::Action::UPDATE);
  }
  {
    bool failed = false;
    try {
      (void)ast_generator.ParseQuery("UPDATE PROFILE profile LIMIT session 1 transactions_memory 1MB");
    } catch (...) {
      failed = true;
    }
    ASSERT_TRUE(failed);
  }
  {
    bool failed = false;
    try {
      (void)ast_generator.ParseQuery("UPDATE PROFILE profile LIMIT session 1 1MB");
    } catch (...) {
      failed = true;
    }
    ASSERT_TRUE(failed);
  }
  {
    auto *query = dynamic_cast<UserProfileQuery *>(ast_generator.ParseQuery("DROP PROFILE profile"));
    ASSERT_TRUE(query);
    ASSERT_EQ(query->profile_name_, "profile");
    ASSERT_EQ(query->limits_.size(), 0);
    ASSERT_FALSE(query->user_or_role_);
    ASSERT_EQ(query->action_, UserProfileQuery::Action::DROP);
  }
  {
    auto *query = dynamic_cast<UserProfileQuery *>(ast_generator.ParseQuery("SHOW PROFILE profile"));
    ASSERT_TRUE(query);
    ASSERT_EQ(query->profile_name_, "profile");
    ASSERT_EQ(query->limits_.size(), 0);
    ASSERT_FALSE(query->user_or_role_);
    ASSERT_EQ(query->action_, UserProfileQuery::Action::SHOW_ONE);
  }
  {
    bool failed = false;
    try {
      (void)ast_generator.ParseQuery("SHOW PROFILE profile profile2");
    } catch (...) {
      failed = true;
    }
    ASSERT_TRUE(failed);
  }
  {
    auto *query = dynamic_cast<UserProfileQuery *>(ast_generator.ParseQuery("SHOW PROFILES"));
    ASSERT_TRUE(query);
    ASSERT_EQ(query->profile_name_, "");
    ASSERT_EQ(query->limits_.size(), 0);
    ASSERT_FALSE(query->user_or_role_);
    ASSERT_EQ(query->action_, UserProfileQuery::Action::SHOW_ALL);
  }
  {
    auto *query = dynamic_cast<UserProfileQuery *>(ast_generator.ParseQuery("SHOW USERS FOR PROFILE profile"));
    ASSERT_TRUE(query);
    ASSERT_EQ(query->profile_name_, "profile");
    ASSERT_EQ(query->limits_.size(), 0);
    ASSERT_FALSE(query->user_or_role_);
    ASSERT_TRUE(query->show_user_);
    ASSERT_TRUE(query->show_user_.value());
    ASSERT_EQ(query->action_, UserProfileQuery::Action::SHOW_USERS);
  }
  {
    auto *query = dynamic_cast<UserProfileQuery *>(ast_generator.ParseQuery("SHOW ROLES FOR PROFILE profile"));
    ASSERT_TRUE(query);
    ASSERT_EQ(query->profile_name_, "profile");
    ASSERT_EQ(query->limits_.size(), 0);
    ASSERT_FALSE(query->user_or_role_);
    ASSERT_TRUE(query->show_user_);
    ASSERT_FALSE(query->show_user_.value());
    ASSERT_EQ(query->action_, UserProfileQuery::Action::SHOW_USERS);
  }
  {
    auto *query = dynamic_cast<UserProfileQuery *>(ast_generator.ParseQuery("SHOW PROFILE FOR user"));
    ASSERT_TRUE(query);
    ASSERT_EQ(query->profile_name_, "");
    ASSERT_EQ(query->limits_.size(), 0);
    ASSERT_EQ(query->user_or_role_, "user");
    ASSERT_EQ(query->action_, UserProfileQuery::Action::SHOW_FOR);
  }
  {
    auto *query = dynamic_cast<UserProfileQuery *>(ast_generator.ParseQuery("SET PROFILE FOR user TO profile"));
    ASSERT_TRUE(query);
    ASSERT_EQ(query->profile_name_, "profile");
    ASSERT_EQ(query->limits_.size(), 0);
    ASSERT_EQ(query->user_or_role_, "user");
    ASSERT_EQ(query->action_, UserProfileQuery::Action::SET);
  }
  {
    auto *query = dynamic_cast<UserProfileQuery *>(ast_generator.ParseQuery("CLEAR PROFILE FOR user"));
    ASSERT_TRUE(query);
    ASSERT_EQ(query->profile_name_, "");
    ASSERT_EQ(query->limits_.size(), 0);
    ASSERT_EQ(query->user_or_role_, "user");
    ASSERT_EQ(query->action_, UserProfileQuery::Action::CLEAR);
  }
  {
    auto *query = dynamic_cast<UserProfileQuery *>(ast_generator.ParseQuery("SHOW RESOURCE USAGE FOR user"));
    ASSERT_TRUE(query);
    ASSERT_EQ(query->profile_name_, "");
    ASSERT_EQ(query->limits_.size(), 0);
    ASSERT_EQ(query->user_or_role_, "user");
    ASSERT_EQ(query->action_, UserProfileQuery::Action::SHOW_RESOURCE_USAGE);
  }
  {
    try {
      (void)ast_generator.ParseQuery("SHOW RESOURCE USAGE FOR user user2");
      FAIL();
    } catch (...) {
    }
  }
}

TEST_P(CypherMainVisitorTest, KeywordsCanBeUsedAsLabels) {
  auto &ast_generator = *GetParam();
  {
    auto *query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH ()-[r:Resource]->() RETURN r"));
    ASSERT_TRUE(query);
  }

  {
    auto *query =
        dynamic_cast<CypherQuery *>(ast_generator.ParseQuery("MATCH (a:Resource)-[]->(b:Resource) RETURN a, b"));
    ASSERT_TRUE(query);
  }
}

// ---------------------------------------------------------------------------
// Label expressions: `&`, `|`, `!`, `%` and parentheses.
// ---------------------------------------------------------------------------

namespace {

/// A parsed label term as text, so a test states the whole shape in one string: `A`, `%`, `!A`,
/// `&(A,B)`, `|(A,&(B,C))`.
std::string TermToString(const LabelTerm &term) {
  auto join = [](std::string out, const std::vector<LabelTerm> &operands) {
    for (size_t i = 0; i < operands.size(); ++i) {
      if (i != 0U) out += ",";
      out += TermToString(operands[i]);
    }
    return out + ")";
  };
  return std::visit(memgraph::utils::Overloaded{
                        [](const LabelTerm::Label &leaf) { return leaf.label.name; },
                        [](const LabelTerm::Dynamic &leaf) {
                          if (leaf.IsPropertyLookup()) return std::string{"<dynamic>"};
                          return std::string{leaf.RequiresEveryLabel() ? "$" : "$any"};
                        },
                        [](const LabelTerm::Wildcard &) { return std::string{"%"}; },
                        [](const LabelTerm::Not &negation) { return "!" + TermToString(*negation.operand); },
                        [&](const LabelTerm::And &conjunction) { return join("&(", conjunction.operands); },
                        [&](const LabelTerm::Or &disjunction) { return join("|(", disjunction.operands); },
                    },
                    term.node);
}

/// A label expression as text, in the same notation, with one labels test reading as `A`, `A:B`
/// (conjunction), `(A|B)` (one OR group) and `{...}` for a term kept whole.
std::string LabelsToString(Expression *expression) {
  if (auto *test = dynamic_cast<LabelsTest *>(expression)) {
    std::vector<std::string> parts;
    if (const auto *term = test->Term()) return "{" + TermToString(*term) + "}";
    for (const auto &label : test->Cnf()->labels) parts.push_back(label.name);
    for (const auto &group : test->Cnf()->or_labels) {
      std::string names;
      for (const auto &label : group) {
        if (!names.empty()) names += "|";
        names += label.name;
      }
      parts.push_back("(" + names + ")");
    }
    std::string out;
    for (const auto &part : parts) {
      if (!out.empty()) out += ":";
      out += part;
    }
    return out.empty() ? "<node>" : out;
  }
  if (auto *negation = dynamic_cast<NotOperator *>(expression)) {
    return "!" + LabelsToString(negation->expression_);
  }
  if (auto *conjunction = dynamic_cast<AndOperator *>(expression)) {
    return "&(" + LabelsToString(conjunction->expression1_) + "," + LabelsToString(conjunction->expression2_) + ")";
  }
  if (auto *disjunction = dynamic_cast<OrOperator *>(expression)) {
    return "|(" + LabelsToString(disjunction->expression1_) + "," + LabelsToString(disjunction->expression2_) + ")";
  }
  return "<other>";
}

NodeAtom *FirstMatchedNode(Query *query) {
  auto *single_query = dynamic_cast<CypherQuery *>(query)->single_query_;
  auto *match = dynamic_cast<Match *>(single_query->clauses_[0]);
  return dynamic_cast<NodeAtom *>(match->patterns_[0]->atoms_[0]);
}

NodeAtom *FirstCreatedNode(Query *query) {
  auto *single_query = dynamic_cast<CypherQuery *>(query)->single_query_;
  auto *create = dynamic_cast<Create *>(single_query->clauses_[0]);
  return dynamic_cast<NodeAtom *>(create->patterns_[0]->atoms_[0]);
}

Expression *FirstReturnedExpression(Query *query) {
  auto *single_query = dynamic_cast<CypherQuery *>(query)->single_query_;
  auto *ret = dynamic_cast<Return *>(single_query->clauses_.back());
  return ret->body_.named_expressions[0]->expression_;
}

}  // namespace

// A label named by an expression is a conjunct like any other, so ':' and '&' spell one conjunction
// between the same operands.
TEST_P(CypherMainVisitorTest, DynamicLabelIsAConjunct) {
  auto &ast_generator = *GetParam();
  const std::vector<std::pair<std::string, std::string>> cases{
      {"(n:s.lbl:Extra)", "&(<dynamic>,Extra)"},
      {"(n:s.lbl&Extra)", "&(<dynamic>,Extra)"},
      {"(n:Extra&s.lbl)", "&(Extra,<dynamic>)"},
      {"(n:Extra:s.lbl)", "&(Extra,<dynamic>)"},
      {"(n:s.lbl&Extra&More)", "&(<dynamic>,Extra,More)"},
      {"(n:(s.lbl)&Extra)", "&(<dynamic>,Extra)"},
  };
  for (const auto &[pattern, expected] : cases) {
    auto *node = FirstCreatedNode(ast_generator.ParseQuery(fmt::format("CREATE {}", pattern)));
    ASSERT_TRUE(node->label_term_) << pattern;
    EXPECT_EQ(TermToString(*node->label_term_), expected) << pattern;
  }
}

// A plain conjunction, however it is spelled, reads as the same conjunction, so the planner keeps seeing
// what ':A:B' has always produced.
TEST_P(CypherMainVisitorTest, LabelExpressionNormalisesConjunctions) {
  auto &ast_generator = *GetParam();
  for (const auto *pattern :
       {"(n:A:B)", "(n:A&B)", "(n :A & B)", "(n:(A&B))", "(n:A&(B))", "(n:`A`&`B`)", "(n:(A):(B))", "(n:((A)):B)"}) {
    auto *node = FirstMatchedNode(ast_generator.ParseQuery(fmt::format("MATCH {} RETURN 1", pattern)));
    ASSERT_TRUE(node->LabelConjunction()) << pattern;
    EXPECT_THAT(*node->LabelConjunction(), UnorderedElementsAre(ast_generator.Label("A"), ast_generator.Label("B")))
        << pattern;
  }
  for (const auto *pattern : {"(n:A)", "(n:(A))", "(n:((A)))"}) {
    auto *node = FirstMatchedNode(ast_generator.ParseQuery(fmt::format("MATCH {} RETURN 1", pattern)));
    ASSERT_TRUE(node->LabelConjunction()) << pattern;
    EXPECT_THAT(*node->LabelConjunction(), UnorderedElementsAre(ast_generator.Label("A"))) << pattern;
  }
  // A repeated label is kept once, whichever way the conjunction is spelled.
  for (const auto *pattern : {"(n:A:A)", "(n:A&A)", "(n:A&(A))", "(n:(A):A)"}) {
    auto *node = FirstMatchedNode(ast_generator.ParseQuery(fmt::format("MATCH {} RETURN 1", pattern)));
    ASSERT_TRUE(node->LabelConjunction()) << pattern;
    EXPECT_THAT(*node->LabelConjunction(), ElementsAre(ast_generator.Label("A"))) << pattern;
  }
  for (const auto *pattern : {"(n:A:B:A)", "(n:A&B&A)"}) {
    auto *node = FirstMatchedNode(ast_generator.ParseQuery(fmt::format("MATCH {} RETURN 1", pattern)));
    ASSERT_TRUE(node->LabelConjunction()) << pattern;
    EXPECT_THAT(*node->LabelConjunction(), ElementsAre(ast_generator.Label("A"), ast_generator.Label("B"))) << pattern;
  }
}

// Precedence, loosest first: '|' < '&' < '!' < atom. Nothing is simplified beyond flattening, so
// '!!A' and 'A&!A' survive as written.
TEST_P(CypherMainVisitorTest, LabelExpressionPrecedence) {
  auto &ast_generator = *GetParam();
  const std::vector<std::pair<std::string, std::string>> cases{
      {"(n:A|B)", "|(A,B)"},
      {"(n:!A)", "!A"},
      {"(n:%)", "%"},
      {"(n:!%)", "!%"},
      {"(n:A|B&C)", "|(A,&(B,C))"},
      {"(n:A&B|C)", "|(&(A,B),C)"},
      {"(n:!A&B)", "&(!A,B)"},
      {"(n:!A|B)", "|(!A,B)"},
      {"(n:!!A)", "!!A"},
      {"(n:! !A)", "!!A"},
      {"(n:!(A&B))", "!&(A,B)"},
      {"(n:(A|B)&!C)", "&(|(A,B),!C)"},
      {"(n:A|B|C)", "|(A,B,C)"},
      {"(n:A|(B|C))", "|(A,B,C)"},
      {"(n:A&%)", "&(A,%)"},
      {"(n:%&!%)", "&(%,!%)"},
      {"(n:A&!A)", "&(A,!A)"},
  };
  for (const auto &[pattern, expected] : cases) {
    auto *node = FirstMatchedNode(ast_generator.ParseQuery(fmt::format("MATCH {} RETURN 1", pattern)));
    ASSERT_TRUE(node->label_term_) << pattern;
    EXPECT_EQ(TermToString(*node->label_term_), expected) << pattern;
    EXPECT_FALSE(node->LabelConjunction()) << pattern;
  }
}

TEST_P(CypherMainVisitorTest, LabelExpressionKeepsProperties) {
  auto &ast_generator = *GetParam();
  auto *node = FirstMatchedNode(ast_generator.ParseQuery("MATCH (n:A&B {n:'ab'}) RETURN 1"));
  ASSERT_TRUE(node->LabelConjunction());
  EXPECT_THAT(*node->LabelConjunction(), UnorderedElementsAre(ast_generator.Label("A"), ast_generator.Label("B")));
  EXPECT_EQ(std::get<0>(node->properties_).size(), 1U);

  auto *with_term = FirstMatchedNode(ast_generator.ParseQuery("MATCH (n:A|B {n:'ab'}) RETURN 1"));
  EXPECT_FALSE(with_term->LabelConjunction());
  EXPECT_EQ(std::get<0>(with_term->properties_).size(), 1U);
}

// A `$param` resolves at parse time as it always has: a string names one label, a list names a
// conjunction of them, and either way the query stops being cacheable. Not a TEST_P: the generators
// above carry no parameters.
TEST(CypherMainVisitorParameterTest, LabelExpressionParameterLeaf) {
  auto parse = [](const std::string &query,
                  const memgraph::storage::ExternalPropertyValue &value,
                  AstStorage &storage,
                  bool *is_cacheable) {
    ::frontend::opencypher::Parser parser(query);
    Parameters parameters;
    // Which token index the parser hands `$p` is the lexer's business, so every position carries the
    // same value.
    for (int position = 0; position < 64; ++position) parameters.Add(position, value);
    ParsingContext context;
    CypherMainVisitor visitor(context, &storage, &parameters);
    visitor.visit(parser.tree());
    *is_cacheable = visitor.GetQueryInfo().is_cacheable;
    return visitor.query();
  };

  {
    AstStorage storage;
    bool is_cacheable = true;
    auto *node = FirstMatchedNode(
        parse("MATCH (n:A&$p) RETURN 1", memgraph::storage::ExternalPropertyValue("B"), storage, &is_cacheable));
    ASSERT_TRUE(node->LabelConjunction());
    EXPECT_THAT(*node->LabelConjunction(), UnorderedElementsAre(storage.GetLabelIx("A"), storage.GetLabelIx("B")));
    EXPECT_FALSE(is_cacheable);
  }
  {
    AstStorage storage;
    bool is_cacheable = true;
    auto list = memgraph::storage::ExternalPropertyValue(std::vector<memgraph::storage::ExternalPropertyValue>{
        memgraph::storage::ExternalPropertyValue("B"), memgraph::storage::ExternalPropertyValue("C")});
    auto *node = FirstMatchedNode(parse("MATCH (n:A&$p) RETURN 1", list, storage, &is_cacheable));
    ASSERT_TRUE(node->LabelConjunction());
    EXPECT_THAT(*node->LabelConjunction(),
                UnorderedElementsAre(storage.GetLabelIx("A"), storage.GetLabelIx("B"), storage.GetLabelIx("C")));
    EXPECT_FALSE(is_cacheable);
  }
  {
    // A parameter naming a label the conjunction already has adds no second copy.
    AstStorage storage;
    bool is_cacheable = true;
    auto *node = FirstMatchedNode(
        parse("MATCH (n:A&$p) RETURN 1", memgraph::storage::ExternalPropertyValue("A"), storage, &is_cacheable));
    ASSERT_TRUE(node->LabelConjunction());
    EXPECT_THAT(*node->LabelConjunction(), ElementsAre(storage.GetLabelIx("A")));
  }
  {
    AstStorage storage;
    bool is_cacheable = true;
    auto *node = FirstMatchedNode(
        parse("MATCH (n:$p|C) RETURN 1", memgraph::storage::ExternalPropertyValue("A"), storage, &is_cacheable));
    EXPECT_FALSE(node->LabelConjunction());
    EXPECT_EQ(TermToString(*node->label_term_), "|(A,C)");
    EXPECT_FALSE(is_cacheable);
  }
  {
    // A parameter that names no label is an error under an operator too, not an empty conjunction.
    auto list_of_int = memgraph::storage::ExternalPropertyValue(
        std::vector<memgraph::storage::ExternalPropertyValue>{memgraph::storage::ExternalPropertyValue(1)});
    for (const auto &value : {memgraph::storage::ExternalPropertyValue(1), list_of_int}) {
      AstStorage storage;
      bool is_cacheable = true;
      EXPECT_THROW(parse("MATCH (n:!$p) RETURN 1", value, storage, &is_cacheable), SyntaxException);
    }
  }
}

// Where a label expression ends is decided by what may follow it. In a node pattern nothing that can follow
// one begins with '|', so a disjunction runs to the end of the expression whatever comes next.
TEST_P(CypherMainVisitorTest, LabelExpressionRunsToTheEndOfAPattern) {
  auto &ast_generator = *GetParam();
  const std::vector<std::pair<std::string, std::string>> cases{
      {"(n:A|B)", "|(A,B)"},
      {"(n:A|B {p: 1})", "|(A,B)"},
      {"(n:A|B)-[r]->(m)", "|(A,B)"},
      {"(n:A|B)-[r]->(m:C|D)", "|(A,B)"},
      {"(n:A&!B|C {p: 1})", "|(&(A,!B),C)"},
      {"(n:(A|B) {p: 1})", "|(A,B)"},
  };
  for (const auto &[pattern, expected] : cases) {
    auto *node = FirstMatchedNode(ast_generator.ParseQuery(fmt::format("MATCH {} RETURN 1", pattern)));
    ASSERT_TRUE(node->label_term_) << pattern;
    EXPECT_EQ(TermToString(*node->label_term_), expected) << pattern;
  }
}

// In expression position a label expression is one labels test, whatever its shape: the planner splits it,
// not the parser, and drops `!!` there.
TEST_P(CypherMainVisitorTest, LabelExpressionInExpressionPosition) {
  auto &ast_generator = *GetParam();
  const std::vector<std::pair<std::string, std::string>> cases{
      {"n:A", "A"},
      {"n:A:B", "A:B"},
      {"n:A&B", "A:B"},
      {"n:A|B", "(A|B)"},
      {"n:A|A", "A"},
      {"n:!A", "{!A}"},
      {"n:%", "{%}"},
      {"n:!%", "{!%}"},
      {"n:(A|B)&!C", "{&(|(A,B),!C)}"},
      {"n:A|B&C", "{|(A,&(B,C))}"},
      {"n:A&%", "{&(A,%)}"},
      {"n:!!A", "{!!A}"},
  };
  for (const auto &[expression, expected] : cases) {
    auto *query = ast_generator.ParseQuery(fmt::format("MATCH (n) RETURN {} AS v", expression));
    EXPECT_EQ(LabelsToString(FirstReturnedExpression(query)), expected) << expression;
    CheckRWType(query, kRead);
  }
}

// A label expression binds tighter than every Cypher operator around it.
TEST_P(CypherMainVisitorTest, LabelExpressionBindsTighterThanOperators) {
  auto &ast_generator = *GetParam();
  {
    auto *equality = dynamic_cast<EqualOperator *>(
        FirstReturnedExpression(ast_generator.ParseQuery("MATCH (n) RETURN n:A&B = true AS v")));
    ASSERT_TRUE(equality);
    EXPECT_EQ(LabelsToString(equality->expression1_), "A:B");
  }
  {
    auto *disjunction = dynamic_cast<OrOperator *>(
        FirstReturnedExpression(ast_generator.ParseQuery("MATCH (n) RETURN n:A|B OR n.n = 'c' AS v")));
    ASSERT_TRUE(disjunction);
    EXPECT_EQ(LabelsToString(disjunction->expression1_), "(A|B)");
  }
  {
    auto *negation = dynamic_cast<NotOperator *>(
        FirstReturnedExpression(ast_generator.ParseQuery("MATCH (n) RETURN NOT n:A&!B AS v")));
    ASSERT_TRUE(negation);
    EXPECT_EQ(LabelsToString(negation->expression_), "{&(A,!B)}");
  }
  {
    // '%' after a complete term cannot continue it, so it stays modulo.
    auto *modulo =
        dynamic_cast<ModOperator *>(FirstReturnedExpression(ast_generator.ParseQuery("MATCH (n) RETURN n:A % 2 AS v")));
    ASSERT_TRUE(modulo);
    EXPECT_EQ(LabelsToString(modulo->expression1_), "A");
  }
  {
    // '!=' still wins by maximal munch.
    auto *inequality = dynamic_cast<NotEqualOperator *>(
        FirstReturnedExpression(ast_generator.ParseQuery("MATCH (n) RETURN n:A != true AS v")));
    ASSERT_TRUE(inequality);
    EXPECT_EQ(LabelsToString(inequality->expression1_), "A");
  }
}

// `NOT s:!x` parses as `s:x`, whatever the subject: the two agree on nodes, null and non-nodes alike.
TEST_P(CypherMainVisitorTest, LabelExpressionNegatedUnderNotIsItsOperand) {
  auto &ast_generator = *GetParam();
  const std::vector<std::pair<std::string, std::string>> cases{
      {"NOT n:!A", "A"},
      {"NOT n:!(A|B)", "(A|B)"},
      {"NOT n:!(A&!B)", "{&(A,!B)}"},
      {"NOT n:!!A", "{!A}"},
      {"NOT (n:!A)", "A"},
      {"NOT head([n]):!A", "A"},
  };
  for (const auto &[expression, expected] : cases) {
    auto *query = ast_generator.ParseQuery(fmt::format("MATCH (n) RETURN {} AS v", expression));
    EXPECT_EQ(LabelsToString(FirstReturnedExpression(query)), expected) << expression;
  }
  // Only the negation right above the test goes: `NOT NOT n:!A` keeps the outer one.
  auto *negation = dynamic_cast<NotOperator *>(
      FirstReturnedExpression(ast_generator.ParseQuery("MATCH (n) RETURN NOT NOT n:!A AS v")));
  ASSERT_TRUE(negation);
  EXPECT_EQ(LabelsToString(negation->expression_), "A");
}

// The last top-level '|' before ']' belongs to the comprehension, whatever the whitespace. Everywhere
// else a '|' after a label is a disjunction.
TEST_P(CypherMainVisitorTest, LabelExpressionComprehensionPipe) {
  auto &ast_generator = *GetParam();
  // Filter `x:A`, projection `x.n`: one pipe, and the comprehension claims it.
  {
    auto *comprehension = dynamic_cast<ListComprehension *>(
        FirstReturnedExpression(ast_generator.ParseQuery("MATCH (n) RETURN [x IN [n] WHERE x:A|x.n] AS v")));
    ASSERT_TRUE(comprehension);
    ASSERT_TRUE(comprehension->expression_);
    EXPECT_EQ(LabelsToString(comprehension->where_->expression_), "A");
  }
  // Filter `x:A|B`, projection `y`: the last pipe is the projection, the one before it a disjunction.
  {
    auto *comprehension = dynamic_cast<ListComprehension *>(FirstReturnedExpression(
        ast_generator.ParseQuery("MATCH (n) WITH n, 7 AS y RETURN [x IN [n] WHERE x:A|B|y] AS v")));
    ASSERT_TRUE(comprehension);
    ASSERT_TRUE(comprehension->expression_);
    EXPECT_EQ(LabelsToString(comprehension->where_->expression_), "(A|B)");
  }
  // Parentheses force a disjunction and leave the comprehension without a projection.
  {
    auto *comprehension = dynamic_cast<ListComprehension *>(
        FirstReturnedExpression(ast_generator.ParseQuery("MATCH (n) RETURN [x IN [n] WHERE x:(A|B)] AS v")));
    ASSERT_TRUE(comprehension);
    EXPECT_FALSE(comprehension->expression_);
    EXPECT_EQ(LabelsToString(comprehension->where_->expression_), "(A|B)");
  }
  // A pattern comprehension always projects, so its last pipe is the projection.
  {
    auto *comprehension = dynamic_cast<PatternComprehension *>(
        FirstReturnedExpression(ast_generator.ParseQuery("MATCH (n) RETURN [(n)-->(m) WHERE m:A|B | m.v] AS v")));
    ASSERT_TRUE(comprehension);
    ASSERT_TRUE(comprehension->resultExpr_);
    ASSERT_TRUE(comprehension->filter_);
    EXPECT_EQ(LabelsToString(comprehension->filter_->expression_), "(A|B)");
  }
  // Outside a comprehension nothing can claim the pipe, so it is always a disjunction.
  for (const auto *expression : {"[n:A|B]", "[n:A|B, 1]"}) {
    auto *list = dynamic_cast<ListLiteral *>(
        FirstReturnedExpression(ast_generator.ParseQuery(fmt::format("MATCH (n) RETURN {} AS v", expression))));
    ASSERT_TRUE(list) << expression;
    EXPECT_EQ(LabelsToString(list->elements_.front()), "(A|B)") << expression;
  }
  {
    auto *map = dynamic_cast<MapLiteral *>(
        FirstReturnedExpression(ast_generator.ParseQuery("MATCH (n) RETURN {k: n:A|B} AS v")));
    ASSERT_TRUE(map);
    ASSERT_EQ(map->elements_.size(), 1U);
    EXPECT_EQ(LabelsToString(map->elements_.begin()->second), "(A|B)");
  }
  {
    auto *query = ast_generator.ParseQuery("MATCH (n) RETURN CASE WHEN n:A|B THEN 1 ELSE 0 END AS v");
    auto *case_expression = dynamic_cast<IfOperator *>(FirstReturnedExpression(query));
    ASSERT_TRUE(case_expression);
    EXPECT_EQ(LabelsToString(case_expression->condition_), "(A|B)");
  }
}

TEST_P(CypherMainVisitorTest, LabelExpressionRejectsMixingWithColon) {
  auto &ast_generator = *GetParam();
  for (const auto *query : {"MATCH (n:A:B&C) RETURN 1",
                            "MATCH (n:A&B:C) RETURN 1",
                            "MATCH (n:A|B:C) RETURN 1",
                            "MATCH (n:A:!B) RETURN 1",
                            "MATCH (n:A:%) RETURN 1",
                            "MATCH (n:(A&B):C) RETURN 1",
                            "MATCH (n:(A|B):C) RETURN 1",
                            "MATCH (n:(!A):B) RETURN 1",
                            "CREATE (n:X:Y&Z)",
                            "MATCH (n) RETURN n:A:B|C AS v"}) {
    EXPECT_THROW(ast_generator.ParseQuery(query), SyntaxException) << query;
  }
}

// Parentheses around a single `variable.prop` leaf are no operator, so CREATE still reads the label from it.
TEST_P(CypherMainVisitorTest, LabelExpressionParenthesisedPropertyLookupLeaf) {
  auto &ast_generator = *GetParam();
  for (const auto *query : {"WITH {y: 'L'} AS x CREATE (n:x.y)",
                            "WITH {y: 'L'} AS x CREATE (n:(x.y))",
                            "WITH {y: 'L'} AS x CREATE (n:((x.y)))"}) {
    auto *single_query = dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(query))->single_query_;
    auto *create = dynamic_cast<Create *>(single_query->clauses_[1]);
    ASSERT_TRUE(create) << query;
    auto *node = dynamic_cast<NodeAtom *>(create->patterns_[0]->atoms_[0]);
    const auto labels = node->LabelConjunction();
    ASSERT_TRUE(labels) << query;
    ASSERT_EQ(labels->size(), 1U) << query;
    const auto *label = std::get_if<Expression *>(&labels->front());
    ASSERT_TRUE(label) << query;
    EXPECT_TRUE(dynamic_cast<PropertyLookup *>(*label)) << query;
  }
}

// A `variable.prop` leaf is a conjunct of a node pattern's labels and nothing else. An expression tests
// labels it already names, so it has no use for one, and an operator that cannot take one is refused.
TEST_P(CypherMainVisitorTest, LabelExpressionRejectsPropertyLookupLeaf) {
  auto &ast_generator = *GetParam();
  for (const auto *query : {"CREATE (n:!x.y)",
                            "CREATE (n:(A&x.y))",
                            "MATCH (n) RETURN n:A&x.y AS v",
                            "MATCH (n) RETURN n:A|x.y AS v",
                            "MATCH (n) WHERE n:A&x.y RETURN n"}) {
    EXPECT_THROW(ast_generator.ParseQuery(query), SyntaxException) << query;
  }
}

// A backticked name is one label however many dots it holds, which is the way out the refusals above
// offer a reader who meant a dotted name rather than a property lookup.
TEST_P(CypherMainVisitorTest, BackticksNameALabelContainingADot) {
  auto &ast_generator = *GetParam();
  auto *node = FirstCreatedNode(ast_generator.ParseQuery("CREATE (n:`com.example.Thing`)"));
  ASSERT_TRUE(node->label_term_);
  EXPECT_EQ(TermToString(*node->label_term_), "com.example.Thing");
  EXPECT_EQ(
      LabelsToString(FirstReturnedExpression(ast_generator.ParseQuery("MATCH (n) RETURN n:`com.example.Thing` AS v"))),
      "com.example.Thing");
}

// A label named by an expression is written, never tested, so the refusal names that rule. Labels
// themselves are testable, and an error saying otherwise would send the reader after the wrong thing.
// One alternative of a disjunction names no one set of labels, so it cannot hold a label named by an
// expression. The refusal is the parser's own, because the grammar lets the two meet.
TEST_P(CypherMainVisitorTest, LabelNamedByExpressionIsRefusedInADisjunction) {
  auto &ast_generator = *GetParam();
  for (const auto *query : {"CREATE (n:A|x.y)",
                            "MATCH (n:A|x.y) RETURN n",
                            "MERGE (n:x.y|A)",
                            "MATCH (n:x.y&!A) RETURN n",
                            "CREATE (n:x.y&(A|B))"}) {
    try {
      ast_generator.ParseQuery(query);
      ADD_FAILURE() << "expected a syntax error for " << query;
    } catch (const SyntaxException &e) {
      EXPECT_THAT(std::string{e.what()}, ::testing::HasSubstr("can only be joined by ':' or '&'")) << query;
      EXPECT_THAT(std::string{e.what()}, ::testing::HasSubstr("backticks")) << query;
      // The lookup the query wrote, so the reader can see which label is meant rather than a stand-in.
      EXPECT_THAT(std::string{e.what()}, ::testing::HasSubstr("'x.y'")) << query;
    }
  }
  // A chain of lookups is named in full, in the order written.
  for (const auto &[query, written] : std::vector<std::pair<const char *, const char *>>{
           {"MATCH (n:a.b.c|A) RETURN n", "'a.b.c'"}, {"MATCH (n:zz.yy|A) RETURN n", "'zz.yy'"}}) {
    try {
      ast_generator.ParseQuery(query);
      ADD_FAILURE() << "expected a syntax error for " << query;
    } catch (const SyntaxException &e) {
      EXPECT_THAT(std::string{e.what()}, ::testing::HasSubstr(written)) << query;
    }
  }
}

// SET and REMOVE take the colon form only, so an operator there is a syntax error.
TEST_P(CypherMainVisitorTest, LabelExpressionNotAcceptedBySetOrRemove) {
  auto &ast_generator = *GetParam();
  for (const auto *query : {"MATCH (n) SET n:X&Y",
                            "MATCH (n) SET n:X|Y",
                            "MATCH (n) SET n:!X",
                            "MATCH (n) SET n:(X)",
                            "MATCH (n) REMOVE n:A&B",
                            "MATCH (n) REMOVE n:A|B",
                            "MATCH (n) REMOVE n:!A"}) {
    EXPECT_THROW(ast_generator.ParseQuery(query), SyntaxException) << query;
  }
  EXPECT_TRUE(ast_generator.ParseQuery("MATCH (n) SET n:X:Y"));
  EXPECT_TRUE(ast_generator.ParseQuery("MATCH (n) REMOVE n:X:Y"));
}

TEST_P(CypherMainVisitorTest, LabelExpressionSyntaxErrors) {
  auto &ast_generator = *GetParam();
  for (const auto *query : {"MATCH (n:()) RETURN 1",
                            "MATCH (n:A&) RETURN 1",
                            "MATCH (n:|A) RETURN 1",
                            "MATCH (n A&B) RETURN 1",
                            "MATCH (n) WHERE (n:A)&B RETURN 1"}) {
    EXPECT_THROW(ast_generator.ParseQuery(query), SyntaxException) << query;
  }
}

// `$(x)` requires every label it names, `$any(x)` one of them; the property-lookup `m.k` stays apart.
TEST_P(CypherMainVisitorTest, DynamicLabelLeafShapes) {
  auto &ast_generator = *GetParam();
  const std::vector<std::pair<std::string, std::string>> created{
      {"(n:$(x))", "$"},
      {"(n:A:$(x))", "&(A,$)"},
      {"(n:$(x)&A)", "&($,A)"},
      {"(n:$any(x))", "$any"},
      {"(n:s.lbl:$(x))", "&(<dynamic>,$)"},
  };
  for (const auto &[pattern, expected] : created) {
    auto *query =
        dynamic_cast<CypherQuery *>(ast_generator.ParseQuery(fmt::format("WITH 'A' AS x CREATE {}", pattern)));
    ASSERT_TRUE(query) << pattern;
    auto *create = dynamic_cast<Create *>(query->single_query_->clauses_.back());
    ASSERT_TRUE(create) << pattern;
    auto *node = dynamic_cast<NodeAtom *>(create->patterns_[0]->atoms_[0]);
    ASSERT_TRUE(node->label_term_) << pattern;
    EXPECT_EQ(TermToString(*node->label_term_), expected) << pattern;
  }
  // In an expression a dynamic leaf keeps the whole term, which the clone keeps too.
  const std::vector<std::pair<std::string, std::string>> tested{
      {"n:$any(x)", "{$any}"},
      {"n:$(x)", "{$}"},
      {"n:A&$any(x)", "{&(A,$any)}"},
      {"n:$(x)|B", "{|($,B)}"},
      {"n:!$(x)", "{!$}"},
  };
  for (const auto &[test, expected] : tested) {
    auto *query = ast_generator.ParseQuery(fmt::format("MATCH (n) WITH n, 'A' AS x RETURN {} AS t", test));
    EXPECT_EQ(LabelsToString(FirstReturnedExpression(query)), expected) << test;
  }
  // `$all(x)` would only repeat `$(x)` until labels can be matched by expression; it is a syntax error for now.
  for (const auto *refused : {"WITH 'A' AS x CREATE (n:$all(x))",
                              "WITH 'A' AS x CREATE (n:A:$ALL (x))",
                              "MATCH (n) WITH n, 'A' AS x RETURN n:$all(x) AS t"}) {
    EXPECT_THROW(ast_generator.ParseQuery(refused), SyntaxException) << refused;
  }
}

TEST_P(CypherMainVisitorTest, DynamicLabelsInSetAndRemove) {
  auto &ast_generator = *GetParam();
  auto *query = dynamic_cast<CypherQuery *>(
      ast_generator.ParseQuery("MATCH (n) WITH n, 'A' AS x SET n:$(x):B:$(['C']) REMOVE n:$(x)"));
  ASSERT_TRUE(query);
  const auto &clauses = query->single_query_->clauses_;
  auto *set = dynamic_cast<SetLabels *>(clauses[clauses.size() - 2]);
  ASSERT_TRUE(set);
  ASSERT_EQ(set->labels_.size(), 3U);
  EXPECT_TRUE(std::holds_alternative<Expression *>(set->labels_[0]));
  EXPECT_TRUE(std::holds_alternative<LabelIx>(set->labels_[1]));
  EXPECT_TRUE(std::holds_alternative<Expression *>(set->labels_[2]));
  auto *remove = dynamic_cast<RemoveLabels *>(clauses.back());
  ASSERT_TRUE(remove);
  ASSERT_EQ(remove->labels_.size(), 1U);
  EXPECT_TRUE(std::holds_alternative<Expression *>(remove->labels_[0]));
  // SET and REMOVE take a colon chain of labels, `$(...)` among them; `$any`, `$all` and the operators are refused.
  for (const auto *refused : {"MATCH (n) SET n:$any(['X'])",
                              "MATCH (n) REMOVE n:$any(['X'])",
                              "MATCH (n) SET n:$(['X'])&A",
                              "MATCH (n) SET n:$(['X'])|A",
                              "MATCH (n) SET n:$all(['X'])",
                              "MATCH (n) REMOVE n:$all(['X'])"}) {
    EXPECT_THROW(ast_generator.ParseQuery(refused), SyntaxException) << refused;
  }
}

// Dynamic relationship types are not part of this change: the syntax stays an error.
TEST_P(CypherMainVisitorTest, DynamicRelationshipTypeIsASyntaxError) {
  auto &ast_generator = *GetParam();
  EXPECT_THROW(ast_generator.ParseQuery("WITH 'R' AS x MATCH ()-[r:$(x)]->() RETURN r"), SyntaxException);
}

TEST(CypherParserTest, DynamicLabelLeafNeedsNoFullContextPrediction) {
  for (const auto *query : {"WITH 'A' AS x CREATE (n:$(x))",
                            "WITH 'A' AS x CREATE (n:A:$(x) {p: 1})",
                            "WITH 'A' AS x MATCH (n) RETURN n:$any(x) AS t",
                            "WITH 'A' AS x MATCH (n) RETURN [m IN [n] WHERE m:$(x) | m] AS t",
                            "MATCH (n) SET n:$('A'):B",
                            "MATCH (n) REMOVE n:$('A')",
                            "RETURN $any AS a, $all AS b"}) {
    ::frontend::opencypher::Parser parser(query);
    ASSERT_TRUE(parser.tree()) << query;
    EXPECT_EQ(parser.FullContextPredictions(), 0U) << query;
  }
}

// Two-stage parsing: SLL prediction parses a valid query alone, so a decision SLL finds ambiguous costs no
// full-context prediction. Each query here has such a decision, and under LL prediction each pays for one.
TEST(CypherParserTest, ValidQueryNeedsNoFullContextPrediction) {
  for (const auto *query : {"WITH [1] AS xs RETURN [x IN xs WHERE x:A AND true | x] AS v",
                            "WITH [1] AS xs RETURN reduce(s = 0, x IN xs | s + CASE WHEN x:A THEN 1 ELSE 0 END) AS v",
                            "WITH [1] AS xs RETURN [x IN xs WHERE x:A | x AND true] AS v",
                            "UNWIND [1] AS i CALL (i) { WHEN i = 1 THEN RETURN 1 AS x WHEN i = 2 THEN { RETURN 2 AS x "
                            "UNION RETURN 3 AS x } ELSE { WHEN true THEN RETURN 4 AS x } } RETURN x",
                            "UNWIND [1] AS i CALL (i) { WHEN CASE WHEN i = 1 THEN true ELSE false END THEN RETURN CASE "
                            "WHEN i = 1 THEN 1 ELSE 2 END AS x ELSE RETURN 3 AS x } RETURN x",
                            "MATCH (n) RETURN n ORDER BY n.a, toLower(n.b) DESC, n.c SKIP $s LIMIT $l",
                            "MATCH (n) WITH n WHERE n.a > 1 ORDER BY n.a DESC SKIP 1 LIMIT 2 RETURN n",
                            "UNWIND [1] AS a LIMIT 2 ORDER BY a SKIP 1 ORDER BY a RETURN a",
                            "UNWIND [1] AS a WITH a ORDER BY a SKIP 1 LIMIT 1 RETURN a ORDER BY a LIMIT 1",
                            "ORDER BY $x SKIP $s LIMIT $l RETURN 1",
                            "UNWIND [1] AS x CALL (x) { WHEN x > 1 THEN UNWIND [3] AS a ORDER BY a LIMIT 1 RETURN a "
                            "ELSE RETURN 0 AS a } RETURN x, a"}) {
    ::frontend::opencypher::Parser parser(query);
    ASSERT_TRUE(parser.tree()) << query;
    EXPECT_EQ(parser.FullContextPredictions(), 0U) << query;
  }
}

// Telling a `variable.prop` conjunct from a plain label needs the token after the name, which SLL reads
// without the invoking context.
TEST(CypherParserTest, DynamicLabelConjunctNeedsNoFullContextPrediction) {
  for (const auto *query : {"CREATE (n:s.lbl&Extra)",
                            "CREATE (n:Extra&s.lbl)",
                            "CREATE (n:s.lbl:Extra)",
                            "CREATE (n:(s.lbl)&Extra)",
                            "MATCH (n:A&B) RETURN n",
                            "MATCH (n:A|B|C) RETURN n",
                            "MATCH (n:(A|B)&!C) RETURN n"}) {
    ::frontend::opencypher::Parser parser(query);
    ASSERT_TRUE(parser.tree()) << query;
    EXPECT_EQ(parser.FullContextPredictions(), 0U) << query;
  }
}

TEST(CypherParserTest, DynamicPropertyKeyNeedsNoFullContextPrediction) {
  for (const auto *query : {"MATCH (n) SET n[k] = 1",
                            "MATCH (n) SET n['a'] = 1, n.b = n['a']",
                            "MATCH (n) SET ns[0]['q'] = 1",
                            "MATCH (n) SET mp.m['q'] = 1",
                            "MATCH (n) SET (n)['a'] = 1",
                            "MATCH (n) SET head([n])['a'] = 1",
                            "MATCH (n) REMOVE n[k]",
                            "MATCH (n) REMOVE n[k], n.a",
                            "MATCH (n) REMOVE mp.m['q']",
                            "MATCH (n) SET n.a = 1",
                            "MATCH (n) SET n.a.b = 1",
                            "MATCH (n) SET n = {}",
                            "MATCH (n) SET n += {}",
                            "MATCH (n) SET n.a += {}",
                            "MATCH (n) REMOVE n.a",
                            "MATCH (n) REMOVE n.a.b",
                            "MATCH (n) SET n:A",
                            "MATCH (n) REMOVE n:A:B"}) {
    ::frontend::opencypher::Parser parser(query);
    ASSERT_TRUE(parser.tree()) << query;
    EXPECT_EQ(parser.FullContextPredictions(), 0U) << query;
  }
}

// A valid query SLL rejects is parsed again with LL, which pays for full-context prediction.
TEST(CypherParserTest, ValidQuerySLLRejectsIsParsedByTheLLPass) {
  for (const auto *query : {"MATCH (n)-[*{p: 1}]->(m) RETURN n", "MATCH ()-[r*..$x]->() RETURN r"}) {
    ::frontend::opencypher::Parser parser(query);
    ASSERT_TRUE(parser.tree()) << query;
    EXPECT_GT(parser.FullContextPredictions(), 0U) << query;
  }
}

// A query SLL rejects is parsed again with LL, which words the error.
TEST(CypherParserTest, SyntaxErrorIsReportedByTheLLPass) {
  try {
    ::frontend::opencypher::Parser parser("MATCH (n RETURN n");
    FAIL() << "expected a syntax error";
  } catch (const SyntaxException &e) {
    EXPECT_EQ(std::string{e.what()},
              "Error on line 1 position 10. The underlying parsing error is mismatched input 'RETURN' expecting {')', "
              "'{', ':', '$'}");
  }
}
