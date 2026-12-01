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

// VM bytecode compilation tests: verifies correct instruction generation.

#include <gtest/gtest.h>
#include <algorithm>
#include <numeric>
#include <span>
#include <string_view>
#include <vector>

#include "planner/pattern/vm/compiler.hpp"
#include "test_egraph_fixture.hpp"
#include "test_support/patterns.hpp"
#include "test_vm_bytecode.hpp"

namespace memgraph::planner::core {

using namespace test;
using namespace pattern;
using namespace pattern::vm;

// ============================================================================
// Data-driven compiler tests
// ============================================================================
//
// Each case builds patterns, compiles them, and verifies:
//   1. Structural invariants (ExpectValidBytecode)
//   2. Approved bytecode snapshot (VerifyBytecode)

struct CompilerTestCase {
  std::string name;
  std::function<std::vector<TestPattern>()> make_patterns;
};

// clang-format off
static auto const kCompilerCases = std::vector<CompilerTestCase>{
    // --- Single patterns ---
    {"Single_Var",                                                               // ?x
     [] { return std::vector{make_var_pattern(kVarX)}; }},
    {"Single_Neg_x",                                                             // ?r=Neg(?x)
     [] { return std::vector{TestPattern::build(kTestRoot, Op::Neg, {Var{kVarX}})}; }},
    {"Single_Neg_Neg_x",                                                         // ?r=Neg(Neg(?x))
     [] { return std::vector{TestPattern::build(kTestRoot, Op::Neg, {Sym(Op::Neg, Var{kVarX})})}; }},
    {"Single_Add_x_y",                                                           // ?r=Add(?x,?y)
     [] { return std::vector{TestPattern::build(kTestRoot, Op::Add, {Var{kVarX}, Var{kVarY}})}; }},
    {"Single_Mul_Neg_x_y",                                                       // Mul(Neg(?x),?y)
     [] { return std::vector{TestPattern::build(Op::Mul, {Sym(Op::Neg, Var{kVarX}), Var{kVarY}})}; }},
    {"Single_Leaf",                                                               // ?r=A()
     [] { return std::vector{TestPattern::build(kTestRoot, Op::A)}; }},
    {"Single_SelfRef",                                                            // ?x=Neg(?x)
     [] { return std::vector{TestPattern::build(kVarX, Op::Neg, {Var{kVarX}})}; }},
    {"Single_TwoSymbolChildren",                                                  // F(G(?x),H(?y),?z)
     [] { return std::vector{TestPattern::build(Op::F, {Sym(Op::G, Var{kVarX}), Sym(Op::H, Var{kVarY}), Var{kVarZ}})}; }},

    // --- Deep entry: no root binding forces entry from deepest symbol ---
    {"DeepEntry_Neg_Neg_x",                                                      // Neg(Neg(?x))
     [] { return std::vector{TestPattern::build(Op::Neg, {Sym(Op::Neg, Var{kVarX})})}; }},
    {"DeepEntry_Neg_Neg_Neg_x",                                                  // Neg(Neg(Neg(?x)))
     [] { return std::vector{TestPattern::build(Op::Neg, {Sym(Op::Neg, Sym(Op::Neg, Var{kVarX}))})}; }},
    {"DeepEntry_Add_y_Neg_x",                                                    // Add(?y,Neg(?x))
     [] { return std::vector{TestPattern::build(Op::Add, {Var{kVarY}, Sym(Op::Neg, Var{kVarX})})}; }},
    {"DeepEntry_MultiStepBinding",                                                // Neg(?x=Neg(Neg(?y)))
     [] { return std::vector{TestPattern::build(Op::Neg, {BoundSym(kVarX, Op::Neg, Sym(Op::Neg, Var{kVarY}))})}; }},
    {"DeepEntry_WildcardSiblings",                                                // F(_,?x,_)
     [] { return std::vector{TestPattern::build(Op::F, {Wildcard{}, Var{kVarX}, Wildcard{}})}; }},

    // --- Join: shared variable ---
    {"Join_SharedVar_Bind_Ident",                                                // Bind(_,?x,?y), ?z=Ident(?x)
     [] {
       return std::vector{
           TestPattern::build(Op::Bind, {Wildcard{}, Var{kVarX}, Var{kVarY}}),
           TestPattern::build(kVarZ, Op::Ident, {Var{kVarX}})};
     }},
    {"Join_DeepChain_Neg4_x",                                                    // A(?x), Neg(Neg(Neg(Neg(?x))))
     [] {
       return std::vector{
           TestPattern::build(Op::A, {Var{kVarX}}),
           TestPattern::build(Op::Neg, {Sym(Op::Neg, Sym(Op::Neg, Sym(Op::Neg, Var{kVarX})))})};
     }},
    {"Join_NestedSharedVar",                                                     // F(G(?x)), H(?x)
     [] {
       return std::vector{
           TestPattern::build(Op::F, {Sym(Op::G, Var{kVarX})}),
           TestPattern::build(Op::H, {Var{kVarX}})};
     }},
    {"Join_DeepestSharedVar",                                                    // F(?x,?y), G(?x,H(?y))
     [] {
       return std::vector{
           TestPattern::build(Op::F, {Var{kVarX}, Var{kVarY}}),
           TestPattern::build(Op::G, {Var{kVarX}, Sym(Op::H, Var{kVarY})})};
     }},
    {"Join_ThreeWayShared",                                                      // F(?x,?y), G(?x,_), H(?y,_)
     [] {
       return std::vector{
           TestPattern::build(Op::F, {Var{kVarX}, Var{kVarY}}),
           TestPattern::build(Op::G, {Var{kVarX}, Wildcard{}}),
           TestPattern::build(Op::H, {Var{kVarY}, Wildcard{}})};
     }},

    // --- Join: disjoint (no shared variables) ---
    {"Join_Disjoint_Add_Neg",                                                    // Add(?x,?y), Neg(?z)
     [] {
       return std::vector{
           TestPattern::build(Op::Add, {Var{kVarX}, Var{kVarY}}),
           TestPattern::build(Op::Neg, {Var{kVarZ}})};
     }},
    {"Join_Disjoint_Add_VarOnly",                                                // Add(?x,?y), ?z
     [] {
       return std::vector{
           TestPattern::build(Op::Add, {Var{kVarX}, Var{kVarY}}),
           make_var_pattern(kVarZ)};
     }},

    // --- Join: root and intermediate bindings ---
    {"Join_RootBinding_G_x",                                                     // F(?x,?y), ?z=G(?x)
     [] {
       return std::vector{
           TestPattern::build(Op::F, {Var{kVarX}, Var{kVarY}}),
           TestPattern::build(kVarZ, Op::G, {Var{kVarX}})};
     }},
    {"Join_IntermediateBinding_A_B_x",                                           // F(?x,?y), A(?z=B(?x))
     [] {
       return std::vector{
           TestPattern::build(Op::F, {Var{kVarX}, Var{kVarY}}),
           TestPattern::build(Op::A, {BoundSym(kVarZ, Op::B, Var{kVarX})})};
     }},

    // --- Join: symbol binding as shared variable ---
    {"Join_SharedBindingAtRoot",                                                 // Add(?x,?y), ?x=Neg(?z)
     [] {
       return std::vector{
           TestPattern::build(Op::Add, {Var{kVarX}, Var{kVarY}}),
           TestPattern::build(kVarX, Op::Neg, {Var{kVarZ}})};
     }},
    {"Join_SharedBindingNested",                                                 // Add(?x,?y), Mul(?x=Neg(?z),?w)
     [] {
       return std::vector{
           TestPattern::build(Op::Add, {Var{kVarX}, Var{kVarY}}),
           TestPattern::build(Op::Mul, {BoundSym(kVarX, Op::Neg, Var{kVarZ}), Var{kVarW}})};
     }},
    {"Join_SharedBindingMiddle",                                                 // Add(?x,?y), Mul(?x=Neg(_,?y),?z)
     [] {
       return std::vector{
           TestPattern::build(Op::Add, {Var{kVarX}, Var{kVarY}}),
           TestPattern::build(Op::Mul, {BoundSym(kVarX, Op::Neg, Wildcard{}, Var{kVarY}), Var{kVarZ}})};
     }},
    {"Join_NestedBoundSymbol",                                                   // F(?x,?y), G(?x=Neg(?z))
     [] {
       return std::vector{
           TestPattern::build(Op::F, {Var{kVarX}, Var{kVarY}}),
           TestPattern::build(Op::G, {BoundSym(kVarX, Op::Neg, Var{kVarZ})})};
     }},
    {"Join_Mul_Neg_z_Add_z",                                                     // Mul(?z=Neg(?x),?w), Add(?z,?y)
     [] {
       return std::vector{
           TestPattern::build(Op::Mul, {BoundSym(kVarZ, Op::Neg, Var{kVarX}), Var{kVarW}}),
           TestPattern::build(Op::Add, {Var{kVarZ}, Var{kVarY}})};
     }},

    // --- InlineRule variants: compare Symbol() constraint placement ---
    {"Inline_SeparateSymbol",                                                    // Bind(_,?x,?y), ?z=Ident(?x), ?x=A()
     [] {
       return std::vector{
           TestPattern::build(Op::Bind, {Wildcard{}, Var{kVarX}, Var{kVarY}}),
           TestPattern::build(kVarZ, Op::Ident, {Var{kVarX}}),
           TestPattern::build(kVarX, Op::A)};
     }},
    {"Inline_InBind",                                                            // Bind(_,?x=A(),?y), ?z=Ident(?x)
     [] {
       return std::vector{
           TestPattern::build(Op::Bind, {Wildcard{}, BoundSym(kVarX, Op::A), Var{kVarY}}),
           TestPattern::build(kVarZ, Op::Ident, {Var{kVarX}})};
     }},
    {"Inline_InIdent",                                                           // Bind(_,?x,?y), ?z=Ident(?x=A())
     [] {
       return std::vector{
           TestPattern::build(Op::Bind, {Wildcard{}, Var{kVarX}, Var{kVarY}}),
           TestPattern::build(kVarZ, Op::Ident, {BoundSym(kVarX, Op::A)})};
     }},

    // --- Join: edge cases (degenerate patterns) ---
    {"Join_TwoVarOnly",                                                          // ?x, ?y
     [] { return std::vector{make_var_pattern(kVarX), make_var_pattern(kVarY)}; }},
    {"Join_AlreadyBoundVar",                                                     // F(?x,?y), ?x
     [] {
       return std::vector{
           TestPattern::build(Op::F, {Var{kVarX}, Var{kVarY}}),
           make_var_pattern(kVarX)};
     }},

    // --- Join: chains (linear propagation through shared vars) ---
    {"Join_LinearChain_3",                                                        // F(?x,?y), G(?y,?z), H(?z,?w)
     [] {
       return std::vector{
           TestPattern::build(Op::F, {Var{kVarX}, Var{kVarY}}),
           TestPattern::build(Op::G, {Var{kVarY}, Var{kVarZ}}),
           TestPattern::build(Op::H, {Var{kVarZ}, Var{kVarW}})};
     }},
    {"Join_LinearChain_4",                                                        // F(?x,?y), G(?y,?z), H(?z,?w), K(?w,?a)
     [] {
       return std::vector{
           TestPattern::build(Op::F, {Var{kVarX}, Var{kVarY}}),
           TestPattern::build(Op::G, {Var{kVarY}, Var{kVarZ}}),
           TestPattern::build(Op::H, {Var{kVarZ}, Var{kVarW}}),
           TestPattern::build(Op::F2, {Var{kVarW}, Var{kVarA}})};
     }},

    // --- Join: triangles (three patterns sharing vars pairwise) ---
    {"Join_Triangle",                                                             // F(?x,?y), G(?x,?z), H(?y,?z)
     [] {
       return std::vector{
           TestPattern::build(Op::F, {Var{kVarX}, Var{kVarY}}),
           TestPattern::build(Op::G, {Var{kVarX}, Var{kVarZ}}),
           TestPattern::build(Op::H, {Var{kVarY}, Var{kVarZ}})};
     }},
    {"Join_Triangle_Swapped",                                                     // F(?x,?y), G(?y,?z), H(?x,?z)
     [] {
       return std::vector{
           TestPattern::build(Op::F, {Var{kVarX}, Var{kVarY}}),
           TestPattern::build(Op::G, {Var{kVarY}, Var{kVarZ}}),
           TestPattern::build(Op::H, {Var{kVarX}, Var{kVarZ}})};
     }},

    // --- Hoist: eclass-level join hoisting ---
    {"Hoist_RootBinding_F_G_H",                                                  // F(?x), ?y=G(?x), H(?y)
     [] {
       return std::vector{
           TestPattern::build(Op::F, {Var{kVarX}}),
           TestPattern::build(kVarY, Op::G, {Var{kVarX}}),
           TestPattern::build(Op::H, {Var{kVarY}})};
     }},
    {"Hoist_Cartesian_H_z",                                                      // F(?x,?y), G(?x), H(?z)
     [] {
       return std::vector{
           TestPattern::build(Op::F, {Var{kVarX}, Var{kVarY}}),
           TestPattern::build(Op::G, {Var{kVarX}}),
           TestPattern::build(Op::H, {Var{kVarZ}})};
     }},
    {"Hoist_Transitive_F_G_H",                                                   // ?a=F(?x), ?b=G(?a), H(?b)
     [] {
       return std::vector{
           TestPattern::build(kVarA, Op::F, {Var{kVarX}}),
           TestPattern::build(kVarB, Op::G, {Var{kVarA}}),
           TestPattern::build(Op::H, {Var{kVarB}})};
     }},
    {"Hoist_TwoIndependent_G_H",                                                 // ?a=F(?x,?y), G(?a), H(?a)
     [] {
       return std::vector{
           TestPattern::build(kVarA, Op::F, {Var{kVarX}, Var{kVarY}}),
           TestPattern::build(kVarB, Op::G, {Var{kVarA}}),
           TestPattern::build(kVarC, Op::H, {Var{kVarA}})};
     }},
    {"Hoist_Blocked_EnodeVar",                                                   // F(?x,?y), G(?x,?z), H(?z)
     [] {
       return std::vector{
           TestPattern::build(Op::F, {Var{kVarX}, Var{kVarY}}),
           TestPattern::build(Op::G, {Var{kVarX}, Var{kVarZ}}),
           TestPattern::build(Op::H, {Var{kVarZ}})};
     }},
    {"Hoist_DeepEntry_Mul_Neg",                                                  // Mul(?a=Neg(?z),?w), G(?a)
     [] {
       return std::vector{
           TestPattern::build(Op::Mul, {BoundSym(kVarA, Op::Neg, Var{kVarZ}), Var{kVarW}}),
           TestPattern::build(Op::G, {Var{kVarA}})};
     }},
    {"Hoist_DeepEntryInHoisted",                                                 // ?a=F(?x), Neg(Neg(?a))
     [] {
       return std::vector{
           TestPattern::build(kVarA, Op::F, {Var{kVarX}}),
           TestPattern::build(Op::Neg, {Sym(Op::Neg, Var{kVarA})})};
     }},
    {"Hoist_MixedCartesianAndShared",                                            // ?a=F(?x,?y), G(?a), H(?z)
     [] {
       return std::vector{
           TestPattern::build(kVarA, Op::F, {Var{kVarX}, Var{kVarY}}),
           TestPattern::build(kVarB, Op::G, {Var{kVarA}}),
           TestPattern::build(Op::H, {Var{kVarZ}})};
     }},
    {"Hoist_AllIndependent",                                                      // F(?x), G(?y), H(?z)
     [] {
       return std::vector{
           TestPattern::build(Op::F, {Var{kVarX}}),
           TestPattern::build(Op::G, {Var{kVarY}}),
           TestPattern::build(Op::H, {Var{kVarZ}})};
     }},
    {"Hoist_IndependentAmongConnected",                                           // ?a=F(?x), G(?y), ?b=H(?a), K(?y,?b)
     [] {
       return std::vector{
           TestPattern::build(kVarA, Op::F, {Var{kVarX}}),
           TestPattern::build(Op::G, {Var{kVarY}}),
           TestPattern::build(kVarB, Op::H, {Var{kVarA}}),
           TestPattern::build(Op::F2, {Var{kVarY}, Var{kVarB}})};
     }},

    // --- Join: deep entry with subtree bindings ---
    {"Join_DeepEntrySubtreeBinding",                                              // Bind(?w,?x,?y), F(?x=G(H(?z)))
     [] {
       return std::vector{
           TestPattern::build(Op::Bind, {Var{kVarW}, Var{kVarX}, Var{kVarY}}),
           TestPattern::build(Op::F, {BoundSym(kVarX, Op::G, Sym(Op::H, Var{kVarZ}))})};
     }},

    // Deep
    {"Deep_NestedNeg35",                                                           // Neg(Neg(...Neg(?x)...)) depth 35
     [] {
       auto b = TestPattern::Builder{};
       auto cur = b.var(kVarX);
       for (int i = 0; i < 35; ++i) cur = b.sym(Op::Neg, {cur});
       return std::vector{std::move(b).build()};
     }},
};
// clang-format on

class PatternVM_Compiler : public EGraphTestBase {
 protected:
  TestPatternsCompiler compiler;
};

class Compile : public EGraphTestBase, public testing::WithParamInterface<CompilerTestCase> {
 protected:
  TestPatternsCompiler compiler;
};

TEST_P(Compile, Verify) {
  auto patterns = GetParam().make_patterns();
  auto compiled = compiler.compile(patterns);
  ExpectValidBytecode(compiled);
  VerifyBytecode(compiled.code(), compiled.symbols());
}

INSTANTIATE_TEST_SUITE_P(PatternVM, Compile, testing::ValuesIn(kCompilerCases),
                         [](auto const &info) { return info.param.name; });

// ============================================================================
// Permutation tests (not data-driven - test stability across input orderings)
// ============================================================================
//
// Verifies that all permutations of a pattern set produce valid bytecode with
// the same structure: same instruction count, no IterAllEClasses, IterParents.

template <std::size_t N>
void ExpectStableAcrossPermutations(std::array<TestPattern, N> const &patterns) {
  TestPatternsCompiler canonical_compiler;
  auto canonical_compiled = canonical_compiler.compile(patterns);
  auto canonical_size = canonical_compiled.code().size();
  ExpectValidBytecode(canonical_compiled);

  auto perm = [] {
    std::array<int, N> a;
    std::iota(a.begin(), a.end(), 0);
    return a;
  }();

  std::size_t count = 0;
  do {
    auto permuted = [&]<std::size_t... I>(std::index_sequence<I...>) {
      return std::array<TestPattern, N>{patterns[perm[I]]...};
    }(std::make_index_sequence<N>{});

    TestPatternsCompiler perm_compiler;
    auto compiled = perm_compiler.compile(permuted);
    auto code = compiled.code();
    auto bytecode = LazyDisassembly{code, compiled.symbols()};

    ExpectValidBytecode(compiled);
    EXPECT_EQ(code.size(), canonical_size) << "Permutation " << count << "\n" << bytecode;

    bool has_iter_all = std::ranges::any_of(code, [](auto const &i) { return i.op == VMOp::IterAllEClasses; });
    EXPECT_FALSE(has_iter_all) << "Permutation " << count << " should not use IterAllEClasses\n" << bytecode;

    bool has_iter_parents = std::ranges::any_of(code, [](auto const &i) { return i.op == VMOp::IterParents; });
    EXPECT_TRUE(has_iter_parents) << "Permutation " << count << " should use IterParents\n" << bytecode;

    ++count;
  } while (std::ranges::next_permutation(perm).found);
}

TEST_F(PatternVM_Compiler, JoinOrder_HubsAndLeaves_AllPermutations) {
  // Hub-and-leaf topology: A(?a,?b), B(?b,?c), C(?c,?a), X(?a), Y(?b), Z(?c)
  ExpectStableAcrossPermutations(std::array{
      TestPattern::build(Op::A, {Var{kVarA}, Var{kVarB}}),
      TestPattern::build(Op::B, {Var{kVarB}, Var{kVarC}}),
      TestPattern::build(Op::C, {Var{kVarC}, Var{kVarA}}),
      TestPattern::build(Op::X, {Var{kVarA}}),
      TestPattern::build(Op::Y, {Var{kVarB}}),
      TestPattern::build(Op::F3, {Var{kVarC}}),
  });
}

TEST_F(PatternVM_Compiler, JoinOrder_LinearChain_AllPermutations) {
  // Linear chain: F(?x) - G(?x,?y) - H(?y)
  ExpectStableAcrossPermutations(std::array{
      TestPattern::build(Op::F, {Var{kVarX}}),
      TestPattern::build(Op::G, {Var{kVarX}, Var{kVarY}}),
      TestPattern::build(Op::H, {Var{kVarY}}),
  });
}

// ============================================================================
// Validation: Error handling and constraint enforcement
// ============================================================================

TEST_F(PatternVM_Compiler, Validation_DuplicateSymbolBindingInSinglePattern) {
  EXPECT_THROW(TestPattern::build(kVarX, Op::Add, {BoundSym(kVarX, Op::Neg)}), std::invalid_argument);
}

TEST_F(PatternVM_Compiler, Validation_DuplicateSymbolBindingAcrossPatterns) {
  auto pattern1 = TestPattern::build(kVarX, Op::Add, {Var{kVarY}});
  auto pattern2 = TestPattern::build(kVarX, Op::Neg, {Var{kVarZ}});

  EXPECT_THROW(compiler.compile(pattern1, pattern2), std::invalid_argument);
}

TEST_F(PatternVM_Compiler, Validation_ParentWalkBindsSiblingsBeforeClimbing) {
  // Neg(Add(?x, A)) enters at the leaf A and climbs. At Add it takes the
  // parent's e-class, binds the sibling ?x, and only then climbs to Neg from
  // that e-class: the class is used, just not by the next instruction.
  auto compiled = compiler.compile(TestPattern::build(Op::Neg, {Sym(Op::Add, Var{kVarX}, Sym(Op::A))}));
  auto const code = compiled.code();
  auto const get_class = std::ranges::find(code, VMOp::GetENodeEClass, &Instruction::op);
  ASSERT_NE(get_class, code.end());
  ASSERT_NE(std::next(get_class), code.end());
  EXPECT_EQ(std::next(get_class)->op, VMOp::LoadChildBind);
  ExpectValidBytecode(compiled);
}

TEST(PatternVM_Compiler_Validation, PatternBeyondTheRegisterLimitThrows) {
  // Registers are 8-bit, so a pattern needing more than 255 e-node registers
  // must throw rather than wrap an index. 256 nested unary symbols need one
  // e-node register each. They are distinct symbols too, but the symbol table
  // cannot overflow first: every symbol node takes a register.
  using OverflowCompiler = pattern::vm::PatternsCompiler<uint16_t>;
  using OverflowPattern = pattern::Pattern<uint16_t>;

  auto builder = OverflowPattern::Builder{};
  constexpr auto kVar = pattern::PatternVar{0};
  auto cur = builder.var(kVar);
  for (uint16_t i = 0; i < 256; ++i) {
    cur = builder.sym(i, {cur});
  }
  auto pattern = std::move(builder).build();

  OverflowCompiler overflow_compiler;
  try {
    overflow_compiler.compile(pattern);
    ADD_FAILURE() << "a pattern needing 256 e-node registers compiled";
  } catch (std::overflow_error const &e) {
    EXPECT_NE(std::string_view{e.what()}.find("register"), std::string_view::npos) << e.what();
  }
}

TEST(PatternVM_Compiler_Validation, PatternJustInsideTheRegisterLimitCompiles) {
  // 200 nested symbols need about 200 e-node and 200 e-class registers, all
  // within the 8-bit limit.
  auto builder = TestPattern::Builder{};
  auto cur = builder.var(kVarX);
  for (int i = 0; i < 200; ++i) {
    cur = builder.sym(Op::Neg, {cur});
  }
  auto const pattern = std::move(builder).build();
  TestPatternsCompiler compiler;
  auto const compiled = compiler.compile(pattern);
  EXPECT_GT(compiled.num_eclass_regs(), 150U);
  ExpectValidBytecode(compiled);
}

TEST(PatternVM_Compiler_Validation, NoPatternsCompileToNothing) {
  TestPatternsCompiler compiler;
  auto const compiled = compiler.compile(std::span<TestPattern const>{});
  ASSERT_EQ(compiled.code().size(), 1U);
  EXPECT_EQ(compiled.code()[0].op, VMOp::Halt);
  EXPECT_EQ(compiled.num_slots(), 0U);
}

TEST(PatternVM_Compiler_Validation, PatternBindingNoVariableIsRejected) {
  // F(?x), _ : the second pattern can neither bind nor filter what the join
  // yields, so compiling it would silently drop a condition the rule states.
  TestPatternsCompiler compiler;
  auto const patterns = std::vector{TestPattern::build(Op::F, {Var{kVarX}}), make_wildcard_pattern()};
  EXPECT_THROW((void)compiler.compile(patterns), std::invalid_argument);
}

TEST_F(PatternVM_Compiler, ReusedCompilerEmitsWhatAFreshOneDoes) {
  // compile() starts from a clean state: what an earlier rule left (code,
  // slots, symbols, registers, bindings) does not leak into the next one.
  auto const first = std::vector{TestPattern::build(kVarX, Op::Add, {Var{kVarY}, Sym(Op::Neg, Var{kVarZ})}),
                                 TestPattern::build(Op::Mul, {Var{kVarY}, Var{kVarX}})};
  auto const second =
      std::vector{TestPattern::build(Op::F, {Var{kVarA}, Var{kVarB}}), TestPattern::build(kVarC, Op::G, {Var{kVarB}})};
  TestPatternsCompiler reused;
  (void)reused.compile(first);
  auto const again = reused.compile(second);
  TestPatternsCompiler fresh;
  auto const expected = fresh.compile(second);
  EXPECT_TRUE(std::ranges::equal(again.code(), expected.code()));
  EXPECT_TRUE(std::ranges::equal(again.symbols(), expected.symbols()));
  EXPECT_TRUE(std::ranges::equal(again.binding_order(), expected.binding_order()));
  EXPECT_EQ(again.var_slots(), expected.var_slots());
  EXPECT_EQ(again.num_eclass_regs(), expected.num_eclass_regs());
}

TEST_F(PatternVM_Compiler, JoinWaitsForAPendingEntryCheckThatBindsItsVariable) {
  // ?a=G(?c) joins through ?a, which the lone ?a makes available at e-class
  // level, so its e-class step is emitted early and the check of its G e-node,
  // which binds ?c, stays pending. H(?c) joins through ?c, so that check must
  // be emitted before H's loop opens; otherwise ?c has no register yet.
  auto const patterns = std::vector{TestPattern::build(Op::F, {Var{kVarX}, Var{kVarY}}),
                                    make_var_pattern(kVarA),
                                    TestPattern::build(kVarA, Op::G, {Var{kVarC}}),
                                    TestPattern::build(Op::H, {Var{kVarC}})};
  // Without the check first, compile throws: the join finds no register for ?c.
  auto const compiled = compiler.compile(patterns);
  // Every register, ?c's included, is written before it is read.
  ExpectValidBytecode(compiled);
}

namespace {

/// Collects the failures a validator reports.
struct Failures {
  std::vector<std::string> messages;

  template <typename... Args>
  void fail(fmt::format_string<Args...> fmt, Args &&...args) {
    messages.push_back(fmt::format(fmt, std::forward<Args>(args)...));
  }
};

/// F(?x) over a symbol loop and an e-node loop that binds ?x; Yield resumes at `resume`.
auto YieldResumingAt(uint16_t resume) -> std::vector<Instruction> {
  return {
      Instruction::iter_symbol_eclasses(EClassReg{0}, 0, InstrAddr{7}),
      Instruction::jmp(InstrAddr{3}),
      Instruction::next_symbol_eclass(EClassReg{0}, InstrAddr{7}),
      Instruction::iter_enodes(ENodeReg{0}, EClassReg{0}, InstrAddr{5}),
      Instruction::next_enode(ENodeReg{0}, InstrAddr{2}),
      Instruction::load_child_bind(EClassReg{1}, ENodeReg{0}, 0, SlotIdx{0}),
      Instruction::yield(InstrAddr{resume}),
      Instruction::halt(),
  };
}

auto YieldResumeFailures(std::span<Instruction const> code) -> std::vector<std::string> {
  auto const symbols = std::array{Op::F};
  Failures failures;
  ValidateYieldResumeCoversBindings(failures, code, LazyDisassembly<Op>{code, symbols});
  return failures.messages;
}

}  // namespace

TEST(PatternVM_Compiler_Validation, YieldMayResumeAtTheLoopThatBinds) {
  EXPECT_TRUE(YieldResumeFailures(YieldResumingAt(4)).empty());
}

TEST(PatternVM_Compiler_Validation, YieldMustNotResumePastALoopThatBinds) {
  // Resuming at the symbol loop skips the other e-nodes of the class, and the
  // values of ?x they hold.
  auto const failures = YieldResumeFailures(YieldResumingAt(2));
  ASSERT_EQ(failures.size(), 1);
  EXPECT_TRUE(failures[0].starts_with("Yield at 6 resumes at 2, skipping the loop at 4")) << failures[0];
}

TEST(PatternVM_Compiler_Validation, YieldMayResumePastALoopThatOnlyChecks) {
  // F(?x) where ?x's class must hold an e-node: the inner loop only proves one
  // exists, and ?x comes from the outer e-node, so its other alternatives
  // repeat the tuple.
  auto const code = std::vector{
      Instruction::iter_symbol_eclasses(EClassReg{0}, 0, InstrAddr{10}),
      Instruction::jmp(InstrAddr{3}),
      Instruction::next_symbol_eclass(EClassReg{0}, InstrAddr{10}),
      Instruction::iter_enodes(ENodeReg{0}, EClassReg{0}, InstrAddr{5}),
      Instruction::next_enode(ENodeReg{0}, InstrAddr{2}),
      Instruction::load_child(EClassReg{1}, ENodeReg{0}, 0),
      Instruction::iter_enodes(ENodeReg{1}, EClassReg{1}, InstrAddr{8}),
      Instruction::next_enode(ENodeReg{1}, InstrAddr{4}),
      Instruction::bind_slot(SlotIdx{0}, EClassReg{1}),
      Instruction::yield(InstrAddr{4}),
      Instruction::halt(),
  };
  EXPECT_TRUE(YieldResumeFailures(code).empty());
}

}  // namespace memgraph::planner::core
