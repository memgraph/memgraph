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

#include "bench_common.hpp"
#include "planner/rewrite/rewriter.hpp"

namespace memgraph::planner::bench {

namespace rewrite = core::rewrite;

using rewrite::Match;
using rewrite::RewriteConfig;

using TestRewriteRule = rewrite::RewriteRule<TypedTestEGraph>;
using TestRuleSet = rewrite::RuleSet<TypedTestEGraph>;
using TestRewriter = rewrite::Rewriter<TypedTestEGraph>;
using TestRuleContext = rewrite::RuleContext<TypedTestEGraph>;
using TestRewriteContext = rewrite::RewriteContext<TypedTestEGraph>;

using pattern::dsl::Var;

inline auto RuleDoubleNeg() {
  return TestRewriteRule::Builder{"double_neg"}
      .pattern(PatternDoubleNeg())
      .apply([](TestRuleContext &ctx, Match const &m) { ctx.merge(m[kVarDoubleNegRoot], m[kVarX]); });
}

inline auto RuleNoOp() {
  return TestRewriteRule::Builder{"noop"}.pattern(PatternAdd()).apply([](TestRuleContext &, Match const &) {});
}

inline auto RuleMergeAddMul() {
  return TestRewriteRule::Builder{"merge_add_mul"}
      .pattern(TestPattern::build(kVarAddRoot, Op::Add, {Var{kVarX}, Var{kVarY}}), "add")
      .pattern(TestPattern::build(kVarMulRoot, Op::Mul, {Var{kVarX}, Var{kVarY}}), "mul")
      .apply([](TestRuleContext &ctx, Match const &m) { ctx.merge(m[kVarAddRoot], m[kVarMulRoot]); });
}

inline auto RuleThreePattern() {
  return TestRewriteRule::Builder{"three"}
      .pattern(TestPattern::build(kVarAddRoot, Op::Add, {Var{kVarX}, Var{kVarY}}), "add")
      .pattern(TestPattern::build(kVarMulRoot, Op::Mul, {Var{kVarX}, Var{kVarZ}}), "mul")
      .pattern(TestPattern::build(kVarNegRoot, Op::Neg, {Var{kVarX}}), "neg")
      .apply([](TestRuleContext &, Match const &) {});
}

inline auto RuleCartesian() {
  return TestRewriteRule::Builder{"cartesian"}
      .pattern(TestPattern::build(kVarAddRoot, Op::Add, {Var{kVarX}, Var{kVarY}}), "add")
      .pattern(TestPattern::build(Op::Neg, {Var{kVarZ}}), "neg")
      .apply([](TestRuleContext &, Match const &) {});
}

inline auto RuleWideJoin() {
  return TestRewriteRule::Builder{"wide"}
      .pattern(TestPattern::build(kVarAddRoot, Op::Add, {Var{kVarX}, Var{kVarY}}), "add")
      .pattern(TestPattern::build(kVarMulRoot, Op::Mul, {Var{kVarX}, Var{kVarZ}}), "mul")
      .apply([](TestRuleContext &, Match const &) {});
}

class RewriterFixtureBase : public MatcherFixtureBase {
 protected:
  std::unique_ptr<TestRewriter> rewriter_;
  TestRewriteContext rewrite_context_{typed_egraph_};

  void CreateRewriter(TestRuleSet const &rules) { rewriter_ = std::make_unique<TestRewriter>(typed_egraph_, rules); }

  template <typename BuilderFn>
  void SetupGraphAndRewriter(BuilderFn &&build_fn, TestRuleSet const &rules) {
    ResetEGraph();
    build_fn(egraph_);
    CreateRewriter(rules);
  }
};

/// A fresh graph and a rewriter over it: one input to TimeOnePass.
struct PassInput {
  TypedTestEGraph graph;
  std::unique_ptr<TestRewriter> rewriter;
};

/// Times one rewrite pass over a fresh graph per input: every rule matched and
/// applied, then the rebuild, the index retiring and adding classes, and the
/// analysis refresh, as a pass of saturation runs them. The Rust benchmarks of
/// the same names time the same pass the same way, so the two compare.
template <typename BuildFn>
void TimeOnePass(benchmark::State &state, std::size_t batch_size, BuildFn build, TestRuleSet const &rules) {
  TimeBatched(
      state,
      batch_size,
      [&] {
        auto input = std::make_unique<PassInput>();
        build(input->graph.core());
        input->rewriter = std::make_unique<TestRewriter>(input->graph, rules);
        return input;
      },
      [](auto &input) { benchmark::DoNotOptimize(input->rewriter->iterate_once()); });
}

}  // namespace memgraph::planner::bench
