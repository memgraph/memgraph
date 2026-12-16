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

namespace memgraph::query::plan {

/// Cost multipliers for different operator types.
/// Used by CostEstimator to calculate plan execution cost.
namespace CostParam {
inline constexpr double kMinimumCost{0.001};  // everything has some runtime cost
inline constexpr double kScanAll{1.0};
inline constexpr double kScanAllByLabel{1.1};
// A label-property scan pays twice over: once to step an entry and check its bounds, and again,
// far more, to turn a surviving entry into a row, which costs a visibility check and a re-read of
// the current version. The two are separate because a range that rejects most of what it walks
// pays the first and not the second. Measured against a labelled vertex scan on the same machine.
inline constexpr double kScanAllByLabelPropertiesEntry{0.67};
// Yielding costs more on a wider index, by a measured constant for each property the entry carries.
// The two numbers come from one label per arity, every slot bound and every entry yielded; the slope
// taken from arities one and three predicts arity two to within a percent.
inline constexpr double kScanAllByLabelPropertiesRow{0.74};
inline constexpr double kScanAllByLabelPropertiesRowPerSlot{1.35};
/// What a scan of a single-slot index costs per entry. One bound makes the walk and the result the
/// same set, so every entry it steps becomes a row and both terms are paid on each.
inline constexpr double kScanAllByLabelProperties{kScanAllByLabelPropertiesEntry + kScanAllByLabelPropertiesRow +
                                                  kScanAllByLabelPropertiesRowPerSlot};
inline constexpr double kScanAllByPointDistance{1.1};
inline constexpr double kScanAllByPointWithinbbox{1.1};
inline constexpr double kScanAllByEdgeType{1.1};
// Reading a property index costs more per row than reading a label or an edge-type one, whether the index is
// kept per edge type or across the whole graph. The three below were measured the same way as each other and
// as the label-property terms above: one arm per scan over one graph, every arm yielding the whole population
// and reading a property off each row, each taken against an unindexed vertex scan on the same machine.
inline constexpr double kScanAllByEdgeTypeProperty{1.39};
inline constexpr double kScanAllByEdgeProperty{1.40};
inline constexpr double kScanAllByVertexProperty{1.44};
inline constexpr double kExpand{2.0};
inline constexpr double kExpandVariable{3.0};
inline constexpr double kFilter{1.5};
inline constexpr double kPrefetchProperties{1.0};  // per property read
inline constexpr double kEdgeUniquenessFilter{1.5};
inline constexpr double kUnwind{1.3};
inline constexpr double kForeach{1.0};
inline constexpr double kUnion{1.0};
inline constexpr double kSubquery{1.0};
// Share of every WHEN branch's cost added to the costliest, so plans that differ only in a cheaper branch do not tie.
inline constexpr double kConditionalTieBreak{0.001};
inline constexpr double kOrderBy{1.0};
inline constexpr double kOrderByMinCardinality{
    2.0};  // floor so log2 >= 1; prevents sort appearing free on empty tables
}  // namespace CostParam

/// Cardinality multipliers for estimating output row counts.
namespace CardParam {
inline constexpr double kExpand{3.0};
inline constexpr double kExpandVariable{9.0};
inline constexpr double kFilter{0.25};
inline constexpr double kEdgeUniquenessFilter{0.95};
}  // namespace CardParam

/// Miscellaneous estimation parameters.
namespace MiscParam {
inline constexpr double kUnwindNoLiteral{10.0};
inline constexpr double kForeachNoLiteral{10.0};
}  // namespace MiscParam

}  // namespace memgraph::query::plan
